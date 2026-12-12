//! Hyperliquid / Entropy private account WebSocket loop.
//!
//! Subscribes to `clearinghouseState` (main + io), `openOrders` (main + io),
//! `orderUpdates`, and `userFills`, plus outbound WS-RPC `post` replies.
//! Emits pure [`PrivateEvent`]s over [`crate::PrivateEventTx`].

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use deun_core::{Order, OrderInfo, PrivateEvent, TradeInfo};
use futures_util::StreamExt;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

use super::order::{hl_side_to_side, parse_open_orders, parse_order_status_response};
use super::rest::{SpotBalance, merge_perp, merge_spot, parse_clearinghouse_state};
use super::{HyperliquidAdapter, Snapshot};
use crate::common::{f64_from, id_str, now_ms};
use crate::transport::ws::{
    WS_CONNECT_TIMEOUT, WsBackoff, connect_ws, format_delay, ws_close_timeout, ws_send_timeout,
};

pub const WS_URL: &str = "wss://api.hyperliquid.xyz/ws";
const PING_INTERVAL: Duration = Duration::from_secs(20);
const HEALTH_TICK: Duration = Duration::from_secs(1);

#[derive(Default)]
pub(crate) struct WsLegs {
    pub(crate) main: Option<Snapshot>,
    pub(crate) io: Option<Snapshot>,
    pub(crate) spot: Option<Vec<SpotBalance>>,
    pub(crate) open_main: Vec<Order>,
    pub(crate) open_io: Vec<Order>,
}

pub(crate) fn parse_clearinghouse_frame(data: &Value) -> Option<(String, Snapshot)> {
    if data["clearinghouseState"].is_null() {
        return None;
    }
    Some((
        data["dex"].as_str().unwrap_or("").to_string(),
        parse_clearinghouse_state(&data["clearinghouseState"]),
    ))
}

pub(crate) fn parse_open_orders_frame(
    data: &Value,
    exchange_id: &str,
    account_id: &str,
) -> Option<(String, Vec<Order>)> {
    let orders = parse_open_orders(&data["orders"], exchange_id, account_id).ok()?;
    Some((data["dex"].as_str().unwrap_or("").to_string(), orders))
}

pub(crate) fn parse_order_updates_frame(
    data: &Value,
    exchange_id: &str,
    account_id: &str,
) -> Vec<OrderInfo> {
    let items: &[Value] = match data.as_array() {
        Some(a) => a,
        None => std::slice::from_ref(data),
    };
    items
        .iter()
        .filter_map(|item| {
            let cloid = item["order"]["cloid"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| {
                    item["order"]["oid"]
                        .as_u64()
                        .map(|o| o.to_string())
                        .unwrap_or_default()
                });
            let wrapped = serde_json::json!({ "order": item });
            parse_order_status_response(&wrapped, exchange_id, account_id, &cloid, None).ok()
        })
        .collect()
}

pub(crate) fn parse_user_fills_frame(
    data: &Value,
    exchange_id: &str,
    account_id: &str,
) -> Vec<TradeInfo> {
    let Some(arr) = data["fills"].as_array() else {
        return Vec::new();
    };
    arr.iter()
        .map(|f| {
            let oid = f["oid"].as_u64().map(|n| n.to_string()).unwrap_or_default();
            let cloid = f["cloid"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| oid.clone());
            TradeInfo {
                trade_id: f["tid"].as_u64().map(|n| n.to_string()).unwrap_or_default(),
                exchange_id: exchange_id.to_string(),
                order_id: oid,
                client_order_id: cloid,
                account_id: account_id.to_string(),
                symbol: f["coin"].as_str().unwrap_or("").to_string(),
                side: hl_side_to_side(f["side"].as_str().unwrap_or("B")),
                price: f64_from(&f["px"]),
                quantity: f64_from(&f["sz"]),
                fee: Some(f64_from(&f["fee"])),
                fee_currency: Some(f["feeToken"].as_str().unwrap_or("USDC").trim().to_string()),
                timestamp: f["time"].as_i64().unwrap_or(0),
            }
        })
        .collect()
}


/// Strictly isolate Hyperliquid main perp (`dex = None`, coins without `:`) from
/// HIP-3 / Entropy DEXes (`dex = Some("io")`, coins prefixed with `"io:"`).
pub(crate) fn coin_matches_dex(coin: &str, dex: Option<&str>) -> bool {
    match dex {
        None => !coin.contains(':'),
        Some(d) => {
            let prefix = format!("{d}:");
            coin.len() >= prefix.len()
                && coin.is_char_boundary(prefix.len())
                && coin[..prefix.len()].eq_ignore_ascii_case(&prefix)
        }
    }
}

impl HyperliquidAdapter {
    fn subscriptions(&self) -> [String; 6] {
        let user = &self.address;
        let sub = |t: &str, dex: Option<&str>| {
            let mut s = serde_json::json!({
                "method": "subscribe",
                "subscription": {"type": t, "user": user},
            });
            if let Some(d) = dex {
                s["subscription"]["dex"] = Value::String(d.to_string());
            }
            s.to_string()
        };
        [
            sub("clearinghouseState", Some("")),
            sub("clearinghouseState", Some("io")),
            sub("openOrders", Some("")),
            sub("openOrders", Some("io")),
            sub("orderUpdates", None),
            sub("userFills", None),
        ]
    }

    pub(crate) async fn ws_loop(&self) {
        let mut backoff = WsBackoff::new();
        let mut attempt = 0u32;
        while self.running.load(Ordering::SeqCst) {
            let started = Instant::now();
            let outcome = self.ws_once(attempt).await;
            self.ws_rpc.detach("Hyperliquid 账户 WS 已断开");
            if !self.running.load(Ordering::SeqCst) {
                break;
            }
            backoff.maybe_reset(started.elapsed());
            let wait = backoff.next_delay();
            let reason = match outcome {
                Ok(()) => "连接结束".to_string(),
                Err(e) => e,
            };
            tracing::warn!(
                "[账户 WS] {}({}) 断线：{}，{} 后重连",
                self.id,
                self.account_id,
                reason,
                format_delay(wait)
            );
            self.mark_ws_disconnected(Some(reason));
            attempt += 1;
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = self.stop.notified() => break,
            }
        }
    }

    async fn ws_once(&self, attempt: u32) -> Result<(), String> {
        let (mut ws, _) = connect_ws(WS_URL, WS_CONNECT_TIMEOUT, "HL 账户 WS")
            .await
            .map_err(|e| format!("账户 WS 连接失败：{e}"))?;
        {
            let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_connect(Instant::now());
        }
        self.poll_account_force().await;
        for sub in self.subscriptions() {
            ws_send_timeout(&mut ws, Message::Text(sub.into()))
                .await
                .map_err(|e| format!("账户 WS 订阅失败：{e}"))?;
        }
        let (rpc_tx, mut rpc_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        self.ws_rpc.attach(rpc_tx);
        tracing::info!(
            "[账户 WS] {}({}) 已连接（第 {} 次）",
            self.id,
            self.account_id,
            attempt
        );

        let mut health_tick = tokio::time::interval(HEALTH_TICK);
        health_tick.tick().await;
        let mut ping_tick = tokio::time::interval(PING_INTERVAL);
        ping_tick.tick().await;

        loop {
            tokio::select! {
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => self.on_ws_text(&text),
                        Some(Ok(Message::Ping(payload))) => {
                            self.note_ws_frame();
                            if let Err(e) = ws_send_timeout(&mut ws, Message::Pong(payload)).await {
                                self.ws_rpc.detach("Pong 超时");
                                return Err(format!("账户 WS Pong 失败：{e}"));
                            }
                        }
                        Some(Ok(Message::Pong(_))) => self.note_ws_frame(),
                        Some(Ok(_)) => {}
                        Some(Err(e)) => return Err(format!("账户 WS 读取失败：{e}")),
                        None => return Err("账户 WS 已关闭".to_string()),
                    }
                }
                outbound = rpc_rx.recv() => {
                    if let Some(frame) = outbound
                        && let Err(e) = ws_send_timeout(&mut ws, Message::Text(frame.into())).await
                    {
                        self.ws_rpc.detach("WS RPC 发送超时");
                        return Err(format!("账户 WS RPC 发送失败：{e}"));
                    }
                }
                _ = health_tick.tick() => {
                    self.ws_health_tick();
                    let zombie = self
                        .ws_state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .is_zombie_at(Instant::now());
                    if zombie {
                        self.ws_rpc.detach("僵尸连接重连");
                        ws_close_timeout(&mut ws).await;
                        return Err("账户 WS 50 秒无帧，主动重连".to_string());
                    }
                }
                _ = ping_tick.tick() => {
                    if let Err(e) = ws_send_timeout(
                        &mut ws,
                        Message::Text("{\"method\":\"ping\"}".to_string().into()),
                    )
                    .await
                    {
                        self.ws_rpc.detach("心跳超时");
                        return Err(format!("账户 WS 心跳失败：{e}"));
                    }
                }
                _ = self.stop.notified() => {
                    self.ws_rpc.detach("已停止");
                    ws_close_timeout(&mut ws).await;
                    return Ok(());
                }
            }
            if !self.running.load(Ordering::SeqCst) {
                self.ws_rpc.detach("已停止");
                ws_close_timeout(&mut ws).await;
                return Ok(());
            }
        }
    }

    fn note_ws_frame(&self) {
        let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
        let was_degraded = st.degraded;
        st.on_frame(Instant::now());
        if was_degraded {
            drop(st);
            let _ = self.events_tx.send(PrivateEvent::ConnectionStateChanged {
                account_id: self.account_id.clone(),
                adapter_id: self.id.clone(),
                status: "connected".to_string(),
                degraded: false,
                error: None,
                ts: now_ms(),
            });
        }
    }

    fn mark_ws_disconnected(&self, err: Option<String>) {
        {
            let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_disconnect();
            st.degraded = true;
        }
        let _ = self.events_tx.send(PrivateEvent::ConnectionStateChanged {
            account_id: self.account_id.clone(),
            adapter_id: self.id.clone(),
            status: "degraded".to_string(),
            degraded: true,
            error: err,
            ts: now_ms(),
        });
        self.publish_live();
    }

    fn ws_health_tick(&self) {
        let now = Instant::now();
        let degraded_now = {
            let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            let d = st.is_degraded_at(now);
            let changed = d && !st.degraded;
            if changed {
                st.degraded = true;
            }
            changed
        };
        if degraded_now {
            let _ = self.events_tx.send(PrivateEvent::ConnectionStateChanged {
                account_id: self.account_id.clone(),
                adapter_id: self.id.clone(),
                status: "degraded".to_string(),
                degraded: true,
                error: Some("账户 WS 超过 30 秒无帧，切换 REST 兜底".to_string()),
                ts: now_ms(),
            });
            self.publish_live();
        }
    }

    fn on_ws_text(&self, text: &str) {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return;
        };
        match v["channel"].as_str().unwrap_or("") {
            "clearinghouseState" => {
                self.note_ws_frame();
                if let Some((dex, snap)) = parse_clearinghouse_frame(&v["data"]) {
                    let merged = {
                        let mut legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
                        if dex == "io" {
                            legs.io = Some(snap);
                        } else {
                            legs.main = Some(snap);
                        }
                        let mut m = legs.main.clone().unwrap_or_default();
                        if let Some(ref io_snap) = legs.io {
                            m = merge_perp(m, io_snap.clone());
                        }
                        if let Some(ref spot) = legs.spot {
                            m = merge_spot(m, spot, &|_| None);
                        }
                        m
                    };
                    *self.snapshot.lock().unwrap_or_else(|e| e.into_inner()) = merged;
                    self.publish_live();
                }
            }
            "openOrders" => {
                self.note_ws_frame();
                if let Some((dex, orders)) =
                    parse_open_orders_frame(&v["data"], &self.id, &self.account_id)
                {
                    {
                        let mut legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
                        if dex == "io" {
                            legs.open_io = orders.clone();
                        } else {
                            legs.open_main = orders.clone();
                        }
                    }
                    for o in orders {
                        if coin_matches_dex(&o.symbol, self.dex.as_deref()) {
                            let _ = self.events_tx.send(PrivateEvent::OrderUpdated(o));
                        }
                    }
                }
            }
            "orderUpdates" => {
                self.note_ws_frame();
                for info in parse_order_updates_frame(&v["data"], &self.id, &self.account_id) {
                    if coin_matches_dex(&info.symbol, self.dex.as_deref()) {
                        let _ = self
                            .events_tx
                            .send(PrivateEvent::OrderUpdated(Order::from(&info)));
                    }
                }
            }
            "userFills" => {
                self.note_ws_frame();
                for fill in parse_user_fills_frame(&v["data"], &self.id, &self.account_id) {
                    if coin_matches_dex(&fill.symbol, self.dex.as_deref()) {
                        let _ = self.events_tx.send(PrivateEvent::FillReceived(fill));
                    }
                }
            }
            "post" => {
                let data = &v["data"];
                let rid = id_str(&data["id"]);
                if !rid.is_empty() {
                    self.ws_rpc.resolve(&rid, data.clone());
                }
            }
            "pong" => self.note_ws_frame(),
            "error" => {
                tracing::error!("[账户 WS] {}({}) 报错：{}", self.id, self.account_id, v["data"]);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coin_matches_dex_isolates_main_and_hip3_io() {
        assert!(coin_matches_dex("BTC", None));
        assert!(coin_matches_dex("ETH", None));
        assert!(!coin_matches_dex("io:NVDA", None));
        assert!(!coin_matches_dex("IO:TSLA", None));

        assert!(coin_matches_dex("io:NVDA", Some("io")));
        assert!(coin_matches_dex("IO:TSLA", Some("io")));
        assert!(!coin_matches_dex("BTC", Some("io")));
        assert!(!coin_matches_dex("xyz:NVDA", Some("io")));
    }

    #[test]
    fn on_ws_text_isolates_orders_and_fills_between_hyperliquid_and_entropy() {
        let (tx_hl, mut rx_hl) = tokio::sync::mpsc::unbounded_channel();
        let (tx_ent, mut rx_ent) = tokio::sync::mpsc::unbounded_channel();
        let hl = HyperliquidAdapter::new(
            "hyperliquid",
            None,
            "0x1111111111111111111111111111111111111111".into(),
            "acc-hl".into(),
            tx_hl,
            None,
        );
        let ent = HyperliquidAdapter::new(
            "entropy",
            Some("io"),
            "0x1111111111111111111111111111111111111111".into(),
            "acc-ent".into(),
            tx_ent,
            None,
        );

        let order_updates = r#"{
            "channel": "orderUpdates",
            "data": [
                {"order": {"coin": "BTC", "side": "B", "limitPx": "90000", "sz": "0.1", "origSz": "0.1", "oid": 1, "cloid": "0x1"}, "status": "open", "statusTimestamp": 1000},
                {"order": {"coin": "io:NVDA", "side": "A", "limitPx": "140", "sz": "2", "origSz": "2", "oid": 2, "cloid": "0x2"}, "status": "open", "statusTimestamp": 1001}
            ]
        }"#;
        let user_fills = r#"{
            "channel": "userFills",
            "data": {
                "isSnapshot": false,
                "fills": [
                    {"coin": "BTC", "side": "B", "px": "90000", "sz": "0.1", "oid": 1, "tid": 11, "time": 1002, "fee": "0.1"},
                    {"coin": "io:NVDA", "side": "A", "px": "140", "sz": "2", "oid": 2, "tid": 12, "time": 1003, "fee": "0.2"}
                ]
            }
        }"#;

        hl.on_ws_text(order_updates);
        hl.on_ws_text(user_fills);
        ent.on_ws_text(order_updates);
        ent.on_ws_text(user_fills);

        let mut hl_syms = Vec::new();
        while let Ok(ev) = rx_hl.try_recv() {
            match ev {
                PrivateEvent::OrderUpdated(o) => hl_syms.push(o.symbol),
                PrivateEvent::FillReceived(f) => hl_syms.push(f.symbol),
                _ => {}
            }
        }
        assert_eq!(hl_syms, vec!["BTC", "BTC"]);

        let mut ent_syms = Vec::new();
        while let Ok(ev) = rx_ent.try_recv() {
            match ev {
                PrivateEvent::OrderUpdated(o) => ent_syms.push(o.symbol),
                PrivateEvent::FillReceived(f) => ent_syms.push(f.symbol),
                _ => {}
            }
        }
        assert_eq!(ent_syms, vec!["io:NVDA", "io:NVDA"]);
    }
}
