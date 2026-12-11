//! Arcus private account WebSocket (`wss://api.arcus.xyz/v1/ws`):
//! - Subscribes to `account`, `orders`, and `userFills`.
//! - Multiplexes outbound signed RPC writes (`placeOrder`, `cancelOrder`, `setLeverage`).
//! - Emits pure [`PrivateEvent`]s via [`PrivateEventTx`].

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use deun_core::{Order, PrivateEvent, TradeInfo};
use futures_util::StreamExt;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use super::rest::parse_position;
use super::{ArcusAdapter, Snapshot};
use crate::common::{f64_from, id_str, now_ms, to_ms};
use crate::transport::ws::{
    WS_CONNECT_TIMEOUT, WsBackoff, connect_ws, ws_close_timeout, ws_send_timeout,
};

pub const ARCUS_WS_URL: &str = "wss://api.arcus.xyz/v1/ws";
const HEALTH_TICK: Duration = Duration::from_secs(1);
const PING_INTERVAL: Duration = Duration::from_secs(20);

pub(crate) fn parse_ws_account_contents(contents: &Value) -> Option<Snapshot> {
    let eq_val = contents
        .get("accountEquity")
        .or_else(|| contents.get("equity"))?;
    if eq_val.is_null() {
        return None;
    }
    let equity_usd = f64_from(eq_val);
    let available_usd = f64_from(&contents["freeCollateral"]);
    let pnl_usd = equity_usd - f64_from(&contents["netDeposits"]);
    let mut positions = Vec::new();
    if let Some(map) = contents["positions"].as_object() {
        for p in map.values() {
            if let Some(pos) = parse_position(p) {
                positions.push(pos);
            }
        }
    } else if let Some(arr) = contents["positions"].as_array() {
        for p in arr {
            if let Some(pos) = parse_position(p) {
                positions.push(pos);
            }
        }
    }
    Some(Snapshot {
        equity_usd,
        available_usd,
        pnl_usd,
        positions,
    })
}

pub(crate) fn parse_ws_fill(
    f: &Value,
    exchange_id: &str,
    account_id: &str,
    cloid_of_oid: &dyn Fn(&str) -> Option<String>,
) -> Option<TradeInfo> {
    let order_id = id_str(&f["orderId"]);
    if order_id.is_empty() {
        return None;
    }
    let client_order_id = f["clientId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| cloid_of_oid(&order_id))
        .unwrap_or_else(|| order_id.clone());
    let qty = f64_from(&f["size"]);
    if qty <= 0.0 {
        return None;
    }
    let ts = f["createdAt"]
        .as_i64()
        .or_else(|| f["timestamp"].as_i64())
        .map(to_ms)
        .unwrap_or_else(now_ms);
    Some(TradeInfo {
        trade_id: id_str(&f["tradeId"]),
        exchange_id: exchange_id.to_string(),
        order_id,
        client_order_id,
        account_id: account_id.to_string(),
        symbol: f["marketDisplayName"].as_str().unwrap_or("").to_string(),
        side: f["side"].as_str().unwrap_or("").to_ascii_lowercase(),
        price: f64_from(&f["price"]),
        quantity: qty,
        fee: Some(f64_from(&f["fee"]).abs()),
        fee_currency: Some("USDG".to_string()),
        timestamp: ts,
    })
}

impl ArcusAdapter {
    fn ws_subscriptions(&self) -> [String; 3] {
        let addr = self.address.to_lowercase();
        [
            serde_json::json!({
                "type": "subscribe",
                "channel": "account",
                "id": addr,
            })
            .to_string(),
            serde_json::json!({
                "type": "subscribe",
                "channel": "orders",
                "id": addr,
                "nRecentClosed": 50,
            })
            .to_string(),
            serde_json::json!({
                "type": "subscribe",
                "channel": "userFills",
                "id": addr,
            })
            .to_string(),
        ]
    }

    pub(crate) async fn ws_loop(&self) {
        let mut backoff = WsBackoff::new();
        while self.running.load(Ordering::SeqCst) {
            let started = Instant::now();
            let outcome = self.ws_once().await;
            self.ws_rpc.detach("Arcus 私有 WS 已断开");
            if !self.running.load(Ordering::SeqCst) {
                break;
            }
            backoff.maybe_reset(started.elapsed());
            let wait = backoff.next_delay();
            let reason = match outcome {
                Ok(()) => "连接结束".to_string(),
                Err(e) => e,
            };
            self.ws_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .on_disconnect();
            let _ = self.events_tx.send(PrivateEvent::ConnectionStateChanged {
                account_id: self.account_id.clone(),
                adapter_id: self.id.clone(),
                status: "reconnecting".to_string(),
                degraded: true,
                error: Some(reason),
                ts: now_ms(),
            });
            self.publish_live();
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = self.stop.notified() => break,
            }
        }
    }

    async fn ws_once(&self) -> Result<(), String> {
        let (mut ws, _) = connect_ws(ARCUS_WS_URL, WS_CONNECT_TIMEOUT, "arcus-private-ws")
            .await
            .map_err(|e| format!("账户 WS 连接失败：{e}"))?;
        self.ws_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .on_connect(Instant::now());
        self.poll_account_force().await;
        for sub in self.ws_subscriptions() {
            ws_send_timeout(&mut ws, Message::Text(sub.into()))
                .await
                .map_err(|e| format!("账户 WS 订阅失败：{e}"))?;
        }
        let (rpc_tx, mut rpc_rx) = mpsc::unbounded_channel::<String>();
        self.ws_rpc.attach(rpc_tx);
        let _ = self.events_tx.send(PrivateEvent::ConnectionStateChanged {
            account_id: self.account_id.clone(),
            adapter_id: self.id.clone(),
            status: "connected".to_string(),
            degraded: false,
            error: None,
            ts: now_ms(),
        });

        let mut health_tick = tokio::time::interval(HEALTH_TICK);
        health_tick.tick().await;
        let mut ping_tick = tokio::time::interval(PING_INTERVAL);
        ping_tick.tick().await;

        loop {
            tokio::select! {
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            if let Some(reply) = self.on_ws_text(&text)
                                && let Err(e) = ws_send_timeout(&mut ws, Message::Text(reply.into())).await
                            {
                                self.ws_rpc.detach("Arcus 私有 WS 心跳回复超时");
                                return Err(format!("账户 WS 心跳回复发送失败：{e}"));
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            self.note_ws_frame();
                            if let Err(e) = ws_send_timeout(&mut ws, Message::Pong(payload)).await {
                                self.ws_rpc.detach("Arcus 私有 WS Pong 发送超时");
                                return Err(format!("账户 WS Pong 发送失败：{e}"));
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {
                            self.note_ws_frame();
                        }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => return Err(format!("账户 WS 读取失败：{e}")),
                        None => return Err("账户 WS 已关闭".to_string()),
                    }
                }
                outbound = rpc_rx.recv() => {
                    if let Some(frame) = outbound
                        && let Err(e) = ws_send_timeout(&mut ws, Message::Text(frame.into())).await
                    {
                        self.ws_rpc.detach("Arcus 私有 WS RPC 发送超时");
                        return Err(format!("账户 WS RPC 发送失败：{e}"));
                    }
                }
                _ = ping_tick.tick() => {
                    if let Err(e) = ws_send_timeout(&mut ws, Message::Ping(Vec::new().into())).await {
                        self.ws_rpc.detach("Arcus 私有 WS 心跳发送超时");
                        return Err(format!("账户 WS 心跳发送失败：{e}"));
                    }
                }
                _ = health_tick.tick() => {
                    let (became_degraded, zombie) = {
                        let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
                        let now = Instant::now();
                        let deg = !st.degraded && st.is_degraded_at(now);
                        if deg {
                            st.degraded = true;
                        }
                        (deg, st.is_zombie_at(now))
                    };
                    if became_degraded {
                        self.publish_live();
                    }
                    if zombie {
                        self.ws_rpc.detach("Arcus 私有 WS 僵尸连接重连");
                        ws_close_timeout(&mut ws).await;
                        return Err("账户 WS 50 秒无帧，主动重连".to_string());
                    }
                }
                _ = self.stop.notified() => {
                    self.ws_rpc.detach("Arcus 私有 WS 已停止");
                    ws_close_timeout(&mut ws).await;
                    return Ok(());
                }
            }
            if !self.running.load(Ordering::SeqCst) {
                self.ws_rpc.detach("Arcus 私有 WS 已停止");
                ws_close_timeout(&mut ws).await;
                return Ok(());
            }
        }
    }

    fn on_ws_text(&self, text: &str) -> Option<String> {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return None;
        };
        if v.get("method").is_some() || (v.get("status").is_some() && v.get("id").is_some()) {
            let rid = id_str(&v["id"]);
            if !rid.is_empty() && self.ws_rpc.resolve(&rid, v.clone()) {
                self.note_ws_frame();
                return None;
            }
        }
        let msg_type = v["type"].as_str().unwrap_or("");
        if msg_type == "ping" {
            self.note_ws_frame();
            return Some(r#"{"type":"pong"}"#.to_string());
        }
        if msg_type == "pong" {
            self.note_ws_frame();
            return None;
        }
        if msg_type == "error" {
            let rid = id_str(&v["id"]);
            if !rid.is_empty() && self.ws_rpc.resolve(&rid, v.clone()) {
                return None;
            }
            return None;
        }
        if msg_type != "subscribed" && msg_type != "channel_data" {
            return None;
        }
        let channel = v["channel"].as_str().unwrap_or("");
        let contents = &v["contents"];
        match channel {
            "account" => self.on_account_frame(contents),
            "orders" => self.on_orders_frame(contents),
            "userFills" => self.on_fills_frame(contents),
            _ => {}
        }
        None
    }

    fn on_account_frame(&self, contents: &Value) {
        let Some(mut snap) = parse_ws_account_contents(contents) else {
            return;
        };
        self.note_ws_frame();
        {
            let mut cur = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
            let has_positions = contents
                .get("positions")
                .and_then(|v| v.as_object())
                .is_some();
            let is_snapshot = contents
                .get("isSnapshot")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            if !has_positions {
                snap.positions = cur.positions.clone();
            } else if !is_snapshot {
                let mut merged = cur.positions.clone();
                if let Some(map) = contents["positions"].as_object() {
                    for p in map.values() {
                        let sym = p["marketDisplayName"]
                            .as_str()
                            .or_else(|| p["market"].as_str())
                            .unwrap_or("");
                        if sym.is_empty() {
                            continue;
                        }
                        match parse_position(p) {
                            Some(pos) => {
                                if let Some(slot) = merged.iter_mut().find(|x| x.symbol == sym) {
                                    *slot = pos;
                                } else {
                                    merged.push(pos);
                                }
                            }
                            None => merged.retain(|x| x.symbol != sym),
                        }
                    }
                }
                snap.positions = merged;
            }
            *cur = snap;
        }
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.publish_live();
    }

    fn on_orders_frame(&self, contents: &Value) {
        self.note_ws_frame();
        let list = contents
            .get("orders")
            .and_then(|v| v.as_array())
            .or_else(|| contents.as_array());
        let Some(arr) = list else {
            return;
        };
        for item in arr {
            let info = self.parse_order_object(item);
            if !info.order_id.is_empty() || !info.client_order_id.is_empty() {
                let _ = self.events_tx.send(PrivateEvent::OrderUpdated(Order::from(&info)));
            }
        }
    }

    fn on_fills_frame(&self, contents: &Value) {
        self.note_ws_frame();
        let list = contents
            .get("fills")
            .and_then(|v| v.as_array())
            .or_else(|| contents.as_array());
        let Some(arr) = list else {
            return;
        };
        for f in arr {
            if let Some(fill) = parse_ws_fill(f, &self.id, &self.account_id, &|oid| {
                self.cloid_for_oid(oid)
            }) {
                let _ = self.events_tx.send(PrivateEvent::FillReceived(fill));
            }
        }
    }

    fn note_ws_frame(&self) {
        let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
        st.on_frame(Instant::now());
        st.degraded = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ws_account_and_fill() {
        let contents = serde_json::json!({
            "accountEquity": "1500.5",
            "freeCollateral": "1200.0",
            "netDeposits": "1000.0",
            "positions": {
                "BTC-USD": {
                    "marketDisplayName": "BTC-USD",
                    "side": "LONG",
                    "size": "0.1",
                    "averageEntryPrice": "60000",
                    "markPx": "61000",
                    "unrealizedPnl": "100"
                }
            }
        });
        let snap = parse_ws_account_contents(&contents).unwrap();
        assert_eq!(snap.equity_usd, 1500.5);
        assert_eq!(snap.pnl_usd, 500.5);
        assert_eq!(snap.positions.len(), 1);

        let fill_json = serde_json::json!({
            "tradeId": "t1",
            "orderId": "e394ef1516284e61",
            "clientId": "0xabc",
            "marketDisplayName": "BTC-USD",
            "side": "BUY",
            "price": "60500",
            "size": "0.05",
            "fee": "-0.12",
            "createdAt": 1700000000
        });
        let fill = parse_ws_fill(&fill_json, "arcus", "acc1", &|_| None).unwrap();
        assert_eq!(fill.fee, Some(0.12));
        assert_eq!(fill.side, "buy");
    }
}
