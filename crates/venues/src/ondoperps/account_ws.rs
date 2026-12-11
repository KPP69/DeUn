//! Ondo Perps private account WebSocket (`wss://api.ondoperps.xyz/ws`):
//! - Authenticates with signed `{"op":"login",...}` and awaits `{"type":"loggedIn"}`.
//! - Subscribes to `balancePerps`, `positionsPerps`, `ordersPerps`, and `fillsPerps`.
//! - Sends `{"op":"ping"}` every 20s (beats 30s degraded / 50s zombie threshold).
//! - Emits pure `PrivateEvent`s via `events_tx`.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use deun_core::{LivePosition, Order, PrivateEvent, TradeInfo};
use futures_util::StreamExt;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

use super::OndoPerpsAdapter;
use super::rest::{parse_balance, parse_position};
use super::sign::parse_rfc3339_ms;
use super::stream::ONDOPERPS_WS_URL;
use crate::common::{f64_from, id_str, now_ms, to_ms};
use crate::transport::ws::{
    WS_CONNECT_TIMEOUT, WsBackoff, connect_ws, format_delay, ws_close_timeout, ws_send_timeout,
};

const HEALTH_TICK: Duration = Duration::from_secs(1);
const PING_INTERVAL: Duration = Duration::from_secs(20);
const LOGIN_TIMEOUT: Duration = Duration::from_secs(10);

fn parse_fill_ts(f: &Value) -> i64 {
    if let Some(s) = f["time"].as_str()
        && let Some(ms) = parse_rfc3339_ms(s) {
            return ms;
        }
    if let Some(n) = f["time"].as_i64() {
        return to_ms(n);
    }
    now_ms()
}

/// Parse one Ondo Perps fill object (shared by `fillsPerps` WS and `GET /v1/perps/orders/{id}/fills`).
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
    let client_order_id = f["clientOrderId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .or_else(|| cloid_of_oid(&order_id))
        .unwrap_or_else(|| order_id.clone());
    let qty = f64_from(&f["size"]);
    if qty <= 0.0 {
        return None;
    }
    Some(TradeInfo {
        trade_id: id_str(&f["id"]),
        exchange_id: exchange_id.to_string(),
        order_id,
        client_order_id,
        account_id: account_id.to_string(),
        symbol: f["market"].as_str().unwrap_or("").to_string(),
        side: f["side"].as_str().unwrap_or("").to_ascii_lowercase(),
        price: f64_from(&f["price"]),
        quantity: qty,
        fee: Some(f64_from(&f["fee"])),
        fee_currency: Some("USD".to_string()),
        timestamp: parse_fill_ts(f),
    })
}

/// Merge incoming `positionsPerps` rows into existing positions by symbol:
/// `netQuantity == 0` removes that symbol; non-zero upserts it; untouched symbols
/// are preserved (handles both incremental and full-snapshot WS frames).
pub(crate) fn merge_ws_positions(existing: &[LivePosition], arr: &[Value]) -> Vec<LivePosition> {
    let mut merged = existing.to_vec();
    for p in arr {
        let sym = p["market"].as_str().unwrap_or("");
        if sym.is_empty() {
            continue;
        }
        if f64_from(&p["netQuantity"]).abs() == 0.0 {
            merged.retain(|x| x.symbol != sym);
        } else if let Some(next) = parse_position(p) {
            if let Some(slot) = merged.iter_mut().find(|x| x.symbol == next.symbol) {
                *slot = next;
            } else {
                merged.push(next);
            }
        }
    }
    merged
}

impl OndoPerpsAdapter {
    fn private_subscriptions() -> [String; 4] {
        [
            serde_json::json!({ "op": "subscribe", "channel": "balancePerps" }).to_string(),
            serde_json::json!({ "op": "subscribe", "channel": "positionsPerps" }).to_string(),
            serde_json::json!({ "op": "subscribe", "channel": "ordersPerps" }).to_string(),
            serde_json::json!({ "op": "subscribe", "channel": "fillsPerps" }).to_string(),
        ]
    }

    pub(crate) async fn ws_loop(&self) {
        let mut backoff = WsBackoff::new();
        while self.running.load(Ordering::SeqCst) {
            let started = Instant::now();
            let outcome = self.ws_once().await;
            if !self.running.load(Ordering::SeqCst) {
                break;
            }
            backoff.maybe_reset(started.elapsed());
            let wait = backoff.next_delay();
            let reason = match outcome {
                Ok(()) => {
                    tracing::info!(
                        account = %self.account_id,
                        retry_in = %format_delay(wait),
                        "Ondo Perps private WS ended, reconnecting"
                    );
                    "连接已结束".to_string()
                }
                Err(e) => {
                    tracing::warn!(
                        account = %self.account_id,
                        err = %e,
                        retry_in = %format_delay(wait),
                        "Ondo Perps private WS disconnected, falling back to REST"
                    );
                    e
                }
            };
            self.mark_ws_disconnected(reason);
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = self.stop.notified() => break,
            }
        }
    }

    async fn ws_once(&self) -> Result<(), String> {
        let (mut ws, _) = connect_ws(ONDOPERPS_WS_URL, WS_CONNECT_TIMEOUT, "ondoperps-private-ws")
            .await
            .map_err(|e| format!("账户 WS 连接失败：{e}"))?;

        let login = self.signer.ws_login_frame(super::sign::adjusted_now_ms());
        ws_send_timeout(&mut ws, Message::Text(login.into()))
            .await
            .map_err(|e| format!("账户 WS 登录发送失败：{e}"))?;

        let login_deadline = Instant::now() + LOGIN_TIMEOUT;
        loop {
            let rem = login_deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err("账户 WS 登录确认超时".to_string());
            }
            let frame = tokio::time::timeout(rem, ws.next())
                .await
                .map_err(|_| "账户 WS 登录确认超时".to_string())?;
            match frame {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(v) = serde_json::from_str::<Value>(&text) {
                        match v["type"].as_str().unwrap_or("") {
                            "loggedIn" => break,
                            "error" => {
                                let msg = v["msg"]
                                    .as_str()
                                    .or_else(|| v["message"].as_str())
                                    .unwrap_or(&text);
                                super::sign::sync_clock_from_error_msg(msg);
                                return Err(format!("账户 WS 登录失败：{msg}"));
                            }
                            _ => {}
                        }
                    }
                }
                Some(Ok(Message::Ping(p))) => {
                    let _ = ws_send_timeout(&mut ws, Message::Pong(p)).await;
                }
                Some(Err(e)) => return Err(format!("账户 WS 登录读取失败：{e}")),
                None => return Err("账户 WS 登录前连接已关闭".to_string()),
                _ => {}
            }
        }

        {
            let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_connect(Instant::now());
        }
        let _ = self.events_tx.send(PrivateEvent::ConnectionStateChanged {
            account_id: self.account_id.clone(),
            adapter_id: self.id.clone(),
            status: "connected".to_string(),
            degraded: false,
            error: None,
            ts: now_ms(),
        });
        self.poll_account_force().await;

        for sub in Self::private_subscriptions() {
            ws_send_timeout(&mut ws, Message::Text(sub.into()))
                .await
                .map_err(|e| format!("账户 WS 订阅失败：{e}"))?;
        }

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
                _ = ping_tick.tick() => {
                    if let Err(e) = ws_send_timeout(
                        &mut ws,
                        Message::Text(r#"{"op":"ping"}"#.to_string().into()),
                    )
                    .await
                    {
                        return Err(format!("账户 WS 心跳发送失败：{e}"));
                    }
                }
                _ = health_tick.tick() => {
                    let now = Instant::now();
                    let (became_degraded, zombie) = {
                        let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
                        let deg = !st.degraded && st.is_degraded_at(now);
                        if deg {
                            st.degraded = true;
                        }
                        (deg, st.is_zombie_at(now))
                    };
                    if became_degraded {
                        let _ = self.events_tx.send(PrivateEvent::ConnectionStateChanged {
                            account_id: self.account_id.clone(),
                            adapter_id: self.id.clone(),
                            status: "degraded".to_string(),
                            degraded: true,
                            error: Some("30s without WS frames".to_string()),
                            ts: now_ms(),
                        });
                        self.publish_live();
                    }
                    if zombie {
                        ws_close_timeout(&mut ws).await;
                        return Err("账户 WS 50 秒无帧，主动重连".to_string());
                    }
                }
                _ = self.stop.notified() => {
                    ws_close_timeout(&mut ws).await;
                    return Ok(());
                }
            }
            if !self.running.load(Ordering::SeqCst) {
                ws_close_timeout(&mut ws).await;
                return Ok(());
            }
        }
    }

    fn mark_ws_disconnected(&self, reason: String) {
        {
            let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_disconnect();
        }
        let _ = self.events_tx.send(PrivateEvent::ConnectionStateChanged {
            account_id: self.account_id.clone(),
            adapter_id: self.id.clone(),
            status: "reconnecting".to_string(),
            degraded: true,
            error: Some(reason),
            ts: now_ms(),
        });
        self.publish_live();
    }

    fn note_ws_frame(&self) {
        let recovered = {
            let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            let was_degraded = st.degraded;
            st.on_frame(Instant::now());
            st.degraded = false;
            was_degraded
        };
        if recovered {
            let _ = self.events_tx.send(PrivateEvent::ConnectionStateChanged {
                account_id: self.account_id.clone(),
                adapter_id: self.id.clone(),
                status: "connected".to_string(),
                degraded: false,
                error: None,
                ts: now_ms(),
            });
            self.publish_live();
        }
    }

    fn on_ws_text(&self, text: &str) {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return;
        };
        let msg_type = v["type"].as_str().unwrap_or("");
        match msg_type {
            "pong" | "subscribed" | "unsubscribed" | "loggedIn" => {
                self.note_ws_frame();
                return;
            }
            "error" => {
                tracing::warn!(
                    account = %self.account_id,
                    msg = v["msg"]
                        .as_str()
                        .or_else(|| v["message"].as_str())
                        .unwrap_or(text),
                    "Ondo Perps private WS error frame"
                );
                return;
            }
            "update" | "snapshot" | "partial" => {}
            _ => return,
        }
        let channel = v["channel"].as_str().unwrap_or("");
        let data = &v["data"];
        match channel {
            "balancePerps" => self.on_balance_frame(data),
            "positionsPerps" => self.on_positions_frame(data),
            "ordersPerps" => self.on_orders_frame(data),
            "fillsPerps" => self.on_fills_frame(data),
            _ => {}
        }
    }

    fn on_balance_frame(&self, data: &Value) {
        let bal_obj = data.as_array().and_then(|a| a.first()).unwrap_or(data);
        let Ok((equity, available, pnl)) = parse_balance(bal_obj) else {
            return;
        };
        self.note_ws_frame();
        {
            let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
            snap.equity_usd = equity;
            snap.available_usd = available;
            snap.pnl_usd = pnl;
        }
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.publish_live();
    }

    fn on_positions_frame(&self, data: &Value) {
        let Some(arr) = data.as_array() else {
            return;
        };
        self.note_ws_frame();
        {
            let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
            snap.positions = merge_ws_positions(&snap.positions, arr);
        }
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.publish_live();
    }

    fn on_orders_frame(&self, data: &Value) {
        let Some(arr) = data.as_array() else {
            return;
        };
        self.note_ws_frame();
        for item in arr {
            let mut info = self.parse_order_object(item);
            if info.origin.is_empty() {
                info.origin = "external".to_string();
            }
            if info.client_order_id.is_empty() {
                info.client_order_id = info.order_id.clone();
            }
            if !info.client_order_id.is_empty() {
                let _ = self
                    .events_tx
                    .send(PrivateEvent::OrderUpdated(Order::from(&info)));
            }
        }
    }

    fn on_fills_frame(&self, data: &Value) {
        let Some(arr) = data.as_array() else {
            return;
        };
        if arr.is_empty() {
            return;
        }
        self.note_ws_frame();
        for f in arr {
            if let Some(fill) = parse_ws_fill(f, &self.id, &self.account_id, &|oid| {
                self.cloid_for_oid(oid)
            }) {
                let _ = self.events_tx.send(PrivateEvent::FillReceived(fill));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ws_fill_event() {
        let f = serde_json::json!({
            "id": "fill_001",
            "orderId": "197ec08e001658690721be129e7fa595",
            "clientOrderId": "cloid-123",
            "market": "AAPL-USD.P",
            "price": "227.50",
            "size": "5.00",
            "side": "buy",
            "fee": "0.57",
            "time": "2026-12-10T12:30:00Z"
        });
        let trade = parse_ws_fill(&f, "ondoperps", "acc1", &|_| None).expect("fill");
        assert_eq!(trade.trade_id, "fill_001");
        assert_eq!(trade.order_id, "197ec08e001658690721be129e7fa595");
        assert_eq!(trade.client_order_id, "cloid-123");
        assert_eq!(trade.symbol, "AAPL-USD.P");
        assert_eq!(trade.side, "buy");
        assert_eq!(trade.price, 227.5);
        assert_eq!(trade.quantity, 5.0);
        assert_eq!(trade.fee, Some(0.57));
        assert_eq!(trade.fee_currency.as_deref(), Some("USD"));
    }

    #[test]
    fn merges_incremental_positions_without_wiping_untouched_symbols() {
        let initial = vec![
            LivePosition {
                symbol: "AAPL-USD.P".into(),
                side: "long".into(),
                qty: 10.0,
                entry_price: 220.0,
                mark_price: 225.0,
                unrealized_pnl: 50.0,
            },
            LivePosition {
                symbol: "NVDA-USD.P".into(),
                side: "short".into(),
                qty: 5.0,
                entry_price: 130.0,
                mark_price: 128.0,
                unrealized_pnl: 10.0,
            },
        ];
        let delta = vec![
            serde_json::json!({
                "market": "NVDA-USD.P",
                "direction": "short",
                "netQuantity": "0",
                "averageEntryPrice": "130.0",
                "markPrice": "128.0",
                "unrealizedPnl": "0"
            }),
            serde_json::json!({
                "market": "BTC-USD.P",
                "direction": "long",
                "netQuantity": "0.5",
                "averageEntryPrice": "95000.0",
                "markPrice": "96000.0",
                "unrealizedPnl": "500.0"
            }),
        ];
        let merged = merge_ws_positions(&initial, &delta);
        assert_eq!(merged.len(), 2);
        assert!(merged.iter().any(|p| p.symbol == "AAPL-USD.P" && p.qty == 10.0));
        assert!(merged.iter().any(|p| p.symbol == "BTC-USD.P" && p.qty == 0.5));
        assert!(!merged.iter().any(|p| p.symbol == "NVDA-USD.P"));
    }
}
