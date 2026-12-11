//! Lighter & RH Lighter private account WebSocket:
//! - Subscribes to `user_stats/{account_index}`, `account_all_positions/{account_index}`,
//!   plus authenticated `account_all_orders/{account_index}` and `account_all_trades/{account_index}`.
//! - Multiplexes outbound `jsonapi/sendtx` RPC frames via `WsRpcHub`.
//! - Keepalive: responds to `{"type":"ping"}` with `{"type":"pong"}`, sends WS
//!   protocol `Message::Ping` every 20s, rotates proactively every 6h to renew
//!   the 7h auth token, and reconnects immediately on `{"type":"shutdown"}`.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use deun_core::{LivePosition, Order, PrivateEvent, TradeInfo};
use futures_util::StreamExt;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use super::LighterAdapter;
use crate::common::{f64_from, id_str, now_ms, to_ms};
use crate::transport::ws::{
    WS_CONNECT_TIMEOUT, WsBackoff, connect_ws, ws_close_timeout, ws_send_timeout,
};

const HEALTH_TICK: Duration = Duration::from_secs(1);
const PING_INTERVAL: Duration = Duration::from_secs(20);
const AUTH_REFRESH_LIFETIME: Duration = Duration::from_secs(6 * 3600);
pub(crate) const LIGHTER_DEGRADED_AFTER: Duration = Duration::from_secs(30);
pub(crate) const LIGHTER_SILENCE_DISCONNECT: Duration = Duration::from_secs(50);

/// Merge a Lighter `account_all_positions` `positions` map/array into `existing`.
pub(crate) fn merge_ws_positions(
    existing: &mut Vec<LivePosition>,
    positions_val: &Value,
    symbol_for: &dyn Fn(u64) -> String,
    is_snapshot: bool,
) -> Option<f64> {
    if is_snapshot {
        let (positions, pnl) = parse_ws_positions(positions_val, symbol_for);
        *existing = positions;
        return pnl;
    }
    let entries: Vec<(Option<&str>, &Value)> = if let Some(map) = positions_val.as_object() {
        map.iter().map(|(k, v)| (Some(k.as_str()), v)).collect()
    } else if let Some(arr) = positions_val.as_array() {
        arr.iter().map(|v| (None, v)).collect()
    } else {
        return Some(existing.iter().map(|p| p.unrealized_pnl).sum());
    };
    if entries.is_empty() {
        return Some(existing.iter().map(|p| p.unrealized_pnl).sum());
    }
    for (key_opt, p) in entries {
        let symbol = p["symbol"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .or_else(|| {
                p.get("market_id")
                    .or_else(|| p.get("market_index"))
                    .and_then(|m| {
                        m.as_u64()
                            .or_else(|| m.as_str().and_then(|s| s.parse::<u64>().ok()))
                    })
                    .or_else(|| key_opt.and_then(|k| k.parse::<u64>().ok()))
                    .map(symbol_for)
            })
            .unwrap_or_default();
        if symbol.is_empty() {
            continue;
        }
        let qty_raw = f64_from(&p["position"]);
        if qty_raw == 0.0 {
            existing.retain(|pos| pos.symbol != symbol);
            continue;
        }
        let sign = p["sign"]
            .as_i64()
            .unwrap_or(if qty_raw >= 0.0 { 1 } else { -1 });
        let qty = qty_raw.abs();
        let entry = f64_from(&p["avg_entry_price"]);
        let value = f64_from(&p["position_value"]);
        let mark = if qty > 0.0 && value != 0.0 {
            value / qty
        } else {
            entry
        };
        let upnl = f64_from(&p["unrealized_pnl"]);
        let next = LivePosition {
            symbol: symbol.clone(),
            side: if sign >= 0 {
                "long".to_string()
            } else {
                "short".to_string()
            },
            qty,
            entry_price: entry,
            mark_price: mark,
            unrealized_pnl: upnl,
        };
        if let Some(slot) = existing.iter_mut().find(|pos| pos.symbol == symbol) {
            *slot = next;
        } else {
            existing.push(next);
        }
    }
    Some(existing.iter().map(|p| p.unrealized_pnl).sum())
}

pub(crate) fn parse_user_stats(v: &Value) -> Option<(f64, f64)> {
    let stats = v.get("stats")?;
    if stats.is_null() {
        return None;
    }
    let total = stats
        .get("total_stats")
        .filter(|t| t.is_object())
        .unwrap_or(stats);
    let equity = f64_from(&total["portfolio_value"]);
    let available = f64_from(&total["available_balance"]);
    Some((equity, available))
}

pub(crate) fn parse_ws_positions(
    positions_val: &Value,
    symbol_for: &dyn Fn(u64) -> String,
) -> (Vec<LivePosition>, Option<f64>) {
    let mut out = Vec::new();
    let mut pnl_sum = 0.0;
    let mut pnl_known = true;
    let items: Vec<&Value> = if let Some(map) = positions_val.as_object() {
        map.values().collect()
    } else if let Some(arr) = positions_val.as_array() {
        arr.iter().collect()
    } else {
        return (out, Some(0.0));
    };
    for p in items {
        let qty_raw = f64_from(&p["position"]);
        if qty_raw == 0.0 {
            continue;
        }
        let symbol = p["symbol"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .or_else(|| {
                p.get("market_id")
                    .or_else(|| p.get("market_index"))
                    .and_then(|m| {
                        m.as_u64()
                            .or_else(|| m.as_str().and_then(|s| s.parse::<u64>().ok()))
                    })
                    .map(symbol_for)
            })
            .unwrap_or_default();
        let sign = p["sign"]
            .as_i64()
            .unwrap_or(if qty_raw >= 0.0 { 1 } else { -1 });
        let qty = qty_raw.abs();
        let entry = f64_from(&p["avg_entry_price"]);
        let value = f64_from(&p["position_value"]);
        let mark = if qty > 0.0 && value != 0.0 {
            value / qty
        } else {
            entry
        };
        let upnl = f64_from(&p["unrealized_pnl"]);
        if p["unrealized_pnl"].is_number()
            || p["unrealized_pnl"]
                .as_str()
                .is_some_and(|s| s.trim().parse::<f64>().is_ok())
        {
            pnl_sum += upnl;
        } else {
            pnl_known = false;
        }
        out.push(LivePosition {
            symbol,
            side: if sign >= 0 {
                "long".to_string()
            } else {
                "short".to_string()
            },
            qty,
            entry_price: entry,
            mark_price: mark,
            unrealized_pnl: upnl,
        });
    }
    (out, pnl_known.then_some(pnl_sum))
}

impl LighterAdapter {
    async fn ws_subscriptions(&self) -> Vec<String> {
        let idx = self.account_index;
        let mut subs = vec![
            serde_json::json!({
                "type": "subscribe",
                "channel": format!("user_stats/{idx}"),
            })
            .to_string(),
            serde_json::json!({
                "type": "subscribe",
                "channel": format!("account_all_positions/{idx}"),
            })
            .to_string(),
        ];
        if let Ok(token) = self.signer.auth_token_async().await {
            subs.push(
                serde_json::json!({
                    "type": "subscribe",
                    "channel": format!("account_all_orders/{idx}"),
                    "auth": token,
                })
                .to_string(),
            );
            subs.push(
                serde_json::json!({
                    "type": "subscribe",
                    "channel": format!("account_all_trades/{idx}"),
                    "auth": token,
                })
                .to_string(),
            );
        }
        subs
    }

    pub(crate) async fn ws_loop(&self) {
        let mut backoff = WsBackoff::new();
        while self.running.load(Ordering::SeqCst) {
            let started = Instant::now();
            let outcome = self.ws_once().await;
            self.ws_rpc.detach("Lighter 私有 WS 已断开");
            if !self.running.load(Ordering::SeqCst) {
                break;
            }
            backoff.maybe_reset(started.elapsed());
            let (reason, fast_reconnect) = match outcome {
                Ok(()) => ("意外结束".to_string(), false),
                Err((e, fast)) => (e, fast),
            };
            let wait = if fast_reconnect {
                Duration::from_millis(500)
            } else {
                backoff.next_delay()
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

    async fn ws_once(&self) -> Result<(), (String, bool)> {
        let url = self.network.ws_url();
        let (mut ws, _) = connect_ws(url, WS_CONNECT_TIMEOUT, "lighter-private-ws")
            .await
            .map_err(|e| (format!("账户 WS 连接失败：{e}"), false))?;
        self.ws_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .on_connect(Instant::now());
        self.poll_account_force().await;
        for sub in self.ws_subscriptions().await {
            ws_send_timeout(&mut ws, Message::Text(sub.into()))
                .await
                .map_err(|e| (format!("账户 WS 订阅失败：{e}"), false))?;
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
        let mut auth_refresh = tokio::time::interval(AUTH_REFRESH_LIFETIME);
        auth_refresh.tick().await;

        loop {
            tokio::select! {
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            if let Some(reply) = self.on_ws_text(&text)?
                                && let Err(e) = ws_send_timeout(&mut ws, Message::Text(reply.into())).await
                            {
                                self.ws_rpc.detach("Lighter 私有 WS 心跳回复超时");
                                return Err((format!("账户 WS 心跳回复发送失败：{e}"), false));
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            self.note_ws_frame();
                            if let Err(e) = ws_send_timeout(&mut ws, Message::Pong(payload)).await {
                                self.ws_rpc.detach("Lighter 私有 WS Pong 发送超时");
                                return Err((format!("账户 WS Pong 发送失败：{e}"), false));
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {
                            self.note_ws_frame();
                        }
                        Some(Ok(Message::Close(_))) => {
                            return Err(("服务端关闭连接".to_string(), false));
                        }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => return Err((format!("账户 WS 读取失败：{e}"), false)),
                        None => return Err(("账户 WS 已关闭".to_string(), false)),
                    }
                }
                outbound = rpc_rx.recv() => {
                    if let Some(frame) = outbound
                        && let Err(e) = ws_send_timeout(&mut ws, Message::Text(frame.into())).await
                    {
                        self.ws_rpc.detach("Lighter 私有 WS RPC 发送超时");
                        return Err((format!("账户 WS RPC 发送失败：{e}"), false));
                    }
                }
                _ = ping_tick.tick() => {
                    if let Err(e) = ws_send_timeout(&mut ws, Message::Ping(Vec::new().into())).await {
                        self.ws_rpc.detach("Lighter 私有 WS 心跳发送超时");
                        return Err((format!("账户 WS 心跳发送失败：{e}"), false));
                    }
                }
                _ = auth_refresh.tick() => {
                    self.ws_rpc.detach("Lighter 认证令牌满 6 小时轮换");
                    ws_close_timeout(&mut ws).await;
                    return Err(("认证令牌满 6 小时，主动无缝重连续签".to_string(), true));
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
                        self.ws_rpc.detach("Lighter 私有 WS 僵尸连接重连");
                        ws_close_timeout(&mut ws).await;
                        return Err(("账户 WS 50 秒无帧，主动重连".to_string(), false));
                    }
                }
                _ = self.stop.notified() => {
                    self.ws_rpc.detach("Lighter 私有 WS 已停止");
                    ws_close_timeout(&mut ws).await;
                    return Ok(());
                }
            }
            if !self.running.load(Ordering::SeqCst) {
                self.ws_rpc.detach("Lighter 私有 WS 已停止");
                ws_close_timeout(&mut ws).await;
                return Ok(());
            }
        }
    }

    fn on_ws_text(&self, text: &str) -> Result<Option<String>, (String, bool)> {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return Ok(None);
        };
        if let Some(id_val) = v.get("id") {
            let rid = id_str(id_val);
            if !rid.is_empty() && self.ws_rpc.resolve(&rid, v.clone()) {
                self.note_ws_frame();
                return Ok(None);
            }
        }
        let msg_type = v["type"].as_str().unwrap_or("");
        match msg_type {
            "ping" => {
                self.note_ws_frame();
                return Ok(Some(r#"{"type":"pong"}"#.to_string()));
            }
            "pong" | "connected" => {
                self.note_ws_frame();
                return Ok(None);
            }
            "shutdown" => {
                return Err(("服务端通知 shutdown，立即重连".to_string(), true));
            }
            "subscribed/user_stats" | "update/user_stats" => {
                self.on_user_stats_frame(&v);
            }
            "subscribed/account_all_positions" | "update/account_all_positions" => {
                self.on_positions_frame(&v, msg_type.starts_with("subscribed/"));
            }
            "subscribed/account_all_orders" | "update/account_all_orders" => {
                self.on_orders_frame(&v);
            }
            "subscribed/account_all_trades" | "update/account_all_trades" => {
                self.on_trades_frame(&v);
            }
            _ => {}
        }
        Ok(None)
    }

    fn on_user_stats_frame(&self, v: &Value) {
        let Some((equity, available)) = parse_user_stats(v) else {
            return;
        };
        self.note_ws_frame();
        {
            let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
            snap.equity = equity;
            snap.available = available;
        }
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.publish_live();
    }

    fn on_positions_frame(&self, v: &Value, is_snapshot: bool) {
        let Some(pos_val) = v.get("positions") else {
            return;
        };
        self.note_ws_frame();
        {
            let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
            let pnl = merge_ws_positions(
                &mut snap.positions,
                pos_val,
                &|id| self.symbol_for(id),
                is_snapshot,
            );
            snap.pnl = pnl;
        }
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.publish_live();
    }

    fn on_orders_frame(&self, v: &Value) {
        let Some(orders_map) = v["orders"].as_object() else {
            return;
        };
        self.note_ws_frame();
        for list in orders_map.values() {
            if let Some(arr) = list.as_array() {
                for item in arr {
                    let info = self.parse_order_object(item, "");
                    if !info.client_order_id.is_empty() || !info.order_id.is_empty() {
                        let _ = self.events_tx.send(PrivateEvent::OrderUpdated(Order::from(&info)));
                    }
                }
            }
        }
    }

    fn on_trades_frame(&self, v: &Value) {
        let Some(trades_map) = v["trades"].as_object() else {
            return;
        };
        self.note_ws_frame();
        for (mid_str, list) in trades_map {
            let sym_fallback = mid_str
                .parse::<u64>()
                .map(|id| self.symbol_for(id))
                .unwrap_or_default();
            if let Some(arr) = list.as_array() {
                for t in arr {
                    let qty = f64_from(&t["size"]);
                    if qty <= 0.0 {
                        continue;
                    }
                    let ask_acc = t["ask_account_id"].as_u64();
                    let bid_acc = t["bid_account_id"].as_u64();
                    let (side, order_id) = if ask_acc == Some(self.account_index) {
                        ("sell", id_str(&t["ask_id"]))
                    } else if bid_acc == Some(self.account_index) {
                        ("buy", id_str(&t["bid_id"]))
                    } else {
                        let is_ask = t["is_maker_ask"].as_bool().unwrap_or(false);
                        (if is_ask { "sell" } else { "buy" }, id_str(&t["trade_id"]))
                    };
                    let cloid = self
                        .cloid_for_oid(&order_id)
                        .unwrap_or_else(|| order_id.clone());
                    let symbol = t["symbol"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(|s| s.to_string())
                        .unwrap_or_else(|| sym_fallback.clone());
                    let fill = TradeInfo {
                        trade_id: id_str(&t["trade_id"]),
                        exchange_id: self.id.clone(),
                        order_id,
                        client_order_id: cloid,
                        account_id: self.account_id.clone(),
                        symbol,
                        side: side.to_string(),
                        price: f64_from(&t["price"]),
                        quantity: qty,
                        fee: None,
                        fee_currency: Some(self.network.currency().to_string()),
                        timestamp: t["timestamp"].as_i64().map(to_ms).unwrap_or_else(now_ms),
                    };
                    let _ = self.events_tx.send(PrivateEvent::FillReceived(fill));
                }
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
    fn parse_user_stats_and_incremental_positions_merge() {
        let frame = serde_json::json!({
            "stats": {
                "total_stats": {
                    "portfolio_value": "1234.5",
                    "available_balance": "900.25"
                }
            }
        });
        assert_eq!(parse_user_stats(&frame), Some((1234.5, 900.25)));

        let mut existing = vec![LivePosition {
            symbol: "BTC".into(),
            side: "long".into(),
            qty: 0.1,
            entry_price: 90_000.0,
            mark_price: 91_000.0,
            unrealized_pnl: 100.0,
        }];
        let delta = serde_json::json!({
            "2": {
                "symbol": "ETH",
                "position": "1.5",
                "sign": -1,
                "avg_entry_price": "3000",
                "position_value": "4500",
                "unrealized_pnl": "-15"
            }
        });
        let pnl = merge_ws_positions(&mut existing, &delta, &|id| format!("m-{id}"), false);
        assert_eq!(existing.len(), 2);
        assert_eq!(pnl, Some(85.0));
    }
}
