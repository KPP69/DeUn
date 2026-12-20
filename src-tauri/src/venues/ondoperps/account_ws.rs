//! Ondo Perps private account WebSocket (`wss://api.ondoperps.xyz/ws`):
//! - Authenticates with signed `{"op":"login",...}` and awaits `{"type":"loggedIn"}`.
//! - Subscribes to `balancePerps`, `positionsPerps`, `ordersPerps`, and `fillsPerps`.
//! - Sends `{"op":"ping"}` every 20s (beats 30s WS_DEGRADED_AFTER; server idle timeout is 180s).
//! - Shares `AccountWsLifecycle` for degraded/zombie detection and REST fallback.

use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

use super::rest::{parse_balance, parse_position, try_parse_position};
use super::stream::ONDOPERPS_WS_URL;
use super::OndoPerpsAdapter;
use crate::core::types::{LivePosition, TradeInfo};
use crate::core::util::{f64_from, now_ms, parse_finite_f64};
use crate::venues::common::{
    id_str, run_private_ws_loop, sync_orders_on_reconnect, to_ms, AccountWsLifecycle,
    PrivateWsHandler, PrivateWsPing,
};

const HEALTH_TICK: Duration = Duration::from_secs(1);
const PING_INTERVAL: Duration = Duration::from_secs(20);
const LOGIN_TIMEOUT: Duration = Duration::from_secs(10);

fn parse_fill_ts(f: &Value) -> i64 {
    if let Some(s) = f["time"].as_str() {
        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
            return dt.timestamp_millis();
        }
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

/// Replace existing positions with a full WS `"snapshot"`/`"partial"` frame:
/// any symbol omitted from the snapshot is dropped (prevents retaining phantom
/// closed positions after reconnect). Strictly parses each row via
/// `try_parse_position` so corrupt/non-finite `netQuantity` rejects the frame
/// instead of silently dropping live positions.
pub(crate) fn replace_ws_positions(arr: &[Value]) -> Result<Vec<LivePosition>, String> {
    let mut next = Vec::with_capacity(arr.len());
    for p in arr {
        if let Some(pos) = try_parse_position(p)? {
            if let Some(slot) = next.iter_mut().find(|x: &&mut LivePosition| x.symbol == pos.symbol) {
                *slot = pos;
            } else {
                next.push(pos);
            }
        }
    }
    Ok(next)
}

/// Merge incoming `positionsPerps` rows into existing positions by symbol:
/// `netQuantity == 0` removes that symbol; non-zero upserts it; untouched symbols
/// are preserved (for incremental `"update"` WS frames).
pub(crate) fn merge_ws_positions(existing: &[LivePosition], arr: &[Value]) -> Vec<LivePosition> {
    let mut merged = existing.to_vec();
    for p in arr {
        let sym = p["market"].as_str().unwrap_or("");
        if sym.is_empty() {
            continue;
        }
        let Some(qty) = parse_finite_f64(&p["netQuantity"]) else {
            continue;
        };
        if qty.abs() == 0.0 {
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
        run_private_ws_loop(self).await;
    }

    async fn login_ws(&self, ws: &mut crate::net::ws::WsStream) -> Result<bool, (String, bool)> {
        // Authenticate via signed login frame and wait for loggedIn confirmation.
        let login = self.signer.ws_login_frame(super::sign::adjusted_now_ms());
        crate::net::ws::ws_send_timeout(ws, Message::Text(login.into()))
            .await
            .map_err(|e| (format!("账户 WS 登录发送失败：{e}"), false))?;

        let login_deadline = Instant::now() + LOGIN_TIMEOUT;
        loop {
            let rem = login_deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(("账户 WS 登录确认超时".to_string(), false));
            }
            let frame = tokio::select! {
                _ = self.stop.notified() => {
                    crate::net::ws::ws_close_timeout(ws).await;
                    return Ok(false);
                }
                res = tokio::time::timeout(rem, ws.next()) => {
                    res.map_err(|_| ("账户 WS 登录确认超时".to_string(), false))?
                }
            };
            match frame {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(v) = serde_json::from_str::<Value>(&text) {
                        match v["type"].as_str().unwrap_or("") {
                            "loggedIn" => return Ok(true),
                            "error" => {
                                let msg = v["msg"]
                                    .as_str()
                                    .or_else(|| v["message"].as_str())
                                    .unwrap_or(&text);
                                super::sign::sync_clock_from_error_msg(msg);
                                return Err((format!("账户 WS 登录失败：{msg}"), false));
                            }
                            _ => {}
                        }
                    }
                }
                Some(Ok(Message::Ping(p))) => {
                    let _ = crate::net::ws::ws_send_timeout(ws, Message::Pong(p)).await;
                }
                Some(Err(e)) => return Err((format!("账户 WS 登录读取失败：{e}"), false)),
                None => return Err(("账户 WS 登录前连接已关闭".to_string(), false)),
                _ => {}
            }
        }
    }

    fn on_ws_text(&self, text: &str) {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return;
        };
        let msg_type = v["type"].as_str().unwrap_or("");
        match msg_type {
            "pong" | "subscribed" | "unsubscribed" | "loggedIn" => {
                self.note_ws_heartbeat();
                return;
            }
            "error" => {
                self.log(
                    "error",
                    format!(
                        "[私有 WS] {} 报错：{}",
                        self.account_tag(),
                        v["msg"]
                            .as_str()
                            .or_else(|| v["message"].as_str())
                            .unwrap_or(text)
                    ),
                );
                return;
            }
            "update" | "snapshot" | "partial" => {}
            _ => return,
        }
        let is_snapshot = matches!(msg_type, "snapshot" | "partial");
        let channel = v["channel"].as_str().unwrap_or("");
        let data = &v["data"];
        let recv = Instant::now();
        match channel {
            "balancePerps" => self.on_balance_frame(data, recv),
            "positionsPerps" => self.on_positions_frame(data, is_snapshot, recv),
            "ordersPerps" => self.on_orders_frame(data),
            "fillsPerps" => self.on_fills_frame(data, is_snapshot),
            _ => {}
        }
    }

    fn on_balance_frame(&self, data: &Value, recv: Instant) {
        let bal_obj = data.as_array().and_then(|a| a.first()).unwrap_or(data);
        let Ok((equity, available, pnl)) = parse_balance(bal_obj) else {
            return;
        };
        self.note_ws_heartbeat();
        // Merge only balance fields into the existing `self.live` entry so
        // balance-only frames never overwrite fresh fill-updated `live.positions`
        // and never reset fill deduplication via `orders.note_snapshot`.
        let published = {
            let (ws_healthy, degraded) = {
                let st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
                (st.is_healthy(), st.degraded)
            };
            let ok = self.rest_ok.load(std::sync::atomic::Ordering::SeqCst) || ws_healthy;
            let latency_ms = crate::venues::common::latency_ms_from(&self.last_rest_rtt);
            let mut map = crate::core::util::write_recover(&self.live);
            if !self.running.load(std::sync::atomic::Ordering::Acquire) {
                return;
            }
            {
                let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                snap.equity_usd = equity;
                snap.available_usd = available;
                snap.pnl_usd = pnl;
            }
            let prev_err = self.last_error.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let status = crate::core::util::live_status(ok, prev_err.is_some()).to_string();
            if let Some(entry) = map.get_mut(&self.account_id) {
                entry.equity_usd = equity;
                entry.available_usd = Some(available);
                entry.pnl_usd = Some(pnl);
                entry.status = status;
                entry.latency_ms = latency_ms;
                entry.source = if ws_healthy { "ws" } else { "rest" }.to_string();
                entry.degraded = degraded;
                entry.error = prev_err;
                entry.ts = now_ms();
                Some(entry.clone())
            } else {
                None
            }
        };
        if let Some(live) = published {
            self.bus.publish(crate::bus::AppEvent::AccountLive(live));
        } else {
            self.publish_live("ws");
        }
        self.maybe_log_first_frame(recv);
    }

    fn on_positions_frame(&self, data: &Value, is_snapshot: bool, recv: Instant) {
        let Some(arr) = data.as_array() else {
            return;
        };
        let replaced_snapshot = if is_snapshot {
            match replace_ws_positions(arr) {
                Ok(pos) => Some(pos),
                Err(_) => return,
            }
        } else {
            None
        };
        let latency_ms = crate::venues::common::latency_ms_from(&self.last_rest_rtt);
        let source = "ws".to_string();
        let degraded = false;
        let ok = true;

        let live = {
            let mut map = crate::core::util::write_recover(&self.live);
            if !self.running.load(std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            if !self.reconcile.accept_snapshot(&self.account_id, recv) {
                return;
            }
            let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
            let positions = if let Some(pos) = replaced_snapshot {
                pos
            } else {
                let base = map
                    .get(&self.account_id)
                    .map(|e| e.positions.as_slice())
                    .unwrap_or(snap.positions.as_slice());
                merge_ws_positions(base, arr)
            };
            snap.positions = positions.clone();
            let (equity_usd, available_usd, pnl_usd) =
                (snap.equity_usd, snap.available_usd, snap.pnl_usd);
            drop(snap);

            let status = crate::core::util::live_status(ok, false).to_string();
            let live = crate::core::types::AccountLive {
                account_id: self.account_id.clone(),
                adapter_id: self.id.clone(),
                wallet_key: None,
                status,
                latency_ms,
                equity_usd,
                available_usd: Some(available_usd),
                pnl_usd: Some(pnl_usd),
                currency: "USD".to_string(),
                positions,
                source,
                degraded,
                error: None,
                ts: now_ms(),
            };
            map.insert(self.account_id.clone(), live.clone());
            *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
            live
        };
        self.note_ws_frame();
        self.orders.note_snapshot(&self.account_id, recv);
        self.bus.publish(crate::bus::AppEvent::AccountLive(live));
        self.maybe_log_first_frame(recv);
    }

    fn on_orders_frame(&self, data: &Value) {
        if !self.running.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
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
                self.orders.apply_query(&info);
            }
        }
    }

    fn on_fills_frame(&self, data: &Value, is_snapshot: bool) {
        if !self.running.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let Some(arr) = data.as_array() else {
            return;
        };
        if arr.is_empty() {
            return;
        }
        self.note_ws_frame();
        let now = Instant::now();
        let mut parsed_fills: Vec<TradeInfo> = Vec::with_capacity(arr.len());
        let mut by_cloid: Vec<(String, Vec<TradeInfo>)> = Vec::new();
        for f in arr {
            if let Some(fill) = parse_ws_fill(f, &self.id, &self.account_id, &|oid| {
                self.orders
                    .get_by_account_oid(&self.account_id, oid)
                    .map(|o| o.client_order_id)
            }) {
                parsed_fills.push(fill.clone());
                match by_cloid
                    .iter_mut()
                    .find(|(c, _)| *c == fill.client_order_id)
                {
                    Some((_, v)) => v.push(fill),
                    None => by_cloid.push((fill.client_order_id.clone(), vec![fill])),
                }
            }
        }
        for (cloid, v) in by_cloid {
            self.orders.append_fills(&cloid, v);
        }
        let mut any_applied = false;
        for f in &parsed_fills {
            let trade_key = if !f.trade_id.is_empty() {
                f.trade_id.clone()
            } else {
                format!("{}:{}", f.timestamp, f.quantity.to_bits())
            };
            let delta = self.orders.note_applied_trade_fill(
                &self.account_id,
                &f.order_id,
                &trade_key,
                f.quantity,
            );
            if !is_snapshot && delta > 1e-12 && self.orders.fill_fresh(&self.account_id, now) {
                any_applied = true;
                if let Some(sync) = self.sync.as_deref() {
                    if let Some(live) =
                        sync.apply_fill(&self.account_id, &f.symbol, &f.side, delta, f.price)
                    {
                        self.bus.publish(crate::bus::AppEvent::AccountLive(live));
                    }
                }
            }
        }
        if !is_snapshot && any_applied {
            self.reconcile.note_fill(&self.account_id);
        }
    }

    fn maybe_log_first_frame(&self, recv: Instant) {
        let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(sess) = st.session.as_mut() {
            if sess.first_frame_ms.is_none() {
                let connect_ms = recv.saturating_duration_since(sess.connected_at).as_millis();
                sess.first_frame_ms = Some(connect_ms);
                let apply_ms = recv.elapsed().as_millis();
                drop(st);
                self.log(
                    "debug",
                    format!(
                        "[私有 WS] {} 首帧：连接后 {connect_ms}ms，帧到持仓 {apply_ms}ms",
                        self.account_tag()
                    ),
                );
            }
        }
    }

}

#[async_trait::async_trait]
impl PrivateWsHandler for OndoPerpsAdapter {
    fn ws_url(&self) -> &str {
        ONDOPERPS_WS_URL
    }
    fn running_flag(&self) -> &AtomicBool {
        &self.running
    }
    fn stop_notify(&self) -> &tokio::sync::Notify {
        &self.stop
    }
    fn ws_bus(&self) -> &crate::bus::EventBus {
        &self.bus
    }
    fn ws_venue_label(&self) -> &'static str {
        "Ondo Perps"
    }
    fn ping_mode(&self) -> PrivateWsPing {
        PrivateWsPing::Text(r#"{"op":"ping"}"#)
    }
    fn ping_interval(&self) -> Duration {
        PING_INTERVAL
    }
    fn health_tick_interval(&self) -> Duration {
        HEALTH_TICK
    }
    async fn on_ws_connected(
        &self,
        ws: &mut crate::net::ws::WsStream,
    ) -> Result<bool, (String, bool)> {
        self.login_ws(ws).await
    }
    async fn baseline_sync(&self, attempt: u32) {
        self.poll_account_force().await;
        sync_orders_on_reconnect(
            self,
            &self.orders,
            self.sync.as_deref(),
            &self.bus,
            &self.account_id,
            attempt,
            self.check_cool().is_ok(),
        )
        .await;
    }
    async fn build_subscriptions(&self) -> Vec<String> {
        Self::private_subscriptions().into_iter().collect()
    }
    fn on_ws_text_frame(&self, text: &str) -> Result<Option<String>, (String, bool)> {
        self.on_ws_text(text);
        Ok(None)
    }
    fn on_ws_control_frame(&self) {
        self.note_ws_heartbeat();
    }
}

impl AccountWsLifecycle for OndoPerpsAdapter {
    fn ws_state_lock(&self) -> &std::sync::Mutex<crate::venues::common::AccountWsState> {
        &self.ws_state
    }
    fn live_map_ref(
        &self,
    ) -> &std::sync::RwLock<std::collections::HashMap<String, crate::core::types::AccountLive>> {
        &self.live
    }
    fn last_error_lock(&self) -> &std::sync::Mutex<Option<String>> {
        &self.last_error
    }
    fn ws_running_flag(&self) -> &AtomicBool {
        &self.running
    }
    fn ws_bus_ref(&self) -> &crate::bus::EventBus {
        &self.bus
    }
    fn ws_account_id(&self) -> &str {
        &self.account_id
    }
    fn ws_account_tag(&self) -> String {
        self.account_tag()
    }
    fn ws_log(&self, level: &str, msg: String) {
        self.log(level, msg);
    }
    fn ws_publish_live(&self, source: &'static str) {
        self.publish_live(source);
    }
    fn ws_reconnect_notify(&self) -> Option<std::sync::Arc<tokio::sync::Notify>> {
        Some(
            self.ws_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .reconnect_notify(),
        )
    }
    fn ws_patch_live_status(&self, source: &'static str) {
        self.patch_live_status(Some(source));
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
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: None,
            },
            LivePosition {
                symbol: "NVDA-USD.P".into(),
                side: "short".into(),
                qty: 5.0,
                entry_price: 130.0,
                mark_price: 128.0,
                unrealized_pnl: 10.0,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: None,
            },
        ];
        // Update NVDA to 0 (closed) and add BTC; AAPL is omitted (incremental) and must survive.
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

    #[test]
    fn fills_update_live_and_grace_and_balance_preserves_positions() {
        let signer = std::sync::Arc::new(
            super::super::sign::OndoPerpsSigner::new("ondoKeyId_t", "ondoApiSecret_s").unwrap(),
        );
        let sync = std::sync::Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let orders = std::sync::Arc::new(crate::store::orders::OrderStore::new());
        let reconcile = std::sync::Arc::new(crate::reconcile::ReconcileState::new());
        let adapter = OndoPerpsAdapter::new(
            "ondoperps",
            "acc-ondo-1".into(),
            signer,
            crate::bus::EventBus::new(16),
            live.clone(),
            orders,
            reconcile.clone(),
        )
        .with_sync(sync);

        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);
        // Seed initial flat live entry & healthy WS state.
        adapter.ws_state.lock().unwrap().on_connect(Instant::now());
        adapter.ws_state.lock().unwrap().degraded = false;
        adapter.publish_live("ws");
        assert!(!reconcile.in_grace("acc-ondo-1"));

        // Live fill arrives -> applies to live.positions and activates grace window.
        let fill_frame = serde_json::json!([{
            "id": "fill_101",
            "orderId": "197ec08e001658690721be129e7fa595",
            "clientOrderId": "cloid-101",
            "market": "AAPL-USD.P",
            "price": "227.50",
            "size": "3.0",
            "side": "buy",
            "fee": "0.10",
            "time": "2026-12-10T12:30:00Z"
        }]);
        adapter.on_fills_frame(&fill_frame, false);
        assert!(reconcile.in_grace("acc-ondo-1"));
        {
            let map = live.read().unwrap();
            let pos = &map.get("acc-ondo-1").unwrap().positions;
            assert_eq!(pos.len(), 1);
            assert_eq!(pos[0].symbol, "AAPL-USD.P");
            assert!((pos[0].qty - 3.0).abs() < 1e-9);
        }

        // Balance-only frame must update equity/available/pnl WITHOUT wiping live.positions
        // and WITHOUT resetting fill dedup via `orders.note_snapshot`.
        let bal_frame = serde_json::json!({
            "walletBalance": "5000.00",
            "unrealizedPnl": "25.00",
            "marginBalance": "5025.00",
            "availableMargin": "4200.00"
        });
        adapter.on_balance_frame(&bal_frame, Instant::now());
        {
            let map = live.read().unwrap();
            let entry = map.get("acc-ondo-1").unwrap();
            assert!((entry.equity_usd - 5025.0).abs() < 1e-9);
            assert_eq!(entry.available_usd, Some(4200.0));
            assert_eq!(entry.pnl_usd, Some(25.0));
            assert_eq!(entry.positions.len(), 1, "balance frame must preserve live positions");
            assert!((entry.positions[0].qty - 3.0).abs() < 1e-9);
        }

        // Replaying the same fill must still be deduplicated (proving balance frame didn't reset dedup).
        adapter.on_fills_frame(&fill_frame, false);
        {
            let map = live.read().unwrap();
            let pos = &map.get("acc-ondo-1").unwrap().positions;
            assert!((pos[0].qty - 3.0).abs() < 1e-9, "replayed fill must be deduplicated");
        }

        // Positions WS frame must advance reconcile watermark so older REST polls are rejected.
        let earlier = Instant::now();
        let recv = earlier + Duration::from_millis(5);
        adapter.on_positions_frame(&serde_json::json!([]), true, recv);
        assert!(!reconcile.accept_snapshot("acc-ondo-1", earlier));
        assert!(reconcile.accept_snapshot("acc-ondo-1", recv + Duration::from_millis(1)));
    }

    #[test]
    fn note_ws_frame_recovery_preserves_positions_and_snapshot_fills_seed_dedup() {
        let signer = std::sync::Arc::new(
            super::super::sign::OndoPerpsSigner::new("ondoKeyId_t", "ondoApiSecret_s").unwrap(),
        );
        let sync = std::sync::Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let orders = std::sync::Arc::new(crate::store::orders::OrderStore::new());
        let reconcile = std::sync::Arc::new(crate::reconcile::ReconcileState::new());
        let adapter = OndoPerpsAdapter::new(
            "ondoperps",
            "acc-ondo-2".into(),
            signer,
            crate::bus::EventBus::new(16),
            live.clone(),
            orders.clone(),
            reconcile.clone(),
        )
        .with_sync(sync);

        // Seed `live` with a fill-derived position while `adapter.snapshot` is empty.
        live.write().unwrap().insert(
            "acc-ondo-2".to_string(),
            crate::core::types::AccountLive {
                status: "degraded".to_string(),
                available_usd: Some(4000.0),
                degraded: true,
                ts: now_ms(),
                ..crate::venues::common::test_support::test_live(
                    "acc-ondo-2",
                    "ondoperps",
                    "USD",
                    5000.0,
                    vec![LivePosition {
                        is_isolated: Some(false),
                        leverage: Some(5.0),
                        ..crate::venues::common::test_support::test_pos(
                            "AAPL-USD.P", "long", 2.0, 225.0, 226.0,
                        )
                    }],
                )
            },
        );
        {
            let mut st = adapter.ws_state.lock().unwrap();
            st.on_connect(Instant::now());
            st.degraded = true;
        }

        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);
        // Degraded recovery must patch in place without wiping `live.positions`.
        adapter.note_ws_frame();
        {
            let map = live.read().unwrap();
            let entry = map.get("acc-ondo-2").unwrap();
            assert!(!entry.degraded);
            assert_eq!(entry.source, "ws");
            assert_eq!(entry.status, "connected");
            assert_eq!(entry.positions.len(), 1);
            assert!((entry.positions[0].qty - 2.0).abs() < 1e-12);
        }

        // Snapshot fill must seed `note_applied_trade_fill` WITHOUT applying to `sync` or
        // activating grace, so a subsequent live replay of the same trade is deduplicated.
        let snap_fill = serde_json::json!([{
            "id": "fill_snap_1",
            "orderId": "ord-snap-1",
            "clientOrderId": "cloid-snap-1",
            "market": "AAPL-USD.P",
            "price": "226.00",
            "size": "5.0",
            "side": "buy",
            "fee": "0.10",
            "time": "2026-12-10T12:30:00Z"
        }]);
        adapter.on_fills_frame(&snap_fill, true);
        assert!(!reconcile.in_grace("acc-ondo-2"));
        assert!(
            (live.read().unwrap().get("acc-ondo-2").unwrap().positions[0].qty - 2.0).abs() < 1e-12,
            "snapshot fill must not apply to sync"
        );
        // Replay as live update: already seeded by snapshot, so delta == 0 and qty remains 2.0.
        adapter.on_fills_frame(&snap_fill, false);
        assert!(!reconcile.in_grace("acc-ondo-2"));
        assert!(
            (live.read().unwrap().get("acc-ondo-2").unwrap().positions[0].qty - 2.0).abs() < 1e-12,
            "live replay of snapshot-seeded fill must be deduplicated"
        );
    }

    proptest::proptest! {
        /// P0-12 invariant: `"snapshot"` replacement (`replace_ws_positions`) drops
        /// omitted closed positions completely (no phantom positions), while
        /// `"update"` (`merge_ws_positions`) preserves untouched symbols.
        #[test]
        fn prop_ondo_ws_snapshot_replaces_and_update_merges(
            keep_qty in 0.1f64..100.0,
            drop_qty in 0.1f64..100.0,
        ) {
            let existing = vec![
                LivePosition {
                    symbol: "AAPL-USD.P".into(),
                    side: "long".into(),
                    qty: drop_qty,
                    entry_price: 200.0,
                    mark_price: 201.0,
                    unrealized_pnl: 1.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                },
                LivePosition {
                    symbol: "NVDA-USD.P".into(),
                    side: "short".into(),
                    qty: keep_qty,
                    entry_price: 130.0,
                    mark_price: 129.0,
                    unrealized_pnl: 1.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                },
            ];
            let snap_rows = vec![serde_json::json!({
                "market": "NVDA-USD.P",
                "direction": "short",
                "netQuantity": format!("-{keep_qty}"),
                "averageEntryPrice": "130.0",
                "markPrice": "129.0",
                "unrealizedPnl": "1.0"
            })];
            let replaced = replace_ws_positions(&snap_rows).expect("valid snapshot");
            proptest::prop_assert_eq!(replaced.len(), 1);
            proptest::prop_assert_eq!(replaced[0].symbol.as_str(), "NVDA-USD.P");

            let merged = merge_ws_positions(&existing, &snap_rows);
            proptest::prop_assert_eq!(merged.len(), 2);
            proptest::prop_assert!(merged.iter().any(|p| p.symbol == "AAPL-USD.P"));
        }
    }

    #[test]
    fn incremental_ws_update_preserves_fill_derived_position_and_rejects_corrupt_snapshot() {
        let signer = std::sync::Arc::new(
            super::super::sign::OndoPerpsSigner::new("ondoKeyId_t", "ondoApiSecret_s").unwrap(),
        );
        let sync = std::sync::Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let orders = std::sync::Arc::new(crate::store::orders::OrderStore::new());
        let reconcile = std::sync::Arc::new(crate::reconcile::ReconcileState::new());
        let adapter = OndoPerpsAdapter::new(
            "ondoperps",
            "acc-ondo-inc".into(),
            signer,
            crate::bus::EventBus::new(16),
            live.clone(),
            orders,
            reconcile.clone(),
        )
        .with_sync(sync);
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);

        // Seed `live` with a fill-derived AAPL-USD.P position while `adapter.snapshot` is empty.
        live.write().unwrap().insert(
            "acc-ondo-inc".to_string(),
            crate::core::types::AccountLive {
                available_usd: Some(4000.0),
                source: "ws".to_string(),
                ts: now_ms(),
                ..crate::venues::common::test_support::test_live(
                    "acc-ondo-inc",
                    "ondoperps",
                    "USD",
                    5000.0,
                    vec![LivePosition {
                        is_isolated: Some(false),
                        leverage: Some(5.0),
                        ..crate::venues::common::test_support::test_pos(
                            "AAPL-USD.P", "long", 2.0, 225.0, 226.0,
                        )
                    }],
                )
            },
        );

        let t1 = Instant::now() + Duration::from_millis(10);
        // Incremental update adds NVDA-USD.P and includes corrupt/missing/NaN netQuantity rows for AAPL-USD.P.
        adapter.on_positions_frame(
            &serde_json::json!([
                { "market": "AAPL-USD.P" },
                { "market": "AAPL-USD.P", "netQuantity": "NaN" },
                {
                    "market": "NVDA-USD.P",
                    "direction": "short",
                    "netQuantity": "-4.0",
                    "averageEntryPrice": "130.0",
                    "markPrice": "128.0",
                    "unrealizedPnl": "8.0"
                }
            ]),
            false,
            t1,
        );
        {
            let map = live.read().unwrap();
            let pos = &map.get("acc-ondo-inc").unwrap().positions;
            assert_eq!(pos.len(), 2, "fill-derived AAPL-USD.P must survive incremental update");
            assert!(pos.iter().any(|p| p.symbol == "AAPL-USD.P" && (p.qty - 2.0).abs() < 1e-12));
            assert!(pos.iter().any(|p| p.symbol == "NVDA-USD.P" && (p.qty - 4.0).abs() < 1e-12));
            let snap_pos = &adapter.snapshot.lock().unwrap().positions;
            assert_eq!(snap_pos.len(), 2, "snapshot must mirror merged live positions");
        }

        // Corrupt full snapshot with NaN netQuantity must be rejected without wiping live positions.
        let t2 = t1 + Duration::from_millis(10);
        assert!(replace_ws_positions(&[serde_json::json!({
            "market": "AAPL-USD.P",
            "netQuantity": "NaN"
        })])
        .is_err());
        adapter.on_positions_frame(
            &serde_json::json!([{ "market": "AAPL-USD.P", "netQuantity": "NaN" }]),
            true,
            t2,
        );
        assert_eq!(live.read().unwrap().get("acc-ondo-inc").unwrap().positions.len(), 2);

        // Stale full snapshot older than watermark `t1` must be rejected by accept_snapshot.
        adapter.on_positions_frame(&serde_json::json!([]), true, t1 - Duration::from_millis(5));
        assert_eq!(live.read().unwrap().get("acc-ondo-inc").unwrap().positions.len(), 2);

        // Stopped adapter receiving a late balancePerps frame must not clear last_error.
        adapter.running.store(false, std::sync::atomic::Ordering::SeqCst);
        *adapter.last_error.lock().unwrap() = Some("disconnect err".to_string());
        adapter.on_balance_frame(
            &serde_json::json!({
                "totalEquity": "5000.0",
                "availableBalance": "4000.0",
                "unrealizedPnl": "0.0"
            }),
            Instant::now(),
        );
        assert_eq!(
            adapter.last_error.lock().unwrap().as_deref(),
            Some("disconnect err")
        );
    }
}
