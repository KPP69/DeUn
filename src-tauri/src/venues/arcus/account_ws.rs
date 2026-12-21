//! Arcus private account WebSocket (`wss://api.arcus.xyz/v1/ws`):
//! - Subscribes to `account` (re-snapshots every 5s), `orders`, and `userFills`
//!   using public address auth (`id: "<eth_address>"`).
//! - Also multiplexes outbound signed RPC writes (`placeOrder`, `cancelOrder`,
//!   `setLeverage`) over the same socket via `WsRpcHub`.
//! - Keepalive: 20s WS protocol Ping + passive `{"type":"pong"}` reply;
//!   30s degraded / 50s silence disconnect; 20s healthy REST / 1s degraded takeover.

use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::rest::{parse_position, try_parse_position};
use super::{ArcusAdapter, Snapshot};
use crate::core::types::{Order, TradeInfo};
use crate::core::util::{f64_from, now_ms, parse_finite_f64};
use crate::venues::common::{
    id_str, run_private_ws_loop, sync_orders_on_reconnect, to_ms, AccountWsLifecycle,
    PrivateWsHandler, WsRpcHub,
};

pub const ARCUS_WS_URL: &str = "wss://api.arcus.xyz/v1/ws";
const HEALTH_TICK: Duration = Duration::from_secs(1);
const PING_INTERVAL: Duration = Duration::from_secs(20);

/// Parse an Arcus WS `account` `contents` object into a `Snapshot`.
/// Accepts both `accountEquity` (WS docs) and `equity` (REST shape).
#[cfg(test)]
pub(crate) fn parse_ws_account_contents(contents: &Value) -> Option<Snapshot> {
    parse_ws_account_contents_opt(contents).map(|(snap, _)| snap)
}

pub(crate) fn parse_ws_account_contents_opt(contents: &Value) -> Option<(Snapshot, Option<f64>)> {
    let eq_val = contents
        .get("accountEquity")
        .or_else(|| contents.get("equity"))?;
    if eq_val.is_null() {
        return None;
    }
    let equity_usd = parse_finite_f64(eq_val)?;
    let available_opt = match contents.get("freeCollateral") {
        Some(v) if !v.is_null() => Some(parse_finite_f64(v)?),
        _ => None,
    };
    let available_usd = available_opt;
    let is_snapshot = contents
        .get("isSnapshot")
        .and_then(|v| v.as_bool())
        .unwrap_or(true);
    let mut positions = Vec::new();
    if let Some(map) = contents["positions"].as_object() {
        for p in map.values() {
            if is_snapshot {
                if let Some(pos) = try_parse_position(p).ok()? {
                    positions.push(pos);
                }
            } else if let Some(pos) = parse_position(p) {
                positions.push(pos);
            }
        }
    } else if let Some(arr) = contents["positions"].as_array() {
        for p in arr {
            if is_snapshot {
                if let Some(pos) = try_parse_position(p).ok()? {
                    positions.push(pos);
                }
            } else if let Some(pos) = parse_position(p) {
                positions.push(pos);
            }
        }
    }
    let pnl_usd = positions.iter().map(|p| p.unrealized_pnl).sum();
    Some((
        Snapshot {
            equity_usd,
            available_usd,
            pnl_usd,
            positions,
        },
        available_opt,
    ))
}

/// Parse one Arcus `userFills` row into `TradeInfo`.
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
        .map(|s| s.to_string())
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
        run_private_ws_loop(self).await;
    }

    fn on_ws_text(&self, text: &str) -> Option<String> {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return None;
        };
        // Correlate RPC responses (`{method, id, status, result/error}`).
        if v.get("method").is_some() || (v.get("status").is_some() && v.get("id").is_some()) {
            let rid = id_str(&v["id"]);
            if !rid.is_empty() && self.ws_rpc.resolve(&rid, v.clone()) {
                let is_err = v["status"].as_u64().is_some_and(|s| s >= 400)
                    || v.get("error").is_some_and(|e| !e.is_null());
                if is_err {
                    self.note_ws_heartbeat();
                } else {
                    self.note_ws_frame();
                }
                return None;
            }
        }
        let msg_type = v["type"].as_str().unwrap_or("");
        if msg_type == "ping" {
            self.note_ws_heartbeat();
            return Some(r#"{"type":"pong"}"#.to_string());
        }
        if msg_type == "pong" {
            self.note_ws_heartbeat();
            return None;
        }
        if msg_type == "error" {
            let rid = id_str(&v["id"]);
            if !rid.is_empty() && self.ws_rpc.resolve(&rid, v.clone()) {
                return None;
            }
            self.log(
                "error",
                format!(
                    "[私有 WS] {} 报错：{}",
                    self.account_tag(),
                    v["message"].as_str().unwrap_or(&v.to_string())
                ),
            );
            return None;
        }
        if msg_type != "subscribed" && msg_type != "channel_data" {
            return None;
        }
        let channel = v["channel"].as_str().unwrap_or("");
        let contents = &v["contents"];
        let recv = Instant::now();
        match channel {
            "account" => self.on_account_frame(contents, recv),
            "orders" => self.on_orders_frame(contents),
            "userFills" => {
                let is_snapshot = msg_type == "subscribed"
                    || contents
                        .get("isSnapshot")
                        .and_then(|b| b.as_bool())
                        .unwrap_or(false);
                self.on_fills_frame(contents, is_snapshot);
            }
            _ => {}
        }
        None
    }

    fn on_account_frame(&self, contents: &Value, recv: Instant) {
        let Some((snap, available_opt)) = parse_ws_account_contents_opt(contents) else {
            return;
        };
        let has_positions = contents
            .get("positions")
            .is_some_and(|v| v.is_object() || v.is_array());
        let is_snapshot = contents
            .get("isSnapshot")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let equity = snap.equity_usd;
        let latency_ms = crate::venues::common::latency_ms_from(&self.last_rest_rtt);
        let source = "ws".to_string();
        let degraded = false;
        let ok = true;

        if has_positions {
            let live = {
                let mut map = crate::core::util::write_recover(&self.live);
                if !self.running.load(std::sync::atomic::Ordering::SeqCst) {
                    return;
                }
                if !self.reconcile.accept_snapshot(&self.account_id, recv) {
                    return;
                }
                let mut cur = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                let positions = if !is_snapshot {
                    let mut merged = map
                        .get(&self.account_id)
                        .map(|e| e.positions.clone())
                        .unwrap_or_else(|| cur.positions.clone());
                    let mut prune_zero = |p: &Value| {
                        let sym = p["marketDisplayName"]
                            .as_str()
                            .or_else(|| p["market"].as_str())
                            .unwrap_or("");
                        if !sym.is_empty()
                            && parse_finite_f64(&p["size"]).is_some_and(|sz| sz.abs() == 0.0)
                        {
                            merged.retain(|x| x.symbol != sym);
                        }
                    };
                    if let Some(pos_map) = contents["positions"].as_object() {
                        for p in pos_map.values() {
                            prune_zero(p);
                        }
                    } else if let Some(arr) = contents["positions"].as_array() {
                        for p in arr {
                            prune_zero(p);
                        }
                    }
                    for next in snap.positions {
                        if let Some(slot) = merged.iter_mut().find(|x| x.symbol == next.symbol) {
                            *slot = next;
                        } else {
                            merged.push(next);
                        }
                    }
                    merged
                } else {
                    snap.positions
                };
                let pnl: f64 = positions.iter().map(|p| p.unrealized_pnl).sum();
                let available = available_opt.or(cur.available_usd);
                cur.equity_usd = equity;
                cur.available_usd = available;
                cur.pnl_usd = pnl;
                cur.positions = positions.clone();
                drop(cur);

                let status = crate::core::util::live_status(ok, false).to_string();
                let live = crate::core::types::AccountLive {
                    account_id: self.account_id.clone(),
                    adapter_id: self.id.clone(),
                    wallet_key: None,
                    status,
                    latency_ms,
                    equity_usd: equity,
                    available_usd: available,
                    pnl_usd: Some(pnl),
                    currency: "USDG".to_string(),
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
            self.orders.note_snapshot(&self.account_id, recv);
            self.publish_ws_recovered_live(live);
        } else {
            // Balance-only account frame: patch balance/status fields in place so
            // fresh fill-derived `live.positions` and unrealized `pnl_usd` are never overwritten.
            let rest_ok = self.rest_ok.load(std::sync::atomic::Ordering::SeqCst);
            self.patch_ws_balance_live(rest_ok, |map, meta| {
                let mut cur = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                cur.equity_usd = equity;
                let available = available_opt.or(cur.available_usd);
                cur.available_usd = available;
                let fallback_pnl = cur.pnl_usd;
                let fallback_positions = cur.positions.clone();
                drop(cur);

                if let Some(entry) = map.get_mut(&self.account_id) {
                    entry.equity_usd = equity;
                    if let Some(avail) = available_opt {
                        entry.available_usd = Some(avail);
                    }
                    meta.apply_to(entry, latency_ms);
                    Some(entry.clone())
                } else {
                    let live = crate::core::types::AccountLive {
                        account_id: self.account_id.clone(),
                        adapter_id: self.id.clone(),
                        wallet_key: None,
                        status: meta.status,
                        latency_ms,
                        equity_usd: equity,
                        available_usd: available,
                        pnl_usd: Some(fallback_pnl),
                        currency: "USDG".to_string(),
                        positions: fallback_positions,
                        source: meta.source,
                        degraded: meta.degraded,
                        error: meta.error,
                        ts: meta.ts,
                    };
                    map.insert(self.account_id.clone(), live.clone());
                    Some(live)
                }
            });
        }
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

    fn on_orders_frame(&self, contents: &Value) {
        if !self.running.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        self.note_ws_frame();
        if let Some(open_arr) = contents["openOrders"].as_array() {
            let open: Vec<Order> = open_arr
                .iter()
                .map(|o| Order::from(&self.parse_order_object(o)))
                .collect();
            let _ = self.orders.merge_open_orders(&self.account_id, &open);
        }
        if let Some(arr) = contents["orders"].as_array() {
            for item in arr {
                let mut info = self.parse_order_object(item);
                if info.origin.is_empty() {
                    info.origin = "external".to_string();
                }
                if !info.client_order_id.is_empty() || !info.order_id.is_empty() {
                    if info.client_order_id.is_empty() {
                        info.client_order_id = info.order_id.clone();
                    }
                    self.orders.apply_query(&info);
                }
            }
        } else if contents.get("order").is_some() || contents.get("orderId").is_some() {
            let mut info = self.parse_order_object(contents);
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

    fn on_fills_frame(&self, contents: &Value, is_snapshot: bool) {
        if !self.running.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let Some(arr) = contents["fills"].as_array() else {
            return;
        };
        if arr.is_empty() {
            return;
        }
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
                match by_cloid.iter_mut().find(|(c, _)| *c == fill.client_order_id) {
                    Some((_, v)) => v.push(fill),
                    None => by_cloid.push((fill.client_order_id.clone(), vec![fill])),
                }
            }
        }
        for (cloid, v) in by_cloid {
            self.orders.append_fills(&cloid, v);
        }
        let mut any_applied = false;
        let mut latest_live = None;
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
                        latest_live = Some(live);
                    }
                }
            }
        }
        if !is_snapshot && any_applied {
            self.reconcile.note_fill(&self.account_id);
        }
        if let Some(live) = latest_live {
            self.publish_ws_recovered_live(live);
        } else {
            self.note_ws_frame();
        }
    }

}


impl crate::venues::common::AccountWsLifecycle for ArcusAdapter {
    fn ws_state_lock(&self) -> &std::sync::Mutex<crate::venues::common::AccountWsState> {
        &self.ws_state
    }
    fn live_map_ref(&self) -> &std::sync::RwLock<std::collections::HashMap<String, crate::core::types::AccountLive>> {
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

#[async_trait::async_trait]
impl PrivateWsHandler for ArcusAdapter {
    fn ws_url(&self) -> &str {
        ARCUS_WS_URL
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
        "Arcus"
    }
    fn ws_rpc_hub(&self) -> Option<&WsRpcHub> {
        Some(&self.ws_rpc)
    }
    fn ping_interval(&self) -> Duration {
        PING_INTERVAL
    }
    fn health_tick_interval(&self) -> Duration {
        HEALTH_TICK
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
        self.ws_subscriptions().into_iter().collect()
    }
    fn on_ws_text_frame(&self, text: &str) -> Result<Option<String>, (String, bool)> {
        Ok(self.on_ws_text(text))
    }
    fn on_ws_control_frame(&self) {
        self.note_ws_heartbeat();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ws_account_contents_handles_ws_equity_and_positions() {
        let contents = serde_json::json!({
            "isSnapshot": true,
            "accountEquity": "10250.00",
            "freeCollateral": "9500.00",
            "netDeposits": "10000.00",
            "positions": {
                "1": {
                    "marketId": 1,
                    "marketDisplayName": "BTC-USD",
                    "side": "LONG",
                    "size": "0.1",
                    "averageEntryPrice": "64500.00",
                    "markPx": "65000.00",
                    "unrealizedPnl": "50.00"
                }
            }
        });
        let snap = parse_ws_account_contents(&contents).expect("snap");
        assert!((snap.equity_usd - 10250.0).abs() < 1e-6);
        assert!((snap.available_usd.expect("avail") - 9500.0).abs() < 1e-6);
        assert!((snap.pnl_usd - 50.0).abs() < 1e-6);
        assert_eq!(snap.positions.len(), 1);
        assert_eq!(snap.positions[0].symbol, "BTC-USD");
        assert_eq!(snap.positions[0].side, "long");
    }

    #[test]
    fn parse_ws_account_contents_uses_unrealized_pnl_and_zero_when_flat() {
        let multi = serde_json::json!({
            "isSnapshot": true,
            "accountEquity": "10999.00",
            "freeCollateral": "9000.00",
            "netDeposits": "10000.00",
            "positions": {
                "1": {
                    "marketDisplayName": "BTC-USD",
                    "side": "LONG",
                    "size": "0.5",
                    "averageEntryPrice": "60000",
                    "markPx": "61000",
                    "unrealizedPnl": "500"
                },
                "2": {
                    "marketDisplayName": "ETH-USD",
                    "side": "SHORT",
                    "size": "-2",
                    "averageEntryPrice": "3000",
                    "markPx": "2900",
                    "unrealizedPnl": "200"
                }
            }
        });
        let snap = parse_ws_account_contents(&multi).expect("multi");
        assert!((snap.pnl_usd - 700.0).abs() < 1e-6);

        let flat = serde_json::json!({
            "isSnapshot": true,
            "accountEquity": "10999.00",
            "freeCollateral": "10999.00",
            "netDeposits": "10000.00",
            "positions": {}
        });
        let flat_snap = parse_ws_account_contents(&flat).expect("flat");
        assert_eq!(flat_snap.pnl_usd, 0.0);
        assert!(flat_snap.positions.is_empty());
    }

    #[test]
    fn parse_ws_fill_extracts_trade_fields() {
        let f = serde_json::json!({
            "tradeId": "18001653",
            "orderId": "78ca798fe0ba44f6",
            "marketDisplayName": "BTC-USD",
            "clientId": "c1",
            "side": "SELL",
            "size": "0.01",
            "price": "50000.0",
            "fee": "0.25",
            "createdAt": 1700000000000i64
        });
        let trade = parse_ws_fill(&f, "arcus", "acc1", &|_| None).expect("fill");
        assert_eq!(trade.trade_id, "18001653");
        assert_eq!(trade.client_order_id, "c1");
        assert_eq!(trade.side, "sell");
        assert!((trade.price - 50000.0).abs() < 1e-6);
    }

    #[test]
    fn on_account_frame_handles_array_positions_and_advances_watermark() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        use crate::bus::EventBus;
        use crate::reconcile::ReconcileState;
        use crate::store::orders::OrderStore;
        use crate::venues::arcus::sign::ArcusSigner;

        let reconcile = Arc::new(ReconcileState::new());
        let adapter = ArcusAdapter::new(
            crate::venues::common::VenueBase::new("arcus", "acc-arcus-arr".to_string(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), Arc::new(OrderStore::new()), reconcile.clone()),
            "0x1111111111111111111111111111111111111111".to_string(),
            Arc::new(ArcusSigner::from_seed(&[0x11; 32]).expect("keypair")),
        );
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);
        let earlier = Instant::now();
        let recv1 = earlier + Duration::from_millis(5);
        adapter.on_account_frame(
            &serde_json::json!({
                "isSnapshot": true,
                "accountEquity": "1000.0",
                "freeCollateral": "900.0",
                "netDeposits": "1000.0",
                "positions": [
                    {
                        "marketDisplayName": "BTC-USD",
                        "side": "LONG",
                        "size": "0.1",
                        "averageEntryPrice": "90000",
                        "markPx": "90100",
                        "unrealizedPnl": "10"
                    }
                ]
            }),
            recv1,
        );
        assert!(!reconcile.accept_snapshot("acc-arcus-arr", earlier));
        assert!(reconcile.accept_snapshot("acc-arcus-arr", recv1 + Duration::from_millis(1)));
        assert_eq!(adapter.snapshot.lock().unwrap().positions.len(), 1);

        // Incremental array delta closing BTC-USD removes it.
        adapter.on_account_frame(
            &serde_json::json!({
                "isSnapshot": false,
                "accountEquity": "1010.0",
                "freeCollateral": "1010.0",
                "netDeposits": "1000.0",
                "positions": [
                    { "marketDisplayName": "BTC-USD", "size": "0" }
                ]
            }),
            recv1 + Duration::from_millis(10),
        );
        assert!(adapter.snapshot.lock().unwrap().positions.is_empty());
    }

    #[test]
    fn balance_only_account_frame_and_degraded_recovery_preserve_live_positions() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        use crate::bus::EventBus;
        use crate::core::types::{AccountLive, LivePosition};
        use crate::reconcile::ReconcileState;
        use crate::store::orders::OrderStore;
        use crate::venues::arcus::sign::ArcusSigner;

        let live = Arc::new(RwLock::new(HashMap::new()));
        let orders = Arc::new(OrderStore::new());
        let reconcile = Arc::new(ReconcileState::new());
        let adapter = ArcusAdapter::new(
            crate::venues::common::VenueBase::new("arcus", "acc-arcus-bal".to_string(), EventBus::new(16), live.clone(), orders.clone(), reconcile),
            "0x1111111111111111111111111111111111111111".to_string(),
            Arc::new(ArcusSigner::from_seed(&[0x11; 32]).expect("keypair")),
        );

        // Seed `live` with a fill-derived position while `adapter.snapshot` remains empty.
        live.write().unwrap().insert(
            "acc-arcus-bal".to_string(),
            AccountLive {
                status: "degraded".to_string(),
                available_usd: Some(8000.0),
                degraded: true,
                ts: now_ms(),
                ..crate::venues::common::test_support::test_live(
                    "acc-arcus-bal",
                    "arcus",
                    "USDG",
                    10000.0,
                    vec![LivePosition {
                        is_isolated: Some(false),
                        leverage: Some(10.0),
                        ..crate::venues::common::test_support::test_pos(
                            "BTC-USD", "long", 0.2, 90000.0, 90500.0,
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

        *adapter.last_error.lock().unwrap() = Some("ws timeout".to_string());
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);
        // Heartbeat and control frames must NOT clear degraded/last_error or flip source to "ws".
        adapter.note_ws_heartbeat();
        adapter.on_ws_control_frame();
        assert_eq!(
            adapter.on_ws_text(r#"{"type":"ping"}"#).as_deref(),
            Some(r#"{"type":"pong"}"#)
        );
        assert!(adapter.on_ws_text(r#"{"type":"pong"}"#).is_none());
        {
            assert!(adapter.ws_state.lock().unwrap().degraded);
            assert_eq!(
                adapter.last_error.lock().unwrap().as_deref(),
                Some("ws timeout")
            );
            let map = live.read().unwrap();
            let entry = map.get("acc-arcus-bal").unwrap();
            assert!(entry.degraded);
            assert_eq!(entry.source, "rest");
        }
        // Degraded recovery via `note_ws_frame()` must patch status/degraded/source in place
        // without wiping fill-derived `live.positions`.
        adapter.note_ws_frame();
        {
            let map = live.read().unwrap();
            let entry = map.get("acc-arcus-bal").unwrap();
            assert!(!entry.degraded);
            assert_eq!(entry.source, "ws");
            assert_eq!(entry.status, "connected");
            assert_eq!(entry.positions.len(), 1);
            assert!((entry.positions[0].qty - 0.2).abs() < 1e-12);
        }

        // Balance-only `on_account_frame` (no `positions` field) must patch equity/available/pnl
        // in place, preserve `live.positions`, and NOT advance `orders.last_snapshot_at`.
        let before = Instant::now();
        let recv = before + Duration::from_millis(100);
        adapter.on_account_frame(
            &serde_json::json!({
                "accountEquity": "10250.0",
                "freeCollateral": "8250.0",
                "netDeposits": "10000.0"
            }),
            recv,
        );
        assert!(
            orders.fill_fresh("acc-arcus-bal", before),
            "balance-only frame must not advance orders.last_snapshot_at"
        );
        {
            let map = live.read().unwrap();
            let entry = map.get("acc-arcus-bal").unwrap();
            assert!((entry.equity_usd - 10250.0).abs() < 1e-9);
            assert_eq!(entry.available_usd, Some(8250.0));
            assert_eq!(entry.pnl_usd, Some(0.0));
            assert_eq!(entry.positions.len(), 1);
            assert!((entry.positions[0].qty - 0.2).abs() < 1e-12);
        }
    }

    #[test]
    fn incremental_ws_update_preserves_fill_derived_position_and_ignores_corrupt_size() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        use crate::bus::EventBus;
        use crate::core::types::{AccountLive, LivePosition};
        use crate::reconcile::ReconcileState;
        use crate::store::orders::OrderStore;
        use crate::venues::arcus::sign::ArcusSigner;

        let live = Arc::new(RwLock::new(HashMap::new()));
        let orders = Arc::new(OrderStore::new());
        let reconcile = Arc::new(ReconcileState::new());
        let adapter = ArcusAdapter::new(
            crate::venues::common::VenueBase::new("arcus", "acc-arcus-inc".to_string(), EventBus::new(16), live.clone(), orders, reconcile.clone()),
            "0x1111111111111111111111111111111111111111".to_string(),
            Arc::new(ArcusSigner::from_seed(&[0x11; 32]).expect("keypair")),
        );
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);

        // Seed `live` with a fill-derived BTC-USD position while `adapter.snapshot` is empty.
        live.write().unwrap().insert(
            "acc-arcus-inc".to_string(),
            AccountLive {
                available_usd: Some(8000.0),
                source: "ws".to_string(),
                ts: now_ms(),
                ..crate::venues::common::test_support::test_live(
                    "acc-arcus-inc",
                    "arcus",
                    "USDG",
                    10000.0,
                    vec![LivePosition {
                        is_isolated: Some(false),
                        leverage: Some(10.0),
                        ..crate::venues::common::test_support::test_pos(
                            "BTC-USD", "long", 0.2, 90000.0, 90500.0,
                        )
                    }],
                )
            },
        );

        let t1 = Instant::now() + Duration::from_millis(10);
        // Incremental update adds ETH-USD and includes corrupt/missing/NaN size rows for BTC-USD.
        adapter.on_account_frame(
            &serde_json::json!({
                "isSnapshot": false,
                "accountEquity": "10100.0",
                "freeCollateral": "8100.0",
                "netDeposits": "10000.0",
                "positions": [
                    { "marketDisplayName": "BTC-USD" },
                    { "marketDisplayName": "BTC-USD", "size": "NaN" },
                    {
                        "marketDisplayName": "ETH-USD",
                        "side": "SHORT",
                        "size": "-1.5",
                        "averageEntryPrice": "3000",
                        "markPx": "2950",
                        "unrealizedPnl": "75"
                    }
                ]
            }),
            t1,
        );
        {
            let map = live.read().unwrap();
            let pos = &map.get("acc-arcus-inc").unwrap().positions;
            assert_eq!(pos.len(), 2, "fill-derived BTC-USD must survive incremental update");
            assert!(pos.iter().any(|p| p.symbol == "BTC-USD" && (p.qty - 0.2).abs() < 1e-12));
            assert!(pos.iter().any(|p| p.symbol == "ETH-USD" && (p.qty - 1.5).abs() < 1e-12));
            let snap_pos = &adapter.snapshot.lock().unwrap().positions;
            assert_eq!(snap_pos.len(), 2, "snapshot must mirror merged live positions");
        }

        // Corrupt full snapshot with NaN size must be rejected without wiping live positions.
        let t2 = t1 + Duration::from_millis(10);
        adapter.on_account_frame(
            &serde_json::json!({
                "isSnapshot": true,
                "accountEquity": "10100.0",
                "freeCollateral": "8100.0",
                "netDeposits": "10000.0",
                "positions": [
                    { "marketDisplayName": "BTC-USD", "size": "NaN" }
                ]
            }),
            t2,
        );
        assert_eq!(live.read().unwrap().get("acc-arcus-inc").unwrap().positions.len(), 2);

        // Stale full snapshot older than watermark `t1` must be rejected by accept_snapshot.
        adapter.on_account_frame(
            &serde_json::json!({
                "isSnapshot": true,
                "accountEquity": "10000.0",
                "freeCollateral": "10000.0",
                "netDeposits": "10000.0",
                "positions": []
            }),
            t1 - Duration::from_millis(5),
        );
        assert_eq!(live.read().unwrap().get("acc-arcus-inc").unwrap().positions.len(), 2);
    }

    #[test]
    fn parse_ws_account_contents_rejects_non_finite_and_malformed_balances() {
        for bad in [
            serde_json::json!("NaN"),
            serde_json::json!("Infinity"),
            serde_json::json!("-Infinity"),
            serde_json::json!("inf"),
            serde_json::json!("not-a-number"),
            serde_json::json!("1,000"),
        ] {
            let bad_eq = serde_json::json!({
                "accountEquity": bad,
                "freeCollateral": "1000.0",
                "positions": []
            });
            assert!(
                parse_ws_account_contents(&bad_eq).is_none(),
                "bad accountEquity={bad} must return None"
            );
            let bad_avail = serde_json::json!({
                "accountEquity": "10000.0",
                "freeCollateral": bad,
                "positions": []
            });
            assert!(
                parse_ws_account_contents(&bad_avail).is_none(),
                "bad freeCollateral={bad} must return None"
            );
        }
        // Valid equity with missing/null freeCollateral stays None (not synthesized as 0.0).
        let missing_avail = serde_json::json!({
            "accountEquity": "10000.0",
            "positions": []
        });
        let snap = parse_ws_account_contents(&missing_avail).expect("valid snapshot");
        assert!((snap.equity_usd - 10000.0).abs() < 1e-12);
        assert_eq!(snap.available_usd, None);
    }

    #[test]
    fn parse_ws_account_contents_opt_distinguishes_missing_and_null_free_collateral() {
        let missing = serde_json::json!({ "accountEquity": "1000.0" });
        let (snap1, avail1) = parse_ws_account_contents_opt(&missing).expect("missing avail");
        assert!((snap1.equity_usd - 1000.0).abs() < 1e-12);
        assert!(avail1.is_none());

        let null_val = serde_json::json!({ "accountEquity": "1000.0", "freeCollateral": null });
        let (_, avail2) = parse_ws_account_contents_opt(&null_val).expect("null avail");
        assert!(avail2.is_none());

        let explicit_zero = serde_json::json!({ "accountEquity": "1000.0", "freeCollateral": "0" });
        let (_, avail3) = parse_ws_account_contents_opt(&explicit_zero).expect("zero avail");
        assert_eq!(avail3, Some(0.0));
    }

    #[test]
    fn on_account_frame_initial_missing_free_collateral_stays_none_and_stopped_preserves_last_error() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        use crate::bus::EventBus;
        use crate::reconcile::ReconcileState;
        use crate::store::orders::OrderStore;
        use crate::venues::arcus::sign::ArcusSigner;

        let adapter = ArcusAdapter::new(
            crate::venues::common::VenueBase::new("arcus", "acc-arcus-init-none".to_string(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), Arc::new(OrderStore::new()), Arc::new(ReconcileState::new())),
            "0x1111111111111111111111111111111111111111".to_string(),
            Arc::new(ArcusSigner::from_seed(&[0x11; 32]).expect("keypair")),
        );
        adapter
            .running
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let initial_missing = serde_json::json!({
            "isSnapshot": true,
            "accountEquity": "5000.0",
            "positions": []
        });
        adapter.on_account_frame(&initial_missing, Instant::now());
        {
            let map = adapter.live.read().unwrap();
            let entry = map.get(&adapter.account_id).expect("live entry");
            assert_eq!(entry.available_usd, None);
        }

        // Stopped adapter receiving a late balance-only frame must not clear last_error.
        adapter
            .running
            .store(false, std::sync::atomic::Ordering::SeqCst);
        *adapter.last_error.lock().unwrap() = Some("disconnect err".to_string());
        let late_balance = serde_json::json!({
            "accountEquity": "5100.0"
        });
        adapter.on_account_frame(&late_balance, Instant::now());
        assert_eq!(
            adapter.last_error.lock().unwrap().as_deref(),
            Some("disconnect err")
        );
    }

    #[test]
    fn on_ws_text_error_rpc_and_stale_account_frame_do_not_clear_degraded_or_last_error() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        use crate::bus::EventBus;
        use crate::reconcile::ReconcileState;
        use crate::store::orders::OrderStore;
        use crate::venues::arcus::sign::ArcusSigner;

        let reconcile = Arc::new(ReconcileState::new());
        let adapter = ArcusAdapter::new(
            crate::venues::common::VenueBase::new("arcus", "acc-arcus-err-rpc".to_string(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), Arc::new(OrderStore::new()), reconcile.clone()),
            "0x1111111111111111111111111111111111111111".to_string(),
            Arc::new(ArcusSigner::from_seed(&[0x22; 32]).expect("keypair")),
        );
        adapter
            .running
            .store(true, std::sync::atomic::Ordering::SeqCst);

        // 1) Correlated error RPC response (status >= 400) must NOT clear degraded or last_error.
        adapter.ws_state.lock().unwrap().degraded = true;
        *adapter.last_error.lock().unwrap() = Some("ws disconnected".to_string());
        let (rpc_tx, _rpc_rx) = tokio::sync::mpsc::unbounded_channel();
        adapter.ws_rpc.attach(rpc_tx);
        let _waiter = adapter.ws_rpc.enqueue("req-400".to_string(), "{}".to_string()).expect("enqueue");
        let err_rpc = r#"{"method":"placeOrder","id":"req-400","status":400,"error":"bad order"}"#;
        adapter.on_ws_text(err_rpc);
        assert!(adapter.ws_state.lock().unwrap().degraded);
        assert_eq!(
            adapter.last_error.lock().unwrap().as_deref(),
            Some("ws disconnected")
        );

        // 2) Stale account frame rejected by reconcile watermark must NOT clear degraded or last_error.
        let newer = Instant::now() + Duration::from_secs(5);
        assert!(reconcile.accept_snapshot(&adapter.account_id, newer));
        let stale_frame = serde_json::json!({
            "isSnapshot": true,
            "accountEquity": "5000.0",
            "positions": []
        });
        adapter.on_account_frame(&stale_frame, Instant::now());
        assert!(adapter.ws_state.lock().unwrap().degraded);
        assert_eq!(
            adapter.last_error.lock().unwrap().as_deref(),
            Some("ws disconnected")
        );
    }
}
