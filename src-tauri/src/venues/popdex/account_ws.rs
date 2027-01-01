//! PopDEX private account WebSocket (`wss://ws.popdex.xyz/v1/ws/public`).
//!
//! PopDEX serves account channels (`account`, `order`, `position`, `fill`) over the
//! single public endpoint without a login handshake — simply subscribe with `walletId`.
//! Heartbeat uses plain-text `"ping"` / `"pong"` every 18s (2-minute idle timeout).


use serde_json::Value;

use super::rest::{order_to_info, parse_fill_item, parse_order_item};
use super::{PopdexAdapter, POPDEX_WS_URL};
use crate::core::util::parse_finite_f64;
use crate::venues::common::{
    run_private_ws_loop, AccountWsLifecycle, PrivateWsHandler, PrivateWsPing,
};
use crate::venues::ExchangeAdapter;

/// Build the PopDEX private account subscription frame for `walletId`.
pub(crate) fn build_account_subscribe_frame(wallet_hex: &str) -> String {
    serde_json::json!({
        "op": "subscribe",
        "args": [
            { "walletId": wallet_hex, "topic": "account" },
            { "walletId": wallet_hex, "topic": "order" },
            { "walletId": wallet_hex, "topic": "position" },
            { "walletId": wallet_hex, "topic": "fill" }
        ]
    })
    .to_string()
}

impl PopdexAdapter {
    pub(crate) async fn ws_loop(&self) {
        run_private_ws_loop(self).await;
    }

    fn on_ws_text(&self, text: &str) -> Result<Option<String>, (String, bool)> {
        let trimmed = text.trim();
        if trimmed.eq_ignore_ascii_case("pong") {
            self.note_ws_heartbeat();
            return Ok(None);
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            tracing::warn!(account_id = %self.account_id, "PopDEX 私有 WS 收到非法 JSON 帧，触发 REST 校准");
            self.wake_sync();
            return Ok(None);
        };
        if v.get("event").and_then(|e| e.as_str()) == Some("error") {
            let msg = crate::venues::common::sanitize_http_error_body(
                v["msg"].as_str().unwrap_or("PopDEX WS error"),
                200,
            );
            return Err((msg, false));
        }
        if v.get("event").and_then(|e| e.as_str()) == Some("subscribe") {
            let rest_ok = self.rest_ok.load(std::sync::atomic::Ordering::SeqCst);
            self.mark_ws_subscribed_if_rest_ok(rest_ok);
            self.wake_sync();
            return Ok(None);
        }

        let topic = v
            .get("arg")
            .and_then(|a| a.get("topic"))
            .and_then(|t| t.as_str())
            .unwrap_or("");
        match topic {
            "account" => {
                let data = &v["data"];
                if let Some(eq) = parse_finite_f64(&data["accountEquity"]) {
                    let avail = parse_finite_f64(&data["availableMargin"]);
                    let rest_ok = self.rest_ok.load(std::sync::atomic::Ordering::SeqCst);
                    let latency_ms = crate::venues::common::latency_ms_from(&self.last_rest_rtt);
                    self.patch_ws_balance_live(rest_ok, |map, meta| {
                        let (fallback_pnl, fallback_positions, fallback_avail) = {
                            let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                            snap.equity_usd = eq;
                            if avail.is_some() {
                                snap.available_usd = avail;
                            }
                            (snap.pnl_usd, snap.positions.clone(), snap.available_usd)
                        };
                        if let Some(entry) = map.get_mut(&self.account_id) {
                            entry.equity_usd = eq;
                            if avail.is_some() {
                                entry.available_usd = avail;
                            }
                            meta.apply_to(entry, latency_ms);
                            crate::venues::common::WsLivePatch::Publish(Box::new(entry.clone()))
                        } else {
                            let live = crate::core::types::AccountLive {
                                account_id: self.account_id.clone(),
                                adapter_id: self.id.clone(),
                                wallet_key: None,
                                status: meta.status,
                                latency_ms,
                                equity_usd: eq,
                                available_usd: fallback_avail,
                                pnl_usd: Some(fallback_pnl),
                                currency: "USDT".to_string(),
                                positions: fallback_positions,
                                source: meta.source,
                                degraded: meta.degraded,
                                error: meta.error,
                                ts: meta.ts,
                            };
                            map.insert(self.account_id.clone(), live.clone());
                            crate::venues::common::WsLivePatch::Publish(Box::new(live))
                        }
                    });
                } else {
                    self.note_ws_heartbeat();
                }
            }
            "order" => {
                self.note_ws_heartbeat();
                if let Some(arr) = v["data"].as_array() {
                    for item in arr {
                        let parsed = if super::rest::is_popdex_plan_order_payload(item) {
                            super::rest::parse_plan_order_item(item, &self.account_id, "popdex")
                        } else {
                            parse_order_item(item, &self.account_id, "popdex")
                        };
                        if let Some(o) = parsed {
                            self.orders.apply_query(&order_to_info(&o));
                        }
                    }
                }
            }
            "fill" => {
                self.note_ws_heartbeat();
                if let Some(arr) = v["data"].as_array() {
                    let fills: Vec<crate::core::types::TradeInfo> = arr
                        .iter()
                        .filter_map(|item| parse_fill_item(item, &self.account_id, "popdex"))
                        .collect();
                    if !fills.is_empty() {
                        let recv = std::time::Instant::now();
                        let latest_live = self.base.apply_ws_trade_fills(
                            &fills,
                            self.sync.as_deref(),
                            false,
                            true,
                            recv,
                            |_, _| {},
                        );
                        self.base.group_and_append_fills(fills);
                        if let Some(live) = latest_live {
                            self.publish_ws_estimated_live(live);
                        }
                    }
                }
                self.wake_sync();
            }
            "position" => {
                let items: Vec<&Value> = if let Some(arr) = v["data"].as_array() {
                    arr.iter().collect()
                } else if v["data"].is_object() {
                    vec![&v["data"]]
                } else {
                    Vec::new()
                };
                let mut parsed = Vec::with_capacity(items.len());
                let mut had_parse_err = false;
                for item in items {
                    match super::rest::parse_position_item(item) {
                        Ok(Some(pos)) => parsed.push(pos),
                        Ok(None) => {}
                        Err(e) => {
                            had_parse_err = true;
                            tracing::warn!(account_id = %self.account_id, "PopDEX 私有 WS 持仓行解析失败：{e}");
                        }
                    }
                }
                if had_parse_err {
                    self.wake_sync();
                    return Ok(None);
                }
                if !parsed.is_empty() {
                    let recv = std::time::Instant::now();
                    let rest_ok = self.rest_ok.load(std::sync::atomic::Ordering::SeqCst);
                    let latency_ms = crate::venues::common::latency_ms_from(&self.last_rest_rtt);
                    self.patch_ws_balance_live(rest_ok, |map, meta| {
                        // PopDEX WS `position` pushes are single-symbol incremental frames, NOT
                        // full-account snapshots: guard read-only against clobbering newer
                        // fill-derived positions without advancing full-snapshot watermarks.
                        if self
                            .reconcile
                            .last_fill_at(&self.account_id)
                            .is_some_and(|fill_at| recv < fill_at)
                        {
                            return crate::venues::common::WsLivePatch::Skip;
                        }
                        let apply_parsed = |positions: &mut Vec<crate::core::types::LivePosition>| {
                            for upd in &parsed {
                                match upd {
                                    super::rest::ParsedPopdexPosition::Active(pos) => {
                                        if let Some(existing) = positions.iter_mut().find(|p| {
                                            p.symbol == pos.symbol && p.side == pos.side
                                        }) {
                                            *existing = pos.clone();
                                        } else {
                                            positions.push(pos.clone());
                                        }
                                    }
                                    super::rest::ParsedPopdexPosition::Closed { symbol, side } => {
                                        positions.retain(|p| {
                                            if p.symbol != *symbol {
                                                return true;
                                            }
                                            match side.as_deref() {
                                                Some(s) => p.side != s,
                                                None => false,
                                            }
                                        });
                                    }
                                }
                            }
                        };
                        let (eq, avail, pnl_sum, positions) = {
                            let mut snap = crate::core::util::lock_recover(&self.snapshot);
                            apply_parsed(&mut snap.positions);
                            snap.pnl_usd = snap.positions.iter().map(|p| p.unrealized_pnl).sum();
                            (
                                snap.equity_usd,
                                snap.available_usd,
                                snap.pnl_usd,
                                snap.positions.clone(),
                            )
                        };
                        if let Some(entry) = map.get_mut(&self.account_id) {
                            apply_parsed(&mut entry.positions);
                            let live_pnl_sum: f64 =
                                entry.positions.iter().map(|p| p.unrealized_pnl).sum();
                            entry.pnl_usd = Some(live_pnl_sum);
                            meta.apply_to(entry, latency_ms);
                            crate::venues::common::WsLivePatch::Publish(Box::new(entry.clone()))
                        } else {
                            let live = crate::core::types::AccountLive {
                                account_id: self.account_id.clone(),
                                adapter_id: self.id.clone(),
                                wallet_key: None,
                                status: meta.status,
                                latency_ms,
                                equity_usd: eq,
                                available_usd: avail,
                                pnl_usd: Some(pnl_sum),
                                currency: "USDT".to_string(),
                                positions,
                                source: meta.source,
                                degraded: meta.degraded,
                                error: meta.error,
                                ts: meta.ts,
                            };
                            map.insert(self.account_id.clone(), live.clone());
                            crate::venues::common::WsLivePatch::Publish(Box::new(live))
                        }
                    });
                } else {
                    self.note_ws_heartbeat();
                }
            }
            _ => {}
        }
        Ok(None)
    }
}

crate::venues::common::impl_account_ws_lifecycle!(PopdexAdapter);

#[async_trait::async_trait]
impl PrivateWsHandler for PopdexAdapter {
    fn ws_url(&self) -> &str {
        POPDEX_WS_URL
    }

    fn ws_venue_label(&self) -> &'static str {
        "PopDEX"
    }

    fn ping_mode(&self) -> PrivateWsPing {
        PrivateWsPing::Text("ping")
    }

    fn ws_sync_manager(&self) -> Option<&crate::market::sync::SyncManager> {
        self.sync.as_deref()
    }

    async fn ws_poll_account_force(&self) {
        self.poll_account_force().await;
    }

    async fn build_subscriptions(&self) -> Result<Vec<String>, String> {
        Ok(vec![build_account_subscribe_frame(&self.wallet_hex)])
    }

    fn on_ws_text_frame(&self, text: &str) -> Result<Option<String>, (String, bool)> {
        self.on_ws_text(text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::EventBus;
    use crate::core::types::{OrderInfo, OrderStatus};
    use crate::reconcile::ReconcileState;
    use crate::store::orders::OrderStore;
    use crate::venues::common::VenueBase;
    use crate::venues::popdex::sign::{parse_evm_address, PopdexSigner};
    use std::collections::HashMap;
    use std::sync::{Arc, RwLock};

    fn test_adapter() -> PopdexAdapter {
        let (wallet_bytes, wallet_hex) =
            parse_evm_address("0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266").expect("addr");
        let signer = Arc::new(
            PopdexSigner::from_secret_hex(
                "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
            )
            .expect("signer"),
        );
        let live = Arc::new(RwLock::new(HashMap::new()));
        let base = VenueBase::new(
            "popdex",
            "acc-1".to_string(),
            EventBus::new(16),
            live,
            Arc::new(OrderStore::new()),
            Arc::new(ReconcileState::new()),
        );
        PopdexAdapter::new(base, wallet_hex, wallet_bytes, signer)
    }

    #[test]
    fn subscribe_frame_lists_all_four_account_topics() {
        let raw = build_account_subscribe_frame("0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266");
        let v: Value = serde_json::from_str(&raw).expect("valid json");
        assert_eq!(v["op"], "subscribe");
        let args = v["args"].as_array().expect("args array");
        assert_eq!(args.len(), 4);
        let topics: Vec<&str> = args.iter().filter_map(|a| a["topic"].as_str()).collect();
        assert_eq!(topics, vec!["account", "order", "position", "fill"]);
    }

    #[test]
    fn duplicate_fill_frame_does_not_double_count() {
        let adapter = test_adapter();
        let fill_frame = serde_json::json!({
            "arg": { "walletId": adapter.wallet_hex, "topic": "fill" },
            "data": [{
                "execId": "exec-42",
                "orderId": "1001",
                "clientOid": "deun-42",
                "symbol": "ETHUSDT",
                "side": "Buy",
                "execPrice": "3000",
                "execQty": "1.25",
                "updatedAt": "1773228715200"
            }]
        })
        .to_string();

        let _ = adapter.on_ws_text(&fill_frame).expect("first fill");
        let _ = adapter.on_ws_text(&fill_frame).expect("duplicate fill");

        let fills: Vec<_> = adapter
            .orders
            .list_fills()
            .into_iter()
            .filter(|f| f.client_order_id == "deun-42")
            .collect();
        assert_eq!(fills.len(), 1, "duplicate fill must not be appended twice");
        assert_eq!(fills[0].trade_id, "exec-42");
        assert!((fills[0].quantity - 1.25).abs() < 1e-12);
    }

    #[test]
    fn stale_order_frame_does_not_regress_filled_or_overwrite_origin() {
        let adapter = test_adapter();
        adapter.orders.insert(OrderInfo {
            order_id: "2002".to_string(),
            client_order_id: "deun-2002".to_string(),
            exchange_id: "popdex".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTCUSDT".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Filled,
            price: Some(95000.0),
            quantity: 0.5,
            filled_quantity: 0.5,
            remaining_quantity: 0.0,
            average_fill_price: Some(94990.0),
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            error: None,
            origin: "strategy-alpha".to_string(),
            created_at: 1773228715000,
            updated_at: 1773228715200,
        });

        let stale_frame = serde_json::json!({
            "arg": { "walletId": adapter.wallet_hex, "topic": "order" },
            "data": [{
                "orderId": "2002",
                "clientOid": "deun-2002",
                "symbol": "BTCUSDT",
                "side": "Buy",
                "type": "Limit",
                "price": "95000",
                "qty": "0.5",
                "filledQty": "0.1",
                "status": "Open",
                "reduceOnly": false,
                "updatedAt": "1773228715100"
            }]
        })
        .to_string();

        let _ = adapter.on_ws_text(&stale_frame).expect("stale order");
        let after = adapter.orders.get("deun-2002").expect("order exists");
        assert_eq!(after.status, OrderStatus::Filled);
        assert_eq!(after.filled_quantity, 0.5);
        assert_eq!(after.origin, "strategy-alpha");
    }

    #[test]
    fn subscribe_ack_with_account_topic_clears_degraded_and_restores_ws_source() {
        let adapter = test_adapter();
        adapter
            .running
            .store(true, std::sync::atomic::Ordering::SeqCst);
        adapter
            .rest_ok
            .store(true, std::sync::atomic::Ordering::SeqCst);
        {
            let mut st = adapter.ws_state.lock().expect("ws_state lock");
            st.degraded = true;
            st.subscribed = false;
        }
        {
            let mut map = adapter.live.write().expect("live write lock");
            map.insert(
                adapter.account_id.clone(),
                crate::core::types::AccountLive {
                    account_id: adapter.account_id.clone(),
                    adapter_id: "popdex".to_string(),
                    wallet_key: None,
                    status: "connected".to_string(),
                    latency_ms: Some(25),
                    equity_usd: 1000.0,
                    available_usd: Some(800.0),
                    pnl_usd: Some(0.0),
                    currency: "USDT".to_string(),
                    positions: vec![],
                    source: "rest".to_string(),
                    degraded: true,
                    error: Some("WS 已断开".to_string()),
                    ts: 1000,
                },
            );
        }

        let ack = serde_json::json!({
            "event": "subscribe",
            "arg": { "walletId": adapter.wallet_hex, "topic": "account" }
        })
        .to_string();

        let reply = adapter.on_ws_text(&ack).expect("subscribe ack ok");
        assert!(reply.is_none());

        let st = adapter.ws_state.lock().expect("ws_state lock");
        assert!(st.subscribed, "subscribe ack must mark subscribed=true");
        assert!(!st.degraded, "subscribe ack must clear ws_state.degraded");
        drop(st);

        let entry = adapter
            .live
            .read()
            .expect("live read lock")
            .get(&adapter.account_id)
            .cloned()
            .expect("live entry exists");
        assert!(!entry.degraded, "subscribe ack must clear live.degraded");
        assert_eq!(entry.source, "ws", "subscribe ack must restore source=ws");
        assert!(entry.error.is_none());
    }

    #[test]
    fn ws_position_and_plan_order_frames_update_live_and_preserve_trigger_metadata() {
        let adapter = test_adapter();
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);
        adapter.rest_ok.store(true, std::sync::atomic::Ordering::SeqCst);

        // 1. WS "position" frame must update snapshot + live directly (no REST needed).
        let pos_frame = serde_json::json!({
            "arg": { "walletId": adapter.wallet_hex, "topic": "position" },
            "data": [{
                "category": "Futures",
                "symbol": "BTCUSDT",
                "holdQty": "0.25",
                "positionSide": "Long",
                "avgOpenPrice": "90000",
                "markPrice": "91000",
                "unPnl": "250.5",
                "liquidationPrice": "75000",
                "initialMargin": "2250",
                "symbolLeverage": "10",
                "marginMode": "Cross"
            }]
        })
        .to_string();
        adapter.on_ws_text(&pos_frame).expect("position frame ok");
        {
            let live = adapter.live.read().unwrap();
            let entry = live.get(&adapter.account_id).expect("live entry created");
            assert_eq!(entry.positions.len(), 1);
            assert_eq!(entry.positions[0].symbol, "BTCUSDT");
            assert!((entry.positions[0].qty - 0.25).abs() < 1e-9);
            assert!((entry.pnl_usd.unwrap() - 250.5).abs() < 1e-9);
        }

        // 2. WS "position" with holdQty=0 must remove the closed position immediately.
        let close_frame = serde_json::json!({
            "arg": { "walletId": adapter.wallet_hex, "topic": "position" },
            "data": [{
                "category": "Futures",
                "symbol": "BTCUSDT",
                "holdQty": "0",
                "positionSide": "Long"
            }]
        })
        .to_string();
        adapter.on_ws_text(&close_frame).expect("close position frame ok");
        {
            let live = adapter.live.read().unwrap();
            let entry = live.get(&adapter.account_id).expect("live entry exists");
            assert!(entry.positions.is_empty(), "holdQty=0 must remove closed position");
        }

        // 3. WS "order" frame for a plan/trigger order must preserve trigger_px & order_type="trigger".
        let plan_frame = serde_json::json!({
            "arg": { "walletId": adapter.wallet_hex, "topic": "order" },
            "data": [{
                "orderId": "888123",
                "clientOid": "cloid-sl-1",
                "symbol": "BTCUSDT",
                "side": "Sell",
                "qty": "0.25",
                "status": "WaitToTrigger",
                "isReduceOnly": true,
                "plan": { "triggerPrice": "88000", "executePrice": "0" }
            }]
        })
        .to_string();
        adapter.on_ws_text(&plan_frame).expect("plan order frame ok");
        let stored = adapter.orders.get("cloid-sl-1").expect("trigger order stored");
        assert_eq!(stored.order_type, "trigger");
        assert_eq!(stored.trigger_px, Some(88000.0));
        assert!(stored.reduce_only);
    }

    #[test]
    fn position_frame_with_parse_error_fails_closed_without_mutating_snapshot() {
        let adapter = test_adapter();
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);
        adapter.rest_ok.store(true, std::sync::atomic::Ordering::SeqCst);

        // Seed an active BTCUSDT long position first.
        let seed_frame = serde_json::json!({
            "arg": { "walletId": adapter.wallet_hex, "topic": "position" },
            "data": [{
                "category": "Futures",
                "symbol": "BTCUSDT",
                "holdQty": "0.5",
                "positionSide": "Long",
                "avgOpenPrice": "90000",
                "markPrice": "90500",
                "unPnl": "250.0",
                "liquidationPrice": "75000",
                "initialMargin": "4500",
                "symbolLeverage": "10",
                "marginMode": "Cross"
            }]
        })
        .to_string();
        adapter.on_ws_text(&seed_frame).expect("seed frame ok");

        // Send a mixed frame: one valid close row + one malformed row (non-numeric holdQty).
        // Fail-closed invariant: the entire frame must be rejected without mutating existing positions.
        let bad_frame = serde_json::json!({
            "arg": { "walletId": adapter.wallet_hex, "topic": "position" },
            "data": [
                {
                    "category": "Futures",
                    "symbol": "BTCUSDT",
                    "holdQty": "0",
                    "positionSide": "Long"
                },
                {
                    "category": "Futures",
                    "symbol": "ETHUSDT",
                    "holdQty": "not-a-number",
                    "positionSide": "Short"
                }
            ]
        })
        .to_string();
        adapter.on_ws_text(&bad_frame).expect("bad frame returns Ok(None) fail-closed");

        let live = adapter.live.read().unwrap();
        let entry = live.get(&adapter.account_id).expect("live entry preserved");
        assert_eq!(entry.positions.len(), 1, "fail-closed frame must not drop BTCUSDT");
        assert_eq!(entry.positions[0].symbol, "BTCUSDT");
        assert!((entry.positions[0].qty - 0.5).abs() < 1e-9);
    }

    #[test]
    fn stale_position_frame_rejected_by_watermark_preserves_fill_derived_position() {
        let adapter = test_adapter();
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);
        adapter.rest_ok.store(true, std::sync::atomic::Ordering::SeqCst);

        // Seed stale snapshot with 0 positions and newer fill-derived live position (qty 1.0).
        {
            let mut snap = crate::core::util::lock_recover(&adapter.snapshot);
            snap.equity_usd = 5000.0;
            snap.positions.clear();
        }
        {
            let fill_pos = crate::core::types::LivePosition {
                symbol: "BTCUSDT".to_string(),
                side: "long".to_string(),
                qty: 1.0,
                entry_price: 90000.0,
                mark_price: 90100.0,
                unrealized_pnl: 100.0,
                liquidation_price: Some(80000.0),
                margin_used: Some(9000.0),
                is_isolated: Some(false),
                leverage: Some(10.0),
                cum_funding_usd: None,
            };
            let live = crate::venues::common::test_support::test_live(
                &adapter.account_id,
                &adapter.id,
                "USDT",
                5000.0,
                vec![fill_pos],
            );
            adapter.live.write().unwrap().insert(adapter.account_id.clone(), live);
        }

        // Advance fill watermark into the future so any current WS position frame is rejected as stale.
        let future = std::time::Instant::now() + std::time::Duration::from_secs(60);
        adapter.reconcile.note_fill_at(&adapter.account_id, future);
        let mut rx = adapter.bus.subscribe();

        // Send a stale WS position frame trying to overwrite BTCUSDT qty to 0.25.
        let stale_frame = serde_json::json!({
            "arg": { "walletId": adapter.wallet_hex, "topic": "position" },
            "data": [{
                "category": "Futures",
                "symbol": "BTCUSDT",
                "holdQty": "0.25",
                "positionSide": "Long",
                "avgOpenPrice": "90000",
                "markPrice": "90100",
                "unPnl": "25.0",
                "liquidationPrice": "80000",
                "initialMargin": "2250",
                "symbolLeverage": "10",
                "marginMode": "Cross"
            }]
        })
        .to_string();
        adapter.on_ws_text(&stale_frame).expect("stale frame ok");

        // Must NOT call fallback publish_live or overwrite fill-derived self.live position.
        assert!(rx.try_recv().is_err(), "watermark-rejected position frame must not publish AccountLive");
        let live = adapter.live.read().unwrap();
        let entry = live.get(&adapter.account_id).expect("live entry preserved");
        assert_eq!(entry.positions.len(), 1);
        assert_eq!(entry.positions[0].symbol, "BTCUSDT");
        assert!(
            (entry.positions[0].qty - 1.0).abs() < 1e-9,
            "fill-derived qty 1.0 must not be overwritten by stale snapshot"
        );
    }
    #[test]
    fn f3_popdex_incremental_ws_position_does_not_reject_earlier_rest_snapshot() {
        use crate::venues::ExchangeAdapter;
        let adapter = test_adapter();
        assert!(
            !adapter.ws_pushes_position_snapshots(),
            "PopDEX WS position push is single-symbol incremental, not a full account snapshot"
        );

        // Simulate a REST full-account snapshot that started BEFORE the WS position frame arrived.
        let rest_start = std::time::Instant::now() - std::time::Duration::from_millis(50);

        let ws_frame = serde_json::json!({
            "arg": { "walletId": adapter.wallet_hex, "topic": "position" },
            "data": [{
                "category": "Futures",
                "symbol": "BTCUSDT",
                "holdQty": "0.5",
                "positionSide": "Long",
                "avgOpenPrice": "90000",
                "markPrice": "90100",
                "unPnl": "50.0",
                "liquidationPrice": "80000",
                "initialMargin": "4500",
                "symbolLeverage": "10",
                "marginMode": "Cross"
            }]
        })
        .to_string();
        adapter.on_ws_text(&ws_frame).expect("ws incremental position ok");

        // The incremental WS frame MUST NOT have advanced the full-snapshot watermark,
        // so the concurrent REST full snapshot started at `rest_start` must still be accepted.
        assert!(
            adapter.reconcile.accept_snapshot(&adapter.account_id, rest_start),
            "PopDEX incremental WS position frame must not advance full-snapshot watermark"
        );
    }

    #[test]
    fn f3_1_popdex_incremental_ws_position_preserves_other_symbol_fill_derived_position() {
        let adapter = test_adapter();
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);
        adapter.rest_ok.store(true, std::sync::atomic::Ordering::SeqCst);
        {
            let fill_pos = crate::core::types::LivePosition {
                symbol: "BTCUSDT".to_string(),
                side: "long".to_string(),
                qty: 1.5,
                entry_price: 90_000.0,
                mark_price: 90_080.0,
                unrealized_pnl: 120.0,
                liquidation_price: None,
                margin_used: Some(13_500.0),
                is_isolated: Some(false),
                leverage: Some(10.0),
                cum_funding_usd: None,
            };
            let live = crate::venues::common::test_support::test_live(
                &adapter.account_id,
                &adapter.id,
                "USDT",
                10_000.0,
                vec![fill_pos],
            );
            adapter.live.write().unwrap().insert(adapter.account_id.clone(), live);
        }
        adapter.reconcile.note_fill(&adapter.account_id);
        std::thread::sleep(std::time::Duration::from_millis(2));

        let eth_frame = serde_json::json!({
            "arg": { "walletId": adapter.wallet_hex, "topic": "position" },
            "data": [{
                "category": "Futures",
                "symbol": "ETHUSDT",
                "holdQty": "2.0",
                "positionSide": "Short",
                "avgOpenPrice": "3000",
                "markPrice": "2985",
                "unPnl": "30.0",
                "liquidationPrice": "3500",
                "initialMargin": "600",
                "symbolLeverage": "10",
                "marginMode": "Cross"
            }]
        })
        .to_string();
        adapter.on_ws_text(&eth_frame).expect("eth incremental position ok");

        let live = adapter.live.read().unwrap();
        let entry = live.get(&adapter.account_id).expect("live entry exists");
        assert_eq!(entry.positions.len(), 2, "must retain BTCUSDT and add ETHUSDT");
        let btc = entry
            .positions
            .iter()
            .find(|p| p.symbol == "BTCUSDT")
            .expect("BTCUSDT fill-derived position must not be clobbered");
        assert!((btc.qty - 1.5).abs() < 1e-9);
        let eth = entry
            .positions
            .iter()
            .find(|p| p.symbol == "ETHUSDT")
            .expect("ETHUSDT incremental position must be applied");
        assert!((eth.qty - 2.0).abs() < 1e-9);
        assert!(
            (entry.pnl_usd.unwrap_or(0.0) - 150.0).abs() < 1e-9,
            "live pnl_usd must reflect both BTCUSDT (120) and ETHUSDT (30)"
        );
    }

}
