//! Event bridge forwarding pure crate broadcasts to Tauri frontend events
//! (`market://book`, `catalog://updated`, `account://live`, `order://update`,
//! `strategy://view`, `app://log`) and asynchronously persisting state snapshots.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use deun_core::{OrderInfo, OrderStatus};
use deun_execution::ExecutionEvent;
use deun_market_data::MarketEvent;
use deun_strategy::{StrategyEvent, StrategyView};
use tauri::{AppHandle, Emitter};

use crate::state::{AppState, venue_display_name, ws_status_zh};

/// Per-account deduplication cache for `ExecutionEvent::ConnectionStateChanged`
/// console logs so repeated identical frames never spam the console drawer.
#[derive(Default)]
pub struct WsLogDeduper {
    last: HashMap<String, (String, bool, Option<String>)>,
}

impl WsLogDeduper {
    pub fn should_log(
        &mut self,
        account_id: &str,
        status: &str,
        degraded: bool,
        error: Option<&str>,
    ) -> bool {
        let next = (
            status.to_string(),
            degraded,
            error.map(ToString::to_string),
        );
        if self.last.get(account_id) == Some(&next) {
            return false;
        }
        self.last.insert(account_id.to_string(), next);
        true
    }
}

/// Deduplication cache for `ExecutionEvent::OrderUpdated` error/warn console logs
/// keyed by `(client_order_id, status)` so identical terminal/unresolved updates
/// never spam the console drawer.
#[derive(Default)]
pub struct OrderLogDeduper {
    seen: HashSet<(String, &'static str)>,
}

impl OrderLogDeduper {
    const MAX_ENTRIES: usize = 2048;

    /// Returns `Some(("error" | "warn", reason))` on the first sighting of a
    /// `Rejected`, `Failed`, or `Unresolved` status for a given `client_order_id`.
    pub fn classify_and_dedup(&mut self, order: &OrderInfo) -> Option<(&'static str, String)> {
        let (level, status_tag) = match order.status {
            OrderStatus::Rejected => ("error", "rejected"),
            OrderStatus::Failed => ("error", "failed"),
            OrderStatus::Unresolved => ("warn", "unresolved"),
            _ => return None,
        };
        let key = (order.client_order_id.clone(), status_tag);
        if !self.seen.insert(key) {
            return None;
        }
        if self.seen.len() > Self::MAX_ENTRIES {
            self.seen.clear();
            self.seen
                .insert((order.client_order_id.clone(), status_tag));
        }
        let reason = order
            .error
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(order.status.label_zh())
            .to_string();
        Some((level, reason))
    }
}

/// Signature of structurally significant `StrategyView` fields that warrant
/// immediate frontend emission (bypassing the 250ms dirty-map coalesce window).
#[derive(Clone, Debug, PartialEq, Eq)]
struct StrategyViewSig {
    status_phase: String,
    enabled: bool,
    active_symbol: Option<String>,
    last_error: Option<String>,
    orders_placed: u64,
}

impl StrategyViewSig {
    fn from_view(v: &StrategyView) -> Self {
        Self {
            status_phase: v.status_phase.clone(),
            enabled: v.instance.enabled,
            active_symbol: v.instance.active_symbol.clone(),
            last_error: v.last_error.clone(),
            orders_placed: v.orders_placed,
        }
    }
}

/// Coalesces high-frequency `StrategyEvent::ViewUpdated` frames (e.g. `status_note`
/// live spread bps / `last_eval_ms`) into a 250ms dirty map while passing structural
/// state transitions (`status_phase`, `enabled`, `active_symbol`, `last_error`,
/// `orders_placed`) through immediately.
#[derive(Default)]
pub struct StrategyViewThrottle {
    last_sig: HashMap<String, StrategyViewSig>,
    dirty: HashMap<String, StrategyView>,
}

impl StrategyViewThrottle {
    /// Classify an incoming `StrategyView`: returns `Some(view)` if it should be
    /// emitted immediately, or `None` if it was buffered in the dirty map for the
    /// next periodic flush.
    pub fn on_view(&mut self, view: StrategyView) -> Option<StrategyView> {
        let id = view.instance.id.clone();
        let sig = StrategyViewSig::from_view(&view);
        let structural_change = self.last_sig.get(&id) != Some(&sig);
        if structural_change {
            self.last_sig.insert(id.clone(), sig);
            self.dirty.remove(&id);
            Some(view)
        } else {
            self.dirty.insert(id, view);
            None
        }
    }

    /// Drain all buffered low-priority view updates for periodic emission.
    pub fn drain_dirty(&mut self) -> Vec<StrategyView> {
        self.dirty.drain().map(|(_, v)| v).collect()
    }
}

/// Start background event bridges and periodic order reconciliation.
pub fn spawn_bridges(app: AppHandle, state: Arc<AppState>) {
    // 1. Adaptive periodic order reconciliation: 20s healthy / 5s WS-degraded.
    drop(
        state
            .reconcile
            .spawn_adaptive_periodic(Duration::from_secs(20), Duration::from_secs(5)),
    );

    // 2. MarketEvent bridge -> market://book (UI-only, 150ms coalesced) & catalog://updated (debounced)
    {
        let mut rx = state.catalog.subscribe();
        let app = app.clone();
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            let mut dirty_books: HashMap<(String, String), deun_core::OrderBook> = HashMap::new();
            let mut catalog_dirty = false;
            let mut flush_tick = tokio::time::interval(Duration::from_millis(150));
            flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    res = rx.recv() => {
                        match res {
                            Ok(MarketEvent::OrderBookUpdated { exchange_id, symbol, book }) => {
                                if state.realtime.is_ui_wanted(&exchange_id, &symbol) {
                                    dirty_books.insert((exchange_id, symbol), book);
                                }
                            }
                            Ok(MarketEvent::CatalogRefreshed { exchange_id, .. }) => {
                                let exported = state.catalog.export_instruments(Some(&exchange_id));
                                let st = Arc::clone(&state);
                                tokio::task::spawn_blocking(move || {
                                    st.storage.save_instruments(&exported);
                                });
                                catalog_dirty = true;
                            }
                            Ok(MarketEvent::StreamReconnected { exchange_id, .. }) => {
                                state.push_log(
                                    "info",
                                    "行情",
                                    format!("{} 行情 WS 已重连", venue_display_name(&exchange_id)),
                                );
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    _ = flush_tick.tick() => {
                        for (_, book) in dirty_books.drain() {
                            let _ = app.emit("market://book", &book);
                        }
                        if catalog_dirty {
                            catalog_dirty = false;
                            let _ = app.emit("catalog://updated", ());
                        }
                    }
                }
            }
        });
    }

    // 3. ExecutionEvent bridge -> account://live, order://update, fills persistence & logs
    {
        let mut rx = state.execution.subscribe();
        let app = app.clone();
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            let mut ws_deduper = WsLogDeduper::default();
            let mut order_deduper = OrderLogDeduper::default();
            loop {
                match rx.recv().await {
                    Ok(ExecutionEvent::AccountLiveUpdated(live)) => {
                        let _ = app.emit("account://live", &*live);
                    }
                    Ok(ExecutionEvent::OrderUpdated(order)) => {
                        if let Some((level, reason)) = order_deduper.classify_and_dedup(&order) {
                            let tag = state.account_display_tag(&order.account_id);
                            let side_zh = if order.side.eq_ignore_ascii_case("buy") {
                                "买入"
                            } else {
                                "卖出"
                            };
                            let prefix = if level == "error" {
                                "订单失败"
                            } else {
                                "订单待确认"
                            };
                            state.push_log(
                                level,
                                "交易",
                                format!("{tag} {} {side_zh} {prefix}：{reason}", order.symbol),
                            );
                        }
                        let _ = app.emit("order://update", &*order);
                        state
                            .storage
                            .save_orders_snapshot(&state.orders.export_snapshot());
                    }
                    Ok(ExecutionEvent::FillApplied { trade, .. }) => {
                        if !trade.trade_id.starts_with("local:") && trade.quantity > 0.0 {
                            let tag = state.account_display_tag(&trade.account_id);
                            let side_zh = if trade.side.eq_ignore_ascii_case("buy") {
                                "买入"
                            } else {
                                "卖出"
                            };
                            state.push_log(
                                "info",
                                "交易",
                                format!(
                                    "{tag} {} {side_zh} 成交 {:.6} @ {:.4}",
                                    trade.symbol, trade.quantity, trade.price
                                ),
                            );
                        }
                        state.record_fill(*trade);
                    }
                    Ok(ExecutionEvent::ConnectionStateChanged {
                        account_id,
                        status,
                        degraded,
                        error,
                        ..
                    }) => {
                        if !ws_deduper.should_log(
                            &account_id,
                            &status,
                            degraded,
                            error.as_deref(),
                        ) {
                            continue;
                        }
                        let tag = state.account_display_tag(&account_id);
                        let status_label = ws_status_zh(&status);
                        let msg = if let Some(e) = error {
                            format!("{tag} 账户 WS {status_label}（{e}）")
                        } else if degraded {
                            format!("{tag} 账户 WS 已降级，已切换 REST 兜底")
                        } else {
                            format!("{tag} 账户 WS {status_label}")
                        };
                        state.push_log(if degraded { "warn" } else { "info" }, "账户", msg);
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }

    // 4. StrategyEvent bridge -> strategy://view (250ms coalesced), logs & strategy records persistence
    {
        let mut rx = state.strategies.subscribe();
        let app = app.clone();
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            let mut view_throttle = StrategyViewThrottle::default();
            let mut flush_tick = tokio::time::interval(Duration::from_millis(250));
            flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    res = rx.recv() => {
                        match res {
                            Ok(StrategyEvent::RoundCompleted(rec)) => {
                                let records = state.strategies.list_records(None, 500);
                                state.storage.save_strategy_records(&records);
                                let tag = state.strategy_display_tag(&rec.strategy_id);
                                state.push_log(
                                    "info",
                                    "策略",
                                    format!(
                                        "{tag} 完成一轮平仓（{}，净盈亏 {:.4} USD）",
                                        rec.symbol, rec.net_pnl_usd
                                    ),
                                );
                            }
                            Ok(StrategyEvent::Alert {
                                strategy_id,
                                level,
                                message,
                                ..
                            }) => {
                                let tag = state.strategy_display_tag(&strategy_id);
                                state.push_log(&level, "策略", format!("{tag}：{message}"));
                            }
                            Ok(StrategyEvent::ViewUpdated(view)) => {
                                if let Some(immediate) = view_throttle.on_view(*view) {
                                    let _ = app.emit("strategy://view", &immediate);
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    _ = flush_tick.tick() => {
                        for view in view_throttle.drain_dirty() {
                            let _ = app.emit("strategy://view", &view);
                        }
                    }
                }
            }
        });
    }

    // 5. Log bridge -> app://log
    {
        let mut rx = state.log_tx.subscribe();
        let app = app.clone();
        tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(entry) => {
                        let _ = app.emit("app://log", &entry);
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deun_core::LegRef;
    use deun_strategy::{SpreadParams, StrategyInstance};

    fn sample_order(cloid: &str, status: OrderStatus, err: Option<&str>) -> OrderInfo {
        OrderInfo {
            order_id: "oid-1".into(),
            client_order_id: cloid.into(),
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            status,
            price: Some(90000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            remaining_quantity: 0.1,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: err.map(ToString::to_string),
            origin: "manual".into(),
            created_at: 1000,
            updated_at: 1000,
        }
    }

    fn sample_view(id: &str, phase: &str, note: &str, orders_placed: u64) -> StrategyView {
        StrategyView {
            instance: StrategyInstance {
                id: id.into(),
                kind: "spread".into(),
                mode: "manual".into(),
                active_symbol: Some("BTC".into()),
                leg_a: LegRef {
                    account_id: "acc-a".into(),
                    exchange_id: "hyperliquid".into(),
                    symbol: "BTC".into(),
                },
                leg_b: LegRef {
                    account_id: "acc-b".into(),
                    exchange_id: "lighter".into(),
                    symbol: "BTC".into(),
                },
                params: SpreadParams::default(),
                enabled: true,
                record_only: false,
                created_at: 1000,
            },
            last_eval_ms: Some(1000),
            last_error: None,
            status_phase: phase.into(),
            status_note: Some(note.into()),
            orders_placed,
        }
    }

    #[test]
    fn ws_log_deduper_suppresses_identical_state_spam() {
        let mut deduper = WsLogDeduper::default();
        assert!(deduper.should_log("acc-1", "connected", false, None));
        assert!(!deduper.should_log("acc-1", "connected", false, None));
        assert!(deduper.should_log("acc-1", "degraded", true, Some("30s timeout")));
        assert!(!deduper.should_log("acc-1", "degraded", true, Some("30s timeout")));
        assert!(deduper.should_log("acc-1", "connected", false, None));
        assert!(deduper.should_log("acc-2", "connected", false, None));
    }

    #[test]
    fn order_log_deduper_classifies_and_dedups_by_cloid_and_status() {
        let mut deduper = OrderLogDeduper::default();
        // Normal states do not produce alert logs.
        assert!(deduper
            .classify_and_dedup(&sample_order("c-1", OrderStatus::Open, None))
            .is_none());
        assert!(deduper
            .classify_and_dedup(&sample_order("c-1", OrderStatus::Filled, None))
            .is_none());

        // Unresolved -> warn once, duplicate suppressed.
        let (lvl, _) = deduper
            .classify_and_dedup(&sample_order("c-2", OrderStatus::Unresolved, Some("timeout")))
            .expect("first unresolved logs");
        assert_eq!(lvl, "warn");
        assert!(deduper
            .classify_and_dedup(&sample_order("c-2", OrderStatus::Unresolved, Some("timeout")))
            .is_none());

        // Transition to Failed -> error once, duplicate suppressed.
        let (lvl2, msg2) = deduper
            .classify_and_dedup(&sample_order("c-2", OrderStatus::Failed, Some("insufficient margin")))
            .expect("failed logs");
        assert_eq!(lvl2, "error");
        assert_eq!(msg2, "insufficient margin");
        assert!(deduper
            .classify_and_dedup(&sample_order("c-2", OrderStatus::Failed, Some("insufficient margin")))
            .is_none());
    }

    #[test]
    fn strategy_view_throttle_emits_structural_changes_immediately_and_coalesces_notes() {
        let mut throttle = StrategyViewThrottle::default();

        // First sighting -> immediate emit.
        let v1 = sample_view("s-1", "watching", "spread +1.2 bps", 0);
        assert!(throttle.on_view(v1).is_some());
        assert!(throttle.drain_dirty().is_empty());

        // Only status_note / last_eval_ms changed -> coalesced into dirty map.
        let mut v2 = sample_view("s-1", "watching", "spread +1.5 bps", 0);
        v2.last_eval_ms = Some(1050);
        assert!(throttle.on_view(v2).is_none());

        let mut v3 = sample_view("s-1", "watching", "spread +1.8 bps", 0);
        v3.last_eval_ms = Some(1100);
        assert!(throttle.on_view(v3).is_none());

        // Flush returns only the latest coalesced snapshot.
        let flushed = throttle.drain_dirty();
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].status_note.as_deref(), Some("spread +1.8 bps"));

        // Structural change (status_phase or orders_placed) -> immediate emit + clears dirty.
        let v4 = sample_view("s-1", "watching", "spread +2.0 bps", 0);
        assert!(throttle.on_view(v4).is_none());
        let v5 = sample_view("s-1", "cooldown", "rate limited", 1);
        let imm = throttle.on_view(v5).expect("structural change emits immediately");
        assert_eq!(imm.status_phase, "cooldown");
        assert_eq!(imm.orders_placed, 1);
        assert!(throttle.drain_dirty().is_empty());
    }
}
