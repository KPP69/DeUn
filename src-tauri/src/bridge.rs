//! Event bridge forwarding pure crate broadcasts to Tauri frontend events
//! (`market://book`, `catalog://updated`, `account://live`, `order://update`,
//! `app://log`) and asynchronously persisting state snapshots.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use deun_execution::ExecutionEvent;
use deun_market_data::MarketEvent;
use deun_strategy::StrategyEvent;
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

/// Start background event bridges and periodic order reconciliation.
pub fn spawn_bridges(app: AppHandle, state: Arc<AppState>) {
    // 1. Adaptive periodic order reconciliation: 20s healthy / 5s WS-degraded.
    drop(
        state
            .reconcile
            .spawn_adaptive_periodic(Duration::from_secs(20), Duration::from_secs(5)),
    );

    // 2. MarketEvent bridge -> market://book (100ms dirty-set coalesced) & catalog://updated
    {
        let mut rx = state.catalog.subscribe();
        let app = app.clone();
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            let mut dirty_books: HashMap<(String, String), deun_core::OrderBook> = HashMap::new();
            let mut flush_tick = tokio::time::interval(Duration::from_millis(100));
            flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    res = rx.recv() => {
                        match res {
                            Ok(MarketEvent::OrderBookUpdated { exchange_id, symbol, book }) => {
                                dirty_books.insert((exchange_id, symbol), book);
                            }
                            Ok(MarketEvent::CatalogRefreshed { exchange_id, .. }) => {
                                let exported = state.catalog.export_instruments(Some(&exchange_id));
                                state.storage.save_instruments(&exported);
                                let _ = app.emit("catalog://updated", ());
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
                    }
                }
            }
        });
    }

    // 3. ExecutionEvent bridge -> account://live, order://update, fills persistence
    {
        let mut rx = state.execution.subscribe();
        let app = app.clone();
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            let mut ws_deduper = WsLogDeduper::default();
            loop {
                match rx.recv().await {
                    Ok(ExecutionEvent::AccountLiveUpdated(live)) => {
                        let _ = app.emit("account://live", &*live);
                    }
                    Ok(ExecutionEvent::OrderUpdated(order)) => {
                        let _ = app.emit("order://update", &*order);
                        state
                            .storage
                            .save_orders_snapshot(&state.orders.export_snapshot());
                    }
                    Ok(ExecutionEvent::FillApplied { trade, .. }) => {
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

    // 4. StrategyEvent bridge -> strategy://view, logs & strategy records persistence
    {
        let mut rx = state.strategies.subscribe();
        let app = app.clone();
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                match rx.recv().await {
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
                        let _ = app.emit("strategy://view", &*view);
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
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
}
