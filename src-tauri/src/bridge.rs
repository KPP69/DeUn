//! Event bridge forwarding pure crate broadcasts to Tauri frontend events
//! (`market://book`, `catalog://updated`, `account://live`, `order://update`,
//! `app://log`) and asynchronously persisting state snapshots.

use std::sync::Arc;
use std::time::Duration;

use deun_execution::ExecutionEvent;
use deun_market_data::MarketEvent;
use deun_strategy::StrategyEvent;
use tauri::{AppHandle, Emitter};

use crate::state::AppState;

/// Start background event bridges and periodic order reconciliation.
pub fn spawn_bridges(app: AppHandle, state: Arc<AppState>) {
    // 1. Periodic order reconciliation every 30s.
    drop(state.reconcile.spawn_periodic(Duration::from_secs(30)));

    // 2. MarketEvent bridge -> market://book & catalog://updated
    {
        let mut rx = state.catalog.subscribe();
        let app = app.clone();
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(MarketEvent::OrderBookUpdated { book, .. }) => {
                        let _ = app.emit("market://book", &book);
                    }
                    Ok(MarketEvent::CatalogRefreshed { exchange_id, .. }) => {
                        let exported = state.catalog.export_instruments(Some(&exchange_id));
                        state.storage.save_instruments(&exported);
                        let _ = app.emit("catalog://updated", ());
                    }
                    Ok(MarketEvent::StreamReconnected { exchange_id, .. }) => {
                        state.push_log(
                            "info",
                            "market",
                            format!("{exchange_id} 行情 WS 已重连"),
                        );
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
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
                        adapter_id,
                        status,
                        degraded,
                        error,
                        ..
                    }) => {
                        let msg = if let Some(e) = error {
                            format!("{adapter_id}({account_id}) 账户 WS 状态：{status}（{e}）")
                        } else if degraded {
                            format!("{adapter_id}({account_id}) 账户 WS 降级，已切换 REST 兜底")
                        } else {
                            format!("{adapter_id}({account_id}) 账户 WS 状态：{status}")
                        };
                        state.push_log(if degraded { "warn" } else { "info" }, "account", msg);
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }

    // 4. StrategyEvent bridge -> logs & strategy records persistence
    {
        let mut rx = state.strategies.subscribe();
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(StrategyEvent::RoundCompleted(rec)) => {
                        let records = state.strategies.list_records(None, 500);
                        state.storage.save_strategy_records(&records);
                        state.push_log(
                            "info",
                            "strategy",
                            format!(
                                "策略 {} 完成一轮平仓（{}，净盈亏 {:.4} USD）",
                                rec.strategy_id, rec.symbol, rec.net_pnl_usd
                            ),
                        );
                    }
                    Ok(StrategyEvent::Alert {
                        strategy_id,
                        level,
                        message,
                        ..
                    }) => {
                        state.push_log(&level, &format!("strategy:{strategy_id}"), message);
                    }
                    Ok(StrategyEvent::ViewUpdated(_)) => {}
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
