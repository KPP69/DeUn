//! Strategy CRUD, enable/disable, emergency close, and Auto-pool/premium analysis IPC commands.

use std::sync::Arc;
use std::time::Duration;

use deun_core::OrderRequest;
use deun_strategy::{
    AutoPoolAnalysis, PremiumAnalysis, SaveStrategyInput, SaveStrategyResult, StrategyInstance,
    StrategyRecord, StrategyView,
};
use tauri::State;

use crate::state::AppState;

#[tauri::command]
pub fn list_strategies(state: State<'_, Arc<AppState>>) -> Vec<StrategyView> {
    state.strategies.list_views()
}

#[tauri::command]
pub fn list_strategy_records(
    state: State<'_, Arc<AppState>>,
    limit: Option<usize>,
) -> Vec<StrategyRecord> {
    state.strategies.list_records(None, limit.unwrap_or(200))
}

#[tauri::command]
pub async fn save_strategy(
    state: State<'_, Arc<AppState>>,
    mut input: SaveStrategyInput,
) -> Result<SaveStrategyResult, String> {
    input.params.fee_bps_a = state
        .accounts
        .account_taker_fee_bps(&input.leg_a.account_id);
    input.params.fee_bps_b = state
        .accounts
        .account_taker_fee_bps(&input.leg_b.account_id);
    let res = state.strategies.save_strategy(input)?;
    state
        .storage
        .save_strategies(&state.strategies.export_instances())?;
    Ok(res)
}

#[tauri::command]
pub async fn set_strategy_enabled(
    state: State<'_, Arc<AppState>>,
    id: String,
    enabled: bool,
) -> Result<StrategyInstance, String> {
    let view = state.strategies.set_enabled(&id, enabled)?;
    state
        .storage
        .save_strategies(&state.strategies.export_instances())?;
    Ok(view.instance)
}

#[tauri::command]
pub async fn delete_strategy(
    state: State<'_, Arc<AppState>>,
    id: String,
) -> Result<StrategyInstance, String> {
    let existing = state
        .strategies
        .get_view(&id)
        .ok_or_else(|| format!("未找到策略：{id}"))?
        .instance;
    state.strategies.delete_strategy(&id)?;
    state
        .storage
        .save_strategies(&state.strategies.export_instances())?;
    Ok(existing)
}

#[tauri::command]
pub async fn disable_all_strategies(state: State<'_, Arc<AppState>>) -> Result<usize, String> {
    let views = state.strategies.list_views();
    let disabled = views.iter().filter(|v| v.instance.enabled).count();
    state
        .strategies
        .shutdown_all_graceful(Duration::from_secs(3))
        .await;
    state
        .storage
        .save_strategies(&state.strategies.export_instances())?;
    state.push_log(
        "warn",
        "策略",
        format!("紧急停止：已安全暂停 {disabled} 个运行中的策略"),
    );
    Ok(disabled)
}

/// Resolve all `(account_id, exchange_id, symbol, label)` legs to close for a strategy.
///
/// In Auto mode, resolves exact contract symbols via `active_symbol` + `MarketCatalog`,
/// and falls back to scanning live positions on both legs' accounts so no live position
/// is ever missed.
pub(crate) fn resolve_close_targets(
    state: &AppState,
    inst: &StrategyInstance,
) -> Vec<(String, String, String, String)> {
    if inst.mode != "auto" {
        return vec![
            (
                inst.leg_a.account_id.clone(),
                inst.leg_a.exchange_id.clone(),
                inst.leg_a.symbol.clone(),
                "A 腿".to_string(),
            ),
            (
                inst.leg_b.account_id.clone(),
                inst.leg_b.exchange_id.clone(),
                inst.leg_b.symbol.clone(),
                "B 腿".to_string(),
            ),
        ];
    }

    let mut targets: Vec<(String, String, String, String)> = Vec::new();

    if let Some(ref active_base) = inst.active_symbol
        && !active_base.trim().is_empty()
    {
        let candidates = state.catalog.rank_common_symbols_with_max_diff(
            &inst.leg_a.exchange_id,
            &inst.leg_b.exchange_id,
            "spread",
            inst.params.max_price_diff_bps,
        );
        if let Some(cand) = candidates
            .iter()
            .find(|c| c.base_symbol.eq_ignore_ascii_case(active_base))
        {
            targets.push((
                inst.leg_a.account_id.clone(),
                inst.leg_a.exchange_id.clone(),
                cand.symbol_a.clone(),
                format!("A 腿({})", cand.symbol_a),
            ));
            targets.push((
                inst.leg_b.account_id.clone(),
                inst.leg_b.exchange_id.clone(),
                cand.symbol_b.clone(),
                format!("B 腿({})", cand.symbol_b),
            ));
        }
    }

    // Fallback scan: include any live non-zero position on either leg's account not yet listed.
    for (leg, prefix) in [(&inst.leg_a, "A 腿"), (&inst.leg_b, "B 腿")] {
        if let Some(live) = state.accounts.get_live(&leg.account_id) {
            for pos in live.positions {
                if pos.qty.abs() > 1e-9 {
                    let already = targets
                        .iter()
                        .any(|(acc, _, sym, _)| acc == &leg.account_id && sym == &pos.symbol);
                    if !already {
                        targets.push((
                            leg.account_id.clone(),
                            leg.exchange_id.clone(),
                            pos.symbol.clone(),
                            format!("{prefix}({})", pos.symbol),
                        ));
                    }
                }
            }
        }
    }

    targets
}

/// Core implementation of `close_strategy_positions` (callable from both IPC and unit tests).
pub(crate) async fn close_strategy_positions_inner(
    state: &AppState,
    strategy_id: &str,
) -> Result<String, String> {
    let view = state
        .strategies
        .get_view(strategy_id)
        .ok_or_else(|| format!("未找到策略：{strategy_id}"))?;
    let inst = view.instance;

    // P0-6: Gracefully pause the strategy and wait for any in-flight round/rescue to finish.
    state
        .strategies
        .stop_strategy_graceful(strategy_id, Duration::from_secs(3))
        .await;
    let _ = state
        .storage
        .save_strategies(&state.strategies.export_instances());

    // Acquire per-strategy round lock while sending close orders.
    let round_lock = state.strategies.strategy_round_lock(strategy_id);
    let _round_guard = round_lock.lock().await;

    let targets = resolve_close_targets(state, &inst);
    if targets.is_empty() {
        state.strategies.rounds().clear_active(strategy_id);
        return Ok("当前策略无可平持仓".to_string());
    }

    let mut summary = Vec::new();
    for (account_id, exchange_id, symbol, label) in targets {
        let qty = state.accounts.position_qty(&account_id, &symbol);
        if qty.abs() <= 1e-9 {
            summary.push(format!("{label} 无持仓"));
            continue;
        }
        let close_side = if qty > 0.0 { "sell" } else { "buy" };
        let ref_px = state
            .catalog
            .get_market(&exchange_id, &symbol)
            .and_then(|m| m.mid_px.or(m.mark_px))
            .unwrap_or(0.0);
        let slip = inst.params.hedge_slippage_bps.max(20.0) / 10_000.0;
        let limit_px = if ref_px > 0.0 {
            Some(if close_side == "buy" {
                ref_px * (1.0 + slip)
            } else {
                (ref_px * (1.0 - slip)).max(1e-9)
            })
        } else {
            None
        };
        let req = OrderRequest {
            exchange_id: exchange_id.clone(),
            account_id: account_id.clone(),
            symbol: symbol.clone(),
            side: close_side.to_string(),
            order_type: "ioc".to_string(),
            quantity: qty.abs(),
            price: limit_px,
            client_order_id: None,
            reduce_only: true,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
        };
        match state
            .execution
            .place_order(req, &format!("close:{strategy_id}"))
            .await
        {
            Ok(ord) => {
                let final_ord = if !ord.status.is_terminal() {
                    let cloid = ord.client_order_id.clone();
                    state
                        .reconcile
                        .wait_order_settled(&account_id, &cloid, ord, Duration::from_secs(5))
                        .await
                } else {
                    ord
                };
                summary.push(format!(
                    "{label} 已发平仓单（{} {:.6}，{}）",
                    close_side,
                    final_ord.quantity,
                    final_ord.status.label_zh()
                ));
            }
            Err(e) => summary.push(format!("{label} 平仓失败：{e}")),
        }
    }

    state.strategies.rounds().clear_active(strategy_id);
    Ok(summary.join("；"))
}

#[tauri::command]
pub async fn close_strategy_positions(
    state: State<'_, Arc<AppState>>,
    strategy_id: String,
) -> Result<String, String> {
    close_strategy_positions_inner(&state, &strategy_id).await
}

#[tauri::command]
pub fn analyze_premium(
    state: State<'_, Arc<AppState>>,
    pair_key: String,
    _hours: f64,
    fees_bps: f64,
) -> PremiumAnalysis {
    state.strategies.auto_pool().analyze_pair(&pair_key, fees_bps)
}

pub(crate) fn analyze_auto_pool_inner(
    state: &AppState,
    strategy_id: &str,
) -> Result<AutoPoolAnalysis, String> {
    let view = state
        .strategies
        .get_view(strategy_id)
        .ok_or_else(|| format!("未找到策略：{strategy_id}"))?;
    let inst = view.instance;
    let candidates = state.catalog.rank_common_symbols_with_max_diff(
        &inst.leg_a.exchange_id,
        &inst.leg_b.exchange_id,
        "spread",
        inst.params.max_price_diff_bps,
    );
    let total_fee_bps = state
        .accounts
        .account_taker_fee_bps(&inst.leg_a.account_id)
        + state
            .accounts
            .account_taker_fee_bps(&inst.leg_b.account_id);
    Ok(state.strategies.auto_pool().analyze_pool(
        &inst.leg_a.exchange_id,
        &inst.leg_b.exchange_id,
        &candidates,
        total_fee_bps,
        inst.params.auto_min_upper_bps,
        inst.params.auto_min_lower_bps,
    ))
}

#[tauri::command]
pub fn analyze_auto_pool(
    state: State<'_, Arc<AppState>>,
    strategy_id: String,
) -> Result<AutoPoolAnalysis, String> {
    analyze_auto_pool_inner(&state, &strategy_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use deun_core::{
        AccountLive, Instrument, LegRef, LivePosition, Order, OrderInfo,
        OrderStatus, PrivateVenue, TradeInfo, VenueError, VenueResult,
    };
    use deun_strategy::SpreadParams;
    use deun_venues::common::now_ms;
    use std::sync::Mutex;

    struct CloseMockVenue {
        id: String,
        orders: Mutex<Vec<OrderRequest>>,
    }

    impl CloseMockVenue {
        fn new(id: &str) -> Self {
            Self {
                id: id.into(),
                orders: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl PrivateVenue for CloseMockVenue {
        fn id(&self) -> &str {
            &self.id
        }
        fn name(&self) -> &str {
            &self.id
        }
        async fn connect(&self) -> VenueResult<()> {
            Ok(())
        }
        async fn disconnect(&self) -> VenueResult<()> {
            Ok(())
        }
        async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
            Ok(vec![])
        }
        async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
            self.orders.lock().unwrap().push(req.clone());
            Ok(Order {
                order_id: "close-1".into(),
                client_order_id: req.client_order_id.unwrap_or_default(),
                exchange_id: req.exchange_id,
                account_id: req.account_id,
                symbol: req.symbol,
                side: req.side,
                order_type: req.order_type,
                price: req.price,
                quantity: req.quantity,
                filled_quantity: req.quantity,
                average_fill_price: req.price,
                status: OrderStatus::Filled,
                trigger_px: None,
                tpsl: None,
                ts: now_ms(),
            })
        }
        async fn cancel_order(
            &self,
            _account_id: &str,
            _order_id: &str,
            _symbol: &str,
        ) -> VenueResult<()> {
            Ok(())
        }
        async fn query_order_by_cloid(
            &self,
            _account_id: &str,
            _cloid: &str,
        ) -> VenueResult<OrderInfo> {
            Err(VenueError::rejected("not found"))
        }
        async fn query_fills(
            &self,
            _account_id: &str,
            _cloid: &str,
        ) -> VenueResult<Vec<TradeInfo>> {
            Ok(vec![])
        }
    }

    /// Test 8 (P0-6): Auto-mode `close_strategy_positions` resolves `active_symbol`
    /// and closes live positions on both legs with `reduce_only: true`.
    #[tokio::test]
    async fn auto_mode_close_strategy_positions_resolves_active_symbol_and_closes() {
        let dir =
            std::env::temp_dir().join(format!("deun-auto-close-test-{}", uuid::Uuid::new_v4()));
        let state = AppState::init(dir.clone(), false).expect("init AppState");

        let now = now_ms();
        state.catalog.seed_instruments(vec![
            Instrument {
                exchange_id: "hyperliquid".into(),
                symbol: "ETH".into(),
                tick_size: Some(0.1),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(25.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                market_id: None,
                status: "active".into(),
                updated_at: now,
            },
            Instrument {
                exchange_id: "lighter".into(),
                symbol: "ETH".into(),
                tick_size: Some(0.1),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(25.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                market_id: None,
                status: "active".into(),
                updated_at: now,
            },
        ]);


        let va = Arc::new(CloseMockVenue::new("hyperliquid"));
        let vb = Arc::new(CloseMockVenue::new("lighter"));
        state
            .accounts
            .register_venue("acc-a".into(), "hyperliquid".into(), va.clone(), false)
            .await
            .unwrap();
        state
            .accounts
            .register_venue("acc-b".into(), "lighter".into(), vb.clone(), false)
            .await
            .unwrap();

        // Inject live positions via AccountUpdated private event.
        let ptx = state.accounts.private_event_tx();
        let _ = ptx.send(deun_core::PrivateEvent::AccountUpdated(AccountLive {
            account_id: "acc-a".into(),
            adapter_id: "hyperliquid".into(),
            wallet_key: None,
            status: "connected".into(),
            latency_ms: Some(10),
            equity_usd: 1000.0,
            available_usd: Some(800.0),
            pnl_usd: Some(0.0),
            currency: "USDC".into(),
            positions: vec![LivePosition {
                symbol: "ETH".into(),
                side: "long".into(),
                qty: 0.5,
                entry_price: 3000.0,
                mark_price: 3000.0,
                unrealized_pnl: 0.0,
            }],
            error: None,
            source: "ws".into(),
            degraded: false,
            ts: now,
        }));
        let _ = ptx.send(deun_core::PrivateEvent::AccountUpdated(AccountLive {
            account_id: "acc-b".into(),
            adapter_id: "lighter".into(),
            wallet_key: None,
            status: "connected".into(),
            latency_ms: Some(10),
            equity_usd: 1000.0,
            available_usd: Some(800.0),
            pnl_usd: Some(0.0),
            currency: "USDC".into(),
            positions: vec![LivePosition {
                symbol: "ETH".into(),
                side: "short".into(),
                qty: 0.5,
                entry_price: 3001.0,
                mark_price: 3001.0,
                unrealized_pnl: 0.0,
            }],
            error: None,
            source: "ws".into(),
            degraded: false,
            ts: now,
        }));
        tokio::time::sleep(Duration::from_millis(40)).await;

        // Hydrate an Auto-mode strategy with empty leg symbols and active_symbol = Some("ETH").
        state.strategies.hydrate_instances(vec![StrategyInstance {
            id: "s-auto-close".into(),
            kind: "spread".into(),
            mode: "auto".into(),
            active_symbol: Some("ETH".into()),
            leg_a: LegRef {
                account_id: "acc-a".into(),
                exchange_id: "hyperliquid".into(),
                symbol: "".into(),
            },
            leg_b: LegRef {
                account_id: "acc-b".into(),
                exchange_id: "lighter".into(),
                symbol: "".into(),
            },
            params: SpreadParams::default(),
            enabled: false,
            record_only: false,
            created_at: now,
        }]);

        let msg = close_strategy_positions_inner(&state, "s-auto-close")
            .await
            .expect("close ok");
        assert!(msg.contains("已发平仓单"), "unexpected close msg: {msg}");

        let orders_a = va.orders.lock().unwrap();
        let orders_b = vb.orders.lock().unwrap();
        assert_eq!(orders_a.len(), 1);
        assert_eq!(orders_b.len(), 1);
        assert_eq!(orders_a[0].symbol, "ETH");
        assert_eq!(orders_a[0].side, "sell");
        assert!(orders_a[0].reduce_only);
        assert_eq!(orders_b[0].symbol, "ETH");
        assert_eq!(orders_b[0].side, "buy");
        assert!(orders_b[0].reduce_only);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn analyze_auto_pool_reads_live_account_fees_after_account_update() {
        let dir = std::env::temp_dir().join(format!(
            "deun-auto-pool-live-fees-test-{}",
            uuid::Uuid::new_v4()
        ));
        let state = AppState::init(dir.clone(), false).expect("init AppState");

        state.accounts.set_account_fees("acc-a", 0.01, 0.02); // 2.0 bps
        state.accounts.set_account_fees("acc-b", 0.01, 0.03); // 3.0 bps

        state.strategies.hydrate_instances(vec![StrategyInstance {
            id: "s-auto-fees".into(),
            kind: "spread".into(),
            mode: "auto".into(),
            active_symbol: None,
            leg_a: LegRef {
                account_id: "acc-a".into(),
                exchange_id: "hyperliquid".into(),
                symbol: "".into(),
            },
            leg_b: LegRef {
                account_id: "acc-b".into(),
                exchange_id: "lighter".into(),
                symbol: "".into(),
            },
            // Intentionally leave cached params fees at 0.0 to prove live account table is used.
            params: SpreadParams::default(),
            enabled: false,
            record_only: false,
            created_at: now_ms(),
        }]);

        let first = analyze_auto_pool_inner(&state, "s-auto-fees").expect("first analysis");
        assert!((first.fees_bps - 5.0).abs() < 1e-9);

        // Simulate account fee update on the Account page -> immediately reflected in Auto pool!
        state.accounts.set_account_fees("acc-a", 0.01, 0.045); // 4.5 bps
        state.accounts.set_account_fees("acc-b", 0.0, 0.015); // 1.5 bps

        let second = analyze_auto_pool_inner(&state, "s-auto-fees").expect("second analysis");
        assert!((second.fees_bps - 6.0).abs() < 1e-9);

        let _ = std::fs::remove_dir_all(&dir);
    }

    struct AsyncSubmittedCloseVenue {
        id: String,
    }

    #[async_trait]
    impl PrivateVenue for AsyncSubmittedCloseVenue {
        fn id(&self) -> &str {
            &self.id
        }
        fn name(&self) -> &str {
            &self.id
        }
        async fn connect(&self) -> VenueResult<()> {
            Ok(())
        }
        async fn disconnect(&self) -> VenueResult<()> {
            Ok(())
        }
        async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
            Ok(vec![])
        }
        async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
            Ok(Order {
                order_id: "oid-async-1".into(),
                client_order_id: req.client_order_id.unwrap_or_default(),
                exchange_id: req.exchange_id,
                account_id: req.account_id,
                symbol: req.symbol,
                side: req.side,
                order_type: req.order_type,
                quantity: req.quantity,
                price: req.price,
                status: OrderStatus::Submitted,
                ts: now_ms(),
                trigger_px: None,
                tpsl: None,
                filled_quantity: 0.0,
                average_fill_price: None,
            })
        }
        async fn cancel_order(&self, _: &str, _: &str, _: &str) -> VenueResult<()> {
            Ok(())
        }
        async fn query_order_by_cloid(
            &self,
            account_id: &str,
            cloid: &str,
        ) -> VenueResult<OrderInfo> {
            Ok(OrderInfo {
                order_id: "oid-async-1".into(),
                client_order_id: cloid.to_string(),
                exchange_id: self.id.clone(),
                account_id: account_id.to_string(),
                symbol: "BTC".into(),
                side: "sell".into(),
                order_type: "ioc".into(),
                status: OrderStatus::Filled,
                price: Some(90_000.0),
                quantity: 0.25,
                filled_quantity: 0.25,
                remaining_quantity: 0.0,
                average_fill_price: Some(90_010.0),
                trigger_px: None,
                tpsl: None,
                error: None,
                origin: "close".into(),
                created_at: now_ms(),
                updated_at: now_ms(),
            })
        }
        async fn query_order_by_oid(&self, _: &str, _: u64) -> VenueResult<OrderInfo> {
            Err(VenueError::Unsupported("mock"))
        }
        async fn query_fills(&self, _: &str, _: &str) -> VenueResult<Vec<TradeInfo>> {
            Ok(vec![])
        }
        async fn run(&self) {}
    }

    #[tokio::test]
    async fn close_strategy_positions_waits_for_async_submitted_order_to_settle() {
        let dir = std::env::temp_dir().join(format!(
            "deun-close-settle-test-{}",
            uuid::Uuid::new_v4()
        ));
        let state = AppState::init(dir.clone(), false).expect("init AppState");
        let now = now_ms();

        state.catalog.seed_instruments(vec![Instrument {
            exchange_id: "lighter".into(),
            symbol: "BTC".into(),
            tick_size: Some(0.1),
            step_size: Some(0.01),
            min_notional: Some(10.0),
            max_leverage: Some(20.0),
            funding_interval_h: Some(1.0),
            settlement_currency: "USDC".into(),
            market_id: Some(1),
            status: "active".into(),
            updated_at: now,
        }]);

        let venue = Arc::new(AsyncSubmittedCloseVenue {
            id: "lighter".into(),
        });
        state
            .accounts
            .register_venue(
                "acc-async".into(),
                "lighter".into(),
                venue as Arc<dyn PrivateVenue>,
                false,
            )
            .await
            .unwrap();
        let ptx = state.accounts.private_event_tx();
        let _ = ptx.send(deun_core::PrivateEvent::AccountUpdated(AccountLive {
            account_id: "acc-async".into(),
            adapter_id: "lighter".into(),
            wallet_key: None,
            status: "connected".into(),
            latency_ms: Some(10),
            equity_usd: 1000.0,
            available_usd: Some(900.0),
            pnl_usd: Some(0.0),
            currency: "USDC".into(),
            positions: vec![LivePosition {
                symbol: "BTC".into(),
                side: "long".into(),
                qty: 0.25,
                entry_price: 90_000.0,
                mark_price: 90_000.0,
                unrealized_pnl: 0.0,
            }],
            error: None,
            source: "ws".into(),
            degraded: false,
            ts: now,
        }));
        tokio::time::sleep(Duration::from_millis(50)).await;

        state.strategies.hydrate_instances(vec![StrategyInstance {
            id: "s-async-close".into(),
            kind: "spread".into(),
            mode: "manual".into(),
            active_symbol: None,
            leg_a: LegRef {
                account_id: "acc-async".into(),
                exchange_id: "lighter".into(),
                symbol: "BTC".into(),
            },
            leg_b: LegRef {
                account_id: "acc-other".into(),
                exchange_id: "hyperliquid".into(),
                symbol: "BTC".into(),
            },
            params: SpreadParams::default(),
            enabled: false,
            record_only: false,
            created_at: now,
        }]);

        let msg = close_strategy_positions_inner(&state, "s-async-close")
            .await
            .expect("close ok");
        assert!(
            msg.contains("已成交"),
            "expected settled Filled label in summary, got: {msg}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
