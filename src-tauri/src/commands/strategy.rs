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
pub async fn list_strategies(state: State<'_, Arc<AppState>>) -> Result<Vec<StrategyView>, String> {
    Ok(state.strategies.list_views())
}

#[tauri::command]
pub async fn list_strategy_records(
    state: State<'_, Arc<AppState>>,
    limit: Option<usize>,
) -> Result<Vec<StrategyRecord>, String> {
    Ok(state.strategies.list_records(None, limit.unwrap_or(200)))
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
    let res = match state.strategies.save_strategy(input) {
        Ok(r) => r,
        Err(err) => {
            state.push_log("error", "策略", format!("保存策略失败：{err}"));
            return Err(err);
        }
    };
    if let Err(err) = state
        .storage
        .save_strategies(&state.strategies.export_instances())
    {
        state.push_log("error", "策略", format!("保存策略失败：{err}"));
        return Err(err);
    }
    let tag = state.strategy_display_tag(&res.instance.id);
    let mode_zh = if res.instance.mode == "auto" {
        "Auto 自动选币"
    } else {
        "Manual 手动"
    };
    state.push_log("info", "策略", format!("已保存策略：{tag}（{mode_zh}）"));
    if let Some(ref warn) = res.warning {
        state.push_log("warn", "策略", format!("{tag}：{warn}"));
    }
    Ok(res)
}

#[tauri::command]
pub async fn set_strategy_enabled(
    state: State<'_, Arc<AppState>>,
    id: String,
    enabled: bool,
) -> Result<StrategyInstance, String> {
    let view = match state.strategies.set_enabled(&id, enabled) {
        Ok(v) => v,
        Err(err) => {
            state.push_log("error", "策略", format!("切换策略状态失败：{err}"));
            return Err(err);
        }
    };
    if let Err(err) = state
        .storage
        .save_strategies(&state.strategies.export_instances())
    {
        state.push_log("error", "策略", format!("持久化策略状态失败：{err}"));
        return Err(err);
    }
    let tag = state.strategy_display_tag(&view.instance.id);
    let action_zh = if enabled { "已启动" } else { "已暂停" };
    state.push_log("info", "策略", format!("{action_zh}策略：{tag}"));
    Ok(view.instance)
}

#[tauri::command]
pub async fn delete_strategy(
    state: State<'_, Arc<AppState>>,
    id: String,
) -> Result<StrategyInstance, String> {
    let tag = state.strategy_display_tag(&id);
    let existing = match state.strategies.get_view(&id) {
        Some(v) => v.instance,
        None => {
            let err = format!("未找到策略：{id}");
            state.push_log("error", "策略", format!("删除策略失败：{err}"));
            return Err(err);
        }
    };
    if let Err(err) = state.strategies.delete_strategy(&id) {
        state.push_log("error", "策略", format!("删除策略 {tag} 失败：{err}"));
        return Err(err);
    }
    if let Err(err) = state
        .storage
        .save_strategies(&state.strategies.export_instances())
    {
        state.push_log("error", "策略", format!("持久化删除策略失败：{err}"));
        return Err(err);
    }
    state.push_log("info", "策略", format!("已删除策略：{tag}"));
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

/// Structured close target with explicit leg-A / leg-B attribution.
#[derive(Debug, Clone)]
pub(crate) struct CloseTarget {
    pub account_id: String,
    pub exchange_id: String,
    pub symbol: String,
    pub label: String,
    pub is_leg_a: bool,
}

/// Resolve all close targets for a strategy with explicit `is_leg_a` attribution.
///
/// In Auto mode, resolves exact contract symbols via `active_symbol` + `MarketCatalog`,
/// and falls back to scanning live positions on both legs' accounts so no live position
/// is ever missed.
pub(crate) fn resolve_close_targets(
    state: &AppState,
    inst: &StrategyInstance,
) -> Vec<CloseTarget> {
    if inst.mode != "auto" {
        return vec![
            CloseTarget {
                account_id: inst.leg_a.account_id.clone(),
                exchange_id: inst.leg_a.exchange_id.clone(),
                symbol: inst.leg_a.symbol.clone(),
                label: "A 腿".to_string(),
                is_leg_a: true,
            },
            CloseTarget {
                account_id: inst.leg_b.account_id.clone(),
                exchange_id: inst.leg_b.exchange_id.clone(),
                symbol: inst.leg_b.symbol.clone(),
                label: "B 腿".to_string(),
                is_leg_a: false,
            },
        ];
    }

    let mut targets: Vec<CloseTarget> = Vec::new();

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
            targets.push(CloseTarget {
                account_id: inst.leg_a.account_id.clone(),
                exchange_id: inst.leg_a.exchange_id.clone(),
                symbol: cand.symbol_a.clone(),
                label: format!("A 腿({})", cand.symbol_a),
                is_leg_a: true,
            });
            targets.push(CloseTarget {
                account_id: inst.leg_b.account_id.clone(),
                exchange_id: inst.leg_b.exchange_id.clone(),
                symbol: cand.symbol_b.clone(),
                label: format!("B 腿({})", cand.symbol_b),
                is_leg_a: false,
            });
        }
    }

    // Fallback scan: include any live non-zero position on either leg's account not yet listed.
    for (leg, prefix, is_leg_a) in [(&inst.leg_a, "A 腿", true), (&inst.leg_b, "B 腿", false)] {
        if let Some(live) = state.accounts.get_live(&leg.account_id) {
            for pos in live.positions {
                if pos.qty.abs() > 1e-9 {
                    let already = targets
                        .iter()
                        .any(|t| t.account_id == leg.account_id && t.symbol == pos.symbol);
                    if !already {
                        targets.push(CloseTarget {
                            account_id: leg.account_id.clone(),
                            exchange_id: leg.exchange_id.clone(),
                            symbol: pos.symbol.clone(),
                            label: format!("{prefix}({})", pos.symbol),
                            is_leg_a,
                        });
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

    let active_round_opt = state.strategies.rounds().active_round(strategy_id);
    // Primary (symbol_a, symbol_b) belonging to the active round, so Auto-mode fallback scans
    // of unrelated symbols on the same account still get closed without polluting round PnL.
    let primary_pair: Option<(String, String)> = if inst.mode != "auto" {
        Some((inst.leg_a.symbol.clone(), inst.leg_b.symbol.clone()))
    } else {
        let base_opt = inst
            .active_symbol
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| active_round_opt.as_ref().map(|r| r.symbol.as_str()));
        base_opt.map(|base| {
            let candidates = state.catalog.rank_common_symbols_with_max_diff(
                &inst.leg_a.exchange_id,
                &inst.leg_b.exchange_id,
                "spread",
                inst.params.max_price_diff_bps,
            );
            candidates
                .into_iter()
                .find(|c| {
                    c.base_symbol.eq_ignore_ascii_case(base)
                        || c.symbol_a.eq_ignore_ascii_case(base)
                        || c.symbol_b.eq_ignore_ascii_case(base)
                })
                .map(|c| (c.symbol_a, c.symbol_b))
                .unwrap_or_else(|| (base.to_string(), base.to_string()))
        })
    };

    let mut summary = Vec::new();
    let mut filled_a = 0.0f64;
    let mut filled_b = 0.0f64;
    let mut px_a_opt: Option<f64> = None;
    let mut px_b_opt: Option<f64> = None;
    let mut ref_px_a: Option<f64> = None;
    let mut ref_px_b: Option<f64> = None;
    let mut attempted = 0usize;
    let mut succeeded = 0usize;

    for target in &targets {
        let belongs_to_round = primary_pair.as_ref().is_none_or(|(sym_a, sym_b)| {
            if target.is_leg_a {
                target.symbol.eq_ignore_ascii_case(sym_a)
            } else {
                target.symbol.eq_ignore_ascii_case(sym_b)
            }
        });
        let qty = state
            .accounts
            .position_qty(&target.account_id, &target.symbol);
        let ref_px = state
            .catalog
            .get_market(&target.exchange_id, &target.symbol)
            .and_then(|m| m.mid_px.or(m.mark_px))
            .unwrap_or(0.0);
        if ref_px > 0.0 && belongs_to_round {
            if target.is_leg_a {
                ref_px_a = Some(ref_px);
            } else {
                ref_px_b = Some(ref_px);
            }
        }
        if qty.abs() <= 1e-9 {
            summary.push(format!("{} 无持仓", target.label));
            continue;
        }
        attempted += 1;
        let close_side = if qty > 0.0 { "sell" } else { "buy" };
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
            exchange_id: target.exchange_id.clone(),
            account_id: target.account_id.clone(),
            symbol: target.symbol.clone(),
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
                        .wait_order_settled(&target.account_id, &cloid, ord, Duration::from_secs(5))
                        .await
                } else {
                    ord
                };
                let fill_q = if final_ord.filled_quantity > 0.0 {
                    final_ord.filled_quantity
                } else if final_ord.status == deun_core::OrderStatus::Filled {
                    final_ord.quantity
                } else {
                    0.0
                };
                if fill_q > 0.0 {
                    succeeded += 1;
                    if belongs_to_round {
                        let fill_px = final_ord
                            .average_fill_price
                            .or(final_ord.price)
                            .filter(|p| p.is_finite() && *p > 0.0);
                        if target.is_leg_a {
                            filled_a += fill_q;
                            px_a_opt = fill_px.or(px_a_opt);
                        } else {
                            filled_b += fill_q;
                            px_b_opt = fill_px.or(px_b_opt);
                        }
                    }
                }
                summary.push(format!(
                    "{} 已发平仓单（{} {:.6}，{}）",
                    target.label,
                    close_side,
                    final_ord.quantity,
                    final_ord.status.label_zh()
                ));
            }
            Err(e) => summary.push(format!("{} 平仓失败：{e}", target.label)),
        }
    }

    let close_qty = if filled_a > 1e-12 && filled_b > 1e-12 {
        filled_a.min(filled_b)
    } else {
        filled_a.max(filled_b)
    };
    if let Some(open_round) = active_round_opt
        && close_qty > 1e-12
    {
        let px_a = px_a_opt
            .or(ref_px_a)
            .unwrap_or(open_round.avg_entry_a);
        let px_b = px_b_opt
            .or(ref_px_b)
            .unwrap_or(open_round.avg_entry_b);
        let fee_a = state
            .accounts
            .account_taker_fee_bps(&inst.leg_a.account_id);
        let fee_b = state
            .accounts
            .account_taker_fee_bps(&inst.leg_b.account_id);
        if state
            .strategies
            .rounds()
            .record_close(
                strategy_id,
                close_qty,
                px_a,
                px_b,
                fee_a,
                fee_b,
                "manual_close",
                deun_venues::common::now_ms(),
            )
            .is_some()
        {
            state
                .storage
                .save_strategy_records(&state.strategies.list_records(None, 200));
        }
    }

    let all_flat = targets
        .iter()
        .all(|t| state.accounts.position_qty(&t.account_id, &t.symbol).abs() <= 1e-9);
    if all_flat || (attempted > 0 && succeeded == attempted) {
        state.strategies.rounds().clear_active(strategy_id);
    }
    let summary_text = summary.join("；");
    let tag = state.strategy_display_tag(strategy_id);
    let partial_failed = attempted > succeeded;
    state.push_log(
        if partial_failed { "warn" } else { "info" },
        "策略",
        format!("{tag} 手动平仓：{summary_text}"),
    );
    Ok(summary_text)
}

#[tauri::command]
pub async fn close_strategy_positions(
    state: State<'_, Arc<AppState>>,
    strategy_id: String,
) -> Result<String, String> {
    match close_strategy_positions_inner(&state, &strategy_id).await {
        Ok(msg) => Ok(msg),
        Err(err) => {
            state.push_log("error", "策略", format!("手动平仓失败：{err}"));
            Err(err)
        }
    }
}

#[tauri::command]
pub async fn analyze_premium(
    state: State<'_, Arc<AppState>>,
    pair_key: String,
    _hours: f64,
    fees_bps: f64,
) -> Result<PremiumAnalysis, String> {
    let st = Arc::clone(&state);
    tokio::task::spawn_blocking(move || st.strategies.auto_pool().analyze_pair(&pair_key, fees_bps))
        .await
        .map_err(|e| format!("历史分析任务中断：{e}"))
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
pub async fn analyze_auto_pool(
    state: State<'_, Arc<AppState>>,
    strategy_id: String,
) -> Result<AutoPoolAnalysis, String> {
    let st = Arc::clone(&state);
    tokio::task::spawn_blocking(move || analyze_auto_pool_inner(&st, &strategy_id))
        .await
        .map_err(|e| format!("监控池分析任务失败：{e}"))?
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

    #[tokio::test]
    async fn manual_close_records_strategy_pnl_to_memory_and_sqlite() {
        let dir = std::env::temp_dir().join(format!(
            "deun_manual_close_rec_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let state = AppState::init(dir.clone(), true).unwrap();
        let va = Arc::new(CloseMockVenue::new("hyperliquid"));
        let vb = Arc::new(CloseMockVenue::new("lighter"));
        state
            .accounts
            .register_venue("acc-a".into(), "hyperliquid".into(), va, false)
            .await
            .unwrap();
        state
            .accounts
            .register_venue("acc-b".into(), "lighter".into(), vb, false)
            .await
            .unwrap();
        state.accounts.set_account_fees("acc-a", 0.01, 0.02);
        state.accounts.set_account_fees("acc-b", 0.01, 0.02);

        state.catalog.seed_instruments(vec![
            Instrument {
                exchange_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                market_id: None,
                tick_size: Some(0.1),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                status: "active".into(),
                updated_at: now_ms(),
            },
            Instrument {
                exchange_id: "lighter".into(),
                symbol: "BTC".into(),
                market_id: Some(1),
                tick_size: Some(0.1),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(8.0),
                settlement_currency: "USDC".into(),
                status: "active".into(),
                updated_at: now_ms(),
            },
        ]);
        state.catalog.apply_bbo("hyperliquid", "BTC", Some(90099.0), Some(90101.0));
        state.catalog.apply_bbo("lighter", "BTC", Some(89999.0), Some(90001.0));

        let saved = state
            .strategies
            .save_strategy(deun_strategy::SaveStrategyInput {
                id: Some("strat-mclose".into()),
                kind: "spread".into(),
                mode: "manual".into(),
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
                enabled: false,
                record_only: false,
            })
            .unwrap()
            .instance;

        // Seed live positions (+0.5 A, -0.5 B) and an open round.
        let ptx = state.accounts.private_event_tx();
        let _ = ptx.send(deun_core::PrivateEvent::AccountUpdated(AccountLive {
            account_id: "acc-a".into(),
            adapter_id: "hyperliquid".into(),
            wallet_key: None,
            status: "connected".into(),
            latency_ms: Some(10),
            equity_usd: 10000.0,
            available_usd: Some(8000.0),
            pnl_usd: Some(0.0),
            currency: "USDC".into(),
            positions: vec![LivePosition {
                symbol: "BTC".into(),
                side: "long".into(),
                qty: 0.5,
                entry_price: 90000.0,
                mark_price: 90100.0,
                unrealized_pnl: 50.0,
            }],
            error: None,
            source: "ws".into(),
            degraded: false,
            ts: now_ms(),
        }));
        let _ = ptx.send(deun_core::PrivateEvent::AccountUpdated(AccountLive {
            account_id: "acc-b".into(),
            adapter_id: "lighter".into(),
            wallet_key: None,
            status: "connected".into(),
            latency_ms: Some(10),
            equity_usd: 10000.0,
            available_usd: Some(8000.0),
            pnl_usd: Some(0.0),
            currency: "USDC".into(),
            positions: vec![LivePosition {
                symbol: "BTC".into(),
                side: "short".into(),
                qty: 0.5,
                entry_price: 90000.0,
                mark_price: 90000.0,
                unrealized_pnl: 0.0,
            }],
            error: None,
            source: "ws".into(),
            degraded: false,
            ts: now_ms(),
        }));
        tokio::time::sleep(Duration::from_millis(30)).await;

        state.strategies.rounds().record_open(
            &saved.id,
            "spread",
            "BTC",
            "hyperliquid",
            "lighter",
            true,
            0.5,
            90000.0,
            90000.0,
            2.0,
            2.0,
            now_ms(),
        );
        assert!(state.strategies.rounds().active_round(&saved.id).is_some());

        let msg = close_strategy_positions_inner(&state, &saved.id)
            .await
            .unwrap();
        assert!(msg.contains("已发平仓单"));

        let mem_recs = state.strategies.list_records(Some(&saved.id), 10);
        assert_eq!(mem_recs.len(), 1);
        assert_eq!(mem_recs[0].close_reason, "manual_close");
        assert!(mem_recs[0].net_pnl_usd.is_finite());

        state.storage.flush_writes();
        let db_recs = state.storage.load_strategy_records();
        assert_eq!(db_recs.len(), 1);
        assert_eq!(db_recs[0].close_reason, "manual_close");

        let _ = std::fs::remove_dir_all(&dir);
    }

    struct FailingCloseVenue {
        id: String,
    }

    #[async_trait]
    impl PrivateVenue for FailingCloseVenue {
        fn id(&self) -> &str { &self.id }
        fn name(&self) -> &str { &self.id }
        async fn connect(&self) -> VenueResult<()> { Ok(()) }
        async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
        async fn get_open_orders(&self, _: &str) -> VenueResult<Vec<Order>> { Ok(vec![]) }
        async fn place_order(&self, _: OrderRequest) -> VenueResult<Order> {
            Err(VenueError::rejected("exchange rejected close"))
        }
        async fn cancel_order(&self, _: &str, _: &str, _: &str) -> VenueResult<()> { Ok(()) }
        async fn query_order_by_cloid(&self, _: &str, _: &str) -> VenueResult<OrderInfo> {
            Err(VenueError::rejected("not found"))
        }
        async fn query_fills(&self, _: &str, _: &str) -> VenueResult<Vec<TradeInfo>> { Ok(vec![]) }
    }

    #[tokio::test]
    async fn manual_close_preserves_active_round_when_all_close_orders_fail() {
        let dir = std::env::temp_dir().join(format!(
            "deun_manual_close_fail_{}",
            uuid::Uuid::new_v4()
        ));
        let state = AppState::init(dir.clone(), true).unwrap();
        let va = Arc::new(FailingCloseVenue { id: "hyperliquid".into() });
        let vb = Arc::new(FailingCloseVenue { id: "lighter".into() });
        state.accounts.register_venue("acc-a".into(), "hyperliquid".into(), va, false).await.unwrap();
        state.accounts.register_venue("acc-b".into(), "lighter".into(), vb, false).await.unwrap();
        state.catalog.seed_instruments(vec![
            Instrument {
                exchange_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                market_id: None,
                tick_size: Some(0.1),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                status: "active".into(),
                updated_at: now_ms(),
            },
            Instrument {
                exchange_id: "lighter".into(),
                symbol: "BTC".into(),
                market_id: Some(1),
                tick_size: Some(0.1),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(8.0),
                settlement_currency: "USDC".into(),
                status: "active".into(),
                updated_at: now_ms(),
            },
        ]);
        state.catalog.apply_bbo("hyperliquid", "BTC", Some(90099.0), Some(90101.0));
        state.catalog.apply_bbo("lighter", "BTC", Some(89999.0), Some(90001.0));

        let saved = state
            .strategies
            .save_strategy(deun_strategy::SaveStrategyInput {
                id: Some("strat-mclose-fail".into()),
                kind: "spread".into(),
                mode: "manual".into(),
                leg_a: LegRef { account_id: "acc-a".into(), exchange_id: "hyperliquid".into(), symbol: "BTC".into() },
                leg_b: LegRef { account_id: "acc-b".into(), exchange_id: "lighter".into(), symbol: "BTC".into() },
                params: SpreadParams::default(),
                enabled: false,
                record_only: false,
            })
            .unwrap()
            .instance;

        let ptx = state.accounts.private_event_tx();
        for (acc, ex, side) in [("acc-a", "hyperliquid", "long"), ("acc-b", "lighter", "short")] {
            let _ = ptx.send(deun_core::PrivateEvent::AccountUpdated(AccountLive {
                account_id: acc.into(),
                adapter_id: ex.into(),
                wallet_key: None,
                status: "connected".into(),
                latency_ms: Some(10),
                equity_usd: 10000.0,
                available_usd: Some(8000.0),
                pnl_usd: Some(0.0),
                currency: "USDC".into(),
                positions: vec![LivePosition {
                    symbol: "BTC".into(),
                    side: side.into(),
                    qty: 0.5,
                    entry_price: 90000.0,
                    mark_price: 90000.0,
                    unrealized_pnl: 0.0,
                }],
                error: None,
                source: "ws".into(),
                degraded: false,
                ts: now_ms(),
            }));
        }
        tokio::time::sleep(Duration::from_millis(30)).await;

        state.strategies.rounds().record_open(
            &saved.id, "spread", "BTC", "hyperliquid", "lighter",
            true, 0.5, 90000.0, 90000.0, 2.0, 2.0, now_ms(),
        );
        let msg = close_strategy_positions_inner(&state, &saved.id).await.unwrap();
        assert!(msg.contains("失败"), "expected failure summary: {msg}");
        assert!(
            state.strategies.rounds().active_round(&saved.id).is_some(),
            "active_round must be preserved when all close legs fail"
        );
        assert!(state.strategies.list_records(Some(&saved.id), 10).is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn auto_mode_manual_close_records_exact_per_leg_qty_prices_and_pnl() {
        let dir = std::env::temp_dir().join(format!(
            "deun_auto_close_acct_{}",
            uuid::Uuid::new_v4()
        ));
        let state = AppState::init(dir.clone(), true).unwrap();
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
        state.accounts.set_account_fees("acc-a", 0.01, 0.02); // 2 bps
        state.accounts.set_account_fees("acc-b", 0.01, 0.03); // 3 bps

        let now = now_ms();
        state.catalog.seed_instruments(vec![
            Instrument {
                exchange_id: "hyperliquid".into(),
                symbol: "ETH".into(),
                market_id: None,
                tick_size: Some(0.01),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                status: "active".into(),
                updated_at: now,
            },
            Instrument {
                exchange_id: "lighter".into(),
                symbol: "ETH".into(),
                market_id: Some(2),
                tick_size: Some(0.01),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(8.0),
                settlement_currency: "USDC".into(),
                status: "active".into(),
                updated_at: now,
            },
            Instrument {
                exchange_id: "hyperliquid".into(),
                symbol: "SOL".into(),
                market_id: None,
                tick_size: Some(0.01),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                status: "active".into(),
                updated_at: now,
            },
        ]);
        // Distinct BBOs on A (3020) and B (3000) so leg A and leg B fill prices are distinguishable.
        state.catalog.apply_bbo("hyperliquid", "ETH", Some(3019.0), Some(3021.0));
        state.catalog.apply_bbo("lighter", "ETH", Some(2999.0), Some(3001.0));
        state.catalog.apply_bbo("hyperliquid", "SOL", Some(149.0), Some(151.0));

        // Seed 1.0 ETH long on A, 1.0 ETH short on B, plus an unrelated 2.0 SOL position on A
        // to verify fallback scan closes SOL without polluting the ETH round record.
        let ptx = state.accounts.private_event_tx();
        let _ = ptx.send(deun_core::PrivateEvent::AccountUpdated(AccountLive {
            account_id: "acc-a".into(),
            adapter_id: "hyperliquid".into(),
            wallet_key: None,
            status: "connected".into(),
            latency_ms: Some(10),
            equity_usd: 10000.0,
            available_usd: Some(8000.0),
            pnl_usd: Some(0.0),
            currency: "USDC".into(),
            positions: vec![
                LivePosition {
                    symbol: "ETH".into(),
                    side: "long".into(),
                    qty: 1.0,
                    entry_price: 3000.0,
                    mark_price: 3020.0,
                    unrealized_pnl: 20.0,
                },
                LivePosition {
                    symbol: "SOL".into(),
                    side: "long".into(),
                    qty: 2.0,
                    entry_price: 150.0,
                    mark_price: 150.0,
                    unrealized_pnl: 0.0,
                },
            ],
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
            equity_usd: 10000.0,
            available_usd: Some(8000.0),
            pnl_usd: Some(0.0),
            currency: "USDC".into(),
            positions: vec![LivePosition {
                symbol: "ETH".into(),
                side: "short".into(),
                qty: 1.0,
                entry_price: 3010.0,
                mark_price: 3000.0,
                unrealized_pnl: 10.0,
            }],
            error: None,
            source: "ws".into(),
            degraded: false,
            ts: now,
        }));
        tokio::time::sleep(Duration::from_millis(40)).await;

        let params = SpreadParams {
            max_price_diff_bps: 500.0,
            ..Default::default()
        };
        state.strategies.hydrate_instances(vec![StrategyInstance {
            id: "s-auto-acct".into(),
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
            params,
            enabled: false,
            record_only: false,
            created_at: now,
        }]);

        state.strategies.rounds().record_open(
            "s-auto-acct",
            "spread",
            "ETH",
            "hyperliquid",
            "lighter",
            true, // long A, short B
            1.0,
            3000.0,
            3010.0,
            2.0,
            3.0,
            now,
        );

        let msg = close_strategy_positions_inner(&state, "s-auto-acct")
            .await
            .expect("auto manual close ok");
        assert!(msg.contains("已发平仓单"), "unexpected msg: {msg}");

        // Verify all 3 positions (ETH A, ETH B, SOL fallback) were sent close orders.
        assert_eq!(va.orders.lock().unwrap().len(), 2);
        assert_eq!(vb.orders.lock().unwrap().len(), 1);

        // Verify round accounting recorded EXACTLY 1.0 ETH with distinct A/B close fill prices
        // (px_a = 3020 * (1 - 0.002) = 3013.96, px_b = 3000 * (1 + 0.002) = 3006.0) and exact
        // fees & net PnL — never falling back to avg_entry_a or double-counting leg B.
        let recs = state.strategies.list_records(Some("s-auto-acct"), 10);
        assert_eq!(recs.len(), 1);
        let rec = &recs[0];
        assert_eq!(rec.close_reason, "manual_close");
        assert_eq!(rec.symbol, "ETH");
        let expected_px_a = 3020.0 * (1.0 - 0.002);
        let expected_px_b = 3000.0 * (1.0 + 0.002);
        let expected_gross = (expected_px_a - 3000.0) * 1.0 + (3010.0 - expected_px_b) * 1.0;
        let expected_fee = (3000.0 + expected_px_a) * 2e-4 + (3010.0 + expected_px_b) * 3e-4;
        let expected_net = expected_gross - expected_fee;
        assert!(
            (rec.fee_usd - expected_fee).abs() < 1e-3,
            "expected fee {expected_fee:.6}, got {:.6}",
            rec.fee_usd
        );
        assert!(
            (rec.net_pnl_usd - expected_net).abs() < 1e-3,
            "expected net_pnl {expected_net:.6}, got {:.6}",
            rec.net_pnl_usd
        );
        assert!(
            (rec.notional_usd - 3005.0).abs() < 10.0,
            "expected ~3005 USD single-round notional (not 2x), got {:.2}",
            rec.notional_usd
        );

        // Verify SQLite persistence.
        state.storage.flush_writes();
        let db_recs = state.storage.load_strategy_records();
        assert_eq!(db_recs.len(), 1);
        assert!((db_recs[0].net_pnl_usd - expected_net).abs() < 1e-3);
        assert_eq!(db_recs[0].close_reason, "manual_close");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
