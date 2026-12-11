//! Strategy CRUD, enable/disable, emergency close, and Auto-pool/premium analysis IPC commands.

use std::sync::Arc;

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
pub fn save_strategy(
    state: State<'_, Arc<AppState>>,
    input: SaveStrategyInput,
) -> Result<SaveStrategyResult, String> {
    let res = state.strategies.save_strategy(input)?;
    state
        .storage
        .save_strategies(&state.strategies.export_instances())?;
    Ok(res)
}

#[tauri::command]
pub fn set_strategy_enabled(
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
pub fn delete_strategy(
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
pub fn disable_all_strategies(state: State<'_, Arc<AppState>>) -> Result<usize, String> {
    let views = state.strategies.list_views();
    let mut disabled = 0usize;
    for v in views {
        if v.instance.enabled {
            let _ = state.strategies.set_enabled(&v.instance.id, false);
            disabled += 1;
        }
    }
    state
        .storage
        .save_strategies(&state.strategies.export_instances())?;
    state.push_log(
        "warn",
        "strategy",
        format!("紧急停止：已暂停 {disabled} 个运行中的策略"),
    );
    Ok(disabled)
}

#[tauri::command]
pub async fn close_strategy_positions(
    state: State<'_, Arc<AppState>>,
    strategy_id: String,
) -> Result<String, String> {
    let view = state
        .strategies
        .get_view(&strategy_id)
        .ok_or_else(|| format!("未找到策略：{strategy_id}"))?;
    let inst = view.instance;
    let _ = state.strategies.set_enabled(&strategy_id, false);
    let _ = state
        .storage
        .save_strategies(&state.strategies.export_instances());

    let mut summary = Vec::new();
    for (leg, label) in [(&inst.leg_a, "A 腿"), (&inst.leg_b, "B 腿")] {
        let qty = state.accounts.position_qty(&leg.account_id, &leg.symbol);
        if qty.abs() <= 1e-9 {
            summary.push(format!("{label} 无持仓"));
            continue;
        }
        let close_side = if qty > 0.0 { "sell" } else { "buy" };
        let ref_px = state
            .catalog
            .get_market(&leg.exchange_id, &leg.symbol)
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
            exchange_id: leg.exchange_id.clone(),
            account_id: leg.account_id.clone(),
            symbol: leg.symbol.clone(),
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
            Ok(ord) => summary.push(format!(
                "{label} 已发平仓单（{} {:.6}，{}）",
                close_side,
                ord.quantity,
                ord.status.label_zh()
            )),
            Err(e) => summary.push(format!("{label} 平仓失败：{e}")),
        }
    }
    Ok(summary.join("；"))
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

#[tauri::command]
pub fn analyze_auto_pool(
    state: State<'_, Arc<AppState>>,
    strategy_id: String,
) -> Result<AutoPoolAnalysis, String> {
    let view = state
        .strategies
        .get_view(&strategy_id)
        .ok_or_else(|| format!("未找到策略：{strategy_id}"))?;
    let inst = view.instance;
    let candidates = state.catalog.rank_common_symbols_with_max_diff(
        &inst.leg_a.exchange_id,
        &inst.leg_b.exchange_id,
        "spread",
        inst.params.max_price_diff_bps,
    );
    Ok(state.strategies.auto_pool().analyze_pool(
        &inst.leg_a.exchange_id,
        &inst.leg_b.exchange_id,
        &candidates,
        inst.params.fee_bps_a + inst.params.fee_bps_b,
        inst.params.auto_min_upper_bps,
        inst.params.auto_min_lower_bps,
    ))
}
