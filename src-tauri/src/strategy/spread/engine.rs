//! Independent pre-trade readiness & execution engine for Strategy 1
//! (`spread` — mean reversion).

use rust_decimal::prelude::ToPrimitive;

use crate::core::error::{classify_order_error, OrderErrorKind};
use crate::core::precision::{align_down, to_decimal};
use crate::execution::{self, ExecDeps, PlaceIntent as ExecIntent};
use crate::strategy::guard::{
    self, book_is_fresh, find_book, fresh_unresolved, has_inflight_order, live_of, net_qty,
    spec_for, BookSnapshot, ReadyContext, ReadyResult,
};
#[cfg(test)]
pub(crate) use crate::strategy::rescue::close_rescue_amounts;
use crate::strategy::rescue::{self, ExposureAnomaly, PairSettlementPlan};
use crate::strategy::round_tracker::{
    fmt_num, record_round_close, record_round_close_leg, record_round_open, ClosedLeg,
};
use crate::strategy::runtime::{
    clear_skip, invalidate_strategy_cache, log,
    record_strategy_outcome, set_status_note, set_status_phase, skip,
    top_up_isolated_legs_after_open, RunnerDeps,
};
use crate::strategy::{update_active_symbol, LegRef, StrategyInstance};

use super::auto_pool::spread_state_key;
use super::{premium, rate_guard, rescue_policy, signal};

/// Strategy 1 (`spread`) independent readiness check.
pub fn check_ready(
    exec: &ExecDeps,
    inst: &StrategyInstance,
    now: i64,
    last_trade_ts: Option<(i64, i64)>,
) -> ReadyResult {
    let owner = format!("strategy:{}", inst.id);
    let book_a_opt = find_book(exec, &inst.leg_a);
    let book_b_opt = find_book(exec, &inst.leg_b);
    let mut missing = Vec::new();
    let key_a = (inst.leg_a.exchange_id.clone(), inst.leg_a.symbol.clone());
    if !exec.streams.is_wanted_by(&owner, &key_a)
        || book_a_opt
            .as_ref()
            .map(|b| book_is_fresh(exec, &inst.leg_a, b, now))
            != Some(true)
    {
        missing.push(key_a);
    }
    let key_b = (inst.leg_b.exchange_id.clone(), inst.leg_b.symbol.clone());
    if !exec.streams.is_wanted_by(&owner, &key_b)
        || book_b_opt
            .as_ref()
            .map(|b| book_is_fresh(exec, &inst.leg_b, b, now))
            != Some(true)
    {
        missing.push(key_b);
    }
    if !missing.is_empty() {
        exec.streams.ensure_wanted_for(&owner, missing);
    }
    let Some(book_a) = book_a_opt else { return ReadyResult::Skip("A 腿盘口尚未就绪".to_string()); };
    let Some(book_b) = book_b_opt else { return ReadyResult::Skip("B 腿盘口尚未就绪".to_string()); };
    if !book_is_fresh(exec, &inst.leg_a, &book_a, now) { return ReadyResult::Skip("A 腿盘口陈旧".to_string()); }
    if !book_is_fresh(exec, &inst.leg_b, &book_b, now) { return ReadyResult::Skip("B 腿盘口陈旧".to_string()); }
    if inst.record_only {
        return ReadyResult::RecordOnly { book_a, book_b };
    }
    let Some(live_a) = live_of(exec, &inst.leg_a.account_id) else { return ReadyResult::Skip("无法获取 A 腿可用保证金，请确认账户已连接".to_string()); };
    let Some(live_b) = live_of(exec, &inst.leg_b.account_id) else { return ReadyResult::Skip("无法获取 B 腿可用保证金，请确认账户已连接".to_string()); };
    for (tag, live) in [("A", &live_a), ("B", &live_b)] {
        if live.status != "connected" { return ReadyResult::Skip(format!("{tag} 腿账户状态 {}", live.status)); }
        if live.ts <= 0 { return ReadyResult::Skip(format!("{tag} 腿等待首次权威持仓同步")); }
    }
    let Some(spec_a) = spec_for(exec, &inst.leg_a) else { return ReadyResult::Skip("A 腿标的不在目录中".to_string()); };
    let Some(spec_b) = spec_for(exec, &inst.leg_b) else { return ReadyResult::Skip("B 腿标的不在目录中".to_string()); };

    let has_open_pos = !signal::is_flat_pos(net_qty(&live_a, &inst.leg_a.symbol), spec_a.step_size)
        || !signal::is_flat_pos(net_qty(&live_b, &inst.leg_b.symbol), spec_b.step_size);
    if !has_open_pos {
        for (tag, live) in [("A", &live_a), ("B", &live_b)] {
            if live.degraded {
                return ReadyResult::Skip(format!("{tag} 腿账户数据降级，不开新仓"));
            }
        }
    }

    if has_inflight_order(exec, &inst.id) {
        return ReadyResult::Skip("有在途策略单，等待成交或撤销".to_string());
    }
    if let Some((cloid, age)) = fresh_unresolved(exec, &inst.id, now) {
        return ReadyResult::Skip(format!("等待未确认订单 {cloid}（已 {age} 秒）"));
    }
    if let Some((ts_a, ts_b)) = last_trade_ts {
        if book_a.ts <= ts_a && book_b.ts <= ts_b {
            return ReadyResult::Skip("等待发单后的新盘口帧".to_string());
        }
    }

    ReadyResult::Ready(Box::new(ReadyContext {
        book_a,
        book_b,
        live_a,
        live_b,
        spec_a,
        spec_b,
    }))
}

fn record_miss_strike(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    symbol_key: &str,
    now: i64,
) {
    let triggered_ms = deps
        .spread_guard
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record_miss_or_rescue(&inst.id, symbol_key, inst.params.cooldown_sec, now);
    if let Some(ms) = triggered_ms {
        log(
            deps,
            "warn",
            format!(
                "[冷却] 策略 {} 标的 {} 连续 {} 次未成交/敞口补平，自动冷却 {:.0} 秒",
                inst.display_tag(),
                symbol_key,
                rate_guard::COOLDOWN_STRIKE_THRESHOLD,
                ms as f64 / 1000.0
            ),
        );
    }
}

fn to_exec_intent(
    leg: &LegRef,
    intent: &signal::PlaceIntent,
    origin: &str,
    reduce_only: bool,
) -> ExecIntent {
    ExecIntent {
        account_id: leg.account_id.clone(),
        symbol: leg.symbol.clone(),
        side: intent.side.clone(),
        order_type: intent.order_type.clone(),
        quantity: intent.quantity,
        price: intent.price,
        reduce_only,
        trigger_px: None,
        tpsl: None,
        is_market: None,
        trigger_is_market: None,
        origin: origin.to_string(),
        client_order_id: None,
        trigger_slippage_bps: None,
    }
}

/// Exact multiplicative net spread edge in bps (matches `signal.rs`).
/// - `side_a == "sell"`: `((px_a * (1 - fee_a)) / (px_b * (1 + fee_b)) - 1) * 10_000 - midline_bps`
/// - `side_a == "buy"`:  `((px_b * (1 - fee_b)) / (px_a * (1 + fee_a)) - 1) * 10_000 - reciprocal_midline_bps(midline_bps)`
fn net_edge_bps(
    side_a: &str,
    px_a: f64,
    px_b: f64,
    fee_a_bps: f64,
    fee_b_bps: f64,
    midline_bps: f64,
) -> Option<f64> {
    if !(px_a > 0.0 && px_b > 0.0 && px_a.is_finite() && px_b.is_finite()) {
        return None;
    }
    let fa = fee_a_bps.max(0.0) / 10_000.0;
    let fb = fee_b_bps.max(0.0) / 10_000.0;
    let edge = if side_a == "sell" {
        ((px_a * (1.0 - fa)) / (px_b * (1.0 + fb)) - 1.0) * 10_000.0 - midline_bps
    } else {
        ((px_b * (1.0 - fb)) / (px_a * (1.0 + fa)) - 1.0) * 10_000.0
            - signal::reciprocal_midline_bps(midline_bps)
    };
    edge.is_finite().then_some(edge)
}

/// Returns `true` when the two legs are in a single-leg or same-direction
/// exposure anomaly that must block strategy signal evaluation and order
/// placement (leaving `rescue` to settle the exposure).
fn has_blocking_exposure_anomaly(net_a: f64, step_a: f64, net_b: f64, step_b: f64) -> bool {
    matches!(
        rescue::detect_anomaly(net_a, step_a, net_b, step_b),
        Some(
            ExposureAnomaly::AZeroBOpen
                | ExposureAnomaly::BZeroAOpen
                | ExposureAnomaly::SameDirection
        )
    )
}

/// Resolve the effective execution price for one leg:
/// - Prefer `OrderInfo::average_fill_price` ONLY when `filled_quantity > 0.0`.
/// - Prefer `reconcile_px` when available (unless `opening_heavy_reduce` keeps the original
///   entry fill price), or when `filled_quantity <= 0.0` / `average_fill_price` is absent.
/// - Fall back to `OrderInfo::price`, then `fb`, only LAST.
fn blend_px(
    r: &Result<crate::core::types::OrderInfo, String>,
    reconcile_px: Option<f64>,
    opening_heavy_reduce: bool,
    fb: f64,
    fill: f64,
    rf: Option<(f64, f64)>,
) -> f64 {
    let avg_fill_px = r
        .as_ref()
        .ok()
        .filter(|i| i.filled_quantity > 0.0)
        .and_then(|i| i.average_fill_price)
        .filter(|p| p.is_finite() && *p > 0.0);
    let valid_reconcile_px = reconcile_px.filter(|p| p.is_finite() && *p > 0.0);
    let limit_px = r
        .as_ref()
        .ok()
        .and_then(|i| i.price)
        .filter(|p| p.is_finite() && *p > 0.0);
    let base = if !opening_heavy_reduce {
        valid_reconcile_px
            .or(avg_fill_px)
            .or(limit_px)
            .unwrap_or(fb)
    } else {
        avg_fill_px
            .or(valid_reconcile_px)
            .or(limit_px)
            .unwrap_or(fb)
    };
    match rf {
        Some((rq, rpx)) if rq > 0.0 && rpx.is_finite() && rpx > 0.0 => {
            if fill > 0.0 {
                (fill * base + rq * rpx) / (fill + rq)
            } else {
                rpx
            }
        }
        _ => base,
    }
}

/// Directional signed fill delta for `CancelThenReconcile` so a wrong-direction
/// flatten is never booked as a new open.
fn directional_fill_delta(side: &str, pre_net: f64, post_net: f64) -> f64 {
    if side == "buy" {
        (post_net - pre_net).max(0.0)
    } else {
        (pre_net - post_net).max(0.0)
    }
}

fn try_release_confirmed_flat(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    live_a: Option<&crate::core::types::AccountLive>,
    live_b: Option<&crate::core::types::AccountLive>,
    step_a: f64,
    step_b: f64,
    now: i64,
) {
    let origin = format!("strategy:{}", inst.id);
    if let Some(proof) = crate::strategy::arbiter::verify_confirmed_flat(
        crate::strategy::arbiter::FlatCheckInput {
            acc_a: &inst.leg_a.account_id,
            acc_b: &inst.leg_b.account_id,
            strategy_id: &inst.id,
            sym_a: &inst.leg_a.symbol,
            sym_b: &inst.leg_b.symbol,
            live_a,
            live_b,
            step_a,
            step_b,
            has_inflight_order: has_inflight_order(&deps.exec, &inst.id),
            has_unresolved_for_origin: fresh_unresolved(&deps.exec, &inst.id, now).is_some()
                || deps.exec.orders.has_any_unresolved_for_origin(&origin),
        },
    ) {
        deps.pair_leases.release_to_settling_if_confirmed_flat(proof, now);
    }
}

fn persist_auto_active_symbol(deps: &RunnerDeps, inst: &StrategyInstance) {
    if inst.mode == "auto" {
        if let Err(e) = update_active_symbol(
            &deps.db,
            &inst.id,
            inst.active_symbol.clone(),
            Some(inst.leg_a.symbol.clone()),
            Some(inst.leg_b.symbol.clone()),
        ) {
            tracing::warn!(
                "[spread] update_active_symbol failed for {}: {e}",
                inst.id
            );
        }
        invalidate_strategy_cache(&deps.db);
    }
}

struct PartialCloseArgs<'a> {
    matched: f64,
    rem_a: f64,
    rem_b: f64,
    px_a: f64,
    px_b: f64,
    now: i64,
    live_a: &'a crate::core::types::AccountLive,
    live_b: &'a crate::core::types::AccountLive,
}

fn record_partial_round_close(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    args: PartialCloseArgs<'_>,
) {
    let close_now = crate::core::util::now_ms().max(args.now);
    let make_input = |qty: f64, exit_px_a: f64, exit_px_b: f64, reason: &'static str| {
        crate::strategy::round_tracker::RoundCloseInput {
            closed_qty: Some(qty),
            exit_px_a,
            exit_px_b,
            close_reason: reason,
            now: close_now,
            pre_live_a: Some(args.live_a),
            pre_live_b: Some(args.live_b),
        }
    };
    if args.matched > 0.0 {
        record_round_close(deps, inst, &make_input(args.matched, args.px_a, args.px_b, "signal_close"));
    }
    if args.rem_a > 1e-9 {
        record_round_close_leg(
            deps,
            inst,
            &make_input(args.rem_a, args.px_a, 0.0, "signal_close_partial"),
            ClosedLeg::LegA,
        );
    }
    if args.rem_b > 1e-9 {
        record_round_close_leg(
            deps,
            inst,
            &make_input(args.rem_b, 0.0, args.px_b, "signal_close_partial"),
            ClosedLeg::LegB,
        );
    }
}

fn apply_marginal_limit_px(intent: &mut signal::PlaceIntent, levels: &[(f64, f64)], qty: f64, prot: f64) {
    if let Some(lim) = signal::marginal_px_for_qty(levels, qty).filter(|p| p.is_finite() && *p > 0.0) {
        intent.price = if intent.side == "sell" {
            lim * (1.0 - prot)
        } else {
            lim * (1.0 + prot)
        };
    }
    intent.quantity = qty;
}

pub(crate) fn check_opening_rate_gates(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    live_a: Option<&crate::core::types::AccountLive>,
    live_b: Option<&crate::core::types::AccountLive>,
    now: i64,
) -> Option<String> {
    let ceil_s = |ms: i64| (ms as f64 / 1000.0).ceil() as i64;
    let mut guard = deps.spread_guard.lock().unwrap_or_else(|e| e.into_inner());
    for (leg, live_opt) in [(&inst.leg_a, live_a), (&inst.leg_b, live_b)] {
        let ex_label = crate::core::util::exchange_label(&leg.exchange_id);
        if let Some(rem_ms) = guard.rate_limit_remaining_ms(&leg.exchange_id, now) {
            return Some(format!("{ex_label} 触发 429 限流，暂停中（剩余 {} 秒）", ceil_s(rem_ms)));
        }
        let margin_key = live_opt
            .map(crate::strategy::pool::effective_margin_key)
            .unwrap_or_else(|| leg.account_id.clone());
        if let Some(rem_ms) = guard.margin_pause_remaining_ms(&margin_key, now) {
            return Some(format!("{ex_label} 保证金不足暂停开仓（剩余 {} 秒）", ceil_s(rem_ms)));
        }
        let (used, limit) = guard.budget_usage(&leg.exchange_id, now);
        if used >= limit {
            return Some(format!("{ex_label} 60 秒下单预算已满（{used}/{limit}），暂缓开仓"));
        }
    }
    None
}

pub(crate) async fn execute(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
    master_on: bool,
    precomputed_intents: Option<Vec<signal::PlaceIntent>>,
) {
    if matches!(
        deps.pair_leases.check_access_at(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id, now),
        crate::strategy::arbiter::PairAccess::BlockedBySibling(_)
    ) {
        return;
    }
    let pair_key = premium::pair_key(&inst.leg_a, &inst.leg_b);
    let last_trade_ts = deps
        .spread_guard
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .last_send_book_ts(&inst.id, &pair_key);
    let symbol_key = inst
        .active_symbol
        .as_deref()
        .unwrap_or(inst.leg_a.symbol.as_str())
        .to_string();
    let ReadyContext {
        book_a,
        book_b,
        live_a,
        live_b,
        spec_a,
        spec_b,
    } = match check_ready(&deps.exec, inst, now, last_trade_ts) {
        ReadyResult::Skip(reason) => return skip(deps, inst, &reason),
        ReadyResult::RecordOnly { book_a, book_b } => {
            let pair_key = premium::pair_key(&inst.leg_a, &inst.leg_b);
            premium::sample_nonblocking(&deps.recorder, &deps.db, &pair_key, &book_a, &book_b, now);
            return;
        }
        ReadyResult::Ready(ctx) => *ctx,
    };
    let net = net_qty(&live_a, &inst.leg_a.symbol);
    let net_b = net_qty(&live_b, &inst.leg_b.symbol);
    if signal::is_flat_pos(net, spec_a.step_size) && signal::is_flat_pos(net_b, spec_b.step_size) {
        let origin = format!("strategy:{}", inst.id);
        let no_inflight = !has_inflight_order(&deps.exec, &inst.id);
        let no_unresolved = fresh_unresolved(&deps.exec, &inst.id, now).is_none()
            && !deps.exec.orders.has_any_unresolved_for_origin(&origin);
        if no_inflight && no_unresolved {
            try_release_confirmed_flat(deps, inst, Some(&live_a), Some(&live_b), spec_a.step_size, spec_b.step_size, now);
            if inst.mode != "auto" {
                crate::strategy::round_tracker::close_open_round_if_external_flat(
                    deps,
                    inst,
                    &live_a,
                    &live_b,
                    "external_flat",
                    now,
                    "spread",
                );
            }
        }
        if let Some(rem_ms) = deps
            .spread_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .symbol_cooldown_remaining_ms(&inst.id, &symbol_key, now)
        {
            if inst.mode != "auto" && signal::is_flat_pos(net, spec_a.step_size) {
                deps.pair_leases
                    .clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
            }
            let rem_s = (rem_ms as f64 / 1000.0).ceil() as i64;
            return skip(
                deps,
                inst,
                &format!(
                    "连续 {} 次未成交/敞口补平，策略冷却中（剩余 {rem_s} 秒）",
                    rate_guard::COOLDOWN_STRIKE_THRESHOLD
                ),
            );
        }
    }
    let snap_a = BookSnapshot::from_order_book_with_ts(
        &book_a,
        guard::effective_book_ts(&deps.exec, &inst.leg_a, &book_a),
    );
    let snap_b = BookSnapshot::from_order_book_with_ts(
        &book_b,
        guard::effective_book_ts(&deps.exec, &inst.leg_b, &book_b),
    );
    if let (Some(ma), Some(mb)) = (snap_a.mid(), snap_b.mid()) {
        if let Some(dev_bps) = crate::market::catalog::MarketCatalog::price_deviation_bps(ma, mb) {
            let max_diff = inst.params.effective_max_price_diff_bps();
            if dev_bps > max_diff && signal::is_flat_pos(net, spec_a.step_size) {
                if inst.mode != "auto" {
                    deps.pair_leases
                        .clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
                }
                return skip(
                    deps,
                    inst,
                    &format!(
                        "双边价差异常（{dev_bps:.1} bps > 上限 {max_diff:.0} bps，A={} / B={}），拒绝开仓",
                        fmt_num(ma),
                        fmt_num(mb)
                    ),
                );
            }
        }
    }
    if has_blocking_exposure_anomaly(net, spec_a.step_size, net_b, spec_b.step_size) {
        if inst.mode != "auto" {
            deps.pair_leases
                .clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
        }
        return skip(deps, inst, "持仓处于单边或同向异常态，阻断策略发单");
    }
    clear_skip(deps, inst);
    let intents = if let Some(pre) = precomputed_intents {
        Some(pre)
    } else {
        let skey = spread_state_key(&inst.id, &premium::pair_key(&inst.leg_a, &inst.leg_b));
        let mut state = {
            let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
            states.remove(&skey).unwrap_or_default()
        };
        let out = signal::evaluate_detailed_with_venue_caps(
            signal::LegMarket { book: &snap_a, spec: &spec_a },
            signal::LegMarket { book: &snap_b, spec: &spec_b },
            &inst.params,
            &mut state,
            net,
            now,
            signal::VenuePairCaps {
                bbo_only: (
                    signal::is_bbo_only_venue(&inst.leg_a.exchange_id),
                    signal::is_bbo_only_venue(&inst.leg_b.exchange_id),
                ),
                fast_cancel: (
                    signal::is_fast_cancel_venue(&inst.leg_a.exchange_id),
                    signal::is_fast_cancel_venue(&inst.leg_b.exchange_id),
                ),
            },
        )
        .map(|d| d.intents);
        {
            let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
            states.insert(skey, state);
        }
        out
    };
    {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let entry = stats.entry(inst.id.clone()).or_default();
        entry.last_eval_ms = Some(now);
    }
    let Some(intents) = intents else {
        if inst.mode != "auto" && signal::is_flat_pos(net, spec_a.step_size) {
            deps.pair_leases
                .clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
        }
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = stats.get_mut(&inst.id) {
            entry.last_error = None;
        }
        return;
    };
    let origin = format!("strategy:{}", inst.id);
    let mut ia = intents[0].clone();
    let mut ib = intents[1].clone();
    let is_closing = !signal::is_flat_pos(net, spec_a.step_size)
        && ((net > 0.0 && ia.side == "sell") || (net < 0.0 && ia.side == "buy"));
    // On full close of opposite-direction legs, close each leg's exact actual
    // position aligned to its own step so any Step 3 holding-period dust
    // imbalance clears cleanly in one round with zero extra fees.
    let full_close_lcm = signal::align_qty(net.abs(), spec_a.step_size, spec_b.step_size);
    let is_full_close_intent = is_closing
        && ((full_close_lcm > 0.0 && ia.quantity >= full_close_lcm - 1e-12)
            || ia.quantity >= net.abs() - 0.5 * spec_a.step_size);
    if is_full_close_intent && net * net_b < 0.0 {
        let adj_a = align_down(to_decimal(net.abs()), to_decimal(spec_a.step_size))
            .to_f64()
            .unwrap_or(0.0);
        let adj_b = align_down(to_decimal(net_b.abs()), to_decimal(spec_b.step_size))
            .to_f64()
            .unwrap_or(0.0);
        if adj_a > 0.0 && adj_b > 0.0 {
            let (slip_a_bps, slip_b_bps) = signal::resolved_leg_slippage_bps(
                inst.params.effective_leg_slippage_bps(),
                0.0,
                (
                    signal::is_fast_cancel_venue(&inst.leg_a.exchange_id),
                    signal::is_fast_cancel_venue(&inst.leg_b.exchange_id),
                ),
            );
            let (levels_a, levels_b) = if ia.side == "sell" {
                (&snap_a.bids, &snap_b.asks)
            } else {
                (&snap_a.asks, &snap_b.bids)
            };
            apply_marginal_limit_px(&mut ia, levels_a, adj_a, slip_a_bps / 10_000.0);
            apply_marginal_limit_px(&mut ib, levels_b, adj_b, slip_b_bps / 10_000.0);
        }
    }
    let (ia, ib) = (&ia, &ib);
    if !is_closing {
        if !guard::book_is_fresh_for_entry(&deps.exec, &inst.leg_a, &book_a, now)
            || !guard::book_is_fresh_for_entry(&deps.exec, &inst.leg_b, &book_b, now)
        {
            return skip(deps, inst, "盘口超过 10s 未更新，暂不开新仓");
        }
        if inst.mode != "auto" {
            let eff_lev_raw = if inst.params.leverage_a >= 1.0 && inst.params.leverage_b >= 1.0 {
                inst.params.leverage_a.min(inst.params.leverage_b)
            } else {
                inst.params.leverage_a.max(1.0)
            };
            let eff_lev = if eff_lev_raw.is_finite() {
                eff_lev_raw.max(1.0)
            } else {
                1.0
            };
            let margin_per_leg = if inst.params.margin_per_leg_usd.is_finite() {
                inst.params.margin_per_leg_usd.max(1.0)
            } else {
                1.0
            };
            let notional_per_leg = (margin_per_leg * eff_lev).max(0.0);
            let pk = super::premium::pair_key(&inst.leg_a, &inst.leg_b);
            let fees_bps = inst.params.effective_fee_a() + inst.params.effective_fee_b();
            let prof_opt = super::premium::rolling_profile_with_thresholds(
                &deps.db,
                &pk,
                24,
                30,
                fees_bps,
                inst.params.effective_auto_min_upper_bps(),
                inst.params.effective_auto_min_lower_bps(),
            );
            let exp_bps_day = prof_opt
                .as_ref()
                .filter(|p| p.expected_bps_per_day.is_finite() && p.expected_bps_per_day > 0.0)
                .map(|p| p.expected_bps_per_day)
                .unwrap_or(0.0);
            let rt_per_day = prof_opt
                .as_ref()
                .filter(|p| p.min_freq_per_day.is_finite() && p.min_freq_per_day > 0.0)
                .map(|p| p.min_freq_per_day)
                .unwrap_or(0.0);
            let spr_usd_per_h = (exp_bps_day / 10_000.0) * notional_per_leg / 24.0;
            let vol_usd_per_h = if rt_per_day > 0.0 {
                let hold_h = (24.0 / rt_per_day.max(0.5)).clamp(0.08, 24.0);
                (4.0 * notional_per_leg) / hold_h
            } else {
                0.0
            };
            let cooldown_rem_ms = deps
                .spread_guard
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .symbol_cooldown_remaining_ms(&inst.id, &symbol_key, now);
            let rate_gate_block = if cooldown_rem_ms.is_none() {
                check_opening_rate_gates(deps, inst, Some(&live_a), Some(&live_b), now)
            } else {
                None
            };
            let can_bid = master_on
                && !inst.record_only
                && !live_a.degraded
                && !live_b.degraded
                && cooldown_rem_ms.is_none()
                && rate_gate_block.is_none()
                && inst.params.leverage_a > 0.0
                && inst.params.leverage_b > 0.0
                && !super::auto_pool::insufficient_margin_with_reservations(
                    &deps.margin_res,
                    &live_a,
                    ia.quantity * ia.price / inst.params.leverage_a,
                    &live_b,
                    ib.quantity * ib.price / inst.params.leverage_b,
                );
            if can_bid {
                deps.pair_leases.update_top_bid_at(
                    &inst.leg_a.account_id,
                    &inst.leg_b.account_id,
                    crate::strategy::arbiter::LeaseBidInput {
                        strategy_id: &inst.id,
                        kind: &inst.kind,
                        symbol: &symbol_key,
                        score: spr_usd_per_h,
                        vol_usd_per_h,
                        pair_margin_usd: 2.0 * margin_per_leg,
                        actionable_now: true,
                    },
                    now,
                );
            } else {
                deps.pair_leases.clear_bid(
                    &inst.leg_a.account_id,
                    &inst.leg_b.account_id,
                    &inst.id,
                );
            }
            if live_a.degraded {
                deps.pair_leases.clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
                return skip(deps, inst, "A 腿账户数据降级，不开新仓");
            }
            if live_b.degraded {
                deps.pair_leases.clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
                return skip(deps, inst, "B 腿账户数据降级，不开新仓");
            }
            if let Some(rem_ms) = cooldown_rem_ms {
                deps.pair_leases.clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
                let rem_s = (rem_ms as f64 / 1000.0).ceil() as i64;
                return skip(deps, inst, &format!("连续 {} 次未成交/敞口补平，策略冷却中（剩余 {rem_s} 秒）", rate_guard::COOLDOWN_STRIKE_THRESHOLD));
            }
            if let Some(reason) = rate_gate_block {
                deps.pair_leases.clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
                return skip(deps, inst, &reason);
            }
        } else {
            if live_a.degraded {
                deps.pair_leases.clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
                return skip(deps, inst, "A 腿账户数据降级，不开新仓");
            }
            if live_b.degraded {
                deps.pair_leases.clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
                return skip(deps, inst, "B 腿账户数据降级，不开新仓");
            }
            if let Some(rem_ms) = deps
                .spread_guard
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .symbol_cooldown_remaining_ms(&inst.id, &symbol_key, now)
            {
                deps.pair_leases.clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
                let rem_s = (rem_ms as f64 / 1000.0).ceil() as i64;
                return skip(deps, inst, &format!("连续 {} 次未成交/敞口补平，策略冷却中（剩余 {rem_s} 秒）", rate_guard::COOLDOWN_STRIKE_THRESHOLD));
            }
            if let Some(reason) = check_opening_rate_gates(deps, inst, Some(&live_a), Some(&live_b), now) {
                deps.pair_leases.clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
                return skip(deps, inst, &reason);
            }
        }
    }
    let (mut lease_guard, _margin_guard) = if !is_closing {
        let lease_sym = inst
            .active_symbol
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(&inst.leg_a.symbol);
        let lg = match deps.pair_leases.try_acquire_pending_at(
            crate::strategy::arbiter::LeaseAcquireRequest {
                acc_a: &inst.leg_a.account_id,
                acc_b: &inst.leg_b.account_id,
                strategy_id: &inst.id,
                kind: &inst.kind,
                symbol: lease_sym,
                master_enabled: master_on,
                record_only: inst.record_only,
            },
            now,
        ) {
            Ok(g) => g,
            Err(reason) => return skip(deps, inst, &reason),
        };
        if !inst.params.leverage_a.is_finite()
            || !inst.params.leverage_b.is_finite()
            || inst.params.leverage_a <= 0.0
            || inst.params.leverage_b <= 0.0
        {
            return skip(deps, inst, "杠杆配置无效");
        }
        let margin_a = ia.quantity * ia.price / inst.params.leverage_a;
        let margin_b = ib.quantity * ib.price / inst.params.leverage_b;
        let Some(avail_a) = live_a.available_usd else {
            return skip(deps, inst, "无法获取 A 腿可用保证金，请确认账户已连接");
        };
        let Some(avail_b) = live_b.available_usd else {
            return skip(deps, inst, "无法获取 B 腿可用保证金，请确认账户已连接");
        };
        let margin_key_a = crate::strategy::pool::effective_margin_key(&live_a);
        let margin_key_b = crate::strategy::pool::effective_margin_key(&live_b);
        match deps.margin_res.try_reserve_pair(
            &margin_key_a,
            margin_a,
            avail_a,
            &margin_key_b,
            margin_b,
            avail_b,
        ) {
            Ok(mg) => (Some(lg), Some(mg)),
            Err(reason) => return skip(deps, inst, &reason),
        }
    } else {
        (None, None)
    };
    clear_skip(deps, inst);
    let dir_label = if ia.side == "sell" {
        "卖A买B"
    } else {
        "买A卖B"
    };
    if !is_closing {
        let (lev_a_res, lev_b_res) = tokio::join!(
            execution::ensure_leverage(
                &deps.exec,
                &inst.leg_a.account_id,
                &inst.leg_a.symbol,
                inst.params.leverage_a.round().max(1.0) as u32,
            ),
            execution::ensure_leverage(
                &deps.exec,
                &inst.leg_b.account_id,
                &inst.leg_b.symbol,
                inst.params.leverage_b.round().max(1.0) as u32,
            ),
        );
        if let Err(e) = lev_a_res.and(lev_b_res) {
            log(
                deps,
                "warn",
                format!(
                    "策略 {} 开仓前设置杠杆失败，已中止本轮发单：{e}",
                    inst.display_tag()
                ),
            );
            return;
        }
        if let Err(e) = execution::preflight_validate_open_pair(
            &deps.exec,
            &execution::OpenLegPreflight {
                account_id: &inst.leg_a.account_id,
                symbol: &inst.leg_a.symbol,
                quantity: ia.quantity,
                price: ia.price,
                reduce_only: false,
            },
            &execution::OpenLegPreflight {
                account_id: &inst.leg_b.account_id,
                symbol: &inst.leg_b.symbol,
                quantity: ib.quantity,
                price: ib.price,
                reduce_only: false,
            },
        ) {
            log(
                deps,
                "warn",
                format!(
                    "策略 {} 开仓前双腿本地校验未通过，已中止本轮发单：{e}",
                    inst.display_tag()
                ),
            );
            return;
        }
    }
    if deps
        .get_or_create_cancel_flag(&inst.id)
        .load(std::sync::atomic::Ordering::Acquire)
    {
        return;
    }
    {
        let mut guard = deps.spread_guard.lock().unwrap_or_else(|e| e.into_inner());
        guard.record_send(&inst.leg_a.exchange_id, now);
        guard.record_send(&inst.leg_b.exchange_id, now);
    }
    let (levels_a, levels_b) = if ia.side == "sell" {
        (&snap_a.bids, &snap_b.asks)
    } else {
        (&snap_a.asks, &snap_b.bids)
    };
    let fee_a_bps = inst.params.effective_fee_a();
    let fee_b_bps = inst.params.effective_fee_b();
    let expected_net_bps = signal::vwap_for_qty(levels_a, ia.quantity)
        .zip(signal::vwap_for_qty(levels_b, ib.quantity))
        .and_then(|(va, vb)| {
            net_edge_bps(
                &ia.side,
                va,
                vb,
                fee_a_bps,
                fee_b_bps,
                inst.params.midline_bps,
            )
        });
    let (ra, rb) = tokio::join!(
        execution::place_order(&deps.exec, to_exec_intent(&inst.leg_a, ia, &origin, is_closing)),
        execution::place_order(&deps.exec, to_exec_intent(&inst.leg_b, ib, &origin, is_closing)),
    );
    // Reference behavior: refresh per-pair last_send_book_ts when at least one
    // leg reached a terminal state (Filled / Canceled / Expired / Failed),
    // including zero-fill IOC cancels, so the same book frame never fires twice.
    // Non-terminal (Open/Unresolved) orders are already gated by inflight checks.
    if ra.as_ref().is_ok_and(|i| i.status.is_terminal())
        || rb.as_ref().is_ok_and(|i| i.status.is_terminal())
    {
        deps.spread_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record_send_book_ts(&inst.id, &pair_key, book_a.ts, book_b.ts);
    }
    let mut had_transient_pause = false;
    let mut had_hard_err = false;
    for (leg, live, r) in [(&inst.leg_a, &live_a, &ra), (&inst.leg_b, &live_b, &rb)] {
        match r {
            Ok(_) => {}
            Err(e) => match classify_order_error(e) {
                OrderErrorKind::RateLimited => {
                    had_transient_pause = true;
                    deps.spread_guard
                        .lock()
                        .unwrap_or_else(|err| err.into_inner())
                        .pause_rate_limit(&leg.exchange_id, now);
                    log(
                        deps,
                        "warn",
                        format!("策略 {} [{}] 触发 429 限流，暂停 10 秒（不计入连续失败）：{e}", inst.display_tag(), leg.exchange_id),
                    );
                }
                OrderErrorKind::InsufficientMargin => {
                    had_transient_pause = true;
                    let margin_key = crate::strategy::pool::effective_margin_key(live);
                    deps.spread_guard
                        .lock()
                        .unwrap_or_else(|err| err.into_inner())
                        .pause_margin(&margin_key, now);
                    log(
                        deps,
                        "warn",
                        format!("策略 {} [{}] 保证金不足，暂停开仓 10 秒（不计入连续失败）：{e}", inst.display_tag(), leg.exchange_id),
                    );
                }
                OrderErrorKind::MinNotional | OrderErrorKind::SymbolRestricted
                    if inst.mode == "auto" && inst.params.cooldown_sec.is_finite() && inst.params.cooldown_sec > 0.0 =>
                {
                    let cd_ms = (inst.params.cooldown_sec * 1000.0).round() as i64;
                    if cd_ms > 0 {
                        had_transient_pause = true;
                        deps.spread_guard
                            .lock()
                            .unwrap_or_else(|err| err.into_inner())
                            .pause_symbol(&inst.id, &symbol_key, cd_ms, now);
                        log(
                            deps,
                            "warn",
                            format!(
                                "策略 {} [{}] 标的 {} 触发交易所单标的限制，冷却该标的 {} 秒（不计入策略连续失败）：{e}",
                                inst.display_tag(), leg.exchange_id, symbol_key, fmt_num(inst.params.cooldown_sec),
                            ),
                        );
                    } else {
                        had_hard_err = true;
                    }
                }
                _ => had_hard_err = true,
            },
        }
    }
    let fill_a = ra
        .as_ref()
        .map(|i| if i.filled_quantity.is_finite() { i.filled_quantity.max(0.0) } else { 0.0 })
        .unwrap_or(0.0);
    let fill_b = rb
        .as_ref()
        .map(|i| if i.filled_quantity.is_finite() { i.filled_quantity.max(0.0) } else { 0.0 })
        .unwrap_or(0.0);
    if let (Err(ea), Err(eb)) = (&ra, &rb) {
        let err_msg = format!("下单失败：A {ea} / B {eb}");
        {
            let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
            let entry = stats.entry(inst.id.clone()).or_default();
            entry.last_error = Some(err_msg.clone());
        }
        log(deps, "error", format!("策略 {} {err_msg}", inst.display_tag()));
        if had_hard_err {
            record_strategy_outcome(deps, inst, false, &err_msg);
        }
        return;
    }
    let single_leg_err: Option<String> = if ra.is_err() || rb.is_err() {
        let ea = ra.as_ref().err().map(|s| s.as_str()).unwrap_or("正常");
        let eb = rb.as_ref().err().map(|s| s.as_str()).unwrap_or("正常");
        Some(format!("单腿下单失败：A={ea} / B={eb}"))
    } else {
        None
    };
    if should_commit_pending_lease(&ra, &rb, fill_a, fill_b, true, true, false) {
        if let Some(ref mut lg) = lease_guard {
            lg.commit();
        }
    }
    if fill_a > 0.0 || fill_b > 0.0 {
        persist_auto_active_symbol(deps, inst);
    }
    let (prem_sell, prem_buy) = signal::premiums(&snap_a, &snap_b);
    let prem = if ia.side == "sell" {
        prem_sell
    } else {
        prem_buy
    }
    .unwrap_or(0.0);
    set_status_phase(deps, &inst.id, "trading");
    let fmt_oid = |r: &Result<crate::core::types::OrderInfo, String>| {
        r.as_ref()
            .map(|i| crate::core::util::short_id(if !i.order_id.is_empty() { &i.order_id } else { &i.client_order_id }))
            .unwrap_or_else(|_| "ERR".to_string())
    };
    let (id_a, id_b) = (fmt_oid(&ra), fmt_oid(&rb));
    let fees_bps = inst.params.effective_fee_a() + inst.params.effective_fee_b();
    let eff_midline_bps = if ia.side == "sell" {
        inst.params.midline_bps
    } else {
        signal::reciprocal_midline_bps(inst.params.midline_bps)
    };
    let net_edge_l1 = prem - eff_midline_bps - fees_bps;
    log(
        deps,
        "info",
        format!(
            "[交易中] 策略 {} 下单：{dir_label} {} @ A {} / B {}，溢价 {prem:.1} bps（单边净 {net_edge_l1:.1} / 中线 {eff_midline_bps:.1} | A:{id_a} / B:{id_b}）",
            inst.display_tag(),
            fmt_num(ia.quantity),
            fmt_num(ia.price),
            fmt_num(ib.price),
        ),
    );
    let policy = rescue_policy(inst);
    let mut matched = fill_a.min(fill_b);
    let mut eff_fill_a = fill_a;
    let mut eff_fill_b = fill_b;
    let mut triggered_rescue = false;
    let mut rescue_failed = false;
    let mut reconcile_heavy_leg_reduced = false;
    let mut rescue_fill_a: Option<(f64, f64)> = None;
    let mut rescue_fill_b: Option<(f64, f64)> = None;
    let mut reconcile_px_a: Option<f64> = None;
    let mut reconcile_px_b: Option<f64> = None;
    let mut reconcile_post_net: Option<(f64, f64)> = None;
    let mut reconcile_snapshot_ok = true;
    let mut reconcile_recovered = true;
    match rescue::plan_pair_settlement(&ra, &rb, is_closing, ia.quantity, ib.quantity) {
        PairSettlementPlan::CancelThenReconcile { .. } => {
            let st_a = ra.as_ref().map(|i| i.status.label_zh()).unwrap_or("错误");
            let st_b = rb.as_ref().map(|i| i.status.label_zh()).unwrap_or("错误");
            set_status_phase(deps, &inst.id, "reconciling");
            set_status_note(deps, &inst.id, Some(format!("对账中（A={st_a} / B={st_b}）")));
            log(
                deps,
                "warn",
                format!(
                    "[对账中] 策略 {} 存在非终态订单（A={st_a} / B={st_b}），先撤非终态单并立即对账确认",
                    inst.display_tag()
                ),
            );
            let outcome = rescue::reconcile_pair_immediately(
                deps,
                inst,
                &inst.leg_a,
                &inst.leg_b,
                &ra,
                &rb,
                policy,
            )
            .await;
            if outcome.orders_terminal {
                deps.spread_guard
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .record_send_book_ts(&inst.id, &pair_key, book_a.ts, book_b.ts);
            }
            triggered_rescue = outcome.triggered_rescue;
            reconcile_heavy_leg_reduced = outcome.heavy_leg_reduced;
            reconcile_snapshot_ok = outcome.snapshot_ok;
            reconcile_recovered = outcome.recovered;
            if outcome.snapshot_ok {
                let delta_a = directional_fill_delta(&ia.side, net, outcome.post_net_a);
                let delta_b = directional_fill_delta(&ib.side, net_b, outcome.post_net_b);
                eff_fill_a = delta_a;
                eff_fill_b = delta_b;
                matched = delta_a.min(delta_b);
                reconcile_px_a = outcome.px_a;
                reconcile_px_b = outcome.px_b;
                reconcile_post_net = Some((outcome.post_net_a, outcome.post_net_b));
                if delta_a > 0.0 || delta_b > 0.0 {
                    persist_auto_active_symbol(deps, inst);
                }
            }
        }
        PairSettlementPlan::RescueTerminal { excess_a, excess_b } => {
            let entry_px_a = ra
                .as_ref()
                .ok()
                .filter(|i| i.filled_quantity > 0.0)
                .and_then(|i| i.average_fill_price)
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(ia.price);
            let entry_px_b = rb
                .as_ref()
                .ok()
                .filter(|i| i.filled_quantity > 0.0)
                .and_then(|i| i.average_fill_price)
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(ib.price);
            let opened_at_a = ra
                .as_ref()
                .ok()
                .map(|i| i.created_at)
                .filter(|&t| t > 0)
                .unwrap_or(now);
            let opened_at_b = rb
                .as_ref()
                .ok()
                .map(|i| i.created_at)
                .filter(|&t| t > 0)
                .unwrap_or(now);
            let outcome = rescue::settle_terminal_imbalance(
                deps,
                inst,
                &rescue::TerminalImbalanceCtx {
                    is_closing,
                    matched_base: matched,
                    excess_a,
                    excess_b,
                    side_a: &ia.side,
                    side_b: &ib.side,
                    px_a: entry_px_a,
                    px_b: entry_px_b,
                    opened_at_a,
                    opened_at_b,
                    step_a: spec_a.step_size,
                    step_b: spec_b.step_size,
                    policy,
                },
            )
            .await;
            let total_fill_a = fill_a + outcome.fill_a.map(|(q, _)| q).unwrap_or(0.0);
            let total_fill_b = fill_b + outcome.fill_b.map(|(q, _)| q).unwrap_or(0.0);
            eff_fill_a = total_fill_a;
            eff_fill_b = total_fill_b;
            matched = total_fill_a.min(total_fill_b);
            triggered_rescue = outcome.triggered;
            rescue_failed = outcome.failed;
            rescue_fill_a = outcome.fill_a;
            rescue_fill_b = outcome.fill_b;
            if outcome.failed {
                if let Some(ref mut lg) = lease_guard {
                    lg.commit();
                }
                let err_msg = single_leg_err
                    .as_deref()
                    .unwrap_or("终态不平衡补平失败");
                record_strategy_outcome(deps, inst, false, err_msg);
                if !had_transient_pause && !is_closing {
                    record_miss_strike(deps, inst, &symbol_key, now);
                }
                if is_closing {
                    let px_a = blend_px(&ra, None, false, ia.price, fill_a, rescue_fill_a);
                    let px_b = blend_px(&rb, None, false, ib.price, fill_b, rescue_fill_b);
                    record_partial_round_close(deps, inst, PartialCloseArgs {
                        matched,
                        rem_a: (total_fill_a - matched).max(0.0),
                        rem_b: (total_fill_b - matched).max(0.0),
                        px_a, px_b, now, live_a: &live_a, live_b: &live_b,
                    });
                } else if matched > 0.0 {
                    let px_a = blend_px(&ra, None, false, ia.price, fill_a, rescue_fill_a);
                    let px_b = blend_px(&rb, None, false, ib.price, fill_b, rescue_fill_b);
                    record_round_open(deps, inst, &ia.side, matched, px_a, px_b, now);
                }
                return;
            }
        }
        PairSettlementPlan::Aligned => {}
    }
    if !reconcile_snapshot_ok || !reconcile_recovered {
        if let Some(ref mut lg) = lease_guard {
            lg.commit();
        }
        if is_closing && reconcile_snapshot_ok && !reconcile_recovered {
            let px_a = blend_px(&ra, reconcile_px_a, false, ia.price, fill_a, rescue_fill_a);
            let px_b = blend_px(&rb, reconcile_px_b, false, ib.price, fill_b, rescue_fill_b);
            record_partial_round_close(deps, inst, PartialCloseArgs {
                matched,
                rem_a: (eff_fill_a - matched).max(0.0),
                rem_b: (eff_fill_b - matched).max(0.0),
                px_a, px_b, now, live_a: &live_a, live_b: &live_b,
            });
        } else if !is_closing && reconcile_snapshot_ok && !reconcile_recovered && matched > 0.0 {
            let px_a = blend_px(&ra, reconcile_px_a, false, ia.price, fill_a, rescue_fill_a);
            let px_b = blend_px(&rb, reconcile_px_b, false, ib.price, fill_b, rescue_fill_b);
            record_round_open(deps, inst, &ia.side, matched, px_a, px_b, now);
        }
        return;
    }
    if let Some(ref err_msg) = single_leg_err {
        if had_hard_err {
            record_strategy_outcome(deps, inst, false, err_msg);
        }
    } else {
        record_strategy_outcome(deps, inst, true, "");
    }
    // 3-strike symbol cooldown: count consecutive opening/adding zero-fill
    // cancels or single-leg rescue rounds (closing rounds excluded); reset on
    // clean two-leg fills.
    let zero_fill_miss =
        reconcile_snapshot_ok && ra.is_ok() && rb.is_ok() && eff_fill_a == 0.0 && eff_fill_b == 0.0;
    if should_commit_pending_lease(
        &ra,
        &rb,
        eff_fill_a,
        eff_fill_b,
        reconcile_snapshot_ok,
        reconcile_recovered,
        false,
    ) {
        if let Some(ref mut lg) = lease_guard {
            lg.commit();
        }
    }
    if zero_fill_miss {
        log(
            deps,
            "info",
            format!("[未成交] 策略 {} 本轮双腿均未成交", inst.display_tag()),
        );
    }
    if (zero_fill_miss || (!is_closing && triggered_rescue && matched == 0.0 && !rescue_failed))
        && reconcile_snapshot_ok
        && reconcile_recovered
    {
        crate::strategy::common::try_release_lease_if_confirmed_flat(deps, inst);
    }
    if !had_transient_pause && !is_closing && (zero_fill_miss || triggered_rescue) {
        record_miss_strike(deps, inst, &symbol_key, now);
    } else if reconcile_snapshot_ok && eff_fill_a > 0.0 && eff_fill_b > 0.0 && !triggered_rescue {
        deps.spread_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reset_strikes(&inst.id, &symbol_key);
    }
    if reconcile_snapshot_ok && matched > 0.0 {
        let opening_heavy_reduce = !is_closing && reconcile_heavy_leg_reduced;
        let px_a = blend_px(&ra, reconcile_px_a, opening_heavy_reduce, ia.price, fill_a, rescue_fill_a);
        let px_b = blend_px(&rb, reconcile_px_b, opening_heavy_reduce, ib.price, fill_b, rescue_fill_b);
        let actual_net_bps = net_edge_bps(
            &ia.side,
            px_a,
            px_b,
            fee_a_bps,
            fee_b_bps,
            inst.params.midline_bps,
        );
        let slip_note = match (expected_net_bps, actual_net_bps) {
            (Some(exp), Some(act)) => {
                let exec_slip = act - exp;
                let edge_label = if is_closing { "平仓边际" } else { "开仓边际" };
                format!("，{edge_label}预期 {exp:+.1} / 实盘 {act:+.1} bps（滑点 {exec_slip:+.1} bps）")
            }
            _ => String::new(),
        };
        if is_closing {
            let close_now = crate::core::util::now_ms().max(now);
            record_round_close(
                deps,
                inst,
                &crate::strategy::round_tracker::RoundCloseInput {
                    closed_qty: Some(matched),
                    exit_px_a: px_a,
                    exit_px_b: px_b,
                    close_reason: "signal_close",
                    now: close_now,
                    pre_live_a: Some(&live_a),
                    pre_live_b: Some(&live_b),
                },
            );
            let (rem_a, rem_b) = match reconcile_post_net {
                Some((post_a, post_b)) => (post_a.abs(), post_b.abs()),
                None => {
                    let total_fill_a = fill_a + rescue_fill_a.map(|(q, _)| q).unwrap_or(0.0);
                    let total_fill_b = fill_b + rescue_fill_b.map(|(q, _)| q).unwrap_or(0.0);
                    (
                        (net.abs() - total_fill_a).max(0.0),
                        (net_b.abs() - total_fill_b).max(0.0),
                    )
                }
            };
            let detail = if signal::is_flat_pos(rem_a, spec_a.step_size)
                && signal::is_flat_pos(rem_b, spec_b.step_size)
            {
                let post_live_a = live_of(&deps.exec, &inst.leg_a.account_id);
                let post_live_b = live_of(&deps.exec, &inst.leg_b.account_id);
                try_release_confirmed_flat(
                    deps,
                    inst,
                    post_live_a.as_ref(),
                    post_live_b.as_ref(),
                    spec_a.step_size,
                    spec_b.step_size,
                    now,
                );
                "平仓完成：双腿归零，恢复监控".to_string()
            } else {
                format!("减仓完成：剩余持仓 {}", fmt_num(rem_a.max(rem_b)))
            };
            log(deps, "info", format!("[已平仓] 策略 {} {detail}（A/B 各成交 {} @ A {} / B {}）{slip_note}", inst.display_tag(), fmt_num(matched), fmt_num(px_a), fmt_num(px_b)));
        } else {
            record_round_open(deps, inst, &ia.side, matched, px_a, px_b, now);
            log(deps, "info", format!("[持仓中] 策略 {} 开仓完成：A/B 各成交 {} @ A {} / B {}（中线 {:.1} bps）{slip_note}", inst.display_tag(), fmt_num(matched), fmt_num(px_a), fmt_num(px_b), inst.params.midline_bps));
            let new_abs_qty = match reconcile_post_net {
                Some((post_a, _)) => post_a.abs(),
                None => {
                    if signal::is_flat_pos(net, spec_a.step_size) {
                        matched
                    } else {
                        net.abs() + matched
                    }
                }
            };
            top_up_isolated_legs_after_open(
                deps,
                inst,
                &crate::strategy::runtime::IsolatedTopUpCtx {
                    side_a: &ia.side,
                    side_b: &ib.side,
                    new_abs_qty,
                    filled_qty: matched,
                    px_a,
                    px_b,
                    avail_reflects_fill: reconcile_post_net.is_some(),
                },
            )
            .await;
        }
    }
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(entry) = stats.get_mut(&inst.id) {
        entry.last_error = None;
    }
}

/// Decides whether a `PendingLeaseGuard` must be committed (retained) after a
/// dual-leg spread send. Commits whenever either leg filled, remained non-terminal
/// (e.g. `Unresolved`), rescue failed, or reconciliation did not fully recover.
/// Leaves the guard uncommitted (releasing the empty lease on drop) when one leg
/// returned `Err` (no live/unresolved write) and the other cleanly canceled with zero fill.
fn should_commit_pending_lease(
    ra: &Result<crate::core::types::OrderInfo, String>,
    rb: &Result<crate::core::types::OrderInfo, String>,
    eff_fill_a: f64,
    eff_fill_b: f64,
    reconcile_snapshot_ok: bool,
    reconcile_recovered: bool,
    rescue_failed: bool,
) -> bool {
    let has_non_terminal = |r: &Result<crate::core::types::OrderInfo, String>| {
        r.as_ref().is_ok_and(|o| !o.status.is_terminal())
    };
    eff_fill_a > 0.0
        || eff_fill_b > 0.0
        || has_non_terminal(ra)
        || has_non_terminal(rb)
        || !reconcile_snapshot_ok
        || !reconcile_recovered
        || rescue_failed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_order(status: crate::core::types::OrderStatus, filled: f64) -> crate::core::types::OrderInfo {
        crate::core::types::OrderInfo {
            account_id: "acc".into(),
            exchange_id: "ex".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: 1.0,
            filled_quantity: filled,
            remaining_quantity: (1.0 - filled).max(0.0),
            price: Some(100.0),
            average_fill_price: None,
            status,
            order_id: "oid".into(),
            client_order_id: "cid".into(),
            reduce_only: false,
            tpsl: None,
            trigger_px: None,
            origin: "strategy:s1".into(),
            created_at: 0,
            updated_at: 0,
            is_position_tpsl: false,
            error: None,
        }
    }

    #[test]
    fn pending_lease_commit_semantics_cover_p0_2_and_p1_6() {
        use crate::core::types::OrderStatus;
        // Both cleanly canceled with 0 fill -> do NOT commit (release empty lease).
        let c0 = Ok(mk_order(OrderStatus::Canceled, 0.0));
        assert!(!should_commit_pending_lease(&c0, &c0, 0.0, 0.0, true, true, false));
        // P1-6: One leg Err, other leg cleanly canceled with 0 fill -> do NOT commit.
        let err: Result<crate::core::types::OrderInfo, String> = Err("reject".into());
        assert!(!should_commit_pending_lease(&err, &c0, 0.0, 0.0, true, true, false));
        assert!(!should_commit_pending_lease(&c0, &err, 0.0, 0.0, true, true, false));
        // P0-2: Any fill -> commit.
        let f1 = Ok(mk_order(OrderStatus::Filled, 0.5));
        assert!(should_commit_pending_lease(&err, &f1, 0.0, 0.5, true, true, false));
        // P0-2: Unresolved / non-terminal -> commit.
        let unres = Ok(mk_order(OrderStatus::Unresolved, 0.0));
        assert!(should_commit_pending_lease(&unres, &c0, 0.0, 0.0, true, true, false));
        // P0-2: Rescue failed or reconcile incomplete -> commit.
        assert!(should_commit_pending_lease(&c0, &c0, 0.0, 0.0, true, true, true));
        assert!(should_commit_pending_lease(&c0, &c0, 0.0, 0.0, false, true, false));
        assert!(should_commit_pending_lease(&c0, &c0, 0.0, 0.0, true, false, false));
    }

    #[test]
    fn anomaly_guard_blocks_single_leg_and_same_direction_only() {
        // AZeroBOpen (net_a=0, net_b=-10)
        assert!(has_blocking_exposure_anomaly(0.0, 0.01, -10.0, 0.01));
        // BZeroAOpen (net_a=10, net_b=0)
        assert!(has_blocking_exposure_anomaly(10.0, 0.01, 0.0, 0.01));
        // SameDirection (+10, +10) and (-10, -10)
        assert!(has_blocking_exposure_anomaly(10.0, 0.01, 10.0, 0.01));
        assert!(has_blocking_exposure_anomaly(-10.0, 0.01, -10.0, 0.01));
        // Flat (0, 0) and valid opposite-direction hedges are not blocked
        assert!(!has_blocking_exposure_anomaly(0.0, 0.01, 0.0, 0.01));
        assert!(!has_blocking_exposure_anomaly(10.0, 0.01, -10.0, 0.01));
        assert!(!has_blocking_exposure_anomaly(10.0, 0.01, -8.0, 0.01));
    }

    #[test]
    fn check_ready_per_leg_book_ts_advances_when_either_leg_updates() {
        let now = crate::core::util::now_ms();
        let env = crate::strategy::testkit::pair_env(now, crate::strategy::testkit::input());
        // Both books at (now, now) — same timestamps as last_send_book_ts -> skip.
        assert!(matches!(
            check_ready(&env.exec, &env.instance, now, Some((now, now))),
            ReadyResult::Skip(_)
        ));
        // Only leg A advanced (leg B quiet venue unchanged) -> ready!
        assert!(matches!(
            check_ready(&env.exec, &env.instance, now, Some((now - 1, now))),
            ReadyResult::Ready(_)
        ));
        // Only leg B advanced (leg A quiet venue unchanged) -> ready!
        assert!(matches!(
            check_ready(&env.exec, &env.instance, now, Some((now, now - 1))),
            ReadyResult::Ready(_)
        ));
    }

    fn test_order_info(
        price: Option<f64>,
        filled_quantity: f64,
        average_fill_price: Option<f64>,
    ) -> crate::core::types::OrderInfo {
        crate::core::types::OrderInfo {
            order_id: "oid-1".to_string(),
            client_order_id: "cloid-1".to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-a".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "ioc".to_string(),
            status: crate::core::types::OrderStatus::Filled,
            price,
            quantity: 1.0,
            filled_quantity,
            remaining_quantity: (1.0 - filled_quantity).max(0.0),
            average_fill_price,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            error: None,
            origin: "strategy:test".to_string(),
            created_at: 0,
            updated_at: 0,
        }
    }

    #[test]
    fn blend_px_prioritizes_reconcile_px_over_order_limit_price() {
        // 1) Zero-fill initial order with limit price 91_000 and reconcile_px 90_500:
        //    must pick reconcile_px (never shadowed by OrderInfo.price).
        let zero_fill = Ok(test_order_info(Some(91_000.0), 0.0, Some(91_000.0)));
        assert_eq!(blend_px(&zero_fill, Some(90_500.0), false, 90_000.0, 0.0, None), 90_500.0);

        // 2) Filled order without average_fill_price: must pick reconcile_px over OrderInfo.price.
        let no_avg = Ok(test_order_info(Some(91_000.0), 0.5, None));
        assert_eq!(blend_px(&no_avg, Some(90_400.0), false, 90_000.0, 0.5, None), 90_400.0);

        // 3) Triggered rescue (non-opening-heavy-reduce) with reconcile_px: must pick rescue reconcile_px.
        let rescued = Ok(test_order_info(Some(91_000.0), 0.5, Some(90_800.0)));
        assert_eq!(blend_px(&rescued, Some(90_200.0), false, 90_000.0, 0.5, None), 90_200.0);

        // 4) Opening-round Step 1 heavy-leg reduce: must NOT let rescue close price shadow surviving entry average_fill_price.
        assert_eq!(blend_px(&rescued, Some(90_200.0), true, 90_000.0, 0.5, None), 90_800.0);

        // 5) Non-opening-heavy-reduce with refreshed reconcile_px: prefers authoritative post-cancel
        //    reconcile_px over stale pre-cancel average_fill_price; falls back to avg_fill_px if absent.
        assert_eq!(blend_px(&rescued, Some(90_200.0), false, 90_000.0, 0.5, None), 90_200.0);
        assert_eq!(blend_px(&rescued, None, false, 90_000.0, 0.5, None), 90_800.0);

        // 6) Fallback to OrderInfo.price then fb only when both average_fill_price and reconcile_px are absent.
        assert_eq!(blend_px(&no_avg, None, false, 90_000.0, 0.5, None), 91_000.0);
        let no_px = Ok(test_order_info(None, 0.0, None));
        assert_eq!(blend_px(&no_px, None, false, 90_000.0, 0.0, None), 90_000.0);
    }

    #[test]
    fn directional_fill_delta_ignores_wrong_direction_flatten() {
        // Intended buy: net +0.0 -> +1.0 gives +1.0; wrong-direction flatten +1.0 -> 0.0 gives 0.0.
        assert!((directional_fill_delta("buy", 0.0, 1.0) - 1.0).abs() < 1e-12);
        assert_eq!(directional_fill_delta("buy", 1.0, 0.0), 0.0);
        // Intended sell: net 0.0 -> -1.0 gives +1.0; wrong-direction move -1.0 -> 0.0 gives 0.0.
        assert!((directional_fill_delta("sell", 0.0, -1.0) - 1.0).abs() < 1e-12);
        assert_eq!(directional_fill_delta("sell", -1.0, 0.0), 0.0);
    }

    #[tokio::test]
    async fn snapshot_failure_skips_strike_reset_and_round_booking() {
        let now = crate::core::util::now_ms();
        let mut inp = crate::strategy::testkit::input();
        inp.params.cooldown_sec = 60.0;
        let env = crate::strategy::testkit::pair_env(now, inp);

        // Leg A returns PartiallyFilled (non-terminal -> CancelThenReconcile);
        // Leg B fills fully; REST position fetch fails -> snapshot_ok == false.
        env.fake_a
            .fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-a".to_string(), 0.5);
        *env.fake_a
            .cancel_status_override
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(crate::core::types::OrderStatus::Canceled);
        *env.fake_a
            .rest_positions
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Err("rest timeout".to_string()));
        env.fake_b
            .fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-b".to_string(), 1.0);
        *env.fake_b
            .rest_positions
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Ok(vec![]));

        let deps = RunnerDeps::new(
            env.exec.clone(),
            std::sync::Arc::clone(&env.db),
            Default::default(),
        );
        // Seed 2 prior strikes (threshold is 3) so we can observe whether `execute` wrongly resets them.
        {
            let mut g = deps.spread_guard.lock().unwrap_or_else(|e| e.into_inner());
            assert!(g.record_miss_or_rescue(&env.instance.id, "BTC", 60.0, now).is_none());
            assert!(g.record_miss_or_rescue(&env.instance.id, "BTC", 60.0, now).is_none());
        }

        let intents = vec![
            signal::PlaceIntent {
                side: "sell".to_string(),
                order_type: "ioc".to_string(),
                quantity: 0.02,
                price: 90_000.0,
            },
            signal::PlaceIntent {
                side: "buy".to_string(),
                order_type: "ioc".to_string(),
                quantity: 0.02,
                price: 90_010.0,
            },
        ];
        execute(&deps, &env.instance, now, true, Some(intents)).await;

        // 1) Round must NOT be booked into `open_rounds` or `strategy_records`.
        assert!(
            deps.open_rounds
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty(),
            "unreconciled snapshot failure must not book open_rounds"
        );
        let recs = env.db.list_strategy_records(10).expect("list records");
        assert!(
            recs.is_empty(),
            "unreconciled snapshot failure must not write strategy_records"
        );

        // 2) Existing 2 strikes must NOT have been reset: one more strike immediately triggers cooldown.
        let triggered = deps
            .spread_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record_miss_or_rescue(&env.instance.id, "BTC", 60.0, now);
        assert!(
            triggered.is_some(),
            "snapshot failure must not reset prior miss strikes"
        );
    }

    #[tokio::test]
    async fn manual_mode_flat_cleanup_records_round_close_and_clears_open_rounds() {
        let now = crate::core::util::now_ms();
        let inp = crate::strategy::testkit::input();
        let env = crate::strategy::testkit::pair_env(now, inp);
        let mut inst = env.instance.clone();
        inst.mode = "manual".to_string();

        let deps = RunnerDeps::new(
            env.exec.clone(),
            std::sync::Arc::clone(&env.db),
            Default::default(),
        );
        crate::strategy::round_tracker::mutate_and_persist_open_rounds(
            &deps.db,
            &deps.open_rounds,
            |rounds| {
                rounds.insert(
                    inst.id.clone(),
                    crate::strategy::round_tracker::OpenRound {
                        opened_at: now - 60_000,
                        symbol: "BTC".to_string(),
                        exchange_a: inst.leg_a.exchange_id.clone(),
                        exchange_b: inst.leg_b.exchange_id.clone(),
                        entry_px_a: 90_000.0,
                        entry_px_b: 90_010.0,
                        qty: 0.05,
                        side_a: "sell".to_string(),
                        notional_usd: 4_500.25,
                        entry_fee_usd: 1.0,
                        partial_closed: false,
                        qty_a: None,
                        qty_b: None,
                        closed_tranche_notional_usd: 0.0,
                        closed_tranche_fee_usd: 0.0,
                        closed_tranche_pnl_usd: 0.0,
                    },
                );
            },
        );

        // Pass empty precomputed_intents so execute() runs flat cleanup without placing orders.
        execute(&deps, &inst, now, true, None).await;

        assert!(
            !deps
                .open_rounds
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&inst.id),
            "manual-mode flat cleanup must remove entry from open_rounds"
        );
        let recs = env.db.list_strategy_records(10).expect("list records");
        assert_eq!(
            recs.len(),
            1,
            "manual-mode flat cleanup must record a close row in strategy_records"
        );
        assert_eq!(recs[0].strategy_id, inst.id);
        assert_eq!(recs[0].close_reason, "external_flat");
    }
}
