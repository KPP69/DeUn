//! Exposure rescue & 5-step dust imbalance closure (strategy-agnostic):
//! 1. `rescue_orphan_with_base`: flatten an unmatched fill excess on one leg
//!    via a 4-step escalating-slippage `reduce_only` IOC ladder
//!    (`[base, base+10, base+20, 80]` bps), breaking immediately on
//!    minimum-notional rejections.
//! 2. `check_holding_orphan`: holding-period 敞口补平 — detects naked single-leg,
//!    same-direction, or imbalanced opposite-leg exposure, confirms via dual-leg
//!    authoritative REST (`wake_sync` + 500ms), executes the 5-step dust closure,
//!    and NEVER disables the strategy instance.
//!
//! Parameter-blind invariant: this module NEVER reads `inst.params`;
//! callers pass an explicit [`RescuePolicy`].

use std::time::{Duration, Instant};

use rust_decimal::prelude::ToPrimitive;

use crate::core::precision::{is_order_flat, to_decimal};
use crate::core::types::OrderInfo;
use crate::core::util::now_ms;
use crate::execution::{self, ExecDeps};

use super::guard::{
    fresh_unresolved, has_inflight_order, live_of, net_qty, spec_for,
};
use super::runtime::{clear_dust_state, RunnerDeps};
use super::{LegRef, StrategyInstance};

/// Two-step confirmation wait (ms) after waking the zero-side adapter.
const ORPHAN_CONFIRM_DELAY_MS: u64 = 500;

/// Explicit per-strategy rescue parameters passed into parameter-blind rescue functions.
#[derive(Clone, Copy, Debug)]
pub struct RescuePolicy {
    pub base_slippage_bps: f64,
    pub leverage_a: f64,
    pub leverage_b: f64,
}

/// Exact Decimal difference `||net_a| - |net_b||` avoiding IEEE-754 drift
/// (e.g. `0.99_f64 - 0.93_f64 = 0.05999999999999994` flooring down to `0.059`).
fn exact_excess(net_a: f64, net_b: f64) -> f64 {
    (to_decimal(net_a.abs()) - to_decimal(net_b.abs()))
        .abs()
        .to_f64()
        .unwrap_or_else(|| (net_a.abs() - net_b.abs()).abs())
}

fn is_dust_exempt(
    deps: &RunnerDeps,
    inst_id: &str,
    symbol: &str,
    excess: f64,
    heavy_step: f64,
) -> bool {
    crate::core::util::lock_recover(&deps.dust_exempt)
        .get(inst_id)
        .cloned()
        .is_some_and(|(ex_sym, ex_amt)| {
            ex_sym.eq_ignore_ascii_case(symbol) && excess <= ex_amt + 0.5 * heavy_step.max(1e-9)
        })
}

fn clear_dust_exempt(deps: &RunnerDeps, inst_id: &str) {
    crate::core::util::lock_recover(&deps.dust_exempt).remove(inst_id);
}

fn record_dust_exempt(deps: &RunnerDeps, inst_id: &str, symbol: &str, excess: f64) {
    crate::core::util::lock_recover(&deps.dust_exempt)
        .insert(inst_id.to_string(), (symbol.to_string(), excess));
}

fn bump_key(inst_id: &str, account_id: &str, symbol: &str) -> (String, String, String) {
    (
        inst_id.to_string(),
        account_id.to_string(),
        symbol.to_ascii_uppercase(),
    )
}

fn is_bump_tried(
    deps: &RunnerDeps,
    inst_id: &str,
    account_id: &str,
    symbol: &str,
    naked_qty_abs: f64,
    step: f64,
) -> bool {
    let tol = 0.5 * step.max(1e-9);
    let key = bump_key(inst_id, account_id, symbol);
    crate::core::util::lock_recover(&deps.dust_bump_tried)
        .get(&key)
        .is_some_and(|tried_qty| naked_qty_abs <= *tried_qty + tol)
}

fn pause_on_bump_failure(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    net_a: f64,
    net_b: f64,
    err: &str,
) {
    let alert = format!(
        "单边裸尾仓（A={}, B={}）凑单全平失败：{err}，请手动平仓",
        crate::core::util::fmt_num(net_a),
        crate::core::util::fmt_num(net_b)
    );
    {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let entry = stats.entry(inst.id.clone()).or_default();
        entry.status_phase = Some("paused".to_string());
        entry.last_error = Some(alert.clone());
    }
    deps.exec
        .bus
        .log("error", "策略", format!("[敞口补平] 策略 {} {alert}", inst.display_tag()));
}

/// Atomic per-(inst_id, account_id, symbol) single-shot guard for Step 5
/// non-`reduce_only` bump orders: returns `true` only on the first attempt,
/// and monotonically tracks `max_tried_qty_abs` under a single lock.
fn mark_bump_tried(
    deps: &RunnerDeps,
    inst_id: &str,
    account_id: &str,
    symbol: &str,
    naked_qty_abs: f64,
    step: f64,
) -> bool {
    let tol = 0.5 * step.max(1e-9);
    let key = bump_key(inst_id, account_id, symbol);
    let mut m = crate::core::util::lock_recover(&deps.dust_bump_tried);
    if let Some(prev) = m.get_mut(&key) {
        if naked_qty_abs <= *prev + tol {
            return false;
        }
        *prev = naked_qty_abs;
        return true;
    }
    m.insert(key, naked_qty_abs);
    true
}

fn effective_step(primary_step: f64, secondary_step: f64) -> f64 {
    if primary_step > 0.0 && secondary_step > 0.0 {
        primary_step.min(secondary_step)
    } else {
        primary_step
    }
}

fn fallback_px_from_positions(
    exec: &ExecDeps,
    positions: &[crate::core::types::LivePosition],
    exchange_id: &str,
    sym: &str,
) -> f64 {
    positions
        .iter()
        .filter(|p| p.symbol.eq_ignore_ascii_case(sym))
        .find_map(|p| (p.mark_price.is_finite() && p.mark_price > 0.0).then_some(p.mark_price))
        .or_else(|| exec.catalog.get_quote_px(exchange_id, sym))
        .or_else(|| {
            positions
                .iter()
                .filter(|p| p.symbol.eq_ignore_ascii_case(sym))
                .find_map(|p| {
                    (p.entry_price.is_finite() && p.entry_price > 0.0).then_some(p.entry_price)
                })
        })
        .unwrap_or(0.0)
}

fn entry_px_from_positions(positions: &[crate::core::types::LivePosition], sym: &str) -> Option<f64> {
    positions
        .iter()
        .filter(|p| p.symbol.eq_ignore_ascii_case(sym))
        .find_map(|p| (p.entry_price.is_finite() && p.entry_price > 0.0).then_some(p.entry_price))
}

/// C9: Resolve the best non-book fallback reference price for a leg when its
/// WS orderbook is absent/cleared:
/// 1) `AccountLive` position `mark_price` (> 0)
/// 2) `MarketCatalog` `mark_px` / `mid_px` / `index_px` (> 0)
/// 3) `AccountLive` position `entry_price` (> 0, last resort only)
pub(crate) fn fallback_px_for(
    exec: &ExecDeps,
    live: Option<&crate::core::types::AccountLive>,
    exchange_id: &str,
    sym: &str,
) -> f64 {
    match live {
        Some(l) => fallback_px_from_positions(exec, &l.positions, exchange_id, sym),
        None => exec.catalog.get_quote_px(exchange_id, sym).unwrap_or(0.0),
    }
}

/// Flatten `excess` on `leg` via Layer 2's 4-step escalating `reduce_only` IOC ladder.
pub async fn rescue_orphan_with_base(
    exec: &ExecDeps,
    leg: &LegRef,
    original_side: &str,
    excess: f64,
    fallback_px: f64,
    origin: &str,
    base_slippage_bps: f64,
) -> Result<OrderInfo, String> {
    rescue_orphan_with_base_detailed(
        exec,
        leg,
        original_side,
        excess,
        fallback_px,
        origin,
        base_slippage_bps,
    )
    .await
    .map_err(|e| e.message)
}

async fn rescue_orphan_with_base_detailed(
    exec: &ExecDeps,
    leg: &LegRef,
    original_side: &str,
    excess: f64,
    fallback_px: f64,
    origin: &str,
    base_slippage_bps: f64,
) -> Result<OrderInfo, execution::FlattenAttemptErr> {
    execution::flatten_leg_ladder_detailed(
        exec,
        &execution::FlattenLegParams {
            account_id: &leg.account_id,
            exchange_id: &leg.exchange_id,
            symbol: &leg.symbol,
            original_side,
            excess,
            fallback_px,
            origin,
            base_slippage_bps,
        },
    )
    .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExposureAnomaly {
    AZeroBOpen,
    BZeroAOpen,
    SameDirection,
    /// Opposite-direction legs whose sizes disagree by >= the heavier leg's step size.
    /// `a_heavier == true` means `|net_a| > |net_b|`, so leg A must reduce by excess.
    Imbalanced { a_heavier: bool },
}

pub(crate) fn detect_anomaly(
    net_a: f64,
    step_a: f64,
    net_b: f64,
    step_b: f64,
) -> Option<ExposureAnomaly> {
    let flat_a = is_order_flat(net_a, step_a);
    let flat_b = is_order_flat(net_b, step_b);
    if flat_a && !flat_b {
        Some(ExposureAnomaly::AZeroBOpen)
    } else if flat_b && !flat_a {
        Some(ExposureAnomaly::BZeroAOpen)
    } else if !flat_a && !flat_b && net_a * net_b > 0.0 {
        Some(ExposureAnomaly::SameDirection)
    } else if !flat_a && !flat_b {
        let a_heavier = net_a.abs() > net_b.abs();
        let diff = exact_excess(net_a, net_b);
        let eff_step = if a_heavier {
            effective_step(step_a, step_b)
        } else {
            effective_step(step_b, step_a)
        };
        let tol = eff_step.max(1e-9);
        if diff >= tol {
            Some(ExposureAnomaly::Imbalanced { a_heavier })
        } else {
            None
        }
    } else {
        None
    }
}

/// Pure decimal conservation formula for closing-round rescue quantities:
/// given intended close sizes `(ia_q, ib_q)` and actual fills `(fa, fb)`,
/// returns `(rescue_a, rescue_b)` so post-rescue remainders align exactly.
pub(crate) fn close_rescue_amounts(
    ia_q: rust_decimal::Decimal,
    ib_q: rust_decimal::Decimal,
    fa: rust_decimal::Decimal,
    fb: rust_decimal::Decimal,
) -> (rust_decimal::Decimal, rust_decimal::Decimal) {
    if fa <= rust_decimal::Decimal::ZERO && fb <= rust_decimal::Decimal::ZERO {
        return (rust_decimal::Decimal::ZERO, rust_decimal::Decimal::ZERO);
    }
    let unfill_a = (ia_q - fa).max(rust_decimal::Decimal::ZERO);
    let unfill_b = (ib_q - fb).max(rust_decimal::Decimal::ZERO);
    (
        (unfill_a - unfill_b).max(rust_decimal::Decimal::ZERO),
        (unfill_b - unfill_a).max(rust_decimal::Decimal::ZERO),
    )
}

/// Pure, I/O-free post-trade dual-leg settlement plan.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum PairSettlementPlan {
    /// Both legs are terminal and post-fill quantities are aligned.
    Aligned,
    /// At least one leg is non-terminal (`Open`/`PartiallyFilled`/`Unresolved`):
    /// cancel all non-terminal legs first (I4), then fetch authoritative REST positions.
    CancelThenReconcile { cancel_a: bool, cancel_b: bool },
    /// Both legs are terminal with unequal fills: flatten/complete excess immediately
    /// with zero extra pre-rescue query/cancel I/O (I2).
    RescueTerminal { excess_a: f64, excess_b: f64 },
}

/// Pure decision function mapping dual-leg placement outcomes to a settlement plan.
pub fn plan_pair_settlement(
    ra: &Result<OrderInfo, String>,
    rb: &Result<OrderInfo, String>,
    is_closing: bool,
    req_a: f64,
    req_b: f64,
) -> PairSettlementPlan {
    let cancel_a = ra.as_ref().is_ok_and(|i| !i.status.is_terminal());
    let cancel_b = rb.as_ref().is_ok_and(|i| !i.status.is_terminal());
    if cancel_a || cancel_b {
        return PairSettlementPlan::CancelThenReconcile { cancel_a, cancel_b };
    }
    let fill_a = ra
        .as_ref()
        .map(|i| if i.filled_quantity.is_finite() { i.filled_quantity.max(0.0) } else { 0.0 })
        .unwrap_or(0.0);
    let fill_b = rb
        .as_ref()
        .map(|i| if i.filled_quantity.is_finite() { i.filled_quantity.max(0.0) } else { 0.0 })
        .unwrap_or(0.0);
    let (excess_a, excess_b) = if is_closing {
        let (ea, eb) = close_rescue_amounts(
            to_decimal(req_a),
            to_decimal(req_b),
            to_decimal(fill_a),
            to_decimal(fill_b),
        );
        (ea.to_f64().unwrap_or(0.0), eb.to_f64().unwrap_or(0.0))
    } else {
        let matched = to_decimal(fill_a.min(fill_b));
        let ea = (to_decimal(fill_a) - matched)
            .max(rust_decimal::Decimal::ZERO)
            .to_f64()
            .unwrap_or(0.0);
        let eb = (to_decimal(fill_b) - matched)
            .max(rust_decimal::Decimal::ZERO)
            .to_f64()
            .unwrap_or(0.0);
        (ea, eb)
    };
    if excess_a <= 0.0 && excess_b <= 0.0 {
        PairSettlementPlan::Aligned
    } else {
        PairSettlementPlan::RescueTerminal { excess_a, excess_b }
    }
}

fn signed_net_from_slice(positions: &[crate::core::types::LivePosition], sym: &str) -> f64 {
    positions
        .iter()
        .filter(|p| p.symbol.eq_ignore_ascii_case(sym))
        .map(|p| if p.side == "long" { p.qty } else { -p.qty })
        .sum()
}

/// Apply an authoritative REST position snapshot directly into `SyncManager`,
/// `EventBus`, and `OrderStore` if its start watermark (`fetched_at`) is still
/// fresh relative to newer WS snapshots or fills.
#[must_use]
fn commit_authoritative_positions(
    exec: &ExecDeps,
    account_id: &str,
    positions: &[crate::core::types::LivePosition],
    fetched_at: Instant,
) -> bool {
    if let Some(live) = exec.sync.replace_positions_if_fresh(
        account_id,
        positions.to_vec(),
        fetched_at,
        crate::core::util::now_ms(),
    ) {
        exec.bus.publish(crate::bus::AppEvent::AccountLive(live));
        exec.orders.note_snapshot(account_id, fetched_at);
        true
    } else {
        false
    }
}

/// Structured outcome of [`reconcile_pair_immediately`] so strategy engines can
/// finish round tracking, isolated-margin top-up, and failure/strike counters
/// without early-returning.
#[derive(Clone, Debug, Default)]
pub struct ImmediateReconcileOutcome {
    pub post_net_a: f64,
    pub post_net_b: f64,
    pub filled_delta_a: f64,
    pub filled_delta_b: f64,
    pub px_a: Option<f64>,
    pub px_b: Option<f64>,
    pub triggered_rescue: bool,
    /// True when Step 1 reduced the heavier leg's excess (not a closing round or Step 2 top-up).
    pub heavy_leg_reduced: bool,
    pub recovered: bool,
    pub snapshot_ok: bool,
    pub orders_terminal: bool,
}

fn side_for_qty(qty: f64) -> &'static str {
    if qty > 0.0 {
        "buy"
    } else {
        "sell"
    }
}

fn round_close_input(
    exit_px_a: f64,
    exit_px_b: f64,
    now: i64,
) -> crate::strategy::round_tracker::RoundCloseInput<'static> {
    crate::strategy::round_tracker::RoundCloseInput {
        closed_qty: None,
        exit_px_a,
        exit_px_b,
        close_reason: "orphan_flatten",
        now,
        pre_live_a: None,
        pre_live_b: None,
    }
}

fn snap_order_px(
    exec: &crate::execution::ExecDeps,
    r: &Result<OrderInfo, String>,
    mark: f64,
) -> Option<f64> {
    let info = r.as_ref().ok();
    let refreshed = info.and_then(|i| exec.orders.get(&i.client_order_id));
    let pos = |p: &f64| p.is_finite() && *p > 0.0;
    refreshed
        .as_ref()
        .and_then(|i| i.average_fill_price)
        .filter(pos)
        .or_else(|| info.and_then(|i| i.average_fill_price).filter(pos))
        .or_else(|| pos(&mark).then_some(mark))
        .or_else(|| refreshed.as_ref().and_then(|i| i.price).filter(pos))
        .or_else(|| info.and_then(|i| i.price).filter(pos))
}

async fn cancel_if_non_terminal(
    exec: &crate::execution::ExecDeps,
    leg: &LegRef,
    r: &Result<OrderInfo, String>,
) -> bool {
    let Some(i) = r.as_ref().ok().filter(|i| !i.status.is_terminal()) else {
        return true;
    };
    let oid = if !i.order_id.is_empty() {
        i.order_id.as_str()
    } else {
        i.client_order_id.as_str()
    };
    match execution::cancel_order(exec, &leg.account_id, oid, &leg.symbol).await {
        Ok(info) => info.status.is_terminal(),
        Err(e) => {
            tracing::warn!(
                account = %leg.account_id,
                order_id = %oid,
                symbol = %leg.symbol,
                err = %e,
                "reconcile cancel_non_terminal failed"
            );
            false
        }
    }
}

/// Immediate post-trade dual-leg authoritative REST position check:
/// 1) I4: Concurrently cancel every non-terminal leg (`Open`/`PartiallyFilled`/`Unresolved`)
///    BEFORE querying positions (never cancel already-terminal legs).
/// 2) Fetch both legs' authoritative REST positions (NaN-safe on timeout/error)
///    and commit fresh snapshots immediately to `SyncManager` / `EventBus` / `OrderStore`.
/// 3) Flatten any confirmed net exposure anomaly via `execute_anomaly_rescue`.
pub async fn reconcile_pair_immediately(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    leg_a: &LegRef,
    leg_b: &LegRef,
    ra: &Result<OrderInfo, String>,
    rb: &Result<OrderInfo, String>,
    policy: RescuePolicy,
) -> ImmediateReconcileOutcome {
    let pre_net_a = live_of(&deps.exec, &leg_a.account_id)
        .map(|l| net_qty(&l, &leg_a.symbol))
        .unwrap_or(0.0);
    let pre_net_b = live_of(&deps.exec, &leg_b.account_id)
        .map(|l| net_qty(&l, &leg_b.symbol))
        .unwrap_or(0.0);
    let (Some(adapter_a), Some(adapter_b)) = (
        deps.exec.sync.adapter(&leg_a.account_id),
        deps.exec.sync.adapter(&leg_b.account_id),
    ) else {
        return ImmediateReconcileOutcome {
            post_net_a: pre_net_a,
            post_net_b: pre_net_b,
            ..Default::default()
        };
    };
    let (cancel_ok_a, cancel_ok_b) = tokio::join!(
        cancel_if_non_terminal(&deps.exec, leg_a, ra),
        cancel_if_non_terminal(&deps.exec, leg_b, rb),
    );
    let orders_terminal = cancel_ok_a && cancel_ok_b;
    let step_a = spec_for(&deps.exec, leg_a).map(|s| s.step_size).unwrap_or(0.0);
    let step_b = spec_for(&deps.exec, leg_b).map(|s| s.step_size).unwrap_or(0.0);

    let fetched = crate::reconcile::fetch_pair_positions_authoritative(&adapter_a, &adapter_b).await;
    adapter_a.wake_sync();
    adapter_b.wake_sync();

    let Some((pos_a, pos_b, fetched_at)) = fetched else {
        deps.exec.bus.log(
            "warn",
            "策略",
            format!(
                "[对账中] 策略 {} 双边持仓快照不完整，已跳过本次补平防误判，交由后台持续核对",
                inst.display_tag()
            ),
        );
        return ImmediateReconcileOutcome {
            post_net_a: pre_net_a,
            post_net_b: pre_net_b,
            orders_terminal,
            ..Default::default()
        };
    };

    let ok_a = commit_authoritative_positions(&deps.exec, &leg_a.account_id, &pos_a, fetched_at);
    let ok_b = commit_authoritative_positions(&deps.exec, &leg_b.account_id, &pos_b, fetched_at);
    if !ok_a || !ok_b {
        deps.exec.bus.log(
            "info",
            "策略",
            format!(
                "[对账中] 策略 {} 拉仓期间收到更新的 WS 快照/成交水位线（A={ok_a}, B={ok_b}），本轮跳过补平避免基于旧仓位误单",
                inst.display_tag()
            ),
        );
        return ImmediateReconcileOutcome {
            post_net_a: pre_net_a,
            post_net_b: pre_net_b,
            orders_terminal,
            ..Default::default()
        };
    }

    let net_a = signed_net_from_slice(&pos_a, &leg_a.symbol);
    let mark_a = fallback_px_from_positions(&deps.exec, &pos_a, &leg_a.exchange_id, &leg_a.symbol);
    let net_b = signed_net_from_slice(&pos_b, &leg_b.symbol);
    let mark_b = fallback_px_from_positions(&deps.exec, &pos_b, &leg_b.exchange_id, &leg_b.symbol);
    let snap_px_a = snap_order_px(&deps.exec, ra, mark_a);
    let snap_px_b = snap_order_px(&deps.exec, rb, mark_b);

    let make_outcome = |post_a: f64, post_b: f64, px_a, px_b, triggered, heavy_red, recovered, snap_ok| {
        ImmediateReconcileOutcome {
            post_net_a: post_a,
            post_net_b: post_b,
            filled_delta_a: post_a - pre_net_a,
            filled_delta_b: post_b - pre_net_b,
            px_a,
            px_b,
            triggered_rescue: triggered,
            heavy_leg_reduced: heavy_red,
            recovered,
            snapshot_ok: snap_ok,
            orders_terminal,
        }
    };

    let Some(anomaly) = detect_anomaly(net_a, step_a, net_b, step_b) else {
        if is_order_flat(net_a, step_a) && is_order_flat(net_b, step_b) {
            clear_dust_state(deps, &inst.id);
        }
        deps.exec.bus.log(
            "info",
            "策略",
            format!(
                "[对账完成] 策略 {} 双腿持仓已对齐（A={} / B={}）",
                inst.display_tag(),
                crate::core::util::fmt_num(net_a),
                crate::core::util::fmt_num(net_b)
            ),
        );
        return make_outcome(net_a, net_b, snap_px_a, snap_px_b, false, false, true, true);
    };

    // Fail-closed NaN safety: NEVER fire counter-orders while either non-terminal
    // order failed cancellation (`orders_terminal == false`).
    if !orders_terminal {
        deps.exec.bus.log(
            "warn",
            "策略",
            format!(
                "[对账中] 策略 {} 非终态订单撤单未确认终态，暂不触发补平防反向裸敞口（A={} / B={}）",
                inst.display_tag(),
                crate::core::util::fmt_num(net_a),
                crate::core::util::fmt_num(net_b)
            ),
        );
        return make_outcome(net_a, net_b, snap_px_a, snap_px_b, false, false, false, false);
    }

    let is_closing = ra.as_ref().is_ok_and(|i| i.reduce_only)
        || rb.as_ref().is_ok_and(|i| i.reduce_only);
    let entry_a = entry_px_from_positions(&pos_a, &leg_a.symbol).or(snap_px_a);
    let entry_b = entry_px_from_positions(&pos_b, &leg_b.symbol).or(snap_px_b);
    let opened_at_override = match anomaly {
        ExposureAnomaly::AZeroBOpen => rb
            .as_ref()
            .ok()
            .map(|i| i.created_at)
            .filter(|&t| t > 0)
            .or_else(|| ra.as_ref().ok().map(|i| i.created_at).filter(|&t| t > 0)),
        ExposureAnomaly::BZeroAOpen => ra
            .as_ref()
            .ok()
            .map(|i| i.created_at)
            .filter(|&t| t > 0)
            .or_else(|| rb.as_ref().ok().map(|i| i.created_at).filter(|&t| t > 0)),
        ExposureAnomaly::Imbalanced { a_heavier } => {
            let (primary, fallback) = if a_heavier { (ra, rb) } else { (rb, ra) };
            primary
                .as_ref()
                .ok()
                .map(|i| i.created_at)
                .filter(|&t| t > 0)
                .or_else(|| fallback.as_ref().ok().map(|i| i.created_at).filter(|&t| t > 0))
        }
        ExposureAnomaly::SameDirection => ra
            .as_ref()
            .ok()
            .map(|i| i.created_at)
            .filter(|&t| t > 0)
            .or_else(|| rb.as_ref().ok().map(|i| i.created_at).filter(|&t| t > 0)),
    };
    let outcome = execute_anomaly_rescue(
        deps,
        inst,
        &AnomalyRescueCtx {
            leg_a,
            leg_b,
            adapter_a: &adapter_a,
            adapter_b: &adapter_b,
            anomaly,
            net_a,
            net_b,
            mark_a,
            mark_b,
            entry_a,
            entry_b,
            step_a,
            step_b,
            policy,
            record_close_now: None,
            allow_orphan_roundtrip: !is_closing,
            opened_at_override,
            context_tag: "立即对账发现",
        },
    )
    .await;
    if !outcome.recovered {
        tracing::warn!(
            strategy = %inst.display_tag(),
            net_a,
            net_b,
            "immediate reconcile anomaly rescue did not fully recover"
        );
    }
    let (px_a, px_b) = if !is_closing && outcome.heavy_leg_reduced {
        (snap_px_a.or(outcome.px_a), snap_px_b.or(outcome.px_b))
    } else {
        (outcome.px_a.or(snap_px_a), outcome.px_b.or(snap_px_b))
    };
    make_outcome(
        outcome.post_net_a,
        outcome.post_net_b,
        px_a,
        px_b,
        outcome.triggered_rescue,
        outcome.heavy_leg_reduced,
        outcome.recovered,
        true,
    )
}

/// Result of immediate terminal-imbalance settlement on a dual-leg order pair.
#[derive(Default)]
pub(crate) struct TerminalRescueOutcome {
    pub matched_delta: f64,
    pub triggered: bool,
    pub failed: bool,
    pub fill_a: Option<(f64, f64)>,
    pub fill_b: Option<(f64, f64)>,
}

/// Shared Step 2/3 dust fallback: when heavy-leg reduce fails with min-notional
/// (or sub-step imbalance), try topping up the lighter leg; if both fail, mark
/// holding-period dust exemption so rescue does not spin.
struct TopUpExemptCtx<'a> {
    heavy_leg: &'a LegRef,
    lighter_leg: &'a LegRef,
    lighter_side: &'a str,
    excess: f64,
    lighter_px: f64,
    lighter_lev: f64,
    step: f64,
    origin: &'a str,
    slip_bps: f64,
}

async fn try_top_up_or_exempt(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    ctx: &TopUpExemptCtx<'_>,
) -> (f64, Option<f64>, bool) {
    let TopUpExemptCtx {
        heavy_leg,
        lighter_leg,
        lighter_side,
        excess,
        lighter_px,
        lighter_lev,
        step,
        origin,
        slip_bps,
    } = *ctx;
    match execution::top_up_lighter_leg(
        &deps.exec,
        &execution::TopUpLegParams {
            account_id: &lighter_leg.account_id,
            exchange_id: &lighter_leg.exchange_id,
            symbol: &lighter_leg.symbol,
            side: lighter_side,
            qty: excess,
            fallback_px: lighter_px,
            leverage: lighter_lev,
            origin,
            slippage_bps: slip_bps,
        },
    )
    .await
    {
        Ok((info, aligned_qty))
            if info.status.is_terminal()
                && info.filled_quantity.is_finite()
                && info.filled_quantity >= aligned_qty - 0.5 * step.max(1e-9) =>
        {
            clear_dust_exempt(deps, &inst.id);
            deps.exec.bus.log("warn", "策略", format!(
                "[敞口补平] 策略 {} 较重腿差额 {} 低于最小名义，已通过较轻腿 {} 补仓对齐 {}",
                inst.display_tag(), crate::core::util::fmt_num(excess), lighter_leg.symbol, crate::core::util::fmt_num(info.filled_quantity)
            ));
            (info.filled_quantity, positive_fill_px(&info), false)
        }
        Ok((info, _)) if info.filled_quantity.is_finite() && info.filled_quantity > 0.0 => {
            clear_dust_exempt(deps, &inst.id);
            deps.exec.bus.log("warn", "策略", format!(
                "[敞口补平] 策略 {} 较轻腿 {} 部分补仓 {}，下轮按剩余差额继续处理",
                inst.display_tag(), lighter_leg.symbol, crate::core::util::fmt_num(info.filled_quantity)
            ));
            (info.filled_quantity, positive_fill_px(&info), true)
        }
        Err(ref e) if execution::is_min_notional_rejection(e) => {
            record_dust_exempt(deps, &inst.id, &heavy_leg.symbol, excess);
            deps.exec.bus.log("warn", "策略", format!(
                "[敞口补平] 策略 {} 差额 {} 双边均低于最小名义限制，已转入持有期粉尘豁免（平仓时随整仓归零）",
                inst.display_tag(), crate::core::util::fmt_num(excess)
            ));
            (0.0, None, false)
        }
        other => {
            let reason = match other {
                Err(e) => e,
                Ok((info, _)) => format!("状态={:?}，成交=0", info.status),
            };
            deps.exec.bus.log("warn", "策略", format!(
                "[敞口补平] 策略 {} 较轻腿 {} 补仓未成交（{reason}），非最小名义限制，不予粉尘豁免并下轮重试",
                inst.display_tag(), lighter_leg.symbol
            ));
            (0.0, None, true)
        }
    }
}

/// Inputs for [`settle_terminal_imbalance`].
pub(crate) struct TerminalImbalanceCtx<'a> {
    pub(crate) is_closing: bool,
    pub(crate) matched_base: f64,
    pub(crate) excess_a: f64,
    pub(crate) excess_b: f64,
    pub(crate) side_a: &'a str,
    pub(crate) side_b: &'a str,
    pub(crate) px_a: f64,
    pub(crate) px_b: f64,
    pub(crate) opened_at_a: i64,
    pub(crate) opened_at_b: i64,
    pub(crate) step_a: f64,
    pub(crate) step_b: f64,
    pub(crate) policy: RescuePolicy,
}

/// Unified terminal imbalance settlement for `spread::engine`.
pub(crate) async fn settle_terminal_imbalance(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    ctx: &TerminalImbalanceCtx<'_>,
) -> TerminalRescueOutcome {
    let TerminalImbalanceCtx {
        is_closing,
        matched_base,
        excess_a,
        excess_b,
        side_a,
        side_b,
        px_a,
        px_b,
        opened_at_a,
        opened_at_b,
        step_a,
        step_b,
        policy,
    } = *ctx;
    let origin = format!("strategy:{}", inst.id);
    let flip = |s: &str| if s == "sell" { "buy" } else { "sell" };
    let plan = if is_closing {
        [
            (false, &inst.leg_b, flip(side_b), excess_b, px_b, step_b, opened_at_b),
            (true, &inst.leg_a, flip(side_a), excess_a, px_a, step_a, opened_at_a),
        ]
    } else {
        [
            (true, &inst.leg_a, side_a, excess_a, px_a, step_a, opened_at_a),
            (false, &inst.leg_b, side_b, excess_b, px_b, step_b, opened_at_b),
        ]
    };
    let mut out = TerminalRescueOutcome::default();
    for (is_leg_a, leg, orig_side, excess, fallback_px, step, leg_opened_at) in plan {
        if excess <= 0.0 {
            continue;
        }
        if excess < step {
            deps.exec.bus.log("info", "策略", format!("[敞口补平] 策略 {} 未匹配余量 {} 小于一步长，暂不补平", inst.display_tag(), crate::core::util::fmt_num(excess)));
            continue;
        }
        out.triggered = true;
        match rescue_orphan_with_base_detailed(&deps.exec, leg, orig_side, excess, fallback_px, &origin, policy.base_slippage_bps).await {
            Ok(info) => {
                let r_px = positive_fill_px(&info).unwrap_or(0.0);
                if is_closing && info.filled_quantity.is_finite() && info.filled_quantity > 0.0 {
                    out.matched_delta += info.filled_quantity;
                    if is_leg_a {
                        out.fill_a = Some((info.filled_quantity, r_px));
                    } else {
                        out.fill_b = Some((info.filled_quantity, r_px));
                    }
                } else if !is_closing && info.filled_quantity.is_finite() && info.filled_quantity > 0.0 && r_px > 0.0 {
                    let symbol = inst
                        .active_symbol
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or(&leg.symbol);
                    let closed_at = if info.updated_at > 0 {
                        info.updated_at
                    } else {
                        now_ms()
                    };
                    let opened_at = if leg_opened_at > 0 {
                        leg_opened_at.min(closed_at)
                    } else {
                        closed_at
                    };
                    let allow_real_fee_lookup = matched_base <= 0.0 && leg_opened_at > 0;
                    crate::strategy::round_tracker::record_orphan_roundtrip(
                        deps,
                        inst,
                        &crate::strategy::round_tracker::OrphanRoundtripInput {
                            symbol,
                            exchange_a: &inst.leg_a.exchange_id,
                            exchange_b: &inst.leg_b.exchange_id,
                            leg_exchange: &leg.exchange_id,
                            leg_account_id: Some(&leg.account_id),
                            opened_long: orig_side == "buy",
                            qty: info.filled_quantity,
                            entry_px: fallback_px,
                            exit_px: r_px,
                            opened_at,
                            closed_at,
                            allow_real_fee_lookup,
                            entry_fee_rate_override: None,
                            exit_fee_rate_override: None,
                            close_reason: "orphan_flatten",
                        },
                    );
                }
                deps.exec.bus.log("info", "策略", format!(
                    "[敞口补平] 策略 {} 补平：{} {} x {} @ {}",
                    inst.display_tag(), leg.symbol, info.side, crate::core::util::fmt_num(excess), crate::core::util::fmt_num(r_px)
                ));
            }
            Err(err) if err.min_notional_rejected && matched_base > 0.0 && !is_closing => {
                let rem_excess = if err.filled_qty > 0.0 {
                    err.remaining_qty.max(0.0)
                } else {
                    excess
                };
                if !crate::core::precision::is_order_flat(rem_excess, step) {
                    let (l_leg, l_side, l_px, l_lev) = if is_leg_a {
                        (&inst.leg_b, side_b, px_b, policy.leverage_b)
                    } else {
                        (&inst.leg_a, side_a, px_a, policy.leverage_a)
                    };
                    let (filled, fill_px, retry_next) = try_top_up_or_exempt(
                        deps,
                        inst,
                        &TopUpExemptCtx {
                            heavy_leg: leg,
                            lighter_leg: l_leg,
                            lighter_side: l_side,
                            excess: rem_excess,
                            lighter_px: l_px,
                            lighter_lev: l_lev,
                            step,
                            origin: &origin,
                            slip_bps: policy.base_slippage_bps,
                        },
                    )
                    .await;
                    if filled > 0.0 {
                        out.matched_delta += filled;
                        let slot = if is_leg_a { &mut out.fill_b } else { &mut out.fill_a };
                        *slot = Some((filled, fill_px.unwrap_or(l_px)));
                    }
                    if retry_next {
                        out.failed = true;
                    }
                }
            }
            Err(err) => {
                let msg = format!("补平失败：{}（策略保持启用，下轮将由双边 REST 复核继续重试敞口补平）", err.message);
                deps.exec.bus.log("error", "策略", format!("[敞口补平] 策略 {} {msg}", inst.display_tag()));
                deps.stats.lock().unwrap_or_else(|err| err.into_inner()).entry(inst.id.clone()).or_default().last_error = Some(msg);
                out.failed = true;
                break;
            }
        }
    }
    out
}

struct AnomalyRescueOutcome {
    block_tick: bool,
    recovered: bool,
    triggered_rescue: bool,
    heavy_leg_reduced: bool,
    post_net_a: f64,
    post_net_b: f64,
    px_a: Option<f64>,
    px_b: Option<f64>,
}

impl AnomalyRescueOutcome {
    fn failed(triggered_rescue: bool, post_net_a: f64, post_net_b: f64) -> Self {
        Self {
            block_tick: true,
            recovered: false,
            triggered_rescue,
            heavy_leg_reduced: false,
            post_net_a,
            post_net_b,
            px_a: None,
            px_b: None,
        }
    }

    fn exempt(post_net_a: f64, post_net_b: f64) -> Self {
        Self {
            block_tick: false,
            recovered: true,
            ..Self::failed(false, post_net_a, post_net_b)
        }
    }

    fn recovered(
        heavy_leg_reduced: bool,
        post_net_a: f64,
        post_net_b: f64,
        px_a: Option<f64>,
        px_b: Option<f64>,
    ) -> Self {
        Self {
            block_tick: true,
            recovered: true,
            triggered_rescue: true,
            heavy_leg_reduced,
            post_net_a,
            post_net_b,
            px_a,
            px_b,
        }
    }
}

pub fn positive_fill_px(info: &crate::core::types::OrderInfo) -> Option<f64> {
    info.average_fill_price
        .filter(|p| p.is_finite() && *p > 0.0)
        .or_else(|| info.price.filter(|p| p.is_finite() && *p > 0.0))
}

struct AnomalyRescueCtx<'a> {
    leg_a: &'a LegRef,
    leg_b: &'a LegRef,
    adapter_a: &'a std::sync::Arc<dyn crate::venues::ExchangeAdapter>,
    adapter_b: &'a std::sync::Arc<dyn crate::venues::ExchangeAdapter>,
    anomaly: ExposureAnomaly,
    net_a: f64,
    net_b: f64,
    mark_a: f64,
    mark_b: f64,
    entry_a: Option<f64>,
    entry_b: Option<f64>,
    step_a: f64,
    step_b: f64,
    policy: RescuePolicy,
    record_close_now: Option<i64>,
    allow_orphan_roundtrip: bool,
    opened_at_override: Option<i64>,
    context_tag: &'a str,
}

async fn execute_anomaly_rescue(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    ctx: &AnomalyRescueCtx<'_>,
) -> AnomalyRescueOutcome {
    let AnomalyRescueCtx {
        leg_a,
        leg_b,
        adapter_a,
        adapter_b,
        anomaly,
        net_a,
        net_b,
        mark_a,
        mark_b,
        entry_a,
        entry_b,
        step_a,
        step_b,
        policy,
        record_close_now,
        allow_orphan_roundtrip,
        opened_at_override,
        context_tag,
    } = *ctx;
    let origin = format!("strategy:{}", inst.id);
    let wake_both = || {
        adapter_a.wake_sync();
        adapter_b.wake_sync();
    };
    let rlog = |lvl: &str, msg: String| deps.exec.bus.log(lvl, "策略", msg);
    let fmt = crate::core::util::fmt_num;
    match anomaly {
        ExposureAnomaly::AZeroBOpen | ExposureAnomaly::BZeroAOpen => {
            let b_open = anomaly == ExposureAnomaly::AZeroBOpen;
            let (naked_leg, naked_qty, fallback_px, naked_entry, naked_lev) = if b_open {
                (leg_b, net_b, mark_b, entry_b, policy.leverage_b)
            } else {
                (leg_a, net_a, mark_a, entry_a, policy.leverage_a)
            };
            let orig_side = side_for_qty(naked_qty);
            let finish_naked = |info: &crate::core::types::OrderInfo, msg: String, was_bumped: bool| {
                clear_dust_state(deps, &inst.id);
                let px = positive_fill_px(info).unwrap_or(fallback_px);
                if let Some(ts) = record_close_now {
                    let (ea, eb, closed_leg) = if b_open {
                        (0.0, px, crate::strategy::round_tracker::ClosedLeg::LegB)
                    } else {
                        (px, 0.0, crate::strategy::round_tracker::ClosedLeg::LegA)
                    };
                    crate::strategy::round_tracker::record_round_close_leg(
                        deps, inst, &round_close_input(ea, eb, ts), closed_leg,
                    );
                } else if allow_orphan_roundtrip && px > 0.0 {
                    let qty = if was_bumped {
                        naked_qty.abs()
                    } else if info.filled_quantity.is_finite() && info.filled_quantity > 0.0 {
                        info.filled_quantity
                    } else {
                        naked_qty.abs()
                    };
                    let symbol = inst
                        .active_symbol
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or(&naked_leg.symbol);
                    let closed_at = if info.updated_at > 0 {
                        info.updated_at
                    } else {
                        now_ms()
                    };
                    let opened_at = opened_at_override
                        .or_else(|| (info.created_at > 0).then_some(info.created_at))
                        .unwrap_or(closed_at);
                    let allow_real_fee_lookup = opened_at_override.is_some() && !was_bumped;
                    crate::strategy::round_tracker::record_orphan_roundtrip(
                        deps,
                        inst,
                        &crate::strategy::round_tracker::OrphanRoundtripInput {
                            symbol,
                            exchange_a: &inst.leg_a.exchange_id,
                            exchange_b: &inst.leg_b.exchange_id,
                            leg_exchange: &naked_leg.exchange_id,
                            leg_account_id: Some(&naked_leg.account_id),
                            opened_long: naked_qty > 0.0,
                            qty,
                            entry_px: naked_entry.unwrap_or(fallback_px),
                            exit_px: px,
                            opened_at,
                            closed_at,
                            allow_real_fee_lookup,
                            entry_fee_rate_override: None,
                            exit_fee_rate_override: None,
                            close_reason: "orphan_flatten",
                        },
                    );
                }
                wake_both();
                let fill_px = positive_fill_px(info);
                let (pa, pb, pxa, pxb) = if b_open {
                    (net_a, 0.0, None, fill_px)
                } else {
                    (0.0, net_b, fill_px, None)
                };
                rlog("warn", msg);
                AnomalyRescueOutcome::recovered(false, pa, pb, pxa, pxb)
            };
            let naked_step = spec_for(&deps.exec, naked_leg).map(|s| s.step_size).unwrap_or(0.0);
            if is_bump_tried(
                deps,
                &inst.id,
                &naked_leg.account_id,
                &naked_leg.symbol,
                naked_qty.abs(),
                naked_step,
            ) {
                return AnomalyRescueOutcome::failed(false, net_a, net_b);
            }
            match rescue_orphan_with_base_detailed(&deps.exec, naked_leg, orig_side, naked_qty.abs(), fallback_px, &origin, policy.base_slippage_bps).await {
                Ok(info) => finish_naked(
                    &info,
                    format!("[敞口补平] 策略 {} {context_tag}单边裸仓（A={}, B={}），已平掉裸仓 {}，策略保持运行", inst.display_tag(), fmt(net_a), fmt(net_b), fmt(naked_qty.abs())),
                    false,
                ),
                Err(err) if err.min_notional_rejected => {
                    let rem_naked = if err.filled_qty > 0.0 {
                        err.remaining_qty.max(0.0)
                    } else {
                        naked_qty.abs()
                    };
                    let (cur_net_a, cur_net_b) = if err.filled_qty > 0.0 {
                        let signed_rem = if naked_qty > 0.0 { rem_naked } else { -rem_naked };
                        if b_open { (net_a, signed_rem) } else { (signed_rem, net_b) }
                    } else {
                        (net_a, net_b)
                    };
                    if crate::core::precision::is_order_flat(rem_naked, naked_step) {
                        if err.filled_qty.is_finite() && err.filled_qty > 0.0 {
                            let now = now_ms();
                            let close_side = if orig_side == "buy" { "sell" } else { "buy" };
                            let synth_info = crate::core::types::OrderInfo {
                                order_id: String::new(),
                                client_order_id: err.close_cloids.last().cloned().unwrap_or_default(),
                                exchange_id: naked_leg.exchange_id.clone(),
                                account_id: naked_leg.account_id.clone(),
                                symbol: naked_leg.symbol.clone(),
                                side: close_side.to_string(),
                                order_type: "market".to_string(),
                                quantity: naked_qty.abs(),
                                price: Some(fallback_px),
                                trigger_px: None,
                                tpsl: None,
                                status: crate::core::types::OrderStatus::Filled,
                                filled_quantity: err.filled_qty,
                                remaining_quantity: 0.0,
                                average_fill_price: err.average_fill_price,
                                error: None,
                                origin: origin.clone(),
                                created_at: now,
                                updated_at: now,
                                reduce_only: true,
                                is_position_tpsl: false,
                            };
                            return finish_naked(
                                &synth_info,
                                format!("[敞口补平] 策略 {} {context_tag}单边裸仓（A={}, B={}），部分平仓 {} 后剩余已平，策略保持运行", inst.display_tag(), fmt(net_a), fmt(net_b), fmt(err.filled_qty)),
                                false,
                            );
                        }
                        wake_both();
                        return AnomalyRescueOutcome::recovered(
                            false,
                            if b_open { net_a } else { 0.0 },
                            if b_open { 0.0 } else { net_b },
                            None,
                            None,
                        );
                    }
                    if mark_bump_tried(
                        deps,
                        &inst.id,
                        &naked_leg.account_id,
                        &naked_leg.symbol,
                        rem_naked,
                        naked_step,
                    ) {
                        match execution::bump_and_flatten_leg(
                            &deps.exec,
                            &execution::TopUpLegParams {
                                account_id: &naked_leg.account_id,
                                exchange_id: &naked_leg.exchange_id,
                                symbol: &naked_leg.symbol,
                                side: orig_side,
                                qty: rem_naked,
                                fallback_px,
                                leverage: naked_lev,
                                origin: &origin,
                                slippage_bps: policy.base_slippage_bps,
                            },
                        )
                        .await
                        {
                            Ok(info) => {
                                return finish_naked(
                                    &info,
                                    format!("[敞口补平] 策略 {} 单边裸尾仓（A={}, B={}）全平遇最小名义拒单，已触发凑单全平归零，策略保持运行", inst.display_tag(), fmt(cur_net_a), fmt(cur_net_b)),
                                    true,
                                );
                            }
                            Err(e2) => {
                                wake_both();
                                pause_on_bump_failure(deps, inst, cur_net_a, cur_net_b, &e2);
                            }
                        }
                    }
                    AnomalyRescueOutcome::failed(true, cur_net_a, cur_net_b)
                }
                Err(err) => {
                    wake_both();
                    rlog("error", format!("[敞口补平] 策略 {} {context_tag}单边裸仓（A={}, B={}）本次平仓失败：{}，下轮持续自动重试", inst.display_tag(), fmt(net_a), fmt(net_b), err.message));
                    AnomalyRescueOutcome::failed(true, net_a, net_b)
                }
            }
        }
        ExposureAnomaly::Imbalanced { a_heavier } => {
            let excess = exact_excess(net_a, net_b);
            let (heavy_leg, heavy_net, heavy_px, heavy_entry, heavy_step, lighter_leg, lighter_net, lighter_px, lighter_step, lighter_lev) =
                if a_heavier {
                    (leg_a, net_a, mark_a, entry_a, step_a, leg_b, net_b, mark_b, step_b, policy.leverage_b)
                } else {
                    (leg_b, net_b, mark_b, entry_b, step_b, leg_a, net_a, mark_a, step_a, policy.leverage_a)
                };
            if is_dust_exempt(deps, &inst.id, &heavy_leg.symbol, excess, effective_step(heavy_step, lighter_step)) {
                return AnomalyRescueOutcome::exempt(net_a, net_b);
            }
            let step1_res = if heavy_step > 0.0 && excess < heavy_step {
                Err(execution::FlattenAttemptErr {
                    message: "sub_step_imbalance".to_string(),
                    filled_qty: 0.0,
                    remaining_qty: excess,
                    min_notional_rejected: true,
                    average_fill_price: None,
                    close_cloids: Vec::new(),
                })
            } else {
                rescue_orphan_with_base_detailed(&deps.exec, heavy_leg, side_for_qty(heavy_net), excess, heavy_px, &origin, policy.base_slippage_bps).await
            };
            let record_imbalance_heavy_fill = |filled: f64, fill_px: Option<f64>, closed_at_hint: i64| {
                if !filled.is_finite() || filled <= 0.0 {
                    return;
                }
                let exit_px = fill_px.unwrap_or(heavy_px);
                let closed_at = if closed_at_hint > 0 {
                    closed_at_hint
                } else {
                    record_close_now.unwrap_or_else(now_ms)
                };
                let tracked_qty_opt = if record_close_now.is_some() {
                    deps.open_rounds
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(&inst.id)
                        .map(|r| {
                            if a_heavier {
                                r.rem_qty_a()
                            } else {
                                r.rem_qty_b()
                            }
                        })
                } else {
                    None
                };
                let symbol = inst
                    .active_symbol
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(&heavy_leg.symbol);
                let opened_at = opened_at_override.unwrap_or(closed_at);
                if let (Some(ts), Some(tracked_qty)) = (record_close_now, tracked_qty_opt) {
                    let excess_beyond_open = (heavy_net.abs() - tracked_qty).max(0.0);
                    let untracked_filled = filled.min(excess_beyond_open);
                    let tracked_filled = (filled - untracked_filled).max(0.0);
                    if allow_orphan_roundtrip && untracked_filled > 1e-12 && exit_px > 0.0 {
                        crate::strategy::round_tracker::record_orphan_roundtrip(
                            deps,
                            inst,
                            &crate::strategy::round_tracker::OrphanRoundtripInput {
                                symbol,
                                exchange_a: &inst.leg_a.exchange_id,
                                exchange_b: &inst.leg_b.exchange_id,
                                leg_exchange: &heavy_leg.exchange_id,
                                leg_account_id: Some(&heavy_leg.account_id),
                                opened_long: heavy_net > 0.0,
                                qty: untracked_filled,
                                entry_px: heavy_entry.unwrap_or(heavy_px),
                                exit_px,
                                opened_at,
                                closed_at,
                                allow_real_fee_lookup: false,
                                entry_fee_rate_override: None,
                                exit_fee_rate_override: None,
                                close_reason: "imbalance_reconcile",
                            },
                        );
                    }
                    if tracked_filled > 1e-12 {
                        let (ea, eb, closed_leg) = if a_heavier {
                            (exit_px, 0.0, crate::strategy::round_tracker::ClosedLeg::LegA)
                        } else {
                            (0.0, exit_px, crate::strategy::round_tracker::ClosedLeg::LegB)
                        };
                        crate::strategy::round_tracker::record_round_close_leg(
                            deps,
                            inst,
                            &crate::strategy::round_tracker::RoundCloseInput {
                                closed_qty: Some(tracked_filled),
                                exit_px_a: ea,
                                exit_px_b: eb,
                                close_reason: "imbalance_reconcile",
                                now: ts,
                                pre_live_a: None,
                                pre_live_b: None,
                            },
                            closed_leg,
                        );
                    }
                } else if allow_orphan_roundtrip && exit_px > 0.0 {
                    crate::strategy::round_tracker::record_orphan_roundtrip(
                        deps,
                        inst,
                        &crate::strategy::round_tracker::OrphanRoundtripInput {
                            symbol,
                            exchange_a: &inst.leg_a.exchange_id,
                            exchange_b: &inst.leg_b.exchange_id,
                            leg_exchange: &heavy_leg.exchange_id,
                            leg_account_id: Some(&heavy_leg.account_id),
                            opened_long: heavy_net > 0.0,
                            qty: filled,
                            entry_px: heavy_entry.unwrap_or(heavy_px),
                            exit_px,
                            opened_at,
                            closed_at,
                            allow_real_fee_lookup: false,
                            entry_fee_rate_override: None,
                            exit_fee_rate_override: None,
                            close_reason: "imbalance_reconcile",
                        },
                    );
                }
            };
            match step1_res {
                Ok(info) => {
                    clear_dust_exempt(deps, &inst.id);
                    wake_both();
                    let fill_px = positive_fill_px(&info);
                    let filled = if info.filled_quantity.is_finite() { info.filled_quantity.max(0.0) } else { 0.0 };
                    record_imbalance_heavy_fill(filled, fill_px, info.updated_at);
                    let signed_delta = if heavy_net > 0.0 { -filled } else { filled };
                    let (pa, pb, pxa, pxb) = if a_heavier {
                        (net_a + signed_delta, net_b, fill_px, None)
                    } else {
                        (net_a, net_b + signed_delta, None, fill_px)
                    };
                    rlog("warn", format!("[敞口补平] 策略 {} {context_tag}双腿不等量（A={}, B={}），已按差额补平 {} 数量 {}，策略保持运行", inst.display_tag(), fmt(net_a), fmt(net_b), heavy_leg.symbol, fmt(excess)));
                    AnomalyRescueOutcome::recovered(true, pa, pb, pxa, pxb)
                }
                Err(err) if err.message == "sub_step_imbalance" || err.min_notional_rejected => {
                    let partial_heavy = if err.filled_qty.is_finite() { err.filled_qty.max(0.0) } else { 0.0 };
                    let rem_excess = if partial_heavy > 0.0 {
                        err.remaining_qty.max(0.0)
                    } else {
                        excess
                    };
                    let heavy_delta = if heavy_net > 0.0 { -partial_heavy } else { partial_heavy };
                    let (mid_a, mid_b) = if a_heavier {
                        (net_a + heavy_delta, net_b)
                    } else {
                        (net_a, net_b + heavy_delta)
                    };
                    let heavy_fill_px = (partial_heavy > 0.0).then_some(err.average_fill_price).flatten();
                    if partial_heavy > 0.0 {
                        record_imbalance_heavy_fill(partial_heavy, heavy_fill_px, now_ms());
                    }
                    if crate::core::precision::is_order_flat(rem_excess, effective_step(heavy_step, lighter_step)) {
                        wake_both();
                        let (pxa, pxb) = if a_heavier { (heavy_fill_px, None) } else { (None, heavy_fill_px) };
                        return AnomalyRescueOutcome::recovered(partial_heavy > 0.0, mid_a, mid_b, pxa, pxb);
                    }
                    let (filled, fill_px, retry_next) = try_top_up_or_exempt(
                        deps,
                        inst,
                        &TopUpExemptCtx {
                            heavy_leg,
                            lighter_leg,
                            lighter_side: side_for_qty(lighter_net),
                            excess: rem_excess,
                            lighter_px,
                            lighter_lev,
                            step: lighter_step,
                            origin: &origin,
                            slip_bps: policy.base_slippage_bps,
                        },
                    )
                    .await;
                    if filled > 0.0 || partial_heavy > 0.0 {
                        wake_both();
                    }
                    let signed_delta = if lighter_net > 0.0 { filled } else { -filled };
                    let (pa, pb, pxa, pxb) = if a_heavier {
                        (mid_a, mid_b + signed_delta, heavy_fill_px, fill_px)
                    } else {
                        (mid_a + signed_delta, mid_b, fill_px, heavy_fill_px)
                    };
                    AnomalyRescueOutcome {
                        triggered_rescue: partial_heavy > 0.0 || filled > 0.0,
                        block_tick: retry_next,
                        recovered: !retry_next,
                        ..AnomalyRescueOutcome::recovered(partial_heavy > 0.0, pa, pb, pxa, pxb)
                    }
                }
                Err(err) => {
                    wake_both();
                    rlog("error", format!("[敞口补平] 策略 {} {context_tag}双腿不等量（A={}, B={}）差额 {} 本次补平失败：{}，下轮持续重试", inst.display_tag(), fmt(net_a), fmt(net_b), fmt(excess), err.message));
                    AnomalyRescueOutcome::failed(true, net_a, net_b)
                }
            }
        }
        ExposureAnomaly::SameDirection => {
            struct SameDirLeg<'a> {
                leg: &'a LegRef,
                net: f64,
                mark: f64,
                step: f64,
                lev: f64,
            }
            async fn close_same_dir_leg(
                deps: &RunnerDeps,
                inst_id: &str,
                target: SameDirLeg<'_>,
                origin: &str,
                slip_bps: f64,
            ) -> Result<crate::core::types::OrderInfo, (String, Option<f64>)> {
                let side = side_for_qty(target.net);
                let qty = target.net.abs();
                if is_bump_tried(
                    deps,
                    inst_id,
                    &target.leg.account_id,
                    &target.leg.symbol,
                    qty,
                    target.step,
                ) {
                    return Err(("bump_already_tried".to_string(), None));
                }
                match rescue_orphan_with_base_detailed(&deps.exec, target.leg, side, qty, target.mark, origin, slip_bps).await {
                    Ok(info) => Ok(info),
                    Err(err)
                        if err.min_notional_rejected
                            || execution::is_min_notional_rejection(&err.message) =>
                    {
                        let has_partial = err.filled_qty.is_finite() && err.filled_qty > 0.0;
                        let rem_qty = if has_partial {
                            if err.remaining_qty.is_finite() {
                                err.remaining_qty.max(0.0)
                            } else {
                                (qty - err.filled_qty).max(0.0)
                            }
                        } else {
                            qty
                        };
                        let partial_rem_signed = if has_partial {
                            Some(rem_qty.copysign(target.net))
                        } else {
                            None
                        };
                        if crate::core::precision::is_order_flat(rem_qty, target.step) {
                            if has_partial {
                                let now = crate::core::util::now_ms();
                                return Ok(crate::core::types::OrderInfo {
                                    order_id: String::new(),
                                    client_order_id: err.close_cloids.last().cloned().unwrap_or_default(),
                                    exchange_id: target.leg.exchange_id.clone(),
                                    account_id: target.leg.account_id.clone(),
                                    symbol: target.leg.symbol.clone(),
                                    side: (if side == "buy" { "sell" } else { "buy" }).to_string(),
                                    order_type: "market".to_string(),
                                    quantity: qty,
                                    price: Some(target.mark),
                                    trigger_px: None,
                                    tpsl: None,
                                    status: crate::core::types::OrderStatus::Filled,
                                    filled_quantity: err.filled_qty,
                                    remaining_quantity: 0.0,
                                    average_fill_price: err.average_fill_price,
                                    error: None,
                                    origin: origin.to_string(),
                                    created_at: now,
                                    updated_at: now,
                                    reduce_only: true,
                                    is_position_tpsl: false,
                                });
                            }
                            return Err((err.message, None));
                        }
                        if mark_bump_tried(
                            deps,
                            inst_id,
                            &target.leg.account_id,
                            &target.leg.symbol,
                            rem_qty,
                            target.step,
                        ) {
                            execution::bump_and_flatten_leg(
                                &deps.exec,
                                &execution::TopUpLegParams {
                                    account_id: &target.leg.account_id,
                                    exchange_id: &target.leg.exchange_id,
                                    symbol: &target.leg.symbol,
                                    side,
                                    qty: rem_qty,
                                    fallback_px: target.mark,
                                    leverage: target.lev,
                                    origin,
                                    slippage_bps: slip_bps,
                                },
                            )
                            .await
                            .map(|info| {
                                merge_same_dir_bump_success_info(
                                    err.filled_qty,
                                    rem_qty,
                                    info,
                                    target.step,
                                )
                            })
                            .map_err(|bump_err| {
                                let msg = if has_partial {
                                    format!(
                                        "bump_failed:已部分平仓 {:.6}，剩余 {:.6} 补仓失败：{bump_err}",
                                        err.filled_qty, rem_qty
                                    )
                                } else {
                                    format!("bump_failed:{bump_err}")
                                };
                                (msg, partial_rem_signed)
                            })
                        } else {
                            Err(("bump_already_tried".to_string(), partial_rem_signed))
                        }
                    }
                    Err(err) => {
                        let partial_rem_signed = if err.filled_qty.is_finite() && err.filled_qty > 0.0 {
                            let rem_qty = if err.remaining_qty.is_finite() {
                                err.remaining_qty.max(0.0)
                            } else {
                                (qty - err.filled_qty).max(0.0)
                            };
                            Some(rem_qty.copysign(target.net))
                        } else {
                            None
                        };
                        Err((err.message, partial_rem_signed))
                    }
                }
            }
            let (ra, rb) = tokio::join!(
                close_same_dir_leg(deps, &inst.id, SameDirLeg { leg: leg_a, net: net_a, mark: mark_a, step: step_a, lev: policy.leverage_a }, &origin, policy.base_slippage_bps),
                close_same_dir_leg(deps, &inst.id, SameDirLeg { leg: leg_b, net: net_b, mark: mark_b, step: step_b, lev: policy.leverage_b }, &origin, policy.base_slippage_bps),
            );
            wake_both();
            let residual_signed = |net: f64, info: &crate::core::types::OrderInfo, step: f64| -> f64 {
                use rust_decimal::prelude::ToPrimitive;
                use rust_decimal::Decimal;
                let filled = if info.filled_quantity.is_finite() && info.filled_quantity > 0.0 {
                    info.filled_quantity.min(net.abs())
                } else {
                    0.0
                };
                let rem_dec = (crate::core::precision::to_decimal(net.abs())
                    - crate::core::precision::to_decimal(filled))
                .max(Decimal::ZERO);
                let rem = rem_dec.to_f64().unwrap_or(0.0);
                if crate::core::precision::is_order_flat(rem, step) {
                    0.0
                } else {
                    rem.copysign(net)
                }
            };
            match (&ra, &rb) {
                (Ok(ia), Ok(ib)) => {
                    let rem_a = residual_signed(net_a, ia, step_a);
                    let rem_b = residual_signed(net_b, ib, step_b);
                    let fully_flat = rem_a == 0.0 && rem_b == 0.0;
                    if fully_flat {
                        if let Some(ts) = record_close_now {
                            let ea = positive_fill_px(ia).unwrap_or(mark_a);
                            let eb = positive_fill_px(ib).unwrap_or(mark_b);
                            crate::strategy::round_tracker::record_round_close_same_direction(
                                deps, inst, &round_close_input(ea, eb, ts),
                            );
                        } else if allow_orphan_roundtrip {
                            let symbol = inst
                                .active_symbol
                                .as_deref()
                                .filter(|s| !s.trim().is_empty())
                                .unwrap_or(&inst.leg_a.symbol);
                            for (leg, net_qty, info, entry_opt, fallback_px) in [
                                (&inst.leg_a, net_a, ia, entry_a, mark_a),
                                (&inst.leg_b, net_b, ib, entry_b, mark_b),
                            ] {
                                if let Some(px) = positive_fill_px(info) {
                                    let qty = if info.filled_quantity.is_finite() && info.filled_quantity > 0.0 {
                                        info.filled_quantity.min(net_qty.abs())
                                    } else {
                                        net_qty.abs()
                                    };
                                    let closed_at = if info.updated_at > 0 { info.updated_at } else { now_ms() };
                                    let opened_at = opened_at_override
                                        .or_else(|| (info.created_at > 0).then_some(info.created_at))
                                        .unwrap_or(closed_at);
                                    let allow_real_fee_lookup = opened_at_override.is_some();
                                    crate::strategy::round_tracker::record_orphan_roundtrip(
                                        deps,
                                        inst,
                                        &crate::strategy::round_tracker::OrphanRoundtripInput {
                                            symbol,
                                            exchange_a: &inst.leg_a.exchange_id,
                                            exchange_b: &inst.leg_b.exchange_id,
                                            leg_exchange: &leg.exchange_id,
                                            leg_account_id: Some(&leg.account_id),
                                            opened_long: net_qty > 0.0,
                                            qty,
                                            entry_px: entry_opt.unwrap_or(fallback_px),
                                            exit_px: px,
                                            opened_at,
                                            closed_at,
                                            allow_real_fee_lookup,
                                            entry_fee_rate_override: None,
                                            exit_fee_rate_override: None,
                                            close_reason: "orphan_flatten",
                                        },
                                    );
                                }
                            }
                        }
                        rlog("warn", format!("[敞口补平] 策略 {} {context_tag}同向双边敞口（A={}, B={}），已双腿平仓，策略保持运行", inst.display_tag(), fmt(net_a), fmt(net_b)));
                        AnomalyRescueOutcome::recovered(false, 0.0, 0.0, positive_fill_px(ia), positive_fill_px(ib))
                    } else {
                        if let Some(ts) = record_close_now {
                            if rem_a == 0.0 && rem_b != 0.0 {
                                let ea = positive_fill_px(ia).unwrap_or(mark_a);
                                crate::strategy::round_tracker::record_round_close_leg(
                                    deps,
                                    inst,
                                    &round_close_input(ea, 0.0, ts),
                                    crate::strategy::round_tracker::ClosedLeg::LegA,
                                );
                            } else if rem_b == 0.0 && rem_a != 0.0 {
                                let eb = positive_fill_px(ib).unwrap_or(mark_b);
                                crate::strategy::round_tracker::record_round_close_leg(
                                    deps,
                                    inst,
                                    &round_close_input(0.0, eb, ts),
                                    crate::strategy::round_tracker::ClosedLeg::LegB,
                                );
                            }
                        }
                        rlog("warn", format!("[敞口补平] 策略 {} {context_tag}同向双边敞口部分平仓（剩余 A={}, B={}），下轮继续补平", inst.display_tag(), fmt(rem_a), fmt(rem_b)));
                        AnomalyRescueOutcome {
                            block_tick: true,
                            recovered: false,
                            ..AnomalyRescueOutcome::recovered(false, rem_a, rem_b, positive_fill_px(ia), positive_fill_px(ib))
                        }
                    }
                }
                _ => {
                    let rem_a = match &ra {
                        Ok(ia) => residual_signed(net_a, ia, step_a),
                        Err((_, Some(rem))) => *rem,
                        Err((_, None)) => net_a,
                    };
                    let rem_b = match &rb {
                        Ok(ib) => residual_signed(net_b, ib, step_b),
                        Err((_, Some(rem))) => *rem,
                        Err((_, None)) => net_b,
                    };
                    let px_a = ra.as_ref().ok().and_then(positive_fill_px);
                    let px_b = rb.as_ref().ok().and_then(positive_fill_px);
                    if let Some(ts) = record_close_now {
                        if rem_a == 0.0 && rem_b == 0.0 {
                            crate::strategy::round_tracker::record_round_close_same_direction(
                                deps,
                                inst,
                                &round_close_input(px_a.unwrap_or(mark_a), px_b.unwrap_or(mark_b), ts),
                            );
                        } else if rem_a == 0.0 && rem_b != 0.0 {
                            crate::strategy::round_tracker::record_round_close_leg(
                                deps,
                                inst,
                                &round_close_input(px_a.unwrap_or(mark_a), 0.0, ts),
                                crate::strategy::round_tracker::ClosedLeg::LegA,
                            );
                        } else if rem_b == 0.0 && rem_a != 0.0 {
                            crate::strategy::round_tracker::record_round_close_leg(
                                deps,
                                inst,
                                &round_close_input(0.0, px_b.unwrap_or(mark_b), ts),
                                crate::strategy::round_tracker::ClosedLeg::LegB,
                            );
                        }
                    }
                    let ea = ra.as_ref().err().map(|(s, _)| s.as_str()).unwrap_or("已平");
                    let eb = rb.as_ref().err().map(|(s, _)| s.as_str()).unwrap_or("已平");
                    if ea.starts_with("bump_failed:") || eb.starts_with("bump_failed:") {
                        let detail = format!(
                            "A={}, B={}",
                            ea.trim_start_matches("bump_failed:"),
                            eb.trim_start_matches("bump_failed:")
                        );
                        pause_on_bump_failure(deps, inst, rem_a, rem_b, &detail);
                    }
                    let all_waiting_manual = (ea == "已平" || ea == "bump_already_tried")
                        && (eb == "已平" || eb == "bump_already_tried");
                    if !all_waiting_manual {
                        rlog("error", format!("[敞口补平] 策略 {} {context_tag}同向双边敞口（A={}, B={}）本次平仓未完全成功（A={ea}, B={eb}；剩余 A={}, B={}），下轮持续自动重试", inst.display_tag(), fmt(net_a), fmt(net_b), fmt(rem_a), fmt(rem_b)));
                    }
                    AnomalyRescueOutcome {
                        px_a,
                        px_b,
                        ..AnomalyRescueOutcome::failed(true, rem_a, rem_b)
                    }
                }
            }
        }
    }
}

/// Merge a prior partial fill (`prior_filled`) with the `OrderInfo` returned by
/// `bump_and_flatten_leg(qty: rem_qty)` so downstream `residual_signed` sees the
/// total original position closed instead of only the bump-flatten leg's fill.
pub(crate) fn merge_same_dir_bump_success_info(
    prior_filled: f64,
    rem_qty: f64,
    mut info: crate::core::types::OrderInfo,
    step: f64,
) -> crate::core::types::OrderInfo {
    if prior_filled.is_finite() && prior_filled > 0.0 && rem_qty.is_finite() && rem_qty >= 0.0 {
        let rem_left = if info.remaining_quantity.is_finite() {
            let r = info.remaining_quantity.max(0.0);
            if crate::core::precision::is_order_flat(r, step) {
                0.0
            } else {
                r.min(rem_qty)
            }
        } else {
            0.0
        };
        info.filled_quantity = prior_filled + (rem_qty - rem_left).max(0.0);
        info.remaining_quantity = rem_left;
    }
    info
}

/// Built-in holding-period 敞口补平: detects a naked single leg, imbalanced
/// opposite legs, or same-direction double exposure on an enabled strategy,
/// confirms via dual-leg authoritative REST after 500ms, executes the 5-step
/// dust closure, and NEVER disables the strategy.
pub async fn check_holding_orphan(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    leg_a: &LegRef,
    leg_b: &LegRef,
    policy: RescuePolicy,
) -> bool {
    check_holding_orphan_with_policy(
        deps,
        inst,
        leg_a,
        leg_b,
        ORPHAN_CONFIRM_DELAY_MS,
        policy,
        false,
    )
    .await
}

#[cfg(test)]
pub(crate) async fn check_holding_orphan_with_delay(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    leg_a: &LegRef,
    leg_b: &LegRef,
    confirm_delay_ms: u64,
    policy: RescuePolicy,
) -> bool {
    check_holding_orphan_with_policy(
        deps,
        inst,
        leg_a,
        leg_b,
        confirm_delay_ms,
        policy,
        false,
    )
    .await
}

pub(crate) async fn check_holding_orphan_with_policy(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    leg_a: &LegRef,
    leg_b: &LegRef,
    confirm_delay_ms: u64,
    policy: RescuePolicy,
    bypass_grace: bool,
) -> bool {
    if inst.record_only || leg_a.symbol.is_empty() || leg_b.symbol.is_empty() {
        return false;
    }
    let now = now_ms();
    let (Some(live_a), Some(live_b)) = (
        live_of(&deps.exec, &leg_a.account_id),
        live_of(&deps.exec, &leg_b.account_id),
    ) else {
        return false;
    };
    let reconcile = deps.exec.sync.reconcile_state();
    let strat_origin = format!("strategy:{}", inst.id);
    let live_ready = |la: &crate::core::types::AccountLive, lb: &crate::core::types::AccountLive, ts: i64| {
        la.status == "connected" && lb.status == "connected"
            && !la.degraded && !lb.degraded && la.ts > 0 && lb.ts > 0
            && !has_inflight_order(&deps.exec, &inst.id)
            && fresh_unresolved(&deps.exec, &inst.id, ts).is_none()
            && !deps.exec.orders.has_any_unresolved_for_origin(&strat_origin)
            && (bypass_grace
                || (!reconcile.in_grace(&leg_a.account_id) && !reconcile.in_grace(&leg_b.account_id))
                || (reconcile.has_ws_position_after_last_fill(&leg_a.account_id)
                    && reconcile.has_ws_position_after_last_fill(&leg_b.account_id)))
    };
    if !live_ready(&live_a, &live_b, now) {
        return false;
    }

    let step_a = spec_for(&deps.exec, leg_a).map(|s| s.step_size).unwrap_or(0.0);
    let step_b = spec_for(&deps.exec, leg_b).map(|s| s.step_size).unwrap_or(0.0);

    let net_a = net_qty(&live_a, &leg_a.symbol);
    let net_b = net_qty(&live_b, &leg_b.symbol);
    let Some(anomaly1) = detect_anomaly(net_a, step_a, net_b, step_b) else {
        if is_order_flat(net_a, step_a) && is_order_flat(net_b, step_b) {
            clear_dust_state(deps, &inst.id);
        }
        return false;
    };
    // Pre-REST fast path: skip the 500ms sleep and dual-leg REST fetch when
    // the local imbalance is already exempted (Step 3) or a naked dust leg
    // already exhausted its single-shot Step 5 bump attempt.
    match anomaly1 {
        ExposureAnomaly::Imbalanced { a_heavier } => {
            let excess1 = exact_excess(net_a, net_b);
            let heavy_sym = if a_heavier {
                &leg_a.symbol
            } else {
                &leg_b.symbol
            };
            let exempt_step = if a_heavier {
                effective_step(step_a, step_b)
            } else {
                effective_step(step_b, step_a)
            };
            if is_dust_exempt(deps, &inst.id, heavy_sym, excess1, exempt_step) {
                return false;
            }
        }
        ExposureAnomaly::AZeroBOpen | ExposureAnomaly::BZeroAOpen => {
            let (leg, net) = if anomaly1 == ExposureAnomaly::AZeroBOpen {
                (leg_b, net_b)
            } else {
                (leg_a, net_a)
            };
            let step = spec_for(&deps.exec, leg).map(|s| s.step_size).unwrap_or(0.0);
            if is_bump_tried(deps, &inst.id, &leg.account_id, &leg.symbol, net.abs(), step) {
                return true;
            }
        }
        ExposureAnomaly::SameDirection => {
            let step_a_spec = spec_for(&deps.exec, leg_a).map(|s| s.step_size).unwrap_or(step_a);
            let step_b_spec = spec_for(&deps.exec, leg_b).map(|s| s.step_size).unwrap_or(step_b);
            let a_done = crate::core::precision::is_order_flat(net_a.abs(), step_a_spec)
                || is_bump_tried(deps, &inst.id, &leg_a.account_id, &leg_a.symbol, net_a.abs(), step_a_spec);
            let b_done = crate::core::precision::is_order_flat(net_b.abs(), step_b_spec)
                || is_bump_tried(deps, &inst.id, &leg_b.account_id, &leg_b.symbol, net_b.abs(), step_b_spec);
            if a_done && b_done {
                return true;
            }
        }
    }

    // Authoritative two-step confirmation (严禁仅凭本地 WS 内存误平):
    // 1) Wait `confirm_delay_ms` for any in-flight exchange settlement to land.
    // 2) Concurrently query BOTH venues' REST API (`fetch_positions_rest`) with
    //    a 5s timeout. Any REST error/timeout is treated as `NaN` -> ABORT.
    // 3) Compute `(net_a2, net_b2)` from exchange REST responses (falling back
    //    to `live_map` only for unit-test stubs returning `Ok(None)`).
    // 4) If REST confirms anomaly, flatten ALL REST-confirmed non-zero legs and
    //    NEVER disable the strategy: on success keep running; on failure block
    //    new opens for this tick (`return true`) and keep retrying on next ticks
    //    until REST confirms both legs are flat.
    if confirm_delay_ms > 0 {
        let cancel_flag = deps.get_or_create_cancel_flag(&inst.id);
        let mut remaining = confirm_delay_ms;
        while remaining > 0 {
            if cancel_flag.load(std::sync::atomic::Ordering::Relaxed) {
                return false;
            }
            let step_ms = remaining.min(50);
            tokio::time::sleep(Duration::from_millis(step_ms)).await;
            remaining = remaining.saturating_sub(step_ms);
        }
        if cancel_flag.load(std::sync::atomic::Ordering::Relaxed) {
            return false;
        }
    }

    let (Some(adapter_a), Some(adapter_b)) = (
        deps.exec.sync.adapter(&leg_a.account_id),
        deps.exec.sync.adapter(&leg_b.account_id),
    ) else {
        return false;
    };
    let (rest_pos_a, rest_pos_b, fetched_at) =
        match crate::reconcile::fetch_pair_positions_authoritative_opt(&adapter_a, &adapter_b).await
        {
            Ok(pair) => pair,
            Err(reason) => {
                deps.exec.bus.log(
                    "warn",
                    "策略",
                    format!(
                        "[敞口补平] 策略 {} 本地异常（A={}, B={}），{reason}，暂中止平仓防误判并阻断新开仓",
                        inst.display_tag(),
                        crate::core::util::fmt_num(net_a),
                        crate::core::util::fmt_num(net_b)
                    ),
                );
                // H11: abort blind flatten (NaN-safe), but return `true` so the
                // runner blocks new opening orders until REST confirms clean state.
                return true;
            }
        };
    let ok_a = rest_pos_a
        .as_ref()
        .map(|pos_a| commit_authoritative_positions(&deps.exec, &leg_a.account_id, pos_a, fetched_at))
        .unwrap_or(true);
    let ok_b = rest_pos_b
        .as_ref()
        .map(|pos_b| commit_authoritative_positions(&deps.exec, &leg_b.account_id, pos_b, fetched_at))
        .unwrap_or(true);
    if !ok_a || !ok_b {
        deps.exec.bus.log(
            "info",
            "策略",
            format!(
                "[敞口补平] 策略 {} 拉仓期间收到更新的 WS 水位线（A={ok_a}, B={ok_b}），本轮跳过补平等待下一周期核对",
                inst.display_tag()
            ),
        );
        return true;
    }

    let now2 = now_ms();
    let (Some(live_a2), Some(live_b2)) = (
        live_of(&deps.exec, &leg_a.account_id),
        live_of(&deps.exec, &leg_b.account_id),
    ) else {
        return false;
    };
    if !live_ready(&live_a2, &live_b2, now2) {
        return false;
    }

    let net_a2 = rest_pos_a
        .as_deref()
        .map(|p| signed_net_from_slice(p, &leg_a.symbol))
        .unwrap_or_else(|| net_qty(&live_a2, &leg_a.symbol));
    let net_b2 = rest_pos_b
        .as_deref()
        .map(|p| signed_net_from_slice(p, &leg_b.symbol))
        .unwrap_or_else(|| net_qty(&live_b2, &leg_b.symbol));
    let Some(anomaly2) = detect_anomaly(net_a2, step_a, net_b2, step_b) else {
        if is_order_flat(net_a2, step_a) && is_order_flat(net_b2, step_b) {
            clear_dust_state(deps, &inst.id);
        }
        if rest_pos_a.is_some() || rest_pos_b.is_some() {
            deps.exec.bus.log(
                "warn",
                "策略",
                format!(
                    "[敞口补平] 策略 {} 本地缓存异常（A={}, B={}），交易所 REST 实查双边正常（A={}, B={}），已拦截误平并触发同步",
                    inst.display_tag(),
                    crate::core::util::fmt_num(net_a),
                    crate::core::util::fmt_num(net_b),
                    crate::core::util::fmt_num(net_a2),
                    crate::core::util::fmt_num(net_b2)
                ),
            );
            adapter_a.wake_sync();
            adapter_b.wake_sync();
        }
        return false;
    };

    let mark_a = fallback_px_for(&deps.exec, Some(&live_a2), &leg_a.exchange_id, &leg_a.symbol);
    let mark_b = fallback_px_for(&deps.exec, Some(&live_b2), &leg_b.exchange_id, &leg_b.symbol);
    let entry_a = rest_pos_a
        .as_deref()
        .and_then(|p| entry_px_from_positions(p, &leg_a.symbol))
        .or_else(|| entry_px_from_positions(&live_a2.positions, &leg_a.symbol));
    let entry_b = rest_pos_b
        .as_deref()
        .and_then(|p| entry_px_from_positions(p, &leg_b.symbol))
        .or_else(|| entry_px_from_positions(&live_b2.positions, &leg_b.symbol));
    let opened_at_override = deps
        .open_rounds
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&inst.id)
        .map(|r| r.opened_at);
    execute_anomaly_rescue(
        deps,
        inst,
        &AnomalyRescueCtx {
            leg_a,
            leg_b,
            adapter_a: &adapter_a,
            adapter_b: &adapter_b,
            anomaly: anomaly2,
            net_a: net_a2,
            net_b: net_b2,
            mark_a,
            mark_b,
            entry_a,
            entry_b,
            step_a,
            step_b,
            policy,
            record_close_now: Some(now2),
            allow_orphan_roundtrip: true,
            opened_at_override,
            context_tag: "经交易所 REST 权威复核确认",
        },
    )
    .await
    .block_tick
}


#[cfg(test)]
mod tests;

#[cfg(test)]
mod dust_tests {
    use super::*;

    #[test]
    fn detect_anomaly_treats_half_to_full_step_dust_as_none() {
        let step = 0.001;
        // [0.5*step, 1.0*step) dust cannot be reduced by a 1-step order and must not livelock rescue.
        assert_eq!(detect_anomaly(0.0007, step, 0.0, step), None);
        assert_eq!(detect_anomaly(0.0, step, -0.0007, step), None);
        assert_eq!(detect_anomaly(0.0007, step, 0.0008, step), None);
        assert_eq!(detect_anomaly(0.0007, step, -0.0009, step), None);
        // Exact >= 1.0*step remains actionable.
        assert_eq!(
            detect_anomaly(0.001, step, 0.0, step),
            Some(ExposureAnomaly::BZeroAOpen)
        );
        assert_eq!(
            detect_anomaly(0.0, step, -0.001, step),
            Some(ExposureAnomaly::AZeroBOpen)
        );
    }

    #[test]
    fn dust_bump_tried_short_circuits_by_qty_without_min_notional() {
        let root = std::env::temp_dir()
            .join(format!("deun_dust_bump_qty_test_{}", uuid::Uuid::new_v4()));
        let data_dir = root.join("data");
        let paths = crate::portable::PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root,
            data_dir,
        };
        let db = std::sync::Arc::new(crate::data_engine::DataEngine::open(paths).unwrap());
        let bus = crate::bus::EventBus::new(64);
        let sync = std::sync::Arc::new(crate::market::sync::SyncManager::new());
        let catalog = std::sync::Arc::new(crate::market::catalog::MarketCatalog::new(bus.clone()));
        let streams = std::sync::Arc::new(crate::data_engine::realtime::RealtimeEngine::new(
            bus.clone(),
            catalog.clone(),
            Some(sync.clone()),
        ));
        let exec = crate::execution::ExecDeps {
            orders: std::sync::Arc::new(crate::store::orders::OrderStore::new()),
            sync,
            streams,
            catalog,
            bus,
        };
        let deps = RunnerDeps::new(exec, db, std::sync::Arc::new(std::sync::Mutex::new(Default::default())));
        let step = 0.001;
        // First mark records (inst_id, account_id, symbol) -> tried_qty_abs.
        assert!(mark_bump_tried(&deps, "s1", "acc-a", "BTC", 0.01, step));
        // Same or smaller qty (within 0.5 * step tolerance) short-circuits unconditionally.
        assert!(is_bump_tried(&deps, "s1", "acc-a", "BTC", 0.01, step));
        assert!(is_bump_tried(&deps, "s1", "acc-a", "BTC", 0.0104, step));
        assert!(is_bump_tried(&deps, "s1", "acc-a", "BTC", 0.005, step));
        // Different account is independent (SameDirection multi-leg safety).
        assert!(!is_bump_tried(&deps, "s1", "acc-b", "BTC", 0.01, step));
        // Duplicate mark for <= tried_qty returns false.
        assert!(!mark_bump_tried(&deps, "s1", "acc-a", "BTC", 0.01, step));
        // Materially larger qty (> tried_qty + 0.5 * step) is NOT suppressed.
        assert!(!is_bump_tried(&deps, "s1", "acc-a", "BTC", 0.02, step));
        assert!(!is_bump_tried(&deps, "s1", "acc-a", "ETH", 0.01, step));
    }

    #[test]
    fn dust_exempt_and_bump_tried_match_case_insensitively() {
        let root = std::env::temp_dir()
            .join(format!("deun_dust_case_test_{}", uuid::Uuid::new_v4()));
        let data_dir = root.join("data");
        let paths = crate::portable::PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root,
            data_dir,
        };
        let db = std::sync::Arc::new(crate::data_engine::DataEngine::open(paths).unwrap());
        let bus = crate::bus::EventBus::new(64);
        let sync = std::sync::Arc::new(crate::market::sync::SyncManager::new());
        let catalog = std::sync::Arc::new(crate::market::catalog::MarketCatalog::new(bus.clone()));
        let streams = std::sync::Arc::new(crate::data_engine::realtime::RealtimeEngine::new(
            bus.clone(),
            catalog.clone(),
            Some(sync.clone()),
        ));
        let exec = crate::execution::ExecDeps {
            orders: std::sync::Arc::new(crate::store::orders::OrderStore::new()),
            sync,
            streams,
            catalog,
            bus,
        };
        let deps = RunnerDeps::new(exec, db, std::sync::Arc::new(std::sync::Mutex::new(Default::default())));
        let step = 0.001;
        record_dust_exempt(&deps, "s-case", "BTC-USD", 0.005);
        assert!(is_dust_exempt(&deps, "s-case", "btc-usd", 0.005, step));
        assert!(is_dust_exempt(&deps, "s-case", "Btc-Usd", 0.005, step));
        assert!(!is_dust_exempt(&deps, "s-case", "eth-usd", 0.005, step));

        assert!(mark_bump_tried(&deps, "s-case", "acc-a", "SOL-PERP", 0.01, step));
        assert!(is_bump_tried(&deps, "s-case", "acc-a", "sol-perp", 0.01, step));
        assert!(is_bump_tried(&deps, "s-case", "acc-a", "Sol-Perp", 0.0104, step));
        assert!(!is_bump_tried(&deps, "s-case", "acc-a", "eth-perp", 0.01, step));
    }
}
