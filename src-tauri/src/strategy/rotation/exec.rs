//! Live async runner tick for `费率对冲轮换` (`kind = "rotation"`).
//!
//! Invoked by `strategy/runtime/mod.rs` for every enabled `kind == "rotation"` instance.
//! Reads live catalog/books/positions/account fees, feeds `state_machine::step`, executes
//! emitted commands via `maker.rs` & `crate::execution`, ensures `L_safe` leverage,
//! runs Rebase & exit timing gates, syncs protective TP/SL via `protect.rs`, and persists
//! `RotationState` to SQLite (`store.rs`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::core::book::basis_bps;
use crate::core::util::{lock_recover, now_ms};
use crate::execution::{self, PlaceIntent};
use crate::strategy::funding::{
    resolve_maker_role_with_caps, DirectionChoice,
    FundingLegInput, MakerFeeRole,
};
use crate::strategy::guard::{fresh_unresolved, has_inflight_order};
use crate::strategy::pool::effective_margin_key;
use crate::strategy::rotation::accounting::{
    finalize_and_record_rotation_close, CloseSource, RotationCloseRecordInput,
};
use crate::strategy::rotation::corridor::{
    can_safely_rebase, compute_corridor_plan_with_config, cross_corridor_fraction_with_buffer,
    is_close_corridor_breached, tighten_corridor_with_native_liq, CorridorConfig, CorridorPlan,
    LegMarginSpec, AUTO_MONITOR_CLOSE_FRACTION,
};
use crate::strategy::rotation::maker::{
    execute_two_leg_with_cancel, LegExecSpec, MakerStopReason, OrphanRollbackInfo, TwoLegExecCtx,
    TwoLegOutcome, ORPHAN_SLIPPAGE_STEPS,
};
use crate::strategy::rotation::params::RotationParams;
use crate::strategy::rotation::protect::{
    plan_protect_sync, ExistingProtectOrder, ProtectAction, ProtectLegInput,
    PROTECT_TRIGGER_SLIPPAGE_BPS,
};
use crate::strategy::rotation::signal::{
    analyze_rotation_signals_with_pin, evaluate_single_rotation_symbol_from_catalog, RotationSignalCtx,
    RotationSignalRow, DEFAULT_AUTO_HOLD_MAX,
};
use crate::strategy::rotation::state_machine::{
    step, ClosePnlSource, ObservedLegs, RotationCommand, RotationEvent, RotationPhase,
    RotationState,
};
use crate::strategy::rotation::store::{
    load_rotation_basis_history, load_rotation_state, record_rotation_basis_minute,
    rotation_basis_pair_key, save_rotation_state,
};
use crate::strategy::rotation::timing::{BasisMidlineRing, FundingSpreadRing, TimingDecision};
use crate::strategy::round_tracker::{record_orphan_roundtrip, OrphanRoundtripInput};
use crate::strategy::runtime::RunnerDeps;
use crate::strategy::{self, StrategyInstance};

/// In-memory cache of rotation state + basis midline rings + last persisted snapshot per strategy ID.
/// Per-candidate `(symbol, direction) -> (wait_started_ms, last_seen_ms)` timing map.
pub(crate) type CandidateWaitMap = HashMap<(String, String), (i64, i64)>;

/// Consolidated per-strategy runtime state for rotation (collapses 9 Mutex maps into 1 slot).
#[derive(Default)]
pub(crate) struct RotationSlot {
    pub(crate) state: Option<RotationState>,
    pub(crate) rings: HashMap<String, BasisMidlineRing>,
    pub(crate) spread_rings: HashMap<String, FundingSpreadRing>,
    pub(crate) last_basis_persist_min: HashMap<String, i64>,
    pub(crate) last_funding_reconcile_bucket: Option<i64>,
    pub(crate) last_funding_reconcile_attempt_ms: Option<i64>,
    pub(crate) last_persisted: Option<(RotationState, bool)>,
    pub(crate) wait_started_by_candidate: CandidateWaitMap,
    pub(crate) last_non_flat_pnl: Option<(f64, f64)>,
    pub(crate) last_revert_ms: Option<i64>,
    pub(crate) last_cur_row: Option<super::signal::RotationSignalRow>,
    pub(crate) last_effective_elastic_tp_bps: Option<f64>,
    pub(crate) close_maker_adverse_count: u32,
    pub(crate) fee_drift_streak: u32,
    pub(crate) close_maker_started_ms: Option<i64>,
    pub(crate) protect_fail_streak: u8,
    pub(crate) protect_fail_symbol: Option<String>,
    pub(crate) last_monitor_log_ms: Option<i64>,
    pub(crate) adl_probe_fail_streak: u32,
    pub(crate) adl_probe_backoff_until_ms: Option<i64>,
    pub(crate) last_adl_warn_log_ms: Option<i64>,
    pub(crate) opening_cancel_wait_since_ms: Option<i64>,
}

/// Low-noise periodic monitor heartbeat interval for rotation `Idle` scans (`5 min`).
const ROTATION_MONITOR_LOG_INTERVAL_MS: i64 = 300_000;

/// Human-readable Chinese label explaining why a zero-fill Maker wait aborted.
pub(crate) fn maker_stop_reason_label(
    stop_reason: Option<crate::strategy::rotation::maker::MakerStopReason>,
) -> &'static str {
    use crate::strategy::rotation::maker::MakerStopReason;
    match stop_reason {
        Some(MakerStopReason::Timeout) => "挂单超时",
        Some(MakerStopReason::AdverseDrift) => "对端不利漂移 >6bps",
        Some(MakerStopReason::ToxicObi) => "盘口毒流失衡 >0.80",
        Some(MakerStopReason::CanceledByFlag) => "策略停用取消",
        Some(MakerStopReason::PostOnlyRejected) => "被交易所拒单/撤回",
        None => "执行中止",
    }
}

/// Exponential backoff (ms) before retrying an authoritative ADL position probe on REST failure:
/// `3_000 -> 6_000 -> 12_000 -> 24_000 -> 30_000` (cap).
pub(crate) fn adl_probe_backoff_ms(fail_streak: u32) -> i64 {
    let exp = fail_streak.saturating_sub(1).min(4);
    (3_000_i64.saturating_mul(1_i64 << exp)).min(30_000_i64)
}

/// Escalate a `Closing` cycle to dual-Taker IOC when total Maker wait exceeds
/// `max(3.0 * maker_timeout_sec, 120.0)` seconds OR `adverse_count >= 4`.
pub(crate) fn should_escalate_close_to_ioc(
    started_ms: i64,
    now_ms: i64,
    maker_timeout_sec: f64,
    adverse_count: u32,
) -> bool {
    if adverse_count >= 4 {
        return true;
    }
    let hard_deadline_ms = ((maker_timeout_sec * 3.0).max(120.0) * 1000.0) as i64;
    now_ms.saturating_sub(started_ms) >= hard_deadline_ms
}

pub(crate) fn reset_close_maker_state(slot: &mut RotationSlot) {
    slot.close_maker_adverse_count = 0;
    slot.close_maker_started_ms = None;
}

fn maybe_record_orphan_rollback(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    symbol: &str,
    rollback: Option<&OrphanRollbackInfo>,
) {
    let Some(rb) = rollback else {
        return;
    };
    if !rb.qty.is_finite() || rb.qty <= 1e-12 {
        return;
    }
    record_orphan_roundtrip(
        deps,
        inst,
        &OrphanRoundtripInput {
            symbol,
            exchange_a: &inst.leg_a.exchange_id,
            exchange_b: &inst.leg_b.exchange_id,
            leg_exchange: &rb.leg_exchange,
            leg_account_id: (!rb.leg_account_id.is_empty()).then_some(rb.leg_account_id.as_str()),
            opened_long: rb.opened_long,
            qty: rb.qty,
            entry_px: rb.entry_px,
            exit_px: rb.exit_px,
            opened_at: rb.opened_at,
            closed_at: rb.closed_at,
            allow_real_fee_lookup: rb.allow_real_fee_lookup,
            entry_fee_rate_override: None,
            exit_fee_rate_override: None,
            close_reason: "orphan_flatten",
        },
    );
}

#[derive(Default)]
pub struct RotationRuntimeCache {
    pub(crate) slots: Mutex<HashMap<String, RotationSlot>>,
}

impl RotationRuntimeCache {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn get_state(&self, strategy_id: &str) -> Option<RotationState> {
        lock_recover(&self.slots)
            .get(strategy_id)
            .and_then(|s| s.state.clone())
    }

    pub fn set_state(&self, strategy_id: &str, state: RotationState) {
        lock_recover(&self.slots)
            .entry(strategy_id.to_string())
            .or_default()
            .state = Some(state);
    }

    pub fn has_state(&self, strategy_id: &str) -> bool {
        lock_recover(&self.slots)
            .get(strategy_id)
            .is_some_and(|s| s.state.is_some())
    }

    /// O(1) single-lock eviction of all cached runtime state for `strategy_id`.
    pub fn evict(&self, strategy_id: &str) {
        lock_recover(&self.slots).remove(strategy_id);
    }

    pub(crate) fn with_slot_mut<R>(
        &self,
        strategy_id: &str,
        f: impl FnOnce(&mut RotationSlot) -> R,
    ) -> R {
        let mut slots = lock_recover(&self.slots);
        let slot = slots.entry(strategy_id.to_string()).or_default();
        f(slot)
    }

    pub(crate) fn with_slot<R>(
        &self,
        strategy_id: &str,
        f: impl FnOnce(Option<&RotationSlot>) -> R,
    ) -> R {
        let slots = lock_recover(&self.slots);
        f(slots.get(strategy_id))
    }

    /// Read-only live idle status for a running rotation strategy candidate.
    /// Scoped strictly to `strategy_id` inside `self.slots` (zero cross-strategy leakage).
    pub fn idle_status_label(
        &self,
        strategy_id: &str,
        symbol: &str,
        direction: &str,
        now_ms: i64,
    ) -> Option<&'static str> {
        let slots = lock_recover(&self.slots);
        let slot = slots.get(strategy_id)?;
        if !slot
            .state
            .as_ref()
            .is_some_and(|s| s.phase == RotationPhase::Idle)
        {
            return None;
        }
        if slot
            .state
            .as_ref()
            .is_some_and(|s| s.is_symbol_cooled_down(symbol, now_ms))
        {
            return Some("标的冷却");
        }
        let ring_key = format!("{strategy_id}:{symbol}:{direction}");
        if slot
            .spread_rings
            .get(&ring_key)
            .is_some_and(|r| !r.is_warm_at(now_ms))
        {
            return Some("反尖峰预热");
        }
        if slot
            .wait_started_by_candidate
            .get(&(symbol.to_string(), direction.to_string()))
            .is_some_and(|(_, last_seen)| now_ms.saturating_sub(*last_seen) <= 60_000)
        {
            return Some("等基差择时");
        }
        None
    }
}

/// Convert `DataEngine::cached_account_fees` `(maker_pct, taker_pct)` into `(taker_frac, maker_frac)`.
pub(crate) fn account_fees_fraction(
    db: &crate::data_engine::DataEngine,
    account_id: &str,
) -> Option<(f64, f64)> {
    db.cached_account_fees(account_id)
        .map(|(maker_pct, taker_pct)| (taker_pct / 100.0, maker_pct / 100.0))
}

fn resolve_and_backfill_leg_symbols(
    catalog: &crate::market::catalog::MarketCatalog,
    state: &mut RotationState,
    inst: &StrategyInstance,
    base_symbol: &str,
) -> Result<(String, String), String> {
    crate::strategy::common::resolve_pair_leg_symbols(
        catalog,
        &mut state.leg_a_symbol,
        &mut state.leg_b_symbol,
        inst,
        base_symbol,
    )
}

fn rotation_bid_h_eval(best: &super::signal::RotationSignalRow) -> f64 {
    let h_eval_raw = if best.diffusion_horizon_hours.is_finite()
        && best.diffusion_horizon_hours > 0.0
    {
        best.diffusion_horizon_hours
            .min(crate::strategy::funding::ROTATION_H_REF_HOURS)
    } else {
        best.optimal_hold_hours
    };
    if h_eval_raw.is_finite() && h_eval_raw > 0.0 {
        h_eval_raw.clamp(
            crate::strategy::funding::MIN_SURVIVAL_HOLD_HOURS,
            crate::strategy::funding::ROTATION_H_REF_HOURS,
        )
    } else {
        4.0
    }
}

fn release_rotation_lease_if_confirmed_flat(deps: &RunnerDeps, inst: &StrategyInstance) {
    crate::strategy::common::try_release_lease_if_confirmed_flat(deps, inst);
}

fn clear_active_symbol_and_invalidate(deps: &RunnerDeps, inst: &StrategyInstance) {
    if let Err(e) = strategy::update_active_symbol(
        &deps.db,
        &inst.id,
        None,
        Some(String::new()),
        Some(String::new()),
    ) {
        tracing::error!(
            "[rotation] failed to clear active_symbol for {}: {e}",
            inst.id
        );
    }
    release_rotation_lease_if_confirmed_flat(deps, inst);
    crate::strategy::runtime::invalidate_strategy_cache(&deps.db);
}

/// Merge cached WS `(uPnL, fee)` with authoritative REST fallback `(uPnL, fee)`.
/// When `fallback_cached_pnl` is present, its uPnL wins over the potentially stale
/// WS snapshot while keeping the cached fee estimate when fallback fee is `None`.
/// Genuine `Some(0.0)` (zero-fee venues) and negative rebates (`Some(-0.05)`) are preserved.
fn resolve_cached_close_pnl(
    cached: Option<(f64, f64)>,
    fallback_cached_pnl: Option<(f64, Option<f64>)>,
) -> Option<(f64, Option<f64>)> {
    match (cached, fallback_cached_pnl) {
        (Some((_, c_fee)), Some((fb_u, fb_f))) => {
            let fee = fb_f
                .filter(|f| f.is_finite())
                .or_else(|| c_fee.is_finite().then_some(c_fee));
            Some((fb_u, fee))
        }
        (None, Some((fb_u, fb_f))) => Some((fb_u, fb_f.filter(|f| f.is_finite()))),
        (Some((c_u, c_f)), None) => Some((c_u, c_f.is_finite().then_some(c_f))),
        (None, None) => None,
    }
}

/// Append newly submitted `client_order_id`s matching exact `origin` (deduped)
/// into `dst` by comparing against a pre-submission snapshot.
fn collect_new_cloids_for_origin(
    orders: &crate::store::orders::OrderStore,
    pre_cloids: &std::collections::HashSet<String>,
    origin: &str,
    dst: &mut Vec<String>,
) {
    for cloid in orders.cloids_for_origin(origin, pre_cloids) {
        if !dst.iter().any(|existing| existing == &cloid) {
            dst.push(cloid);
        }
    }
}

/// Compute notional and one-way taker close fee for residual legs flattened during
/// `run_reconcile` after prior partial closes. Uses `max(qa, qb)` for notional and
/// sums each flattened leg's taker fee so imbalanced residual legs are never undercounted.
#[cfg(test)]
fn compute_residual_flatten_tranche(
    res_qa: f64,
    res_qb: f64,
    mark_px: f64,
    taker_fee_a: f64,
    taker_fee_b: f64,
) -> (f64, f64) {
    if !mark_px.is_finite() || mark_px <= 0.0 {
        return (0.0, 0.0);
    }
    let qa = if res_qa.is_finite() && res_qa > 0.0 {
        res_qa
    } else {
        0.0
    };
    let qb = if res_qb.is_finite() && res_qb > 0.0 {
        res_qb
    } else {
        0.0
    };
    let notional = (qa.max(qb) * mark_px).max(0.0);
    let fee_a = if taker_fee_a.is_finite() && taker_fee_a > 0.0 {
        qa * mark_px * taker_fee_a
    } else {
        0.0
    };
    let fee_b = if taker_fee_b.is_finite() && taker_fee_b > 0.0 {
        qb * mark_px * taker_fee_b
    } else {
        0.0
    };
    (notional, (fee_a + fee_b).max(0.0))
}

fn venue_post_only_caps(exchange_a: &str, exchange_b: &str) -> (bool, bool) {
    let a = crate::venues::by_id(exchange_a)
        .map(|v| {
            let c = v.capabilities();
            c.post_only_orders && c.fast_cancel
        })
        .unwrap_or(false);
    let b = crate::venues::by_id(exchange_b)
        .map(|v| {
            let c = v.capabilities();
            c.post_only_orders && c.fast_cancel
        })
        .unwrap_or(false);
    (a, b)
}

fn entry_leg_fee_rates_with_caps(
    fees_a: (f64, f64),
    fees_b: (f64, f64),
    caps: (bool, bool),
) -> (f64, f64) {
    let (taker_a, maker_a) = fees_a;
    let (taker_b, maker_b) = fees_b;
    let leg_a = FundingLegInput {
        rate_raw: None,
        next_rate_raw: None,
        interval_hours: None,
        taker_fee: taker_a,
        maker_fee: maker_a,
    };
    let leg_b = FundingLegInput {
        rate_raw: None,
        next_rate_raw: None,
        interval_hours: None,
        taker_fee: taker_b,
        maker_fee: maker_b,
    };
    match resolve_maker_role_with_caps(MakerFeeRole::AutoLowFee, &leg_a, &leg_b, caps.0, caps.1) {
        MakerFeeRole::LegA => (
            crate::strategy::funding::blended_maker_fee(maker_a, taker_a),
            taker_b,
        ),
        MakerFeeRole::LegB => (
            taker_a,
            crate::strategy::funding::blended_maker_fee(maker_b, taker_b),
        ),
        MakerFeeRole::None | MakerFeeRole::AutoLowFee => (taker_a, taker_b),
    }
}

#[cfg(test)]
fn entry_leg_fee_rates(fees_a: (f64, f64), fees_b: (f64, f64)) -> (f64, f64) {
    entry_leg_fee_rates_with_caps(fees_a, fees_b, (true, true))
}

/// Compute per-leg notional, round-trip (entry + taker exit) fee, and realized uPnL
/// for reconcile flatten fills. Each leg contributes half of paired notional
/// (`0.5 * (qa * px_a + qb * px_b)`) and its own proportional share of `upnl_a` / `upnl_b`,
/// guaranteeing exact conservation across multi-tick asynchronous reconciles without
/// cross-leg uPnL skew, notional inflation, or omitted entry fees.
struct ReconcileFillTrancheInput {
    filled_a: f64,
    filled_b: f64,
    pre_qa: f64,
    pre_qb: f64,
    px_a: f64,
    px_b: f64,
    upnl_a: f64,
    upnl_b: f64,
    fees_a: (f64, f64),
    fees_b: (f64, f64),
    caps: (bool, bool),
}

struct RotationCloseCtx<'a> {
    params: &'a RotationParams,
    fees_a: (f64, f64),
    fees_b: (f64, f64),
    base_sym: &'a str,
    sym_a: &'a str,
    sym_b: &'a str,
    prev_direction: Option<DirectionChoice>,
    prev_opened_at: Option<i64>,
    mark_px: f64,
    fallback_cached_pnl: Option<(f64, Option<f64>)>,
    reason: &'a str,
    urgent: bool,
    now: i64,
    cancel_open_orders: bool,
}

struct ClosedTrancheFundingCtx<'a> {
    params: &'a RotationParams,
    fees_a: (f64, f64),
    fees_b: (f64, f64),
    base_sym: &'a str,
    pre_close_notional_usd: f64,
    tranche_notional_usd: f64,
    tranche_fee_usd: f64,
    tranche_pnl_usd: f64,
    mark_px: f64,
    now: i64,
}

struct FinalFundingCtx<'a> {
    params: &'a RotationParams,
    fees_a: (f64, f64),
    fees_b: (f64, f64),
    base_sym: &'a str,
    notional_usd: f64,
    mark_px: f64,
    now: i64,
}

struct RunCloseCtx<'a> {
    params: &'a RotationParams,
    base_sym: &'a str,
    sym_a: &'a str,
    sym_b: &'a str,
    fees_a: (f64, f64),
    fees_b: (f64, f64),
    reason: &'a str,
    urgent: bool,
}

struct RunReconcileCtx<'a> {
    params: &'a RotationParams,
    sym_a: &'a str,
    sym_b: &'a str,
    reason: &'a str,
}

fn compute_reconcile_fill_tranche(input: &ReconcileFillTrancheInput) -> (f64, f64, f64) {
    let ReconcileFillTrancheInput {
        filled_a,
        filled_b,
        pre_qa,
        pre_qb,
        px_a,
        px_b,
        upnl_a,
        upnl_b,
        fees_a,
        fees_b,
        caps,
    } = *input;
    let pos_or_zero = |v: f64| if v.is_finite() && v > 0.0 { v } else { 0.0 };
    let fin_or_zero = |v: f64| if v.is_finite() { v } else { 0.0 };
    let (fa, fb, pa, pb) = (
        pos_or_zero(filled_a),
        pos_or_zero(filled_b),
        pos_or_zero(px_a),
        pos_or_zero(px_b),
    );
    let notional = (0.5 * (fa * pa + fb * pb)).max(0.0);
    let (entry_fee_a, entry_fee_b) = entry_leg_fee_rates_with_caps(fees_a, fees_b, caps);
    let fee_a = fa * pa * (fin_or_zero(entry_fee_a) + fin_or_zero(fees_a.0));
    let fee_b = fb * pb * (fin_or_zero(entry_fee_b) + fin_or_zero(fees_b.0));
    let share = |f: f64, pre: f64| {
        if pre.is_finite() && pre.abs() > 1e-12 {
            (f / pre.abs()).clamp(0.0, 1.0)
        } else {
            0.0
        }
    };
    let ua = fin_or_zero(upnl_a) * share(fa, pre_qa);
    let ub = fin_or_zero(upnl_b) * share(fb, pre_qb);
    (notional, fee_a + fee_b, ua + ub)
}

async fn complete_rotation_close(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    ctx: &RotationCloseCtx<'_>,
) {
    let RotationCloseCtx {
        params,
        fees_a,
        fees_b,
        base_sym,
        sym_a,
        sym_b,
        prev_direction,
        prev_opened_at,
        mark_px,
        fallback_cached_pnl,
        reason,
        urgent,
        now,
        cancel_open_orders,
    } = *ctx;
    let cached = cache.with_slot_mut(&inst.id, |s| s.last_non_flat_pnl.take());
    let cached_pnl = resolve_cached_close_pnl(cached, fallback_cached_pnl);
    let caps = venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id);
    let fallback_fee_bps =
        fallback_round_trip_fee_bps_with_caps(fees_a, fees_b, caps);
    let (final_notional, final_fee, final_upnl) =
        compute_flat_close_totals(state, cached_pnl, mark_px, fallback_fee_bps);
    let funding_notional = if !has_closed_tranches(state) {
        final_notional
    } else {
        let initial_notional = position_notional_usd(
            state.target_qty.unwrap_or(0.0),
            state.target_qty.unwrap_or(0.0),
            state.anchor_px.unwrap_or(mark_px),
        );
        (initial_notional - state.closed_tranche_notional_usd).max(0.0)
    };
    if funding_notional > 0.0 {
        accrue_final_funding_on_close_live(
            deps,
            inst,
            state,
            &FinalFundingCtx {
                params,
                fees_a,
                fees_b,
                base_sym,
                notional_usd: funding_notional,
                mark_px,
                now,
            },
        );
    }
    finalize_rotation_cycle_accounting(
        deps,
        cache,
        inst,
        state,
        FinalizeCycleAccountingCtx {
            base_sym,
            sym_a,
            sym_b,
            prev_direction,
            prev_opened_at,
            reason,
            urgent,
            notional_usd: final_notional,
            fee_usd: final_fee,
            realized_price_pnl_usd: final_upnl,
            now_ms: now,
            cancel_open_orders,
        },
    )
    .await;
    let net_close_pnl = final_upnl + state.accrued_funding_usd - final_fee;
    state.last_close_loss_exit = !net_close_pnl.is_finite() || net_close_pnl < 0.0;
}

struct FinalizeCycleAccountingCtx<'a> {
    base_sym: &'a str,
    sym_a: &'a str,
    sym_b: &'a str,
    prev_direction: Option<DirectionChoice>,
    prev_opened_at: Option<i64>,
    reason: &'a str,
    urgent: bool,
    notional_usd: f64,
    fee_usd: f64,
    realized_price_pnl_usd: f64,
    now_ms: i64,
    cancel_open_orders: bool,
}

/// W4: Query both legs' authoritative REST funding ledgers at cycle close.
/// When BOTH legs return `Ok`, returns `Some(sum_a + sum_b)` directly (including `0.0` when
/// no settlement occurred), preventing linear `accrued_funding_usd` from fabricating unsettled
/// funding PnL.
async fn query_exact_close_funding_usd(
    sync: &crate::market::sync::SyncManager,
    inst: &StrategyInstance,
    state: &mut RotationState,
    sym_a: &str,
    sym_b: &str,
) -> Option<f64> {
    let opened_at = state.opened_at_ms?;
    let (ad_a, ad_b) = (
        sync.adapter(&inst.leg_a.account_id)?,
        sync.adapter(&inst.leg_b.account_id)?,
    );
    let (res_a, res_b) = tokio::join!(
        ad_a.query_funding_payments(&inst.leg_a.account_id, sym_a, opened_at),
        ad_b.query_funding_payments(&inst.leg_b.account_id, sym_b, opened_at),
    );
    let (Ok(pa), Ok(pb)) = (res_a, res_b) else {
        return None;
    };
    if pa.is_empty() && pb.is_empty() {
        if let Some(prev) = state.ledger_funding_usd.filter(|v| v.is_finite()) {
            state.accrued_funding_usd = prev;
            return Some(prev);
        }
    }
    let sum_a: f64 = pa.iter().map(|p| p.amount_usd).filter(|v| v.is_finite()).sum();
    let sum_b: f64 = pb.iter().map(|p| p.amount_usd).filter(|v| v.is_finite()).sum();
    let eff_a = if !pa.is_empty() {
        sum_a
    } else {
        state.ledger_funding_a_usd.filter(|v| v.is_finite()).unwrap_or(0.0)
    };
    let eff_b = if !pb.is_empty() {
        sum_b
    } else {
        state.ledger_funding_b_usd.filter(|v| v.is_finite()).unwrap_or(0.0)
    };
    let total = eff_a + eff_b;
    if total.is_finite() {
        if !pa.is_empty() {
            state.ledger_funding_a_usd = Some(sum_a);
        }
        if !pb.is_empty() {
            state.ledger_funding_b_usd = Some(sum_b);
        }
        state.ledger_funding_usd = Some(total);
        state.accrued_funding_usd = total;
        Some(total)
    } else {
        None
    }
}

async fn finalize_rotation_cycle_accounting(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    ctx: FinalizeCycleAccountingCtx<'_>,
) {
    let exact_rest_funding =
        query_exact_close_funding_usd(&deps.exec.sync, inst, state, ctx.sym_a, ctx.sym_b).await;
    if exact_rest_funding.is_none()
        && !reconcile_real_funding_payments(deps, inst, state, ctx.sym_a, ctx.sym_b).await
    {
        tracing::warn!(
            "[rotation] reconcile_real_funding_payments returned false during close accounting for {} ({} / {})",
            inst.id,
            ctx.sym_a,
            ctx.sym_b
        );
    }
    cache.with_slot_mut(&inst.id, |s| {
        s.last_funding_reconcile_bucket = None;
        s.last_funding_reconcile_attempt_ms = None;
    });
    let final_funding = exact_rest_funding.unwrap_or(state.accrued_funding_usd);
    if ctx.cancel_open_orders {
        cancel_both_legs_open_orders(deps, inst, ctx.sym_a, ctx.sym_b, true).await;
    }
    if ctx.reason == "arbiter_preempt" {
        deps.pair_leases.note_preempt_completed_at(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            ctx.now_ms,
        );
    }
    clear_active_symbol_and_invalidate(deps, inst);
    let plan = ctx.prev_direction.map(|d| d.label_cn()).unwrap_or("-");
    let outcome = finalize_and_record_rotation_close(
        &deps.db,
        &deps.exec.bus,
        inst,
        RotationCloseRecordInput {
            symbol: ctx.base_sym,
            plan,
            close_reason: ctx.reason,
            urgent: ctx.urgent,
            opened_at_ms: ctx.prev_opened_at,
            closed_at_ms: ctx.now_ms,
            notional_usd: ctx.notional_usd,
            fee_cost: ctx.fee_usd,
            realized_pnl: ctx.realized_price_pnl_usd,
            funding_pnl: final_funding,
            close_source: CloseSource::Auto,
        },
    );
    if outcome.unreconciled {
        state.unreconciled_pnl = true;
    } else {
        state.unreconciled_pnl = false;
        if ctx.notional_usd.is_finite() && ctx.notional_usd > 0.0 && ctx.fee_usd.is_finite() {
            let (ta, _) = account_fees_fraction(&deps.db, &inst.leg_a.account_id)
                .unwrap_or_else(|| {
                    crate::venues::by_id(&inst.leg_a.exchange_id)
                        .map(|v| v.default_fees())
                        .unwrap_or((0.00050, 0.00020))
                });
            let (tb, _) = account_fees_fraction(&deps.db, &inst.leg_b.account_id)
                .unwrap_or_else(|| {
                    crate::venues::by_id(&inst.leg_b.exchange_id)
                        .map(|v| v.default_fees())
                        .unwrap_or((0.00050, 0.00020))
                });
            let expected_max_fee = expected_round_trip_dual_taker_fee_usd(ctx.notional_usd, ta, tb);
            let drifted = is_fee_drift_exceeded(ctx.fee_usd, expected_max_fee);
            let streak = cache.with_slot_mut(&inst.id, |s| {
                if drifted {
                    s.fee_drift_streak = s.fee_drift_streak.saturating_add(1);
                } else {
                    s.fee_drift_streak = 0;
                }
                s.fee_drift_streak
            });
            if streak >= 2 {
                state.fee_drift_warning = Some(format!(
                    "连续 {} 轮实付手续费 (${:.2}) 高于配置上限 (${:.2})，请核对账户费率",
                    streak, ctx.fee_usd, expected_max_fee
                ));
            } else if !drifted {
                state.fee_drift_warning = None;
            }
        }
    }
}


fn expected_round_trip_dual_taker_fee_usd(notional_usd: f64, ta: f64, tb: f64) -> f64 {
    // `notional_usd` is 1-leg notional; full open+close dual-taker round-trip = 2x (open A+B + close A+B).
    2.0 * notional_usd * (ta + tb)
}

fn is_fee_drift_exceeded(actual_fee_usd: f64, expected_max_fee_usd: f64) -> bool {
    actual_fee_usd > expected_max_fee_usd * 1.35 + 0.05
}

fn any_leg_in_grace(deps: &RunnerDeps, inst: &StrategyInstance) -> bool {
    let rec = deps.exec.sync.reconcile_state();
    rec.in_grace(&inst.leg_a.account_id) || rec.in_grace(&inst.leg_b.account_id)
}

fn leg_step_sizes(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
) -> (f64, f64) {
    let step_a = deps
        .exec
        .catalog
        .get_exact(&inst.leg_a.exchange_id, sym_a)
        .and_then(|i| i.step_size)
        .unwrap_or(0.0001);
    let step_b = deps
        .exec
        .catalog
        .get_exact(&inst.leg_b.exchange_id, sym_b)
        .and_then(|i| i.step_size)
        .unwrap_or(0.0001);
    (step_a, step_b)
}

/// Confirm both legs' live positions via authoritative REST (`crate::reconcile::fetch_pair_positions_authoritative`).
/// Fails closed (`None`) if either adapter is unavailable or REST fails.
async fn fetch_authoritative_observed_legs_detailed(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    base: &ObservedLegs,
) -> Option<(ObservedLegs, f64, f64)> {
    let adapter_a = deps.exec.sync.adapter(&inst.leg_a.account_id)?;
    let adapter_b = deps.exec.sync.adapter(&inst.leg_b.account_id)?;
    let (pos_list_a, pos_list_b, _) =
        crate::reconcile::fetch_pair_positions_authoritative(&adapter_a, &adapter_b).await?;
    let (qty_a, upnl_a, mark_a) = sum_leg_positions(&pos_list_a, sym_a);
    let (qty_b, upnl_b, mark_b) = sum_leg_positions(&pos_list_b, sym_b);
    let upnl = upnl_a + upnl_b;
    let mark_px = mark_a.or(mark_b).unwrap_or(base.mark_px);
    Some((
        ObservedLegs {
            qty_a,
            qty_b,
            unrealized_pnl_usd: upnl,
            mark_px,
            est_round_trip_cost_usd: base.est_round_trip_cost_usd,
            accrued_funding_usd: base.accrued_funding_usd,
            settled_funding_usd: None,
            elastic_tp_bps: None,
            arbiter_preempt_justified: false,
            pay_next_funding_ms: base.pay_next_funding_ms,
            next_settlement_carry_bps: base.next_settlement_carry_bps,
            auto_hold_min: base.auto_hold_min,
            auto_hold_max: base.auto_hold_max,
            has_executable_close_pnl: base.has_executable_close_pnl,
            close_pnl_source: base.close_pnl_source,
            executable_close_pnl_usd: base.executable_close_pnl_usd,
            executable_close_gross_pnl_usd: base.executable_close_gross_pnl_usd,
            adverse_basis_pct: None,
        },
        upnl_a,
        upnl_b,
    ))
}

async fn fetch_authoritative_observed_legs(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    base: &ObservedLegs,
) -> Option<ObservedLegs> {
    fetch_authoritative_observed_legs_detailed(deps, inst, sym_a, sym_b, base)
        .await
        .map(|(legs, _, _)| legs)
}

/// Map `RotationPhase` to the canonical frontend `statusPhase` keys used by `StrategyList.tsx`.
fn canonical_status_phase(phase: RotationPhase) -> &'static str {
    match phase {
        RotationPhase::Idle | RotationPhase::Cooldown => "monitoring",
        RotationPhase::Opening | RotationPhase::Closing => "trading",
        RotationPhase::Holding => "holding",
        RotationPhase::Reconciling => "reconciling",
        RotationPhase::Paused => "paused",
    }
}

/// Whether an unresolved or inflight order should defer ticking for the given phase.
/// Only `Idle` (new opens) is deferred so `Reconciling`, `Closing`, `Holding`, and
/// `Opening` recovery are never blocked by stale/inflight open-order gates.
fn should_defer_for_inflight_order(phase: RotationPhase) -> bool {
    phase == RotationPhase::Idle
}

/// Fail-closed transition when `Reconciling` has no recoverable `active_symbol`.
fn fail_closed_reconciling_without_symbol(state: &mut RotationState) {
    state.phase = RotationPhase::Paused;
    state.resume_at_ms = None;
    state.last_reason =
        Some("轮转状态损坏且无法恢复持仓标的，已暂停保护，请人工核对持仓后恢复".into());
}

async fn resolve_leg_symbols_or_pause(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    base_sym: &str,
    ts: i64,
) -> Option<(String, String)> {
    match resolve_and_backfill_leg_symbols(&deps.exec.catalog, state, inst, base_sym) {
        Ok(pair) => Some(pair),
        Err(reason) => {
            tracing::error!("[rotation] 策略 {} {reason}", inst.id);
            state.phase = RotationPhase::Paused;
            state.resume_at_ms = None;
            state.last_reason = Some(reason);
            cache.with_slot_mut(&inst.id, |slot| {
                slot.opening_cancel_wait_since_ms = None;
            });
            persist_and_cache(deps, cache, inst, state, ts).await;
            None
        }
    }
}

/// Advance or clear the Opening recovery cancel-wait deadline without
/// resetting it during transient REST observation outages (`auth_legs_present == false`).
fn update_opening_cancel_wait(
    started_ms: &mut Option<i64>,
    decision: &OpeningRecoveryDecision,
    auth_legs_present: bool,
    all_cancels_ok: bool,
    ts: i64,
    cap_ms: i64,
) -> Option<i64> {
    if matches!(decision, OpeningRecoveryDecision::Wait) && !all_cancels_ok {
        if !auth_legs_present {
            return None;
        }
        let started = *started_ms.get_or_insert(ts);
        let elapsed = ts.saturating_sub(started);
        if elapsed >= cap_ms {
            Some(elapsed)
        } else {
            None
        }
    } else {
        *started_ms = None;
        None
    }
}

async fn reset_to_idle_and_persist(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    ts: i64,
) {
    state.phase = RotationPhase::Idle;
    cache.with_slot_mut(&inst.id, |slot| {
        slot.opening_cancel_wait_since_ms = None;
    });
    release_rotation_lease_if_confirmed_flat(deps, inst);
    persist_and_cache(deps, cache, inst, state, ts).await;
}

fn replace_pair_streams(deps: &RunnerDeps, inst: &StrategyInstance, sym_a: &str, sym_b: &str) {
    let owner = format!("strategy:{}", inst.id);
    deps.exec.streams.replace_wanted_for(
        &owner,
        vec![
            (inst.leg_a.exchange_id.clone(), sym_a.to_string()),
            (inst.leg_b.exchange_id.clone(), sym_b.to_string()),
        ],
    );
}

async fn step_and_persist(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    event: RotationEvent,
    params: &RotationParams,
    ts: i64,
) -> Vec<RotationCommand> {
    let (s_next, cmds) = step(state, event, params);
    *state = s_next;
    persist_and_cache(deps, cache, inst, state, ts).await;
    cmds
}

/// Evaluate one tick of a `费率对冲轮换` strategy instance.
pub async fn tick_rotation_strategy(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    master_on: bool,
) {
    let params: RotationParams = inst.rotation_params.clone().unwrap_or_default();
    let ts = now_ms();
    let fees_a = account_fees_fraction(&deps.db, &inst.leg_a.account_id);
    let fees_b = account_fees_fraction(&deps.db, &inst.leg_b.account_id);
    let (taker_a, maker_a) = fees_a.unwrap_or_else(|| {
        crate::venues::by_id(&inst.leg_a.exchange_id)
            .map(|v| v.default_fees())
            .unwrap_or((0.00050, 0.00020))
    });
    let (taker_b, maker_b) = fees_b.unwrap_or_else(|| {
        crate::venues::by_id(&inst.leg_b.exchange_id)
            .map(|v| v.default_fees())
            .unwrap_or((0.00050, 0.00020))
    });

    // Load cached or SQLite-persisted state (offloaded to blocking pool on cold start).
    let cached = cache.get_state(&inst.id);
    let mut state = match cached {
        Some(s) => s,
        None => {
            let db = Arc::clone(&deps.db);
            let id = inst.id.clone();
            let loaded =
                match tokio::task::spawn_blocking(move || load_rotation_state(&db, &id)).await {
                    Ok(s) => s,
                    Err(join_err) => {
                        tracing::error!(
                            "[rotation] 策略 {} 加载状态任务失败，fail-closed 暂停保护: {join_err}",
                            inst.id
                        );
                        RotationState {
                            phase: RotationPhase::Paused,
                            last_reason: Some(format!(
                            "加载轮转状态任务异常，已暂停保护，请人工核对持仓后恢复: {join_err}"
                        )),
                            ..Default::default()
                        }
                    }
                };
            cache.set_state(&inst.id, loaded.clone());
            loaded
        }
    };

    // Advance Paused / Cooldown timers first.
    let (s_timer, _) = step(&state, RotationEvent::TimerTick { now_ms: ts }, &params);
    state = s_timer;

    // Only defer new opens (`Idle`) when an unresolved or inflight order exists.
    // Never block `Reconciling`, `Closing`, `Holding` (corridor breach), or `Opening` recovery.
    if should_defer_for_inflight_order(state.phase) {
        if let Some((oid, age_sec)) = fresh_unresolved(&deps.exec, &inst.id, ts) {
            cache.with_slot_mut(&inst.id, |s| s.wait_started_by_candidate.clear());
            update_stats_note(
                deps,
                &inst.id,
                &format!("存在未决订单 {oid} ({age_sec}s)，等待确认"),
                ts,
            );
            return;
        }
        if has_inflight_order(&deps.exec, &inst.id) {
            cache.with_slot_mut(&inst.id, |s| s.wait_started_by_candidate.clear());
            update_stats_note(deps, &inst.id, "存在在途订单，等待成交或撤单完成", ts);
            return;
        }
    }

    update_stats_phase(deps, &inst.id, &state, ts);

    match state.phase {
        RotationPhase::Paused => {
            cache.with_slot_mut(&inst.id, |s| {
                s.wait_started_by_candidate.clear();
                s.opening_cancel_wait_since_ms = None;
            });
            deps.exec
                .streams
                .release_all_for(&format!("strategy:{}", inst.id), "轮换暂停保护");
            persist_and_cache(deps, cache, inst, &state, ts).await;
        }

        RotationPhase::Cooldown => {
            cache.with_slot_mut(&inst.id, |s| s.wait_started_by_candidate.clear());
            // Warm Cooldown: keep active Top-K WS orderbooks subscribed so post-cooldown
            // entry never hits a cold/stale basis window or depth gate.
            persist_and_cache(deps, cache, inst, &state, ts).await;
        }

        RotationPhase::Idle => {
            let report = analyze_rotation_signals_with_pin(&RotationSignalCtx {
                catalog: &deps.exec.catalog,
                bus: &deps.exec.bus,
                streams: Some(&deps.exec.streams),
                exchange_a: &inst.leg_a.exchange_id,
                exchange_b: &inst.leg_b.exchange_id,
                params: &params,
                fees_a,
                fees_b,
                now_ms: ts,
                pin_symbol: None,
            });

            // Pre-warm Top-5 BasisMidlineRing (hydrated from SQLite) and Top-30 FundingSpreadRing.
            // Rank #6+ symbols stay absent from `cache.rings` until selected so they also hydrate
            // from SQLite history before evaluating entry timing.
            for (idx, row) in report.rows.iter().take(30).enumerate() {
                if idx < 5 {
                    if let Some(b) = row.raw_basis_bps {
                        let key = format!("{}:{}", inst.id, row.symbol);
                        let pair_key = rotation_basis_pair_key(
                            &inst.leg_a.exchange_id,
                            &row.leg_a_symbol,
                            &inst.leg_b.exchange_id,
                            &row.leg_b_symbol,
                        );
                        hydrate_and_record_basis(
                            deps,
                            cache,
                            &BasisPersistCtx {
                                strategy_id: &inst.id,
                                ring_key: &key,
                                pair_key: &pair_key,
                                window_hours: params.basis_window_hours,
                                ts_ms: ts,
                                basis_bps: b,
                            },
                        )
                        .await;
                    }
                }
                let skey = format!("{}:{}:{}", inst.id, row.symbol, row.direction);
                cache.with_slot_mut(&inst.id, |s| {
                    s.spread_rings
                        .entry(skey)
                        .or_default()
                        .push(ts, row.gross_spread_1h_bps);
                });
            }
            cache.with_slot_mut(&inst.id, |s| {
                s.spread_rings.retain(|_, r| {
                    r.last_ts_ms().is_some_and(|t| {
                        ts.saturating_sub(t) <= super::timing::DEFAULT_FUNDING_SPREAD_WINDOW_MS
                    })
                });
                s.rings.retain(|_, r| {
                    r.last_ts_ms()
                        .is_some_and(|t| ts.saturating_sub(t) <= r.window_ms())
                });
            });

            // Subscribe all common symbols in the auto_pool_size-capped signal pool
            // (matching spread/auto_pool.rs) so every candidate has live WS L2 depth.
            {
                let owner = format!("strategy:{}", inst.id);
                let wanted_keys = idle_wanted_stream_keys(
                    &report.rows,
                    &inst.leg_a.exchange_id,
                    &inst.leg_b.exchange_id,
                );
                deps.exec.streams.replace_wanted_for(&owner, wanted_keys);
            }

            let timing_candidates = cache.with_slot_mut(&inst.id, |slot| {
                select_idle_candidates_for_timing(
                    &report.rows,
                    &state,
                    &mut slot.spread_rings,
                    &inst.id,
                    &params,
                    ts,
                    |row| {
                        resolve_pair_funding_interval_hours(
                            &deps.exec.catalog,
                            &inst.leg_a.exchange_id,
                            &row.leg_a_symbol,
                            &inst.leg_b.exchange_id,
                            &row.leg_b_symbol,
                        )
                    },
                )
            });
            let qualified_count = timing_candidates.as_ref().map(|rows| rows.len()).unwrap_or(0);
            let should_log_monitor = cache.with_slot_mut(&inst.id, |slot| {
                let due = slot
                    .last_monitor_log_ms
                    .is_none_or(|last| ts.saturating_sub(last) >= ROTATION_MONITOR_LOG_INTERVAL_MS);
                if due {
                    slot.last_monitor_log_ms = Some(ts);
                }
                due
            });
            if should_log_monitor {
                deps.exec.bus.log(
                    "info",
                    "策略",
                    format!(
                        "[监控中] 策略 {} 轮换扫描中（{} 个共同标的，{} 个达标）",
                        inst.display_tag(),
                        report.rows.len(),
                        qualified_count
                    ),
                );
            }
            let timing_candidates = match timing_candidates {
                Ok(rows) => rows,
                Err(spike_note) => {
                    deps.pair_leases.clear_bid(
                        &inst.leg_a.account_id,
                        &inst.leg_b.account_id,
                        &inst.id,
                    );
                    let note = spike_note.as_deref().unwrap_or("暂无满足门槛的可交易标的");
                    clear_wait_and_defer(deps, cache, inst, &mut state, note, ts).await;
                    return;
                }
            };
            // Check sibling lease access BEFORE publishing our bid so a blocked strategy
            // never advertises `actionable_now: true` (matches `spread::auto_pool`).
            let blocked_lease = match deps.pair_leases.check_access(
                &inst.leg_a.account_id,
                &inst.leg_b.account_id,
                &inst.id,
            ) {
                crate::strategy::arbiter::PairAccess::BlockedBySibling(lease) => Some(lease),
                _ => None,
            };
            let sibling_blocked = blocked_lease.is_some();

            // When a sibling strategy in the same AB pair holds the exclusive position lease,
            // stay strictly read-only (keep basis rings warm) and clear all wait timers so
            // timing timeout cannot accumulate while blocked and force a bad-basis entry on release.
            if let Some(lease) = blocked_lease {
                let clear_rot_bid = || {
                    deps.pair_leases.clear_bid(
                        &inst.leg_a.account_id,
                        &inst.leg_b.account_id,
                        &inst.id,
                    );
                };
                if master_on
                    && !inst.record_only
                    && check_pre_open_live_and_margin(deps, inst, params.margin_per_leg_usd).is_ok()
                {
                    let actionable_best = timing_candidates.iter().copied().find(|cand| {
                        let Some(raw_b) = cand.raw_basis_bps else {
                            return false;
                        };
                        let ring_key = format!("{}:{}", inst.id, cand.symbol);
                        let dir_long_a = cand.direction == "longAShortB";
                        cache.with_slot(&inst.id, |slot_opt| {
                            let Some(ring) = slot_opt.and_then(|s| s.rings.get(&ring_key)) else {
                                return true;
                            };
                            matches!(
                                ring.evaluate_entry(
                                    ts,
                                    ts,
                                    raw_b,
                                    dir_long_a,
                                    params.entry_edge_bps,
                                    params.timing_timeout_min,
                                ),
                                TimingDecision::Execute { .. }
                                    | TimingDecision::TimeoutExecute { .. }
                            )
                        })
                    });
                    if let Some(best) = actionable_best {
                        let h_eval = rotation_bid_h_eval(best);
                        let rot_usd_per_h = if best.expected_net_usd.is_finite() {
                            best.expected_net_usd.max(0.0) / h_eval
                        } else {
                            0.0
                        };
                        if rot_usd_per_h > 0.0 {
                            let rot_margin_per_leg = params.margin_per_leg_usd.max(1.0);
                            let rot_notional_per_leg = if best.target_notional_usd.is_finite()
                                && best.target_notional_usd > 0.0
                            {
                                best.target_notional_usd
                            } else if best.safe_leverage.is_finite() && best.safe_leverage > 0.0 {
                                rot_margin_per_leg * best.safe_leverage
                            } else {
                                rot_margin_per_leg
                            };
                            let p_be_fill = crate::strategy::funding::breakeven_fill_prob(
                                best.breakeven_hours,
                                h_eval,
                                best.diffusion_horizon_hours,
                            );
                            let vol_usd_per_h = (4.0 * rot_notional_per_leg * p_be_fill) / h_eval;
                            deps.pair_leases.update_top_bid_at(
                                &inst.leg_a.account_id,
                                &inst.leg_b.account_id,
                                crate::strategy::arbiter::LeaseBidInput {
                                    strategy_id: &inst.id,
                                    kind: &inst.kind,
                                    symbol: &best.symbol,
                                    score: rot_usd_per_h,
                                    vol_usd_per_h,
                                    pair_margin_usd: 2.0 * rot_margin_per_leg,
                                    actionable_now: true,
                                },
                                ts,
                            );
                        } else {
                            clear_rot_bid();
                        }
                    } else {
                        clear_rot_bid();
                    }
                } else {
                    clear_rot_bid();
                }
                let note = format!(
                    "锁仓暂停：同组{}持仓 {} 中（只读预热）",
                    crate::strategy::arbiter::strategy_kind_label(&lease.owner_kind),
                    lease.symbol
                );
                clear_wait_and_defer(deps, cache, inst, &mut state, &note, ts).await;
                return;
            }

            // Non-openable states (!master_on, unhealthy live snapshots, insufficient margin)
            // must never accumulate wait timers or trigger TimeoutExecute on resume (INV-14).
            if !master_on {
                deps.pair_leases.clear_bid(
                    &inst.leg_a.account_id,
                    &inst.leg_b.account_id,
                    &inst.id,
                );
                clear_wait_and_defer(deps, cache, inst, &mut state, "总闸关闭，暂停开仓计时", ts).await;
                return;
            }
            if !inst.record_only {
                if let Err(note) = check_pre_open_live_and_margin(deps, inst, params.margin_per_leg_usd)
                {
                    deps.pair_leases.clear_bid(
                        &inst.leg_a.account_id,
                        &inst.leg_b.account_id,
                        &inst.id,
                    );
                    clear_wait_and_defer(deps, cache, inst, &mut state, &note, ts).await;
                    return;
                }
            }

            // Maintain per-(symbol, direction) wait timers so #1/#2 rank swaps never reset
            // timeout countdown, while direction flips start fresh and stale entries prune after 60s.
            let candidate_wait_starts: Vec<i64> = cache.with_slot_mut(&inst.id, |slot| {
                let map = &mut slot.wait_started_by_candidate;
                let mut starts = Vec::with_capacity(timing_candidates.len());
                for row in &timing_candidates {
                    let key = (row.symbol.clone(), row.direction.clone());
                    let entry = map.entry(key).or_insert((ts, ts));
                    entry.1 = ts;
                    starts.push(entry.0);
                }
                map.retain(|_, (_, last_seen)| ts.saturating_sub(*last_seen) <= 60_000);
                starts
            });

            // Evaluate Top-5 high-scoring passing candidates in rank order: open the first
            // candidate whose basis timing triggers Execute or TimeoutExecute.
            let mut chosen_candidate: Option<&RotationSignalRow> = None;
            let mut lead_wait_note: Option<String> = None;
            for (cand_idx, &cand) in timing_candidates.iter().enumerate() {
                let wait_since = candidate_wait_starts.get(cand_idx).copied().unwrap_or(ts);
                let in_top5 = report.rows.iter().take(5).any(|r| r.symbol == cand.symbol);
                let ring_key = format!("{}:{}", inst.id, cand.symbol);
                if !in_top5 {
                    if let Some(b) = cand.raw_basis_bps {
                        let pair_key = rotation_basis_pair_key(
                            &inst.leg_a.exchange_id,
                            &cand.leg_a_symbol,
                            &inst.leg_b.exchange_id,
                            &cand.leg_b_symbol,
                        );
                        hydrate_and_record_basis(
                            deps,
                            cache,
                            &BasisPersistCtx {
                                strategy_id: &inst.id,
                                ring_key: &ring_key,
                                pair_key: &pair_key,
                                window_hours: params.basis_window_hours,
                                ts_ms: ts,
                                basis_bps: b,
                            },
                        )
                        .await;
                    }
                }
                let dir_long_a = cand.direction == "longAShortB";
                let exec_bbo_basis = super::maker::fresh_executable_bbo_basis_bps(
                    &deps.exec,
                    &inst.leg_a.exchange_id,
                    &cand.leg_a_symbol,
                    &inst.leg_b.exchange_id,
                    &cand.leg_b_symbol,
                    dir_long_a,
                    ts,
                );
                let decision = cache.with_slot_mut(&inst.id, |slot| {
                    let ring = slot
                        .rings
                        .entry(ring_key)
                        .or_insert_with(|| BasisMidlineRing::new(params.basis_window_hours));
                    if let Some(raw_b) = cand.raw_basis_bps {
                        // During cold start (ring not yet warm), guard against executable BBO
                        // adverse spread even when mark-price basis looks neutral.
                        let eval_basis = if !ring.stats(ts).is_warm {
                            match exec_bbo_basis {
                                Some(exec_b) if dir_long_a => raw_b.min(exec_b),
                                Some(exec_b) => raw_b.max(exec_b),
                                None => raw_b,
                            }
                        } else {
                            raw_b
                        };
                        ring.evaluate_entry(
                            ts,
                            wait_since,
                            eval_basis,
                            dir_long_a,
                            params.entry_edge_bps,
                            params.timing_timeout_min,
                        )
                    } else {
                        TimingDecision::Execute {
                            edge_bps: 0.0,
                            reason: "缺少实时原始基差，跳过基差择时",
                        }
                    }
                });
                match decision {
                    TimingDecision::Execute { .. } | TimingDecision::TimeoutExecute { .. } => {
                        state.wait_started_ms = Some(wait_since);
                        chosen_candidate = Some(cand);
                        break;
                    }
                    TimingDecision::Wait {
                        edge_bps,
                        needed_bps,
                    } => {
                        if cand_idx == 0 {
                            state.wait_started_ms = Some(wait_since);
                            let rem_sec = ((params.timing_timeout_min * 60.0)
                                - (ts.saturating_sub(wait_since) as f64 / 1000.0))
                                .max(0.0)
                                .ceil() as i64;
                            lead_wait_note = Some(format!(
                                "候选 {} 等待基差 ({:.2}/{:.2} bps · 超时剩余 {}s)",
                                cand.symbol, edge_bps, needed_bps, rem_sec
                            ));
                        }
                    }
                    TimingDecision::Blocked { reason, .. } => {
                        if cand_idx == 0 {
                            state.wait_started_ms = Some(wait_since);
                            lead_wait_note = Some(reason.to_string());
                        }
                    }
                }
            }

            let Some(best) = chosen_candidate else {
                deps.pair_leases.clear_bid(
                    &inst.leg_a.account_id,
                    &inst.leg_b.account_id,
                    &inst.id,
                );
                let note = lead_wait_note
                    .as_deref()
                    .unwrap_or("候选等待基差择时触发");
                defer_with_note(deps, cache, inst, &state, note, ts).await;
                return;
            };

            if inst.record_only {
                deps.pair_leases.clear_bid(
                    &inst.leg_a.account_id,
                    &inst.leg_b.account_id,
                    &inst.id,
                );
                let note = format!(
                    "[演练] 最优 {} ({}) 净年化 {:.1}% / 走廊 {:.2}%",
                    best.symbol, best.direction_label, best.net_apr_pct, best.corridor_pct
                );
                defer_with_note(deps, cache, inst, &state, &note, ts).await;
                return;
            }

            if let Err(note) = check_pre_open_depth(best.depth_cost_bps, &best.symbol) {
                deps.pair_leases.clear_bid(
                    &inst.leg_a.account_id,
                    &inst.leg_b.account_id,
                    &inst.id,
                );
                let owner = format!("strategy:{}", inst.id);
                deps.exec.streams.ensure_wanted_for(
                    &owner,
                    vec![
                        (inst.leg_a.exchange_id.clone(), best.leg_a_symbol.clone()),
                        (inst.leg_b.exchange_id.clone(), best.leg_b_symbol.clone()),
                    ],
                );
                defer_with_note(deps, cache, inst, &state, &note, ts).await;
                return;
            }

            let (la, lb) =
                match check_pre_open_live_and_margin(deps, inst, params.margin_per_leg_usd) {
                    Ok(pair) => pair,
                    Err(note) => {
                        deps.pair_leases.clear_bid(
                            &inst.leg_a.account_id,
                            &inst.leg_b.account_id,
                            &inst.id,
                        );
                        defer_with_note(deps, cache, inst, &state, &note, ts).await;
                        return;
                    }
                };

            // Publish arbiter bid ONLY after passing basis timing, record_only, depth, and margin checks
            // (symmetric with `spread::auto_pool`), using the actual winning `best` candidate.
            {
                let h_eval = rotation_bid_h_eval(best);
                let rot_usd_per_h = if best.expected_net_usd.is_finite() {
                    best.expected_net_usd.max(0.0) / h_eval
                } else {
                    0.0
                };
                let rot_margin_per_leg = params.margin_per_leg_usd.max(1.0);
                let rot_notional_per_leg = if best.target_notional_usd.is_finite()
                    && best.target_notional_usd > 0.0
                {
                    best.target_notional_usd
                } else if best.safe_leverage.is_finite() && best.safe_leverage > 0.0 {
                    rot_margin_per_leg * best.safe_leverage
                } else {
                    rot_margin_per_leg
                };
                let p_be_fill = crate::strategy::funding::breakeven_fill_prob(
                    best.breakeven_hours,
                    h_eval,
                    best.diffusion_horizon_hours,
                );
                let vol_usd_per_h = (4.0 * rot_notional_per_leg * p_be_fill) / h_eval;
                let pair_margin_usd = 2.0 * rot_margin_per_leg;
                deps.pair_leases.update_top_bid_at(
                    &inst.leg_a.account_id,
                    &inst.leg_b.account_id,
                    crate::strategy::arbiter::LeaseBidInput {
                        strategy_id: &inst.id,
                        kind: &inst.kind,
                        symbol: &best.symbol,
                        score: rot_usd_per_h,
                        vol_usd_per_h,
                        pair_margin_usd,
                        actionable_now: master_on && !inst.record_only && !sibling_blocked,
                    },
                    ts,
                );
            }
            let avail_a = la.available_usd;
            let avail_b = lb.available_usd;
            let mut lease_guard = match deps.pair_leases.try_acquire_pending(
                crate::strategy::arbiter::LeaseAcquireRequest {
                    acc_a: &inst.leg_a.account_id,
                    acc_b: &inst.leg_b.account_id,
                    strategy_id: &inst.id,
                    kind: &inst.kind,
                    symbol: &best.symbol,
                    master_enabled: master_on,
                    record_only: inst.record_only,
                },
            ) {
                Ok(g) => g,
                Err(reason) => {
                    defer_with_note(deps, cache, inst, &state, &reason, ts).await;
                    return;
                }
            };
            let _margin_guard = match deps.margin_res.try_reserve_pair(
                &effective_margin_key(&la),
                params.margin_per_leg_usd,
                avail_a.unwrap_or(0.0),
                &effective_margin_key(&lb),
                params.margin_per_leg_usd,
                avail_b.unwrap_or(0.0),
            ) {
                Ok(g) => g,
                Err(note) => {
                    defer_with_note(deps, cache, inst, &state, &note, ts).await;
                    return;
                }
            };

            let direction = if best.direction == "longAShortB" {
                DirectionChoice::LongAShortB
            } else {
                DirectionChoice::ShortALongB
            };
            let (next_state, cmds) = step(
                &state,
                RotationEvent::CandidateSelected {
                    now_ms: ts,
                    symbol: best.symbol.clone(),
                    leg_a_symbol: best.leg_a_symbol.clone(),
                    leg_b_symbol: best.leg_b_symbol.clone(),
                    direction,
                    anchor_px: best.mark_px,
                    safe_leverage: best.safe_leverage,
                    target_qty: best.target_qty,
                },
                &params,
            );
            state = next_state;
            cache.with_slot_mut(&inst.id, |s| s.wait_started_by_candidate.clear());
            if let Err(e) = strategy::update_active_symbol(
                &deps.db,
                &inst.id,
                Some(best.symbol.clone()),
                Some(best.leg_a_symbol.clone()),
                Some(best.leg_b_symbol.clone()),
            ) {
                tracing::warn!(
                    "[rotation] update_active_symbol failed for {} ({}): {e}",
                    inst.id,
                    best.symbol
                );
            }
            crate::strategy::runtime::invalidate_strategy_cache(&deps.db);
            persist_and_cache(deps, cache, inst, &state, ts).await;

            for cmd in cmds {
                if let RotationCommand::StartOpen {
                    symbol,
                    direction,
                    target_qty,
                    safe_leverage,
                } = cmd
                {
                    // Ensure safe leverage L_safe on both legs before placing open orders;
                    // fail closed on any leverage error by aborting the open cleanly.
                    let lev_u32 = safe_leverage.round().max(1.0) as u32;
                    let (lev_a_res, lev_b_res) = tokio::join!(
                        execution::ensure_leverage(
                            &deps.exec,
                            &inst.leg_a.account_id,
                            &best.leg_a_symbol,
                            lev_u32,
                        ),
                        execution::ensure_leverage(
                            &deps.exec,
                            &inst.leg_b.account_id,
                            &best.leg_b_symbol,
                            lev_u32,
                        ),
                    );
                    if let Err(err) = lev_a_res.and(lev_b_res) {
                        clear_active_symbol_and_invalidate(deps, inst);
                        let (s_after, _) = step(
                            &state,
                            RotationEvent::OpenAborted {
                                now_ms: now_ms(),
                                reason: format!("{symbol}: 杠杆设置失败 ({err})"),
                            },
                            &params,
                        );
                        state = s_after;
                        persist_and_cache(deps, cache, inst, &state, now_ms()).await;
                        continue;
                    }

                    let mark_px_a = deps
                        .exec
                        .catalog
                        .get_quote_px(&inst.leg_a.exchange_id, &best.leg_a_symbol)
                        .filter(|p| p.is_finite() && *p > 0.0)
                        .unwrap_or(best.mark_px);
                    let mark_px_b = deps
                        .exec
                        .catalog
                        .get_quote_px(&inst.leg_b.exchange_id, &best.leg_b_symbol)
                        .filter(|p| p.is_finite() && *p > 0.0)
                        .unwrap_or(best.mark_px);
                    let leg_a = LegExecSpec {
                        account_id: inst.leg_a.account_id.clone(),
                        exchange_id: inst.leg_a.exchange_id.clone(),
                        symbol: best.leg_a_symbol.clone(),
                        side: direction.leg_a_side().to_string(),
                        mark_px: mark_px_a,
                        reduce_only: false,
                        taker_fee: taker_a,
                        maker_fee: maker_a,
                    };
                    let leg_b = LegExecSpec {
                        account_id: inst.leg_b.account_id.clone(),
                        exchange_id: inst.leg_b.exchange_id.clone(),
                        symbol: best.leg_b_symbol.clone(),
                        side: direction.leg_b_side().to_string(),
                        mark_px: mark_px_b,
                        reduce_only: false,
                        taker_fee: taker_b,
                        maker_fee: maker_b,
                    };
                    let origin = format!("strategy:{}", inst.id);
                    let cancel_flag = deps.get_or_create_cancel_flag(&inst.id);
                    let open_started_ms = now_ms();
                    let open_maker_timeout_sec = if best.auto_maker_timeout_sec.is_finite()
                        && best.auto_maker_timeout_sec > 0.0
                    {
                        best.auto_maker_timeout_sec
                    } else {
                        60.0
                    };
                    let outcome = execute_two_leg_with_cancel(
                        &deps.exec,
                        &TwoLegExecCtx {
                            leg_a: &leg_a,
                            leg_b: &leg_b,
                            quantity: target_qty,
                            maker_timeout_sec: open_maker_timeout_sec,
                            order_slippage_bps: params.order_slippage_bps,
                            origin: &origin,
                            cancel_flag: Some(&cancel_flag),
                            action_label: "轮换开仓",
                        },
                    )
                    .await;
                    let mut opened_entry_fee_usd: Option<f64> = None;
                    let ev = match outcome {
                        TwoLegOutcome::Hedged {
                            filled_qty,
                            avg_px,
                            ref orphan_rollback,
                            ..
                        } => {
                            lease_guard.commit();
                            maybe_record_orphan_rollback(
                                deps,
                                inst,
                                &symbol,
                                orphan_rollback.as_ref(),
                            );
                            let fill_end_ms = now_ms();
                            let fallback_entry_fee =
                                (filled_qty * avg_px) * (0.5 * best.round_trip_fee_bps / 10_000.0);
                            // When an asymmetric fill triggered an orphan rollback, the original
                            // entry order under `origin` includes the rolled-back excess qty (which
                            // is already accounted for in `maybe_record_orphan_rollback`), so
                            // summing all real entry fees without proration would double-count.
                            let real_or_est = if orphan_rollback.is_some() {
                                fallback_entry_fee
                            } else {
                                deps.exec
                                    .orders
                                    .sum_real_fill_fees_usd_for_orders(
                                        &origin,
                                        &[],
                                        &[":orphan", ":reconcile"],
                                        open_started_ms,
                                        fill_end_ms,
                                        2,
                                    )
                                    .unwrap_or(fallback_entry_fee)
                            };
                            if real_or_est.is_finite() {
                                opened_entry_fee_usd = Some(real_or_est);
                            }
                            RotationEvent::OpenCompleted {
                                now_ms: fill_end_ms,
                                anchor_px: avg_px,
                                filled_qty,
                            }
                        }
                        TwoLegOutcome::NoFill {
                            reason,
                            stop_reason: _,
                        } => {
                            clear_active_symbol_and_invalidate(deps, inst);
                            RotationEvent::OpenAborted {
                                now_ms: now_ms(),
                                reason: format!("{symbol}: {reason}"),
                            }
                        }
                        TwoLegOutcome::RolledBack {
                            reason,
                            ref orphan_rollback,
                        } => {
                            maybe_record_orphan_rollback(
                                deps,
                                inst,
                                &symbol,
                                orphan_rollback.as_ref(),
                            );
                            clear_active_symbol_and_invalidate(deps, inst);
                            RotationEvent::OpenAborted {
                                now_ms: now_ms(),
                                reason: format!("{symbol}: {reason}"),
                            }
                        }
                        TwoLegOutcome::TradingBound { reason } => {
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[轮换暂停] {} {} 触发交易所价格带限制：{}",
                                    inst.display_tag(),
                                    symbol,
                                    reason
                                ),
                            );
                            clear_active_symbol_and_invalidate(deps, inst);
                            // Opening TradingBound only fires on guaranteed zero-fill rejections;
                            // clear in-memory active_symbol before step/persist so pause expiry
                            // resumes cleanly to Idle instead of Reconciling.
                            state.active_symbol = None;
                            state.leg_a_symbol = None;
                            state.leg_b_symbol = None;
                            RotationEvent::TradingBoundHit {
                                now_ms: now_ms(),
                                reason,
                            }
                        }
                        TwoLegOutcome::Imbalanced { reason, .. } => {
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[轮换敞口] {} {} 开仓后检测到双腿失衡，转入对账补平：{}",
                                    inst.display_tag(),
                                    symbol,
                                    reason
                                ),
                            );
                            lease_guard.commit();
                            RotationEvent::ImbalanceDetected {
                                now_ms: now_ms(),
                                reason,
                            }
                        }
                    };
                    let (s_after, after_cmds) = step(&state, ev, &params);
                    state = s_after;
                    if state.phase == RotationPhase::Holding {
                        state.entry_fee_usd = opened_entry_fee_usd;
                    }
                    persist_and_cache(deps, cache, inst, &state, now_ms()).await;
                    for ac in after_cmds {
                        if matches!(ac, RotationCommand::SyncProtect) {
                            sync_protect_orders(deps, cache, inst, &mut state, &params).await;
                        }
                    }
                }
            }
        }

        RotationPhase::Holding => {
            let Some(base_sym) = state.active_symbol.clone() else {
                reset_to_idle_and_persist(deps, cache, inst, &mut state, ts).await;
                return;
            };
            let Some((sym_a, sym_b)) =
                resolve_leg_symbols_or_pause(deps, cache, inst, &mut state, &base_sym, ts).await
            else {
                return;
            };
            // Live signal refresh for current APR, migration payback detection, and basis ring feed.
            // Pin the active held symbol so pool_limit truncation never drops it.
            let report = analyze_rotation_signals_with_pin(&RotationSignalCtx {
                catalog: &deps.exec.catalog,
                bus: &deps.exec.bus,
                streams: Some(&deps.exec.streams),
                exchange_a: &inst.leg_a.exchange_id,
                exchange_b: &inst.leg_b.exchange_id,
                params: &params,
                fees_a,
                fees_b,
                now_ms: ts,
                pin_symbol: state.active_symbol.as_deref(),
            });
            // Keep competing pool symbols subscribed alongside the active pair so
            // `migration_switch` / `has_better_candidate` retain live L2 depth during Holding.
            let owner = format!("strategy:{}", inst.id);
            let mut wanted_keys = idle_wanted_stream_keys(
                &report.rows,
                &inst.leg_a.exchange_id,
                &inst.leg_b.exchange_id,
            );
            let active_a = (inst.leg_a.exchange_id.clone(), sym_a.clone());
            if !wanted_keys.contains(&active_a) {
                wanted_keys.push(active_a);
            }
            let active_b = (inst.leg_b.exchange_id.clone(), sym_b.clone());
            if !wanted_keys.contains(&active_b) {
                wanted_keys.push(active_b);
            }
            deps.exec.streams.replace_wanted_for(&owner, wanted_keys);
            let (step_a, step_b) = leg_step_sizes(deps, inst, &sym_a, &sym_b);
            let cur_row = report
                .rows
                .iter()
                .find(|r| r.symbol.eq_ignore_ascii_case(&base_sym));
            if let Some(cr) = cur_row {
                cache.with_slot_mut(&inst.id, |slot| {
                    if slot
                        .last_cur_row
                        .as_ref()
                        .is_none_or(|prev| !prev.symbol.eq_ignore_ascii_case(&cr.symbol))
                    {
                        slot.last_effective_elastic_tp_bps = None;
                    }
                    slot.last_cur_row = Some(cr.clone());
                });
            }
            let caps = venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id);
            let rt_fee_bps = cur_row.map(|r| r.round_trip_fee_bps).unwrap_or_else(|| {
                fallback_round_trip_fee_bps_with_caps(
                    (taker_a, maker_a),
                    (taker_b, maker_b),
                    caps,
                )
            });
            let depth_cost_bps = cur_row.and_then(|r| r.depth_cost_bps);
            let mut legs = observe_legs(
                deps,
                inst,
                &sym_a,
                &sym_b,
                rt_fee_bps,
                depth_cost_bps,
                state.accrued_funding_usd,
            );
            // Exchange `unrealized_pnl_usd` excludes entry fees; include realized entry fee
            // (or configured one-way fee fallback) so `real_net_pnl` never double-counts
            // entry slippage yet never omits entry fee.
            let entry_fee_usd = state
                .entry_fee_usd
                .filter(|v| v.is_finite())
                .unwrap_or_else(|| {
                    position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px)
                        * (0.5 * rt_fee_bps / 10_000.0)
                });
            legs.est_round_trip_cost_usd += entry_fee_usd;
            attach_executable_close_pnl(
                &AttachClosePnlCtx {
                    deps,
                    inst,
                    sym_a: &sym_a,
                    sym_b: &sym_b,
                    taker_fee_a: taker_a,
                    taker_fee_b: taker_b,
                    entry_fee_usd,
                    now_ms: ts,
                },
                &mut legs,
            );
            let in_revert_cooldown = cache.with_slot(&inst.id, |slot| {
                slot.and_then(|sl| sl.last_revert_ms)
                    .is_some_and(|t| ts.saturating_sub(t) < 15_000)
            });
            if in_revert_cooldown {
                legs.has_executable_close_pnl = false;
            }
            let mut report = report;
            report.active_symbol = Some(base_sym.clone());
            report.active_phase = Some(canonical_status_phase(state.phase).to_string());
            let held_notional = position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
            let held_qty = legs.qty_a.abs().max(legs.qty_b.abs());
            let eff_lev = if params.margin_per_leg_usd > 0.0 {
                held_notional / params.margin_per_leg_usd
            } else {
                0.0
            };
            if let Some(row) = report
                .rows
                .iter_mut()
                .find(|r| r.symbol.eq_ignore_ascii_case(&base_sym))
            {
                row.is_active_holding = true;
                row.active_holding_notional_usd = Some(held_notional);
                row.active_holding_qty = Some(held_qty);
                row.active_effective_leverage = Some(eff_lev);
            }
            let cur_row = report
                .rows
                .iter()
                .find(|r| r.symbol.eq_ignore_ascii_case(&base_sym));

            let current_gross_apr_pct = cur_row.map(|r| {
                if direction_matches(state.direction, &r.direction) {
                    r.gross_apr_pct
                } else {
                    -r.gross_apr_pct
                }
            });
            let current_net_apr_pct = cur_row.and_then(|r| {
                if !r.has_fresh_book || r.depth_cost_bps.is_none() {
                    return None;
                }
                let base_net = if direction_matches(state.direction, &r.direction) {
                    r.net_apr_pct
                } else {
                    opposite_direction_net_apr_pct(r)
                };
                // Entry cost is already sunk while holding: add back 0.5 * effective_cost_bps
                // annualized over the reference hold horizon so live holding net APR matches Tier P.
                let eff_cost = if r.effective_cost_bps.is_finite() {
                    r.effective_cost_bps.max(0.0)
                } else {
                    0.0
                };
                let hold_h = if r.auto_hold_max.is_finite() && r.auto_hold_max > 0.0 {
                    (r.auto_hold_max / 60.0).max(1.0)
                } else {
                    (DEFAULT_AUTO_HOLD_MAX / 60.0).max(1.0)
                };
                let sunk_entry_apr = (0.5 * eff_cost / 100.0) * (8_760.0 / hold_h);
                Some(base_net + sunk_entry_apr)
            });
            let mut next_funding_time_ms = cur_row.and_then(|r| r.next_funding_time_ms);
            let auto_hold_max = cur_row
                .map(|r| r.auto_hold_max)
                .unwrap_or(DEFAULT_AUTO_HOLD_MAX);
            let switch_migration_justified = is_switch_migration_justified(
                &base_sym,
                state.direction,
                cur_row,
                &report.rows,
                auto_hold_max,
            );

            // Feed basis midline ring (hydrated from SQLite) while holding so exit timing gate is warm.
            if let Some(b) = cur_row.and_then(|r| r.raw_basis_bps) {
                let ring_key = format!("{}:{}", inst.id, base_sym);
                let pair_key = rotation_basis_pair_key(
                    &inst.leg_a.exchange_id,
                    &sym_a,
                    &inst.leg_b.exchange_id,
                    &sym_b,
                );
                hydrate_and_record_basis(
                    deps,
                    cache,
                    &BasisPersistCtx {
                        strategy_id: &inst.id,
                        ring_key: &ring_key,
                        pair_key: &pair_key,
                        window_hours: params.basis_window_hours,
                        ts_ms: ts,
                        basis_bps: b,
                    },
                )
                .await;
            }

            // Gate Holding -> Reconciling / Cooldown transitions on grace window & authoritative REST.
            if legs.both_flat(step_a, step_b) || !legs.is_hedged(step_a, step_b) {
                let adl_suspected = is_suspected_adl_or_external_reduction(
                    &deps.exec,
                    &inst.id,
                    (&inst.leg_a.account_id, &inst.leg_b.account_id),
                    &state,
                    &legs,
                    (step_a, step_b),
                    ts,
                );
                if adl_suspected {
                    let in_backoff = cache.with_slot(&inst.id, |slot| {
                        slot.and_then(|sl| sl.adl_probe_backoff_until_ms)
                            .is_some_and(|until| ts < until)
                    });
                    if in_backoff {
                        return;
                    }
                    let should_log = cache.with_slot_mut(&inst.id, |sl| {
                        if sl
                            .last_adl_warn_log_ms
                            .is_none_or(|last| ts.saturating_sub(last) >= 15_000)
                        {
                            sl.last_adl_warn_log_ms = Some(ts);
                            true
                        } else {
                            false
                        }
                    });
                    if should_log {
                        deps.exec.bus.log(
                            "warn",
                            "策略",
                            format!(
                                "[ADL/外部减仓快速感知] {}/{} {} 持仓失衡 (A={:.6}, B={:.6}) 且无在途/未决单，跳过宽限期立即核查",
                                inst.leg_a.exchange_id, inst.leg_b.exchange_id, base_sym, legs.qty_a, legs.qty_b
                            ),
                        );
                    }
                } else if any_leg_in_grace(deps, inst) {
                    return;
                }
                let Some(auth_legs) =
                    fetch_authoritative_observed_legs(deps, inst, &sym_a, &sym_b, &legs).await
                else {
                    if adl_suspected {
                        cache.with_slot_mut(&inst.id, |sl| {
                            sl.adl_probe_fail_streak = sl.adl_probe_fail_streak.saturating_add(1);
                            let backoff_ms = adl_probe_backoff_ms(sl.adl_probe_fail_streak);
                            sl.adl_probe_backoff_until_ms = Some(ts.saturating_add(backoff_ms));
                        });
                    }
                    return;
                };
                cache.with_slot_mut(&inst.id, |sl| {
                    sl.adl_probe_fail_streak = 0;
                    sl.adl_probe_backoff_until_ms = None;
                });
                legs = auth_legs;
            }

            // Safe Rebase check: ONLY after confirming both legs are actively hedged,
            // re-center corridor anchor if price drifted >= 1% and both legs' native
            // liquidation prices remain safely outside `min_corridor_pct`.
            if !legs.both_flat(step_a, step_b) && legs.is_hedged(step_a, step_b) {
                if let Some(anchor) = state.anchor_px {
                    let (liq_a, liq_b) = observe_liq_prices(deps, inst, &sym_a, &sym_b);
                    if can_safely_rebase(
                        anchor,
                        legs.mark_px,
                        liq_a,
                        liq_b,
                        params.min_corridor_pct,
                    ) {
                        state.anchor_px = Some(legs.mark_px);
                    }
                }
            }

            let corridor = build_corridor_for_holding(deps, inst, &state, &sym_a, &sym_b, &params);

            // Accrue funding ONLY after confirming the position is still open (authoritative when flat).
            if !legs.both_flat(step_a, step_b) {
                let reconcile_interval_ms = funding_interval_ms(Some(
                    resolve_pair_funding_interval_hours(
                        &deps.exec.catalog,
                        &inst.leg_a.exchange_id,
                        &sym_a,
                        &inst.leg_b.exchange_id,
                        &sym_b,
                    ),
                ));
                let notional_usd = position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
                accrue_hourly_funding_with_interval(
                    &mut state,
                    ts,
                    notional_usd,
                    legs.mark_px,
                    cur_row,
                    reconcile_interval_ms,
                );
                // Reconcile accrued funding against exchange funding ledger after each crossed
                // settlement boundary (1h/4h/8h real interval; waiting 30s post-boundary for
                // settlement posting, retrying every 60s until confirmed).
                let reconcile_bucket = cache.with_slot(&inst.id, |slot| {
                    should_attempt_funding_reconcile_for_interval(
                        state.opened_at_ms,
                        ts,
                        slot.and_then(|s| s.last_funding_reconcile_bucket),
                        slot.and_then(|s| s.last_funding_reconcile_attempt_ms),
                        reconcile_interval_ms,
                    )
                });
                if let Some(cur_bucket) = reconcile_bucket {
                    cache.with_slot_mut(&inst.id, |slot| {
                        slot.last_funding_reconcile_attempt_ms = Some(ts);
                    });
                    if reconcile_real_funding_payments_inner(
                        &deps.exec.sync,
                        inst,
                        &mut state,
                        &sym_a,
                        &sym_b,
                        Some(&MixedIntervalReconcileCtx {
                            catalog: &deps.exec.catalog,
                            cur_row,
                            notional_usd,
                            ts_ms: ts,
                        }),
                    )
                    .await
                    {
                        cache.with_slot_mut(&inst.id, |slot| {
                            slot.last_funding_reconcile_bucket = Some(cur_bucket);
                        });
                    }
                }
                legs.accrued_funding_usd = state.accrued_funding_usd;
                legs.settled_funding_usd = Some(
                    compute_effective_settled_funding_usd(&SettledFundingCtx {
                        state: &state,
                        inst,
                        catalog: &deps.exec.catalog,
                        sym_a: &sym_a,
                        sym_b: &sym_b,
                        cur_row,
                        notional_usd,
                        ts,
                    })
                    .filter(|v| v.is_finite())
                    .unwrap_or(0.0),
                );
                let has_better_candidate = cur_row.is_some_and(|cur| {
                    report.rows.iter().any(|r| {
                        r.tradable
                            && !r.symbol.eq_ignore_ascii_case(&base_sym)
                            && (!cur.tradable || r.rank_score > cur.rank_score)
                    })
                });
                legs.elastic_tp_bps = cur_row.map(|r| {
                    if has_better_candidate {
                        r.elastic_tp_bps
                    } else {
                        r.elastic_tp_bps * 1.5
                    }
                });
                cache.with_slot_mut(&inst.id, |slot| {
                    slot.last_effective_elastic_tp_bps = legs.elastic_tp_bps;
                });
                legs.auto_hold_min = cur_row.map(|r| r.auto_hold_min);
                legs.auto_hold_max = cur_row.map(|r| r.auto_hold_max);
                // Compute cross-leg adverse basis divergence (%) relative to entry prices.
                legs.adverse_basis_pct = {
                    let (ea, eb) = observe_leg_entry_prices(deps, inst, &sym_a, &sym_b);
                    let (ma, mb) = resolve_leg_mark_prices(deps, inst, &sym_a, &sym_b, legs.mark_px);
                    match (ea, eb, state.direction) {
                        (Some(ea), Some(eb), Some(dir))
                            if ea.is_finite() && eb.is_finite() && ea > 0.0 && eb > 0.0
                                && ma.is_finite() && mb.is_finite() && ma > 0.0 && mb > 0.0 =>
                        {
                            let mid_e = 0.5 * (ea + eb);
                            let mid_m = 0.5 * (ma + mb);
                            let entry_b = (eb - ea) / mid_e;
                            let now_b = (mb - ma) / mid_m;
                            let adv = match dir {
                                DirectionChoice::LongAShortB => (now_b - entry_b) * 100.0,
                                DirectionChoice::ShortALongB => (entry_b - now_b) * 100.0,
                            };
                            (adv.is_finite() && adv > 0.0).then_some(adv)
                        }
                        _ => None,
                    }
                };
                // Compute pay/receive settlement clocks strictly from HELD `state.direction`
                // (never `cur_row.direction`, which flips when funding reverses!).
                let (held_recv_ms, held_pay_ms) = if let Some(r) = cur_row {
                    if direction_matches(state.direction, &r.direction) {
                        (r.recv_next_funding_ms, r.pay_next_funding_ms)
                    } else {
                        (r.pay_next_funding_ms, r.recv_next_funding_ms)
                    }
                } else {
                    (None, None)
                };
                legs.pay_next_funding_ms = held_pay_ms;
                let holder_hourly_usd = current_gross_apr_pct
                    .filter(|v| v.is_finite())
                    .map(|g| (legs.qty_a.abs() * legs.mark_px) * (g / 100.0) / 8_760.0)
                    .unwrap_or(0.0);
                legs.arbiter_preempt_justified = deps
                    .pair_leases
                    .check_preempt_offer_at(
                        &inst.leg_a.account_id,
                        &inst.leg_b.account_id,
                        &inst.id,
                        holder_hourly_usd,
                        ts,
                    )
                    .is_some();
                legs.next_settlement_carry_bps = cur_row.and_then(|r| {
                    compute_next_settlement_carry_bps(
                        &deps.exec.catalog,
                        inst,
                        &sym_a,
                        &sym_b,
                        state.direction,
                        r,
                    )
                });
                let eff_recv_ms = held_recv_ms.or(next_funding_time_ms);
                cache.with_slot_mut(&inst.id, |slot| {
                    slot.last_non_flat_pnl =
                        Some((legs.unrealized_pnl_usd, legs.est_round_trip_cost_usd));
                });
                update_stats_rotation_live(
                    deps,
                    &inst.id,
                    crate::strategy::RotationLiveSummary {
                        phase: canonical_status_phase(state.phase).to_string(),
                        accrued_funding_usd: state.accrued_funding_usd,
                        opened_at_ms: state.opened_at_ms,
                        net_apr_pct: current_net_apr_pct,
                        next_funding_time_ms: eff_recv_ms,
                        rate_a_1h_bps: cur_row.map(|r| r.rate_a_1h_bps),
                        rate_b_1h_bps: cur_row.map(|r| r.rate_b_1h_bps),
                        corridor_lower_px: corridor.map(|c| c.lower_close_px),
                        corridor_upper_px: corridor.map(|c| c.upper_close_px),
                    },
                );
                next_funding_time_ms = eff_recv_ms;
            }

            let prev_direction = state.direction;
            let prev_opened_at = state.opened_at_ms;
            let mut pre_step_state = state.clone();
            let (s_next, cmds) = step(
                &state,
                RotationEvent::HoldingTick {
                    now_ms: ts,
                    legs,
                    step_a,
                    step_b,
                    corridor,
                    current_gross_apr_pct,
                    current_net_apr_pct,
                    next_funding_time_ms,
                    switch_migration_justified,
                },
                &params,
            );
            state = s_next;
            persist_and_cache(deps, cache, inst, &state, ts).await;

            for cmd in cmds {
                match cmd {
                    RotationCommand::SyncProtect => {
                        sync_protect_orders(deps, cache, inst, &mut state, &params).await;
                    }
                    RotationCommand::StartClose { reason, urgent } => {
                        let detail = state.last_reason.as_deref().unwrap_or(&reason);
                        deps.exec.bus.log(
                            "info",
                            "策略",
                            format!(
                                "[触发平仓] {}/{} {}：{}",
                                inst.leg_a.exchange_id, inst.leg_b.exchange_id, base_sym, detail
                            ),
                        );
                        if !urgent {
                            let long_a = state.direction == Some(DirectionChoice::LongAShortB);
                            let ring_key = format!("{}:{}", inst.id, base_sym);
                            let exit_dec = cache.with_slot(&inst.id, |slot| {
                                slot.and_then(|s| s.rings.get(&ring_key)).map(|ring| {
                                    ring.evaluate_exit(
                                        ts,
                                        state.wait_started_ms.unwrap_or(ts),
                                        long_a,
                                        params.exit_edge_bps,
                                        params.timing_timeout_min,
                                    )
                                })
                            });
                            if let Some(TimingDecision::Wait {
                                edge_bps,
                                needed_bps,
                            }) = exit_dec
                            {
                                let detail = state.last_reason.as_deref().unwrap_or(&reason);
                                update_stats_note(
                                    deps,
                                    &inst.id,
                                    &format!(
                                        "等待平仓基差 ({:.2}/{:.2} bps): {detail}",
                                        edge_bps, needed_bps
                                    ),
                                    ts,
                                );
                                persist_and_cache(deps, cache, inst, &state, ts).await;
                                return;
                            }
                        }
                        run_close(
                            deps,
                            cache,
                            inst,
                            &mut state,
                            &RunCloseCtx {
                                params: &params,
                                base_sym: &base_sym,
                                sym_a: &sym_a,
                                sym_b: &sym_b,
                                fees_a: (taker_a, maker_a),
                                fees_b: (taker_b, maker_b),
                                reason: &reason,
                                urgent,
                            },
                        )
                        .await;
                    }
                    RotationCommand::ReconcileOrphan { reason } => {
                        run_reconcile(
                            deps,
                            cache,
                            inst,
                            &mut state,
                            &RunReconcileCtx {
                                params: &params,
                                sym_a: &sym_a,
                                sym_b: &sym_b,
                                reason: &reason,
                            },
                        )
                        .await;
                    }
                    RotationCommand::RecordCycle { reason } => {
                        let now = now_ms();
                        complete_rotation_close(
                            deps,
                            cache,
                            inst,
                            &mut pre_step_state,
                            &RotationCloseCtx {
                                params: &params,
                                fees_a: (taker_a, maker_a),
                                fees_b: (taker_b, maker_b),
                                base_sym: &base_sym,
                                sym_a: &sym_a,
                                sym_b: &sym_b,
                                prev_direction,
                                prev_opened_at,
                                mark_px: legs.mark_px,
                                fallback_cached_pnl: None,
                                reason: &reason,
                                urgent: false,
                                now,
                                cancel_open_orders: true,
                            },
                        )
                        .await;
                        state.unreconciled_pnl = pre_step_state.unreconciled_pnl;
                        state.fee_drift_warning = pre_step_state.fee_drift_warning.clone();
                        if pre_step_state.last_close_loss_exit {
                            let key = base_sym.to_uppercase();
                            let entry = state.symbol_cooldowns.entry(key).or_default();
                            entry.consecutive_stops = entry.consecutive_stops.saturating_add(1);
                            let shift = entry.consecutive_stops.saturating_sub(1).min(3);
                            let backoff_ms = super::state_machine::SYMBOL_BACKOFF_BASE_MS
                                .saturating_mul(1i64 << shift);
                            entry.blocked_until_ms = now.saturating_add(backoff_ms);
                            state.last_close_loss_exit = true;
                        }
                        if pre_step_state.last_close_loss_exit
                            || state.unreconciled_pnl
                            || state.fee_drift_warning.is_some()
                        {
                            let _ = persist_state_if_dirty(
                                &deps.db,
                                cache,
                                &inst.id,
                                inst.record_only,
                                &state,
                                now,
                            )
                            .await;
                        }
                    }
                    _ => {}
                }
            }
        }

        RotationPhase::Closing => {
            if let Some(base_sym) = state.active_symbol.clone() {
                let Some((sym_a, sym_b)) =
                    resolve_leg_symbols_or_pause(deps, cache, inst, &mut state, &base_sym, ts).await
                else {
                    return;
                };
                replace_pair_streams(deps, inst, &sym_a, &sym_b);
                let mut reason = state
                    .close_reason
                    .clone()
                    .unwrap_or_else(|| "signal_close".into());
                let detail_reason = state
                    .last_reason
                    .clone()
                    .unwrap_or_else(|| "继续执行平仓".into());
                let mut urgent = state.close_urgent;
                if !urgent {
                    let (step_a, step_b) = leg_step_sizes(deps, inst, &sym_a, &sym_b);
                    let caps = venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id);
                    let rt_fee_bps = cache
                        .with_slot(&inst.id, |slot| {
                            slot.and_then(|s| s.last_cur_row.as_ref())
                                .map(|r| r.round_trip_fee_bps)
                        })
                        .unwrap_or_else(|| {
                            fallback_round_trip_fee_bps_with_caps(
                                (taker_a, maker_a),
                                (taker_b, maker_b),
                                caps,
                            )
                        });
                    let legs = observe_legs(
                        deps,
                        inst,
                        &sym_a,
                        &sym_b,
                        rt_fee_bps,
                        None,
                        state.accrued_funding_usd,
                    );
                    if legs.both_flat(step_a, step_b) || !legs.is_hedged(step_a, step_b) {
                        if any_leg_in_grace(deps, inst) {
                            return;
                        }
                        let Some(auth_legs) =
                            fetch_authoritative_observed_legs(deps, inst, &sym_a, &sym_b, &legs)
                                .await
                        else {
                            return;
                        };
                        match decide_pre_close_legs(auth_legs, step_a, step_b) {
                            PreCloseLegsDecision::ProceedTwoLegClose => {}
                            PreCloseLegsDecision::CompleteClose => {
                                cache.with_slot_mut(&inst.id, reset_close_maker_state);
                                let prev_direction = state.direction;
                                let prev_opened_at = state.opened_at_ms;
                                let now = now_ms();
                                complete_rotation_close(
                                    deps,
                                    cache,
                                    inst,
                                    &mut state,
                                    &RotationCloseCtx {
                                        params: &params,
                                        fees_a: (taker_a, maker_a),
                                        fees_b: (taker_b, maker_b),
                                        base_sym: &base_sym,
                                        sym_a: &sym_a,
                                        sym_b: &sym_b,
                                        prev_direction,
                                        prev_opened_at,
                                        mark_px: auth_legs.mark_px,
                                        fallback_cached_pnl: None,
                                        reason: &reason,
                                        urgent,
                                        now,
                                        cancel_open_orders: true,
                                    },
                                )
                                .await;
                                step_and_persist(
                                    deps,
                                    cache,
                                    inst,
                                    &mut state,
                                    RotationEvent::CloseCompleted {
                                        now_ms: now,
                                        reason: reason.clone(),
                                    },
                                    &params,
                                    now,
                                )
                                .await;
                                return;
                            }
                            PreCloseLegsDecision::ImbalanceDetected => {
                                cache.with_slot_mut(&inst.id, reset_close_maker_state);
                                let now = now_ms();
                                let imb_reason = format!(
                                    "平仓等待期检测到双腿不对称/单腿残留持仓 (A={:.6}, B={:.6})，进入单腿修复",
                                    auth_legs.qty_a, auth_legs.qty_b
                                );
                                step_and_persist(
                                    deps,
                                    cache,
                                    inst,
                                    &mut state,
                                    RotationEvent::ImbalanceDetected {
                                        now_ms: now,
                                        reason: imb_reason,
                                    },
                                    &params,
                                    now,
                                )
                                .await;
                                return;
                            }
                        }
                    }

                    // P1-2(c): Keep funding accrued and last_non_flat_pnl fresh during the wait window
                    // so external/TP-SL closes never settle against stale 30m-old values.
                    let cur_row_owned = evaluate_single_rotation_symbol_from_catalog(
                        &RotationSignalCtx {
                            catalog: &deps.exec.catalog,
                            bus: &deps.exec.bus,
                            streams: Some(&deps.exec.streams),
                            exchange_a: &inst.leg_a.exchange_id,
                            exchange_b: &inst.leg_b.exchange_id,
                            params: &params,
                            fees_a: Some((taker_a, maker_a)),
                            fees_b: Some((taker_b, maker_b)),
                            now_ms: ts,
                            pin_symbol: Some(&base_sym),
                        },
                        &base_sym,
                    );
                    let cur_row = cur_row_owned.as_ref();
                    let notional_usd = position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
                    if !legs.both_flat(step_a, step_b) {
                        let interval_ms = resolve_state_funding_interval_ms(
                            &deps.exec.catalog,
                            inst,
                            &state,
                            Some(&sym_a),
                            Some(&sym_b),
                        );
                        accrue_hourly_funding_with_interval(
                            &mut state,
                            ts,
                            notional_usd,
                            legs.mark_px,
                            cur_row,
                            interval_ms,
                        );
                        cache.with_slot_mut(&inst.id, |slot| {
                            slot.last_non_flat_pnl =
                                Some((legs.unrealized_pnl_usd, legs.est_round_trip_cost_usd));
                        });
                    }
                    let current_gross_apr_pct = cur_row.map(|r| {
                        if direction_matches(state.direction, &r.direction) {
                            r.gross_apr_pct
                        } else {
                            -r.gross_apr_pct
                        }
                    });
                    let corridor =
                        build_corridor_for_holding(deps, inst, &state, &sym_a, &sym_b, &params);
                    let esc_corridor =
                        should_escalate_closing_to_urgent(urgent, legs.mark_px, corridor.as_ref());
                    let esc_funding =
                        should_escalate_closing_funding_to_urgent(urgent, current_gross_apr_pct);
                    if esc_corridor || esc_funding {
                        urgent = true;
                        state.close_urgent = true;
                        let esc_detail = if esc_corridor {
                            reason = "corridor_breach".into();
                            format!("平仓等待期触及平仓走廊，升级紧急平仓: {detail_reason}")
                        } else {
                            reason = "negative_funding".into();
                            let apr_val = current_gross_apr_pct.unwrap_or(0.0);
                            format!(
                                "平仓等待期出现严重负费率 (APR {apr_val:.1}% < -20%)，升级紧急平仓: {detail_reason}"
                            )
                        };
                        state.close_reason = Some(reason.clone());
                        state.last_reason = Some(esc_detail.clone());
                        deps.exec.bus.log(
                            "warn",
                            "策略",
                            format!(
                                "[紧急平仓] {}/{} {}：{}",
                                inst.leg_a.exchange_id,
                                inst.leg_b.exchange_id,
                                base_sym,
                                esc_detail
                            ),
                        );
                        persist_and_cache(deps, cache, inst, &state, ts).await;
                    }
                }
                if !urgent {
                    let long_a = state.direction == Some(DirectionChoice::LongAShortB);
                    let ring_key = format!("{}:{}", inst.id, base_sym);
                    let pair_key = rotation_basis_pair_key(
                        &inst.leg_a.exchange_id,
                        &sym_a,
                        &inst.leg_b.exchange_id,
                        &sym_b,
                    );
                    let live_basis = {
                        let book_a = deps.exec.bus.get_book(&inst.leg_a.exchange_id, &sym_a);
                        let book_b = deps.exec.bus.get_book(&inst.leg_b.exchange_id, &sym_b);
                        let close_bbo = match (book_a.as_deref(), book_b.as_deref()) {
                            (Some(ba), Some(bb)) => {
                                let pa = if long_a {
                                    ba.bids.first().map(|l| l.0)
                                } else {
                                    ba.asks.first().map(|l| l.0)
                                };
                                let pb = if long_a {
                                    bb.asks.first().map(|l| l.0)
                                } else {
                                    bb.bids.first().map(|l| l.0)
                                };
                                match (pa, pb) {
                                    (Some(a), Some(b)) if a > 0.0 && b > 0.0 => basis_bps(a, b),
                                    _ => None,
                                }
                            }
                            _ => None,
                        };
                        close_bbo.or_else(|| {
                            match (
                                deps.exec
                                    .catalog
                                    .get_quote_px(&inst.leg_a.exchange_id, &sym_a),
                                deps.exec
                                    .catalog
                                    .get_quote_px(&inst.leg_b.exchange_id, &sym_b),
                            ) {
                                (Some(pa), Some(pb)) if pa > 0.0 && pb > 0.0 => basis_bps(pa, pb),
                                _ => None,
                            }
                        })
                    };
                    // P1-2(b): Hydrate empty BasisMidlineRing from SQLite after restart before
                    // evaluating the exit basis timing gate.
                    if let Some(b) = live_basis {
                        hydrate_and_record_basis(
                            deps,
                            cache,
                            &BasisPersistCtx {
                                strategy_id: &inst.id,
                                ring_key: &ring_key,
                                pair_key: &pair_key,
                                window_hours: params.basis_window_hours,
                                ts_ms: ts,
                                basis_bps: b,
                            },
                        )
                        .await;
                    } else if !cache
                        .with_slot(&inst.id, |slot| {
                            slot.is_some_and(|s| s.rings.contains_key(&ring_key))
                        })
                    {
                        let db = Arc::clone(&deps.db);
                        let pk = pair_key.clone();
                        let lookback_ms =
                            (params.basis_window_hours.clamp(0.5, 48.0) * 3_600_000.0) as i64;
                        let since_ms = ts.saturating_sub(lookback_ms);
                        let hist = tokio::task::spawn_blocking(move || {
                            load_rotation_basis_history(&db, &pk, since_ms)
                        })
                        .await
                        .unwrap_or_default();
                        cache.with_slot_mut(&inst.id, |slot| {
                            slot.rings.entry(ring_key.clone()).or_insert_with(|| {
                                let mut r = BasisMidlineRing::new(params.basis_window_hours);
                                r.hydrate(&hist);
                                r
                            });
                        });
                    }
                    let wait_started = ensure_closing_wait_started(&mut state, ts);
                    let eff_timing_timeout_min = params.timing_timeout_min;
                    let exit_dec = cache.with_slot(&inst.id, |slot| {
                        slot.and_then(|s| s.rings.get(&ring_key)).map(|ring| {
                            ring.evaluate_exit(
                                ts,
                                wait_started,
                                long_a,
                                params.exit_edge_bps,
                                eff_timing_timeout_min,
                            )
                        })
                    });
                    if let Some(TimingDecision::Wait {
                        edge_bps,
                        needed_bps,
                    }) = exit_dec
                    {
                        sync_protect_orders(deps, cache, inst, &mut state, &params).await;
                        update_stats_note(
                            deps,
                            &inst.id,
                            &format!(
                                "等待平仓基差 ({:.2}/{:.2} bps): {detail_reason}",
                                edge_bps, needed_bps
                            ),
                            ts,
                        );
                        persist_and_cache(deps, cache, inst, &state, ts).await;
                        return;
                    }
                    // Before executing a non-urgent voluntary close (including after TimeoutExecute),
                    // re-evaluate live executable L2 close PnL; revert to Holding if criteria no longer hold.
                    let is_voluntary_close = matches!(
                        reason.as_str(),
                        "take_profit" | "migration_switch" | "arbiter_preempt" | "stale_yield_escape"
                    );
                    if is_voluntary_close {
                        let mut recheck_legs = observe_legs(
                            deps,
                            inst,
                            &sym_a,
                            &sym_b,
                            0.0,
                            None,
                            state.accrued_funding_usd,
                        );
                        let caps =
                            venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id);
                        let (cached_row, cached_eff_tp) = cache.with_slot(&inst.id, |slot| {
                            let row = slot.and_then(|s| s.last_cur_row.clone()).filter(|r| {
                                r.symbol.eq_ignore_ascii_case(&sym_a)
                                    || r.symbol.eq_ignore_ascii_case(state.active_symbol.as_deref().unwrap_or(""))
                            });
                            let eff_tp = if row.is_some() {
                                slot.and_then(|s| s.last_effective_elastic_tp_bps)
                            } else {
                                None
                            };
                            (row, eff_tp)
                        });
                        let cur_row: Option<&super::signal::RotationSignalRow> = cached_row.as_ref();
                        let rt_fee_bps = cur_row.map(|r| r.round_trip_fee_bps).unwrap_or_else(|| {
                            fallback_round_trip_fee_bps_with_caps(
                                (taker_a, maker_a),
                                (taker_b, maker_b),
                                caps,
                            )
                        });
                        let entry_fee_usd = state
                            .entry_fee_usd
                            .filter(|v| v.is_finite())
                            .unwrap_or_else(|| {
                                position_notional_usd(
                                    recheck_legs.qty_a,
                                    recheck_legs.qty_b,
                                    recheck_legs.mark_px,
                                ) * (0.5 * rt_fee_bps / 10_000.0)
                            });
                        attach_executable_close_pnl(
                            &AttachClosePnlCtx {
                                deps,
                                inst,
                                sym_a: &sym_a,
                                sym_b: &sym_b,
                                taker_fee_a: taker_a,
                                taker_fee_b: taker_b,
                                entry_fee_usd,
                                now_ms: ts,
                            },
                            &mut recheck_legs,
                        );
                        let recheck_notional = if recheck_legs.qty_a.abs() > 0.0
                            && recheck_legs.mark_px.is_finite()
                            && recheck_legs.mark_px > 0.0
                        {
                            recheck_legs.qty_a.abs() * recheck_legs.mark_px
                        } else {
                            position_notional_usd(
                                recheck_legs.qty_a,
                                recheck_legs.qty_b,
                                recheck_legs.mark_px,
                            )
                        };
                        let exit_funding_usd = compute_effective_settled_funding_usd(
                            &SettledFundingCtx {
                                state: &state,
                                inst,
                                catalog: &deps.exec.catalog,
                                sym_a: &sym_a,
                                sym_b: &sym_b,
                                cur_row,
                                notional_usd: recheck_notional,
                                ts,
                            },
                        )
                        .filter(|v| v.is_finite())
                        .unwrap_or(0.0);
                        let buffer_usd = recheck_notional * (params.tp_buffer_bps / 10_000.0);
                        let preempt_offer_still_valid = if reason == "arbiter_preempt" {
                            let holder_hourly_usd = cur_row
                                .map(|r| {
                                    if direction_matches(state.direction, &r.direction) {
                                        r.gross_apr_pct
                                    } else {
                                        -r.gross_apr_pct
                                    }
                                })
                                .filter(|v| v.is_finite())
                                .map(|g| recheck_notional * (g / 100.0) / 8_760.0)
                                .unwrap_or(0.0);
                            deps.pair_leases
                                .check_preempt_offer_at(
                                    &inst.leg_a.account_id,
                                    &inst.leg_b.account_id,
                                    &inst.id,
                                    holder_hourly_usd,
                                    ts,
                                )
                                .is_some()
                        } else {
                            true
                        };
                        let still_valid = preempt_offer_still_valid
                            && match (
                                recheck_legs.has_executable_close_pnl,
                                recheck_legs.executable_close_pnl_usd,
                            ) {
                                (true, Some(exec_pnl)) if exec_pnl.is_finite() => {
                                    let net_after_costs = exec_pnl + exit_funding_usd;
                                    let real_net = net_after_costs - buffer_usd;
                                    if reason == "take_profit" {
                                        if params.take_profit_min_usd > 0.0 {
                                            real_net >= params.take_profit_min_usd
                                        } else {
                                            let net_gain_bps = if recheck_notional > 0.0 {
                                                net_after_costs / recheck_notional * 10_000.0
                                            } else {
                                                0.0
                                            };
                                            let effective_tp_bps = cached_eff_tp
                                                .or_else(|| cur_row.map(|r| r.elastic_tp_bps));
                                            real_net >= 0.0
                                                && effective_tp_bps.is_some_and(|tp| {
                                                    tp.is_finite()
                                                        && tp > 0.0
                                                        && net_gain_bps >= tp
                                                })
                                        }
                                    } else {
                                        real_net >= 0.0
                                    }
                                }
                                _ => false,
                            };
                        if !still_valid {
                            let revert_reason = format!(
                                "平仓前 L2 复核 ({reason}) 未再满足盈利/保本门槛，撤回平仓恢复持仓"
                            );
                            cache.with_slot_mut(&inst.id, |slot| {
                                slot.last_revert_ms = Some(ts);
                                reset_close_maker_state(slot);
                            });
                            let (s_rev, rev_cmds) = step(
                                &state,
                                RotationEvent::RevertClosingToHolding {
                                    now_ms: ts,
                                    reason: revert_reason.clone(),
                                },
                                &params,
                            );
                            state = s_rev;
                            persist_and_cache(deps, cache, inst, &state, ts).await;
                            for rc in rev_cmds {
                                match rc {
                                    RotationCommand::Log(msg) => {
                                        deps.exec.bus.log("info", "策略", msg);
                                    }
                                    RotationCommand::SyncProtect => {
                                        sync_protect_orders(deps, cache, inst, &mut state, &params)
                                            .await;
                                    }
                                    _ => {}
                                }
                            }
                            return;
                        }
                    }
                }
                run_close(
                    deps,
                    cache,
                    inst,
                    &mut state,
                    &RunCloseCtx {
                        params: &params,
                        base_sym: &base_sym,
                        sym_a: &sym_a,
                        sym_b: &sym_b,
                        fees_a: (taker_a, maker_a),
                        fees_b: (taker_b, maker_b),
                        reason: &reason,
                        urgent,
                    },
                )
                .await;
            } else {
                reset_to_idle_and_persist(deps, cache, inst, &mut state, ts).await;
            }
        }

        RotationPhase::Reconciling => {
            if let Some(base_sym) = state.active_symbol.clone() {
                let Some((sym_a, sym_b)) =
                    resolve_leg_symbols_or_pause(deps, cache, inst, &mut state, &base_sym, ts).await
                else {
                    return;
                };
                replace_pair_streams(deps, inst, &sym_a, &sym_b);
                let reason = state
                    .last_reason
                    .clone()
                    .unwrap_or_else(|| "单腿修复".into());
                run_reconcile(
                    deps,
                    cache,
                    inst,
                    &mut state,
                    &RunReconcileCtx {
                        params: &params,
                        sym_a: &sym_a,
                        sym_b: &sym_b,
                        reason: &reason,
                    },
                )
                .await;
            } else {
                tracing::error!(
                    "[rotation] 策略 {} 处于 Reconciling 但 active_symbol 为空，fail-closed 暂停保护",
                    inst.id
                );
                fail_closed_reconciling_without_symbol(&mut state);
                persist_and_cache(deps, cache, inst, &state, ts).await;
            }
        }

        RotationPhase::Opening => {
            if let Some(base_sym) = state.active_symbol.clone() {
                if any_leg_in_grace(deps, inst) {
                    return;
                }
                let Some((sym_a, sym_b)) =
                    resolve_leg_symbols_or_pause(deps, cache, inst, &mut state, &base_sym, ts).await
                else {
                    return;
                };
                const OPENING_CANCEL_WAIT_CAP_MS: i64 = 120_000;
                let (step_a, step_b) = leg_step_sizes(deps, inst, &sym_a, &sym_b);
                let all_cancels_ok =
                    cancel_both_legs_open_orders_checked(deps, inst, &sym_a, &sym_b, false).await;
                let base_legs = observe_legs(deps, inst, &sym_a, &sym_b, 0.0, None, 0.0);
                let auth_legs =
                    fetch_authoritative_observed_legs(deps, inst, &sym_a, &sym_b, &base_legs).await;
                let mut decision =
                    decide_opening_recovery(false, auth_legs, all_cancels_ok, step_a, step_b);
                let mut abort_reason = "重启恢复时双腿均无持仓";
                let timed_out_ms = cache.with_slot_mut(&inst.id, |slot| {
                    update_opening_cancel_wait(
                        &mut slot.opening_cancel_wait_since_ms,
                        &decision,
                        auth_legs.is_some(),
                        all_cancels_ok,
                        ts,
                        OPENING_CANCEL_WAIT_CAP_MS,
                    )
                });
                if let Some(elapsed) = timed_out_ms {
                    tracing::warn!(
                        strategy_id = %inst.id,
                        symbol = %base_sym,
                        elapsed_ms = elapsed,
                        "开仓恢复撤单超时（仍双腿空仓，已释放锁仓；请核实交易所无残留挂单）"
                    );
                    decision = OpeningRecoveryDecision::OpenAborted;
                    abort_reason = "开仓恢复撤单超时（仍双腿空仓，已释放锁仓，请核实交易所无残留挂单）";
                }
                let ev = match decision {
                    OpeningRecoveryDecision::Wait => return,
                    OpeningRecoveryDecision::OpenCompleted {
                        anchor_px,
                        filled_qty,
                    } => RotationEvent::OpenCompleted {
                        now_ms: ts,
                        anchor_px,
                        filled_qty,
                    },
                    OpeningRecoveryDecision::OpenAborted => {
                        cache.with_slot_mut(&inst.id, |slot| {
                            slot.opening_cancel_wait_since_ms = None;
                        });
                        clear_active_symbol_and_invalidate(deps, inst);
                        RotationEvent::OpenAborted {
                            now_ms: ts,
                            reason: abort_reason.into(),
                        }
                    }
                    OpeningRecoveryDecision::ImbalanceDetected => {
                        RotationEvent::ImbalanceDetected {
                            now_ms: ts,
                            reason: "重启恢复检测到单腿持仓".into(),
                        }
                    }
                };
                let cmds = step_and_persist(deps, cache, inst, &mut state, ev, &params, ts).await;
                if cmds
                    .iter()
                    .any(|c| matches!(c, RotationCommand::SyncProtect))
                {
                    sync_protect_orders(deps, cache, inst, &mut state, &params).await;
                }
                return;
            }
            reset_to_idle_and_persist(deps, cache, inst, &mut state, ts).await;
        }
    }
}

fn position_notional_usd(qty_a: f64, qty_b: f64, mark_px: f64) -> f64 {
    if !mark_px.is_finite() || mark_px <= 0.0 {
        return 0.0;
    }
    let qa = qty_a.abs();
    let qb = qty_b.abs();
    let qty = if qa > 0.0 && qb > 0.0 {
        qa.min(qb)
    } else {
        qa.max(qb)
    };
    qty * mark_px
}

fn fallback_round_trip_fee_bps_with_caps(
    fees_a: (f64, f64),
    fees_b: (f64, f64),
    caps: (bool, bool),
) -> f64 {
    let (one_a, one_b) = entry_leg_fee_rates_with_caps(fees_a, fees_b, caps);
    2.0 * (one_a + one_b) * 10_000.0
}

fn compute_est_round_trip_cost_usd(
    qty_a: f64,
    qty_b: f64,
    mark_px: f64,
    round_trip_fee_bps: f64,
    depth_cost_bps: Option<f64>,
) -> f64 {
    let notional = position_notional_usd(qty_a, qty_b, mark_px);
    let safe_depth_bps = depth_cost_bps
        .filter(|v| v.is_finite() && *v >= 0.0)
        .unwrap_or(0.0);
    let total_bps = round_trip_fee_bps + safe_depth_bps;
    notional * (total_bps / 10_000.0)
}

/// Remaining one-way exit cost (half of round-trip fees + depth) used in `HoldingTick`
/// because entry slippage is already baked into live `unrealized_pnl_usd`.
fn compute_est_exit_cost_usd(
    qty_a: f64,
    qty_b: f64,
    mark_px: f64,
    round_trip_fee_bps: f64,
    depth_cost_bps: Option<f64>,
) -> f64 {
    0.5 * compute_est_round_trip_cost_usd(qty_a, qty_b, mark_px, round_trip_fee_bps, depth_cost_bps)
}

fn direction_matches(state_dir: Option<DirectionChoice>, row_dir: &str) -> bool {
    match state_dir {
        Some(DirectionChoice::LongAShortB) => row_dir == "longAShortB",
        Some(DirectionChoice::ShortALongB) => row_dir == "shortALongB",
        None => true,
    }
}

/// Annualized net APR (%) for holding the opposite direction of `r`.
/// Uses `r.diffusion_horizon_hours.max(1.0)` via `funding::annualized_net_apr_pct`
/// so a tiny `optimal_hold_hours` cannot blow up the cost amortization term.
pub(crate) fn opposite_direction_net_apr_pct(r: &RotationSignalRow) -> f64 {
    let eff_cost = if r.effective_cost_bps.is_finite() && r.effective_cost_bps > 0.0 {
        r.effective_cost_bps
    } else {
        r.round_trip_fee_bps
    };
    let horizon_h = r.diffusion_horizon_hours.max(1.0);
    let opp_expected_net_bps = -r.gross_apr_pct / 87.60 * horizon_h - eff_cost;
    crate::strategy::funding::annualized_net_apr_pct(opp_expected_net_bps, horizon_h)
}

#[inline]
fn funding_bucket_for_interval(ts_ms: i64, interval_ms: i64) -> i64 {
    let iv = if interval_ms > 0 {
        interval_ms
    } else {
        DEFAULT_FUNDING_INTERVAL_MS
    };
    ts_ms.div_euclid(iv)
}

fn resolve_state_funding_interval_ms(
    catalog: &crate::market::catalog::MarketCatalog,
    inst: &StrategyInstance,
    state: &RotationState,
    sym_a: Option<&str>,
    sym_b: Option<&str>,
) -> i64 {
    match (
        sym_a.or(state.leg_a_symbol.as_deref()),
        sym_b.or(state.leg_b_symbol.as_deref()),
    ) {
        (Some(a), Some(b)) => funding_interval_ms(Some(resolve_pair_funding_interval_hours(
            catalog,
            &inst.leg_a.exchange_id,
            a,
            &inst.leg_b.exchange_id,
            b,
        ))),
        _ => DEFAULT_FUNDING_INTERVAL_MS,
    }
}

#[cfg(test)]
fn accrue_hourly_funding(
    state: &mut RotationState,
    ts: i64,
    notional_usd: f64,
    mark_px: f64,
    cur_row: Option<&RotationSignalRow>,
) {
    accrue_hourly_funding_with_interval(
        state,
        ts,
        notional_usd,
        mark_px,
        cur_row,
        DEFAULT_FUNDING_INTERVAL_MS,
    );
}

fn accrue_hourly_funding_with_interval(
    state: &mut RotationState,
    ts: i64,
    notional_usd: f64,
    mark_px: f64,
    cur_row: Option<&RotationSignalRow>,
    interval_ms: i64,
) {
    let cur_bucket = funding_bucket_for_interval(ts, interval_ms);
    let Some(last_ts) = state.last_funding_ts_ms else {
        state.last_funding_bucket = Some(cur_bucket);
        state.last_funding_ts_ms = Some(ts);
        return;
    };
    // Strictly monotonic continuous tick-delta accrual: tracks real-time continuously
    // changing funding rates on every tick without waiting for an integer UTC hour bucket.
    if ts <= last_ts {
        return;
    }
    if let Some(row) = cur_row {
        if mark_px.is_finite() && mark_px > 0.0 && notional_usd.is_finite() && notional_usd > 0.0 {
            let hours = ((ts - last_ts) as f64 / 3_600_000.0).clamp(0.0, 24.0);
            let sign = if direction_matches(state.direction, &row.direction) {
                1.0
            } else {
                -1.0
            };
            let delta = notional_usd * (row.gross_spread_1h_bps / 10_000.0) * hours * sign;
            if delta.is_finite() {
                state.accrued_funding_usd += delta;
            }
            state.last_funding_bucket = Some(cur_bucket);
            state.last_funding_ts_ms = Some(ts);
        }
    }
}

fn ensure_closing_wait_started(state: &mut RotationState, ts: i64) -> i64 {
    if state.wait_started_ms.is_none() {
        state.wait_started_ms = Some(ts);
    }
    state.wait_started_ms.unwrap_or(ts)
}

fn has_closed_tranches(state: &RotationState) -> bool {
    state.closed_tranche_notional_usd > 0.0
        || state.closed_tranche_fee_usd != 0.0
        || state.closed_tranche_pnl_usd != 0.0
}

fn accumulate_closed_tranche(
    state: &mut RotationState,
    tranche_notional_usd: f64,
    tranche_fee_usd: f64,
    tranche_pnl_usd: f64,
) {
    if tranche_notional_usd.is_finite() && tranche_notional_usd > 0.0 {
        state.closed_tranche_notional_usd += tranche_notional_usd;
    }
    if tranche_fee_usd.is_finite() {
        state.closed_tranche_fee_usd += tranche_fee_usd;
    }
    if tranche_pnl_usd.is_finite() {
        state.closed_tranche_pnl_usd += tranche_pnl_usd;
    }
}

/// Single canonical entry point for recording any partially closed rotation tranche:
/// accumulates tranche notional/fee/PnL AND accrues funding over `[last_funding_ts_ms, now]`
/// against the FULL `pre_close_notional_usd` (closed tranche + remaining open position)
/// before advancing `last_funding_ts_ms`, so remaining open notional never loses funding.
fn record_closed_tranche_with_funding(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    state: &mut RotationState,
    ctx: &ClosedTrancheFundingCtx<'_>,
) {
    let ClosedTrancheFundingCtx {
        params,
        fees_a,
        fees_b,
        base_sym,
        pre_close_notional_usd,
        tranche_notional_usd,
        tranche_fee_usd,
        tranche_pnl_usd,
        mark_px,
        now,
    } = *ctx;
    accumulate_closed_tranche(
        state,
        tranche_notional_usd,
        tranche_fee_usd,
        tranche_pnl_usd,
    );
    let funding_notional = if pre_close_notional_usd.is_finite() && pre_close_notional_usd > 0.0 {
        pre_close_notional_usd.max(if tranche_notional_usd.is_finite() {
            tranche_notional_usd.max(0.0)
        } else {
            0.0
        })
    } else if tranche_notional_usd.is_finite() && tranche_notional_usd > 0.0 {
        tranche_notional_usd
    } else {
        0.0
    };
    if funding_notional > 0.0 {
        accrue_final_funding_on_close_live(
            deps,
            inst,
            state,
            &FinalFundingCtx {
                params,
                fees_a,
                fees_b,
                base_sym,
                notional_usd: funding_notional,
                mark_px,
                now,
            },
        );
    }
}

#[cfg(test)]
fn accrue_final_funding_on_close(
    state: &mut RotationState,
    now_ms: i64,
    notional_usd: f64,
    mark_px: f64,
    cur_row: Option<&RotationSignalRow>,
) {
    accrue_final_funding_on_close_with_interval(
        state,
        now_ms,
        notional_usd,
        mark_px,
        cur_row,
        DEFAULT_FUNDING_INTERVAL_MS,
    );
}

fn accrue_final_funding_on_close_with_interval(
    state: &mut RotationState,
    now_ms: i64,
    notional_usd: f64,
    mark_px: f64,
    cur_row: Option<&RotationSignalRow>,
    interval_ms: i64,
) {
    let Some(last_ts) = state.last_funding_ts_ms else {
        return;
    };
    if now_ms <= last_ts {
        return;
    }
    if let Some(row) = cur_row {
        if mark_px.is_finite() && mark_px > 0.0 && notional_usd.is_finite() && notional_usd > 0.0 {
            let hours = ((now_ms - last_ts) as f64 / 3_600_000.0).clamp(0.0, 24.0);
            let sign = if direction_matches(state.direction, &row.direction) {
                1.0
            } else {
                -1.0
            };
            let delta = notional_usd * (row.gross_spread_1h_bps / 10_000.0) * hours * sign;
            if delta.is_finite() {
                state.accrued_funding_usd += delta;
            }
            state.last_funding_ts_ms = Some(now_ms);
            state.last_funding_bucket = Some(funding_bucket_for_interval(now_ms, interval_ms));
        }
    }
}

fn is_switch_migration_justified(
    base_sym: &str,
    state_dir: Option<DirectionChoice>,
    cur_row: Option<&RotationSignalRow>,
    rows: &[RotationSignalRow],
    hold_minutes_max: f64,
) -> bool {
    let Some(cur) = cur_row else {
        return false;
    };
    let Some(best) = rows
        .iter()
        .find(|r| r.tradable && !r.symbol.eq_ignore_ascii_case(base_sym))
    else {
        return false;
    };
    let cur_spread_1h_bps = if direction_matches(state_dir, &cur.direction) {
        cur.gross_spread_1h_bps
    } else {
        -cur.gross_spread_1h_bps
    };
    let eff_cost = |r: &RotationSignalRow| {
        if r.effective_cost_bps.is_finite() && r.effective_cost_bps > 0.0 {
            r.effective_cost_bps
        } else {
            r.round_trip_fee_bps + r.depth_cost_bps.unwrap_or(0.0).max(0.0)
        }
    };
    let (cur_eff_cost, best_eff_cost) = (eff_cost(cur), eff_cost(best));
    let h_next = if best.optimal_hold_hours.is_finite() && best.optimal_hold_hours > 0.0 {
        best.optimal_hold_hours.clamp(0.5, 8.0)
    } else {
        (hold_minutes_max / 60.0).clamp(0.5, 8.0)
    };
    let gain_1h_bps = best.gross_spread_1h_bps - cur_spread_1h_bps;
    if gain_1h_bps <= 0.0 {
        return false;
    }
    // Exponential carry decay (lambda = 0.08/h) prevents long-horizon linear extrapolation churn.
    const MIGRATION_DECAY_LAMBDA: f64 = 0.08;
    let decayed_gain_bps =
        gain_1h_bps * (1.0 - (-MIGRATION_DECAY_LAMBDA * h_next).exp()) / MIGRATION_DECAY_LAMBDA;
    decayed_gain_bps >= 1.2 * (0.5 * cur_eff_cost + best_eff_cost)
}

fn sum_leg_positions(
    positions: &[crate::core::types::LivePosition],
    sym: &str,
) -> (f64, f64, Option<f64>) {
    let mut net_qty = 0.0;
    let mut upnl = 0.0;
    let mut mark_px: Option<f64> = None;
    for p in positions
        .iter()
        .filter(|p| p.symbol.eq_ignore_ascii_case(sym))
    {
        if p.qty.is_finite() {
            net_qty += if p.side == "short" {
                -p.qty.abs()
            } else {
                p.qty.abs()
            };
        }
        if p.unrealized_pnl.is_finite() {
            upnl += p.unrealized_pnl;
        }
        if mark_px.is_none() && p.mark_price.is_finite() && p.mark_price > 0.0 {
            mark_px = Some(p.mark_price);
        }
    }
    (net_qty, upnl, mark_px)
}

/// Resolve `(notional_usd, fee_usd, pnl_usd)` for a flat-position cycle close without
/// double-counting `cached_pnl` when partial closes are already accumulated in
/// `state.closed_tranche_*`.
struct RotationCloseFeeInput<'a> {
    orders: &'a crate::store::orders::OrderStore,
    origin: &'a str,
    close_cloids: &'a [String],
    recorded_entry_fee: Option<f64>,
    prev_opened_at: Option<i64>,
    now: i64,
    est_total_fee: f64,
    has_orphan_rollback: bool,
    has_closed_tranches: bool,
}

fn resolve_rotation_close_total_fee(input: RotationCloseFeeInput<'_>) -> f64 {
    // Mirror the entry-path guard: when an asymmetric close triggered an orphan
    // rollback, or prior partial/reconcile tranches already booked their exit
    // fees into `closed_tranche_fee_usd` (which are excluded from `close_cloids`),
    // keep `est_total_fee` so prior tranche fees are never discarded or double-counted.
    if input.has_orphan_rollback || input.has_closed_tranches {
        return input.est_total_fee;
    }
    let has_close_cloids = !input.close_cloids.is_empty();
    input
        .prev_opened_at
        .and_then(|opened| {
            if has_close_cloids {
                input
                    .orders
                    .sum_real_fill_fees_usd_for_orders(
                        input.origin,
                        input.close_cloids,
                        &[":orphan", ":reconcile"],
                        opened,
                        input.now,
                        2,
                    )
                    .map(|real_exit_fee| match input.recorded_entry_fee {
                        Some(ef) => ef + real_exit_fee,
                        None => 0.5 * input.est_total_fee + real_exit_fee,
                    })
            } else {
                // Full-roundtrip window `[opened, now]` includes opening fills (at least 2);
                // require >= 4 fills (2 open + 2 close) before trusting it over `est_total_fee`.
                input.orders.sum_real_fill_fees_usd_for_orders(
                    input.origin,
                    &[],
                    &[":orphan", ":reconcile"],
                    opened,
                    input.now,
                    4,
                )
            }
        })
        .unwrap_or(input.est_total_fee)
}

fn compute_flat_close_totals(
    state: &RotationState,
    cached_pnl: Option<(f64, Option<f64>)>,
    mark_px: f64,
    fallback_fee_bps: f64,
) -> (f64, f64, f64) {
    if has_closed_tranches(state) {
        return (
            state.closed_tranche_notional_usd,
            state.closed_tranche_fee_usd,
            state.closed_tranche_pnl_usd,
        );
    }
    let prev_notional = position_notional_usd(
        state.target_qty.unwrap_or(0.0),
        state.target_qty.unwrap_or(0.0),
        state.anchor_px.unwrap_or(mark_px),
    );
    let prev_upnl = cached_pnl
        .map(|(u, _)| u)
        .filter(|u| u.is_finite())
        .unwrap_or(0.0);
    let fallback_fee = prev_notional * (fallback_fee_bps / 10_000.0);
    let prev_fee = cached_pnl
        .and_then(|(_, f)| f)
        .filter(|f| f.is_finite())
        .unwrap_or(if fallback_fee.is_finite() { fallback_fee } else { 0.0 });
    (prev_notional, prev_fee, prev_upnl)
}

fn accrue_final_funding_on_close_live(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    state: &mut RotationState,
    ctx: &FinalFundingCtx<'_>,
) {
    let FinalFundingCtx {
        params,
        fees_a,
        fees_b,
        base_sym,
        notional_usd,
        mark_px,
        now,
    } = *ctx;
    if state.last_funding_ts_ms.is_none_or(|ts| now <= ts) {
        return;
    }
    let cur_row_owned = evaluate_single_rotation_symbol_from_catalog(
        &RotationSignalCtx {
            catalog: &deps.exec.catalog,
            bus: &deps.exec.bus,
            streams: Some(&deps.exec.streams),
            exchange_a: &inst.leg_a.exchange_id,
            exchange_b: &inst.leg_b.exchange_id,
            params,
            fees_a: Some(fees_a),
            fees_b: Some(fees_b),
            now_ms: now,
            pin_symbol: Some(base_sym),
        },
        base_sym,
    );
    let cur_row = cur_row_owned.as_ref();
    let interval_ms = resolve_state_funding_interval_ms(
        &deps.exec.catalog,
        inst,
        state,
        cur_row.map(|r| r.leg_a_symbol.as_str()),
        cur_row.map(|r| r.leg_b_symbol.as_str()),
    );
    accrue_final_funding_on_close_with_interval(
        state,
        now,
        notional_usd,
        mark_px,
        cur_row,
        interval_ms,
    );
}

use crate::strategy::common::is_live_snapshot_healthy;

fn observe_legs_with_health(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    round_trip_fee_bps: f64,
    depth_cost_bps: Option<f64>,
    accrued_funding_usd: f64,
) -> (ObservedLegs, bool) {
    let live_a = deps.exec.sync.get_live(&inst.leg_a.account_id);
    let live_b = deps.exec.sync.get_live(&inst.leg_b.account_id);
    let both_healthy =
        is_live_snapshot_healthy(live_a.as_ref()) && is_live_snapshot_healthy(live_b.as_ref());
    let (qty_a, upnl_a, mark_a) = live_a
        .as_ref()
        .map(|a| sum_leg_positions(&a.positions, sym_a))
        .unwrap_or((0.0, 0.0, None));
    let (qty_b, upnl_b, mark_b) = live_b
        .as_ref()
        .map(|a| sum_leg_positions(&a.positions, sym_b))
        .unwrap_or((0.0, 0.0, None));
    let upnl = upnl_a + upnl_b;
    let mark_px = mark_a
        .or(mark_b)
        .or_else(|| {
            deps.exec
                .catalog
                .get_quote_px(&inst.leg_a.exchange_id, sym_a)
        })
        .unwrap_or(0.0);

    let est_round_trip_cost_usd =
        compute_est_exit_cost_usd(qty_a, qty_b, mark_px, round_trip_fee_bps, depth_cost_bps);
    (
        ObservedLegs {
            qty_a,
            qty_b,
            unrealized_pnl_usd: upnl,
            mark_px,
            est_round_trip_cost_usd,
            accrued_funding_usd,
            settled_funding_usd: None,
            elastic_tp_bps: None,
            arbiter_preempt_justified: false,
            pay_next_funding_ms: None,
            next_settlement_carry_bps: None,
            auto_hold_min: None,
            auto_hold_max: None,
            has_executable_close_pnl: false,
            close_pnl_source: ClosePnlSource::MarkPriceFallback,
            executable_close_pnl_usd: None,
            executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
        },
        both_healthy,
    )
}

/// Compute real executable close PnL (USD) across both legs using live L2 orderbook VWAP:
/// - Long leg (`qty > 0.0`) closes into `bids`.
/// - Short leg (`qty < 0.0`) closes into `asks`.
///   Deducts exact taker exit fees on both legs plus realized `entry_fee_usd`
///   (does NOT double-count entry-side `depth_cost_bps`).
///
/// Returns `None` if any non-flat leg lacks a valid entry price or sufficient L2 depth.
fn is_bbo_only_venue(exchange_id: &str) -> bool {
    crate::venues::is_bbo_only_book(exchange_id)
}

struct LegCloseValuation<'a> {
    qty: f64,
    entry_px: Option<f64>,
    bids: &'a [(f64, f64)],
    asks: &'a [(f64, f64)],
    taker_fee: f64,
    bbo_only: bool,
}

struct AttachClosePnlCtx<'a> {
    deps: &'a RunnerDeps,
    inst: &'a StrategyInstance,
    sym_a: &'a str,
    sym_b: &'a str,
    taker_fee_a: f64,
    taker_fee_b: f64,
    entry_fee_usd: f64,
    now_ms: i64,
}

/// Returns `(net_close_pnl_usd, gross_close_price_pnl_usd)` from live L2 VWAP.
fn compute_executable_close_pnl_breakdown(
    leg_a: &LegCloseValuation<'_>,
    leg_b: &LegCloseValuation<'_>,
    entry_fee_usd: f64,
) -> Option<(f64, f64)> {
    let vwap_for_close = |levels: &[(f64, f64)], qty: f64, bbo_only: bool| -> Option<f64> {
        if bbo_only {
            levels
                .first()
                .filter(|&&(px, sz)| px.is_finite() && px > 0.0 && sz.is_finite() && sz > 0.0)
                .map(|&(px, _)| px)
        } else {
            crate::core::book::strict_vwap_for_qty(levels, qty)
        }
    };
    let leg_close_net = |leg: &LegCloseValuation<'_>| -> Option<(f64, f64)> {
        let abs_q = leg.qty.abs();
        if !abs_q.is_finite() || abs_q <= 1e-12 {
            return Some((0.0, 0.0));
        }
        let entry_px = leg.entry_px.filter(|p| p.is_finite() && *p > 0.0)?;
        let (vwap, price_pnl) = if leg.qty > 0.0 {
            let vwap = vwap_for_close(leg.bids, abs_q, leg.bbo_only)?;
            (vwap, (vwap - entry_px) * abs_q)
        } else {
            let vwap = vwap_for_close(leg.asks, abs_q, leg.bbo_only)?;
            (vwap, (entry_px - vwap) * abs_q)
        };
        if !leg.taker_fee.is_finite() {
            return None;
        }
        let exit_fee = vwap * abs_q * leg.taker_fee.max(0.0);
        if price_pnl.is_finite() && exit_fee.is_finite() {
            Some((price_pnl, exit_fee))
        } else {
            None
        }
    };

    if !entry_fee_usd.is_finite() {
        return None;
    }
    let (pnl_a, exit_fee_a) = leg_close_net(leg_a)?;
    let (pnl_b, exit_fee_b) = leg_close_net(leg_b)?;
    let entry_fee = entry_fee_usd;
    let gross = pnl_a + pnl_b;
    let net = gross - (exit_fee_a + exit_fee_b) - entry_fee;
    (net.is_finite() && gross.is_finite()).then_some((net, gross))
}

#[cfg(test)]
fn compute_executable_close_pnl_usd(
    leg_a: &LegCloseValuation<'_>,
    leg_b: &LegCloseValuation<'_>,
    entry_fee_usd: f64,
) -> Option<f64> {
    compute_executable_close_pnl_breakdown(leg_a, leg_b, entry_fee_usd).map(|(net, _)| net)
}

/// Evaluate fresh executable L2 close PnL from `bus` orderbooks and attach it to `legs`.
/// Fails closed to `ClosePnlSource::MarkPriceFallback` when either leg's book is stale,
/// crossed, missing depth for the held quantity, or lacks a valid entry price.
fn attach_executable_close_pnl(ctx: &AttachClosePnlCtx<'_>, legs: &mut ObservedLegs) {
    let book_fresh = |ex: &str, sym: &str| {
        ctx.deps.exec.bus.get_book(ex, sym).filter(|b| {
            let (Some(bid), Some(ask)) = (b.bids.first(), b.asks.first()) else {
                return false;
            };
            bid.0.is_finite()
                && ask.0.is_finite()
                && bid.0 > 0.0
                && bid.0 < ask.0
                && ctx
                    .deps
                    .exec
                    .streams
                    .is_fresh_at(&(ex.to_string(), sym.to_string()), Some(b.ts), ctx.now_ms)
        })
    };
    let (Some(book_a), Some(book_b)) = (
        book_fresh(&ctx.inst.leg_a.exchange_id, ctx.sym_a),
        book_fresh(&ctx.inst.leg_b.exchange_id, ctx.sym_b),
    ) else {
        legs.has_executable_close_pnl = false;
        legs.close_pnl_source = ClosePnlSource::MarkPriceFallback;
        legs.executable_close_pnl_usd = None;
        legs.executable_close_gross_pnl_usd = None;
        return;
    };
    let (entry_a, entry_b) = observe_leg_entry_prices(ctx.deps, ctx.inst, ctx.sym_a, ctx.sym_b);
    let bids_a: Vec<(f64, f64)> = book_a.bids.iter().map(|l| (l.0, l.1)).collect();
    let asks_a: Vec<(f64, f64)> = book_a.asks.iter().map(|l| (l.0, l.1)).collect();
    let bids_b: Vec<(f64, f64)> = book_b.bids.iter().map(|l| (l.0, l.1)).collect();
    let asks_b: Vec<(f64, f64)> = book_b.asks.iter().map(|l| (l.0, l.1)).collect();

    if let Some((exec_pnl, exec_gross_pnl)) = compute_executable_close_pnl_breakdown(
        &LegCloseValuation {
            qty: legs.qty_a,
            entry_px: entry_a,
            bids: &bids_a,
            asks: &asks_a,
            taker_fee: ctx.taker_fee_a,
            bbo_only: is_bbo_only_venue(&ctx.inst.leg_a.exchange_id),
        },
        &LegCloseValuation {
            qty: legs.qty_b,
            entry_px: entry_b,
            bids: &bids_b,
            asks: &asks_b,
            taker_fee: ctx.taker_fee_b,
            bbo_only: is_bbo_only_venue(&ctx.inst.leg_b.exchange_id),
        },
        ctx.entry_fee_usd,
    ) {
        legs.has_executable_close_pnl = true;
        legs.close_pnl_source = ClosePnlSource::ExecutableL2;
        legs.executable_close_pnl_usd = Some(exec_pnl);
        legs.executable_close_gross_pnl_usd = Some(exec_gross_pnl);
    } else {
        legs.has_executable_close_pnl = false;
        legs.close_pnl_source = ClosePnlSource::MarkPriceFallback;
        legs.executable_close_pnl_usd = None;
        legs.executable_close_gross_pnl_usd = None;
    }
}

fn observe_legs(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    round_trip_fee_bps: f64,
    depth_cost_bps: Option<f64>,
    accrued_funding_usd: f64,
) -> ObservedLegs {
    observe_legs_with_health(
        deps,
        inst,
        sym_a,
        sym_b,
        round_trip_fee_bps,
        depth_cost_bps,
        accrued_funding_usd,
    )
    .0
}

/// Read weighted average entry prices for Leg A and Leg B from live account snapshots.
fn observe_leg_entry_prices(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
) -> (Option<f64>, Option<f64>) {
    let entry_of = |acc_id: &str, sym: &str| -> Option<f64> {
        let acct = deps.exec.sync.get_live(acc_id)?;
        let mut total_qty = 0.0_f64;
        let mut weighted_px = 0.0_f64;
        for p in &acct.positions {
            if !p.symbol.eq_ignore_ascii_case(sym) {
                continue;
            }
            let q = p.qty.abs();
            if q.is_finite() && q > 0.0 && p.entry_price.is_finite() && p.entry_price > 0.0 {
                total_qty += q;
                weighted_px += q * p.entry_price;
            }
        }
        if total_qty > 0.0 {
            Some(weighted_px / total_qty)
        } else {
            None
        }
    };
    (
        entry_of(&inst.leg_a.account_id, sym_a),
        entry_of(&inst.leg_b.account_id, sym_b),
    )
}

/// Compute realized price PnL (USD) from signed leg quantities, pre-close entry prices,
/// and actual execution average fill prices. Returns `None` if either leg lacks valid
/// entry or fill prices so callers can fall back to pre-close mark-price uPnL.
fn compute_leg_realized_price_pnl(
    qty_a: f64,
    entry_px_a: Option<f64>,
    exit_px_a: Option<f64>,
    qty_b: f64,
    entry_px_b: Option<f64>,
    exit_px_b: Option<f64>,
) -> Option<f64> {
    let (ea, xa, eb, xb) = (entry_px_a?, exit_px_a?, entry_px_b?, exit_px_b?);
    if !(ea.is_finite()
        && ea > 0.0
        && xa.is_finite()
        && xa > 0.0
        && eb.is_finite()
        && eb > 0.0
        && xb.is_finite()
        && xb > 0.0
        && qty_a.is_finite()
        && qty_b.is_finite())
    {
        return None;
    }
    let pnl = qty_a * (xa - ea) + qty_b * (xb - eb);
    pnl.is_finite().then_some(pnl)
}

fn observe_liq_prices(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
) -> (Option<f64>, Option<f64>) {
    let find_liq = |acc_id: &str, sym: &str| {
        deps.exec
            .sync
            .get_live(acc_id)
            .and_then(|a| {
                a.positions
                    .iter()
                    .find(|p| p.symbol.eq_ignore_ascii_case(sym))
                    .and_then(|p| p.liquidation_price)
            })
    };
    (
        find_liq(&inst.leg_a.account_id, sym_a),
        find_liq(&inst.leg_b.account_id, sym_b),
    )
}

fn build_corridor_for_holding(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    state: &RotationState,
    sym_a: &str,
    sym_b: &str,
    params: &RotationParams,
) -> Option<CorridorPlan> {
    let anchor = state.anchor_px?;
    let inst_a = deps
        .exec
        .catalog
        .get_exact(&inst.leg_a.exchange_id, sym_a)?;
    let inst_b = deps
        .exec
        .catalog
        .get_exact(&inst.leg_b.exchange_id, sym_b)?;
    let long_a = state.direction == Some(DirectionChoice::LongAShortB);
    let spec_a = LegMarginSpec {
        max_leverage: inst_a.max_leverage.unwrap_or(10.0),
        maintenance_margin_fraction: inst_a.maintenance_margin_fraction,
        is_long: long_a,
    };
    let spec_b = LegMarginSpec {
        max_leverage: inst_b.max_leverage.unwrap_or(10.0),
        maintenance_margin_fraction: inst_b.maintenance_margin_fraction,
        is_long: !long_a,
    };
    let fee_a = account_fees_fraction(&deps.db, &inst.leg_a.account_id).unwrap_or_else(|| {
        crate::venues::by_id(&inst.leg_a.exchange_id)
            .map(|v| v.default_fees())
            .unwrap_or((0.00050, 0.00020))
    });
    let fee_b = account_fees_fraction(&deps.db, &inst.leg_b.account_id).unwrap_or_else(|| {
        crate::venues::by_id(&inst.leg_b.exchange_id)
            .map(|v| v.default_fees())
            .unwrap_or((0.00050, 0.00020))
    });
    let caps = venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id);
    let rt_fee_bps = fallback_round_trip_fee_bps_with_caps(fee_a, fee_b, caps);
    let plan = build_corridor_with_locked_leverage_and_buffer(
        anchor,
        state.safe_leverage,
        spec_a,
        spec_b,
        params,
        crate::strategy::rotation::corridor::dynamic_corridor_buffer_fraction(None, rt_fee_bps),
    )?;
    let (liq_a, liq_b) = observe_liq_prices(deps, inst, sym_a, sym_b);
    Some(tighten_corridor_with_native_liq(
        plan,
        anchor,
        liq_a,
        liq_b,
        AUTO_MONITOR_CLOSE_FRACTION,
    ))
}

#[cfg(test)]
fn build_corridor_with_locked_leverage(
    anchor: f64,
    locked_safe_leverage: Option<f64>,
    spec_a: LegMarginSpec,
    spec_b: LegMarginSpec,
    params: &RotationParams,
) -> Option<CorridorPlan> {
    build_corridor_with_locked_leverage_and_buffer(
        anchor,
        locked_safe_leverage,
        spec_a,
        spec_b,
        params,
        crate::strategy::rotation::corridor::OPEN_FEE_SLIPPAGE_BUFFER,
    )
}

fn build_corridor_with_locked_leverage_and_buffer(
    anchor: f64,
    locked_safe_leverage: Option<f64>,
    spec_a: LegMarginSpec,
    spec_b: LegMarginSpec,
    params: &RotationParams,
    buffer_fraction: f64,
) -> Option<CorridorPlan> {
    if !anchor.is_finite() || anchor <= 0.0 {
        return None;
    }
    if let Some(locked_lev) = locked_safe_leverage.filter(|l| l.is_finite() && *l >= 1.0) {
        let corridor_fraction =
            cross_corridor_fraction_with_buffer(locked_lev, spec_a, spec_b, buffer_fraction);
        let corridor_pct = corridor_fraction * 100.0;
        let close_trigger_fraction = (corridor_fraction * AUTO_MONITOR_CLOSE_FRACTION)
            .max(0.001)
            .min(corridor_fraction.max(0.001));
        return Some(CorridorPlan {
            safe_leverage: locked_lev,
            corridor_fraction,
            corridor_pct,
            close_trigger_fraction,
            upper_liq_px: anchor * (1.0 + corridor_fraction),
            lower_liq_px: (anchor * (1.0 - corridor_fraction)).max(f64::EPSILON),
            upper_close_px: anchor * (1.0 + close_trigger_fraction),
            lower_close_px: (anchor * (1.0 - close_trigger_fraction)).max(f64::EPSILON),
            meets_min_corridor: corridor_pct + 1e-9 >= params.min_corridor_pct,
        });
    }
    compute_corridor_plan_with_config(
        anchor,
        spec_a,
        spec_b,
        CorridorConfig::auto_for(params.min_corridor_pct, buffer_fraction),
    )
}

async fn run_close(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    ctx: &RunCloseCtx<'_>,
) {
    let RunCloseCtx {
        params,
        base_sym,
        sym_a,
        sym_b,
        fees_a,
        fees_b,
        reason,
        urgent,
    } = *ctx;
    let mut legs = observe_legs(
        deps,
        inst,
        sym_a,
        sym_b,
        0.0,
        None,
        state.accrued_funding_usd,
    );
    let (step_a, step_b) = leg_step_sizes(deps, inst, sym_a, sym_b);
    let mut close_qty = legs.qty_a.abs().min(legs.qty_b.abs());
    if close_qty <= 0.0 || !legs.is_hedged(step_a, step_b) {
        // Gate Closing -> Cooldown / Reconciling transitions on grace window & authoritative REST.
        if any_leg_in_grace(deps, inst) {
            return;
        }
        let Some(auth_legs) =
            fetch_authoritative_observed_legs(deps, inst, sym_a, sym_b, &legs).await
        else {
            return;
        };
        legs = auth_legs;
        close_qty = legs.qty_a.abs().min(legs.qty_b.abs());
        match decide_pre_close_legs(legs, step_a, step_b) {
            PreCloseLegsDecision::ProceedTwoLegClose => {}
            PreCloseLegsDecision::CompleteClose => {
                cache.with_slot_mut(&inst.id, reset_close_maker_state);
                cancel_both_legs_open_orders(deps, inst, sym_a, sym_b, true).await;
                let prev_direction = state.direction;
                let prev_opened_at = state.opened_at_ms;
                let now = now_ms();
                complete_rotation_close(
                    deps,
                    cache,
                    inst,
                    state,
                    &RotationCloseCtx {
                        params,
                        fees_a,
                        fees_b,
                        base_sym,
                        sym_a,
                        sym_b,
                        prev_direction,
                        prev_opened_at,
                        mark_px: legs.mark_px,
                        fallback_cached_pnl: None,
                        reason,
                        urgent,
                        now,
                        cancel_open_orders: false,
                    },
                )
                .await;
                step_and_persist(
                    deps,
                    cache,
                    inst,
                    state,
                    RotationEvent::CloseCompleted {
                        now_ms: now,
                        reason: reason.to_string(),
                    },
                    params,
                    now,
                )
                .await;
                return;
            }
            PreCloseLegsDecision::ImbalanceDetected => {
                cache.with_slot_mut(&inst.id, reset_close_maker_state);
                cancel_both_legs_open_orders(deps, inst, sym_a, sym_b, false).await;
                let now = now_ms();
                step_and_persist(
                    deps,
                    cache,
                    inst,
                    state,
                    RotationEvent::ImbalanceDetected {
                        now_ms: now,
                        reason: format!(
                            "平仓前检测到双腿不对称/单腿残留持仓 (A={:.6}, B={:.6})，进入单腿修复",
                            legs.qty_a, legs.qty_b
                        ),
                    },
                    params,
                    now,
                )
                .await;
                return;
            }
        }
    }

    let side_a = if legs.qty_a > 0.0 { "sell" } else { "buy" };
    let side_b = if legs.qty_b > 0.0 { "sell" } else { "buy" };
    let close_caps = venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id);
    let close_maker_timeout_sec = {
        let leg_a_in = FundingLegInput {
            rate_raw: None,
            next_rate_raw: None,
            interval_hours: None,
            taker_fee: fees_a.0,
            maker_fee: fees_a.1,
        };
        let leg_b_in = FundingLegInput {
            rate_raw: None,
            next_rate_raw: None,
            interval_hours: None,
            taker_fee: fees_b.0,
            maker_fee: fees_b.1,
        };
        let resolved_role = resolve_maker_role_with_caps(
            MakerFeeRole::AutoLowFee,
            &leg_a_in,
            &leg_b_in,
            close_caps.0,
            close_caps.1,
        );
        let raw_timeout =
            crate::strategy::funding::compute_maker_timeout_sec(resolved_role, fees_a, fees_b);
        if reason == "migration_switch" {
            raw_timeout.min(15.0)
        } else {
            raw_timeout
        }
    };
    // Both legs confirmed hedged; cancel resting non-protect orders before arming
    // maker close timer or submitting close orders.
    cancel_both_legs_open_orders(deps, inst, sym_a, sym_b, false).await;

    let now_close = now_ms();
    let escalate_ioc = if urgent {
        true
    } else {
        cache.with_slot_mut(&inst.id, |slot| {
            let started = *slot.close_maker_started_ms.get_or_insert(now_close);
            should_escalate_close_to_ioc(
                started,
                now_close,
                close_maker_timeout_sec,
                slot.close_maker_adverse_count,
            )
        })
    };
    let urgent = urgent || escalate_ioc;

    let origin = format!("strategy:{}:close", inst.id);

    let (mark_px_a, mark_px_b) = resolve_leg_mark_prices(deps, inst, sym_a, sym_b, legs.mark_px);
    let leg_a = LegExecSpec {
        account_id: inst.leg_a.account_id.clone(),
        exchange_id: inst.leg_a.exchange_id.clone(),
        symbol: sym_a.to_string(),
        side: side_a.to_string(),
        mark_px: mark_px_a,
        reduce_only: true,
        taker_fee: fees_a.0,
        maker_fee: fees_a.1,
    };
    let leg_b = LegExecSpec {
        account_id: inst.leg_b.account_id.clone(),
        exchange_id: inst.leg_b.exchange_id.clone(),
        symbol: sym_b.to_string(),
        side: side_b.to_string(),
        mark_px: mark_px_b,
        reduce_only: true,
        taker_fee: fees_b.0,
        maker_fee: fees_b.1,
    };

    let is_emergency_risk_close = urgent
        && matches!(
            reason,
            "corridor_breach"
                | "adverse_basis_stop"
                | "negative_funding"
                | "protect_failed"
                | "orphan_flatten"
        );
    let slip = if is_emergency_risk_close {
        params.order_slippage_bps.max(25.0)
    } else {
        params.order_slippage_bps
    };
    let (entry_px_a, entry_px_b) = observe_leg_entry_prices(deps, inst, sym_a, sym_b);
    let cancel_flag = deps.get_or_create_cancel_flag(&inst.id);
    let pre_close_cloids = deps.exec.orders.present_cloids();
    let outcome = execute_two_leg_with_cancel(
        &deps.exec,
        &TwoLegExecCtx {
            leg_a: &leg_a,
            leg_b: &leg_b,
            quantity: close_qty,
            maker_timeout_sec: if urgent {
                0.0
            } else {
                close_maker_timeout_sec
            },
            order_slippage_bps: slip,
            origin: &origin,
            cancel_flag: Some(&cancel_flag),
            action_label: "轮换平仓",
        },
    )
    .await;
    collect_new_cloids_for_origin(
        &deps.exec.orders,
        &pre_close_cloids,
        &origin,
        &mut state.close_cloids,
    );

    match outcome {
        TwoLegOutcome::Hedged {
            filled_qty,
            avg_px_a,
            avg_px_b,
            ref orphan_rollback,
            ..
        } => {
            maybe_record_orphan_rollback(deps, inst, base_sym, orphan_rollback.as_ref());
            cache.with_slot_mut(&inst.id, reset_close_maker_state);
            let (mut post_legs, both_live_healthy) =
                observe_legs_with_health(deps, inst, sym_a, sym_b, 0.0, None, 0.0);
            let mut post_flat = legs_both_flat(post_legs, step_a, step_b);
            let mut auth_confirmed =
                both_live_healthy && post_flat && filled_qty >= close_qty * CLOSE_COMPLETE_FILL_RATIO;
            if !auth_confirmed {
                if let Some(auth_legs) =
                    fetch_authoritative_observed_legs(deps, inst, sym_a, sym_b, &post_legs).await
                {
                    post_legs = auth_legs;
                    post_flat = post_legs.both_flat(step_a, step_b);
                    auth_confirmed = true;
                }
            }
            let now = now_ms();
            let decision = decide_close_hedged_after_fill(
                post_legs,
                step_a,
                step_b,
                post_flat,
                auth_confirmed,
            );
            match decision {
                CloseHedgedDecision::CompleteClose => {
                    cache.with_slot_mut(&inst.id, |s| { s.last_non_flat_pnl = None; });
                    let prev_direction = state.direction;
                    let prev_opened_at = state.opened_at_ms;
                    let close_notional =
                        position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
                    let est_fee = compute_est_round_trip_cost_usd(
                        legs.qty_a,
                        legs.qty_b,
                        legs.mark_px,
                        fallback_round_trip_fee_bps_with_caps(
                            fees_a,
                            fees_b,
                            venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id),
                        ),
                        None,
                    );
                    let cur_row_owned = evaluate_single_rotation_symbol_from_catalog(
                        &RotationSignalCtx {
                            catalog: &deps.exec.catalog,
                            bus: &deps.exec.bus,
                            streams: Some(&deps.exec.streams),
                            exchange_a: &inst.leg_a.exchange_id,
                            exchange_b: &inst.leg_b.exchange_id,
                            params,
                            fees_a: Some(fees_a),
                            fees_b: Some(fees_b),
                            now_ms: now,
                            pin_symbol: Some(base_sym),
                        },
                        base_sym,
                    );
                    let cur_row = cur_row_owned.as_ref();
                    let interval_ms = resolve_state_funding_interval_ms(
                        &deps.exec.catalog,
                        inst,
                        state,
                        cur_row.map(|r| r.leg_a_symbol.as_str()),
                        cur_row.map(|r| r.leg_b_symbol.as_str()),
                    );
                    accrue_final_funding_on_close_with_interval(
                        state,
                        now,
                        close_notional,
                        legs.mark_px,
                        cur_row,
                        interval_ms,
                    );
                    let total_notional = state.closed_tranche_notional_usd + close_notional;
                    let est_total_fee = state.closed_tranche_fee_usd + est_fee;
                    let recorded_entry_fee = state.entry_fee_usd.filter(|v| v.is_finite());
                    let origin = format!("strategy:{}", inst.id);
                    let total_fee = resolve_rotation_close_total_fee(RotationCloseFeeInput {
                        orders: &deps.exec.orders,
                        origin: &origin,
                        close_cloids: &state.close_cloids,
                        recorded_entry_fee,
                        prev_opened_at,
                        now,
                        est_total_fee,
                        has_orphan_rollback: orphan_rollback.is_some(),
                        has_closed_tranches: has_closed_tranches(state)
                            || (state.closed_tranche_fee_usd.is_finite()
                                && state.closed_tranche_fee_usd != 0.0),
                    });
                    let close_price_pnl = compute_leg_realized_price_pnl(
                        legs.qty_a, entry_px_a, avg_px_a, legs.qty_b, entry_px_b, avg_px_b,
                    )
                    .unwrap_or(legs.unrealized_pnl_usd);
                    let total_pnl = state.closed_tranche_pnl_usd + close_price_pnl;
                    finalize_rotation_cycle_accounting(
                        deps,
                        cache,
                        inst,
                        state,
                        FinalizeCycleAccountingCtx {
                            base_sym,
                            sym_a,
                            sym_b,
                            prev_direction,
                            prev_opened_at,
                            reason,
                            urgent,
                            notional_usd: total_notional,
                            fee_usd: total_fee,
                            realized_price_pnl_usd: total_pnl,
                            now_ms: now,
                            cancel_open_orders: true,
                        },
                    )
                    .await;
                    let net_close_pnl = total_pnl + state.accrued_funding_usd - total_fee;
                    state.last_close_loss_exit = !net_close_pnl.is_finite() || net_close_pnl < 0.0;
                    let (s_next, _) = step(
                        state,
                        RotationEvent::CloseCompleted {
                            now_ms: now,
                            reason: reason.to_string(),
                        },
                        params,
                    );
                    *state = s_next;
                }
                CloseHedgedDecision::ContinueClosing => {
                    if auth_confirmed && filled_qty > 0.0 {
                        let tranche_ratio = if close_qty > 0.0 && close_qty.is_finite() {
                            (filled_qty / close_qty).clamp(0.0, 1.0)
                        } else {
                            0.0
                        };
                        let tranche_notional =
                            position_notional_usd(filled_qty, filled_qty, legs.mark_px);
                        let tranche_fee = compute_est_round_trip_cost_usd(
                            filled_qty,
                            filled_qty,
                            legs.mark_px,
                            fallback_round_trip_fee_bps_with_caps(
                                fees_a,
                                fees_b,
                                venue_post_only_caps(
                                    &inst.leg_a.exchange_id,
                                    &inst.leg_b.exchange_id,
                                ),
                            ),
                            None,
                        );
                        let pre_close_notional =
                            position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
                        let tranche_pnl = compute_leg_realized_price_pnl(
                            legs.qty_a.signum() * filled_qty,
                            entry_px_a,
                            avg_px_a,
                            legs.qty_b.signum() * filled_qty,
                            entry_px_b,
                            avg_px_b,
                        )
                        .unwrap_or(legs.unrealized_pnl_usd * tranche_ratio);
                        record_closed_tranche_with_funding(
                            deps,
                            inst,
                            state,
                            &ClosedTrancheFundingCtx {
                                params,
                                fees_a,
                                fees_b,
                                base_sym,
                                pre_close_notional_usd: pre_close_notional,
                                tranche_notional_usd: tranche_notional,
                                tranche_fee_usd: tranche_fee,
                                tranche_pnl_usd: tranche_pnl,
                                mark_px: legs.mark_px,
                                now,
                            },
                        );
                    }
                    let note = format!(
                        "平仓部分成交或未确认归零 ({:.6}/{:.6})，保持平仓状态等待下一轮继续平仓",
                        filled_qty, close_qty
                    );
                    state.phase = RotationPhase::Closing;
                    state.last_reason = Some(note.clone());
                    deps.exec.bus.log("info", "策略", note.clone());
                    update_stats_note(deps, &inst.id, &note, now);
                    sync_protect_orders(deps, cache, inst, state, params).await;
                }
                CloseHedgedDecision::ImbalanceDetected => {
                    if auth_confirmed && filled_qty > 0.0 {
                        let tranche_ratio = if close_qty > 0.0 && close_qty.is_finite() {
                            (filled_qty / close_qty).clamp(0.0, 1.0)
                        } else {
                            0.0
                        };
                        let tranche_notional =
                            position_notional_usd(filled_qty, filled_qty, legs.mark_px);
                        let tranche_fee = compute_est_round_trip_cost_usd(
                            filled_qty,
                            filled_qty,
                            legs.mark_px,
                            fallback_round_trip_fee_bps_with_caps(
                                fees_a,
                                fees_b,
                                venue_post_only_caps(
                                    &inst.leg_a.exchange_id,
                                    &inst.leg_b.exchange_id,
                                ),
                            ),
                            None,
                        );
                        let pre_close_notional =
                            position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
                        let tranche_pnl = compute_leg_realized_price_pnl(
                            legs.qty_a.signum() * filled_qty,
                            entry_px_a,
                            avg_px_a,
                            legs.qty_b.signum() * filled_qty,
                            entry_px_b,
                            avg_px_b,
                        )
                        .unwrap_or(legs.unrealized_pnl_usd * tranche_ratio);
                        record_closed_tranche_with_funding(
                            deps,
                            inst,
                            state,
                            &ClosedTrancheFundingCtx {
                                params,
                                fees_a,
                                fees_b,
                                base_sym,
                                pre_close_notional_usd: pre_close_notional,
                                tranche_notional_usd: tranche_notional,
                                tranche_fee_usd: tranche_fee,
                                tranche_pnl_usd: tranche_pnl,
                                mark_px: legs.mark_px,
                                now,
                            },
                        );
                    }
                    let imb_reason = format!(
                        "平仓后检测到单腿残留持仓 (A={:.6}, B={:.6})，进入单腿修复",
                        post_legs.qty_a, post_legs.qty_b
                    );
                    let (s_next, _) = step(
                        state,
                        RotationEvent::ImbalanceDetected {
                            now_ms: now,
                            reason: imb_reason,
                        },
                        params,
                    );
                    *state = s_next;
                }
            }
        }
        TwoLegOutcome::TradingBound { reason } => {
            cache.with_slot_mut(&inst.id, reset_close_maker_state);
            sync_protect_orders(deps, cache, inst, state, params).await;
            let (s_next, _) = step(
                state,
                RotationEvent::TradingBoundHit {
                    now_ms: now_ms(),
                    reason,
                },
                params,
            );
            *state = s_next;
        }
        TwoLegOutcome::Imbalanced {
            reason,
            filled_a,
            avg_a,
            filled_b,
            avg_b,
        } => {
            // W4: Preserve realized PnL & 1-leg equivalent notional/fee of any leg that already closed before Reconciling.
            let (ea_opt, eb_opt) = observe_leg_entry_prices(deps, inst, sym_a, sym_b);
            let mut notional_a = 0.0_f64;
            let mut notional_b = 0.0_f64;
            let mut partial_pnl = 0.0_f64;
            let long_a_opt = match state.direction {
                Some(DirectionChoice::LongAShortB) => Some(true),
                Some(DirectionChoice::ShortALongB) => Some(false),
                None => {
                    if legs.qty_a > 0.0 || legs.qty_b < 0.0 {
                        Some(true)
                    } else if legs.qty_a < 0.0 || legs.qty_b > 0.0 {
                        Some(false)
                    } else {
                        None
                    }
                }
            };
            let (mark_a, mark_b) = resolve_leg_mark_prices(deps, inst, sym_a, sym_b, legs.mark_px);
            if filled_a.is_finite() && filled_a > 0.0 {
                if let Some(px_a) = avg_a
                    .filter(|p| p.is_finite() && *p > 0.0)
                    .or_else(|| (mark_a.is_finite() && mark_a > 0.0).then_some(mark_a))
                {
                    notional_a = filled_a * px_a;
                    if let (Some(long_a), Some(entry_a)) =
                        (long_a_opt, ea_opt.filter(|p| p.is_finite() && *p > 0.0))
                    {
                        partial_pnl += if long_a {
                            (px_a - entry_a) * filled_a
                        } else {
                            (entry_a - px_a) * filled_a
                        };
                    }
                }
            }
            if filled_b.is_finite() && filled_b > 0.0 {
                if let Some(px_b) = avg_b
                    .filter(|p| p.is_finite() && *p > 0.0)
                    .or_else(|| (mark_b.is_finite() && mark_b > 0.0).then_some(mark_b))
                {
                    notional_b = filled_b * px_b;
                    if let (Some(long_a), Some(entry_b)) =
                        (long_a_opt, eb_opt.filter(|p| p.is_finite() && *p > 0.0))
                    {
                        partial_pnl += if long_a {
                            (entry_b - px_b) * filled_b
                        } else {
                            (px_b - entry_b) * filled_b
                        };
                    }
                }
            }
            let partial_notional = 0.5 * (notional_a + notional_b);
            let caps = venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id);
            let (entry_fee_a, entry_fee_b) = entry_leg_fee_rates_with_caps(fees_a, fees_b, caps);
            let fin_pos = |v: f64| if v.is_finite() && v > 0.0 { v } else { 0.0 };
            let raw_partial_fee = notional_a * (fin_pos(entry_fee_a) + fin_pos(fees_a.0))
                + notional_b * (fin_pos(entry_fee_b) + fin_pos(fees_b.0));
            let partial_fee = if raw_partial_fee.is_finite() && raw_partial_fee > 0.0 {
                raw_partial_fee
            } else {
                0.0
            };
            let pre_close_notional = position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
            let now = now_ms();
            if partial_notional > 0.0 || partial_pnl != 0.0 {
                record_closed_tranche_with_funding(
                    deps,
                    inst,
                    state,
                    &ClosedTrancheFundingCtx {
                        params,
                        fees_a,
                        fees_b,
                        base_sym,
                        pre_close_notional_usd: pre_close_notional,
                        tranche_notional_usd: partial_notional,
                        tranche_fee_usd: partial_fee,
                        tranche_pnl_usd: partial_pnl,
                        mark_px: legs.mark_px,
                        now,
                    },
                );
            }
            cache.with_slot_mut(&inst.id, reset_close_maker_state);
            let (s_next, _) = step(
                state,
                RotationEvent::ImbalanceDetected {
                    now_ms: now,
                    reason,
                },
                params,
            );
            *state = s_next;
        }
        TwoLegOutcome::NoFill { stop_reason, .. } => {
            if reason == "migration_switch" {
                cache.with_slot_mut(&inst.id, reset_close_maker_state);
                let (s_next, _) = step(
                    state,
                    RotationEvent::RevertClosingToHolding {
                        now_ms: now_ms(),
                        reason: format!(
                            "迁移轮换单次挂单未成交 ({})，恢复持仓监控",
                            maker_stop_reason_label(stop_reason)
                        ),
                    },
                    params,
                );
                *state = s_next;
            } else if matches!(
                stop_reason,
                Some(MakerStopReason::AdverseDrift | MakerStopReason::ToxicObi)
            ) {
                cache.with_slot_mut(&inst.id, |slot| {
                    slot.close_maker_adverse_count =
                        slot.close_maker_adverse_count.saturating_add(1);
                });
            }
            sync_protect_orders(deps, cache, inst, state, params).await;
        }
        TwoLegOutcome::RolledBack {
            ref orphan_rollback,
            ..
        } => {
            maybe_record_orphan_rollback(deps, inst, base_sym, orphan_rollback.as_ref());
            sync_protect_orders(deps, cache, inst, state, params).await;
        }
    }
    persist_and_cache(deps, cache, inst, state, now_ms()).await;
}

fn promote_reconciled_to_holding(state: &mut RotationState, legs: &ObservedLegs, now_ms: i64) {
    state.phase = RotationPhase::Holding;
    state.resume_at_ms = None;
    state.close_urgent = false;
    state.wait_started_ms = None;
    state.last_reason = None;
    if state.opened_at_ms.is_none() {
        state.reset_cycle_fields();
        state.opened_at_ms = Some(now_ms);
    }
    if !state.anchor_px.is_some_and(|v| v.is_finite() && v > 0.0)
        && legs.mark_px.is_finite()
        && legs.mark_px > 0.0
    {
        state.anchor_px = Some(legs.mark_px);
    }
    if !state.target_qty.is_some_and(|v| v.is_finite() && v > 0.0) {
        let matched = legs.qty_a.abs().min(legs.qty_b.abs());
        if matched.is_finite() && matched > 0.0 {
            state.target_qty = Some(matched);
        }
    }
    if legs.qty_a.is_finite() && legs.qty_a != 0.0 {
        let observed_dir = if legs.qty_a > 0.0 {
            DirectionChoice::LongAShortB
        } else {
            DirectionChoice::ShortALongB
        };
        if state.direction != Some(observed_dir) {
            state.direction = Some(observed_dir);
        }
    }
}

fn complete_unopened_flat_reconcile(
    state: &mut RotationState,
    params: &RotationParams,
    now_ms: i64,
    reason: &str,
) {
    // Clear active fields before ReconcileCompleted so `had_active` is false
    // and `cycle_count` is not incremented for a cycle that never opened.
    state.active_symbol = None;
    state.leg_a_symbol = None;
    state.leg_b_symbol = None;
    state.target_qty = None;
    state.anchor_px = None;
    state.direction = None;
    state.wait_started_ms = None;
    let (s_next, _) = step(
        state,
        RotationEvent::ReconcileCompleted {
            now_ms,
            reason: reason.to_string(),
        },
        params,
    );
    *state = s_next;
}

async fn run_reconcile(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    ctx: &RunReconcileCtx<'_>,
) {
    let RunReconcileCtx {
        params,
        sym_a,
        sym_b,
        reason,
    } = *ctx;
    // P0-3: Do NOT defer reconciliation for the 5s grace window; `run_reconcile`
    // queries authoritative dual-leg REST positions immediately below.
    let (step_a, step_b) = leg_step_sizes(deps, inst, sym_a, sym_b);
    let base_legs = observe_legs(deps, inst, sym_a, sym_b, 0.0, None, 0.0);
    let Some((legs, upnl_a, upnl_b)) =
        fetch_authoritative_observed_legs_detailed(deps, inst, sym_a, sym_b, &base_legs).await
    else {
        return;
    };
    if legs.is_hedged(step_a, step_b) {
        let now = now_ms();
        promote_reconciled_to_holding(state, &legs, now);
        deps.exec.bus.log(
            "info",
            "策略",
            format!(
                "[轮动对账] 策略 {} 权威查仓确认双腿仍保持对冲（A={:.6}, B={:.6}），恢复持仓监控而非单腿强平",
                inst.display_tag(),
                legs.qty_a,
                legs.qty_b
            ),
        );
        persist_and_cache(deps, cache, inst, state, now).await;
        sync_protect_orders(deps, cache, inst, state, params).await;
        return;
    }
    if legs.both_flat(step_a, step_b) && state.opened_at_ms.is_none() {
        let now = now_ms();
        cancel_both_legs_open_orders(deps, inst, sym_a, sym_b, true).await;
        cache.with_slot_mut(&inst.id, |s| { s.last_non_flat_pnl = None; });
        clear_active_symbol_and_invalidate(deps, inst);
        complete_unopened_flat_reconcile(state, params, now, reason);
        deps.exec.bus.log(
            "info",
            "策略",
            format!(
                "[轮动对账] 策略 {} 权威查仓确认双腿空仓且未曾建仓完成，跳过计次与费用记账并进入冷却",
                inst.display_tag()
            ),
        );
        persist_and_cache(deps, cache, inst, state, now).await;
        return;
    }
    cancel_both_legs_open_orders(deps, inst, sym_a, sym_b, false).await;

    let (mark_px_a, mark_px_b) = resolve_leg_mark_prices(deps, inst, sym_a, sym_b, legs.mark_px);
    let origin = format!("strategy:{}:reconcile", inst.id);
    let eps_a = step_a.max(1e-9);
    let eps_b = step_b.max(1e-9);

    let res_a = if legs.qty_a.abs() >= eps_a {
        let orig_side = if legs.qty_a > 0.0 { "buy" } else { "sell" };
        execution::flatten_leg_with_steps_detailed(
            &deps.exec,
            &execution::FlattenLegParams {
                account_id: &inst.leg_a.account_id,
                exchange_id: &inst.leg_a.exchange_id,
                symbol: sym_a,
                original_side: orig_side,
                excess: legs.qty_a.abs(),
                fallback_px: mark_px_a,
                origin: &origin,
                base_slippage_bps: 0.0,
            },
            ORPHAN_SLIPPAGE_STEPS,
        )
        .await
        .map(Some)
    } else {
        Ok(None)
    };

    let res_b = if legs.qty_b.abs() >= eps_b {
        let orig_side = if legs.qty_b > 0.0 { "buy" } else { "sell" };
        execution::flatten_leg_with_steps_detailed(
            &deps.exec,
            &execution::FlattenLegParams {
                account_id: &inst.leg_b.account_id,
                exchange_id: &inst.leg_b.exchange_id,
                symbol: sym_b,
                original_side: orig_side,
                excess: legs.qty_b.abs(),
                fallback_px: mark_px_b,
                origin: &origin,
                base_slippage_bps: 0.0,
            },
            ORPHAN_SLIPPAGE_STEPS,
        )
        .await
        .map(Some)
    } else {
        Ok(None)
    };

    let fees_a = account_fees_fraction(&deps.db, &inst.leg_a.account_id).unwrap_or_else(|| {
        crate::venues::by_id(&inst.leg_a.exchange_id)
            .map(|v| v.default_fees())
            .unwrap_or((0.00050, 0.00020))
    });
    let fees_b = account_fees_fraction(&deps.db, &inst.leg_b.account_id).unwrap_or_else(|| {
        crate::venues::by_id(&inst.leg_b.exchange_id)
            .map(|v| v.default_fees())
            .unwrap_or((0.00050, 0.00020))
    });
    let record_partial_reconcile_fills = |st: &mut RotationState,
                                          ra: &Result<Option<crate::core::types::OrderInfo>, execution::FlattenAttemptErr>,
                                          rb: &Result<Option<crate::core::types::OrderInfo>, execution::FlattenAttemptErr>,
                                          now_ts: i64|
     -> f64 {
        let extract_filled = |r: &Result<Option<crate::core::types::OrderInfo>, execution::FlattenAttemptErr>, cap: f64| -> f64 {
            let raw = match r {
                Ok(Some(o)) => o.filled_quantity,
                Ok(None) => 0.0,
                Err(e) => e.filled_qty,
            };
            if raw.is_finite() && raw > 0.0 {
                raw.min(cap)
            } else {
                0.0
            }
        };
        let filled_a = extract_filled(ra, legs.qty_a.abs());
        let filled_b = extract_filled(rb, legs.qty_b.abs());
        if filled_a <= 1e-12 && filled_b <= 1e-12 {
            return 0.0;
        }
        let extract_avg_px = |r: &Result<Option<crate::core::types::OrderInfo>, execution::FlattenAttemptErr>, fallback: f64| -> f64 {
            let raw = match r {
                Ok(Some(o)) => o.average_fill_price,
                Ok(None) => None,
                Err(e) => e.average_fill_price,
            };
            raw.filter(|p| p.is_finite() && *p > 0.0).unwrap_or(fallback)
        };
        let px_a = extract_avg_px(ra, mark_px_a);
        let px_b = extract_avg_px(rb, mark_px_b);
        let (part_notional, part_fee, part_upnl) =
            compute_reconcile_fill_tranche(&ReconcileFillTrancheInput {
                filled_a,
                filled_b,
                pre_qa: legs.qty_a,
                pre_qb: legs.qty_b,
                px_a,
                px_b,
                upnl_a,
                upnl_b,
                fees_a,
                fees_b,
                caps: venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id),
            });
        let pre_close_notional = position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
        let funding_sym = st
            .active_symbol
            .clone()
            .unwrap_or_else(|| sym_a.to_string());
        record_closed_tranche_with_funding(
            deps,
            inst,
            st,
            &ClosedTrancheFundingCtx {
                params,
                fees_a,
                fees_b,
                base_sym: &funding_sym,
                pre_close_notional_usd: pre_close_notional,
                tranche_notional_usd: part_notional,
                tranche_fee_usd: part_fee,
                tranche_pnl_usd: part_upnl,
                mark_px: legs.mark_px,
                now: now_ts,
            },
        );
        part_notional
    };

    let now = now_ms();
    if let Some(bound_err) = [res_a.as_ref().err(), res_b.as_ref().err()]
        .into_iter()
        .flatten()
        .find(|e| crate::core::error::is_trading_bound_error(&e.message))
        .map(|e| e.message.clone())
    {
        record_partial_reconcile_fills(state, &res_a, &res_b, now);
        let (s_next, _) = step(
            state,
            RotationEvent::TradingBoundHit {
                now_ms: now,
                reason: bound_err,
            },
            params,
        );
        *state = s_next;
        persist_and_cache(deps, cache, inst, state, now).await;
        return;
    }
    if res_a.is_err() || res_b.is_err() {
        record_partial_reconcile_fills(state, &res_a, &res_b, now);
        let err = res_a
            .as_ref()
            .err()
            .or_else(|| res_b.as_ref().err())
            .map(|e| e.message.clone())
            .unwrap_or_default();
        let note = format!("单腿修复平仓失败，保持修复状态重试: {err}");
        state.phase = RotationPhase::Reconciling;
        state.last_reason = Some(note.clone());
        update_stats_note(deps, &inst.id, &note, now);
        persist_and_cache(deps, cache, inst, state, now).await;
        return;
    }

    // Event-driven post-flatten wake: give WS position push up to 600ms to confirm
    // zero before hitting REST so read-your-writes lag does not trigger duplicate flattens.
    {
        let reconcile = deps.exec.sync.reconcile_state();
        let notify_a = reconcile.position_notifier(&inst.leg_a.account_id);
        let notify_b = reconcile.position_notifier(&inst.leg_b.account_id);
        let _ = tokio::time::timeout(std::time::Duration::from_millis(600), async {
            tokio::select! {
                _ = notify_a.notified() => {}
                _ = notify_b.notified() => {}
            }
        })
        .await;
    }
    // Verify post-flatten authoritative REST positions are flat on both legs before completing.
    let post_flat = fetch_authoritative_observed_legs(deps, inst, sym_a, sym_b, &legs)
        .await
        .is_some_and(|post| post.both_flat(step_a, step_b));
    if !post_flat {
        record_partial_reconcile_fills(state, &res_a, &res_b, now);
        let note = "单腿修复后 REST 核验尚未归零或查仓失败，保持修复状态等待重试".to_string();
        state.phase = RotationPhase::Reconciling;
        state.last_reason = Some(note.clone());
        update_stats_note(deps, &inst.id, &note, now);
        persist_and_cache(deps, cache, inst, state, now).await;
        return;
    }

    let prev_direction = state.direction;
    let prev_opened_at = state.opened_at_ms;
    let prev_base_sym = state
        .active_symbol
        .clone()
        .unwrap_or_else(|| sym_a.to_string());
    let _ = record_partial_reconcile_fills(state, &res_a, &res_b, now);
    let canonical_reason = match reason {
        "orphan_flatten" | "imbalance_reconcile" => reason,
        _ => "imbalance_reconcile",
    };
    complete_rotation_close(
        deps,
        cache,
        inst,
        state,
        &RotationCloseCtx {
            params,
            fees_a,
            fees_b,
            base_sym: &prev_base_sym,
            sym_a,
            sym_b,
            prev_direction,
            prev_opened_at,
            mark_px: legs.mark_px,
            fallback_cached_pnl: Some((legs.unrealized_pnl_usd, None)),
            reason: canonical_reason,
            urgent: true,
            now,
            cancel_open_orders: true,
        },
    )
    .await;
    let (s_next, _) = step(
        state,
        RotationEvent::ReconcileCompleted {
            now_ms: now,
            reason: canonical_reason.to_string(),
        },
        params,
    );
    *state = s_next;
    persist_and_cache(deps, cache, inst, state, now).await;
}

fn is_confirmed_live_protect_order(status: crate::core::types::OrderStatus) -> bool {
    matches!(
        status,
        crate::core::types::OrderStatus::Open | crate::core::types::OrderStatus::PartiallyFilled
    )
}

const PROTECT_FAIL_ESCALATE_THRESHOLD: u8 = 3;

fn is_deterministic_protect_rejection(err: &str) -> bool {
    matches!(
        crate::core::error::classify_order_error(err),
        crate::core::error::OrderErrorKind::InsufficientMargin
            | crate::core::error::OrderErrorKind::MinNotional
            | crate::core::error::OrderErrorKind::SymbolRestricted
    )
}

fn has_live_tpsl_pair_on_exchange(orders: &[crate::core::types::Order], sym: &str) -> bool {
    let mut has_sl = false;
    let mut has_tp = false;
    let mut unlabeled_triggers = 0usize;
    for o in orders {
        if !o.symbol.eq_ignore_ascii_case(sym)
            || o.status.is_terminal()
            || o.status == crate::core::types::OrderStatus::Unresolved
        {
            continue;
        }
        match o.tpsl.as_deref() {
            Some("sl") => has_sl = true,
            Some("tp") => has_tp = true,
            None if o.trigger_px.is_some() => unlabeled_triggers += 1,
            _ => {}
        }
    }
    (has_sl && has_tp) || (usize::from(has_sl) + usize::from(has_tp) + unlabeled_triggers >= 2)
}

fn reset_protect_fail_streak(cache: &RotationRuntimeCache, strategy_id: &str) {
    cache.with_slot_mut(strategy_id, |slot| {
        slot.protect_fail_streak = 0;
        slot.protect_fail_symbol = None;
    });
}

async fn record_protect_failure_and_maybe_escalate(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    msg: &str,
) {
    let now = now_ms();
    let streak = cache.with_slot_mut(&inst.id, |slot| {
        slot.protect_fail_streak = slot.protect_fail_streak.saturating_add(1);
        slot.protect_fail_streak
    });
    state.last_reason = Some(msg.to_string());
    if streak >= PROTECT_FAIL_ESCALATE_THRESHOLD && state.phase != RotationPhase::Closing {
        let esc_msg = format!(
            "[保护单熔断] 策略 {} 连续 {streak} 次挂单保护失败，强制进入紧急平仓: {msg}",
            inst.display_tag()
        );
        tracing::error!("[rotation] {esc_msg}");
        deps.exec.bus.log("error", "策略", esc_msg.clone());
        state.phase = RotationPhase::Closing;
        state.close_urgent = true;
        state.wait_started_ms = Some(now);
        state.close_reason = Some("protect_failed".to_string());
        state.last_reason = Some(esc_msg);
    }
    persist_and_cache(deps, cache, inst, state, now).await;
    update_stats_note(deps, &inst.id, msg, now);
    let mut stats = lock_recover(&deps.stats);
    let entry = stats.entry(inst.id.clone()).or_default();
    entry.last_error = Some(msg.to_string());
}

async fn sync_protect_orders(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    params: &RotationParams,
) {
    if !params.protect_orders || inst.record_only {
        return;
    }
    let Some(base_sym) = state.active_symbol.as_deref() else {
        reset_protect_fail_streak(cache, &inst.id);
        return;
    };
    cache.with_slot_mut(&inst.id, |slot| {
        if slot.protect_fail_symbol.as_deref() != Some(base_sym) {
            slot.protect_fail_streak = 0;
            slot.protect_fail_symbol = Some(base_sym.to_string());
        }
    });
    let mut resolved_state = state.clone();
    let (sym_a, sym_b) = match resolve_and_backfill_leg_symbols(
        &deps.exec.catalog,
        &mut resolved_state,
        inst,
        base_sym,
    ) {
        Ok(pair) => pair,
        Err(reason) => {
            tracing::warn!("[rotation] sync_protect_orders 策略 {} {reason}", inst.id);
            return;
        }
    };
    let Some(corridor) =
        build_corridor_for_holding(deps, inst, &resolved_state, &sym_a, &sym_b, params)
    else {
        return;
    };
    let legs = observe_legs(deps, inst, &sym_a, &sym_b, 0.0, None, 0.0);
    let expected_qty = state
        .target_qty
        .filter(|q| q.is_finite() && *q > 0.0)
        .unwrap_or(0.0);
    let is_anomalous = |qa: f64, qb: f64| -> bool {
        let aa = qa.abs();
        let ab = qb.abs();
        let over_exp = expected_qty > 0.0 && (aa > 1.05 * expected_qty || ab > 1.05 * expected_qty);
        let imb = aa > 0.0 && ab > 0.0 && (aa > 1.05 * ab || ab > 1.05 * aa);
        over_exp || imb
    };
    let mut eff_qty_a = legs.qty_a;
    let mut eff_qty_b = legs.qty_b;
    if eff_qty_a.abs() <= 0.0 && eff_qty_b.abs() <= 0.0 {
        reset_protect_fail_streak(cache, &inst.id);
        return;
    }
    if is_anomalous(eff_qty_a, eff_qty_b) {
        let mut msg = format!(
            "仓位异常放大或双腿失衡 (A={:.6}, B={:.6}, expected={:.6})，暂缓挂双倍保护单",
            eff_qty_a, eff_qty_b, expected_qty
        );
        let mut resolved_healthy = false;
        if let (Some(adapter_a), Some(adapter_b)) = (
            deps.exec.sync.adapter(&inst.leg_a.account_id),
            deps.exec.sync.adapter(&inst.leg_b.account_id),
        ) {
            adapter_a.wake_sync();
            adapter_b.wake_sync();
            if let Some((pos_a, pos_b, _)) =
                crate::reconcile::fetch_pair_positions_authoritative(&adapter_a, &adapter_b).await
            {
                let (auth_a, _, _) = sum_leg_positions(&pos_a, &sym_a);
                let (auth_b, _, _) = sum_leg_positions(&pos_b, &sym_b);
                tracing::info!(
                    "[rotation] sync_protect_orders 策略 {} 权威 REST 核查结果: A={:.6}, B={:.6}（已唤醒同步刷新）",
                    inst.id, auth_a, auth_b
                );
                if auth_a.abs() <= 0.0 && auth_b.abs() <= 0.0 {
                    reset_protect_fail_streak(cache, &inst.id);
                    return;
                }
                if !is_anomalous(auth_a, auth_b) {
                    eff_qty_a = auth_a;
                    eff_qty_b = auth_b;
                    resolved_healthy = true;
                } else {
                    msg = format!(
                        "权威 REST 复核仍确认仓位异常或双腿失衡 (A={:.6}, B={:.6}, expected={:.6})，暂缓挂双倍保护单",
                        auth_a, auth_b, expected_qty
                    );
                }
            }
        }
        if !resolved_healthy {
            tracing::warn!(
                "[rotation] sync_protect_orders 策略 {} {}，计入保护失败计数",
                inst.id, msg
            );
            record_protect_failure_and_maybe_escalate(deps, cache, inst, state, &msg).await;
            return;
        }
    }
    let (mark_a, mark_b) = resolve_leg_mark_prices(deps, inst, &sym_a, &sym_b, legs.mark_px);
    let leg_a_in = SyncProtectLegArgs {
        leg_ref: &inst.leg_a,
        sym: sym_a.as_str(),
        qty: eff_qty_a,
        leg_mark_px: mark_a,
    };
    let leg_b_in = SyncProtectLegArgs {
        leg_ref: &inst.leg_b,
        sym: sym_b.as_str(),
        qty: eff_qty_b,
        leg_mark_px: mark_b,
    };
    let (res_a, res_b) = if can_parallelize_protect_legs(&inst.leg_a, &inst.leg_b) {
        tokio::join!(
            sync_single_protect_leg(deps, inst, leg_a_in, &corridor, params),
            sync_single_protect_leg(deps, inst, leg_b_in, &corridor, params),
        )
    } else {
        let a = sync_single_protect_leg(deps, inst, leg_a_in, &corridor, params).await;
        let b = sync_single_protect_leg(deps, inst, leg_b_in, &corridor, params).await;
        (a, b)
    };
    let any_leg_failed = res_a.0 || res_b.0;
    let tick_escalate_msg = res_a.1.or(res_b.1);
    if let Some(msg) = tick_escalate_msg {
        record_protect_failure_and_maybe_escalate(deps, cache, inst, state, &msg).await;
    } else if !any_leg_failed {
        reset_protect_fail_streak(cache, &inst.id);
    }
}

/// Safe cross-venue parallelism predicate for `sync_protect_orders`.
/// Parallelizes `leg_a` and `leg_b` via `tokio::join!` ONLY when both the
/// account and exchange differ, preventing same-account nonce interleaving
/// and same-venue REST rate-limit bursts.
#[inline]
fn can_parallelize_protect_legs(
    leg_a: &crate::strategy::LegRef,
    leg_b: &crate::strategy::LegRef,
) -> bool {
    leg_a.account_id != leg_b.account_id && leg_a.exchange_id != leg_b.exchange_id
}

/// Synchronize TP/SL protection orders for a single leg within the strategy turn.
/// Strictly preserves per-leg ordering: for `ReplaceAtomicPair`, all old cancels
/// must reach a terminal state before replacement TP/SL orders are placed.
struct SyncProtectLegArgs<'a> {
    leg_ref: &'a crate::strategy::LegRef,
    sym: &'a str,
    qty: f64,
    leg_mark_px: f64,
}

async fn sync_single_protect_leg(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    input: SyncProtectLegArgs<'_>,
    corridor: &CorridorPlan,
    params: &RotationParams,
) -> (bool, Option<String>) {
    let SyncProtectLegArgs {
        leg_ref,
        sym,
        qty,
        leg_mark_px,
    } = input;
    let mut leg_failed = false;
    let mut escalate_msg: Option<String> = None;

    if qty.abs() <= 0.0 {
        return (false, None);
    }
    let Some(venue) = crate::venues::by_id(&leg_ref.exchange_id) else {
        return (false, None);
    };
        let caps = venue.capabilities();
        let tick_size = deps
            .exec
            .catalog
            .get_exact(&leg_ref.exchange_id, sym)
            .and_then(|i| i.tick_size)
            .unwrap_or(0.0);
        let native_liq = deps
            .exec
            .sync
            .get_live(&leg_ref.account_id)
            .and_then(|a| {
                a.positions
                    .into_iter()
                    .find(|p| p.symbol.eq_ignore_ascii_case(sym))
                    .and_then(|p| p.liquidation_price)
            });

        let existing = collect_confirmed_protect_orders(
            deps.exec.orders.list_open_for_account(&leg_ref.account_id),
            &leg_ref.account_id,
            sym,
            qty > 0.0,
            leg_mark_px,
            Some(corridor.lower_liq_px),
            Some(corridor.upper_liq_px),
        );

        let input = ProtectLegInput {
            is_long: qty > 0.0,
            quantity: qty.abs(),
            mark_px: leg_mark_px,
            tick_size,
            corridor_upper_px: corridor.upper_liq_px,
            corridor_lower_px: corridor.lower_liq_px,
            native_liq_px: native_liq,
            liq_buffer_pct: params.protect_liq_buffer_pct,
            caps,
        };
        let Some(action) = plan_protect_sync(&input, &existing) else {
            return (false, None);
        };

        let origin = format!("protect:{}", inst.id);
        match action {
            ProtectAction::NoOp => {}
            ProtectAction::ReplaceAtomicPair {
                cancel_order_ids,
                targets,
            } => {
                let mut all_cancels_settled = true;
                for oid in cancel_order_ids {
                    if oid.is_empty() {
                        continue;
                    }
                    match execution::cancel_order(&deps.exec, &leg_ref.account_id, &oid, sym).await
                    {
                        Ok(info) if info.status.is_terminal() => {}
                        Ok(info) => {
                            all_cancels_settled = false;
                            tracing::warn!(
                                "[rotation] sync_protect_orders cancel not terminal for {} ({}/{} {}): {:?}",
                                inst.id,
                                leg_ref.exchange_id,
                                sym,
                                oid,
                                info.status
                            );
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[保护单] 策略 {} 撤销旧保护单尚未终态 ({}/{} {} 状态 {:?})，延后下一轮补挂新组",
                                    inst.display_tag(),
                                    leg_ref.exchange_id,
                                    sym,
                                    oid,
                                    info.status
                                ),
                            );
                        }
                        Err(err) => {
                            all_cancels_settled = false;
                            tracing::warn!(
                                "[rotation] sync_protect_orders cancel failed for {} ({}/{} {}): {err}",
                                inst.id,
                                leg_ref.exchange_id,
                                sym,
                                oid
                            );
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[保护单] 策略 {} 撤销旧保护单失败 ({}/{} {}): {err}，延后下一轮重试",
                                    inst.display_tag(),
                                    leg_ref.exchange_id,
                                    sym,
                                    oid
                                ),
                            );
                        }
                    }
                }
                if !all_cancels_settled {
                    leg_failed = true;
                    if escalate_msg.is_none() {
                        escalate_msg = Some(format!(
                            "{} 撤销旧保护单未完成，无法重建保护单",
                            leg_ref.exchange_id
                        ));
                    }
                    return (leg_failed, escalate_msg);
                }
                let sl_intent = PlaceIntent {
                    account_id: leg_ref.account_id.clone(),
                    symbol: sym.to_string(),
                    side: targets.close_side.to_string(),
                    order_type: "market".to_string(),
                    quantity: targets.quantity,
                    price: targets.sl_trigger_px,
                    reduce_only: true,
                    trigger_px: Some(targets.sl_trigger_px),
                    tpsl: Some("sl".to_string()),
                    is_market: Some(true),
                    trigger_is_market: Some(true),
                    origin: origin.clone(),
                    client_order_id: None,
                    trigger_slippage_bps: Some(PROTECT_TRIGGER_SLIPPAGE_BPS as i64),
                };
                let tp_intent = PlaceIntent {
                    account_id: leg_ref.account_id.clone(),
                    symbol: sym.to_string(),
                    side: targets.close_side.to_string(),
                    order_type: "market".to_string(),
                    quantity: targets.quantity,
                    price: targets.tp_trigger_px,
                    reduce_only: true,
                    trigger_px: Some(targets.tp_trigger_px),
                    tpsl: Some("tp".to_string()),
                    is_market: Some(true),
                    trigger_is_market: Some(true),
                    origin: origin.clone(),
                    client_order_id: None,
                    trigger_slippage_bps: Some(PROTECT_TRIGGER_SLIPPAGE_BPS as i64),
                };
                if let Err(err) = execution::place_position_tpsl_pair(
                    &deps.exec,
                    sl_intent.clone(),
                    tp_intent.clone(),
                )
                .await
                {
                    let mut final_err = err;
                    let mut recovered = false;
                    if !is_deterministic_protect_rejection(&final_err) {
                        if let Some(adapter) = deps.exec.sync.adapter(&leg_ref.account_id) {
                            if let Ok(open_orders) =
                                adapter.get_open_orders(&leg_ref.account_id).await
                            {
                                if has_live_tpsl_pair_on_exchange(&open_orders, sym) {
                                    tracing::info!(
                                        "[rotation] sync_protect_orders REST check confirmed live TP/SL for {} ({}/{}); skipping retry",
                                        inst.id,
                                        leg_ref.exchange_id,
                                        sym
                                    );
                                    recovered = true;
                                }
                            }
                        }
                        if !recovered {
                            match execution::place_position_tpsl_pair(
                                &deps.exec,
                                sl_intent,
                                tp_intent,
                            )
                            .await
                            {
                                Ok(_) => {
                                    recovered = true;
                                }
                                Err(retry_err) => {
                                    final_err = retry_err;
                                }
                            }
                        }
                    }
                    if !recovered {
                        leg_failed = true;
                        let msg = format!(
                            "[保护单缺失] 策略 {} 撤销旧保护单后下达原子止盈止损失败 ({}/{}): {final_err}，当前持仓暂未受保护",
                            inst.display_tag(),
                            leg_ref.exchange_id,
                            sym
                        );
                        tracing::error!(
                            "[rotation] sync_protect_orders atomic tpsl pair failed (UNPROTECTED) for {} ({}/{}): {final_err}",
                            inst.id,
                            leg_ref.exchange_id,
                            sym
                        );
                        deps.exec.bus.log("error", "策略", msg.clone());
                        if escalate_msg.is_none() {
                            escalate_msg = Some(msg);
                        }
                    }
                }
            }
            ProtectAction::SyncIndividual {
                cancel_order_ids,
                place_sl,
                place_tp,
                close_side,
                quantity,
            } => {
                // Place replacement triggers BEFORE canceling stale triggers so the position
                // is never left naked if replacement placement fails.
                let had_existing_sl = existing
                    .iter()
                    .any(|o| o.tpsl.eq_ignore_ascii_case("sl"));
                let had_existing_tp = existing
                    .iter()
                    .any(|o| o.tpsl.eq_ignore_ascii_case("tp"));
                let mut placement_err: Option<String> = None;
                let mut sl_ok = place_sl.is_none();
                let mut tp_ok = place_tp.is_none();
                for (tpsl, maybe_px) in [("sl", place_sl), ("tp", place_tp)] {
                    if let Some(trig) = maybe_px {
                        match execution::place_order(
                            &deps.exec,
                            PlaceIntent {
                                account_id: leg_ref.account_id.clone(),
                                symbol: sym.to_string(),
                                side: close_side.to_string(),
                                order_type: "market".to_string(),
                                quantity,
                                price: trig,
                                reduce_only: true,
                                trigger_px: Some(trig),
                                tpsl: Some(tpsl.to_string()),
                                is_market: Some(true),
                                trigger_is_market: Some(true),
                                origin: origin.clone(),
                                client_order_id: None,
                                trigger_slippage_bps: Some(PROTECT_TRIGGER_SLIPPAGE_BPS as i64),
                            },
                        )
                        .await
                        {
                            Ok(info) => {
                                if is_confirmed_live_protect_order(info.status) {
                                    if tpsl == "sl" {
                                        sl_ok = true;
                                    } else {
                                        tp_ok = true;
                                    }
                                } else {
                                    if placement_err.is_none() {
                                        placement_err = Some(format!(
                                            "{tpsl} 未确认存活 (status={:?})",
                                            info.status
                                        ));
                                    }
                                    tracing::warn!(
                                        "[rotation] sync_protect_orders place {tpsl} not confirmed live for {} ({}/{}): status={:?}",
                                        inst.id,
                                        leg_ref.exchange_id,
                                        sym,
                                        info.status
                                    );
                                    deps.exec.bus.log(
                                        "warn",
                                        "策略",
                                        format!(
                                            "[保护单] 策略 {} 下达 {tpsl} 保护单未确认存活 ({}/{}): status={:?}，保留旧保护单",
                                            inst.display_tag(),
                                            leg_ref.exchange_id,
                                            sym,
                                            info.status
                                        ),
                                    );
                                }
                            }
                            Err(err) => {
                                if placement_err.is_none() {
                                    placement_err = Some(format!("{tpsl}: {err}"));
                                }
                                tracing::warn!(
                                    "[rotation] sync_protect_orders place {tpsl} failed for {} ({}/{}): {err}",
                                    inst.id,
                                    leg_ref.exchange_id,
                                    sym
                                );
                                deps.exec.bus.log(
                                    "warn",
                                    "策略",
                                    format!(
                                        "[保护单] 策略 {} 下达 {tpsl} 保护单失败 ({}/{}): {err}",
                                        inst.display_tag(),
                                        leg_ref.exchange_id,
                                        sym
                                    ),
                                );
                            }
                        }
                    }
                }
                if !(sl_ok && tp_ok) {
                    leg_failed = true;
                    let sl_unprotected = !sl_ok && !had_existing_sl;
                    let tp_only_unprotected = !tp_ok && !had_existing_tp && !had_existing_sl;
                    if sl_unprotected || tp_only_unprotected {
                        let detail = placement_err.unwrap_or_else(|| "未知错误".to_string());
                        let msg = format!(
                            "[保护单缺失] 策略 {} 止损/保护单缺失 ({}/{}): {detail}，当前持仓暂未受保护",
                            inst.display_tag(),
                            leg_ref.exchange_id,
                            sym
                        );
                        if escalate_msg.is_none() {
                            escalate_msg = Some(msg);
                        }
                    }
                }
                for oid in cancel_order_ids {
                    if oid.is_empty() {
                        continue;
                    }
                    let leg_tpsl = existing
                        .iter()
                        .find(|o| o.order_id == oid)
                        .map(|o| o.tpsl.as_str());
                    let allow_cancel = match leg_tpsl {
                        Some("sl") => sl_ok,
                        Some("tp") => tp_ok,
                        _ => sl_ok && tp_ok,
                    };
                    if !allow_cancel {
                        continue;
                    }
                    if let Err(err) =
                        execution::cancel_order(&deps.exec, &leg_ref.account_id, &oid, sym).await
                    {
                        tracing::warn!(
                            "[rotation] sync_protect_orders cancel failed for {} ({}/{} {}): {err}",
                            inst.id,
                            leg_ref.exchange_id,
                            sym,
                            oid
                        );
                        deps.exec.bus.log(
                            "warn",
                            "策略",
                            format!(
                                "[保护单] 策略 {} 撤销旧保护单失败 ({}/{} {}): {err}",
                                inst.display_tag(),
                                leg_ref.exchange_id,
                                sym,
                                oid
                            ),
                        );
                    }
                }
            }
        }
    (leg_failed, escalate_msg)
}

async fn persist_state_if_dirty(
    db: &Arc<crate::data_engine::DataEngine>,
    cache: &RotationRuntimeCache,
    strategy_id: &str,
    record_only: bool,
    state: &RotationState,
    ts: i64,
) -> bool {
    let unchanged = cache.with_slot_mut(strategy_id, |slot| {
        slot.state = Some(state.clone());
        slot.last_persisted
            .as_ref()
            .is_some_and(|(prev_state, prev_dry_run)| {
                prev_state == state && *prev_dry_run == record_only
            })
    });
    if unchanged {
        return false;
    }
    let db_cloned = Arc::clone(db);
    let id_owned = strategy_id.to_string();
    let state_owned = state.clone();
    let res = tokio::task::spawn_blocking(move || {
        save_rotation_state(&db_cloned, &id_owned, &state_owned, record_only, ts)
    })
    .await;
    match res {
        Ok(Ok(())) => {
            cache.with_slot_mut(strategy_id, |slot| {
                slot.last_persisted = Some((state.clone(), record_only));
            });
            true
        }
        Ok(Err(err)) => {
            tracing::warn!("[rotation] persist state failed for {strategy_id}: {err}");
            false
        }
        Err(err) => {
            tracing::warn!("[rotation] persist task join error for {strategy_id}: {err}");
            false
        }
    }
}

async fn persist_and_cache(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &RotationState,
    ts: i64,
) {
    let _ = persist_state_if_dirty(&deps.db, cache, &inst.id, inst.record_only, state, ts).await;
    update_stats_phase(deps, &inst.id, state, ts);
}

async fn defer_with_note(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &RotationState,
    note: &str,
    ts: i64,
) {
    update_stats_note(deps, &inst.id, note, ts);
    persist_and_cache(deps, cache, inst, state, ts).await;
}

async fn clear_wait_and_defer(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    note: &str,
    ts: i64,
) {
    state.wait_started_ms = None;
    cache.with_slot_mut(&inst.id, |s| s.wait_started_by_candidate.clear());
    defer_with_note(deps, cache, inst, state, note, ts).await;
}

fn update_stats_phase(deps: &RunnerDeps, id: &str, state: &RotationState, ts: i64) {
    let mut map = lock_recover(&deps.stats);
    let st = map.entry(id.to_string()).or_default();
    let next_phase = canonical_status_phase(state.phase);
    let phase_changed = st.status_phase.as_deref() != Some(next_phase);
    let note_is_fresher = st.last_eval_ms.is_some_and(|prev| prev >= ts) && st.status_note.is_some();
    st.last_eval_ms = Some(ts);
    st.status_phase = Some(next_phase.to_string());
    if let Some(r) = &state.last_reason {
        if phase_changed || !note_is_fresher {
            st.status_note = Some(r.clone());
        }
    }
    if matches!(state.phase, RotationPhase::Idle | RotationPhase::Cooldown) {
        st.rotation_live = None;
    } else if let Some(ref mut live) = st.rotation_live {
        live.phase = canonical_status_phase(state.phase).to_string();
        live.accrued_funding_usd = state.accrued_funding_usd;
        live.opened_at_ms = state.opened_at_ms;
    }
}

fn update_stats_rotation_live(
    deps: &RunnerDeps,
    id: &str,
    live: crate::strategy::RotationLiveSummary,
) {
    let mut map = lock_recover(&deps.stats);
    let st = map.entry(id.to_string()).or_default();
    st.rotation_live = Some(live);
}

/// Require both legs' live WS orderbooks to be fresh and evaluated (`depth_cost_bps.is_some()`)
/// before transitioning from `Idle` into `StartOpen` -> `execute_two_leg_with_cancel`.
fn idle_wanted_stream_keys(
    rows: &[crate::strategy::rotation::signal::RotationSignalRow],
    ex_a: &str,
    ex_b: &str,
) -> Vec<(String, String)> {
    let mut seen = std::collections::HashSet::with_capacity(rows.len() * 2);
    let mut wanted_keys = Vec::with_capacity(rows.len() * 2);
    for row in rows {
        let ka = (ex_a.to_string(), row.leg_a_symbol.clone());
        if seen.insert(ka.clone()) {
            wanted_keys.push(ka);
        }
        let kb = (ex_b.to_string(), row.leg_b_symbol.clone());
        if seen.insert(kb.clone()) {
            wanted_keys.push(kb);
        }
    }
    wanted_keys
}

struct BasisPersistCtx<'a> {
    strategy_id: &'a str,
    ring_key: &'a str,
    pair_key: &'a str,
    window_hours: f64,
    ts_ms: i64,
    basis_bps: f64,
}

async fn hydrate_and_record_basis(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    ctx: &BasisPersistCtx<'_>,
) {
    let missing = !cache.with_slot(ctx.strategy_id, |slot| {
        slot.is_some_and(|s| s.rings.contains_key(ctx.ring_key))
    });
    let minute_bucket = ctx.ts_ms.div_euclid(60_000);
    let persist_key = format!("{}:{}", ctx.strategy_id, ctx.pair_key);
    let should_persist = if missing {
        let db = Arc::clone(&deps.db);
        let pair_key = ctx.pair_key.to_string();
        let lookback_ms = (ctx.window_hours.clamp(0.5, 48.0) * 3_600_000.0) as i64;
        let since_ms = ctx.ts_ms.saturating_sub(lookback_ms);
        let hist = tokio::task::spawn_blocking(move || {
            load_rotation_basis_history(&db, &pair_key, since_ms)
        })
        .await
        .unwrap_or_default();
        cache.with_slot_mut(ctx.strategy_id, |slot| {
            let ring = slot
                .rings
                .entry(ctx.ring_key.to_string())
                .or_insert_with(|| {
                    let mut r = BasisMidlineRing::new(ctx.window_hours);
                    r.hydrate(&hist);
                    r
                });
            ring.push(ctx.ts_ms, ctx.basis_bps);
            if slot.last_basis_persist_min.get(&persist_key).copied() != Some(minute_bucket) {
                slot.last_basis_persist_min.insert(persist_key, minute_bucket);
                true
            } else {
                false
            }
        })
    } else {
        cache.with_slot_mut(ctx.strategy_id, |slot| {
            if let Some(ring) = slot.rings.get_mut(ctx.ring_key) {
                ring.push(ctx.ts_ms, ctx.basis_bps);
            }
            if slot.last_basis_persist_min.get(&persist_key).copied() != Some(minute_bucket) {
                slot.last_basis_persist_min.insert(persist_key, minute_bucket);
                true
            } else {
                false
            }
        })
    };
    if should_persist && ctx.basis_bps.is_finite() {
        let db = Arc::clone(&deps.db);
        let pair_key = ctx.pair_key.to_string();
        let ts_ms = ctx.ts_ms;
        let basis_bps = ctx.basis_bps;
        match tokio::task::spawn_blocking(move || {
            record_rotation_basis_minute(&db, &pair_key, ts_ms, basis_bps)
        })
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::warn!("[rotation] record_rotation_basis_minute failed: {e}");
            }
            Err(e) => {
                tracing::warn!("[rotation] record_rotation_basis_minute join error: {e}");
            }
        }
    }
}

fn is_suspected_adl_or_external_reduction(
    exec: &crate::execution::ExecDeps,
    inst_id: &str,
    accounts: (&str, &str),
    state: &RotationState,
    legs: &ObservedLegs,
    steps: (f64, f64),
    now: i64,
) -> bool {
    let (acc_a, acc_b) = accounts;
    let (step_a, step_b) = steps;
    let reconcile = exec.sync.reconcile_state();
    let ws_confirmed_post_fill = reconcile.has_ws_position_after_last_fill(acc_a)
        && reconcile.has_ws_position_after_last_fill(acc_b);
    let outside_grace = !reconcile.in_grace(acc_a) && !reconcile.in_grace(acc_b);
    !legs.both_flat(step_a, step_b)
        && !legs.is_hedged(step_a, step_b)
        && state.target_qty.is_some()
        && (outside_grace || ws_confirmed_post_fill)
        && !has_inflight_order(exec, inst_id)
        && fresh_unresolved(exec, inst_id, now).is_none()
        && !exec
            .orders
            .has_any_unresolved_for_origin(&format!("strategy:{inst_id}"))
}

fn compute_next_settlement_carry_bps(
    catalog: &crate::market::catalog::MarketCatalog,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    state_dir: Option<DirectionChoice>,
    cur_row: &RotationSignalRow,
) -> Option<f64> {
    let long_a = match state_dir {
        Some(DirectionChoice::LongAShortB) => true,
        Some(DirectionChoice::ShortALongB) => false,
        None => return None,
    };
    let a_cf_1h_bps = if long_a {
        -cur_row.rate_a_1h_bps
    } else {
        cur_row.rate_a_1h_bps
    };
    let b_cf_1h_bps = if long_a {
        cur_row.rate_b_1h_bps
    } else {
        -cur_row.rate_b_1h_bps
    };
    let interval_a = catalog
        .get_exact(&inst.leg_a.exchange_id, sym_a)
        .and_then(|m| m.funding_interval_h)
        .filter(|h| h.is_finite() && *h > 0.0)
        .unwrap_or(1.0)
        .clamp(1.0, 8.0);
    let interval_b = catalog
        .get_exact(&inst.leg_b.exchange_id, sym_b)
        .and_then(|m| m.funding_interval_h)
        .filter(|h| h.is_finite() && *h > 0.0)
        .unwrap_or(1.0)
        .clamp(1.0, 8.0);
    let net_cf_1h = a_cf_1h_bps + b_cf_1h_bps;
    if !net_cf_1h.is_finite() {
        return None;
    }
    if net_cf_1h < 0.0 {
        let pay_iv = match (a_cf_1h_bps < 0.0, b_cf_1h_bps < 0.0) {
            (true, true) => interval_a.max(interval_b),
            (true, false) => interval_a,
            (false, true) => interval_b,
            (false, false) => interval_a.max(interval_b),
        };
        Some(net_cf_1h * pay_iv)
    } else {
        let recv_iv = match (a_cf_1h_bps > 0.0, b_cf_1h_bps > 0.0) {
            (true, true) => interval_a.min(interval_b),
            (true, false) => interval_a,
            (false, true) => interval_b,
            (false, false) => 1.0,
        };
        Some(net_cf_1h * recv_iv)
    }
}

/// Compute conservative settled funding cash for voluntary exit gating:
/// - Subtracts unpaid accrued liability (`<= 0.0`) on any paying leg whose settlement interval
///   exceeds 1h (e.g. 8h venues) so a 1h receiving leg cannot mask an unsettled 8h paying leg.
/// - Before the first settlement window elapses, returns `Some(unpaid_pay_liability)` (`<= 0.0`)
///   so phantom linear positive accrual never triggers premature TP.
/// - Once REST reconciliation succeeds (`state.ledger_funding_usd == Some(v)`), uses
///   `Some(v + unpaid_pay_liability)`.
/// - If a settlement boundary was crossed and REST reconciliation failed/rate-limited
///   (`ledger_funding_usd == None`), returns `None` so `HoldingTick` falls back gracefully to
///   `accrued_funding_usd` instead of permanently blinding voluntary exits.
struct SettledFundingCtx<'a> {
    state: &'a RotationState,
    inst: &'a StrategyInstance,
    catalog: &'a crate::market::catalog::MarketCatalog,
    sym_a: &'a str,
    sym_b: &'a str,
    cur_row: Option<&'a RotationSignalRow>,
    notional_usd: f64,
    ts: i64,
}

fn compute_effective_settled_funding_usd(ctx: &SettledFundingCtx<'_>) -> Option<f64> {
    let SettledFundingCtx {
        state,
        inst,
        catalog,
        sym_a,
        sym_b,
        cur_row,
        notional_usd,
        ts,
    } = *ctx;
    let mut unpaid_pay_liability = 0.0_f64;
    if let Some(row) = cur_row {
        if notional_usd.is_finite() && notional_usd > 0.0 {
            let long_a = state.direction == Some(DirectionChoice::LongAShortB);
            let interval_a = catalog
                .get_exact(&inst.leg_a.exchange_id, sym_a)
                .and_then(|m| m.funding_interval_h)
                .unwrap_or(1.0);
            let interval_b = catalog
                .get_exact(&inst.leg_b.exchange_id, sym_b)
                .and_then(|m| m.funding_interval_h)
                .unwrap_or(1.0);
            // Leg A cashflow sign: Long pays positive rate, Short pays negative rate.
            let a_cf_1h_bps = if long_a {
                -row.rate_a_1h_bps
            } else {
                row.rate_a_1h_bps
            };
            let b_cf_1h_bps = if long_a {
                row.rate_b_1h_bps
            } else {
                -row.rate_b_1h_bps
            };
            if interval_a > 1.0 && a_cf_1h_bps < 0.0 {
                if let Some(since_a) = state.last_settled_ms_a.or(state.opened_at_ms) {
                    let hours_a = ((ts - since_a).max(0) as f64 / 3_600_000.0).min(interval_a);
                    unpaid_pay_liability += notional_usd * (a_cf_1h_bps / 10_000.0) * hours_a;
                }
            }
            if interval_b > 1.0 && b_cf_1h_bps < 0.0 {
                if let Some(since_b) = state.last_settled_ms_b.or(state.opened_at_ms) {
                    let hours_b = ((ts - since_b).max(0) as f64 / 3_600_000.0).min(interval_b);
                    unpaid_pay_liability += notional_usd * (b_cf_1h_bps / 10_000.0) * hours_b;
                }
            }
        }
    }
    let partial_single_leg =
        state.ledger_funding_a_usd.is_some() != state.ledger_funding_b_usd.is_some();
    if !partial_single_leg {
        if let Some(ledger) = state.ledger_funding_usd.filter(|v| v.is_finite()) {
            return Some(ledger + unpaid_pay_liability);
        }
    }
    // Once a real funding settlement boundary (1h/4h/8h) + post-boundary delay has elapsed while
    // REST ledger reconciliation is still absent/unsupported, fall back gracefully to
    // `accrued_funding_usd` (which already includes the paying leg's negative carry over
    // `[opened_at_ms, ts]`) rather than double-subtracting `unpaid_pay_liability` or blinding
    // exits forever.
    // W4: Only allow estimated fallback after the RECEIVING leg's real settlement boundary
    // has elapsed (never min(interval_a, interval_b) which would credit an unsettled 8h leg at 1h).
    let recv_interval_h = {
        let ia = catalog
            .get_exact(&inst.leg_a.exchange_id, sym_a)
            .and_then(|m| m.funding_interval_h)
            .filter(|h| h.is_finite() && *h > 0.0)
            .unwrap_or(1.0);
        let ib = catalog
            .get_exact(&inst.leg_b.exchange_id, sym_b)
            .and_then(|m| m.funding_interval_h)
            .filter(|h| h.is_finite() && *h > 0.0)
            .unwrap_or(1.0);
        if let Some(row) = cur_row {
            let long_a = state.direction == Some(DirectionChoice::LongAShortB);
            let a_cf = if long_a { -row.rate_a_1h_bps } else { row.rate_a_1h_bps };
            let b_cf = if long_a { row.rate_b_1h_bps } else { -row.rate_b_1h_bps };
            match (a_cf > 0.0, b_cf > 0.0) {
                (true, false) => ia,
                (false, true) => ib,
                _ => ia.max(ib),
            }
        } else {
            ia.max(ib)
        }
    };
    let settle_interval_ms = funding_interval_ms(Some(recv_interval_h));
    let crossed_settlement = state
        .opened_at_ms
        .is_some_and(|opened| crossed_settlement_boundary(opened, ts, settle_interval_ms));
    if crossed_settlement {
        return if state.accrued_funding_usd.is_finite() {
            Some(state.accrued_funding_usd)
        } else {
            None
        };
    }
    // Fail-closed before the first settlement boundary: include any already-settled single-leg
    // ledger amount (capped at <= 0 when only a paying leg posted) without crediting unsettled accrual.
    if let Some(partial_ledger) = state.ledger_funding_usd.filter(|v| v.is_finite()) {
        return Some((partial_ledger + unpaid_pay_liability).min(partial_ledger.min(0.0)));
    }
    if state.opened_at_ms.is_some() {
        return Some(unpaid_pay_liability.min(0.0));
    }
    None
}

struct MixedIntervalReconcileCtx<'a> {
    catalog: &'a crate::MarketCatalog,
    cur_row: Option<&'a RotationSignalRow>,
    notional_usd: f64,
    ts_ms: i64,
}

fn compute_single_leg_unsettled_funding_usd(
    state: &RotationState,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    ctx: &MixedIntervalReconcileCtx<'_>,
    empty_is_a: bool,
) -> Option<f64> {
    let cur_row = ctx.cur_row?;
    let catalog = ctx.catalog;
    let notional_usd = ctx.notional_usd;
    let now_ms = ctx.ts_ms;
    if !notional_usd.is_finite() || notional_usd <= 0.0 {
        return None;
    }
    let interval_h = if empty_is_a {
        catalog
            .get_exact(&inst.leg_a.exchange_id, sym_a)
            .and_then(|m| m.funding_interval_h)
            .unwrap_or(1.0)
    } else {
        catalog
            .get_exact(&inst.leg_b.exchange_id, sym_b)
            .and_then(|m| m.funding_interval_h)
            .unwrap_or(1.0)
    };
    if !interval_h.is_finite() || interval_h <= 1.0 {
        return None;
    }
    let since = if empty_is_a {
        state.last_settled_ms_a.or(state.opened_at_ms)?
    } else {
        state.last_settled_ms_b.or(state.opened_at_ms)?
    };
    let long_a = state.direction == Some(DirectionChoice::LongAShortB);
    let cf_1h_bps = if empty_is_a {
        if long_a {
            -cur_row.rate_a_1h_bps
        } else {
            cur_row.rate_a_1h_bps
        }
    } else if long_a {
        cur_row.rate_b_1h_bps
    } else {
        -cur_row.rate_b_1h_bps
    };
    let hours = ((now_ms - since).max(0) as f64 / 3_600_000.0).min(interval_h);
    let accrual = notional_usd * (cf_1h_bps / 10_000.0) * hours;
    accrual.is_finite().then_some(accrual)
}

async fn reconcile_real_funding_payments_inner(
    sync: &crate::market::sync::SyncManager,
    inst: &StrategyInstance,
    state: &mut RotationState,
    sym_a: &str,
    sym_b: &str,
    mixed_ctx: Option<&MixedIntervalReconcileCtx<'_>>,
) -> bool {
    let Some(opened_at) = state.opened_at_ms else {
        return false;
    };
    let (Some(ad_a), Some(ad_b)) = (
        sync.adapter(&inst.leg_a.account_id),
        sync.adapter(&inst.leg_b.account_id),
    ) else {
        return false;
    };
    let (res_a, res_b) = tokio::join!(
        ad_a.query_funding_payments(&inst.leg_a.account_id, sym_a, opened_at),
        ad_b.query_funding_payments(&inst.leg_b.account_id, sym_b, opened_at),
    );
    let (Ok(pa), Ok(pb)) = (res_a, res_b) else {
        // Fallback: if both legs expose real exchange-reported `cum_funding_usd` on their live
        // positions, update `accrued_funding_usd` without claiming a full ledger reconcile.
        if let (Some(la), Some(lb)) = (
            sync.get_live(&inst.leg_a.account_id),
            sync.get_live(&inst.leg_b.account_id),
        ) {
            let sum_matching = |positions: &[crate::core::types::LivePosition], sym: &str| -> Option<f64> {
                let mut found = false;
                let mut sum = 0.0;
                for p in positions.iter().filter(|p| p.symbol.eq_ignore_ascii_case(sym)) {
                    if let Some(v) = p.cum_funding_usd.filter(|v| v.is_finite()) {
                        found = true;
                        sum += v;
                    }
                }
                found.then_some(sum)
            };
            let fa = sum_matching(&la.positions, sym_a);
            let fb = sum_matching(&lb.positions, sym_b);
            if let (Some(a), Some(b)) = (fa, fb) {
                state.accrued_funding_usd = a + b;
                if state.last_funding_ts_ms.is_none() {
                    let ts_now = mixed_ctx.map(|c| c.ts_ms).unwrap_or_else(now_ms);
                    state.last_funding_ts_ms = Some(ts_now);
                }
            }
        }
        return false;
    };
    if pa.is_empty() && pb.is_empty() {
        return false;
    }
    let sum_a: f64 = pa
        .iter()
        .map(|p| p.amount_usd)
        .filter(|v| v.is_finite())
        .sum();
    let sum_b: f64 = pb
        .iter()
        .map(|p| p.amount_usd)
        .filter(|v| v.is_finite())
        .sum();
    let eff_a = if !pa.is_empty() {
        sum_a
    } else {
        state.ledger_funding_a_usd.filter(|v| v.is_finite()).unwrap_or(0.0)
    };
    let eff_b = if !pb.is_empty() {
        sum_b
    } else {
        state.ledger_funding_b_usd.filter(|v| v.is_finite()).unwrap_or(0.0)
    };
    let total = eff_a + eff_b;
    if total.is_finite() {
        let now = mixed_ctx.map(|c| c.ts_ms).unwrap_or_else(now_ms);
        state.last_ledger_reconcile_ms = Some(now);
        if !pa.is_empty() {
            state.ledger_funding_a_usd = Some(sum_a);
            state.last_settled_ms_a = Some(
                pa.iter()
                    .map(|p| p.ts_ms)
                    .filter(|&t| t > 0)
                    .max()
                    .unwrap_or(now),
            );
        }
        if !pb.is_empty() {
            state.ledger_funding_b_usd = Some(sum_b);
            state.last_settled_ms_b = Some(
                pb.iter()
                    .map(|p| p.ts_ms)
                    .filter(|&t| t > 0)
                    .max()
                    .unwrap_or(now),
            );
        }
        state.ledger_funding_usd = Some(total);
        if !pa.is_empty() && !pb.is_empty() {
            let mut unsettled_tail = 0.0_f64;
            let mut accounted_to_now = false;
            if let Some(ctx) = mixed_ctx {
                if let Some(cur_row) = ctx.cur_row {
                    if ctx.notional_usd.is_finite() && ctx.notional_usd > 0.0 {
                        let long_a = state.direction == Some(DirectionChoice::LongAShortB);
                        let tail_for = |last_settled: Option<i64>, ex_id: &str, sym: &str, cf_1h_bps: f64| -> f64 {
                            let Some(since) = last_settled else { return 0.0; };
                            let interval_h = ctx
                                .catalog
                                .get_exact(ex_id, sym)
                                .and_then(|m| m.funding_interval_h)
                                .filter(|v| v.is_finite() && *v > 0.0)
                                .unwrap_or(1.0);
                            let hours = ((now - since).max(0) as f64 / 3_600_000.0).min(interval_h);
                            let v = ctx.notional_usd * (cf_1h_bps / 10_000.0) * hours;
                            if v.is_finite() { v } else { 0.0 }
                        };
                        let cf_a = if long_a { -cur_row.rate_a_1h_bps } else { cur_row.rate_a_1h_bps };
                        let cf_b = if long_a { cur_row.rate_b_1h_bps } else { -cur_row.rate_b_1h_bps };
                        unsettled_tail = tail_for(state.last_settled_ms_a, &inst.leg_a.exchange_id, sym_a, cf_a)
                            + tail_for(state.last_settled_ms_b, &inst.leg_b.exchange_id, sym_b, cf_b);
                        accounted_to_now = true;
                    }
                }
            }
            state.accrued_funding_usd = total + unsettled_tail;
            let cursor_ts = if accounted_to_now {
                now
            } else {
                match (state.last_settled_ms_a, state.last_settled_ms_b) {
                    (Some(a), Some(b)) => a.max(b),
                    (Some(a), None) => a,
                    (None, Some(b)) => b,
                    (None, None) => now,
                }
            };
            state.last_funding_ts_ms = Some(
                state.last_funding_ts_ms.unwrap_or(cursor_ts).max(cursor_ts),
            );
        } else {
            // Mixed-interval partial settlement: one leg posted while the other leg has not yet
            // settled. Never overwrite `accrued_funding_usd` with single-leg `total`.
            let empty_is_a = pa.is_empty();
            if let Some(ctx) = mixed_ctx {
                if let Some(unsettled_accrual) = compute_single_leg_unsettled_funding_usd(
                    state, inst, sym_a, sym_b, ctx, empty_is_a,
                ) {
                    state.accrued_funding_usd = total + unsettled_accrual;
                    state.last_funding_ts_ms =
                        Some(state.last_funding_ts_ms.unwrap_or(now).max(now));
                }
            }
        }
        return true;
    }
    false
}

pub(crate) async fn reconcile_real_funding_payments_with_sync(
    sync: &crate::market::sync::SyncManager,
    inst: &StrategyInstance,
    state: &mut RotationState,
    sym_a: &str,
    sym_b: &str,
) -> bool {
    reconcile_real_funding_payments_inner(sync, inst, state, sym_a, sym_b, None).await
}

async fn reconcile_real_funding_payments(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    state: &mut RotationState,
    sym_a: &str,
    sym_b: &str,
) -> bool {
    reconcile_real_funding_payments_with_sync(&deps.exec.sync, inst, state, sym_a, sym_b).await
}

/// Default UTC funding settlement interval (1 hour in milliseconds).
const DEFAULT_FUNDING_INTERVAL_MS: i64 = 3_600_000;

/// Delay after each UTC settlement boundary before polling exchange funding ledgers (30s).
const FUNDING_RECONCILE_POST_HOUR_DELAY_MS: i64 = 30_000;

/// Minimum interval between failed/empty funding reconcile retries (60s).
const FUNDING_RECONCILE_RETRY_COOLDOWN_MS: i64 = 60_000;

/// Convert an optional funding settlement interval in hours to milliseconds.
/// Falls back to 1h (`3_600_000` ms) ONLY when `None`, non-finite, or non-positive.
#[inline]
fn funding_interval_ms(funding_interval_hours: Option<f64>) -> i64 {
    match funding_interval_hours {
        Some(h) if h.is_finite() && h > 0.0 => {
            ((h * DEFAULT_FUNDING_INTERVAL_MS as f64).round() as i64).max(1)
        }
        _ => DEFAULT_FUNDING_INTERVAL_MS,
    }
}

/// Returns true when `[opened_at_ms, now_ms]` crossed at least one UTC boundary
/// of `interval_ms` and at least `FUNDING_RECONCILE_POST_HOUR_DELAY_MS` elapsed past it.
#[inline]
fn crossed_settlement_boundary(opened_at_ms: i64, now_ms: i64, interval_ms: i64) -> bool {
    let iv = if interval_ms > 0 {
        interval_ms
    } else {
        DEFAULT_FUNDING_INTERVAL_MS
    };
    now_ms.div_euclid(iv) > opened_at_ms.div_euclid(iv)
        && now_ms.rem_euclid(iv) >= FUNDING_RECONCILE_POST_HOUR_DELAY_MS
}

/// Returns `Some(cur_bucket)` when an opened position crossed a UTC settlement boundary
/// for `interval_ms` (e.g. 1h/4h/8h), at least 30s elapsed past the boundary,
/// `cur_bucket` has not yet been reconciled, and at least 60s elapsed since the previous attempt.
fn should_attempt_funding_reconcile_for_interval(
    opened_at_ms: Option<i64>,
    now_ms: i64,
    last_ok_bucket: Option<i64>,
    last_attempt_ms: Option<i64>,
    interval_ms: i64,
) -> Option<i64> {
    let opened = opened_at_ms?;
    let iv = if interval_ms > 0 {
        interval_ms
    } else {
        DEFAULT_FUNDING_INTERVAL_MS
    };
    if !crossed_settlement_boundary(opened, now_ms, iv) {
        return None;
    }
    let cur_bucket = now_ms.div_euclid(iv);
    if last_ok_bucket == Some(cur_bucket) {
        return None;
    }
    if last_attempt_ms
        .is_some_and(|t| now_ms.saturating_sub(t) < FUNDING_RECONCILE_RETRY_COOLDOWN_MS)
    {
        return None;
    }
    Some(cur_bucket)
}

/// Returns `Some(cur_bucket)` when an opened position crossed a UTC hour boundary,
/// at least 30s elapsed past the boundary, `cur_bucket` has not yet been reconciled,
/// and at least 60s elapsed since the previous attempt.
#[cfg(test)]
fn should_attempt_hourly_funding_reconcile(
    opened_at_ms: Option<i64>,
    now_ms: i64,
    last_ok_bucket: Option<i64>,
    last_attempt_ms: Option<i64>,
) -> Option<i64> {
    should_attempt_funding_reconcile_for_interval(
        opened_at_ms,
        now_ms,
        last_ok_bucket,
        last_attempt_ms,
        DEFAULT_FUNDING_INTERVAL_MS,
    )
}

/// Resolve the pair's faster funding settlement interval (in hours, clamped to `[1.0, 8.0]`)
/// from `MarketCatalog`, matching `signal.rs` so 8h venues never have decay amplified 8x.
fn resolve_pair_funding_interval_hours(
    catalog: &crate::market::catalog::MarketCatalog,
    ex_a: &str,
    sym_a: &str,
    ex_b: &str,
    sym_b: &str,
) -> f64 {
    [
        catalog.get_exact(ex_a, sym_a).and_then(|m| m.funding_interval_h),
        catalog.get_exact(ex_b, sym_b).and_then(|m| m.funding_interval_h),
    ]
    .into_iter()
    .flatten()
    .filter(|h| h.is_finite() && *h > 0.0)
    .reduce(f64::min)
    .unwrap_or(1.0)
    .clamp(1.0, 8.0)
}

fn idle_utility_score(row: &RotationSignalRow) -> f64 {
    let v = if row.volume_score.is_finite() {
        row.volume_score.clamp(0.0, 1.0)
    } else {
        0.0
    };
    let f = if row.funding_score.is_finite() {
        row.funding_score.clamp(0.0, 1.0)
    } else {
        0.0
    };
    crate::strategy::funding::OMEGA_WEIGHT_VOLUME * v
        + crate::strategy::funding::OMEGA_WEIGHT_FUNDING * f
}

/// Select up to 5 highest-ranked tradable, non-cooled-down candidates that pass the
/// 5m `p25` (min 60s continuous span) `FundingSpreadRing` anti-spike gate and lie within 15% of
/// the top passing candidate's utility score (never scaling tiered `rank_score` offsets).
fn select_idle_candidates_for_timing<'a, F>(
    rows: &'a [RotationSignalRow],
    state: &RotationState,
    spread_rings: &mut HashMap<String, FundingSpreadRing>,
    strategy_id: &str,
    params: &RotationParams,
    ts: i64,
    mut interval_for_row: F,
) -> Result<Vec<&'a RotationSignalRow>, Option<String>>
where
    F: FnMut(&RotationSignalRow) -> f64,
{
    const MAX_TIMING_CANDIDATES: usize = 5;
    const SCORE_TOLERANCE_RATIO: f64 = 0.85;

    let mut first_spike_note: Option<String> = None;
    let mut passed: Vec<&'a RotationSignalRow> = Vec::with_capacity(MAX_TIMING_CANDIDATES);
    let mut top_utility: Option<f64> = None;

    for (idx, row) in rows.iter().enumerate() {
        if !row.tradable || state.is_symbol_cooled_down(&row.symbol, ts) {
            continue;
        }
        let util = idle_utility_score(row);
        if let Some(best_u) = top_utility {
            if best_u <= 0.0 {
                break;
            }
            if util < best_u * SCORE_TOLERANCE_RATIO {
                continue;
            }
        }
        let skey = format!("{strategy_id}:{}:{}", row.symbol, row.direction);
        let sring = spread_rings.entry(skey).or_default();
        if idx >= 30 {
            sring.push(ts, row.gross_spread_1h_bps);
        }
        let interval_h = interval_for_row(row);
        match check_conservative_spread_gate(sring, row, params, interval_h, ts) {
            Ok(()) => {
                if top_utility.is_none() {
                    top_utility = Some(util);
                }
                passed.push(row);
                if passed.len() >= MAX_TIMING_CANDIDATES || top_utility.unwrap_or(0.0) <= 0.0 {
                    break;
                }
            }
            Err(note) => {
                if first_spike_note.is_none() {
                    first_spike_note = Some(note);
                }
            }
        }
    }
    if passed.is_empty() {
        Err(first_spike_note)
    } else {
        Ok(passed)
    }
}

/// Select the single highest-ranked passing candidate (thin wrapper used by unit tests).
#[cfg(test)]
fn select_best_idle_candidate<'a>(
    rows: &'a [RotationSignalRow],
    state: &RotationState,
    spread_rings: &mut HashMap<String, FundingSpreadRing>,
    strategy_id: &str,
    params: &RotationParams,
    ts: i64,
) -> Result<&'a RotationSignalRow, Option<String>> {
    select_idle_candidates_for_timing(rows, state, spread_rings, strategy_id, params, ts, |_| 1.0)
        .map(|list| list[0])
}

fn check_conservative_spread_gate(
    ring: &FundingSpreadRing,
    best: &RotationSignalRow,
    params: &RotationParams,
    interval_hours: f64,
    now_ms: i64,
) -> Result<(), String> {
    if !ring.is_warm_at(now_ms) {
        return Err(format!(
            "候选 {} 5m 稳健费率差预热中 ({}/{}s)，等待确认持续性",
            best.symbol,
            ring.elapsed_ms() / 1_000,
            ring.min_span_ms() / 1_000
        ));
    }
    const APR_PER_1H_BPS: f64 = 87.60;
    let next_spread_1h_bps = best.next_apr_pct.map(|n| n / APR_PER_1H_BPS);
    let cons_1h_bps = ring.conservative_spread_1h_bps(best.gross_spread_1h_bps, next_spread_1h_bps);
    let c_eff = if best.effective_cost_bps.is_finite() && best.effective_cost_bps > 0.0 {
        best.effective_cost_bps
    } else {
        best.round_trip_fee_bps
            + best
                .depth_cost_bps
                .filter(|v| v.is_finite() && *v >= 0.0)
                .unwrap_or(0.0)
    };
    let lambda_f = crate::strategy::funding::estimate_funding_decay_lambda(
        best.gross_spread_1h_bps,
        next_spread_1h_bps,
        interval_hours,
    );
    let adverse_basis = best.basis_bps.map(|b| (-b).max(0.0)).unwrap_or(0.0);
    let tail_depth = (best.stress_cost_bps - c_eff).max(0.0);
    let stress_depth = (best.stress_cost_bps - best.round_trip_fee_bps).max(0.0);
    let (sigma_basis, sigma_mark_1h_pct) =
        crate::strategy::funding::estimate_ev_risk_inputs(adverse_basis, tail_depth, stress_depth);
    let ev = crate::strategy::funding::evaluate_survival_ev(
        &crate::strategy::funding::SurvivalEvInput {
            s_1h_bps: cons_1h_bps,
            c_eff_bps: c_eff,
            lambda_f,
            sigma_basis_bps: sigma_basis,
            kappa_b: 1.0,
            close_corridor_pct: best.close_corridor_pct.max(0.1),
            sigma_mark_1h_pct,
        },
    );
    if !ev.feasible || ev.net_apr_pct + 1e-9 < params.min_apr_pct {
        return Err(format!(
            "候选 {} 5m 稳健费率差(p25)净年化 {:.1}% < {:.1}%，过滤瞬时尖峰",
            best.symbol, ev.net_apr_pct, params.min_apr_pct
        ));
    }
    Ok(())
}

fn check_pre_open_depth(depth_cost_bps: Option<f64>, symbol: &str) -> Result<(), String> {
    match depth_cost_bps {
        Some(v) if v.is_finite() => Ok(()),
        _ => Err(format!("候选 {symbol} 等待双腿实时盘口深度就绪后再开仓")),
    }
}

/// Filter live orders for `sync_protect_orders`:
/// - Exclude terminal orders and `OrderStatus::Unresolved` (never treat unconfirmed orders as live protection).
/// - When `o.tpsl` is `None` but `o.reduce_only || o.is_position_tpsl` and `o.trigger_px` is present,
///   infer `"sl"` vs `"tp"` from `is_long` and `trigger_px` vs `mark_px` so Hyperliquid
///   `"Trigger Market"` orders aren't duplicated on cold restart.
/// - Fall back to `client_order_id` whenever `order_id` is empty so cancel calls always carry an identifier.
fn collect_confirmed_protect_orders(
    orders: Vec<crate::core::types::OrderInfo>,
    account_id: &str,
    sym: &str,
    is_long: bool,
    mark_px: f64,
    corridor_lower_px: Option<f64>,
    corridor_upper_px: Option<f64>,
) -> Vec<ExistingProtectOrder> {
    let valid_bounds = corridor_lower_px
        .zip(corridor_upper_px)
        .filter(|&(lo, hi)| lo.is_finite() && hi.is_finite() && lo > 0.0 && lo < hi);
    orders
        .into_iter()
        .filter(|o| {
            o.account_id == account_id
                && o.symbol.eq_ignore_ascii_case(sym)
                && !o.status.is_terminal()
                && o.status != crate::core::types::OrderStatus::Unresolved
                && (o.tpsl.is_some()
                    || ((o.reduce_only || o.is_position_tpsl) && o.trigger_px.is_some()))
        })
        .filter_map(|o| {
            let trig = o.trigger_px?;
            let tpsl = match o.tpsl {
                Some(t) => t,
                None if (o.reduce_only || o.is_position_tpsl) && trig.is_finite() && trig > 0.0 => {
                    if let Some((lo, hi)) = valid_bounds {
                        let is_near_lower = (trig - lo).abs() <= (hi - trig).abs();
                        if is_long == is_near_lower {
                            "sl".to_string()
                        } else {
                            "tp".to_string()
                        }
                    } else if mark_px.is_finite() && mark_px > 0.0 && (trig - mark_px).abs() > 0.0 {
                        if (is_long && trig < mark_px) || (!is_long && trig > mark_px) {
                            "sl".to_string()
                        } else {
                            "tp".to_string()
                        }
                    } else {
                        return None;
                    }
                }
                None => return None,
            };
            let cancel_id = if o.order_id.is_empty() {
                o.client_order_id
            } else {
                o.order_id
            };
            Some(ExistingProtectOrder {
                order_id: cancel_id,
                tpsl,
                trigger_px: trig,
                quantity: o.quantity,
                is_position_tpsl: o.is_position_tpsl,
            })
        })
        .collect()
}

/// Validate that BOTH legs have connected, non-degraded live account snapshots with `ts > 0`.
fn check_pre_open_live_health(
    live_a: Option<&crate::core::types::AccountLive>,
    live_b: Option<&crate::core::types::AccountLive>,
) -> Result<(), String> {
    let check_leg =
        |label: &str, live: Option<&crate::core::types::AccountLive>| -> Result<(), String> {
            match live {
                Some(a) if a.status == "connected" && !a.degraded && a.ts > 0 => Ok(()),
                Some(a) => Err(format!(
                    "{label} 账户状态未就绪 (status={}, degraded={}, ts={})，保持扫描",
                    a.status, a.degraded, a.ts
                )),
                None => Err(format!("{label} 账户实时状态缺失，等待同步后再开仓")),
            }
        };
    check_leg("A 腿", live_a)?;
    check_leg("B 腿", live_b)?;
    Ok(())
}

/// Minimum free-margin safety multiplier (`1.05x`) required on BOTH legs before opening.
const PRE_OPEN_MARGIN_BUFFER: f64 = 1.05;

/// Validate that BOTH legs report a finite `available_usd >= margin_per_leg_usd * 1.05`.
/// Fails closed with a clear status note when either leg's available balance is unknown or insufficient.
fn check_pre_open_margin(
    avail_a: Option<f64>,
    avail_b: Option<f64>,
    margin_per_leg_usd: f64,
) -> Result<(), String> {
    let required = margin_per_leg_usd * PRE_OPEN_MARGIN_BUFFER;
    if !required.is_finite() || required <= 0.0 {
        return Err("单腿保证金配置无效，暂不开仓".to_string());
    }
    let check_leg = |label: &str, avail: Option<f64>| -> Result<(), String> {
        match avail {
            Some(v) if v.is_finite() && v >= required => Ok(()),
            Some(v) if v.is_finite() => Err(format!(
                "{label} 可用保证金不足 ({v:.2} < {required:.2} USD)，保持扫描"
            )),
            _ => Err(format!("{label} 可用保证金尚未就绪，等待余额同步后再开仓")),
        }
    };
    check_leg("A 腿", avail_a)?;
    check_leg("B 腿", avail_b)?;
    Ok(())
}

fn check_pre_open_live_and_margin(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    margin_per_leg_usd: f64,
) -> Result<(crate::core::types::AccountLive, crate::core::types::AccountLive), String> {
    let live_a = deps.exec.sync.get_live(&inst.leg_a.account_id);
    let live_b = deps.exec.sync.get_live(&inst.leg_b.account_id);
    check_pre_open_live_health(live_a.as_ref(), live_b.as_ref())?;
    let avail_a = live_a.as_ref().and_then(|a| a.available_usd);
    let avail_b = live_b.as_ref().and_then(|a| a.available_usd);
    check_pre_open_margin(avail_a, avail_b, margin_per_leg_usd)?;
    let (Some(la), Some(lb)) = (live_a, live_b) else {
        return Err("账户实时快照缺失".to_string());
    };
    Ok((la, lb))
}

/// True when a non-urgent `Closing` wait must immediately escalate to urgent close
/// because the live mark price has breached the soft close corridor.
fn should_escalate_closing_to_urgent(
    urgent: bool,
    mark_px: f64,
    corridor: Option<&crate::strategy::rotation::corridor::CorridorPlan>,
) -> bool {
    !urgent && corridor.is_some_and(|plan| is_close_corridor_breached(mark_px, plan))
}

/// P1-2(a): Escalate a non-urgent `Closing` wait immediately to forced close
/// when funding flips severely negative (`APR < -20%`).
fn should_escalate_closing_funding_to_urgent(
    urgent: bool,
    current_gross_apr_pct: Option<f64>,
) -> bool {
    !urgent
        && current_gross_apr_pct.is_some_and(|apr| apr.is_finite() && apr < -20.0)
}

/// Resolve distinct per-leg mark prices (`live position mark_price` -> `catalog` -> `fallback_px`).
fn resolve_leg_mark_prices(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    fallback_px: f64,
) -> (f64, f64) {
    let find_mark = |acc_id: &str, ex_id: &str, sym: &str| -> f64 {
        deps.exec
            .sync
            .get_live(acc_id)
            .and_then(|a| {
                a.positions
                    .iter()
                    .find(|p| p.symbol.eq_ignore_ascii_case(sym))
                    .map(|p| p.mark_price)
            })
            .filter(|p| p.is_finite() && *p > 0.0)
            .or_else(|| {
                deps.exec
                    .catalog
                    .get_quote_px(ex_id, sym)
                    .filter(|p| p.is_finite() && *p > 0.0)
            })
            .unwrap_or(fallback_px)
    };
    (
        find_mark(&inst.leg_a.account_id, &inst.leg_a.exchange_id, sym_a),
        find_mark(&inst.leg_b.account_id, &inst.leg_b.exchange_id, sym_b),
    )
}

/// Cancel open orders on both legs and return `true` iff every cancel succeeded.
async fn cancel_both_legs_open_orders_checked(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    include_protect: bool,
) -> bool {
    let ((_, ok_a), (_, ok_b)) = tokio::join!(
        execution::cancel_open_orders_for_leg_with_status(
            &deps.exec,
            &inst.leg_a.account_id,
            sym_a,
            include_protect,
        ),
        execution::cancel_open_orders_for_leg_with_status(
            &deps.exec,
            &inst.leg_b.account_id,
            sym_b,
            include_protect,
        ),
    );
    ok_a && ok_b
}

/// Best-effort cancel open orders (and optionally protective TP/SL orders) on both legs.
async fn cancel_both_legs_open_orders(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    include_protect: bool,
) {
    let _ = cancel_both_legs_open_orders_checked(deps, inst, sym_a, sym_b, include_protect).await;
}

/// Minimum filled fraction of `close_qty` required to consider a close complete
/// without keeping `RotationPhase::Closing` for the next tick.
const CLOSE_COMPLETE_FILL_RATIO: f64 = 0.98;

#[derive(Debug, PartialEq)]
enum OpeningRecoveryDecision {
    Wait,
    OpenCompleted { anchor_px: f64, filled_qty: f64 },
    OpenAborted,
    ImbalanceDetected,
}

#[derive(Debug, PartialEq, Eq)]
enum ZeroCloseQtyDecision {
    CompleteClose,
    ImbalanceDetected,
}

#[derive(Debug, PartialEq, Eq)]
enum PreCloseLegsDecision {
    ProceedTwoLegClose,
    CompleteClose,
    ImbalanceDetected,
}

#[derive(Debug, PartialEq, Eq)]
enum CloseHedgedDecision {
    CompleteClose,
    ContinueClosing,
    ImbalanceDetected,
}

/// Decide how `RotationPhase::Opening` crash-recovery should proceed after gating on
/// startup grace window and authoritative REST positions.
fn decide_opening_recovery(
    in_grace: bool,
    auth_legs: Option<ObservedLegs>,
    all_cancels_ok: bool,
    step_a: f64,
    step_b: f64,
) -> OpeningRecoveryDecision {
    if in_grace {
        return OpeningRecoveryDecision::Wait;
    }
    let Some(legs) = auth_legs else {
        return OpeningRecoveryDecision::Wait;
    };
    if legs.is_hedged(step_a, step_b) {
        OpeningRecoveryDecision::OpenCompleted {
            anchor_px: legs.mark_px,
            filled_qty: legs.qty_a.abs().min(legs.qty_b.abs()),
        }
    } else if legs.both_flat(step_a, step_b) {
        if all_cancels_ok {
            OpeningRecoveryDecision::OpenAborted
        } else {
            OpeningRecoveryDecision::Wait
        }
    } else {
        OpeningRecoveryDecision::ImbalanceDetected
    }
}

/// True when both legs are flat relative to their respective venue step sizes.
fn legs_both_flat(legs: ObservedLegs, step_a: f64, step_b: f64) -> bool {
    legs.both_flat(step_a, step_b)
}

/// Decide how `run_close` should proceed when `close_qty <= 0.0`.
fn decide_zero_close_qty(legs: ObservedLegs, step_a: f64, step_b: f64) -> ZeroCloseQtyDecision {
    if legs_both_flat(legs, step_a, step_b) {
        ZeroCloseQtyDecision::CompleteClose
    } else {
        ZeroCloseQtyDecision::ImbalanceDetected
    }
}

/// Decide how `run_close` should proceed after authoritative REST confirmation when
/// `close_qty <= 0.0` or `!legs.is_hedged(step_a, step_b)`.
fn decide_pre_close_legs(legs: ObservedLegs, step_a: f64, step_b: f64) -> PreCloseLegsDecision {
    let close_qty = legs.qty_a.abs().min(legs.qty_b.abs());
    if close_qty <= 0.0 {
        return match decide_zero_close_qty(legs, step_a, step_b) {
            ZeroCloseQtyDecision::CompleteClose => PreCloseLegsDecision::CompleteClose,
            ZeroCloseQtyDecision::ImbalanceDetected => PreCloseLegsDecision::ImbalanceDetected,
        };
    }
    if legs.both_flat(step_a, step_b) {
        PreCloseLegsDecision::CompleteClose
    } else if !legs.is_hedged(step_a, step_b) {
        PreCloseLegsDecision::ImbalanceDetected
    } else {
        PreCloseLegsDecision::ProceedTwoLegClose
    }
}

/// Decide whether a hedged close fill completed the close, must keep `Closing`,
/// or left residual single-leg exposure that must route to `Reconciling`.
fn decide_close_hedged(
    post_legs: ObservedLegs,
    step_a: f64,
    step_b: f64,
    post_legs_both_flat: bool,
) -> CloseHedgedDecision {
    if post_legs_both_flat {
        return CloseHedgedDecision::CompleteClose;
    }
    if post_legs.both_flat(step_a, step_b) {
        return CloseHedgedDecision::ContinueClosing;
    }
    let residual_asymmetry = (post_legs.qty_a.abs() - post_legs.qty_b.abs()).abs();
    let step_tol = step_a.max(step_b).max(1e-9);
    if residual_asymmetry > step_tol || !post_legs.is_hedged(step_a, step_b) {
        CloseHedgedDecision::ImbalanceDetected
    } else {
        CloseHedgedDecision::ContinueClosing
    }
}

/// P1-1: Never mask an asymmetric partial close inside `ContinueClosing`.
/// Only `CompleteClose` requires `auth_confirmed == true`; an observed imbalance
/// routes immediately to `ImbalanceDetected` (`Reconciling`).
fn decide_close_hedged_after_fill(
    post_legs: ObservedLegs,
    step_a: f64,
    step_b: f64,
    post_legs_both_flat: bool,
    auth_confirmed: bool,
) -> CloseHedgedDecision {
    if !auth_confirmed {
        if !post_legs.both_flat(step_a, step_b)
            && matches!(
                decide_close_hedged(post_legs, step_a, step_b, post_legs_both_flat),
                CloseHedgedDecision::ImbalanceDetected
            )
        {
            return CloseHedgedDecision::ImbalanceDetected;
        }
        return CloseHedgedDecision::ContinueClosing;
    }
    decide_close_hedged(post_legs, step_a, step_b, post_legs_both_flat)
}

fn update_stats_note(deps: &RunnerDeps, id: &str, note: &str, ts: i64) {
    let mut map = lock_recover(&deps.stats);
    let st = map.entry(id.to_string()).or_default();
    st.last_eval_ms = Some(ts);
    st.status_note = Some(note.to_string());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn closing_state() -> RotationState {
        RotationState {
            phase: RotationPhase::Closing,
            active_symbol: Some("BTC".into()),
            leg_a_symbol: Some("BTC".into()),
            leg_b_symbol: Some("BTC-USD".into()),
            close_urgent: false,
            direction: Some(DirectionChoice::LongAShortB),
            anchor_px: Some(100_000.0),
            safe_leverage: Some(5.0),
            target_qty: Some(1.0),
            opened_at_ms: Some(1_000),
            wait_started_ms: Some(2_000),
            resume_at_ms: None,
            last_reason: Some("closing".into()),
            cycle_count: 0,
            accrued_funding_usd: 0.0,
            ledger_funding_usd: None,
            ledger_funding_a_usd: None,
            ledger_funding_b_usd: None,
            last_ledger_reconcile_ms: None,
            last_settled_ms_a: None,
            last_settled_ms_b: None,
            mild_neg_since_ms: None,
            entry_fee_usd: None,
            close_cloids: Vec::new(),
            last_funding_bucket: None,
            last_funding_ts_ms: None,
            closed_tranche_notional_usd: 0.0,
            closed_tranche_fee_usd: 0.0,
            closed_tranche_pnl_usd: 0.0,
            close_reason: None,
            locked_hold_max_min: None,
            close_slippage_cap_bps: None,
            last_close_loss_exit: false,
            symbol_cooldowns: std::collections::HashMap::new(),
            unreconciled_pnl: false,
            fee_drift_warning: None,
        }
    }

    #[test]
    fn zero_close_qty_with_one_open_leg_triggers_imbalance_and_preserves_active_symbol() {
        let legs = ObservedLegs {
            qty_a: 1.0,
            qty_b: 0.0,
            ..Default::default()
        };
        assert_eq!(
            decide_zero_close_qty(legs, 0.001, 0.001),
            ZeroCloseQtyDecision::ImbalanceDetected
        );

        let params = RotationParams::default();
        let st = closing_state();
        let (next, _) = step(
            &st,
            RotationEvent::ImbalanceDetected {
                now_ms: 3_000,
                reason: "orphan leg".into(),
            },
            &params,
        );
        assert_eq!(next.phase, RotationPhase::Reconciling);
        assert_eq!(next.active_symbol.as_deref(), Some("BTC"));
    }

    #[test]
    fn partial_close_fill_does_not_complete_close() {
        let hedged_remaining = ObservedLegs {
            qty_a: 5.0,
            qty_b: -5.0,
            ..Default::default()
        };
        assert_eq!(
            decide_close_hedged(hedged_remaining, 0.001, 0.001, false),
            CloseHedgedDecision::ContinueClosing
        );
        let flat = ObservedLegs {
            qty_a: 0.0,
            qty_b: 0.0,
            ..Default::default()
        };
        // Local flat without authoritative confirmation must not complete close or falsely alarm.
        assert_eq!(
            decide_close_hedged(flat, 0.001, 0.001, false),
            CloseHedgedDecision::ContinueClosing
        );
        assert_eq!(
            decide_close_hedged(flat, 0.001, 0.001, true),
            CloseHedgedDecision::CompleteClose
        );
    }

    #[test]
    fn opening_crash_recovery_skips_when_in_grace_or_rest_unavailable() {
        let flat = ObservedLegs {
            qty_a: 0.0,
            qty_b: 0.0,
            mark_px: 100_000.0,
            ..Default::default()
        };
        let hedged = ObservedLegs {
            qty_a: 1.0,
            qty_b: -1.0,
            mark_px: 100_000.0,
            ..Default::default()
        };
        let orphan = ObservedLegs {
            qty_a: 1.0,
            qty_b: 0.0,
            mark_px: 100_000.0,
            ..Default::default()
        };

        // Grace window active: never declare flat, hedged, or imbalanced.
        assert_eq!(
            decide_opening_recovery(true, Some(flat), true, 0.001, 0.001),
            OpeningRecoveryDecision::Wait
        );
        assert_eq!(
            decide_opening_recovery(true, Some(orphan), true, 0.001, 0.001),
            OpeningRecoveryDecision::Wait
        );

        // Authoritative REST returned None: fail closed and wait.
        assert_eq!(
            decide_opening_recovery(false, None, true, 0.001, 0.001),
            OpeningRecoveryDecision::Wait
        );

        // Authoritative REST confirmed states.
        assert_eq!(
            decide_opening_recovery(false, Some(hedged), false, 0.001, 0.001),
            OpeningRecoveryDecision::OpenCompleted {
                anchor_px: 100_000.0,
                filled_qty: 1.0,
            }
        );
        assert_eq!(
            decide_opening_recovery(false, Some(flat), true, 0.001, 0.001),
            OpeningRecoveryDecision::OpenAborted
        );
        assert_eq!(
            decide_opening_recovery(false, Some(flat), false, 0.001, 0.001),
            OpeningRecoveryDecision::Wait
        );
        assert_eq!(
            decide_opening_recovery(false, Some(orphan), false, 0.001, 0.001),
            OpeningRecoveryDecision::ImbalanceDetected
        );
    }

    #[test]
    fn asymmetric_legs_in_close_route_to_imbalance_and_never_complete_close() {
        let asymmetric = ObservedLegs {
            qty_a: 10.0,
            qty_b: -1.0,
            mark_px: 100.0,
            ..Default::default()
        };
        assert_eq!(
            decide_pre_close_legs(asymmetric, 0.001, 0.001),
            PreCloseLegsDecision::ImbalanceDetected
        );
        assert_eq!(
            decide_close_hedged(asymmetric, 0.001, 0.001, false),
            CloseHedgedDecision::ImbalanceDetected
        );

        // After closing min(|10|, |-1|) = 1.0, 9.0 residual on leg A must also route to Reconciling.
        let residual_orphan = ObservedLegs {
            qty_a: 9.0,
            qty_b: 0.0,
            mark_px: 100.0,
            ..Default::default()
        };
        assert_eq!(
            decide_close_hedged(residual_orphan, 0.001, 0.001, false),
            CloseHedgedDecision::ImbalanceDetected
        );

        // Symmetric hedged legs proceed normally to two-leg close.
        let hedged = ObservedLegs {
            qty_a: 10.0,
            qty_b: -10.0,
            mark_px: 100.0,
            ..Default::default()
        };
        assert_eq!(
            decide_pre_close_legs(hedged, 0.001, 0.001),
            PreCloseLegsDecision::ProceedTwoLegClose
        );

        // Verify state machine preserves active_symbol when routing to Reconciling.
        let params = RotationParams::default();
        let st = closing_state();
        let (next, _) = step(
            &st,
            RotationEvent::ImbalanceDetected {
                now_ms: 4_000,
                reason: "asymmetric close".into(),
            },
            &params,
        );
        assert_eq!(next.phase, RotationPhase::Reconciling);
        assert_eq!(next.active_symbol.as_deref(), Some("BTC"));
    }

    #[test]
    fn zero_close_qty_when_both_flat_completes_close_cleanly() {
        let legs = ObservedLegs {
            qty_a: 0.0,
            qty_b: 0.0,
            ..Default::default()
        };
        assert_eq!(
            decide_zero_close_qty(legs, 0.001, 0.001),
            ZeroCloseQtyDecision::CompleteClose
        );

        // Sub-step dust on each leg is treated as flat using per-leg step sizes.
        let dust = ObservedLegs {
            qty_a: 0.0005,
            qty_b: -0.005,
            ..Default::default()
        };
        assert_eq!(
            decide_zero_close_qty(dust, 0.001, 0.01),
            ZeroCloseQtyDecision::CompleteClose
        );

        let params = RotationParams::default();
        let st = closing_state();
        let (next, _) = step(
            &st,
            RotationEvent::CloseCompleted {
                now_ms: 3_000,
                reason: "done".into(),
            },
            &params,
        );
        assert_eq!(next.phase, RotationPhase::Cooldown);
        assert_eq!(next.active_symbol, None);
    }

    #[tokio::test]
    async fn persist_state_if_dirty_skips_unchanged_and_persists_changes_async() {
        let root =
            std::env::temp_dir().join(format!("deun_rot_exec_dirty_test_{}", uuid::Uuid::new_v4()));
        let data_dir = root.join("data");
        let paths = crate::portable::PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root.clone(),
            data_dir,
        };
        let db = Arc::new(crate::data_engine::DataEngine::open(paths).unwrap());
        let cache = RotationRuntimeCache::new();
        let mut st = closing_state();

        let read_updated_at = |engine: &crate::data_engine::DataEngine, id: &str| -> i64 {
            engine
                .transaction(|conn| {
                    conn.query_row(
                        "SELECT updated_at_ms FROM rotation_state WHERE strategy_id = ?1",
                        rusqlite::params![id],
                        |r| r.get::<_, i64>(0),
                    )
                    .map_err(|e| e.to_string())
                })
                .unwrap()
        };

        // First persist must write to SQLite.
        assert!(persist_state_if_dirty(&db, &cache, "rot-dirty", false, &st, 1_000).await);
        assert_eq!(read_updated_at(&db, "rot-dirty"), 1_000);
        assert_eq!(load_rotation_state(&db, "rot-dirty"), st);

        // Identical state + record_only must skip SQLite write (timestamp stays 1_000).
        assert!(!persist_state_if_dirty(&db, &cache, "rot-dirty", false, &st, 2_000).await);
        assert_eq!(read_updated_at(&db, "rot-dirty"), 1_000);

        // Mutating a state field must trigger an async SQLite write.
        st.anchor_px = Some(101_500.0);
        assert!(persist_state_if_dirty(&db, &cache, "rot-dirty", false, &st, 3_000).await);
        assert_eq!(read_updated_at(&db, "rot-dirty"), 3_000);
        assert_eq!(load_rotation_state(&db, "rot-dirty"), st);

        // Toggling record_only must also trigger a SQLite write.
        assert!(persist_state_if_dirty(&db, &cache, "rot-dirty", true, &st, 4_000).await);
        assert_eq!(read_updated_at(&db, "rot-dirty"), 4_000);

        // Unchanged after toggle must skip again.
        assert!(!persist_state_if_dirty(&db, &cache, "rot-dirty", true, &st, 5_000).await);
        assert_eq!(read_updated_at(&db, "rot-dirty"), 4_000);

        let _ = std::fs::remove_dir_all(&root);
    }

    fn sample_signal_row(
        symbol: &str,
        direction: &str,
        tradable: bool,
        gross_spread_1h_bps: f64,
        round_trip_fee_bps: f64,
    ) -> RotationSignalRow {
        RotationSignalRow {
            symbol: symbol.into(),
            leg_a_symbol: symbol.into(),
            leg_b_symbol: format!("{symbol}-USD"),
            direction: direction.into(),
            direction_label: "多A空B".into(),
            tradable,
            block_reasons: vec![],
            rank_score: 100.0,
            rate_a_1h_bps: 0.0,
            rate_b_1h_bps: gross_spread_1h_bps,
            gross_spread_1h_bps,
            gross_apr_pct: gross_spread_1h_bps * 87.6,
            net_apr_pct: gross_spread_1h_bps * 87.6,
            next_apr_pct: None,
            next_funding_time_ms: None,
            round_trip_fee_bps,
            breakeven_hours: None,
            floor_rate_warning: false,
            mark_px: 100.0,
            safe_leverage: 10.0,
            corridor_pct: 5.0,
            close_corridor_pct: 2.0,
            upper_liq_px: 105.0,
            lower_liq_px: 95.0,
            target_notional_usd: 1_000.0,
            target_qty: 10.0,
            basis_bps: Some(0.0),
            raw_basis_bps: Some(0.0),
            depth_cost_bps: Some(2.0),
            volume_24h_usd: Some(1_000_000.0),
            maker_leg_label: "自动低费腿".into(),
            recv_next_funding_ms: None,
            pay_next_funding_ms: None,
            elastic_tp_bps: 0.0,
            auto_hold_min: 60.0,
            auto_hold_max: 120.0,
            auto_maker_timeout_sec: 60.0,
            volume_score: 0.5,
            funding_score: 0.5,
            auto_depth_cap_bps: 4.0,
            expected_net_usd: 0.0,
            effective_cost_bps: 0.0,
            stress_cost_bps: 0.0,
            optimal_qty_ratio: 1.0,
            optimal_hold_hours: 0.0,
            diffusion_horizon_hours: 24.0,
            expected_net_bps: 1.0,
            has_fresh_book: true,
            is_active_holding: false,
            active_holding_notional_usd: None,
            active_holding_qty: None,
            active_effective_leverage: None,
        }
    }

    #[test]
    fn compute_leg_realized_price_pnl_uses_actual_fills_and_falls_back_when_missing() {
        // Long Leg A (+0.858 @ 139.50 -> 139.89) and Short Leg B (-0.858 @ 139.52 -> 139.87)
        let pnl = compute_leg_realized_price_pnl(
            0.858,
            Some(139.50),
            Some(139.89),
            -0.858,
            Some(139.52),
            Some(139.87),
        )
        .expect("both legs have valid entry and fill prices");
        let expected = 0.858 * (139.89 - 139.50) + (-0.858) * (139.87 - 139.52);
        assert!(
            (pnl - expected).abs() < 1e-9,
            "got {pnl}, expected {expected}"
        );

        // Missing real fill price on either leg -> None (caller falls back to uPnL).
        assert!(compute_leg_realized_price_pnl(
            0.858,
            Some(139.50),
            None,
            -0.858,
            Some(139.52),
            Some(139.87),
        )
        .is_none());
    }

    #[test]
    fn compute_est_round_trip_cost_uses_min_hedged_notional_and_includes_depth() {
        // Hedged: min(1.0, 1.05) * 10_000 = 10_000 USD; (12 + 3) bps = 15 USD.
        let cost = compute_est_round_trip_cost_usd(1.0, -1.05, 10_000.0, 12.0, Some(3.0));
        assert!((cost - 15.0).abs() < 1e-9);

        // Single leg: max(1.0, 0.0) * 10_000 = 10_000 USD; 12 bps = 12 USD.
        let single = compute_est_round_trip_cost_usd(1.0, 0.0, 10_000.0, 12.0, None);
        assert!((single - 12.0).abs() < 1e-9);
    }

    #[test]
    fn accrue_hourly_funding_is_idempotent_per_bucket_and_respects_direction_sign() {
        let mut st = RotationState {
            phase: RotationPhase::Holding,
            direction: Some(DirectionChoice::LongAShortB),
            ..Default::default()
        };
        let row_pos = sample_signal_row("BTC", "longAShortB", true, 2.0, 12.0);
        let row_neg = sample_signal_row("BTC", "shortALongB", true, 3.0, 12.0);

        let hour0 = 100 * 3_600_000;
        // First tick initializes bucket and timestamp without retroactive credit.
        accrue_hourly_funding(&mut st, hour0, 10_000.0, 100.0, Some(&row_pos));
        assert_eq!(st.last_funding_bucket, Some(100));
        assert_eq!(st.last_funding_ts_ms, Some(hour0));
        assert!((st.accrued_funding_usd - 0.0).abs() < 1e-9);

        // Mid-hour tick (+30m) continuously accrues half-hour funding: +1.0 USD.
        accrue_hourly_funding(&mut st, hour0 + 1_800_000, 10_000.0, 100.0, Some(&row_pos));
        assert!((st.accrued_funding_usd - 1.0).abs() < 1e-9);

        // Next hour bucket (+1h exact): total +10_000 * (2 / 10_000) * 1.0 = +2.0 USD.
        accrue_hourly_funding(&mut st, hour0 + 3_600_000, 10_000.0, 100.0, Some(&row_pos));
        assert_eq!(st.last_funding_bucket, Some(101));
        assert_eq!(st.last_funding_ts_ms, Some(hour0 + 3_600_000));
        assert!((st.accrued_funding_usd - 2.0).abs() < 1e-9);

        // Non-increasing timestamp -> strict no-op (monotonic idempotency).
        accrue_hourly_funding(&mut st, hour0 + 3_600_000, 10_000.0, 100.0, Some(&row_pos));
        assert!((st.accrued_funding_usd - 2.0).abs() < 1e-9);

        // Opposite direction in bucket 103 (+2h exact): -10_000 * (3 / 10_000) * 2.0 = -6.0 USD => net -4.0 USD.
        accrue_hourly_funding(
            &mut st,
            hour0 + 3 * 3_600_000,
            10_000.0,
            100.0,
            Some(&row_neg),
        );
        assert_eq!(st.last_funding_bucket, Some(103));
        assert!((st.accrued_funding_usd - (-4.0)).abs() < 1e-9);
    }

    #[test]
    fn accrue_hourly_funding_prorates_short_utc_hour_rollover() {
        let mut st = RotationState {
            phase: RotationPhase::Holding,
            direction: Some(DirectionChoice::LongAShortB),
            ..Default::default()
        };
        let row = sample_signal_row("BTC", "longAShortB", true, 360.0, 12.0);
        let hour1 = 101 * 3_600_000;
        // Open 10s before UTC hour rollover, next tick 10s after (20s elapsed total).
        accrue_hourly_funding(&mut st, hour1 - 10_000, 10_000.0, 100.0, Some(&row));
        accrue_hourly_funding(&mut st, hour1 + 10_000, 10_000.0, 100.0, Some(&row));
        let expected = 10_000.0 * (360.0 / 10_000.0) * (20_000.0 / 3_600_000.0);
        assert!((st.accrued_funding_usd - expected).abs() < 1e-9);
    }

    #[test]
    fn accrue_funding_with_interval_uses_real_4h_and_8h_buckets() {
        let row = sample_signal_row("BTC", "longAShortB", true, 2.0, 12.0);
        let h4_ms = 4 * 3_600_000_i64;
        let h8_ms = 8 * 3_600_000_i64;

        // 4h venue: starting at UTC 08:00 (bucket 2), advancing +1h/+2h/+3h must stay in bucket 2.
        let mut st_4h = RotationState {
            phase: RotationPhase::Holding,
            direction: Some(DirectionChoice::LongAShortB),
            ..Default::default()
        };
        let t0_4h = 2 * h4_ms;
        accrue_hourly_funding_with_interval(&mut st_4h, t0_4h, 10_000.0, 100.0, Some(&row), h4_ms);
        assert_eq!(st_4h.last_funding_bucket, Some(2));
        accrue_hourly_funding_with_interval(
            &mut st_4h,
            t0_4h + 3_600_000,
            10_000.0,
            100.0,
            Some(&row),
            h4_ms,
        );
        assert_eq!(st_4h.last_funding_bucket, Some(2));
        accrue_hourly_funding_with_interval(
            &mut st_4h,
            t0_4h + 3 * 3_600_000,
            10_000.0,
            100.0,
            Some(&row),
            h4_ms,
        );
        assert_eq!(st_4h.last_funding_bucket, Some(2));
        // Crossing UTC 12:00 advances to bucket 3 and keeps exact hourly accrual math.
        accrue_hourly_funding_with_interval(
            &mut st_4h,
            t0_4h + h4_ms,
            10_000.0,
            100.0,
            Some(&row),
            h4_ms,
        );
        assert_eq!(st_4h.last_funding_bucket, Some(3));
        assert!((st_4h.accrued_funding_usd - 8.0).abs() < 1e-9);

        // 8h venue: close +2h after start stays in bucket 1; close +8h crosses to bucket 2.
        let mut st_8h = RotationState {
            phase: RotationPhase::Closing,
            direction: Some(DirectionChoice::LongAShortB),
            ..Default::default()
        };
        let t0_8h = h8_ms;
        st_8h.last_funding_bucket = Some(funding_bucket_for_interval(t0_8h, h8_ms));
        st_8h.last_funding_ts_ms = Some(t0_8h);
        accrue_final_funding_on_close_with_interval(
            &mut st_8h,
            t0_8h + 2 * 3_600_000,
            10_000.0,
            100.0,
            Some(&row),
            h8_ms,
        );
        assert_eq!(st_8h.last_funding_bucket, Some(1));
        assert!((st_8h.accrued_funding_usd - 4.0).abs() < 1e-9);
        accrue_final_funding_on_close_with_interval(
            &mut st_8h,
            t0_8h + h8_ms,
            10_000.0,
            100.0,
            Some(&row),
            h8_ms,
        );
        assert_eq!(st_8h.last_funding_bucket, Some(2));
        assert!((st_8h.accrued_funding_usd - 16.0).abs() < 1e-9);
    }

    #[test]
    fn switch_migration_payback_rejects_apr_noise_and_accepts_payback_positive_candidate() {
        let cur = sample_signal_row("BTC", "longAShortB", true, 1.0, 12.0);
        // +5% APR noise = +0.057 bps/h; over 2h = 0.114 bps << 12 bps fee -> MUST reject.
        let noise = sample_signal_row("ETH", "longAShortB", true, 1.057, 12.0);
        assert!(!is_switch_migration_justified(
            "BTC",
            Some(DirectionChoice::LongAShortB),
            Some(&cur),
            &[noise],
            120.0,
        ));

        // Full migration cost = 0.5 * cur_eff + best_eff (includes exit of current + RT of new).
        // +6.0 bps/h over 2h = 12.0 bps < 18.0+ bps -> MUST reject.
        let just_short = sample_signal_row("ETH", "longAShortB", true, 7.0, 12.0);
        assert!(!is_switch_migration_justified(
            "BTC",
            Some(DirectionChoice::LongAShortB),
            Some(&cur),
            &[just_short],
            120.0,
        ));

        // Missing current row -> MUST reject (never migrate blindly without live current row).
        let payback_ok = sample_signal_row("ETH", "longAShortB", true, 15.0, 12.0);
        assert!(!is_switch_migration_justified(
            "BTC",
            Some(DirectionChoice::LongAShortB),
            None,
            std::slice::from_ref(&payback_ok),
            120.0,
        ));

        // +12.0 bps/h over 2h (decayed ~22.2 bps) < 1.2x * (0.5*13 + 13) = 23.4 bps -> reject!
        let below_hurdle = sample_signal_row("ETH", "longAShortB", true, 13.0, 12.0);
        assert!(!is_switch_migration_justified(
            "BTC",
            Some(DirectionChoice::LongAShortB),
            Some(&cur),
            &[below_hurdle],
            120.0,
        ));

        // +14.0 bps/h over 2h (decayed ~25.9 bps) >= 1.2x * (0.5*cur_eff + best_eff) -> accept!
        assert!(is_switch_migration_justified(
            "BTC",
            Some(DirectionChoice::LongAShortB),
            Some(&cur),
            &[payback_ok],
            120.0,
        ));
    }

    #[test]
    fn closing_timing_wait_escalates_to_urgent_on_corridor_breach() {
        let plan = crate::strategy::rotation::corridor::compute_corridor_plan(
            100.0,
            LegMarginSpec {
                max_leverage: 20.0,
                maintenance_margin_fraction: Some(0.01),
                is_long: true,
            },
            LegMarginSpec {
                max_leverage: 20.0,
                maintenance_margin_fraction: Some(0.01),
                is_long: false,
            },
            3.0,
            1.5,
            0.5,
        )
        .unwrap();

        // Inside soft close corridor -> stay non-urgent.
        assert!(!should_escalate_closing_to_urgent(
            false,
            100.0,
            Some(&plan)
        ));
        // Breaching upper or lower close corridor -> escalate to urgent immediately.
        assert!(should_escalate_closing_to_urgent(
            false,
            plan.upper_close_px + 0.01,
            Some(&plan)
        ));
        assert!(should_escalate_closing_to_urgent(
            false,
            plan.lower_close_px - 0.01,
            Some(&plan)
        ));
        // Already urgent or missing corridor -> no escalation needed.
        assert!(!should_escalate_closing_to_urgent(
            true,
            plan.upper_close_px + 0.01,
            Some(&plan)
        ));
        assert!(!should_escalate_closing_to_urgent(false, 120.0, None));
    }

    #[test]
    fn pre_open_margin_check_blocks_missing_or_insufficient_available_usd() {
        // Missing available_usd on either leg must fail closed.
        assert!(check_pre_open_margin(None, Some(2_000.0), 1_000.0).is_err());
        assert!(check_pre_open_margin(Some(2_000.0), None, 1_000.0).is_err());
        assert!(check_pre_open_margin(None, None, 1_000.0).is_err());

        // Non-finite values must fail closed.
        assert!(check_pre_open_margin(Some(f64::NAN), Some(2_000.0), 1_000.0).is_err());
        assert!(check_pre_open_margin(Some(2_000.0), Some(f64::INFINITY), 1_000.0).is_err());

        // Strictly below 1.05x margin_per_leg_usd must fail closed.
        assert!(check_pre_open_margin(Some(1_049.99), Some(2_000.0), 1_000.0).is_err());
        assert!(check_pre_open_margin(Some(2_000.0), Some(1_049.99), 1_000.0).is_err());

        // At or above 1.05x on both legs must pass.
        assert!(check_pre_open_margin(Some(1_050.0), Some(1_050.0), 1_000.0).is_ok());
        assert!(check_pre_open_margin(Some(5_000.0), Some(2_500.0), 1_000.0).is_ok());
    }

    #[test]
    fn record_completed_rotation_cycle_writes_both_rotation_cycles_and_strategy_records() {
        use crate::core::types::LegRef;
        use crate::strategy::rotation::store::list_rotation_cycles;
        use crate::strategy::SpreadParams;

        let root = std::env::temp_dir().join(format!(
            "deun_rot_exec_record_test_{}",
            uuid::Uuid::new_v4()
        ));
        let data_dir = root.join("data");
        let paths = crate::portable::PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root.clone(),
            data_dir,
        };
        let db = crate::data_engine::DataEngine::open(paths).unwrap();
        let inst = StrategyInstance {
            id: "rot-rec-1".into(),
            pair_id: None,
            kind: "rotation".into(),
            mode: "auto".into(),
            active_symbol: Some("SOL".into()),
            leg_a: LegRef {
                account_id: "acc-a".into(),
                exchange_id: "hyperliquid".into(),
                symbol: "SOL".into(),
            },
            leg_b: LegRef {
                account_id: "acc-b".into(),
                exchange_id: "lighter".into(),
                symbol: "SOL-USD".into(),
            },
            params: SpreadParams::default(),
            rotation_params: Some(RotationParams::default()),
            enabled: true,
            record_only: false,
            created_at: 1_700_000_000_000,
        };

        let bus = crate::EventBus::new(16);
        finalize_and_record_rotation_close(
            &db,
            &bus,
            &inst,
            RotationCloseRecordInput {
                symbol: "SOL",
                plan: DirectionChoice::ShortALongB.label_cn(),
                close_reason: "max_hold",
                urgent: false,
                opened_at_ms: Some(1_700_000_000_000),
                closed_at_ms: 1_700_003_600_000,
                notional_usd: 10_000.0,
                realized_pnl: 5.0,
                funding_pnl: 3.5,
                fee_cost: 2.0,
                close_source: CloseSource::Auto,
            },
        );

        let cycles = list_rotation_cycles(&db, &inst.id, 10);
        assert_eq!(cycles.len(), 1);
        assert_eq!(cycles[0].symbol, "SOL");
        assert_eq!(cycles[0].plan, "空A多B");
        assert_eq!(cycles[0].reason.as_deref(), Some("max_hold"));

        let records = db.list_strategy_records(10).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].strategy_id, "rot-rec-1");
        assert_eq!(records[0].strategy_kind, "rotation");
        assert_eq!(records[0].symbol, "SOL");
        assert_eq!(records[0].close_reason, "max_hold");
        assert!((records[0].net_pnl_usd - 6.5).abs() < 1e-9);
        assert!((records[0].return_pct - 0.065).abs() < 1e-9);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn pre_open_depth_check_requires_fresh_evaluated_depth() {
        assert!(check_pre_open_depth(None, "BTC").is_err());
        assert!(check_pre_open_depth(Some(f64::NAN), "BTC").is_err());
        assert!(check_pre_open_depth(Some(f64::INFINITY), "BTC").is_err());
        assert!(check_pre_open_depth(Some(1.5), "BTC").is_ok());
        assert!(check_pre_open_depth(Some(0.0), "BTC").is_ok());
    }

    #[test]
    fn collect_confirmed_protect_orders_excludes_unresolved_and_falls_back_to_client_order_id() {
        use crate::core::types::{OrderInfo, OrderStatus};

        let mk =
            |order_id: &str, client_order_id: &str, status: OrderStatus, tpsl: &str| OrderInfo {
                order_id: order_id.into(),
                client_order_id: client_order_id.into(),
                exchange_id: "arcus".into(),
                account_id: "acc-1".into(),
                symbol: "BTC-USD".into(),
                side: "sell".into(),
                order_type: "market".into(),
                status,
                price: Some(95_000.0),
                quantity: 1.0,
                filled_quantity: 0.0,
                remaining_quantity: 1.0,
                average_fill_price: None,
                error: None,
                trigger_px: Some(95_000.0),
                tpsl: Some(tpsl.into()),
                reduce_only: true,
                is_position_tpsl: true,
                origin: "protect:rot-1".into(),
                created_at: 1_000,
                updated_at: 1_000,
            };

        let orders = vec![
            mk("ord-open", "cli-open", OrderStatus::Open, "sl"),
            mk("", "cli-empty-oid", OrderStatus::Submitted, "tp"),
            mk("ord-unres", "cli-unres", OrderStatus::Unresolved, "sl"),
            mk("ord-term", "cli-term", OrderStatus::Canceled, "tp"),
        ];

        let confirmed = collect_confirmed_protect_orders(
            orders, "acc-1", "BTC-USD", true, 100_000.0, None, None,
        );
        assert_eq!(confirmed.len(), 2);
        assert_eq!(confirmed[0].order_id, "ord-open");
        assert_eq!(confirmed[0].tpsl, "sl");
        assert_eq!(confirmed[1].order_id, "cli-empty-oid");
        assert_eq!(confirmed[1].tpsl, "tp");
    }

    #[test]
    fn collect_confirmed_protect_orders_infers_sl_tp_when_tpsl_is_none() {
        use crate::core::types::{OrderInfo, OrderStatus};

        let mk_trig =
            |order_id: &str, trigger_px: f64, reduce_only: bool, is_pos: bool| OrderInfo {
                order_id: order_id.into(),
                client_order_id: order_id.into(),
                exchange_id: "hyperliquid".into(),
                account_id: "acc-1".into(),
                symbol: "BTC".into(),
                side: "sell".into(),
                order_type: "market".into(),
                status: OrderStatus::Open,
                price: None,
                quantity: 1.0,
                filled_quantity: 0.0,
                remaining_quantity: 1.0,
                average_fill_price: None,
                error: None,
                trigger_px: Some(trigger_px),
                tpsl: None,
                reduce_only,
                is_position_tpsl: is_pos,
                origin: "external".into(),
                created_at: 1_000,
                updated_at: 1_000,
            };

        let orders = vec![
            mk_trig("trig-low", 95_000.0, true, false),
            mk_trig("trig-high", 105_000.0, false, true),
            mk_trig("trig-non-protect", 94_000.0, false, false),
        ];

        // Long @ 100_000: below = sl, above = tp; non-reduce-only/non-position-tpsl ignored.
        let long_res = collect_confirmed_protect_orders(
            orders.clone(),
            "acc-1",
            "BTC",
            true,
            100_000.0,
            None,
            None,
        );
        assert_eq!(long_res.len(), 2);
        assert_eq!(long_res[0].tpsl, "sl");
        assert_eq!(long_res[1].tpsl, "tp");

        // Short @ 100_000: below = tp, above = sl.
        let short_res = collect_confirmed_protect_orders(
            orders.clone(),
            "acc-1",
            "BTC",
            false,
            100_000.0,
            None,
            None,
        );
        assert_eq!(short_res.len(), 2);
        assert_eq!(short_res[0].tpsl, "tp");
        assert_eq!(short_res[1].tpsl, "sl");

        // Even if mark_px transiently crosses below 95_000 (to 94_500), corridor bounds [94_000, 106_000]
        // keep 95_000 classified as SL and 105_000 as TP for a long position (and vice-versa for short).
        let crossed_long = collect_confirmed_protect_orders(
            orders.clone(),
            "acc-1",
            "BTC",
            true,
            94_500.0,
            Some(94_000.0),
            Some(106_000.0),
        );
        assert_eq!(crossed_long.len(), 2);
        assert_eq!(crossed_long[0].tpsl, "sl");
        assert_eq!(crossed_long[1].tpsl, "tp");

        let crossed_short = collect_confirmed_protect_orders(
            orders,
            "acc-1",
            "BTC",
            false,
            94_500.0,
            Some(94_000.0),
            Some(106_000.0),
        );
        assert_eq!(crossed_short.len(), 2);
        assert_eq!(crossed_short[0].tpsl, "tp");
        assert_eq!(crossed_short[1].tpsl, "sl");
    }

    #[test]
    fn check_pre_open_live_health_rejects_missing_disconnected_degraded_or_zero_ts() {
        use crate::core::types::AccountLive;
        let ok = AccountLive {
            account_id: "a".into(),
            adapter_id: "arcus".into(),
            wallet_key: None,
            status: "connected".into(),
            latency_ms: None,
            equity_usd: 1000.0,
            available_usd: Some(500.0),
            pnl_usd: Some(0.0),
            currency: "USDC".into(),
            positions: Vec::new(),
            error: None,
            source: "ws".into(),
            degraded: false,
            ts: 1_000,
        };
        let disc = AccountLive {
            status: "disconnected".into(),
            ..ok.clone()
        };
        let deg = AccountLive {
            degraded: true,
            ..ok.clone()
        };
        let zero_ts = AccountLive {
            ts: 0,
            ..ok.clone()
        };

        assert!(check_pre_open_live_health(Some(&ok), Some(&ok)).is_ok());
        assert!(check_pre_open_live_health(None, Some(&ok)).is_err());
        assert!(check_pre_open_live_health(Some(&ok), None).is_err());
        assert!(check_pre_open_live_health(Some(&disc), Some(&ok)).is_err());
        assert!(check_pre_open_live_health(Some(&ok), Some(&deg)).is_err());
        assert!(check_pre_open_live_health(Some(&zero_ts), Some(&ok)).is_err());
    }

    #[test]
    fn idle_wanted_stream_keys_includes_tradable_best_outside_top_five() {
        let make_row =
            |sym: &str, tradable: bool| crate::strategy::rotation::signal::RotationSignalRow {
                symbol: sym.to_string(),
                leg_a_symbol: format!("{sym}-A"),
                leg_b_symbol: format!("{sym}-B"),
                direction: "long_a_short_b".to_string(),
                direction_label: "A多/B空".to_string(),
                tradable,
                block_reasons: if tradable {
                    Vec::new()
                } else {
                    vec!["blocked".to_string()]
                },
                rank_score: 80.0,
                rate_a_1h_bps: 0.0,
                rate_b_1h_bps: 0.0,
                gross_spread_1h_bps: 1.0,
                gross_apr_pct: 100.0,
                net_apr_pct: 80.0,
                next_apr_pct: None,
                next_funding_time_ms: None,
                round_trip_fee_bps: 4.0,
                breakeven_hours: Some(4.0),
                floor_rate_warning: false,
                mark_px: 100.0,
                safe_leverage: 3.0,
                corridor_pct: 20.0,
                close_corridor_pct: 18.0,
                upper_liq_px: 120.0,
                lower_liq_px: 80.0,
                target_notional_usd: 100.0,
                target_qty: 1.0,
                basis_bps: Some(0.0),
                raw_basis_bps: Some(0.0),
                depth_cost_bps: None,
                volume_24h_usd: None,
                maker_leg_label: "A".to_string(),
                recv_next_funding_ms: None,
                pay_next_funding_ms: None,
                elastic_tp_bps: 0.0,
                auto_hold_min: 60.0,
                auto_hold_max: 120.0,
                auto_maker_timeout_sec: 60.0,
                volume_score: 0.5,
                funding_score: 0.5,
                auto_depth_cap_bps: 4.0,
                expected_net_usd: 0.0,
                effective_cost_bps: 0.0,
                stress_cost_bps: 0.0,
                optimal_qty_ratio: 1.0,
                optimal_hold_hours: 0.0,
                diffusion_horizon_hours: 24.0,
                expected_net_bps: 1.0,
                has_fresh_book: true,
                is_active_holding: false,
                active_holding_notional_usd: None,
                active_holding_qty: None,
                active_effective_leverage: None,
            };
        let rows = vec![
            make_row("S0", false),
            make_row("S1", false),
            make_row("S2", false),
            make_row("S3", false),
            make_row("S4", false),
            {
                let mut r = make_row("S5", false);
                r.gross_apr_pct = 0.0;
                r
            },
            make_row("BEST", true),
        ];
        let keys = idle_wanted_stream_keys(&rows, "arcus", "lighter");
        assert!(keys.contains(&("arcus".to_string(), "BEST-A".to_string())));
        assert!(keys.contains(&("lighter".to_string(), "BEST-B".to_string())));
        assert!(keys.contains(&("arcus".to_string(), "S0-A".to_string())));
        assert!(keys.contains(&("arcus".to_string(), "S5-A".to_string())));
    }

    #[test]
    fn build_corridor_for_holding_honors_locked_safe_leverage() {
        let params = RotationParams {
            min_corridor_pct: 10.0,
            ..RotationParams::default()
        };
        let spec_a = LegMarginSpec {
            max_leverage: 20.0,
            maintenance_margin_fraction: Some(0.01),
            is_long: true,
        };
        let spec_b = LegMarginSpec {
            max_leverage: 20.0,
            maintenance_margin_fraction: Some(0.01),
            is_long: false,
        };
        // Lock a lower leverage (3x) than what compute_corridor_plan would derive for 10% min corridor.
        let locked = build_corridor_with_locked_leverage(100.0, Some(3.0), spec_a, spec_b, &params)
            .expect("locked corridor plan");
        let expected_frac = cross_corridor_fraction_with_buffer(3.0, spec_a, spec_b, crate::strategy::rotation::corridor::OPEN_FEE_SLIPPAGE_BUFFER);
        assert_eq!(locked.safe_leverage, 3.0);
        assert!((locked.corridor_fraction - expected_frac).abs() < 1e-12);
        assert!((locked.upper_liq_px - 100.0 * (1.0 + expected_frac)).abs() < 1e-9);
        assert!((locked.lower_liq_px - 100.0 * (1.0 - expected_frac)).abs() < 1e-9);

        // Falling back when safe_leverage is None matches compute_corridor_plan.
        let fallback = build_corridor_with_locked_leverage(100.0, None, spec_a, spec_b, &params)
            .expect("fallback corridor plan");
        let computed = compute_corridor_plan_with_config(
            100.0,
            spec_a,
            spec_b,
            CorridorConfig::auto_for(params.min_corridor_pct, crate::strategy::rotation::corridor::OPEN_FEE_SLIPPAGE_BUFFER),
        )
        .expect("computed plan");
        assert_eq!(fallback.safe_leverage, computed.safe_leverage);
        assert!((fallback.corridor_fraction - computed.corridor_fraction).abs() < 1e-12);
    }

    #[test]
    fn reconciling_without_active_symbol_fails_closed_to_paused() {
        let mut state = RotationState {
            phase: RotationPhase::Reconciling,
            active_symbol: None,
            resume_at_ms: Some(1_700_000_060_000),
            ..Default::default()
        };
        fail_closed_reconciling_without_symbol(&mut state);
        assert_eq!(state.phase, RotationPhase::Paused);
        assert_eq!(state.resume_at_ms, None);
        assert!(state
            .last_reason
            .as_deref()
            .is_some_and(|r| r.contains("暂停保护")));
        // Confirm TimerTick does not auto-resume a fail-closed Paused state with resume_at_ms = None.
        let (after_tick, _) = step(
            &state,
            RotationEvent::TimerTick {
                now_ms: 1_900_000_000_000,
            },
            &RotationParams::default(),
        );
        assert_eq!(after_tick.phase, RotationPhase::Paused);
    }

    #[test]
    fn conservative_spread_gate_blocks_single_tick_spike() {
        let mut ring = FundingSpreadRing::default();
        // 9 normal ticks over 60s at 0.5 bps/h, then a 1-tick spike to 10.0 bps/h.
        for i in 0..9 {
            ring.push(i * 7_000, 0.5);
        }
        ring.push(63_000, 10.0);
        let row = RotationSignalRow {
            symbol: "BTC".into(),
            leg_a_symbol: "BTC".into(),
            leg_b_symbol: "BTC-USD".into(),
            direction: "longAShortB".into(),
            direction_label: "多A空B".into(),
            tradable: true,
            block_reasons: vec![],
            rank_score: 0.0,
            rate_a_1h_bps: 0.0,
            rate_b_1h_bps: 10.0,
            gross_spread_1h_bps: 10.0,
            gross_apr_pct: 876.0,
            net_apr_pct: 700.0,
            next_apr_pct: None,
            next_funding_time_ms: None,
            round_trip_fee_bps: 12.0,
            breakeven_hours: Some(1.2),
            floor_rate_warning: false,
            mark_px: 100_000.0,
            safe_leverage: 10.0,
            corridor_pct: 5.0,
            close_corridor_pct: 2.0,
            upper_liq_px: 105_000.0,
            lower_liq_px: 95_000.0,
            target_notional_usd: 1_000.0,
            target_qty: 0.01,
            basis_bps: Some(0.0),
            raw_basis_bps: Some(0.0),
            depth_cost_bps: Some(1.0),
            volume_24h_usd: Some(1_000_000.0),
            maker_leg_label: "双腿 Taker".into(),
            recv_next_funding_ms: None,
            pay_next_funding_ms: None,
            elastic_tp_bps: 15.6,
            auto_hold_min: 10.0,
            auto_hold_max: 60.0,
            auto_maker_timeout_sec: 60.0,
            volume_score: 0.5,
            funding_score: 0.5,
            auto_depth_cap_bps: 4.0,
            expected_net_usd: 0.0,
            effective_cost_bps: 0.0,
            stress_cost_bps: 0.0,
            optimal_qty_ratio: 1.0,
            optimal_hold_hours: 0.0,
            diffusion_horizon_hours: 24.0,
            expected_net_bps: 1.0,
            has_fresh_book: true,
            is_active_holding: false,
            active_holding_notional_usd: None,
            active_holding_qty: None,
            active_effective_leverage: None,
        };
        let params = RotationParams {
            min_apr_pct: 20.0,
            ..Default::default()
        };
        // p25 = 0.5 bps/h => cons gross APR = 43.8% cannot clear 20% net APR hurdle.
        assert!(check_conservative_spread_gate(&ring, &row, &params, 1.0, 63_000).is_err());

        // Cold-start 3-second spike (< 60s min span) is strictly blocked.
        let mut cold_spike = FundingSpreadRing::default();
        for i in 0..10 {
            cold_spike.push(i * 1_000, 10.0);
        }
        assert!(check_conservative_spread_gate(&cold_spike, &row, &params, 1.0, 9_000).is_err());

        // Sustained 10.0 bps/h over >= 60s continuous samples passes cleanly.
        let mut warm = FundingSpreadRing::default();
        for i in 0..10 {
            warm.push(i * 7_000, 10.0);
        }
        assert!(check_conservative_spread_gate(&warm, &row, &params, 1.0, 63_000).is_ok());

        // 8h settlement interval prevents false 8x decay amplification when next preview dips.
        let mut row_8h = row.clone();
        row_8h.gross_spread_1h_bps = 6.0;
        row_8h.next_apr_pct = Some(3.0 * 87.60); // 50% dip over 8h => lam ≈ 0.0866/h (vs 0.693/h at 1h)
        let mut warm_8h = FundingSpreadRing::default();
        for i in 0..10 {
            warm_8h.push(i * 7_000, 6.0);
        }
        assert!(check_conservative_spread_gate(&warm_8h, &row_8h, &params, 1.0, 63_000).is_err());
        assert!(check_conservative_spread_gate(&warm_8h, &row_8h, &params, 8.0, 63_000).is_ok());
    }

    #[test]
    fn adl_fast_detect_bypasses_grace_only_after_open_settles_with_no_inflight() {
        let env = crate::strategy::testkit::pair_env(1_000, crate::strategy::testkit::input());
        let state = RotationState {
            phase: RotationPhase::Holding,
            target_qty: Some(1.0),
            opened_at_ms: Some(10_000),
            ..Default::default()
        };
        let orphan = ObservedLegs {
            qty_a: 1.0,
            qty_b: 0.0,
            mark_px: 100.0,
            ..Default::default()
        };
        let hedged = ObservedLegs {
            qty_a: 1.0,
            qty_b: -1.0,
            mark_px: 100.0,
            ..Default::default()
        };
        // With no active grace and no inflight/unresolved -> fast-detect triggers immediately (0ms, no 15s blind spot)!
        assert!(is_suspected_adl_or_external_reduction(
            &env.exec, "s1", ("acc-a", "acc-b"), &state, &orphan, (0.001, 0.001), 20_000
        ));
        // During post-fill grace before WS position confirms post-fill state -> do NOT bypass grace (protects against REST RYW lag).
        env.exec.sync.reconcile_state().note_fill("acc-b");
        assert!(!is_suspected_adl_or_external_reduction(
            &env.exec, "s1", ("acc-a", "acc-b"), &state, &orphan, (0.001, 0.001), 20_000
        ));
        // Hedged positions never trigger ADL fast-detect.
        assert!(!is_suspected_adl_or_external_reduction(
            &env.exec, "s1", ("acc-a", "acc-b"), &state, &hedged, (0.001, 0.001), 30_000
        ));
    }

    #[test]
    fn inflight_order_gate_only_blocks_idle_phase() {
        assert!(should_defer_for_inflight_order(RotationPhase::Idle));
        assert!(!should_defer_for_inflight_order(RotationPhase::Reconciling));
        assert!(!should_defer_for_inflight_order(RotationPhase::Closing));
        assert!(!should_defer_for_inflight_order(RotationPhase::Holding));
        assert!(!should_defer_for_inflight_order(RotationPhase::Opening));
        assert!(!should_defer_for_inflight_order(RotationPhase::Paused));
        assert!(!should_defer_for_inflight_order(RotationPhase::Cooldown));
    }

    #[test]
    fn promote_reconciled_to_holding_backfills_missing_fields_and_preserves_existing() {
        let mut st = RotationState {
            phase: RotationPhase::Reconciling,
            resume_at_ms: Some(999),
            close_urgent: true,
            wait_started_ms: Some(100),
            last_reason: Some("imbalanced".into()),
            ..Default::default()
        };
        let legs = ObservedLegs {
            qty_a: 2.0,
            qty_b: -2.0,
            mark_px: 150.0,
            unrealized_pnl_usd: 0.0,
            est_round_trip_cost_usd: 0.0,
            accrued_funding_usd: 0.0,
            settled_funding_usd: None,
            elastic_tp_bps: None,
            arbiter_preempt_justified: false,
            pay_next_funding_ms: None,
            next_settlement_carry_bps: None,
            auto_hold_min: None,
            auto_hold_max: None,
            has_executable_close_pnl: false,
            close_pnl_source: ClosePnlSource::MarkPriceFallback,
            executable_close_pnl_usd: None,
            executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
        };
        promote_reconciled_to_holding(&mut st, &legs, 5_000);
        assert_eq!(st.phase, RotationPhase::Holding);
        assert_eq!(st.opened_at_ms, Some(5_000));
        assert_eq!(st.anchor_px, Some(150.0));
        assert_eq!(st.target_qty, Some(2.0));
        assert_eq!(st.direction, Some(DirectionChoice::LongAShortB));
        assert_eq!(st.resume_at_ms, None);
        assert!(!st.close_urgent);

        // Existing values must be preserved on subsequent reconcile recovery.
        promote_reconciled_to_holding(&mut st, &legs, 9_000);
        assert_eq!(st.opened_at_ms, Some(5_000));
    }

    #[test]
    fn promote_reconciled_to_holding_repairs_invalid_fields_and_flipped_direction() {
        let legs = ObservedLegs {
            qty_a: -3.5,
            qty_b: 3.5,
            mark_px: 200.0,
            unrealized_pnl_usd: 0.0,
            est_round_trip_cost_usd: 0.0,
            accrued_funding_usd: 0.0,
            settled_funding_usd: None,
            elastic_tp_bps: None,
            arbiter_preempt_justified: false,
            pay_next_funding_ms: None,
            next_settlement_carry_bps: None,
            auto_hold_min: None,
            auto_hold_max: None,
            has_executable_close_pnl: false,
            close_pnl_source: ClosePnlSource::MarkPriceFallback,
            executable_close_pnl_usd: None,
            executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
        };

        // 1. Some(0.0) anchor_px/target_qty and stale flipped direction must be overwritten.
        let mut st_zero = RotationState {
            phase: RotationPhase::Reconciling,
            anchor_px: Some(0.0),
            target_qty: Some(0.0),
            direction: Some(DirectionChoice::LongAShortB),
            ..Default::default()
        };
        promote_reconciled_to_holding(&mut st_zero, &legs, 10_000);
        assert_eq!(st_zero.anchor_px, Some(200.0));
        assert_eq!(st_zero.target_qty, Some(3.5));
        assert_eq!(st_zero.direction, Some(DirectionChoice::ShortALongB));

        // 2. Some(f64::NAN) anchor_px/target_qty must be overwritten.
        let mut st_nan = RotationState {
            phase: RotationPhase::Reconciling,
            anchor_px: Some(f64::NAN),
            target_qty: Some(f64::NAN),
            direction: Some(DirectionChoice::LongAShortB),
            ..Default::default()
        };
        promote_reconciled_to_holding(&mut st_nan, &legs, 11_000);
        assert_eq!(st_nan.anchor_px, Some(200.0));
        assert_eq!(st_nan.target_qty, Some(3.5));
        assert_eq!(st_nan.direction, Some(DirectionChoice::ShortALongB));
    }

    #[test]
    fn resolve_and_backfill_leg_symbols_cross_venue_and_fail_closed() {
        use crate::bus::EventBus;
        use crate::core::market::Instrument;
        use crate::data_engine::DataEngine;
        use crate::market::catalog::MarketCatalog;
        use crate::portable::PortablePaths;
        use crate::strategy::LegRef;
        use std::sync::Arc;

        let root = std::env::temp_dir().join(format!("deun_rot_sym_test_{}", uuid::Uuid::new_v4()));
        let data_dir = root.join("data");
        let paths = PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root.clone(),
            data_dir,
        };
        let engine = Arc::new(DataEngine::open(paths).unwrap());
        let mk_inst = |exchange_id: &str, symbol: &str| Instrument {
            exchange_id: exchange_id.into(),
            symbol: symbol.into(),
            tick_size: Some(0.1),
            step_size: Some(0.001),
            min_notional: Some(10.0),
            max_leverage: Some(20.0),
            maintenance_margin_fraction: None,
            funding_interval_h: Some(1.0),
            settlement_currency: "USD".into(),
            market_id: None,
            status: "trading".into(),
            updated_at: 1_000,
        };
        engine
            .replace_instruments("arcus", &[mk_inst("arcus", "BTC-USD")])
            .unwrap();
        engine
            .replace_instruments("hyperliquid", &[mk_inst("hyperliquid", "BTC")])
            .unwrap();

        let catalog = MarketCatalog::with_db(EventBus::new(16), engine);
        let inst = StrategyInstance {
            id: "rot-sym-1".into(),
            pair_id: None,
            kind: "rotation".into(),
            mode: "auto".into(),
            leg_a: LegRef {
                account_id: "acc-a".into(),
                exchange_id: "arcus".into(),
                symbol: String::new(),
            },
            leg_b: LegRef {
                account_id: "acc-b".into(),
                exchange_id: "hyperliquid".into(),
                symbol: String::new(),
            },
            active_symbol: Some("BTC".into()),
            params: crate::strategy::SpreadParams::default(),
            rotation_params: Some(crate::strategy::rotation::params::RotationParams::default()),
            enabled: true,
            record_only: false,
            created_at: 0,
        };

        // 1. After corrupt-JSON fallback, leg_a_symbol/leg_b_symbol are None -> resolve via catalog.
        let mut st = RotationState {
            phase: RotationPhase::Reconciling,
            active_symbol: Some("BTC".into()),
            leg_a_symbol: None,
            leg_b_symbol: None,
            ..Default::default()
        };
        let resolved = resolve_and_backfill_leg_symbols(&catalog, &mut st, &inst, "BTC").unwrap();
        assert_eq!(resolved, ("BTC-USD".to_string(), "BTC".to_string()));
        assert_eq!(st.leg_a_symbol.as_deref(), Some("BTC-USD"));
        assert_eq!(st.leg_b_symbol.as_deref(), Some("BTC"));

        // 2. Unresolvable base symbol must fail closed with Err instead of falling back to bare base symbol.
        let mut st_missing = RotationState {
            phase: RotationPhase::Reconciling,
            active_symbol: Some("DOGE".into()),
            leg_a_symbol: None,
            leg_b_symbol: None,
            ..Default::default()
        };
        assert!(
            resolve_and_backfill_leg_symbols(&catalog, &mut st_missing, &inst, "DOGE").is_err()
        );

        // 3. Opening phase recovery uses the same backfill and fail-closed contract.
        let mut st_opening = RotationState {
            phase: RotationPhase::Opening,
            active_symbol: Some("BTC".into()),
            leg_a_symbol: None,
            leg_b_symbol: None,
            ..Default::default()
        };
        let resolved_opening =
            resolve_and_backfill_leg_symbols(&catalog, &mut st_opening, &inst, "BTC").unwrap();
        assert_eq!(resolved_opening, ("BTC-USD".to_string(), "BTC".to_string()));
        assert_eq!(st_opening.leg_a_symbol.as_deref(), Some("BTC-USD"));
        assert_eq!(st_opening.leg_b_symbol.as_deref(), Some("BTC"));

        let mut st_opening_missing = RotationState {
            phase: RotationPhase::Opening,
            active_symbol: Some("DOGE".into()),
            leg_a_symbol: None,
            leg_b_symbol: None,
            ..Default::default()
        };
        assert!(
            resolve_and_backfill_leg_symbols(&catalog, &mut st_opening_missing, &inst, "DOGE")
                .is_err()
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn is_confirmed_live_protect_order_rejects_unresolved_and_terminal() {
        use crate::core::types::OrderStatus;

        assert!(is_confirmed_live_protect_order(OrderStatus::Open));
        assert!(is_confirmed_live_protect_order(
            OrderStatus::PartiallyFilled
        ));

        assert!(!is_confirmed_live_protect_order(OrderStatus::Pending));
        assert!(!is_confirmed_live_protect_order(OrderStatus::Submitted));
        assert!(!is_confirmed_live_protect_order(OrderStatus::Unresolved));
        assert!(!is_confirmed_live_protect_order(OrderStatus::Canceled));
        assert!(!is_confirmed_live_protect_order(OrderStatus::Failed));
        assert!(!is_confirmed_live_protect_order(OrderStatus::Filled));
    }

    #[test]
    fn trading_bound_hit_pause_expiry_flat_reconcile_skips_cycle_count() {
        let params = RotationParams::default();
        let (st, _) = step(
            &RotationState::default(),
            RotationEvent::CandidateSelected {
                now_ms: 1_000,
                symbol: "ETH".into(),
                leg_a_symbol: "ETH".into(),
                leg_b_symbol: "ETH-USD".into(),
                direction: DirectionChoice::LongAShortB,
                anchor_px: 3_000.0,
                safe_leverage: 10.0,
                target_qty: 1.0,
            },
            &params,
        );
        assert_eq!(st.phase, RotationPhase::Opening);
        assert_eq!(st.opened_at_ms, None);

        let (st, _) = step(
            &st,
            RotationEvent::TradingBoundHit {
                now_ms: 2_000,
                reason: "price outside trading bound".into(),
            },
            &params,
        );
        assert_eq!(st.phase, RotationPhase::Paused);
        assert_eq!(st.active_symbol.as_deref(), Some("ETH"));
        assert_eq!(st.target_qty, Some(1.0));
        assert_eq!(st.anchor_px, Some(3_000.0));
        assert_eq!(st.opened_at_ms, None);

        // After 30-min pause expires, TimerTick moves Paused -> Reconciling.
        let t_expire = 2_000 + 30 * 60_000;
        let (mut st, _) = step(&st, RotationEvent::TimerTick { now_ms: t_expire }, &params);
        assert_eq!(st.phase, RotationPhase::Reconciling);
        assert_eq!(st.opened_at_ms, None);

        let flat_legs = ObservedLegs {
            qty_a: 0.0,
            qty_b: 0.0,
            mark_px: 3_000.0,
            unrealized_pnl_usd: 0.0,
            est_round_trip_cost_usd: 0.0,
            accrued_funding_usd: 0.0,
            settled_funding_usd: None,
            elastic_tp_bps: None,
            arbiter_preempt_justified: false,
            pay_next_funding_ms: None,
            next_settlement_carry_bps: None,
            auto_hold_min: None,
            auto_hold_max: None,
            has_executable_close_pnl: false,
            close_pnl_source: ClosePnlSource::MarkPriceFallback,
            executable_close_pnl_usd: None,
            executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
        };
        assert!(flat_legs.both_flat(0.001, 0.001) && st.opened_at_ms.is_none());

        let t_reconcile = t_expire + 1_000;
        let reason = "暂停保护结束，恢复单腿修复检查";
        complete_unopened_flat_reconcile(&mut st, &params, t_reconcile, reason);

        assert_eq!(st.phase, RotationPhase::Cooldown);
        assert_eq!(st.cycle_count, 0);
        assert_eq!(st.active_symbol, None);
        assert_eq!(st.leg_a_symbol, None);
        assert_eq!(st.leg_b_symbol, None);
        assert_eq!(st.target_qty, None);
        assert_eq!(st.anchor_px, None);
        assert_eq!(st.direction, None);
        assert_eq!(st.opened_at_ms, None);
        assert_eq!(st.wait_started_ms, None);
        assert_eq!(
            st.resume_at_ms,
            Some(t_reconcile.saturating_add((params.cooldown_seconds.clamp(0.0, 86_400.0) * 1000.0) as i64))
        );
        assert_eq!(st.last_reason.as_deref(), Some(reason));
    }

    #[test]
    fn accumulate_closed_tranche_sums_and_resets_on_close_completed() {
        let params = RotationParams::default();
        let mut st = closing_state();
        accumulate_closed_tranche(&mut st, 600.0, 0.72, 12.5);
        // [A1-2]: finite negative maker rebates are preserved; non-finite values are ignored.
        accumulate_closed_tranche(&mut st, f64::NAN, -0.22, f64::INFINITY);
        accumulate_closed_tranche(&mut st, -5.0, f64::NAN, f64::NEG_INFINITY);
        assert!((st.closed_tranche_notional_usd - 600.0).abs() < 1e-9);
        assert!((st.closed_tranche_fee_usd - 0.50).abs() < 1e-9);
        assert!((st.closed_tranche_pnl_usd - 12.5).abs() < 1e-9);

        let (done, _) = step(
            &st,
            RotationEvent::CloseCompleted {
                now_ms: 5_000,
                reason: "done".into(),
            },
            &params,
        );
        assert_eq!(done.closed_tranche_notional_usd, 0.0);
        assert_eq!(done.closed_tranche_fee_usd, 0.0);
        assert_eq!(done.closed_tranche_pnl_usd, 0.0);
    }

    #[test]
    fn ensure_closing_wait_started_sets_once_and_preserves_existing() {
        let mut st = closing_state();
        st.wait_started_ms = None;
        assert_eq!(ensure_closing_wait_started(&mut st, 10_000), 10_000);
        assert_eq!(st.wait_started_ms, Some(10_000));
        assert_eq!(ensure_closing_wait_started(&mut st, 25_000), 10_000);
        assert_eq!(st.wait_started_ms, Some(10_000));
    }

    #[test]
    fn resolve_and_backfill_leg_symbols_rejects_stale_mismatched_inst_symbol() {
        let root =
            std::env::temp_dir().join(format!("deun_rot_stale_sym_test_{}", uuid::Uuid::new_v4()));
        let data_dir = root.join("data");
        let paths = crate::portable::PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root.clone(),
            data_dir,
        };
        let engine = Arc::new(crate::data_engine::DataEngine::open(paths).unwrap());
        let bus = crate::bus::EventBus::new(8);
        let catalog = crate::market::catalog::MarketCatalog::new(bus);
        catalog.store(
            "arcus",
            vec![
                crate::core::market::MarketInfo {
                    exchange_id: "arcus".into(),
                    symbol: "BTC-USD".into(),
                    base_symbol: "BTC".into(),
                    market_id: None,
                    settlement_currency: "USDC".into(),
                    max_leverage: Some(20.0),
                    tick_size: Some(0.1),
                    step_size: Some(0.001),
                    min_notional: Some(10.0),
                    bid_px: None,
                    ask_px: None,
                    mid_px: Some(100_000.0),
                    mark_px: Some(100_000.0),
                    index_px: Some(100_000.0),
                    funding_rate_raw: Some(0.0),
                    funding_interval_hours: Some(1.0),
                    funding_1h: Some(0.0),
                    funding_apr: Some(0.0),
                    next_funding_time: None,
                    volume_24h_usd: None,
                    open_interest_usd: None,
                    change_24h: None,
                    quote_at: None,
                    updated_at: 0,
                    maintenance_margin_fraction: None,
                    next_funding_rate: None,
                },
                crate::core::market::MarketInfo {
                    exchange_id: "arcus".into(),
                    symbol: "ETH-USD".into(),
                    base_symbol: "ETH".into(),
                    market_id: None,
                    settlement_currency: "USDC".into(),
                    max_leverage: Some(20.0),
                    tick_size: Some(0.1),
                    step_size: Some(0.001),
                    min_notional: Some(10.0),
                    bid_px: None,
                    ask_px: None,
                    mid_px: Some(3_000.0),
                    mark_px: Some(3_000.0),
                    index_px: Some(3_000.0),
                    funding_rate_raw: Some(0.0),
                    funding_interval_hours: Some(1.0),
                    funding_1h: Some(0.0),
                    funding_apr: Some(0.0),
                    next_funding_time: None,
                    volume_24h_usd: None,
                    open_interest_usd: None,
                    change_24h: None,
                    quote_at: None,
                    updated_at: 0,
                    maintenance_margin_fraction: None,
                    next_funding_rate: None,
                },
            ],
        );
        catalog.store(
            "hyperliquid",
            vec![crate::core::market::MarketInfo {
                exchange_id: "hyperliquid".into(),
                symbol: "ETH".into(),
                base_symbol: "ETH".into(),
                market_id: None,
                settlement_currency: "USDC".into(),
                max_leverage: Some(20.0),
                tick_size: Some(0.1),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                bid_px: None,
                ask_px: None,
                mid_px: Some(3_000.0),
                mark_px: Some(3_000.0),
                index_px: Some(3_000.0),
                funding_rate_raw: Some(0.0),
                funding_interval_hours: Some(1.0),
                funding_1h: Some(0.0),
                funding_apr: Some(0.0),
                next_funding_time: None,
                volume_24h_usd: None,
                open_interest_usd: None,
                change_24h: None,
                quote_at: None,
                updated_at: 0,
                maintenance_margin_fraction: None,
                next_funding_rate: None,
            }],
        );
        let inst = StrategyInstance {
            id: "rot-stale-sym".into(),
            pair_id: None,
            kind: "rotation".into(),
            mode: "auto".into(),
            leg_a: crate::strategy::LegRef {
                account_id: "a".into(),
                exchange_id: "arcus".into(),
                symbol: "BTC-USD".into(), // stale relative to active_symbol=ETH
            },
            leg_b: crate::strategy::LegRef {
                account_id: "b".into(),
                exchange_id: "hyperliquid".into(),
                symbol: "".into(),
            },
            active_symbol: Some("ETH".into()),
            params: crate::strategy::SpreadParams::default(),
            rotation_params: Some(RotationParams::default()),
            enabled: true,
            record_only: false,
            created_at: 0,
        };
        let mut st = RotationState {
            phase: RotationPhase::Reconciling,
            active_symbol: Some("ETH".into()),
            leg_a_symbol: None,
            leg_b_symbol: None,
            ..Default::default()
        };
        let resolved = resolve_and_backfill_leg_symbols(&catalog, &mut st, &inst, "ETH").unwrap();
        assert_eq!(resolved, ("ETH-USD".to_string(), "ETH".to_string()));
        drop(engine);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn accrue_final_funding_on_close_accrues_intra_hour_pro_rata_delta() {
        let mut st = closing_state();
        let start_ms = 3_600_000 * 10 + 5_000; // 10:00:05
        let close_ms = start_ms + 3_590_000; // ~59m50s later, same hour bucket
        st.last_funding_bucket = Some(start_ms / 3_600_000);
        st.last_funding_ts_ms = Some(start_ms);
        st.accrued_funding_usd = 0.05;

        let row = RotationSignalRow {
            symbol: "BTC".into(),
            leg_a_symbol: "BTC".into(),
            leg_b_symbol: "BTC-USD".into(),
            direction: "longAShortB".into(),
            direction_label: "多A空B".into(),
            tradable: true,
            block_reasons: vec![],
            rank_score: 1.0,
            rate_a_1h_bps: 0.0,
            rate_b_1h_bps: 10.0,
            gross_spread_1h_bps: 10.0,
            gross_apr_pct: 876.0,
            net_apr_pct: 800.0,
            next_apr_pct: None,
            next_funding_time_ms: None,
            round_trip_fee_bps: 10.0,
            breakeven_hours: Some(1.0),
            floor_rate_warning: false,
            mark_px: 100_000.0,
            safe_leverage: 5.0,
            corridor_pct: 10.0,
            close_corridor_pct: 1.5,
            upper_liq_px: 110_000.0,
            lower_liq_px: 90_000.0,
            target_notional_usd: 10_000.0,
            target_qty: 0.1,
            basis_bps: Some(0.0),
            raw_basis_bps: Some(0.0),
            depth_cost_bps: Some(1.0),
            volume_24h_usd: None,
            maker_leg_label: "A 腿 Maker".into(),
            recv_next_funding_ms: None,
            pay_next_funding_ms: None,
            elastic_tp_bps: 0.0,
            auto_hold_min: 60.0,
            auto_hold_max: 120.0,
            auto_maker_timeout_sec: 60.0,
            volume_score: 0.5,
            funding_score: 0.5,
            auto_depth_cap_bps: 4.0,
            expected_net_usd: 0.0,
            effective_cost_bps: 0.0,
            stress_cost_bps: 0.0,
            optimal_qty_ratio: 1.0,
            optimal_hold_hours: 0.0,
            diffusion_horizon_hours: 24.0,
            expected_net_bps: 1.0,
            has_fresh_book: true,
            is_active_holding: false,
            active_holding_notional_usd: None,
            active_holding_qty: None,
            active_effective_leverage: None,
        };

        accrue_final_funding_on_close(&mut st, close_ms, 10_000.0, 100_000.0, Some(&row));
        let expected_delta = 10_000.0 * (10.0 / 10_000.0) * (3_590_000.0 / 3_600_000.0);
        assert!((st.accrued_funding_usd - (0.05 + expected_delta)).abs() < 1e-9);
        assert_eq!(st.last_funding_ts_ms, Some(close_ms));
    }

    #[test]
    fn compute_flat_close_totals_prefers_tranches_without_double_counting_cached_pnl() {
        let mut st = closing_state();
        st.target_qty = Some(1.0);
        st.anchor_px = Some(100_000.0);
        st.closed_tranche_notional_usd = 60_000.0;
        st.closed_tranche_fee_usd = 18.0;
        st.closed_tranche_pnl_usd = 120.0;

        let (notional, fee, pnl) =
            compute_flat_close_totals(&st, Some((999.0, Some(42.0))), 100_000.0, 10.0);
        assert!((notional - 60_000.0).abs() < 1e-9);
        assert!((fee - 18.0).abs() < 1e-9);
        assert!((pnl - 120.0).abs() < 1e-9);

        // When no closed tranches were recorded, fall back to target_qty/anchor_px and cached_pnl.
        let mut empty = closing_state();
        empty.target_qty = Some(0.5);
        empty.anchor_px = Some(100_000.0);
        let (notional2, fee2, pnl2) =
            compute_flat_close_totals(&empty, Some((-25.0, Some(15.0))), 100_000.0, 10.0);
        let expected_notional = position_notional_usd(0.5, 0.5, 100_000.0);
        assert!((notional2 - expected_notional).abs() < 1e-9);
        assert!((fee2 - 15.0).abs() < 1e-9);
        assert!((pnl2 - (-25.0)).abs() < 1e-9);
    }

    #[test]
    fn sum_leg_positions_aggregates_dual_side_entries() {
        use crate::core::types::LivePosition;

        let positions = vec![
            LivePosition {
                symbol: "BTC".into(),
                side: "long".into(),
                qty: 0.6,
                entry_price: 100_000.0,
                mark_price: 101_000.0,
                unrealized_pnl: 600.0,
                leverage: None,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                cum_funding_usd: None,
            },
            LivePosition {
                symbol: "btc".into(),
                side: "short".into(),
                qty: 0.25,
                entry_price: 100_500.0,
                mark_price: 101_000.0,
                unrealized_pnl: -125.0,
                leverage: None,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                cum_funding_usd: None,
            },
            LivePosition {
                symbol: "ETH".into(),
                side: "long".into(),
                qty: 10.0,
                entry_price: 3_000.0,
                mark_price: 3_000.0,
                unrealized_pnl: 999.0,
                leverage: None,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                cum_funding_usd: None,
            },
        ];

        let (net_qty, upnl, mark_px) = sum_leg_positions(&positions, "BTC");
        assert!((net_qty - 0.35).abs() < 1e-9);
        assert!((upnl - 475.0).abs() < 1e-9);
        assert_eq!(mark_px, Some(101_000.0));
    }

    #[test]
    fn resolve_cached_close_pnl_prefers_fallback_upnl_over_stale_cache() {
        // Stale WS uPnL (-12.0) must not shadow authoritative REST fallback uPnL (+34.5);
        // when fallback fee is None (unknown), keep the cached WS fee estimate (1.25).
        assert_eq!(
            resolve_cached_close_pnl(Some((-12.0, 1.25)), Some((34.5, None))),
            Some((34.5, Some(1.25)))
        );
        // Genuine 0.0 (zero-fee venue) and negative rebates (-0.05) MUST be preserved.
        assert_eq!(
            resolve_cached_close_pnl(Some((-12.0, 1.25)), Some((34.5, Some(0.0)))),
            Some((34.5, Some(0.0)))
        );
        assert_eq!(
            resolve_cached_close_pnl(Some((-12.0, 1.25)), Some((34.5, Some(-0.05)))),
            Some((34.5, Some(-0.05)))
        );
        // When fallback provides a positive fee, prefer both fallback values.
        assert_eq!(
            resolve_cached_close_pnl(Some((-12.0, 1.25)), Some((34.5, Some(2.5)))),
            Some((34.5, Some(2.5)))
        );
        // Fall back cleanly when only one side is present.
        assert_eq!(
            resolve_cached_close_pnl(None, Some((10.0, Some(0.5)))),
            Some((10.0, Some(0.5)))
        );
        assert_eq!(
            resolve_cached_close_pnl(None, Some((10.0, None))),
            Some((10.0, None))
        );
        assert_eq!(
            resolve_cached_close_pnl(Some((-5.0, 0.75)), None),
            Some((-5.0, Some(0.75)))
        );
        assert_eq!(resolve_cached_close_pnl(None, None), None);
    }

    #[test]
    fn compute_flat_close_totals_handles_none_zero_and_negative_fee_option() {
        let st = RotationState {
            target_qty: Some(1.0),
            anchor_px: Some(100.0),
            ..Default::default()
        };
        // None fee => fall back to fallback_fee_bps (10 bps of 100.0 = 0.10).
        let (_, fee_none, _) = compute_flat_close_totals(&st, Some((2.0, None)), 100.0, 10.0);
        assert!((fee_none - 0.10).abs() < 1e-12);
        // Genuine Some(0.0) (e.g. Lighter zero-fee) stays 0.0.
        let (_, fee_zero, _) = compute_flat_close_totals(&st, Some((2.0, Some(0.0))), 100.0, 10.0);
        assert!((fee_zero - 0.0).abs() < 1e-12);
        // Negative rebate Some(-0.05) stays -0.05.
        let (_, fee_rebate, _) =
            compute_flat_close_totals(&st, Some((2.0, Some(-0.05))), 100.0, 10.0);
        assert!((fee_rebate - (-0.05)).abs() < 1e-12);
    }

    #[test]
    fn rotation_state_deserializes_legacy_json_without_cloids() {
        let legacy = serde_json::json!({
            "phase": "holding",
            "activeSymbol": "BTC",
            "direction": null,
            "anchorPx": 100000.0,
            "safeLeverage": 5.0,
            "targetQty": 0.1,
            "openedAtMs": 1000,
            "waitStartedMs": null,
            "resumeAtMs": null,
            "lastReason": null,
            "cycleCount": 2
        })
        .to_string();
        let parsed: RotationState = match serde_json::from_str(&legacy) {
            Ok(s) => s,
            Err(e) => panic!("legacy RotationState JSON failed to deserialize: {e}"),
        };
        assert_eq!(parsed.phase, RotationPhase::Holding);
        assert!(parsed.close_cloids.is_empty());
    }

    #[test]
    fn record_cycle_after_holding_tick_uses_pre_step_state() {
        let params = RotationParams {
            ..RotationParams::default()
        };
        let state = RotationState {
            phase: RotationPhase::Holding,
            active_symbol: Some("BTC".to_string()),
            leg_a_symbol: Some("BTC".to_string()),
            leg_b_symbol: Some("BTC-USD".to_string()),
            direction: Some(DirectionChoice::LongAShortB),
            target_qty: Some(2.0),
            anchor_px: Some(100.0),
            opened_at_ms: Some(1_000),
            accrued_funding_usd: 4.5,
            ledger_funding_usd: None,
            last_ledger_reconcile_ms: None,
            last_settled_ms_a: None,
            last_settled_ms_b: None,
            mild_neg_since_ms: None,
            entry_fee_usd: None,
            last_funding_ts_ms: Some(2_000),
            closed_tranche_notional_usd: 150.0,
            closed_tranche_fee_usd: 1.5,
            closed_tranche_pnl_usd: 12.0,
            ..RotationState::default()
        };
        let mut pre_step_state = state.clone();
        let (s_next, cmds) = step(
            &state,
            RotationEvent::HoldingTick {
                now_ms: 5_000,
                legs: crate::strategy::rotation::state_machine::ObservedLegs {
                    qty_a: 0.0,
                    qty_b: 0.0,
                    mark_px: 105.0,
                    unrealized_pnl_usd: 0.0,
                    est_round_trip_cost_usd: 0.0,
                    accrued_funding_usd: 4.5,
                    settled_funding_usd: None,
                    elastic_tp_bps: None,
            arbiter_preempt_justified: false,
                    pay_next_funding_ms: None,
                    next_settlement_carry_bps: None,
                    auto_hold_min: None,
                    auto_hold_max: None,
                    has_executable_close_pnl: false,
                    close_pnl_source: ClosePnlSource::MarkPriceFallback,
                    executable_close_pnl_usd: None,
                    executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
                },
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(10.0),
                current_net_apr_pct: Some(5.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_next.phase, RotationPhase::Cooldown);
        assert!(
            cmds.iter()
                .any(|c| matches!(c, RotationCommand::RecordCycle { .. })),
            "expected RecordCycle command on flat HoldingTick, got {cmds:?}"
        );
        // Post-step Idle state has wiped tranche/funding/target fields.
        assert_eq!(s_next.closed_tranche_notional_usd, 0.0);
        assert_eq!(s_next.accrued_funding_usd, 0.0);
        // Pre-step snapshot retains intact totals for complete_rotation_close.
        let (notional, fee, pnl) = compute_flat_close_totals(&pre_step_state, None, 105.0, 10.0);
        assert!((notional - 150.0).abs() < 1e-9);
        assert!((fee - 1.5).abs() < 1e-9);
        assert!((pnl - 12.0).abs() < 1e-9);
        assert!((pre_step_state.accrued_funding_usd - 4.5).abs() < 1e-9);
        assert_eq!(pre_step_state.target_qty, Some(2.0));
        assert_eq!(pre_step_state.anchor_px, Some(100.0));
        assert_eq!(pre_step_state.last_funding_ts_ms, Some(2_000));
        // Also verify pre_step_state without tranches preserves notional from target_qty * anchor_px.
        pre_step_state.closed_tranche_notional_usd = 0.0;
        pre_step_state.closed_tranche_fee_usd = 0.0;
        pre_step_state.closed_tranche_pnl_usd = 0.0;
        let (raw_notional, _, _) = compute_flat_close_totals(&pre_step_state, None, 105.0, 10.0);
        assert!((raw_notional - 200.0).abs() < 1e-9);
    }

    #[test]
    fn compute_reconcile_fill_tranche_conserves_per_leg_upnl_notional_and_round_trip_fees() {
        let fees_a = (0.0005, 0.0002);
        let fees_b = (0.0004, 0.0001);
        // Tick 1: Leg A (uPnL +100) flattens 0.4 of 1.0 @ 102; Leg B (uPnL -90) fails (0.0 filled).
        let (n1, f1, u1) = compute_reconcile_fill_tranche(&ReconcileFillTrancheInput {
            filled_a: 0.4,
            filled_b: 0.0,
            pre_qa: 1.0,
            pre_qb: -1.0,
            px_a: 102.0,
            px_b: 100.0,
            upnl_a: 100.0,
            upnl_b: -90.0,
            fees_a,
            fees_b,
            caps: (true, true),
        });
        // Tick 2: Leg A remaining 0.6 (uPnL +60) @ 102 and Leg B 1.0 (uPnL -90) @ 100 flatten.
        let (n2, f2, u2) = compute_reconcile_fill_tranche(&ReconcileFillTrancheInput {
            filled_a: 0.6,
            filled_b: 1.0,
            pre_qa: 0.6,
            pre_qb: -1.0,
            px_a: 102.0,
            px_b: 100.0,
            upnl_a: 60.0,
            upnl_b: -90.0,
            fees_a,
            fees_b,
            caps: (true, true),
        });
        // Total notional = 0.5 * (1.0 * 102 + 1.0 * 100) = 101.0 (no 1.4x inflation).
        assert!(((n1 + n2) - 101.0).abs() < 1e-9, "got notional {}", n1 + n2);
        // Round-trip fee (LegA blended 75/25 maker entry 0.000275 + taker exit 0.0005; LegB taker + taker):
        // 1.0 * 102 * (0.000275 + 0.0005) + 1.0 * 100 * (0.0004 + 0.0004) = 0.07905 + 0.08 = 0.15905.
        assert!(((f1 + f2) - 0.15905).abs() < 1e-9, "got fee {}", f1 + f2);
        // Total uPnL = +40 + (+60 - 90) = +10.0 (no cross-leg skew).
        assert!(((u1 + u2) - 10.0).abs() < 1e-9, "got upnl {}", u1 + u2);
        // Tick 3 stale REST zero-fill adds nothing (no double-counting).
        let (n3, f3, u3) = compute_reconcile_fill_tranche(&ReconcileFillTrancheInput {
            filled_a: 0.0,
            filled_b: 0.0,
            pre_qa: 1.0,
            pre_qb: -1.0,
            px_a: 102.0,
            px_b: 100.0,
            upnl_a: 100.0,
            upnl_b: -90.0,
            fees_a,
            fees_b,
            caps: (true, true),
        });
        assert_eq!((n3, f3, u3), (0.0, 0.0, 0.0));
    }

    #[test]
    fn negative_maker_rebates_and_auto_low_fee_cap_fallback_conserve_fees() {
        let fees_a = (0.0003, -0.0005); // 3 bps taker, -5 bps maker rebate (save 8 bps)
        let fees_b = (0.0002, -0.0004); // 2 bps taker, -4 bps maker rebate (save 6 bps)

        // Deterministic AutoLowFee selects Leg A (8 bps > 6 bps saving): (0.75*(-0.0005)+0.25*0.0003, 0.0002)
        let (ra, rb) = entry_leg_fee_rates_with_caps(fees_a, fees_b, (true, true));
        assert!((ra - (-0.0003)).abs() < 1e-12 && (rb - 0.0002).abs() < 1e-12);
        // When Leg A lacks post-only/fast-cancel, falls back to Leg B blended maker -> (0.0003, -0.00025).
        let (fa, fb) = entry_leg_fee_rates_with_caps(fees_a, fees_b, (false, true));
        assert!((fa - 0.0003).abs() < 1e-12 && (fb - (-0.00025)).abs() < 1e-12);
        let (ra2, rb2) = entry_leg_fee_rates(fees_a, fees_b);
        assert!((ra2 - (-0.0003)).abs() < 1e-12 && (rb2 - 0.0002).abs() < 1e-12);

        // Compute reconcile fill tranche fee using realistic 1-maker + 1-taker entry rates
        // and verify net negative fee (rebate exceeding taker fee) is preserved without clamping.
        let fees_reb_a = (0.0001, -0.0006);
        let fees_reb_b = (0.0001, -0.0004);
        let (_, fee, _) = compute_reconcile_fill_tranche(&ReconcileFillTrancheInput {
            filled_a: 1.0,
            filled_b: 1.0,
            pre_qa: 1.0,
            pre_qb: -1.0,
            px_a: 100.0,
            px_b: 100.0,
            upnl_a: 0.0,
            upnl_b: 0.0,
            fees_a: fees_reb_a,
            fees_b: fees_reb_b,
            caps: (true, true),
        });
        // Leg A blended entry = 0.75*(-0.0006) + 0.25*0.0001 = -0.000425; exit taker = 0.0001 => -0.000325
        // Leg B entry+exit taker = 0.0002 => net rate -0.000125 * 100 = -0.0125 (rebate preserved).
        assert!(
            (fee - (-0.0125)).abs() < 1e-12,
            "expected -0.0125 net rebate, got {fee}"
        );

        // Flat close totals preserve negative cached rebate and negative fallback_fee_bps.
        let st = RotationState::default();
        let (_, flat_fee, _) = compute_flat_close_totals(&st, Some((1.0, Some(-0.5))), 100.0, -18.0);
        assert!((flat_fee - (-0.5)).abs() < 1e-12);
        let st2 = RotationState {
            target_qty: Some(1.0),
            anchor_px: Some(100.0),
            ..Default::default()
        };
        let (_, fb_fee, _) = compute_flat_close_totals(&st2, None, 100.0, -18.0);
        assert!((fb_fee - (-0.18)).abs() < 1e-12);

        // Persisted rotation cycle preserves negative fee so net_pnl increases by rebate.
        let env = crate::strategy::testkit::pair_env(1_000, crate::strategy::testkit::input());
        finalize_and_record_rotation_close(
            &env.db,
            &env.exec.bus,
            &env.instance,
            RotationCloseRecordInput {
                symbol: "BTC",
                plan: DirectionChoice::LongAShortB.label_cn(),
                close_reason: "take_profit",
                urgent: false,
                opened_at_ms: Some(1_000),
                closed_at_ms: 2_000,
                notional_usd: 1_000.0,
                realized_pnl: 2.0,
                funding_pnl: 0.3,
                fee_cost: -0.5,
                close_source: CloseSource::Auto,
            },
        );
        let recs = env.db.list_strategy_records(5).unwrap_or_default();
        assert_eq!(recs.len(), 1);
        assert!((recs[0].fee_usd - (-0.5)).abs() < 1e-12);
        assert!((recs[0].net_pnl_usd - 2.8).abs() < 1e-12);
    }

    #[test]
    fn compute_residual_flatten_tranche_accounts_for_imbalanced_legs() {
        let (notional, fee) = compute_residual_flatten_tranche(0.4, 0.2, 100.0, 0.0005, 0.0004);
        assert!((notional - 40.0).abs() < 1e-9);
        // 40 * 0.0005 + 20 * 0.0004 = 0.02 + 0.008 = 0.028
        assert!((fee - 0.028).abs() < 1e-9);
    }

    #[tokio::test]
    async fn reconcile_real_funding_payments_overwrites_on_dual_ok_and_falls_back_otherwise() {
        use crate::core::error::{VenueError, VenueResult};
        use crate::core::types::{FundingPayment, Order, OrderInfo, OrderRequest, TradeInfo};
        use crate::venues::ExchangeAdapter;

        struct FundingStub {
            id: &'static str,
            resp: Mutex<Result<Vec<FundingPayment>, String>>,
        }

        #[async_trait::async_trait]
        impl ExchangeAdapter for FundingStub {
            fn id(&self) -> &str {
                self.id
            }
            fn name(&self) -> &str {
                self.id
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _: OrderRequest) -> VenueResult<Order> {
                Err(VenueError::Unsupported("stub"))
            }
            async fn cancel_order(&self, _: &str, _: &str, _: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_fills(&self, _: &str, _: &str) -> VenueResult<Vec<TradeInfo>> {
                Ok(vec![])
            }
            async fn query_funding_payments(
                &self,
                _: &str,
                _: &str,
                _: i64,
            ) -> VenueResult<Vec<FundingPayment>> {
                lock_recover(&self.resp)
                    .clone()
                    .map_err(VenueError::transport)
            }
            async fn query_order_by_cloid(&self, _: &str, _: &str) -> VenueResult<OrderInfo> {
                Err(VenueError::Unsupported("stub"))
            }
        }

        let env = crate::strategy::testkit::pair_env(1_000, crate::strategy::testkit::input());
        let stub_a = Arc::new(FundingStub {
            id: "lighter",
            resp: Mutex::new(Ok(vec![FundingPayment {
                symbol: "BTC".into(),
                amount_usd: 1.75,
                ts_ms: 4_000_000,
            }])),
        });
        let stub_b = Arc::new(FundingStub {
            id: "arcus",
            resp: Mutex::new(Ok(vec![FundingPayment {
                symbol: "BTC-USD".into(),
                amount_usd: -0.50,
                ts_ms: 4_000_000,
            }])),
        });
        let sync = crate::market::sync::SyncManager::new();
        sync.insert(env.instance.leg_a.account_id.clone(), stub_a.clone());
        sync.insert(env.instance.leg_b.account_id.clone(), stub_b.clone());

        let mut st = RotationState {
            opened_at_ms: Some(1_000),
            accrued_funding_usd: 0.99,
            ledger_funding_usd: None,
            last_ledger_reconcile_ms: None,
            last_settled_ms_a: None,
            last_settled_ms_b: None,
            mild_neg_since_ms: None,
            entry_fee_usd: None,
            ..Default::default()
        };
        assert!(
            reconcile_real_funding_payments_with_sync(
                &sync,
                &env.instance,
                &mut st,
                "BTC",
                "BTC-USD"
            )
            .await
        );
        assert!((st.accrued_funding_usd - 1.25).abs() < 1e-12);

        // One leg error -> preserve existing local accrued_funding_usd.
        *lock_recover(&stub_b.resp) = Err("timeout".to_string());
        st.accrued_funding_usd = 2.50;
        assert!(
            !reconcile_real_funding_payments_with_sync(
                &sync,
                &env.instance,
                &mut st,
                "BTC",
                "BTC-USD"
            )
            .await
        );
        assert!((st.accrued_funding_usd - 2.50).abs() < 1e-12);

        // Both empty (intra-hour before first settlement) -> preserve local estimate.
        *lock_recover(&stub_a.resp) = Ok(vec![]);
        *lock_recover(&stub_b.resp) = Ok(vec![]);
        assert!(
            !reconcile_real_funding_payments_with_sync(
                &sync,
                &env.instance,
                &mut st,
                "BTC",
                "BTC-USD"
            )
            .await
        );
        assert!((st.accrued_funding_usd - 2.50).abs() < 1e-12);
    }

    #[tokio::test]
    async fn reconcile_real_funding_payments_mixed_interval_preserves_unsettled_slower_leg() {
        use crate::core::error::{VenueError, VenueResult};
        use crate::core::types::{FundingPayment, Order, OrderInfo, OrderRequest, TradeInfo};
        use crate::venues::ExchangeAdapter;

        struct FundingStub {
            id: &'static str,
            payments: Vec<FundingPayment>,
        }

        #[async_trait::async_trait]
        impl ExchangeAdapter for FundingStub {
            fn id(&self) -> &str {
                self.id
            }
            fn name(&self) -> &str {
                self.id
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _: OrderRequest) -> VenueResult<Order> {
                Err(VenueError::Unsupported("stub"))
            }
            async fn cancel_order(&self, _: &str, _: &str, _: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_fills(&self, _: &str, _: &str) -> VenueResult<Vec<TradeInfo>> {
                Ok(vec![])
            }
            async fn query_funding_payments(
                &self,
                _: &str,
                _: &str,
                _: i64,
            ) -> VenueResult<Vec<FundingPayment>> {
                Ok(self.payments.clone())
            }
            async fn query_order_by_cloid(&self, _: &str, _: &str) -> VenueResult<OrderInfo> {
                Err(VenueError::Unsupported("stub"))
            }
        }

        let hour = 3_600_000i64;
        let opened = 10 * hour;
        let now = 11 * hour + 30_000;
        let env = crate::strategy::testkit::pair_env(opened, crate::strategy::testkit::input());
        let stub_a = Arc::new(FundingStub {
            id: "lighter",
            payments: vec![FundingPayment {
                symbol: "BTC".into(),
                amount_usd: -0.10,
                ts_ms: 11 * hour,
            }],
        });
        let stub_b = Arc::new(FundingStub {
            id: "arcus",
            payments: vec![], // 8h leg has not yet settled
        });
        let sync = crate::market::sync::SyncManager::new();
        sync.insert(env.instance.leg_a.account_id.clone(), stub_a);
        sync.insert(env.instance.leg_b.account_id.clone(), stub_b);

        let catalog = crate::market::catalog::MarketCatalog::new(crate::bus::EventBus::new(16));
        catalog.replace_rows_for_bench(
            &env.instance.leg_a.exchange_id,
            &[crate::core::market::Instrument {
                exchange_id: env.instance.leg_a.exchange_id.clone(),
                symbol: "BTC".into(),
                tick_size: None,
                step_size: None,
                min_notional: None,
                max_leverage: None,
                maintenance_margin_fraction: None,
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                market_id: None,
                status: "active".into(),
                updated_at: 0,
            }],
        );
        catalog.replace_rows_for_bench(
            &env.instance.leg_b.exchange_id,
            &[crate::core::market::Instrument {
                exchange_id: env.instance.leg_b.exchange_id.clone(),
                symbol: "BTC-USD".into(),
                tick_size: None,
                step_size: None,
                min_notional: None,
                max_leverage: None,
                maintenance_margin_fraction: None,
                funding_interval_h: Some(8.0),
                settlement_currency: "USDC".into(),
                market_id: None,
                status: "active".into(),
                updated_at: 0,
            }],
        );

        let mut row = sample_signal_row("BTC", "longAShortB", true, 5.0, 2.0);
        row.rate_a_1h_bps = 1.0; // Long A pays -1 bp/h
        row.rate_b_1h_bps = 5.0; // Short B receives +5 bps/h => +0.50 USD/h on $1,000

        let mut st = RotationState {
            opened_at_ms: Some(opened),
            direction: Some(DirectionChoice::LongAShortB),
            accrued_funding_usd: 0.40,
            ledger_funding_usd: None,
            ..Default::default()
        };

        // 1) With mixed-interval context: ledger holds settled leg A (-0.10), while
        //    accrued_funding_usd = settled leg A (-0.10) + Leg B's linear accrual over ~1.0083h.
        assert!(
            reconcile_real_funding_payments_inner(
                &sync,
                &env.instance,
                &mut st,
                "BTC",
                "BTC-USD",
                Some(&MixedIntervalReconcileCtx {
                    catalog: &catalog,
                    cur_row: Some(&row),
                    notional_usd: 1_000.0,
                    ts_ms: now,
                }),
            )
            .await
        );
        assert_eq!(st.ledger_funding_a_usd, Some(-0.10));
        assert_eq!(st.ledger_funding_b_usd, None);
        assert!((st.ledger_funding_usd.unwrap() - (-0.10)).abs() < 1e-12);
        let expected_b = 1_000.0 * (5.0 / 10_000.0) * ((now - opened) as f64 / 3_600_000.0);
        assert!(
            (st.accrued_funding_usd - (-0.10 + expected_b)).abs() < 1e-9,
            "accrued_funding_usd must equal settled leg A + unsettled leg B accrual, got {}",
            st.accrued_funding_usd
        );

        // 2) Without mixed-interval context (e.g. finalize/manual close): existing
        //    accrued_funding_usd must be preserved, NEVER wiped to single-leg -0.10.
        st.accrued_funding_usd = 0.77;
        assert!(
            reconcile_real_funding_payments_with_sync(
                &sync,
                &env.instance,
                &mut st,
                "BTC",
                "BTC-USD",
            )
            .await
        );
        assert!((st.accrued_funding_usd - 0.77).abs() < 1e-12);
        assert!((st.ledger_funding_usd.unwrap() - (-0.10)).abs() < 1e-12);
        // [ROT-1] Cursor must advance to the latest settled timestamp so subsequent
        // linear accrual never double-counts an already-settled window.
        assert!(
            st.last_funding_ts_ms.is_some_and(|t| t >= opened + 3_600_000),
            "last_funding_ts_ms must advance to settled payment ts, got {:?}",
            st.last_funding_ts_ms
        );
    }

    #[test]
    fn select_best_idle_candidate_skips_spiked_rank1_and_picks_sustained_rank2() {
        let mut spike_row = sample_signal_row("SPIKE", "longAShortB", true, 10.0, 12.0);
        spike_row.net_apr_pct = 700.0;
        let sustained_row = sample_signal_row("GOOD", "longAShortB", true, 4.0, 12.0);
        let mut spread_rings = HashMap::new();
        let mut r_spike = FundingSpreadRing::default();
        for i in 0..9 {
            r_spike.push(i * 7_000, 0.2);
        }
        r_spike.push(63_000, 10.0);
        spread_rings.insert("s1:SPIKE:longAShortB".into(), r_spike);
        let mut r_good = FundingSpreadRing::default();
        for i in 0..10 {
            r_good.push(i * 7_000, 4.0);
        }
        spread_rings.insert("s1:GOOD:longAShortB".into(), r_good);

        let params = RotationParams {
            min_apr_pct: 20.0,
            ..Default::default()
        };
        let state = RotationState::default();
        let rows = [spike_row.clone(), sustained_row];
        let picked =
            select_best_idle_candidate(&rows, &state, &mut spread_rings, "s1", &params, 64_000)
                .expect("must skip spiked rank-1 and pick rank-2");
        assert_eq!(picked.symbol, "GOOD");

        // When only spiked candidates exist, return Err(Some(note)).
        let only_spike = [spike_row];
        let err = select_best_idle_candidate(
            &only_spike,
            &state,
            &mut spread_rings,
            "s1",
            &params,
            64_000,
        )
        .expect_err("must block spiked-only set");
        assert!(err.is_some_and(|m| m.contains("SPIKE")));
    }

    #[test]
    fn select_idle_candidates_for_timing_returns_top5_within_15pct_score() {
        let mut rows = Vec::new();
        let mut spread_rings = HashMap::new();
        // Use real omega_rank_score_tiered (+1_000_000 tier offset) so regression against
        // naive rank_score * 0.85 scaling is permanently guarded (INV-12).
        for (sym, util) in [
            ("C1", 0.95),
            ("C2", 0.88),
            ("C3", 0.81),
            ("C4", 0.80), // < 85% of 0.95 (0.8075) => excluded even with +1_000_000 rank_score
            ("JUNK", 0.005),
        ] {
            let mut r = sample_signal_row(sym, "longAShortB", true, 5.0, 10.0);
            r.volume_score = util;
            r.funding_score = util;
            r.rank_score = crate::strategy::funding::omega_rank_score_tiered(
                true, true, 1.0, util, util, 200.0,
            );
            rows.push(r);
            let mut ring = FundingSpreadRing::default();
            for i in 0..10 {
                ring.push(i * 7_000, 5.0);
            }
            spread_rings.insert(format!("s1:{sym}:longAShortB"), ring);
        }
        let params = RotationParams {
            min_apr_pct: 0.0,
            ..Default::default()
        };
        let state = RotationState::default();
        let picked = select_idle_candidates_for_timing(
            &rows,
            &state,
            &mut spread_rings,
            "s1",
            &params,
            64_000,
            |_| 1.0,
        )
        .expect("must return top candidates within 15% utility tolerance");
        let syms: Vec<&str> = picked.iter().map(|r| r.symbol.as_str()).collect();
        assert_eq!(syms, vec!["C1", "C2", "C3"]);
    }

    #[test]
    fn hourly_funding_reconcile_waits_30s_past_hour_retries_on_failure_and_locks_on_success() {
        let hour = 3_600_000i64;
        // Opened at 10:55 (5 minutes before 11:00 settlement).
        let opened = 10 * hour + 55 * 60_000;
        // Same hour (10:59) -> None.
        assert_eq!(
            should_attempt_hourly_funding_reconcile(
                Some(opened),
                10 * hour + 59 * 60_000,
                None,
                None
            ),
            None
        );
        // Right after 11:00 (< 30s posting delay) -> None.
        assert_eq!(
            should_attempt_hourly_funding_reconcile(Some(opened), 11 * hour + 5_000, None, None),
            None
        );
        // At 11:00:30 -> triggers bucket 11 even though held < 60m!
        assert_eq!(
            should_attempt_hourly_funding_reconcile(Some(opened), 11 * hour + 30_000, None, None),
            Some(11)
        );
        // Failed attempt at 11:00:30 throttles retry for 60s.
        assert_eq!(
            should_attempt_hourly_funding_reconcile(
                Some(opened),
                11 * hour + 60_000,
                None,
                Some(11 * hour + 30_000)
            ),
            None
        );
        // Retries at 11:01:30 after cooldown.
        assert_eq!(
            should_attempt_hourly_funding_reconcile(
                Some(opened),
                11 * hour + 90_000,
                None,
                Some(11 * hour + 30_000)
            ),
            Some(11)
        );
        // Once bucket 11 succeeded, stays locked until 12:00:30.
        assert_eq!(
            should_attempt_hourly_funding_reconcile(
                Some(opened),
                11 * hour + 30 * 60_000,
                Some(11),
                Some(11 * hour + 90_000)
            ),
            None
        );
        assert_eq!(
            should_attempt_hourly_funding_reconcile(
                Some(opened),
                12 * hour + 30_000,
                Some(11),
                Some(11 * hour + 90_000)
            ),
            Some(12)
        );
    }

    #[test]
    fn funding_interval_ms_uses_real_hours_and_falls_back_only_when_missing_or_non_positive() {
        assert_eq!(funding_interval_ms(Some(1.0)), 3_600_000);
        assert_eq!(funding_interval_ms(Some(4.0)), 14_400_000);
        assert_eq!(funding_interval_ms(Some(8.0)), 28_800_000);
        assert_eq!(funding_interval_ms(None), 3_600_000);
        assert_eq!(funding_interval_ms(Some(0.0)), 3_600_000);
        assert_eq!(funding_interval_ms(Some(-4.0)), 3_600_000);
        assert_eq!(funding_interval_ms(Some(f64::NAN)), 3_600_000);
        assert_eq!(funding_interval_ms(Some(f64::INFINITY)), 3_600_000);
    }

    #[test]
    fn crossed_settlement_and_reconcile_respect_4h_and_8h_utc_boundaries() {
        let hour = 3_600_000i64;
        let iv_4h = funding_interval_ms(Some(4.0));
        let iv_8h = funding_interval_ms(Some(8.0));

        // Opened at 01:00 UTC -> crossing 02:00 and 03:00 does NOT settle a 4h contract.
        let opened_4h = hour;
        assert!(!crossed_settlement_boundary(opened_4h, 2 * hour + 30_000, iv_4h));
        assert!(!crossed_settlement_boundary(opened_4h, 3 * hour + 30_000, iv_4h));
        assert_eq!(
            should_attempt_funding_reconcile_for_interval(
                Some(opened_4h),
                3 * hour + 30_000,
                None,
                None,
                iv_4h
            ),
            None
        );
        // At 04:00:05 (< 30s post-boundary delay) -> false / None.
        assert!(!crossed_settlement_boundary(opened_4h, 4 * hour + 5_000, iv_4h));
        // At 04:00:30 -> true / Some(bucket 1).
        assert!(crossed_settlement_boundary(opened_4h, 4 * hour + 30_000, iv_4h));
        assert_eq!(
            should_attempt_funding_reconcile_for_interval(
                Some(opened_4h),
                4 * hour + 30_000,
                None,
                None,
                iv_4h
            ),
            Some(1)
        );
        // Locked after bucket 1 until 08:00:30.
        assert_eq!(
            should_attempt_funding_reconcile_for_interval(
                Some(opened_4h),
                5 * hour + 30_000,
                Some(1),
                Some(4 * hour + 30_000),
                iv_4h
            ),
            None
        );
        assert_eq!(
            should_attempt_funding_reconcile_for_interval(
                Some(opened_4h),
                8 * hour + 30_000,
                Some(1),
                Some(4 * hour + 30_000),
                iv_4h
            ),
            Some(2)
        );

        // Opened at 01:00 UTC -> 8h contract does NOT settle at 04:00:30, settles at 08:00:30.
        assert!(!crossed_settlement_boundary(opened_4h, 4 * hour + 30_000, iv_8h));
        assert!(!crossed_settlement_boundary(opened_4h, 7 * hour + 59 * 60_000, iv_8h));
        assert!(!crossed_settlement_boundary(opened_4h, 8 * hour + 10_000, iv_8h));
        assert!(crossed_settlement_boundary(opened_4h, 8 * hour + 30_000, iv_8h));
        assert_eq!(
            should_attempt_funding_reconcile_for_interval(
                Some(opened_4h),
                8 * hour + 30_000,
                None,
                None,
                iv_8h
            ),
            Some(1)
        );
    }

    #[test]
    fn can_parallelize_protect_legs_requires_distinct_account_and_exchange() {
        use crate::strategy::LegRef;
        let leg = |acc: &str, ex: &str| LegRef {
            account_id: acc.to_string(),
            exchange_id: ex.to_string(),
            symbol: "BTC".to_string(),
        };
        // Cross-account AND cross-venue -> parallel allowed.
        assert!(can_parallelize_protect_legs(
            &leg("acc-1", "hyperliquid"),
            &leg("acc-2", "lighter")
        ));
        // Same account (even if exchange differs) -> sequential only.
        assert!(!can_parallelize_protect_legs(
            &leg("acc-1", "hyperliquid"),
            &leg("acc-1", "lighter")
        ));
        // Same exchange (even if account differs) -> sequential only.
        assert!(!can_parallelize_protect_legs(
            &leg("acc-1", "hyperliquid"),
            &leg("acc-2", "hyperliquid")
        ));
        // Same account AND same exchange -> sequential only.
        assert!(!can_parallelize_protect_legs(
            &leg("acc-1", "hyperliquid"),
            &leg("acc-1", "hyperliquid")
        ));
    }

    #[test]
    fn idle_wanted_stream_keys_includes_surging_tier3_symbol_without_book() {
        // 5 stale/zero-carry symbols hold fresh books (Tier 2), while SURGE has +1000% APR
        // but no book yet (Tier 3, ranked #6). SURGE MUST still receive a WS subscription slot!
        let mut rows: Vec<RotationSignalRow> = (1..=5)
            .map(|i| {
                let mut r = sample_signal_row(&format!("DEAD{i}"), "longAShortB", false, 0.0, 0.0);
                r.gross_apr_pct = 0.0;
                r.has_fresh_book = true;
                r.rank_score = -10.0;
                r
            })
            .collect();
        let mut surge = sample_signal_row("SURGE", "longAShortB", false, 11.4, 0.0);
        surge.gross_apr_pct = 1000.0;
        surge.has_fresh_book = false;
        surge.rank_score = -99_999.0;
        rows.push(surge);

        let keys = idle_wanted_stream_keys(&rows, "hyperliquid", "arcus");
        assert!(
            keys.contains(&("hyperliquid".into(), "SURGE".into()))
                && keys.contains(&("arcus".into(), "SURGE-USD".into())),
            "surging Tier-3 symbol must grab WS book slot via prior exploration, keys={keys:?}"
        );
    }

    #[test]
    fn settled_funding_fails_closed_pre_boundary_and_falls_back_post_boundary() {
        let hour = 3_600_000i64;
        let opened = 10 * hour + 15 * 60_000; // 10:15 UTC
        let catalog = crate::market::catalog::MarketCatalog::new(crate::bus::EventBus::new(16));
        let inst = crate::strategy::testkit::pair_env(opened, crate::strategy::testkit::input()).instance;
        let mut state = RotationState {
            phase: RotationPhase::Holding,
            direction: Some(DirectionChoice::LongAShortB),
            opened_at_ms: Some(opened),
            accrued_funding_usd: 2.5,
            ledger_funding_usd: None,
            ..Default::default()
        };
        let row = sample_signal_row("BTC", "longAShortB", true, 5.0, 2.0);
        // Before first UTC hour boundary: fails closed to Some(0.0) so phantom linear accrual cannot trigger TP.
        let pre = compute_effective_settled_funding_usd(&SettledFundingCtx {
            state: &state,
            inst: &inst,
            catalog: &catalog,
            sym_a: "BTC",
            sym_b: "BTC-USD",
            cur_row: Some(&row),
            notional_usd: 1_000.0,
            ts: 10 * hour + 45 * 60_000,
        });
        assert_eq!(pre, Some(0.0));
        // After crossing 11:00:30 with no REST ledger (e.g. Lighter/Arcus): returns Some(accrued_funding_usd)
        // instead of None so exits are not blinded post-boundary.
        let post = compute_effective_settled_funding_usd(&SettledFundingCtx {
            state: &state,
            inst: &inst,
            catalog: &catalog,
            sym_a: "BTC",
            sym_b: "BTC-USD",
            cur_row: Some(&row),
            notional_usd: 1_000.0,
            ts: 11 * hour + 30_000,
        });
        assert_eq!(post, Some(2.5));
        // With REST ledger present, always returns exact ledger value.
        state.ledger_funding_usd = Some(1.75);
        let ledger = compute_effective_settled_funding_usd(&SettledFundingCtx {
            state: &state,
            inst: &inst,
            catalog: &catalog,
            sym_a: "BTC",
            sym_b: "BTC-USD",
            cur_row: Some(&row),
            notional_usd: 1_000.0,
            ts: 11 * hour + 30_000,
        });
        assert_eq!(ledger, Some(1.75));
    }

    #[test]
    fn maker_stop_reason_label_covers_all_abort_causes() {
        use crate::strategy::rotation::maker::MakerStopReason;
        assert_eq!(maker_stop_reason_label(Some(MakerStopReason::Timeout)), "挂单超时");
        assert_eq!(
            maker_stop_reason_label(Some(MakerStopReason::AdverseDrift)),
            "对端不利漂移 >6bps"
        );
        assert_eq!(
            maker_stop_reason_label(Some(MakerStopReason::ToxicObi)),
            "盘口毒流失衡 >0.80"
        );
        assert_eq!(
            maker_stop_reason_label(Some(MakerStopReason::CanceledByFlag)),
            "策略停用取消"
        );
        assert_eq!(maker_stop_reason_label(None), "执行中止");
    }

    #[test]
    fn settled_funding_does_not_double_subtract_unpaid_liability_without_ledger() {
        let hour = 3_600_000i64;
        let opened = 10 * hour;
        let catalog = crate::market::catalog::MarketCatalog::new(crate::bus::EventBus::new(16));
        let inst =
            crate::strategy::testkit::pair_env(opened, crate::strategy::testkit::input()).instance;
        // Leg A: 1h, Leg B: 8h. Long A / Short B where Short B pays negative rate (-2 bps/h).
        catalog.replace_rows_for_bench(
            &inst.leg_a.exchange_id,
            &[crate::core::market::Instrument {
                exchange_id: inst.leg_a.exchange_id.clone(),
                symbol: "BTC".into(),
                tick_size: None,
                step_size: None,
                min_notional: None,
                max_leverage: None,
                maintenance_margin_fraction: None,
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                market_id: None,
                status: "active".into(),
                updated_at: 0,
            }],
        );
        catalog.replace_rows_for_bench(
            &inst.leg_b.exchange_id,
            &[crate::core::market::Instrument {
                exchange_id: inst.leg_b.exchange_id.clone(),
                symbol: "BTC-USD".into(),
                tick_size: None,
                step_size: None,
                min_notional: None,
                max_leverage: None,
                maintenance_margin_fraction: None,
                funding_interval_h: Some(8.0),
                settlement_currency: "USDC".into(),
                market_id: None,
                status: "active".into(),
                updated_at: 0,
            }],
        );
        let mut row = sample_signal_row("BTC", "longAShortB", true, 5.0, 2.0);
        row.rate_a_1h_bps = -1.0; // Long A receives +1 bp/h
        row.rate_b_1h_bps = -2.0; // Short B pays -2 bps/h => unpaid_pay_liability < 0.0

        let mut state = RotationState {
            phase: RotationPhase::Holding,
            direction: Some(DirectionChoice::LongAShortB),
            opened_at_ms: Some(opened),
            // Already includes paying leg's negative carry over [opened, ts]
            accrued_funding_usd: 1.25,
            ledger_funding_usd: None,
            ..Default::default()
        };
        let ts = 11 * hour + 30_000;
        let post_no_ledger = compute_effective_settled_funding_usd(&SettledFundingCtx {
            state: &state,
            inst: &inst,
            catalog: &catalog,
            sym_a: "BTC",
            sym_b: "BTC-USD",
            cur_row: Some(&row),
            notional_usd: 1_000.0,
            ts,
        });
        assert_eq!(
            post_no_ledger,
            Some(1.25),
            "without REST ledger, crossed_settlement must return accrued_funding_usd without double-subtracting unpaid_pay_liability"
        );

        // When REST ledger IS present, unpaid_pay_liability must still be subtracted from ledger.
        state.ledger_funding_usd = Some(1.0);
        let post_with_ledger = compute_effective_settled_funding_usd(&SettledFundingCtx {
            state: &state,
            inst: &inst,
            catalog: &catalog,
            sym_a: "BTC",
            sym_b: "BTC-USD",
            cur_row: Some(&row),
            notional_usd: 1_000.0,
            ts,
        });
        let v = post_with_ledger.expect("ledger branch returns Some");
        assert!(
            v < 1.0,
            "with REST ledger present, unpaid_pay_liability must be added (negative), got {v}"
        );
    }

    #[test]
    fn closing_funding_escalation_triggers_below_minus_20_apr() {
        assert!(!should_escalate_closing_funding_to_urgent(false, None));
        assert!(!should_escalate_closing_funding_to_urgent(false, Some(-20.0)));
        assert!(!should_escalate_closing_funding_to_urgent(false, Some(15.0)));
        assert!(!should_escalate_closing_funding_to_urgent(false, Some(f64::NAN)));
        assert!(should_escalate_closing_funding_to_urgent(false, Some(-20.1)));
        assert!(should_escalate_closing_funding_to_urgent(false, Some(-80.0)));
        // Already urgent -> stays false (no duplicate escalation log).
        assert!(!should_escalate_closing_funding_to_urgent(true, Some(-80.0)));
    }

    #[test]
    fn partial_close_imbalance_routes_to_reconciling_even_when_unconfirmed() {
        let mk = |qa: f64, qb: f64| ObservedLegs {
            qty_a: qa,
            qty_b: qb,
            unrealized_pnl_usd: 0.0,
            mark_px: 100.0,
            est_round_trip_cost_usd: 0.0,
            accrued_funding_usd: 0.0,
            settled_funding_usd: None,
            elastic_tp_bps: None,
            arbiter_preempt_justified: false,
            pay_next_funding_ms: None,
            next_settlement_carry_bps: None,
            auto_hold_min: None,
            auto_hold_max: None,
            has_executable_close_pnl: false,
            close_pnl_source: ClosePnlSource::MarkPriceFallback,
            executable_close_pnl_usd: None,
            executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
        };
        // Unconfirmed flat -> ContinueClosing (never prematurely complete close).
        assert!(matches!(
            decide_close_hedged_after_fill(mk(0.0, 0.0), 0.01, 0.01, true, false),
            CloseHedgedDecision::ContinueClosing
        ));
        // Unconfirmed symmetric partial close -> ContinueClosing.
        assert!(matches!(
            decide_close_hedged_after_fill(mk(0.4, -0.4), 0.01, 0.01, false, false),
            CloseHedgedDecision::ContinueClosing
        ));
        // Unconfirmed asymmetric partial close -> ImbalanceDetected (Reconciling).
        assert!(matches!(
            decide_close_hedged_after_fill(mk(0.4, -0.1), 0.01, 0.01, false, false),
            CloseHedgedDecision::ImbalanceDetected
        ));
        // Confirmed flat -> CompleteClose.
        assert!(matches!(
            decide_close_hedged_after_fill(mk(0.0, 0.0), 0.01, 0.01, true, true),
            CloseHedgedDecision::CompleteClose
        ));
    }

    #[test]
    fn compute_executable_close_pnl_usd_uses_opposite_sides_and_exact_fees() {
        // Long 1.0 A entered @ 100.0 -> closes into bids_a: 0.4 @ 102.0, 0.6 @ 101.0 => VWAP = 101.4
        // Short 1.0 B entered @ 100.0 -> closes into asks_b: 0.5 @ 99.0, 0.5 @ 99.6 => VWAP = 99.3
        let bids_a = vec![(102.0, 0.4), (101.0, 1.0)];
        let asks_a = vec![(105.0, 5.0)];
        let bids_b = vec![(95.0, 5.0)];
        let asks_b = vec![(99.0, 0.5), (99.6, 1.0)];

        let pnl = compute_executable_close_pnl_usd(
            &LegCloseValuation {
                qty: 1.0,
                entry_px: Some(100.0),
                bids: &bids_a,
                asks: &asks_a,
                taker_fee: 0.0005,
                bbo_only: false,
            },
            &LegCloseValuation {
                qty: -1.0,
                entry_px: Some(100.0),
                bids: &bids_b,
                asks: &asks_b,
                taker_fee: 0.0004,
                bbo_only: false,
            },
            0.10,
        )
        .expect("sufficient L2 depth should produce Some(net)");

        let expected_price_pnl = (101.4 - 100.0) * 1.0 + (100.0 - 99.3) * 1.0; // 1.4 + 0.7 = 2.1
        let expected_exit_fees = 101.4 * 1.0 * 0.0005 + 99.3 * 1.0 * 0.0004;
        let expected_net = expected_price_pnl - expected_exit_fees - 0.10;
        assert!((pnl - expected_net).abs() < 1e-9);

        // Insufficient depth on long leg bids -> None (fail closed).
        assert!(compute_executable_close_pnl_usd(
            &LegCloseValuation {
                qty: 1.0,
                entry_px: Some(100.0),
                bids: &[(102.0, 0.5)],
                asks: &asks_a,
                taker_fee: 0.0005,
                bbo_only: false,
            },
            &LegCloseValuation {
                qty: -1.0,
                entry_px: Some(100.0),
                bids: &bids_b,
                asks: &asks_b,
                taker_fee: 0.0004,
                bbo_only: false,
            },
            0.10,
        )
        .is_none());

        // Missing entry price -> None (fail closed).
        assert!(compute_executable_close_pnl_usd(
            &LegCloseValuation {
                qty: 1.0,
                entry_px: None,
                bids: &bids_a,
                asks: &asks_a,
                taker_fee: 0.0005,
                bbo_only: false,
            },
            &LegCloseValuation {
                qty: -1.0,
                entry_px: Some(100.0),
                bids: &bids_b,
                asks: &asks_b,
                taker_fee: 0.0004,
                bbo_only: false,
            },
            0.10,
        )
        .is_none());
    }

    #[test]
    fn compute_est_round_trip_cost_usd_filters_nan_and_negative_depth() {
        let base = compute_est_round_trip_cost_usd(10.0, 10.0, 100.0, 10.0, None);
        let nan_cost = compute_est_round_trip_cost_usd(10.0, 10.0, 100.0, 10.0, Some(f64::NAN));
        let inf_cost = compute_est_round_trip_cost_usd(10.0, 10.0, 100.0, 10.0, Some(f64::INFINITY));
        let neg_cost = compute_est_round_trip_cost_usd(10.0, 10.0, 100.0, 10.0, Some(-5.0));
        assert!((base - 1.0).abs() < 1e-9);
        assert!((nan_cost - base).abs() < 1e-9);
        assert!((inf_cost - base).abs() < 1e-9);
        assert!((neg_cost - base).abs() < 1e-9);
    }

    #[test]
    fn compute_executable_close_pnl_usd_handles_arch_bbo_only_qty_gt_one() {
        // Low-priced coin qty=5000 on arch (placeholder qty=1.0) vs real L2 counterparty.
        let arch_bids = vec![(0.0205, 1.0)];
        let arch_asks = vec![(0.0206, 1.0)];
        let hedge_bids = vec![(0.0190, 10_000.0)];
        let hedge_asks = vec![(0.0198, 10_000.0)];

        let pnl = compute_executable_close_pnl_usd(
            &LegCloseValuation {
                qty: 5_000.0,
                entry_px: Some(0.0200),
                bids: &arch_bids,
                asks: &arch_asks,
                taker_fee: 0.0,
                bbo_only: true,
            },
            &LegCloseValuation {
                qty: -5_000.0,
                entry_px: Some(0.0200),
                bids: &hedge_bids,
                asks: &hedge_asks,
                taker_fee: 0.0,
                bbo_only: false,
            },
            0.0,
        )
        .expect("arch BBO-only leg must not fail due to placeholder qty 1.0");
        let expected = (0.0205 - 0.0200) * 5_000.0 + (0.0200 - 0.0198) * 5_000.0;
        assert!((pnl - expected).abs() < 1e-9);
    }

    #[test]
    fn opposite_direction_net_apr_uses_diffusion_horizon_when_hold_is_tiny() {
        let mut row: RotationSignalRow = serde_json::from_value(serde_json::json!({
            "symbol": "ETH",
            "legASymbol": "ETH",
            "legBSymbol": "ETH",
            "direction": "longAShortB",
            "directionLabel": "多A空B",
            "tradable": false,
            "blockReasons": [],
            "rankScore": 0.0,
            "rateA1hBps": 0.0,
            "rateB1hBps": 0.0,
            "grossSpread1hBps": 0.5,
            "grossAprPct": 43.8,
            "netAprPct": 0.0,
            "nextAprPct": null,
            "nextFundingTimeMs": null,
            "roundTripFeeBps": 12.0,
            "breakevenHours": null,
            "floorRateWarning": false,
            "markPx": 2000.0,
            "safeLeverage": 5.0,
            "corridorPct": 10.0,
            "closeCorridorPct": 5.0,
            "upperLiqPx": 2200.0,
            "lowerLiqPx": 1800.0,
            "targetNotionalUsd": 100.0,
            "targetQty": 0.05,
            "basisBps": 0.0,
            "depthCostBps": 0.0,
            "volume24hUsd": 1000000.0,
            "makerLegLabel": "Taker",
            "effectiveCostBps": 12.0,
            "optimalHoldHours": 0.1,
            "diffusionHorizonHours": 24.0,
            "expectedNetBps": -10.0
        }))
        .expect("deserialize RotationSignalRow");

        let opp_apr = opposite_direction_net_apr_pct(&row);
        // Over 24h diffusion horizon: -43.8 - (12.0 / 24.0) * 87.60 = -87.6%
        let expected = -43.8 - (12.0 / 24.0) * 87.60;
        assert!(
            (opp_apr - expected).abs() < 1e-6,
            "expected {expected}, got {opp_apr}"
        );
        assert!(opp_apr > -200.0, "must not explode when optimal_hold_hours is tiny");

        // Even when diffusion_horizon_hours is < 1.0, floor at 1.0 prevents explosion.
        row.diffusion_horizon_hours = 0.05;
        let bounded = opposite_direction_net_apr_pct(&row);
        let expected_floor = -43.8 - 12.0 * 87.60;
        assert!((bounded - expected_floor).abs() < 1e-6);
    }

    #[test]
    fn adl_probe_backoff_progresses_exponentially_and_caps_at_30s() {
        assert_eq!(adl_probe_backoff_ms(0), 3_000);
        assert_eq!(adl_probe_backoff_ms(1), 3_000);
        assert_eq!(adl_probe_backoff_ms(2), 6_000);
        assert_eq!(adl_probe_backoff_ms(3), 12_000);
        assert_eq!(adl_probe_backoff_ms(4), 24_000);
        assert_eq!(adl_probe_backoff_ms(5), 30_000);
        assert_eq!(adl_probe_backoff_ms(100), 30_000);
    }

    #[test]
    fn close_maker_ioc_escalation_honors_hard_deadline_and_adverse_count() {
        // Short maker_timeout_sec (20s) -> floor hard deadline of 120s (max(60, 120)).
        assert!(!should_escalate_close_to_ioc(1_000, 120_999, 20.0, 0));
        assert!(should_escalate_close_to_ioc(1_000, 121_000, 20.0, 0));
        // Long maker_timeout_sec (60s) -> 3.0 * 60s = 180s hard deadline.
        assert!(!should_escalate_close_to_ioc(1_000, 180_999, 60.0, 2));
        assert!(should_escalate_close_to_ioc(1_000, 181_000, 60.0, 2));
        // Adverse count >= 4 escalates immediately regardless of elapsed time.
        assert!(!should_escalate_close_to_ioc(1_000, 1_500, 60.0, 3));
        assert!(should_escalate_close_to_ioc(1_000, 1_500, 60.0, 4));

        // Reset clears all close-maker fields.
        let mut slot = RotationSlot {
            close_maker_adverse_count: 3,
            close_maker_started_ms: Some(1_000),
            ..RotationSlot::default()
        };
        reset_close_maker_state(&mut slot);
        assert_eq!(slot.close_maker_adverse_count, 0);
        assert_eq!(slot.close_maker_started_ms, None);
    }

    #[test]
    fn locked_leverage_corridor_honors_custom_buffer_fraction() {
        let spec_a = LegMarginSpec {
            max_leverage: 20.0,
            maintenance_margin_fraction: Some(0.025),
            is_long: true,
        };
        let spec_b = LegMarginSpec {
            max_leverage: 20.0,
            maintenance_margin_fraction: Some(0.025),
            is_long: false,
        };
        let params = RotationParams::default();
        let default_buf = crate::strategy::rotation::corridor::OPEN_FEE_SLIPPAGE_BUFFER;
        let custom_buf = 0.005;

        let plan_default = build_corridor_with_locked_leverage_and_buffer(
            100.0,
            Some(3.0),
            spec_a,
            spec_b,
            &params,
            default_buf,
        )
        .expect("default plan");
        let plan_custom = build_corridor_with_locked_leverage_and_buffer(
            100.0,
            Some(3.0),
            spec_a,
            spec_b,
            &params,
            custom_buf,
        )
        .expect("custom plan");

        let expected_custom =
            cross_corridor_fraction_with_buffer(3.0, spec_a, spec_b, custom_buf);
        assert!((plan_custom.corridor_fraction - expected_custom).abs() < 1e-12);
        assert!(
            plan_custom.corridor_fraction < plan_default.corridor_fraction,
            "larger buffer_fraction ({custom_buf}) must tighten corridor vs default ({default_buf})"
        );
    }

    #[test]
    fn is_deterministic_protect_rejection_excludes_post_only_crossed() {
        assert!(!is_deterministic_protect_rejection(
            "Post only order would have immediately matched"
        ));
        assert!(!is_deterministic_protect_rejection("ALO rejected"));
        assert!(is_deterministic_protect_rejection(
            "insufficient margin for order"
        ));
        assert!(is_deterministic_protect_rejection(
            "order value below minimum notional"
        ));
    }

    #[test]
    fn resolve_rotation_close_total_fee_falls_back_when_orphan_rollback_present() {
        use crate::core::types::{OrderInfo, OrderStatus, TradeInfo};
        use crate::store::orders::OrderStore;

        let orders = OrderStore::new();
        let origin = "strategy:rot-orphan";
        orders.apply_query(&OrderInfo {
            account_id: "acc-1".to_string(),
            exchange_id: "hyperliquid".to_string(),
            client_order_id: "close-1".to_string(),
            order_id: "oid-close-1".to_string(),
            symbol: "ETH".to_string(),
            side: "sell".to_string(),
            order_type: "market".to_string(),
            price: Some(2000.0),
            quantity: 2.0,
            filled_quantity: 2.0,
            remaining_quantity: 0.0,
            average_fill_price: Some(2000.0),
            status: OrderStatus::Filled,
            reduce_only: true,
            created_at: 1_000,
            updated_at: 2_000,
            origin: origin.to_string(),
            error: None,
            trigger_px: None,
            tpsl: None,
            is_position_tpsl: false,
        });
        orders.append_fills(
            "close-1",
            vec![
                TradeInfo {
                    trade_id: "f1".to_string(),
                    order_id: "oid-close-1".to_string(),
                    client_order_id: "close-1".to_string(),
                    account_id: "acc-1".to_string(),
                    exchange_id: "hyperliquid".to_string(),
                    symbol: "ETH".to_string(),
                    side: "sell".to_string(),
                    price: 2000.0,
                    quantity: 1.0,
                    fee: Some(3.0),
                    fee_currency: Some("USDC".to_string()),
                    timestamp: 1_500,
                },
                TradeInfo {
                    trade_id: "f2".to_string(),
                    order_id: "oid-close-1".to_string(),
                    client_order_id: "close-1".to_string(),
                    account_id: "acc-1".to_string(),
                    exchange_id: "hyperliquid".to_string(),
                    symbol: "ETH".to_string(),
                    side: "sell".to_string(),
                    price: 2000.0,
                    quantity: 1.0,
                    fee: Some(3.0),
                    fee_currency: Some("USDC".to_string()),
                    timestamp: 1_600,
                },
            ],
        );

        let close_cloids = vec!["close-1".to_string()];
        // Without orphan rollback or prior tranches: entry (2.0) + real exit (6.0) = 8.0.
        let normal = resolve_rotation_close_total_fee(RotationCloseFeeInput {
            orders: &orders,
            origin,
            close_cloids: &close_cloids,
            recorded_entry_fee: Some(2.0),
            prev_opened_at: Some(1_000),
            now: 2_000,
            est_total_fee: 4.0,
            has_orphan_rollback: false,
            has_closed_tranches: false,
        });
        assert!((normal - 8.0).abs() < 1e-9, "expected 8.0, got {normal}");

        // With orphan rollback: must fall back to est_total_fee (4.0) to avoid double-counting.
        let rolled = resolve_rotation_close_total_fee(RotationCloseFeeInput {
            orders: &orders,
            origin,
            close_cloids: &close_cloids,
            recorded_entry_fee: Some(2.0),
            prev_opened_at: Some(1_000),
            now: 2_000,
            est_total_fee: 4.0,
            has_orphan_rollback: true,
            has_closed_tranches: false,
        });
        assert!((rolled - 4.0).abs() < 1e-9, "expected 4.0, got {rolled}");

        // A1-1: With prior closed tranches (e.g. :reconcile / partial manual close),
        // must keep est_total_fee (which includes closed_tranche_fee_usd) instead of
        // overwriting with entry_fee + final close_cloids only.
        let with_tranches = resolve_rotation_close_total_fee(RotationCloseFeeInput {
            orders: &orders,
            origin,
            close_cloids: &close_cloids,
            recorded_entry_fee: Some(2.0),
            prev_opened_at: Some(1_000),
            now: 2_000,
            est_total_fee: 11.5,
            has_orphan_rollback: false,
            has_closed_tranches: true,
        });
        assert!(
            (with_tranches - 11.5).abs() < 1e-9,
            "expected 11.5 preserving prior tranche fees, got {with_tranches}"
        );
    }

    #[test]
    fn opening_cancel_wait_timer_survives_transient_auth_legs_none() {
        let mut started: Option<i64> = None;
        let cap = 120_000i64;

        // t=10_000: authoritative legs present, cancel failed -> starts timer at 10_000.
        assert_eq!(
            update_opening_cancel_wait(&mut started, &OpeningRecoveryDecision::Wait, true, false, 10_000, cap),
            None
        );
        assert_eq!(started, Some(10_000));

        // t=70_000: transient REST outage (auth_legs_present=false) -> must NOT clear started!
        assert_eq!(
            update_opening_cancel_wait(&mut started, &OpeningRecoveryDecision::Wait, false, false, 70_000, cap),
            None
        );
        assert_eq!(started, Some(10_000));

        // t=130_000: authoritative legs return, elapsed=120_000 >= cap -> triggers timeout!
        assert_eq!(
            update_opening_cancel_wait(&mut started, &OpeningRecoveryDecision::Wait, true, false, 130_000, cap),
            Some(120_000)
        );

        // Once cancels succeed or decision leaves Wait -> resets timer cleanly.
        assert_eq!(
            update_opening_cancel_wait(&mut started, &OpeningRecoveryDecision::Wait, true, true, 131_000, cap),
            None
        );
        assert_eq!(started, None);
    }

    #[test]
    fn fee_drift_warning_accounts_for_two_way_round_trip_notional() {
        // 1-leg notional = $1,000, HL (4.5 bps) + Arcus (5.0 bps) => 1-way = 9.5 bps ($0.95),
        // full round-trip dual-taker (4 legs) = 19.0 bps ($1.90).
        let expected = expected_round_trip_dual_taker_fee_usd(1_000.0, 0.00045, 0.00050);
        assert!((expected - 1.90).abs() < 1e-9);
        assert!(
            !is_fee_drift_exceeded(1.90, expected),
            "normal dual-taker round-trip fee must not trigger false-positive fee drift"
        );
        assert!(
            is_fee_drift_exceeded(expected * 1.40 + 0.10, expected),
            "materially higher actual fee must still trigger fee drift warning"
        );
    }
}
