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
mod close;
mod holding;
mod open;
mod protect_sync;

#[allow(unused_imports)]
use close::*;
#[allow(unused_imports)]
pub(crate) use holding::{opposite_direction_net_apr_pct, reconcile_real_funding_payments_with_sync};
#[allow(unused_imports)]
use holding::*;
#[allow(unused_imports)]
use open::*;
#[allow(unused_imports)]
use protect_sync::*;

/// Shared context passed from `tick_rotation_strategy` into phase handlers.
pub(super) struct TickCtx<'a> {
    pub(super) deps: &'a RunnerDeps,
    pub(super) cache: &'a RotationRuntimeCache,
    pub(super) inst: &'a StrategyInstance,
    pub(super) master_on: bool,
    pub(super) params: &'a RotationParams,
    pub(super) ts: i64,
    pub(super) taker_a: f64,
    pub(super) maker_a: f64,
    pub(super) fees_a: Option<(f64, f64)>,
    pub(super) fees_b: Option<(f64, f64)>,
    pub(super) taker_b: f64,
    pub(super) maker_b: f64,
    pub(super) state: RotationState,
}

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
            let ctx = TickCtx {
                deps,
                cache,
                inst,
                master_on,
                params: &params,
                ts,
                taker_a,
                maker_a,
                fees_a,
                fees_b,
                taker_b,
                maker_b,
                state,
            };
            open::tick_idle(ctx).await;
        }
        RotationPhase::Holding => {
            let ctx = TickCtx {
                deps,
                cache,
                inst,
                master_on,
                params: &params,
                ts,
                taker_a,
                maker_a,
                fees_a,
                fees_b,
                taker_b,
                maker_b,
                state,
            };
            holding::tick_holding(ctx).await;
        }
        RotationPhase::Closing => {
            let ctx = TickCtx {
                deps,
                cache,
                inst,
                master_on,
                params: &params,
                ts,
                taker_a,
                maker_a,
                fees_a,
                fees_b,
                taker_b,
                maker_b,
                state,
            };
            close::tick_closing(ctx).await;
        }
        RotationPhase::Reconciling => {
            let ctx = TickCtx {
                deps,
                cache,
                inst,
                master_on,
                params: &params,
                ts,
                taker_a,
                maker_a,
                fees_a,
                fees_b,
                taker_b,
                maker_b,
                state,
            };
            close::tick_reconciling(ctx).await;
        }
        RotationPhase::Opening => {
            let ctx = TickCtx {
                deps,
                cache,
                inst,
                master_on,
                params: &params,
                ts,
                taker_a,
                maker_a,
                fees_a,
                fees_b,
                taker_b,
                maker_b,
                state,
            };
            open::tick_opening(ctx).await;
        }
    }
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
