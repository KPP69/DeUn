//! Independent Pull-Based Pair Arbiter & Position Lease Manager.
//!
//! Four-layer decoupled architecture:
//! 1. Strategy Layer (`spread`, `rotation`, future Strategy 3+): 100% pure,
//!    publishes only native signal snapshots without knowing about containers.
//! 2. Read-Only Adapter Layer: stateless functions translating native outputs
//!    into unified `ArbiterCandidate` structs (5 physical quantities + display).
//! 3. Pull-Based Pair Arbiter: strategy-agnostic observer ranking candidates by
//!    physical expected hourly net profit (`$/h`) with 15% anti-churn hysteresis
//!    across Tier P / A / B / C / D.
//! 4. Position Lease Manager: exclusive AB-leg position ownership lifecycle
//!    (acquire on flat, release on pre-trade abort or flat close, cold-start
//!    hydration from persisted open positions, strict dry-run isolation).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::core::types::AccountLive;
use crate::core::util::{lock_recover, now_ms};
use crate::strategy::pairs::{canonical_pair_key, StrategyPairView};
use crate::strategy::rotation::signal::RotationSignalReport;
use crate::strategy::spread::premium::{AutoPoolAnalysis, PremiumAnalysis};
use crate::strategy::StrategyInstance;

/// Minimum physical hourly-pay (`$/h`) advantage ratio required for a rival strategy to preempt
/// an idle/reserved slot (15% hysteresis band to prevent slot thrashing).
pub const ARBITER_HYSTERESIS_RATIO: f64 = 1.15;
/// Diagnostic saturation reference anchor when only 1 active strategy has Tier A candidates
/// (`K = 1`); live cross-strategy dispatch ranks strictly by physical `$/h` (`composite_score`).
pub const ARBITER_SINGLE_STRATEGY_REF_VOL: f64 = 10.0;
pub const ARBITER_SINGLE_STRATEGY_REF_PROFIT: f64 = 10.0;
/// Post-close settling cooldown before a released AB-pair lease becomes `Vacant` for a new entry.
pub const POST_CLOSE_SETTLE_DEBOUNCE_MS: u64 = 3_000;
/// Hard display-character cap for `ArbiterCandidate::trigger_summary` so table cells never overflow.
pub const TRIGGER_SUMMARY_MAX_CHARS: usize = 28;

/// Live holding-ledger snapshot for Tier `"P"` (`持仓中`) rows so the arbiter
/// renders actual held size / notional / margin / PnL instead of fresh-entry L2 estimates.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HoldingSnapshot {
    pub symbol: String,
    pub direction_label: String,
    pub qty_base: f64,
    pub notional_per_leg_usd: f64,
    pub margin_used_usd: f64,
    pub unrealized_pnl_usd: f64,
    pub held_since_ms: Option<i64>,
    pub phase: String,
}

/// Lifecycle phase of an exclusive AB-leg position lease (Plane 3 state machine).
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum LeasePhase {
    Pending,
    #[default]
    Holding,
    Closing,
    Rescuing,
    Settling,
}

/// UTF-8 safe truncation guaranteeing `chars().count() <= max_chars`.
#[inline]
pub fn truncate_trigger_summary(s: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let count = s.chars().count();
    if count <= max_chars {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// Single key-value proof/diagnostic item displayed in the unified 3-column inline card.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct ProofItem {
    pub label: String,
    pub value: String,
    /// `"neutral"` | `"up"` | `"down"` | `"warn"` | `"info"`
    pub tone: String,
}

/// Strategy-agnostic candidate pulled by the Pair Arbiter.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct ArbiterCandidate {
    pub strategy_id: String,
    pub strategy_kind: String,
    pub symbol: String,
    pub direction_label: String,
    /// `"P"` (lease holder) | `"A"` (live bidding) | `"B"` (watchlist) | `"C"` (blocked/warmup/EV<0) | `"D"` (dry-run/off)
    pub tier: String,
    pub rank: Option<usize>,
    pub actionable_now: bool,
    pub expected_net_usd: f64,
    pub required_margin_usd: f64,
    pub expected_hold_hours: Option<f64>,
    pub expected_volume_usd: f64,
    /// Capital turnover rate `expected_volume_usd / (required_margin_usd * T_eff)` in `x/h`.
    pub r_vol: Option<f64>,
    /// Capital return rate `expected_net_usd / (required_margin_usd * T_eff) * 10000` in `bp/h`.
    pub r_profit: Option<f64>,
    /// Saturated turnover score in `[0, 1]`.
    pub s_vol: f64,
    /// Saturated profit score in `[0, 1]`.
    pub s_profit: f64,
    /// Physical expected hourly pay in USD/h (Tier `"A"`), or `0.0` otherwise.
    pub composite_score: f64,
    pub trigger_summary: String,
    pub status_label: String,
    pub block_reason: Option<String>,
    pub proof_items: Vec<ProofItem>,
    pub native_tab: String,
}

/// Representative top item contributed by one active strategy into the equal-weight geometric anchor.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct StrategyLeaderSummary {
    pub strategy_kind: String,
    pub strategy_id: String,
    pub symbol: String,
    pub r_vol: f64,
    pub r_profit: f64,
    pub composite_score: f64,
}

/// Neutral cross-strategy geometric mean anchor computed across active Tier A strategies.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct PairArbiterAnchor {
    pub active_strategy_count: usize,
    pub m_vol: f64,
    pub m_profit: f64,
    pub strategy_leaders: Vec<StrategyLeaderSummary>,
}

/// Complete Pair Arbiter report rendered in the `[综合排行]` tab.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct PairArbiterReport {
    pub pair_id: String,
    pub exchange_a: String,
    pub exchange_b: String,
    pub master_enabled: bool,
    pub lease_owner_strategy_id: Option<String>,
    pub lease_owner_kind: Option<String>,
    pub lease_symbol: Option<String>,
    pub dispatch_status: String,
    pub anchor: PairArbiterAnchor,
    pub rows: Vec<ArbiterCandidate>,
    pub tier_d_rows: Vec<ArbiterCandidate>,
    #[cfg_attr(test, ts(type = "number"))]
    pub generated_at_ms: i64,
}

/// Unified payload returned by `analyze_pair_signals` powering all tabs of the Signal Data page.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct PairSignalBundle {
    #[cfg_attr(test, ts(type = "Record<string, unknown>"))]
    pub pair: StrategyPairView,
    pub arbiter: PairArbiterReport,
    pub spread_auto: Option<AutoPoolAnalysis>,
    pub spread_manual: Option<PremiumAnalysis>,
    pub spread_strategy_id: Option<String>,
    pub spread_mode: Option<String>,
    pub spread_legs_label: Option<String>,
    pub rotation_report: Option<RotationSignalReport>,
    pub rotation_strategy_id: Option<String>,
}

/// Exclusive AB-leg position lease held by at most one sub-strategy inside a pair container.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PositionLease {
    pub owner_strategy_id: String,
    pub owner_kind: String,
    pub symbol: String,
    pub acquired_at_ms: i64,
    pub phase: LeasePhase,
    pub settling_until_ms: Option<i64>,
}

/// Human-readable label for a strategy kind.
#[inline]
pub fn strategy_kind_label(kind: &str) -> &str {
    match kind {
        "spread" => "均值回归",
        "rotation" => "费率轮换",
        other => other,
    }
}

/// Finite float sanitizer: maps `NaN` and `±Inf` to `0.0`.
#[inline]
pub fn fin_or_zero(v: f64) -> f64 {
    if v.is_finite() {
        v
    } else {
        0.0
    }
}

/// Sanitize expected holding duration in hours, avoiding `NaN.clamp(...) == NaN`.
#[inline]
pub fn sanitize_hold_hours(v: f64, min_h: f64, max_h: f64, fallback_h: f64) -> f64 {
    if v.is_finite() && v > 0.0 {
        v.clamp(min_h, max_h)
    } else {
        fallback_h
    }
}

#[inline]
fn fmt_num1(v: f64) -> String {
    if !v.is_finite() {
        return "—".to_string();
    }
    let n = if v.abs() < 0.05 { 0.0 } else { v };
    format!("{n:.1}")
}

#[inline]
fn fmt_signed_num1(v: f64) -> String {
    if !v.is_finite() {
        return "—".to_string();
    }
    let n = if v.abs() < 0.05 { 0.0 } else { v };
    if n > 0.0 {
        format!("+{n:.1}")
    } else {
        format!("{n:.1}")
    }
}

#[inline]
fn fmt_rate_1h(v: f64) -> String {
    if !v.is_finite() {
        return "—".to_string();
    }
    let n = if v.abs() < 0.0005 { 0.0 } else { v };
    if n.abs() < 0.1 && n != 0.0 {
        format!("{n:.3}")
    } else {
        format!("{n:.2}")
    }
}

/// Access decision primitive for a strategy operating on an AB account pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PairAccess {
    Vacant,
    OwnedBySelf(PositionLease),
    BlockedBySibling(PositionLease),
}

/// Proof that both legs are healthy (`connected && !degraded && ts > 0`), flat on
/// the target symbol, and free of in-flight/unresolved orders for `strategy_id`.
///
/// Fields are private so callers cannot forge a proof without passing through
/// `verify_confirmed_flat`.
#[derive(Debug, Clone)]
pub struct ConfirmedFlatProof {
    acc_a: String,
    acc_b: String,
    strategy_id: String,
}

/// Input parameters for constructing a `ConfirmedFlatProof`.
pub struct FlatCheckInput<'a> {
    pub acc_a: &'a str,
    pub acc_b: &'a str,
    pub strategy_id: &'a str,
    pub sym_a: &'a str,
    pub sym_b: &'a str,
    pub live_a: Option<&'a AccountLive>,
    pub live_b: Option<&'a AccountLive>,
    pub step_a: f64,
    pub step_b: f64,
    pub has_inflight_order: bool,
    pub has_unresolved_for_origin: bool,
}

fn leg_is_healthy_and_flat(live: Option<&AccountLive>, sym: &str, step: f64) -> bool {
    let Some(snap) = live else {
        return false;
    };
    if snap.status != "connected" || snap.degraded || snap.ts <= 0 {
        return false;
    }
    let tol = if step.is_finite() && step > 0.0 {
        step.max(1e-9)
    } else {
        1e-9
    };
    let sym_base = crate::core::symbol::normalize_base_symbol(sym);
    for pos in &snap.positions {
        if !sym.is_empty() {
            let exact = pos.symbol.eq_ignore_ascii_case(sym);
            let base_match = !sym_base.is_empty()
                && crate::core::symbol::normalize_base_symbol(&pos.symbol) == sym_base;
            if !exact && !base_match {
                continue;
            }
        }
        if !pos.qty.is_finite() || pos.qty.abs() >= tol {
            return false;
        }
    }
    true
}

/// Construct a `ConfirmedFlatProof` iff both legs are confirmed healthy, flat,
/// and free of in-flight or unresolved orders. Any unknown/degraded/NaN state
/// fails closed and returns `None`.
pub fn verify_confirmed_flat(input: FlatCheckInput<'_>) -> Option<ConfirmedFlatProof> {
    if input.has_inflight_order || input.has_unresolved_for_origin {
        return None;
    }
    if !leg_is_healthy_and_flat(input.live_a, input.sym_a, input.step_a) {
        return None;
    }
    if !leg_is_healthy_and_flat(input.live_b, input.sym_b, input.step_b) {
        return None;
    }
    Some(ConfirmedFlatProof {
        acc_a: input.acc_a.to_string(),
        acc_b: input.acc_b.to_string(),
        strategy_id: input.strategy_id.to_string(),
    })
}

/// Two-phase RAII guard for acquiring an exclusive AB-leg position lease.
///
/// - If a new lease was acquired (`!was_existing_owner`) and `.commit()` is never
///   called (e.g. pre-trade abort, margin reservation failure, zero-fill IOC),
///   `Drop` automatically releases the lease.
/// - If `strategy_id` already held the lease (`was_existing_owner == true`),
///   `Drop` preserves the existing holding lease.
#[derive(Debug)]
pub struct PendingLeaseGuard<'a> {
    mgr: &'a PairLeaseManager,
    key: String,
    strategy_id: String,
    committed: bool,
    was_existing_owner: bool,
}

impl PendingLeaseGuard<'_> {
    pub fn commit(&mut self) {
        self.committed = true;
        self.mgr.promote_to_holding_by_key(&self.key, &self.strategy_id);
    }

    pub fn is_committed(&self) -> bool {
        self.committed
    }
}

impl Drop for PendingLeaseGuard<'_> {
    fn drop(&mut self) {
        if !self.committed && !self.was_existing_owner {
            self.mgr
                .release_by_key_and_owner(&self.key, &self.strategy_id);
        }
    }
}

/// Freshness TTL (ms) for a strategy's published top Tier-A bid on an AB pair.
pub const LEASE_BID_TTL_MS: i64 = 3_000;
/// Maximum priority yield window (ms) during which a lower-scoring strategy yields
/// a vacant AB-pair lease to a higher-scoring sibling before acquiring normally (deadlock-free).
pub const LEASE_BID_YIELD_WINDOW_MS: i64 = 1_500;

/// Lightweight cross-strategy intent bid published to `PairLeaseManager` (zero strategy coupling).
#[derive(Clone, Debug, PartialEq)]
pub struct LeaseBid {
    pub strategy_id: String,
    pub kind: String,
    pub symbol: String,
    pub score: f64,
    pub vol_usd_per_h: f64,
    pub pair_margin_usd: f64,
    pub actionable_now: bool,
    pub updated_at_ms: i64,
}

/// Thread-safe in-memory Position Lease manager keyed by `canonical_pair_key(acc_a, acc_b)`.
/// Minimum continuous dominance duration (ms) before a rival strategy can request breakeven preemption (`12s`).
pub const ARBITER_PREEMPT_DOMINANCE_MS: i64 = 12_000;
/// Minimum cooldown (ms) between cross-strategy preemptions on the same AB pair (`180s`).
pub const ARBITER_PREEMPT_COOLDOWN_MS: i64 = 180_000;

#[derive(Debug, Default)]
pub struct PairLeaseManager {
    leases: Mutex<HashMap<String, PositionLease>>,
    bids: Mutex<HashMap<String, HashMap<String, LeaseBid>>>,
    preempt_since_ms: Mutex<HashMap<String, (String, i64)>>,
    last_preempt_ms: Mutex<HashMap<String, i64>>,
    /// Tracks when a Vacant pair first yielded to a higher-scoring rival `(rival_strategy_id, started_ms)`
    /// so `LEASE_BID_YIELD_WINDOW_MS` starts from actual Vacant yield rather than bid first-seen time.
    yield_started_ms: Mutex<HashMap<String, (String, i64)>>,
}

/// Request payload for acquiring an exclusive AB-leg position lease.
#[derive(Debug, Clone, Copy)]
pub struct LeaseAcquireRequest<'a> {
    pub acc_a: &'a str,
    pub acc_b: &'a str,
    pub strategy_id: &'a str,
    pub kind: &'a str,
    pub symbol: &'a str,
    pub master_enabled: bool,
    pub record_only: bool,
}

/// Borrowed input payload for publishing a strategy's top Tier-A lease bid.
#[derive(Clone, Copy, Debug)]
pub struct LeaseBidInput<'a> {
    pub strategy_id: &'a str,
    pub kind: &'a str,
    pub symbol: &'a str,
    pub score: f64,
    pub vol_usd_per_h: f64,
    pub pair_margin_usd: f64,
    pub actionable_now: bool,
}

/// Partition-scoped profit cutoff: a candidate within `[cutoff, p_max]` is in the
/// top profit band (indistinguishable profit -> turnover breaks ties).
/// `delta_noise = max(0.01, pair_margin_ref * 1e-6)` (~0.88% APR on pair margin).
/// Invariant: whenever `p_max > 0.0`, cutoff is strictly `> 0.0` so zero-profit
/// candidates never preempt positive-profit candidates via Tier 2 turnover.
#[inline]
pub fn arbiter_profit_cutoff(p_max: f64, pair_margin_ref: f64) -> f64 {
    if !p_max.is_finite() || p_max <= 0.0 {
        return 0.0;
    }
    let margin_ref = if pair_margin_ref.is_finite() {
        pair_margin_ref.max(0.0)
    } else {
        0.0
    };
    let delta_noise = (margin_ref * 1e-6).max(0.01);
    let pct_cut = p_max / ARBITER_HYSTERESIS_RATIO;
    if p_max > delta_noise {
        pct_cut.min(p_max - delta_noise).max(1e-9)
    } else {
        pct_cut.max(1e-9)
    }
}

/// Strict total order for Tier A candidates within a fixed `actionable_now` partition.
/// Priority hierarchy:
/// 1. `actionable_now` first
/// 2. Tier 1: top profit band (`composite_score >= cutoff`) beats strictly lower profit
/// 3. Tier 2: within top profit band, higher hourly turnover (`vol_usd_per_h`) wins
/// 4. Deterministic tie-breakers (`composite_score`, `r_profit`, `r_vol`, `symbol`) using `.total_cmp()`.
pub fn cmp_tier_a_total(
    a: &ArbiterCandidate,
    b: &ArbiterCandidate,
    cutoff_actionable: f64,
    cutoff_waiting: f64,
) -> std::cmp::Ordering {
    let ord_act = b.actionable_now.cmp(&a.actionable_now);
    if ord_act != std::cmp::Ordering::Equal {
        return ord_act;
    }
    let cutoff = if a.actionable_now {
        cutoff_actionable
    } else {
        cutoff_waiting
    };
    let a_in_band = cutoff <= 0.0 || a.composite_score >= cutoff;
    let b_in_band = cutoff <= 0.0 || b.composite_score >= cutoff;
    let ord_band = b_in_band.cmp(&a_in_band);
    if ord_band != std::cmp::Ordering::Equal {
        return ord_band;
    }
    let vol_per_h = |c: &ArbiterCandidate| -> f64 {
        c.expected_hold_hours
            .filter(|&h| h.is_finite() && h > 0.0)
            .map(|h| fin_or_zero(c.expected_volume_usd / h).max(0.0))
            .unwrap_or(0.0)
    };
    if a_in_band {
        vol_per_h(b)
            .total_cmp(&vol_per_h(a))
            .then_with(|| b.composite_score.total_cmp(&a.composite_score))
            .then_with(|| b.r_profit.unwrap_or(0.0).total_cmp(&a.r_profit.unwrap_or(0.0)))
            .then_with(|| b.r_vol.unwrap_or(0.0).total_cmp(&a.r_vol.unwrap_or(0.0)))
            .then_with(|| a.symbol.cmp(&b.symbol))
    } else {
        b.composite_score
            .total_cmp(&a.composite_score)
            .then_with(|| vol_per_h(b).total_cmp(&vol_per_h(a)))
            .then_with(|| b.r_profit.unwrap_or(0.0).total_cmp(&a.r_profit.unwrap_or(0.0)))
            .then_with(|| b.r_vol.unwrap_or(0.0).total_cmp(&a.r_vol.unwrap_or(0.0)))
            .then_with(|| a.symbol.cmp(&b.symbol))
    }
}

impl PairLeaseManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Publish or refresh a strategy's top Tier-A bid for an AB pair at `now`.
    pub fn update_top_bid_at(
        &self,
        acc_a: &str,
        acc_b: &str,
        bid: LeaseBidInput<'_>,
        now: i64,
    ) {
        let key = canonical_pair_key(acc_a, acc_b);
        let mut all = lock_recover(&self.bids);
        let vol_clean = if bid.vol_usd_per_h.is_finite() {
            bid.vol_usd_per_h.max(0.0)
        } else {
            0.0
        };
        let margin_clean = if bid.pair_margin_usd.is_finite() {
            bid.pair_margin_usd.max(0.0)
        } else {
            0.0
        };
        if !bid.actionable_now
            || !bid.score.is_finite()
            || bid.score < 0.0
            || (bid.score <= 0.0 && vol_clean <= 0.0)
        {
            if let Some(pair_bids) = all.get_mut(&key) {
                pair_bids.remove(bid.strategy_id);
                if pair_bids.is_empty() {
                    all.remove(&key);
                }
            }
            drop(all);
            let mut ys = lock_recover(&self.yield_started_ms);
            if ys.get(&key).is_some_and(|(sid, _)| sid == bid.strategy_id) {
                ys.remove(&key);
            }
            return;
        }
        let pair_bids = all.entry(key).or_default();
        pair_bids.insert(
            bid.strategy_id.to_string(),
            LeaseBid {
                strategy_id: bid.strategy_id.to_string(),
                kind: bid.kind.to_string(),
                symbol: bid.symbol.to_string(),
                score: bid.score,
                vol_usd_per_h: vol_clean,
                pair_margin_usd: margin_clean,
                actionable_now: bid.actionable_now,
                updated_at_ms: now,
            },
        );
    }

    /// Publish or refresh a strategy's top Tier-A bid using the current wall clock.
    pub fn update_top_bid(&self, acc_a: &str, acc_b: &str, bid: LeaseBidInput<'_>) {
        self.update_top_bid_at(acc_a, acc_b, bid, now_ms());
    }

    /// Remove a strategy's active bid for an AB pair.
    pub fn clear_bid(&self, acc_a: &str, acc_b: &str, strategy_id: &str) {
        let key = canonical_pair_key(acc_a, acc_b);
        let mut all = lock_recover(&self.bids);
        if let Some(pair_bids) = all.get_mut(&key) {
            pair_bids.remove(strategy_id);
            if pair_bids.is_empty() {
                all.remove(&key);
            }
        }
        drop(all);
        let mut ys = lock_recover(&self.yield_started_ms);
        if ys.get(&key).is_some_and(|(sid, _)| sid == strategy_id) {
            ys.remove(&key);
        }
    }

    /// True if any active (non-expired) lease involves `account_id` on either leg.
    pub fn has_lease_for_account(&self, account_id: &str) -> bool {
        let now = now_ms();
        let map = lock_recover(&self.leases);
        map.iter().any(|(k, l)| {
            !Self::is_settling_expired(l, now)
                && k.split_once('|')
                    .is_some_and(|(a, b)| a == account_id || b == account_id)
        })
    }

    /// Find the canonical pair key and lease currently owned by `strategy_id`, if any.
    pub fn find_lease_for_strategy(&self, strategy_id: &str) -> Option<(String, PositionLease)> {
        let now = now_ms();
        let map = lock_recover(&self.leases);
        map.iter()
            .find(|(_, l)| !Self::is_settling_expired(l, now) && l.owner_strategy_id == strategy_id)
            .map(|(k, l)| (k.clone(), l.clone()))
    }

    #[inline]
    fn is_settling_expired(lease: &PositionLease, now: i64) -> bool {
        lease.phase == LeasePhase::Settling
            && lease.settling_until_ms.is_some_and(|until| now >= until)
    }

    pub fn get(&self, acc_a: &str, acc_b: &str) -> Option<PositionLease> {
        let key = canonical_pair_key(acc_a, acc_b);
        lock_recover(&self.leases).get(&key).cloned()
    }

    /// Check whether a sibling strategy holds a fresh, actionable Tier-A bid that
    /// strictly dominates `holder_hourly_usd` (by `ARBITER_HYSTERESIS_RATIO` + noise floor)
    /// continuously for at least `ARBITER_PREEMPT_DOMINANCE_MS` outside the 180s pair cooldown.
    pub fn check_preempt_offer_at(
        &self,
        acc_a: &str,
        acc_b: &str,
        holder_strategy_id: &str,
        holder_hourly_usd: f64,
        now: i64,
    ) -> Option<(String, String, f64)> {
        let key = canonical_pair_key(acc_a, acc_b);
        if lock_recover(&self.last_preempt_ms)
            .get(&key)
            .is_some_and(|&t| now.saturating_sub(t) < ARBITER_PREEMPT_COOLDOWN_MS)
        {
            return None;
        }
        let holder_base = if holder_hourly_usd.is_finite() {
            holder_hourly_usd.max(0.0)
        } else {
            0.0
        };
        let threshold = (holder_base * ARBITER_HYSTERESIS_RATIO).max(holder_base + 0.005);
        let best_rival = {
            let bids = lock_recover(&self.bids);
            bids.get(&key).and_then(|pair_bids| {
                pair_bids
                    .values()
                    .filter(|b| {
                        b.strategy_id != holder_strategy_id
                            && b.actionable_now
                            && now.saturating_sub(b.updated_at_ms) <= LEASE_BID_TTL_MS
                            && b.score.is_finite()
                            && b.score >= threshold
                    })
                    .max_by(|a, b| a.score.total_cmp(&b.score))
                    .cloned()
            })
        };
        let mut since_map = lock_recover(&self.preempt_since_ms);
        let Some(rival) = best_rival else {
            since_map.remove(&key);
            return None;
        };
        let first_ts = match since_map.get(&key) {
            Some((prev_id, ts)) if prev_id == &rival.strategy_id => *ts,
            _ => {
                since_map.insert(key.clone(), (rival.strategy_id.clone(), now));
                now
            }
        };
        if now.saturating_sub(first_ts) >= ARBITER_PREEMPT_DOMINANCE_MS {
            Some((rival.strategy_id, rival.symbol, rival.score))
        } else {
            None
        }
    }

    /// Record completion of a cross-strategy breakeven preemption to enforce the 180s cooldown.
    pub fn note_preempt_completed_at(&self, acc_a: &str, acc_b: &str, now: i64) {
        let key = canonical_pair_key(acc_a, acc_b);
        lock_recover(&self.preempt_since_ms).remove(&key);
        lock_recover(&self.last_preempt_ms).insert(key, now);
    }

    /// Snapshot all currently active `(pair_key, PositionLease)` entries.
    pub fn all_leases(&self) -> Vec<(String, PositionLease)> {
        lock_recover(&self.leases)
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    /// Map each account id involved in an active lease to its leased normalized base symbol(s).
    pub fn active_symbols_by_account(&self) -> HashMap<String, Vec<String>> {
        let map = lock_recover(&self.leases);
        let mut out: HashMap<String, Vec<String>> = HashMap::new();
        for (key, lease) in map.iter() {
            if lease.symbol.trim().is_empty() || lease.phase == LeasePhase::Settling {
                continue;
            }
            let sym = crate::core::symbol::normalize_base_symbol(&lease.symbol);
            if sym.is_empty() {
                continue;
            }
            if let Some((a, b)) = key.split_once('|') {
                for acc in [a, b] {
                    let entry = out.entry(acc.to_string()).or_default();
                    if !entry.contains(&sym) {
                        entry.push(sym.clone());
                    }
                }
            }
        }
        out
    }

    /// Single-source access check for a strategy on `(acc_a, acc_b)` at a given timestamp.
    /// Expired `Settling` leases are treated as `PairAccess::Vacant`.
    pub fn check_access_at(
        &self,
        acc_a: &str,
        acc_b: &str,
        strategy_id: &str,
        now: i64,
    ) -> PairAccess {
        let key = canonical_pair_key(acc_a, acc_b);
        let map = lock_recover(&self.leases);
        match map.get(&key) {
            None => PairAccess::Vacant,
            Some(lease) if Self::is_settling_expired(lease, now) => PairAccess::Vacant,
            Some(lease) if lease.phase == LeasePhase::Settling => {
                PairAccess::BlockedBySibling(lease.clone())
            }
            Some(lease) if lease.owner_strategy_id == strategy_id => {
                PairAccess::OwnedBySelf(lease.clone())
            }
            Some(lease) => PairAccess::BlockedBySibling(lease.clone()),
        }
    }

    /// Single-source access check for a strategy on `(acc_a, acc_b)`.
    pub fn check_access(&self, acc_a: &str, acc_b: &str, strategy_id: &str) -> PairAccess {
        self.check_access_at(acc_a, acc_b, strategy_id, now_ms())
    }

    /// True iff `(acc_a, acc_b)` has no active lease or is already owned by `strategy_id`.
    pub fn is_vacant_or_owned_by(&self, acc_a: &str, acc_b: &str, strategy_id: &str) -> bool {
        !matches!(
            self.check_access(acc_a, acc_b, strategy_id),
            PairAccess::BlockedBySibling(_)
        )
    }

    /// Hydrate a lease on cold start or when an existing persisted holding is detected.
    /// Does not overwrite an existing non-expired lease held by a different strategy.
    pub fn hydrate_if_vacant(
        &self,
        acc_a: &str,
        acc_b: &str,
        strategy_id: &str,
        kind: &str,
        symbol: &str,
    ) -> bool {
        let now = now_ms();
        let key = canonical_pair_key(acc_a, acc_b);
        let mut map = lock_recover(&self.leases);
        if map
            .get(&key)
            .is_some_and(|l| Self::is_settling_expired(l, now))
        {
            map.remove(&key);
        }
        let lease = map.entry(key).or_insert_with(|| PositionLease {
            owner_strategy_id: strategy_id.to_string(),
            owner_kind: kind.to_string(),
            symbol: symbol.to_string(),
            acquired_at_ms: now,
            phase: LeasePhase::Holding,
            settling_until_ms: None,
        });
        lease.owner_strategy_id == strategy_id
    }

    fn promote_to_holding_by_key(&self, key: &str, strategy_id: &str) -> bool {
        let mut map = lock_recover(&self.leases);
        if let Some(lease) = map.get_mut(key) {
            if lease.owner_strategy_id == strategy_id && lease.phase == LeasePhase::Pending {
                lease.phase = LeasePhase::Holding;
                lease.settling_until_ms = None;
                return true;
            }
        }
        false
    }

    /// Transition an owned `Pending` lease into `Holding`.
    pub fn promote_to_holding(&self, acc_a: &str, acc_b: &str, strategy_id: &str) -> bool {
        let key = canonical_pair_key(acc_a, acc_b);
        self.promote_to_holding_by_key(&key, strategy_id)
    }

    /// Transition an owned lease's lifecycle phase (e.g. `Holding -> Closing` or `Rescuing`).
    /// For `Settling`, use `begin_settling` or `release_to_settling_if_confirmed_flat`.
    pub fn set_phase(
        &self,
        acc_a: &str,
        acc_b: &str,
        strategy_id: &str,
        phase: LeasePhase,
    ) -> bool {
        if phase == LeasePhase::Settling {
            return self.begin_settling(acc_a, acc_b, strategy_id, now_ms());
        }
        let key = canonical_pair_key(acc_a, acc_b);
        let mut map = lock_recover(&self.leases);
        if let Some(lease) = map.get_mut(&key) {
            if lease.owner_strategy_id == strategy_id {
                lease.phase = phase;
                lease.settling_until_ms = None;
                return true;
            }
        }
        false
    }

    /// Transition an owned lease into `LeasePhase::Settling` with a `POST_CLOSE_SETTLE_DEBOUNCE_MS`
    /// (3-second) cooldown before the pair becomes `Vacant` for a new lease.
    pub fn begin_settling(
        &self,
        acc_a: &str,
        acc_b: &str,
        strategy_id: &str,
        now: i64,
    ) -> bool {
        let key = canonical_pair_key(acc_a, acc_b);
        let mut map = lock_recover(&self.leases);
        if let Some(lease) = map.get(&key) {
            if lease.owner_strategy_id != strategy_id {
                return false;
            }
            if lease.phase == LeasePhase::Settling {
                if Self::is_settling_expired(lease, now) {
                    map.remove(&key);
                }
                return false;
            }
        } else {
            return false;
        }
        if let Some(lease) = map.get_mut(&key) {
            lease.phase = LeasePhase::Settling;
            lease.settling_until_ms =
                Some(now.saturating_add(POST_CLOSE_SETTLE_DEBOUNCE_MS as i64));
            return true;
        }
        false
    }

    /// Acquire (or re-enter) an exclusive AB-leg position lease with automatic RAII rollback,
    /// evaluated at an explicit timestamp (so tests can verify the 3s `Settling` cooldown deterministically).
    pub fn try_acquire_pending_at<'a>(
        &'a self,
        req: LeaseAcquireRequest<'_>,
        now: i64,
    ) -> Result<PendingLeaseGuard<'a>, String> {
        if req.record_only {
            return Err("演练模式不申请持仓租约".to_string());
        }
        if !req.master_enabled {
            return Err("策略组总闸已关闭，暂停新开仓".to_string());
        }
        let key = canonical_pair_key(req.acc_a, req.acc_b);
        let mut map = lock_recover(&self.leases);
        if map
            .get(&key)
            .is_some_and(|l| Self::is_settling_expired(l, now))
        {
            map.remove(&key);
        }
        let req_a = req.acc_a.trim();
        let req_b = req.acc_b.trim();
        let req_sym_base = crate::core::symbol::normalize_base_symbol(req.symbol);
        if !req_sym_base.is_empty() {
            for (other_key, other_lease) in map.iter() {
                if other_key == &key || Self::is_settling_expired(other_lease, now) {
                    continue;
                }
                if other_lease.owner_strategy_id == req.strategy_id {
                    continue;
                }
                let shares_account = other_key
                    .split_once('|')
                    .is_some_and(|(oa, ob)| {
                        (!req_a.is_empty() && (oa == req_a || ob == req_a))
                            || (!req_b.is_empty() && (oa == req_b || ob == req_b))
                    });
                let other_base = crate::core::symbol::normalize_base_symbol(&other_lease.symbol);
                if shares_account && !other_base.is_empty() && other_base == req_sym_base {
                    let owner_label = strategy_kind_label(&other_lease.owner_kind);
                    return Err(format!(
                        "同账号同币种互斥：{owner_label} 已在关联组合持有 {}，禁止重复开仓",
                        other_lease.symbol
                    ));
                }
            }
        }
        if let Some(existing) = map.get_mut(&key) {
            if existing.phase == LeasePhase::Settling {
                let rem_ms = existing
                    .settling_until_ms
                    .unwrap_or(now)
                    .saturating_sub(now);
                return Err(format!(
                    "平仓结算冷却中（剩余 {:.1}s）",
                    (rem_ms.max(0) as f64) / 1000.0
                ));
            }
            if existing.owner_strategy_id == req.strategy_id {
                if !req.symbol.is_empty() {
                    existing.symbol = req.symbol.to_string();
                }
                return Ok(PendingLeaseGuard {
                    mgr: self,
                    key,
                    strategy_id: req.strategy_id.to_string(),
                    committed: false,
                    was_existing_owner: true,
                });
            }
            let owner_label = strategy_kind_label(&existing.owner_kind);
            return Err(format!(
                "锁仓暂停：{owner_label} 持仓 {} 中",
                existing.symbol
            ));
        }
        // Arbiter-aware priority yield: when vacant, yield briefly (up to LEASE_BID_YIELD_WINDOW_MS)
        // if a sibling strategy in the same AB pair holds a fresh, strictly higher-scoring Tier-A bid.
        {
            let mut all_bids = lock_recover(&self.bids);
            if let Some(pair_bids) = all_bids.get_mut(&key) {
                pair_bids.retain(|_, b| now.saturating_sub(b.updated_at_ms) <= LEASE_BID_TTL_MS);
                let my_bid = pair_bids
                    .get(req.strategy_id)
                    .filter(|b| b.actionable_now && b.score.is_finite());
                let my_score = my_bid.map(|b| b.score).unwrap_or(0.0);
                let my_vol = my_bid.map(|b| b.vol_usd_per_h).unwrap_or(0.0);
                let p_max = pair_bids
                    .values()
                    .filter(|b| b.actionable_now && b.score.is_finite())
                    .map(|b| b.score)
                    .fold(0.0_f64, f64::max);
                let pair_margin_ref = pair_bids
                    .values()
                    .filter(|b| b.actionable_now && b.pair_margin_usd.is_finite())
                    .map(|b| b.pair_margin_usd)
                    .fold(0.0_f64, f64::max);
                let cutoff = arbiter_profit_cutoff(p_max, pair_margin_ref);
                let my_in_band = my_bid.is_some() && (cutoff <= 0.0 || my_score >= cutoff);
                if let Some(rival) = pair_bids
                    .values()
                    .filter(|b| {
                        if b.strategy_id == req.strategy_id
                            || !b.actionable_now
                            || !b.score.is_finite()
                        {
                            return false;
                        }
                        let rival_in_band = cutoff <= 0.0 || b.score >= cutoff;
                        if rival_in_band && !my_in_band {
                            // Tier 1: rival is in top profit band while we are strictly below cutoff
                            // (which already embeds the 15% + delta_noise margin), or we have no bid.
                            (cutoff > 0.0 && b.score >= cutoff)
                                || (my_bid.is_none() && (b.score > 0.0 || b.vol_usd_per_h > 0.0))
                        } else if rival_in_band && my_in_band {
                            // Tier 2: similar profit -> higher hourly turnover wins (with 15% hysteresis).
                            b.vol_usd_per_h > my_vol * ARBITER_HYSTERESIS_RATIO + 1e-6
                        } else {
                            false
                        }
                    })
                    .max_by(|a, b| {
                        // Match `cmp_tier_a_total`: among in-band rivals, higher hourly turnover wins first,
                        // then higher hourly net profit.
                        a.vol_usd_per_h
                            .total_cmp(&b.vol_usd_per_h)
                            .then_with(|| a.score.total_cmp(&b.score))
                    })
                {
                    let mut ys = lock_recover(&self.yield_started_ms);
                    let yield_elapsed = match ys.get(&key) {
                        Some((sid, started)) if sid == &rival.strategy_id => {
                            now.saturating_sub(*started)
                        }
                        _ => {
                            ys.insert(key.clone(), (rival.strategy_id.clone(), now));
                            0
                        }
                    };
                    if yield_elapsed < LEASE_BID_YIELD_WINDOW_MS {
                        let rival_label = strategy_kind_label(&rival.kind);
                        if my_in_band {
                            return Err(format!(
                                "同档收益礼让：{rival_label} {} 成交量更高 (${:.0}/h > ${:.0}/h) 优先抢占中",
                                rival.symbol, rival.vol_usd_per_h, my_vol
                            ));
                        }
                        return Err(format!(
                            "时薪礼让：{rival_label} {} 预期时薪更高 (${:.2}/h > ${:.2}/h) 优先抢占中",
                            rival.symbol, rival.score, my_score
                        ));
                    }
                    // Anti-starvation window expired: allow fallback acquisition and clear yield state.
                    ys.remove(&key);
                }
            }
        }
        lock_recover(&self.yield_started_ms).remove(&key);
        let lease = PositionLease {
            owner_strategy_id: req.strategy_id.to_string(),
            owner_kind: req.kind.to_string(),
            symbol: req.symbol.to_string(),
            acquired_at_ms: now,
            phase: LeasePhase::Pending,
            settling_until_ms: None,
        };
        map.insert(key.clone(), lease);
        Ok(PendingLeaseGuard {
            mgr: self,
            key,
            strategy_id: req.strategy_id.to_string(),
            committed: false,
            was_existing_owner: false,
        })
    }

    /// Acquire (or re-enter) an exclusive AB-leg position lease with automatic RAII rollback.
    ///
    /// Rules:
    /// - Rejects when `master_enabled == false` or `record_only == true`.
    /// - Rejects during active 3s `Settling` post-close cooldown.
    /// - Re-entering an already-owned lease preserves it on `Drop` (`was_existing_owner = true`).
    /// - Rejects if a sibling strategy in the same AB pair holds the lease.
    /// - Newly acquired leases auto-release on `Drop` unless `.commit()` is called.
    pub fn try_acquire_pending<'a>(
        &'a self,
        req: LeaseAcquireRequest<'_>,
    ) -> Result<PendingLeaseGuard<'a>, String> {
        self.try_acquire_pending_at(req, now_ms())
    }

    fn release_by_key_and_owner(&self, key: &str, strategy_id: &str) -> bool {
        let mut map = lock_recover(&self.leases);
        if map
            .get(key)
            .is_some_and(|l| l.owner_strategy_id == strategy_id)
        {
            map.remove(key);
            true
        } else {
            false
        }
    }

    /// Release the lease iff the caller supplies a verified `ConfirmedFlatProof`.
    pub fn release_if_confirmed_flat(&self, proof: ConfirmedFlatProof) -> bool {
        let key = canonical_pair_key(&proof.acc_a, &proof.acc_b);
        self.release_by_key_and_owner(&key, &proof.strategy_id)
    }

    /// Transition the lease into `LeasePhase::Settling` (3s post-close cooldown)
    /// iff the caller supplies a verified `ConfirmedFlatProof`.
    pub fn release_to_settling_if_confirmed_flat(
        &self,
        proof: ConfirmedFlatProof,
        now: i64,
    ) -> bool {
        self.begin_settling(&proof.acc_a, &proof.acc_b, &proof.strategy_id, now)
    }

    /// Release any lease held by `strategy_id` across all pairs (used on delete / leg-change / confirmed manual close).
    #[doc(hidden)]
    pub fn release_by_strategy(&self, strategy_id: &str) -> bool {
        let mut map = lock_recover(&self.leases);
        let before = map.len();
        map.retain(|_, l| l.owner_strategy_id != strategy_id);
        map.len() < before
    }
}

/// Compute `S(x, m) = x / (x + m)` safely with zero-division guard.
#[inline]
pub fn saturation_score(x: f64, m: f64) -> f64 {
    if !x.is_finite() || !m.is_finite() || x <= 0.0 || m <= 0.0 {
        return 0.0;
    }
    x / (x + m)
}

/// Compute `(r_vol, r_profit)` from the 4 economic physical quantities.
/// - `r_vol` in `x/h` = `expected_volume_usd / (required_margin_usd * T_eff)`
/// - `r_profit` in `bp/h` = `expected_net_usd / (required_margin_usd * T_eff) * 10_000`
pub fn compute_efficiency_rates(
    expected_net_usd: f64,
    required_margin_usd: f64,
    expected_hold_hours: f64,
    expected_volume_usd: f64,
) -> (f64, f64) {
    let denom = required_margin_usd.max(1e-6) * expected_hold_hours.max(0.05);
    let r_vol = if expected_volume_usd.is_finite() && expected_volume_usd > 0.0 {
        expected_volume_usd / denom
    } else {
        0.0
    };
    let r_profit = if expected_net_usd.is_finite() {
        (expected_net_usd / denom) * 10_000.0
    } else {
        0.0
    };
    (r_vol, r_profit)
}

/// Optional live execution context passed to spread arbiter adapters (keeps parameter count <= 7).
#[derive(Clone, Copy, Debug, Default)]
pub struct SpreadAdaptOpts<'a> {
    pub holding: Option<&'a HoldingSnapshot>,
    pub live_band_touch: Option<bool>,
}

/// Layer 2 Read-Only Adapter: convert native `spread` auto-pool analysis into `ArbiterCandidate`s.
pub fn adapt_spread_auto_candidates(
    inst: &StrategyInstance,
    pool: &AutoPoolAnalysis,
    master_enabled: bool,
    lease: Option<&PositionLease>,
    leverage_lookup: impl Fn(&str) -> f64,
) -> Vec<ArbiterCandidate> {
    adapt_spread_auto_candidates_with_opts(
        inst,
        pool,
        master_enabled,
        lease,
        leverage_lookup,
        SpreadAdaptOpts::default(),
    )
}

/// Same as `adapt_spread_auto_candidates`, additionally binding a live `HoldingSnapshot`
/// for Tier `"P"` (`持仓中`) rows so actual held metrics replace fresh-entry estimates.
pub fn adapt_spread_auto_candidates_with_holding(
    inst: &StrategyInstance,
    pool: &AutoPoolAnalysis,
    master_enabled: bool,
    lease: Option<&PositionLease>,
    leverage_lookup: impl Fn(&str) -> f64,
    holding: Option<&HoldingSnapshot>,
) -> Vec<ArbiterCandidate> {
    adapt_spread_auto_candidates_with_opts(
        inst,
        pool,
        master_enabled,
        lease,
        leverage_lookup,
        SpreadAdaptOpts {
            holding,
            live_band_touch: None,
        },
    )
}

/// Same as `adapt_spread_auto_candidates_with_holding`, also accepting `live_band_touch`
/// from the live order book check so Tier `"A"` rows distinguish `触轨可开` vs `池内首选·待触轨`.
pub fn adapt_spread_auto_candidates_with_opts(
    inst: &StrategyInstance,
    pool: &AutoPoolAnalysis,
    master_enabled: bool,
    lease: Option<&PositionLease>,
    leverage_lookup: impl Fn(&str) -> f64,
    opts: SpreadAdaptOpts<'_>,
) -> Vec<ArbiterCandidate> {
    let holding = opts.holding;
    let margin_per_leg = inst.params.margin_per_leg_usd.max(1.0);
    let default_required_margin_usd = 2.0 * margin_per_leg;
    let slice_frac = inst.params.effective_order_slice_frac();
    let active_for_self = lease
        .filter(|l| l.owner_strategy_id == inst.id)
        .map(|l| l.symbol.as_str())
        .or(inst.active_symbol.as_deref());

    pool.entries
        .iter()
        .map(|e| {
            let eff_lev = if inst.params.leverage_a >= 1.0 && inst.params.leverage_b >= 1.0 {
                inst.params.leverage_a.min(inst.params.leverage_b)
            } else {
                leverage_lookup(&e.symbol).max(1.0)
            };
            let eff_lev = fin_or_zero(eff_lev).max(1.0);

            let sym_base = crate::core::symbol::normalize_base_symbol(&e.symbol);
            let is_holding_this = !inst.record_only
                && active_for_self.is_some_and(|sym| {
                    sym.eq_ignore_ascii_case(&e.symbol)
                        || crate::core::symbol::normalize_base_symbol(sym) == sym_base
                });
            let live_hold = if is_holding_this { holding } else { None };
            let leg_notional = live_hold
                .map(|h| fin_or_zero(h.notional_per_leg_usd).max(0.0))
                .filter(|&v| v > 0.0)
                .unwrap_or_else(|| fin_or_zero(margin_per_leg * eff_lev).max(0.0));
            let required_margin_usd = live_hold
                .map(|h| fin_or_zero(h.margin_used_usd).max(0.0))
                .filter(|&v| v > 0.0)
                .unwrap_or(default_required_margin_usd);
            let expected_volume_usd = if e.is_warmup && !is_holding_this {
                0.0
            } else {
                fin_or_zero(4.0 * leg_notional).max(0.0)
            };
            let upper_clean = fin_or_zero(e.upper_bps.unwrap_or(0.0));
            let lower_clean = fin_or_zero(e.lower_bps.unwrap_or(0.0));
            // Conservative 50%-reversion single-trip net bps (no max(0.0) clamping).
            let single_trip_bps = crate::strategy::spread::premium::conservative_single_trip_bps(
                upper_clean,
                lower_clean,
            );
            let has_triggers = e.min_freq_per_day.is_finite() && e.min_freq_per_day > 0.0;
            let hold_h_opt = if (e.is_warmup && !is_holding_this) || !has_triggers {
                None
            } else {
                Some(sanitize_hold_hours(
                    24.0 / e.min_freq_per_day.max(0.5),
                    0.08,
                    24.0,
                    24.0,
                ))
            };
            // Match auto_pool.rs live $/h bid when penalized expected_bps_per_day (`e.total_score`)
            // is positive; preserve signed single-trip EV for negative/unqualified bands.
            let expected_net_usd = if e.is_warmup && !is_holding_this {
                0.0
            } else if let Some(hold_h) = hold_h_opt.filter(|_| single_trip_bps > 0.0 && e.total_score.is_finite() && e.total_score > 0.0) {
                fin_or_zero((e.total_score / 10_000.0) * leg_notional / 24.0 * hold_h)
            } else {
                fin_or_zero(leg_notional * single_trip_bps / 10_000.0)
            };
            let (expected_hold_hours, r_vol, r_profit) = match hold_h_opt {
                None => (None, None, None),
                Some(hold_h) => {
                    let (rv, rp) = compute_efficiency_rates(
                        expected_net_usd,
                        required_margin_usd,
                        hold_h,
                        expected_volume_usd,
                    );
                    (Some(hold_h), Some(rv), Some(rp))
                }
            };

            let drifting = e.drifting;

            let upper_str = e.upper_bps.map(fmt_num1).unwrap_or_else(|| "—".into());
            let lower_str = e.lower_bps.map(fmt_num1).unwrap_or_else(|| "—".into());
            let mid_str = e.midline_bps.map(fmt_signed_num1).unwrap_or_else(|| "—".into());
            let gap_bps = (pool.min_upper_bps - upper_clean)
                .max(pool.min_lower_bps - lower_clean)
                .max(0.0);
            let thresh_label = if (pool.min_upper_bps - pool.min_lower_bps).abs() < 0.05 {
                format!("{} bps", fmt_num1(pool.min_upper_bps))
            } else {
                format!("{}/{} bps", fmt_num1(pool.min_upper_bps), fmt_num1(pool.min_lower_bps))
            };

            let is_pending_entry = is_holding_this
                && live_hold.is_some_and(|h| h.phase.eq_ignore_ascii_case("pending") && h.qty_base.abs() <= 1e-12);
            let (tier, status_label, block_reason) = if is_pending_entry {
                ("P".to_string(), "挂单中".to_string(), None)
            } else if is_holding_this {
                ("P".to_string(), "持仓中".to_string(), None)
            } else if inst.record_only {
                ("D".to_string(), "演练中".to_string(), Some("演练模式，不参与实盘竞标".to_string()))
            } else if !master_enabled || !inst.enabled {
                (
                    "D".to_string(),
                    if !master_enabled { "总闸关闭" } else { "策略已停" }.to_string(),
                    Some("开关未启用，不参与实盘竞标".to_string()),
                )
            } else if e.is_warmup {
                (
                    "D".to_string(),
                    "预热中".to_string(),
                    Some(format!("样本预热中（{}/30 分钟 · {} 条）", e.minutes, e.samples)),
                )
            } else if drifting {
                (
                    "C".to_string(),
                    "价差漂移".to_string(),
                    Some(format!(
                        "近 2 小时中线漂移 {} bps，暂不开仓",
                        fmt_num1(e.drift_bps)
                    )),
                )
            } else if !e.qualified {
                (
                    "C".to_string(),
                    "未达门槛".to_string(),
                    Some(format!(
                        "上轨 {upper_str} / 下轨 {lower_str} bps，未达到设定的 {thresh_label} 门槛"
                    )),
                )
            } else if !has_triggers {
                (
                    "C".to_string(),
                    "无触发".to_string(),
                    Some("近 24 小时观测触发频率为 0，暂不参与竞标".to_string()),
                )
            } else if expected_net_usd < 0.0 || single_trip_bps < 0.0 {
                (
                    "C".to_string(),
                    "净收益为负".to_string(),
                    Some("单程净收益为负，不参与实盘竞标".to_string()),
                )
            } else if e.is_top_hit && opts.live_band_touch == Some(true) {
                ("A".to_string(), "触轨可开".to_string(), None)
            } else if e.is_top_hit {
                ("A".to_string(), "池内首选·待触轨".to_string(), None)
            } else {
                ("A".to_string(), "达标待触发".to_string(), None)
            };
            let actionable_now = tier == "A" && e.is_top_hit && opts.live_band_touch == Some(true);

            let raw_trigger_summary = if is_pending_entry {
                "挂单中 · 等待成交".to_string()
            } else if let Some(h) = live_hold {
                format!(
                    "持仓 ${:.0}/腿 · {:.4}",
                    h.notional_per_leg_usd.max(0.0),
                    h.qty_base.abs()
                )
            } else if e.is_warmup {
                format!("预热 {}/30m", e.minutes)
            } else if e.qualified && e.is_top_hit {
                format!("上{upper_str}/下{lower_str} · 首选")
            } else if e.qualified {
                format!("上{upper_str}/下{lower_str} · 待触发")
            } else {
                format!("上{upper_str}/下{lower_str} · 差{}", fmt_num1(gap_bps))
            };
            let trigger_summary =
                truncate_trigger_summary(&raw_trigger_summary, TRIGGER_SUMMARY_MAX_CHARS);

            let (gate_label, gate_val, gate_tone) = if e.qualified && e.is_top_hit {
                ("触发状态", format!("已达 {thresh_label} 门槛 · 池内首选"), "up")
            } else if e.qualified {
                ("触发状态", format!("已达 {thresh_label} 门槛 · 备选待触发"), "info")
            } else {
                ("设定门槛", format!("上/下轨 ≥ {thresh_label}（差 {} bps）", fmt_num1(gap_bps)), "warn")
            };

            let mut proof_items = Vec::with_capacity(4);
            if let Some(h) = live_hold.filter(|_| !is_pending_entry) {
                proof_items.push(ProofItem {
                    label: "实时持仓账本".to_string(),
                    value: format!(
                        "{:.4} · ${:.0}/腿 · 浮盈 {}",
                        h.qty_base.abs(),
                        h.notional_per_leg_usd.max(0.0),
                        fmt_signed_usd_pnl(h.unrealized_pnl_usd)
                    ),
                    tone: pnl_tone(h.unrealized_pnl_usd).to_string(),
                });
            }
            proof_items.push(ProofItem {
                label: "24h 轨线（上 / 中 / 下）".to_string(),
                value: format!("{upper_str} / {mid_str} / {lower_str} bps"),
                tone: if e.qualified { "up" } else { "neutral" }.to_string(),
            });
            proof_items.push(ProofItem {
                label: gate_label.to_string(),
                value: gate_val,
                tone: gate_tone.to_string(),
            });
            proof_items.push(ProofItem {
                label: "已录样本与杠杆".to_string(),
                value: format!(
                    "{} 分钟 · {} 条（{:.0}x · 切片 {:.0}%）",
                    e.minutes,
                    e.samples,
                    eff_lev,
                    slice_frac * 100.0
                ),
                tone: "neutral".to_string(),
            });

            let direction_label = live_hold
                .map(|h| h.direction_label.clone())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "双向均值回归".to_string());

            ArbiterCandidate {
                strategy_id: inst.id.clone(),
                strategy_kind: "spread".to_string(),
                symbol: e.symbol.clone(),
                direction_label,
                tier,
                rank: None,
                actionable_now,
                expected_net_usd,
                required_margin_usd,
                expected_hold_hours,
                expected_volume_usd,
                r_vol,
                r_profit,
                s_vol: 0.0,
                s_profit: 0.0,
                composite_score: 0.0,
                trigger_summary,
                status_label,
                block_reason,
                proof_items,
                native_tab: "spread".to_string(),
            }
        })
        .collect()
}

/// Layer 2 Read-Only Adapter: convert native `spread` manual-mode analysis into 1 `ArbiterCandidate`.
pub fn adapt_spread_manual_candidate(
    inst: &StrategyInstance,
    symbol: &str,
    analysis: &PremiumAnalysis,
    master_enabled: bool,
    lease: Option<&PositionLease>,
    eff_lev: f64,
) -> ArbiterCandidate {
    adapt_spread_manual_candidate_with_opts(
        inst,
        symbol,
        analysis,
        master_enabled,
        lease,
        eff_lev,
        SpreadAdaptOpts::default(),
    )
}

/// Same as `adapt_spread_manual_candidate`, additionally binding a live `HoldingSnapshot`
/// for Tier `"P"` (`持仓中`) rows so actual held metrics replace fresh-entry estimates.
pub fn adapt_spread_manual_candidate_with_holding(
    inst: &StrategyInstance,
    symbol: &str,
    analysis: &PremiumAnalysis,
    master_enabled: bool,
    lease: Option<&PositionLease>,
    eff_lev: f64,
    holding: Option<&HoldingSnapshot>,
) -> ArbiterCandidate {
    adapt_spread_manual_candidate_with_opts(
        inst,
        symbol,
        analysis,
        master_enabled,
        lease,
        eff_lev,
        SpreadAdaptOpts {
            holding,
            live_band_touch: None,
        },
    )
}

/// Same as `adapt_spread_manual_candidate_with_holding`, also accepting `live_band_touch`
/// from the live order book check so Tier `"A"` rows distinguish `触轨可开` vs `达标待触发`.
pub fn adapt_spread_manual_candidate_with_opts(
    inst: &StrategyInstance,
    symbol: &str,
    analysis: &PremiumAnalysis,
    master_enabled: bool,
    lease: Option<&PositionLease>,
    eff_lev: f64,
    opts: SpreadAdaptOpts<'_>,
) -> ArbiterCandidate {
    let holding = opts.holding;
    let margin_per_leg = inst.params.margin_per_leg_usd.max(1.0);
    let default_required_margin_usd = 2.0 * margin_per_leg;
    let slice_frac = inst.params.effective_order_slice_frac();
    let eff_lev = fin_or_zero(eff_lev).max(1.0);

    let sym_base = crate::core::symbol::normalize_base_symbol(symbol);
    let active_for_self = lease
        .filter(|l| l.owner_strategy_id == inst.id)
        .map(|l| l.symbol.as_str())
        .or(inst.active_symbol.as_deref());
    let is_holding_this = !inst.record_only
        && active_for_self.is_some_and(|sym| {
            sym.eq_ignore_ascii_case(symbol)
                || crate::core::symbol::normalize_base_symbol(sym) == sym_base
        });
    let live_hold = if is_holding_this { holding } else { None };
    let leg_notional = live_hold
        .map(|h| fin_or_zero(h.notional_per_leg_usd).max(0.0))
        .filter(|&v| v > 0.0)
        .unwrap_or_else(|| fin_or_zero(margin_per_leg * eff_lev).max(0.0));
    let required_margin_usd = live_hold
        .map(|h| fin_or_zero(h.margin_used_usd).max(0.0))
        .filter(|&v| v > 0.0)
        .unwrap_or(default_required_margin_usd);

    let is_warmup = analysis.minutes < 30;
    let expected_volume_usd = if is_warmup && !is_holding_this {
        0.0
    } else {
        fin_or_zero(4.0 * leg_notional).max(0.0)
    };
    let min_upper = inst.params.effective_auto_min_upper_bps();
    let min_lower = inst.params.effective_auto_min_lower_bps();
    let upper_clean = fin_or_zero(analysis.upper);
    let lower_clean = fin_or_zero(analysis.lower);
    let single_trip_bps = crate::strategy::spread::premium::conservative_single_trip_bps(
        upper_clean,
        lower_clean,
    );
    let expected_net_usd = if is_warmup && !is_holding_this {
        0.0
    } else {
        fin_or_zero(leg_notional * single_trip_bps / 10_000.0)
    };
    let target_bw = min_upper.max(min_lower);
    let min_freq = analysis
        .trigger_per_day
        .iter()
        .min_by(|a, b| {
            (a.bandwidth - target_bw)
                .abs()
                .total_cmp(&(b.bandwidth - target_bw).abs())
        })
        .map(|t| fin_or_zero(t.sell_per_day).min(fin_or_zero(t.buy_per_day)))
        .unwrap_or(0.0);
    let has_triggers = min_freq.is_finite() && min_freq > 0.0;
    let (expected_hold_hours, r_vol, r_profit) =
        if (is_warmup && !is_holding_this) || !has_triggers {
            (None, None, None)
        } else {
            let hold_h = sanitize_hold_hours(24.0 / min_freq.max(0.5), 0.08, 24.0, 24.0);
            let (rv, rp) = compute_efficiency_rates(
                expected_net_usd,
                required_margin_usd,
                hold_h,
                expected_volume_usd,
            );
            (Some(hold_h), Some(rv), Some(rp))
        };

    let upper_ok = if min_upper > 0.0 {
        upper_clean >= min_upper
    } else {
        upper_clean > 0.0
    };
    let lower_ok = if min_lower > 0.0 {
        lower_clean >= min_lower
    } else {
        lower_clean > 0.0
    };
    let qualified = !is_warmup && upper_ok && lower_ok;
    let upper_str = fmt_num1(upper_clean);
    let lower_str = fmt_num1(lower_clean);
    let mid_str = fmt_signed_num1(fin_or_zero(analysis.midline));
    let gap_bps = (min_upper - upper_clean).max(min_lower - lower_clean).max(0.0);

    let is_pending_entry = is_holding_this
        && live_hold.is_some_and(|h| h.phase.eq_ignore_ascii_case("pending") && h.qty_base.abs() <= 1e-12);
    let (tier, status_label, block_reason) = if is_pending_entry {
        ("P".to_string(), "挂单中".to_string(), None)
    } else if is_holding_this {
        ("P".to_string(), "持仓中".to_string(), None)
    } else if inst.record_only {
        ("D".to_string(), "演练中".to_string(), Some("演练模式，不参与实盘竞标".to_string()))
    } else if !master_enabled || !inst.enabled {
        (
            "D".to_string(),
            if !master_enabled { "总闸关闭" } else { "策略已停" }.to_string(),
            Some("开关未启用，不参与实盘竞标".to_string()),
        )
    } else if is_warmup {
        (
            "D".to_string(),
            "预热中".to_string(),
            Some(format!("样本预热中（{}/30 分钟）", analysis.minutes)),
        )
    } else if !qualified {
        (
            "C".to_string(),
            "未达门槛".to_string(),
            Some(format!(
                "上轨 {upper_str} / 下轨 {lower_str} bps，未达到设定的 {}/{} bps 门槛",
                fmt_num1(min_upper),
                fmt_num1(min_lower)
            )),
        )
    } else if !has_triggers {
        (
            "C".to_string(),
            "无触发".to_string(),
            Some("近 24 小时观测触发频率为 0，暂不参与竞标".to_string()),
        )
    } else if expected_net_usd < 0.0 || single_trip_bps < 0.0 {
        (
            "C".to_string(),
            "净收益为负".to_string(),
            Some("单程净收益为负，不参与实盘竞标".to_string()),
        )
    } else if opts.live_band_touch == Some(true) {
        ("A".to_string(), "触轨可开".to_string(), None)
    } else {
        ("A".to_string(), "达标待触发".to_string(), None)
    };
    let actionable_now = tier == "A" && opts.live_band_touch == Some(true);

    let raw_trigger_summary = if is_pending_entry {
        "挂单中 · 等待成交".to_string()
    } else if let Some(h) = live_hold {
        format!(
            "持仓 ${:.0}/腿 · {:.4}",
            h.notional_per_leg_usd.max(0.0),
            h.qty_base.abs()
        )
    } else if is_warmup {
        format!("预热 {}/30m", analysis.minutes)
    } else if qualified {
        format!("上{upper_str}/下{lower_str} · 手动")
    } else {
        format!("上{upper_str}/下{lower_str} · 差{}", fmt_num1(gap_bps))
    };
    let trigger_summary = truncate_trigger_summary(&raw_trigger_summary, TRIGGER_SUMMARY_MAX_CHARS);

    let mut proof_items = Vec::with_capacity(4);
    if let Some(h) = live_hold.filter(|_| !is_pending_entry) {
        proof_items.push(ProofItem {
            label: "实时持仓账本".to_string(),
            value: format!(
                "{:.4} · ${:.0}/腿 · 浮盈 {}",
                h.qty_base.abs(),
                h.notional_per_leg_usd.max(0.0),
                fmt_signed_usd_pnl(h.unrealized_pnl_usd)
            ),
            tone: pnl_tone(h.unrealized_pnl_usd).to_string(),
        });
    }
    proof_items.push(ProofItem {
        label: "24h 轨线（上 / 中 / 下）".to_string(),
        value: format!("{upper_str} / {mid_str} / {lower_str} bps"),
        tone: if qualified { "up" } else { "neutral" }.to_string(),
    });
    proof_items.push(ProofItem {
        label: "生效杠杆与切片".to_string(),
        value: format!("{:.0}x · 切片 {:.0}%（手动标的）", eff_lev.max(1.0), slice_frac * 100.0),
        tone: "info".to_string(),
    });
    proof_items.push(ProofItem {
        label: "已录样本".to_string(),
        value: format!("{} 分钟 · {} 条", analysis.minutes, analysis.samples),
        tone: "neutral".to_string(),
    });

    let direction_label = live_hold
        .map(|h| h.direction_label.clone())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "双向均值回归".to_string());

    ArbiterCandidate {
        strategy_id: inst.id.clone(),
        strategy_kind: "spread".to_string(),
        symbol: symbol.to_string(),
        direction_label,
        tier,
        rank: None,
        actionable_now,
        expected_net_usd,
        required_margin_usd,
        expected_hold_hours,
        expected_volume_usd,
        r_vol,
        r_profit,
        s_vol: 0.0,
        s_profit: 0.0,
        composite_score: 0.0,
        trigger_summary,
        status_label,
        block_reason,
        proof_items,
        native_tab: "spread".to_string(),
    }
}

/// Format signed USD PnL as `+$1.23`, `-$1.23`, `$0.00`, or `—` (never `$+1.23` or `$-1.23`).
fn fmt_signed_usd_pnl(v: f64) -> String {
    if !v.is_finite() {
        return "—".to_string();
    }
    if v.abs() < 0.005 {
        return "$0.00".to_string();
    }
    if v > 0.0 {
        format!("+${:.2}", v)
    } else {
        format!("-${:.2}", v.abs())
    }
}

/// Color tone for signed USD PnL: neutral when rounded value displays as `$0.00`.
fn pnl_tone(v: f64) -> &'static str {
    if !v.is_finite() || v.abs() < 0.005 {
        "neutral"
    } else if v > 0.0 {
        "up"
    } else {
        "down"
    }
}

/// Unified 5-tier status badge classifier for rotation signals (shared taxonomy with `RotationSignalView.tsx`):
/// Tier 2 (Data completeness): `缺盘口` > `深度缺`
/// Tier 3 (Economic feasibility): `无正差` > `无法回本`
/// Tier 4 (Risk & parameter gates, scanning all `block_reasons`): `超走廊` > `走廊不足` > `基差大` > `仓位小` > `年化低` > `风控拦截`
pub(crate) fn classify_rotation_block_label(
    r: &crate::strategy::rotation::signal::RotationSignalRow,
    unfeasible: bool,
) -> &'static str {
    let has_reason = |needle: &str| r.block_reasons.iter().any(|s| s.contains(needle));
    if !r.has_fresh_book || has_reason("盘口缺失") || has_reason("过期") {
        return "缺盘口";
    }
    if r.depth_cost_bps.is_none() || has_reason("深度不足") {
        return "深度缺";
    }
    if (r.gross_apr_pct.is_finite() && r.gross_apr_pct <= 0.0) || has_reason("毛年化") {
        return "无正差";
    }
    if unfeasible || has_reason("回本") || has_reason("预期净值") {
        return "无法回本";
    }
    if has_reason("极端滑点") || has_reason("偿付") {
        return "超走廊";
    }
    if has_reason("安全走廊") || has_reason("走廊") {
        return "走廊不足";
    }
    if has_reason("基差") {
        return "基差大";
    }
    if has_reason("最小下单") || has_reason("步长") {
        return "仓位小";
    }
    if has_reason("净年化") {
        return "年化低";
    }
    "风控拦截"
}

/// Layer 2 Read-Only Adapter: convert native `rotation` signal report into `ArbiterCandidate`s.
pub fn adapt_rotation_candidates(
    inst: &StrategyInstance,
    report: &RotationSignalReport,
    master_enabled: bool,
    lease: Option<&PositionLease>,
) -> Vec<ArbiterCandidate> {
    adapt_rotation_candidates_with_holding(inst, report, master_enabled, lease, None)
}

/// Same as `adapt_rotation_candidates`, additionally binding a live `HoldingSnapshot`
/// for Tier `"P"` (`持仓中`) rows so actual held metrics replace fresh-entry L2 estimates.
pub fn adapt_rotation_candidates_with_holding(
    inst: &StrategyInstance,
    report: &RotationSignalReport,
    master_enabled: bool,
    lease: Option<&PositionLease>,
    holding: Option<&HoldingSnapshot>,
) -> Vec<ArbiterCandidate> {
    let margin_per_leg = inst
        .rotation_params
        .as_ref()
        .map(|p| p.margin_per_leg_usd)
        .unwrap_or(1000.0)
        .max(1.0);
    let default_required_margin_usd = 2.0 * margin_per_leg;
    let active_for_self = lease
        .filter(|l| l.owner_strategy_id == inst.id)
        .map(|l| l.symbol.as_str())
        .or(report.active_symbol.as_deref())
        .or(inst.active_symbol.as_deref());

    report
        .rows
        .iter()
        .map(|r| {
            let sym_base = crate::core::symbol::normalize_base_symbol(&r.symbol);
            let is_holding_this = !inst.record_only
                && (r.is_active_holding
                    || active_for_self.is_some_and(|sym| {
                        sym.eq_ignore_ascii_case(&r.symbol)
                            || crate::core::symbol::normalize_base_symbol(sym) == sym_base
                    }));
            let live_hold = if is_holding_this { holding } else { None };
            let is_pending_entry = is_holding_this
                && live_hold.is_some_and(|h| h.phase.eq_ignore_ascii_case("pending") && h.qty_base.abs() <= 1e-12);
            // For Tier "P" rows, strictly prefer live holding ledger notional over
            // fresh-entry L2-scaled `r.target_notional_usd`.
            let holding_notional_opt = live_hold
                .map(|h| fin_or_zero(h.notional_per_leg_usd))
                .filter(|&v| v > 0.0)
                .or_else(|| r.active_holding_notional_usd.filter(|v| v.is_finite() && *v > 0.0));
            let holding_qty_opt = live_hold
                .map(|h| fin_or_zero(h.qty_base).abs())
                .filter(|&v| v > 0.0)
                .or_else(|| r.active_holding_qty.map(|v| fin_or_zero(v).abs()).filter(|&v| v > 0.0));
            let eff_notional_per_leg = if is_holding_this {
                holding_notional_opt
                    .unwrap_or_else(|| fin_or_zero(r.target_notional_usd).max(0.0))
            } else {
                fin_or_zero(r.target_notional_usd).max(0.0)
            };
            let required_margin_usd = live_hold
                .map(|h| fin_or_zero(h.margin_used_usd).max(0.0))
                .filter(|&v| v > 0.0)
                .unwrap_or(default_required_margin_usd);

            let expected_volume_usd = fin_or_zero(4.0 * eff_notional_per_leg);
            let missing_depth =
                !is_holding_this && (!r.has_fresh_book || r.depth_cost_bps.is_none());
            let expected_net_usd = if is_holding_this && !is_pending_entry {
                if r.expected_net_bps.is_finite() {
                    // For an active holding, entry cost is already sunk; unconditionally add
                    // back half the round-trip cost so Tier P reflects continuous forward carry
                    // minus exit cost without a jump discontinuity at 0.0.
                    let eff_bps = r.expected_net_bps + 0.5 * fin_or_zero(r.effective_cost_bps).max(0.0);
                    fin_or_zero(eff_notional_per_leg * eff_bps / 10_000.0)
                } else {
                    fin_or_zero(r.expected_net_usd)
                }
            } else if missing_depth {
                0.0
            } else if r.expected_net_usd.is_finite() {
                r.expected_net_usd
            } else {
                0.0
            };
            let unfeasible = !is_holding_this
                && !missing_depth
                && (!r.expected_net_bps.is_finite()
                    || (!r.tradable
                        && (r.expected_net_bps < 0.0
                            || r.breakeven_hours.is_none()
                            || (r.diffusion_horizon_hours > 0.0
                                && r.breakeven_hours
                                    .is_some_and(|t| t > r.diffusion_horizon_hours)))));
            let (expected_hold_hours, r_vol, r_profit) = if unfeasible || missing_depth {
                (None, None, None)
            } else {
                // `r.expected_net_usd` is evaluated over `h_eval = min(diffusion_horizon_hours, 24h)`
                // (see `funding::evaluate_survival_ev`), so divide by `h_eval` to match `exec.rs` $/h.
                let h_eval_raw = if r.diffusion_horizon_hours.is_finite()
                    && r.diffusion_horizon_hours > 0.0
                {
                    r.diffusion_horizon_hours
                        .min(crate::strategy::funding::ROTATION_H_REF_HOURS)
                } else {
                    r.optimal_hold_hours
                };
                let hold_h = sanitize_hold_hours(
                    h_eval_raw,
                    crate::strategy::funding::MIN_SURVIVAL_HOLD_HOURS,
                    crate::strategy::funding::ROTATION_H_REF_HOURS,
                    4.0,
                );
                let p_be_fill = crate::strategy::funding::breakeven_fill_prob(
                    r.breakeven_hours,
                    hold_h,
                    r.diffusion_horizon_hours,
                );
                let (rv, rp) = compute_efficiency_rates(
                    expected_net_usd,
                    required_margin_usd,
                    hold_h,
                    expected_volume_usd * p_be_fill,
                );
                (Some(hold_h), Some(rv), Some(rp))
            };

            let spread_str = fmt_rate_1h(r.gross_spread_1h_bps);
            let cost_str = fmt_num1(r.effective_cost_bps);
            let deficit_bps = (-r.expected_net_bps).max(0.0);

            let (tier, status_label, block_reason) = if is_pending_entry {
                ("P".to_string(), "挂单中".to_string(), None)
            } else if is_holding_this {
                ("P".to_string(), "持仓中".to_string(), None)
            } else if inst.record_only {
                ("D".to_string(), "演练中".to_string(), Some("演练模式，不参与实盘竞标".to_string()))
            } else if !master_enabled || !inst.enabled {
                (
                    "D".to_string(),
                    if !master_enabled { "总闸关闭" } else { "策略已停" }.to_string(),
                    Some("开关未启用，不参与实盘竞标".to_string()),
                )
            } else if missing_depth {
                let status = classify_rotation_block_label(r, false);
                let reason = if !r.block_reasons.is_empty() {
                    r.block_reasons.join("；")
                } else if !r.has_fresh_book {
                    "实时盘口缺失或过期".to_string()
                } else {
                    "实时盘口深度不足，无法估算成本".to_string()
                };
                ("C".to_string(), status.to_string(), Some(reason))
            } else if r.gross_apr_pct.is_finite() && r.gross_apr_pct <= 0.0 {
                let reason = if !r.block_reasons.is_empty() {
                    r.block_reasons.join("；")
                } else {
                    "双腿费率差无正向收益".to_string()
                };
                ("C".to_string(), "无正差".to_string(), Some(reason))
            } else if unfeasible {
                let extra = if r.block_reasons.is_empty() {
                    String::new()
                } else {
                    format!("（{}）", r.block_reasons.join("；"))
                };
                (
                    "C".to_string(),
                    "无法回本".to_string(),
                    Some(format!(
                        "每小时净费率差 +{spread_str} bps，覆盖不了 {cost_str} bps 开平总成本，无法回本{extra}"
                    )),
                )
            } else if !r.tradable {
                let status = classify_rotation_block_label(r, false);
                let reason = if r.block_reasons.is_empty() {
                    "未通过轮换准入门槛".to_string()
                } else {
                    r.block_reasons.join("；")
                };
                ("C".to_string(), status.to_string(), Some(reason))
            } else if !(expected_net_usd.is_finite() && expected_net_usd >= 0.0) {
                let reason = if expected_net_usd.is_finite() {
                    format!("预计单次净赚为负 ({})", fmt_signed_usd_pnl(expected_net_usd))
                } else {
                    "预计单次净赚异常".to_string()
                };
                ("C".to_string(), "无法回本".to_string(), Some(reason))
            } else {
                ("A".to_string(), "可开仓".to_string(), None)
            };
            let actionable_now = tier == "A";

            let raw_trigger_summary = if is_pending_entry {
                "挂单中 · 等待成交".to_string()
            } else if is_holding_this {
                match (holding_notional_opt, holding_qty_opt) {
                    (Some(notional), Some(qty)) => {
                        format!("持仓 ${notional:.0}/腿 · {qty:.4}")
                    }
                    (Some(notional), None) => format!("持仓 ${notional:.0}/腿"),
                    _ => format!("{} · 持仓中", r.direction_label),
                }
            } else if missing_depth {
                format!("{} · 实时盘口缺失", r.direction_label)
            } else if unfeasible {
                format!("{} · 费差+{spread_str}/差{}", r.direction_label, fmt_num1(deficit_bps))
            } else {
                format!("{} · 净年化{}%", r.direction_label, fmt_signed_num1(r.net_apr_pct))
            };
            let trigger_summary =
                truncate_trigger_summary(&raw_trigger_summary, TRIGGER_SUMMARY_MAX_CHARS);

            let depth_str = r.depth_cost_bps.map(fmt_num1).unwrap_or_else(|| "—".into());
            let mut proof_items = Vec::with_capacity(4);
            if is_holding_this {
                if let Some(h) = live_hold {
                    proof_items.push(ProofItem {
                        label: "实时持仓账本".to_string(),
                        value: format!(
                            "{:.4} · ${:.0}/腿 · 浮盈 {}",
                            h.qty_base.abs(),
                            h.notional_per_leg_usd.max(0.0),
                            fmt_signed_usd_pnl(h.unrealized_pnl_usd)
                        ),
                        tone: pnl_tone(h.unrealized_pnl_usd).to_string(),
                    });
                } else if let Some(notional) = holding_notional_opt {
                    let qty_part = holding_qty_opt
                        .map(|q| format!("{q:.4} · "))
                        .unwrap_or_default();
                    let lev_part = r
                        .active_effective_leverage
                        .filter(|v| v.is_finite() && *v > 0.0)
                        .map(|v| format!(" · {v:.1}x"))
                        .unwrap_or_default();
                    proof_items.push(ProofItem {
                        label: "实时持仓账本".to_string(),
                        value: format!("{qty_part}${notional:.0}/腿{lev_part}"),
                        tone: "info".to_string(),
                    });
                }
            }
            proof_items.push(ProofItem {
                label: "方向与小时费差".to_string(),
                value: format!("{} · 净收 +{spread_str} bps/h", r.direction_label),
                tone: if r.tradable { "up" } else { "neutral" }.to_string(),
            });
            proof_items.push(ProofItem {
                label: "开平总成本".to_string(),
                value: format!(
                    "{cost_str} bps（手续费 {} + 滑点 {depth_str}）",
                    fmt_num1(r.round_trip_fee_bps)
                ),
                tone: "neutral".to_string(),
            });
            proof_items.push(ProofItem {
                label: "安全走廊 / 保护线".to_string(),
                value: format!(
                    "单边 ±{:.2}% · 涨跌 ±{:.2}% 平仓",
                    r.corridor_pct, r.close_corridor_pct
                ),
                tone: "info".to_string(),
            });

            let direction_label = live_hold
                .map(|h| h.direction_label.clone())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| r.direction_label.clone());

            ArbiterCandidate {
                strategy_id: inst.id.clone(),
                strategy_kind: "rotation".to_string(),
                symbol: r.symbol.clone(),
                direction_label,
                tier,
                rank: None,
                actionable_now,
                expected_net_usd: fin_or_zero(expected_net_usd),
                required_margin_usd: fin_or_zero(required_margin_usd),
                expected_hold_hours,
                expected_volume_usd,
                r_vol,
                r_profit,
                s_vol: 0.0,
                s_profit: 0.0,
                composite_score: 0.0,
                trigger_summary,
                status_label,
                block_reason,
                proof_items,
                native_tab: "rotation".to_string(),
            }
        })
        .collect()
}

/// Layer 3 Core Algorithm: Physical Expected Hourly Net Profit ($/h) Ranking.
///
/// - Tier A ranks strictly by physical expected hourly net profit (`$/h`).
/// - The geometric-mean anchor (`K >= 2`) / single-strategy reference (`K == 1`) is retained
///   purely for diagnostic saturation sub-scores (`s_vol`, `s_profit`) and UI telemetry.
/// - Tier C (`未达门槛 / 无法回本`): positive-EV valid-hold items rank first by `r_profit`
///   then `r_vol`, followed by negative-EV / unfeasible items ranked by bps-to-breakeven.
pub fn rank_arbiter_candidates(
    mut all: Vec<ArbiterCandidate>,
) -> (PairArbiterAnchor, Vec<ArbiterCandidate>, Vec<ArbiterCandidate>) {
    // Sanitize all input candidate floats before leader selection & anchor computation.
    for c in &mut all {
        c.expected_net_usd = fin_or_zero(c.expected_net_usd);
        c.required_margin_usd = fin_or_zero(c.required_margin_usd).max(0.0);
        c.expected_hold_hours = c
            .expected_hold_hours
            .filter(|h| h.is_finite() && *h > 0.0)
            .map(|h| h.clamp(0.08, 72.0));
        c.expected_volume_usd = fin_or_zero(c.expected_volume_usd).max(0.0);
        c.r_vol = c.r_vol.map(|v| fin_or_zero(v).max(0.0));
        c.r_profit = c.r_profit.map(fin_or_zero);
    }

    // 1. Identify each active Tier A strategy's representative top candidate.
    //    Prefer `actionable_now` first, then physical hourly pay (`$/h`), `r_profit`, `r_vol`.
    let mut best_per_strategy: BTreeMap<String, usize> = BTreeMap::new();
    for (idx, c) in all.iter().enumerate() {
        if c.tier != "A" {
            continue;
        }
        let c_rv = c.r_vol.unwrap_or(0.0);
        let c_rp = c.r_profit.unwrap_or(0.0);
        let better = match best_per_strategy.get(&c.strategy_id) {
            None => true,
            Some(&prev_idx) => {
                let prev = &all[prev_idx];
                let p_rv = prev.r_vol.unwrap_or(0.0);
                let p_rp = prev.r_profit.unwrap_or(0.0);
                let h_cur = c
                    .expected_hold_hours
                    .filter(|&h| h.is_finite() && h > 0.0)
                    .map(|h| (c.expected_net_usd / h).max(0.0))
                    .unwrap_or(0.0);
                let h_prev = prev
                    .expected_hold_hours
                    .filter(|&h| h.is_finite() && h > 0.0)
                    .map(|h| (prev.expected_net_usd / h).max(0.0))
                    .unwrap_or(0.0);
                c.actionable_now
                    .cmp(&prev.actionable_now)
                    .then_with(|| h_cur.total_cmp(&h_prev))
                    .then_with(|| c.expected_net_usd.total_cmp(&prev.expected_net_usd))
                    .then_with(|| c_rp.total_cmp(&p_rp))
                    .then_with(|| c_rv.total_cmp(&p_rv))
                    .then_with(|| prev.symbol.cmp(&c.symbol))
                    .is_gt()
            }
        };
        if better {
            best_per_strategy.insert(c.strategy_id.clone(), idx);
        }
    }

    let k = best_per_strategy.len();
    let (m_vol, m_profit) = if k == 0 {
        (0.0, 0.0)
    } else if k == 1 {
        (
            ARBITER_SINGLE_STRATEGY_REF_VOL,
            ARBITER_SINGLE_STRATEGY_REF_PROFIT,
        )
    } else {
        let pos_vols: Vec<f64> = best_per_strategy
            .values()
            .filter_map(|&i| all[i].r_vol)
            .filter(|&v| v.is_finite() && v > 0.0)
            .collect();
        let mv = if !pos_vols.is_empty() {
            let log_sum: f64 = pos_vols.iter().map(|v| v.max(1e-9).ln()).sum();
            fin_or_zero((log_sum / pos_vols.len() as f64).exp())
        } else {
            ARBITER_SINGLE_STRATEGY_REF_VOL
        };
        let pos_profits: Vec<f64> = best_per_strategy
            .values()
            .filter_map(|&i| all[i].r_profit)
            .filter(|&v| v.is_finite())
            .map(|v| v.max(0.1))
            .collect();
        let mp = if !pos_profits.is_empty() {
            let log_sum: f64 = pos_profits.iter().map(|v| v.ln()).sum();
            fin_or_zero((log_sum / pos_profits.len() as f64).exp())
        } else {
            0.0
        };
        (mv, mp)
    };

    // 2. Score all candidates using pure physical expected hourly net profit (`$/h`)
    //    with zero abstract cross-strategy weights.
    for c in &mut all {
        let sv = saturation_score(c.r_vol.unwrap_or(0.0), m_vol);
        let sp = saturation_score(c.r_profit.unwrap_or(0.0), m_profit);
        c.s_vol = sv;
        c.s_profit = sp;
        c.composite_score = if c.tier == "A" {
            c.expected_hold_hours
                .filter(|&h| h.is_finite() && h > 0.0)
                .map(|h| (c.expected_net_usd / h).max(0.0))
                .unwrap_or(0.0)
        } else {
            0.0
        };
    }

    // 3. Build strategy leader summaries using computed scores.
    let mut strategy_leaders: Vec<StrategyLeaderSummary> = best_per_strategy
        .values()
        .map(|&i| {
            let c = &all[i];
            StrategyLeaderSummary {
                strategy_kind: c.strategy_kind.clone(),
                strategy_id: c.strategy_id.clone(),
                symbol: c.symbol.clone(),
                r_vol: c.r_vol.unwrap_or(0.0),
                r_profit: c.r_profit.unwrap_or(0.0),
                composite_score: c.composite_score,
            }
        })
        .collect();
    strategy_leaders.sort_by(|a, b| b.composite_score.total_cmp(&a.composite_score));

    let anchor = PairArbiterAnchor {
        active_strategy_count: k,
        m_vol,
        m_profit,
        strategy_leaders,
    };

    // 4. Partition Tier D (warmup / dry-run / off) into collapsible footer rows; sort P -> A -> B -> C.
    let (mut tier_d, mut active): (Vec<ArbiterCandidate>, Vec<ArbiterCandidate>) =
        all.into_iter().partition(|c| c.tier == "D");

    let tier_order = |t: &str| match t {
        "P" => 0u8,
        "A" => 1u8,
        "B" => 2u8,
        "C" => 3u8,
        _ => 4u8,
    };
    let net_bps_proxy = |c: &ArbiterCandidate| -> f64 {
        let leg_notional = c.expected_volume_usd / 4.0;
        if leg_notional > 1e-6 && c.expected_net_usd.is_finite() {
            (c.expected_net_usd / leg_notional) * 10_000.0
        } else {
            -10_000.0
        }
    };

    let (p_max_act, margin_ref_act) = active
        .iter()
        .filter(|c| c.tier == "A" && c.actionable_now)
        .fold((0.0_f64, 0.0_f64), |(pm, mr), c| {
            (pm.max(c.composite_score), mr.max(c.required_margin_usd))
        });
    let (p_max_wait, margin_ref_wait) = active
        .iter()
        .filter(|c| c.tier == "A" && !c.actionable_now)
        .fold((0.0_f64, 0.0_f64), |(pm, mr), c| {
            (pm.max(c.composite_score), mr.max(c.required_margin_usd))
        });
    let cutoff_actionable = arbiter_profit_cutoff(p_max_act, margin_ref_act);
    let cutoff_waiting = arbiter_profit_cutoff(p_max_wait, margin_ref_wait);

    active.sort_by(|a, b| {
        let ord = tier_order(&a.tier).cmp(&tier_order(&b.tier));
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
        if a.tier == "A" {
            cmp_tier_a_total(a, b, cutoff_actionable, cutoff_waiting)
        } else if a.tier == "C" {
            let is_missing = |c: &ArbiterCandidate| {
                c.status_label == "缺盘口" || c.status_label == "深度缺"
            };
            let a_miss = is_missing(a);
            let b_miss = is_missing(b);
            let a_pos = !a_miss && a.expected_net_usd > 0.0 && a.expected_hold_hours.is_some_and(|h| h > 0.0);
            let b_pos = !b_miss && b.expected_net_usd > 0.0 && b.expected_hold_hours.is_some_and(|h| h > 0.0);
            a_miss
                .cmp(&b_miss)
                .then_with(|| b_pos.cmp(&a_pos))
                .then_with(|| {
                    if a_pos && b_pos {
                        b.r_profit
                            .unwrap_or(0.0)
                            .total_cmp(&a.r_profit.unwrap_or(0.0))
                            .then_with(|| b.r_vol.unwrap_or(0.0).total_cmp(&a.r_vol.unwrap_or(0.0)))
                            .then_with(|| b.expected_net_usd.total_cmp(&a.expected_net_usd))
                    } else {
                        net_bps_proxy(b)
                            .total_cmp(&net_bps_proxy(a))
                            .then_with(|| b.expected_net_usd.total_cmp(&a.expected_net_usd))
                    }
                })
                .then_with(|| a.symbol.cmp(&b.symbol))
        } else {
            b.composite_score
                .total_cmp(&a.composite_score)
                .then_with(|| b.expected_net_usd.total_cmp(&a.expected_net_usd))
                .then_with(|| a.symbol.cmp(&b.symbol))
        }
    });
    tier_d.sort_by(|a, b| {
        b.r_vol
            .unwrap_or(0.0)
            .total_cmp(&a.r_vol.unwrap_or(0.0))
            .then_with(|| a.symbol.cmp(&b.symbol))
    });

    // Assign 1-based rank to Tier A live bidding rows.
    let mut next_rank = 1usize;
    for c in &mut active {
        if c.tier == "A" {
            c.rank = Some(next_rank);
            next_rank += 1;
        } else {
            c.rank = None;
        }
    }

    (anchor, active, tier_d)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::strategy::spread::premium::AutoPoolEntry;

    fn make_cand(kind: &str, sym: &str, tier: &str, r_vol: f64, r_profit: f64) -> ArbiterCandidate {
        ArbiterCandidate {
            strategy_id: format!("id-{kind}"),
            strategy_kind: kind.to_string(),
            symbol: sym.to_string(),
            direction_label: "test".to_string(),
            tier: tier.to_string(),
            rank: None,
            actionable_now: tier == "A",
            expected_net_usd: if r_profit.is_finite() { r_profit } else { 0.0 },
            required_margin_usd: 1000.0,
            expected_hold_hours: Some(1.0),
            expected_volume_usd: r_vol * 1000.0,
            r_vol: Some(r_vol),
            r_profit: Some(r_profit),
            s_vol: 0.0,
            s_profit: 0.0,
            composite_score: 0.0,
            trigger_summary: String::new(),
            status_label: String::new(),
            block_reason: None,
            proof_items: Vec::new(),
            native_tab: kind.to_string(),
        }
    }

    #[test]
    fn equal_weight_geometric_anchor_is_immune_to_pool_size_asymmetry() {
        // Strategy A has 1 strong candidate; Strategy B has 50 candidates.
        // Diagnostic anchor must weigh Strategy A and Strategy B equally (geometric mean of their 2 leaders).
        let mut cands = vec![make_cand("spread", "ETH", "A", 4.0, 20.0)];
        cands.push(make_cand("rotation", "SOL", "A", 1.0, 80.0));
        for i in 0..50 {
            cands.push(make_cand("rotation", &format!("ALT{i}"), "A", 0.5, 5.0));
        }

        let (anchor, ranked, tier_d) = rank_arbiter_candidates(cands);
        assert!(tier_d.is_empty());
        assert_eq!(anchor.active_strategy_count, 2);
        // sqrt(4 * 1) = 2.0, sqrt(20 * 80) = 40.0
        assert!((anchor.m_vol - 2.0).abs() < 1e-6);
        assert!((anchor.m_profit - 40.0).abs() < 1e-6);

        let eth = ranked.iter().find(|c| c.symbol == "ETH").unwrap();
        let sol = ranked.iter().find(|c| c.symbol == "SOL").unwrap();
        // Wave D physical $/h dispatch: composite_score equals physical r_profit ($/h) directly,
        // immune to pool-size asymmetry (SOL $80/h > ETH $20/h).
        assert!((sol.composite_score - 80.0).abs() < 1e-6);
        assert!((eth.composite_score - 20.0).abs() < 1e-6);
        assert_eq!(sol.rank, Some(1));
        assert_eq!(eth.rank, Some(2));
    }

    #[test]
    fn zero_ev_guard_never_produces_nan_and_k1_uses_absolute_reference_anchor() {
        let cands = vec![make_cand("spread", "BTC", "A", 2.5, 0.0)];
        let (anchor, ranked, _) = rank_arbiter_candidates(cands);
        assert_eq!(anchor.active_strategy_count, 1);
        assert!((anchor.m_vol - ARBITER_SINGLE_STRATEGY_REF_VOL).abs() < 1e-6);
        assert!((anchor.m_profit - ARBITER_SINGLE_STRATEGY_REF_PROFIT).abs() < 1e-6);
        assert_eq!(ranked.len(), 1);
        assert!(ranked[0].composite_score.is_finite());
        // Zero hourly EV maps cleanly to 0.0 $/h without NaN.
        assert!((ranked[0].composite_score - 0.0).abs() < 1e-6);

        // K = 1 preserves physical $/h ordering cleanly (64.3 > 4.2).
        let strong = make_cand("rotation", "TSLA", "A", 7.1, 64.3);
        let weak = make_cand("rotation", "SOL", "A", 4.2, 4.2);
        let (_, k1_ranked, _) = rank_arbiter_candidates(vec![weak, strong]);
        assert_eq!(k1_ranked[0].symbol, "TSLA");
        assert_eq!(k1_ranked[1].symbol, "SOL");
        assert!((k1_ranked[0].composite_score - 64.3).abs() < 1e-6);
        assert!((k1_ranked[1].composite_score - 4.2).abs() < 1e-6);
    }

    #[test]
    fn pair_lease_manager_yields_to_higher_scoring_sibling_then_expires_deadlock_free() {
        let mgr = PairLeaseManager::new();
        let t0 = 100_000;
        // Rotation publishes a higher-scoring Tier-A bid (score 42.0) on the pair.
        mgr.update_top_bid_at("acc_a", "acc_b", LeaseBidInput { strategy_id: "rot_1", kind: "rotation", symbol: "MU", score: 42.0, vol_usd_per_h: 5000.0, pair_margin_usd: 1000.0, actionable_now: true }, t0);
        // Spread publishes a lower-scoring bid (score 12.0) and attempts to acquire within yield window.
        mgr.update_top_bid_at("acc_a", "acc_b", LeaseBidInput { strategy_id: "spr_1", kind: "spread", symbol: "INJ", score: 12.0, vol_usd_per_h: 5000.0, pair_margin_usd: 1000.0, actionable_now: true }, t0 + 100);
        let req_spread = LeaseAcquireRequest {
            acc_a: "acc_a",
            acc_b: "acc_b",
            strategy_id: "spr_1",
            kind: "spread",
            symbol: "INJ",
            master_enabled: true,
            record_only: false,
        };
        let err = mgr.try_acquire_pending_at(req_spread, t0 + 500).unwrap_err();
        assert!(err.contains("时薪礼让"), "expected hourly-pay priority yield, got {err}");

        // Higher-scoring rotation can acquire immediately without yielding.
        let req_rot = LeaseAcquireRequest {
            acc_a: "acc_a",
            acc_b: "acc_b",
            strategy_id: "rot_1",
            kind: "rotation",
            symbol: "MU",
            master_enabled: true,
            record_only: false,
        };
        {
            let guard = mgr.try_acquire_pending_at(req_rot, t0 + 600).expect("higher bidder acquires");
            drop(guard); // auto-releases uncommitted
        }

        // After rot_1 released its pending lease and refreshed its bid, spread yields once
        // (starting a fresh yield window), and once LEASE_BID_YIELD_WINDOW_MS elapses without
        // rotation taking the lease, spread acquires cleanly without deadlock.
        mgr.update_top_bid_at("acc_a", "acc_b", LeaseBidInput { strategy_id: "rot_1", kind: "rotation", symbol: "MU", score: 42.0, vol_usd_per_h: 5000.0, pair_margin_usd: 1000.0, actionable_now: true }, t0 + 1_600);
        let _ = mgr
            .try_acquire_pending_at(req_spread, t0 + 1_600)
            .expect_err("first attempt after rival refresh starts yield window");
        let guard = mgr
            .try_acquire_pending_at(req_spread, t0 + 1_600 + LEASE_BID_YIELD_WINDOW_MS + 100)
            .expect("yield window expiry must prevent deadlock");
        drop(guard);
    }

    #[test]
    fn missing_depth_ranks_below_negative_ev_fresh_book_and_never_leaks_zero_apr() {
        let mut fresh_neg = make_cand("rotation", "SOXS", "C", 0.0, 0.0);
        fresh_neg.expected_net_usd = -0.06;
        fresh_neg.expected_hold_hours = None;
        fresh_neg.status_label = "无法回本".to_string();
        let mut missing = make_cand("rotation", "AAPL", "C", 0.0, 0.0);
        missing.expected_net_usd = 0.0;
        missing.expected_hold_hours = None;
        missing.status_label = "缺盘口".to_string();
        let (_, active, _) = rank_arbiter_candidates(vec![missing, fresh_neg]);
        assert_eq!(active[0].symbol, "SOXS", "fresh-book negative EV must rank above missing_depth");
        assert_eq!(active[1].symbol, "AAPL");
    }

    #[test]
    fn tier_a_prioritizes_actionable_now_and_tier_c_ranks_by_efficiency_then_bps_to_breakeven() {
        let mut standby = make_cand("spread", "ETH", "A", 80.0, 90.0);
        standby.actionable_now = false;
        let mut ready = make_cand("rotation", "TSLA", "A", 6.0, 20.0);
        ready.actionable_now = true;

        let mut soxl = make_cand("spread", "SOXL", "C", 90.0, 45.0);
        soxl.expected_net_usd = 0.012;
        soxl.expected_hold_hours = Some(0.16);
        let mut nvda_spr = make_cand("spread", "NVDA", "C", 60.0, 22.5);
        nvda_spr.expected_net_usd = 0.012;
        nvda_spr.expected_hold_hours = Some(0.33);

        let mut aapl_rot = make_cand("rotation", "AAPL", "C", 0.0, 0.0);
        aapl_rot.expected_net_usd = -0.0144; // -1.2 bps on $120 leg notional ($480 vol)
        aapl_rot.expected_volume_usd = 480.0;
        aapl_rot.expected_hold_hours = None;
        let mut nvda_rot = make_cand("rotation", "NVDA_R", "C", 0.0, 0.0);
        nvda_rot.expected_net_usd = -0.0288; // -2.4 bps on $120 leg notional ($480 vol)
        nvda_rot.expected_volume_usd = 480.0;
        nvda_rot.expected_hold_hours = None;

        let (_, ranked, _) = rank_arbiter_candidates(vec![
            nvda_rot, nvda_spr, standby, aapl_rot, soxl, ready,
        ]);
        let syms: Vec<&str> = ranked.iter().map(|c| c.symbol.as_str()).collect();
        assert_eq!(syms, vec!["TSLA", "ETH", "SOXL", "NVDA", "AAPL", "NVDA_R"]);
    }

    fn healthy_flat_live(acc: &str) -> AccountLive {
        AccountLive {
            account_id: acc.to_string(),
            adapter_id: "hyperliquid".to_string(),
            wallet_key: None,
            status: "connected".to_string(),
            latency_ms: Some(10),
            equity_usd: 1000.0,
            available_usd: Some(1000.0),
            pnl_usd: Some(0.0),
            currency: "USDC".to_string(),
            positions: Vec::new(),
            error: None,
            source: "ws".to_string(),
            degraded: false,
            ts: 1_700_000_000_000,
        }
    }

    #[test]
    fn lease_manager_enforces_exclusivity_raii_rollback_and_flat_proof() {
        let mgr = PairLeaseManager::new();
        let req = |acc_a, acc_b, strategy_id, kind, symbol, master_enabled, record_only| {
            LeaseAcquireRequest {
                acc_a,
                acc_b,
                strategy_id,
                kind,
                symbol,
                master_enabled,
                record_only,
            }
        };
        // Dry run & Master OFF cannot acquire
        assert!(mgr.try_acquire_pending(req("acc-a", "acc-b", "s1", "spread", "ETH", true, true)).is_err());
        assert!(mgr.try_acquire_pending(req("acc-a", "acc-b", "s1", "spread", "ETH", false, false)).is_err());

        // Uncommitted guard auto-releases on Drop
        {
            let _g = mgr.try_acquire_pending(req("acc-a", "acc-b", "s1", "spread", "ETH", true, false)).unwrap();
            assert!(matches!(mgr.check_access("acc-a", "acc-b", "s2"), PairAccess::BlockedBySibling(_)));
        }
        assert!(matches!(mgr.check_access("acc-a", "acc-b", "s2"), PairAccess::Vacant));

        // Committed guard holds the lease
        {
            let mut g = mgr.try_acquire_pending(req("acc-a", "acc-b", "s1", "spread", "ETH", true, false)).unwrap();
            g.commit();
        }
        assert_eq!(mgr.get("acc-a", "acc-b").unwrap().owner_strategy_id, "s1");

        // Re-entrant acquire for same owner preserves lease even if dropped uncommitted
        {
            let _g = mgr.try_acquire_pending(req("acc-b", "acc-a", "s1", "spread", "ETH", true, false)).unwrap();
        }
        assert_eq!(mgr.get("acc-a", "acc-b").unwrap().owner_strategy_id, "s1");

        // Rival strategy in same AB pair is blocked
        assert!(mgr.try_acquire_pending(req("acc-a", "acc-b", "s2", "rotation", "SOL", true, false)).is_err());

        // Degraded or missing live cannot construct ConfirmedFlatProof
        let live_a = healthy_flat_live("acc-a");
        let mut degraded_b = healthy_flat_live("acc-b");
        degraded_b.degraded = true;
        assert!(verify_confirmed_flat(FlatCheckInput {
            acc_a: "acc-a",
            acc_b: "acc-b",
            strategy_id: "s1",
            sym_a: "ETH",
            sym_b: "ETH",
            live_a: Some(&live_a),
            live_b: Some(&degraded_b),
            step_a: 0.001,
            step_b: 0.001,
            has_inflight_order: false,
            has_unresolved_for_origin: false,
        }).is_none());

        // Healthy flat proof for rival cannot release s1's lease
        let live_b = healthy_flat_live("acc-b");
        let rival_proof = verify_confirmed_flat(FlatCheckInput {
            acc_a: "acc-a",
            acc_b: "acc-b",
            strategy_id: "s2",
            sym_a: "ETH",
            sym_b: "ETH",
            live_a: Some(&live_a),
            live_b: Some(&live_b),
            step_a: 0.001,
            step_b: 0.001,
            has_inflight_order: false,
            has_unresolved_for_origin: false,
        }).unwrap();
        assert!(!mgr.release_if_confirmed_flat(rival_proof));

        // Healthy flat proof for owner releases lease -> rival can now acquire
        let owner_proof = verify_confirmed_flat(FlatCheckInput {
            acc_a: "acc-a",
            acc_b: "acc-b",
            strategy_id: "s1",
            sym_a: "ETH",
            sym_b: "ETH",
            live_a: Some(&live_a),
            live_b: Some(&live_b),
            step_a: 0.001,
            step_b: 0.001,
            has_inflight_order: false,
            has_unresolved_for_origin: false,
        }).unwrap();
        assert!(mgr.release_if_confirmed_flat(owner_proof));
        let mut g2 = mgr.try_acquire_pending(req("acc-a", "acc-b", "s2", "rotation", "SOL", true, false)).unwrap();
        g2.commit();
        assert_eq!(mgr.get("acc-a", "acc-b").unwrap().owner_strategy_id, "s2");
    }

    proptest::proptest! {
        #[test]
        fn prop_pending_lease_guard_auto_releases_uncommitted(
            record_only in proptest::prelude::any::<bool>(),
            master_enabled in proptest::prelude::any::<bool>(),
            commit in proptest::prelude::any::<bool>(),
            was_existing in proptest::prelude::any::<bool>(),
        ) {
            let mgr = PairLeaseManager::new();
            if was_existing {
                let mut g = mgr.try_acquire_pending(LeaseAcquireRequest {
                    acc_a: "acc-a",
                    acc_b: "acc-b",
                    strategy_id: "s1",
                    kind: "spread",
                    symbol: "BTC",
                    master_enabled: true,
                    record_only: false,
                }).unwrap();
                g.commit();
            }

            let res = mgr.try_acquire_pending(LeaseAcquireRequest {
                acc_a: "acc-a",
                acc_b: "acc-b",
                strategy_id: "s1",
                kind: "spread",
                symbol: "BTC",
                master_enabled,
                record_only,
            });

            if record_only || !master_enabled {
                proptest::prop_assert!(res.is_err());
                proptest::prop_assert_eq!(mgr.get("acc-a", "acc-b").is_some(), was_existing);
            } else {
                let mut g = res.unwrap();
                if commit {
                    g.commit();
                }
                drop(g);
                let expected_held = was_existing || commit;
                proptest::prop_assert_eq!(mgr.get("acc-a", "acc-b").is_some(), expected_held);
            }
        }

        #[test]
        fn prop_confirmed_flat_proof_rejects_any_unknown_or_dirty_state(
            has_live_a in proptest::prelude::any::<bool>(),
            has_live_b in proptest::prelude::any::<bool>(),
            conn_a in proptest::prelude::any::<bool>(),
            conn_b in proptest::prelude::any::<bool>(),
            deg_a in proptest::prelude::any::<bool>(),
            deg_b in proptest::prelude::any::<bool>(),
            ts_a_ok in proptest::prelude::any::<bool>(),
            ts_b_ok in proptest::prelude::any::<bool>(),
            pos_a_mode in 0u8..4, // 0=flat, 1=dust(0.0005), 2=real(0.05), 3=NaN
            pos_b_mode in 0u8..4,
            has_inflight in proptest::prelude::any::<bool>(),
            has_unresolved in proptest::prelude::any::<bool>(),
        ) {
            let build_live = |acc: &str, conn: bool, deg: bool, ts_ok: bool, pos_mode: u8| -> AccountLive {
                let mut l = healthy_flat_live(acc);
                l.status = if conn { "connected".into() } else { "disconnected".into() };
                l.degraded = deg;
                l.ts = if ts_ok { 1_700_000_000_000 } else { 0 };
                if pos_mode > 0 {
                    let qty = match pos_mode {
                        1 => 0.0005, // < step 0.001 (dust)
                        2 => 0.05,   // real position
                        _ => f64::NAN,
                    };
                    l.positions.push(crate::core::types::LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty,
                        entry_price: 50_000.0,
                        mark_price: 50_000.0,
                        unrealized_pnl: 0.0,
                        liquidation_price: None,
                        margin_used: Some(100.0),
                        is_isolated: Some(true),
                        leverage: Some(5.0),
                        cum_funding_usd: None,
                    });
                }
                l
            };

            let la = has_live_a.then(|| build_live("acc-a", conn_a, deg_a, ts_a_ok, pos_a_mode));
            let lb = has_live_b.then(|| build_live("acc-b", conn_b, deg_b, ts_b_ok, pos_b_mode));

            let proof = verify_confirmed_flat(FlatCheckInput {
                acc_a: "acc-a",
                acc_b: "acc-b",
                strategy_id: "s1",
                sym_a: "BTC",
                sym_b: "BTC",
                live_a: la.as_ref(),
                live_b: lb.as_ref(),
                step_a: 0.001,
                step_b: 0.001,
                has_inflight_order: has_inflight,
                has_unresolved_for_origin: has_unresolved,
            });

            let is_clean = has_live_a
                && has_live_b
                && conn_a
                && conn_b
                && !deg_a
                && !deg_b
                && ts_a_ok
                && ts_b_ok
                && (pos_a_mode == 0 || pos_a_mode == 1)
                && (pos_b_mode == 0 || pos_b_mode == 1)
                && !has_inflight
                && !has_unresolved;
            proptest::prop_assert_eq!(proof.is_some(), is_clean);
        }

        #[test]
        fn prop_arbiter_rank_outputs_strictly_finite_and_no_nan_tier_a(
            r_vol_a_idx in 0usize..6,
            r_prof_a_idx in 0usize..6,
            r_vol_b_idx in 0usize..6,
            r_prof_b_idx in 0usize..6,
            tier_b_idx in 0usize..5,
        ) {
            let vals = [0.0, 1e-9, 5.0, 1e6, f64::NAN, f64::INFINITY];
            let tiers = ["P", "A", "B", "C", "D"];
            let c1 = make_cand("spread", "BTC", "A", vals[r_vol_a_idx], vals[r_prof_a_idx]);
            let mut c2 = make_cand("rotation", "ETH", tiers[tier_b_idx], vals[r_vol_b_idx], vals[r_prof_b_idx]);
            c2.strategy_id = "s-rot".into();
            let c3 = make_cand("spread", "SOL", "A", 4.0, 20.0);

            let (anchor, ranked, tier_d) = rank_arbiter_candidates(vec![c1, c2, c3]);
            proptest::prop_assert!(anchor.m_vol.is_finite() && anchor.m_vol >= 0.0);
            proptest::prop_assert!(anchor.m_profit.is_finite() && anchor.m_profit >= 0.0);
            for c in ranked.iter().chain(tier_d.iter()) {
                proptest::prop_assert!(c.r_vol.is_none_or(f64::is_finite));
                proptest::prop_assert!(c.r_profit.is_none_or(f64::is_finite));
                proptest::prop_assert!(c.s_vol.is_finite());
                proptest::prop_assert!(c.s_profit.is_finite());
                proptest::prop_assert!(c.composite_score.is_finite());
            }
            // Valid finite sibling SOL must never have its s_vol collapsed to 0 by a +Inf sibling.
            if let Some(sol) = ranked.iter().find(|c| c.symbol == "SOL") {
                proptest::prop_assert!(sol.s_vol > 0.0, "SOL s_vol collapsed: {:?}", sol);
            }
        }
    }

    #[test]
    fn arbiter_guards_missing_book_native_symbol_tier_p_and_tier_d_actionable() {
        // 1) Tier D candidates never claim actionable_now, and native "io:NVDA" lease matches "NVDA" in Tier P.
        let mut inst = crate::strategy::StrategyInstance {
            id: "spr-1".into(),
            pair_id: Some("pair-1".into()),
            kind: "spread".into(),
            mode: "manual".into(),
            active_symbol: None,
            leg_a: crate::strategy::LegRef {
                exchange_id: "hyperliquid".into(),
                account_id: "acc-a".into(),
                symbol: "io:NVDA".into(),
            },
            leg_b: crate::strategy::LegRef {
                exchange_id: "arcus".into(),
                account_id: "acc-b".into(),
                symbol: "NVDA-USD".into(),
            },
            params: crate::strategy::SpreadParams {
                auto_min_upper_bps: 10.0,
                auto_min_lower_bps: 10.0,
                ..Default::default()
            },
            rotation_params: None,
            enabled: true,
            record_only: false,
            created_at: 0,
        };
        let lease = PositionLease {
            owner_strategy_id: "spr-1".into(),
            owner_kind: "spread".into(),
            symbol: "io:NVDA".into(),
            acquired_at_ms: 1_000,
            phase: LeasePhase::Holding,
            settling_until_ms: None,
        };
        let analysis = crate::strategy::spread::premium::PremiumAnalysis {
            minutes: 60,
            samples: 100,
            midline: 0.0,
            upper: 15.0,
            lower: 15.0,
            min_trip_bps: crate::strategy::spread::premium::conservative_single_trip_bps(15.0, 15.0),
            trigger_per_day: vec![
                crate::strategy::spread::premium::TriggerTier {
                    bandwidth: 1.0,
                    per_day: 400.0,
                    sell_per_day: 200.0,
                    buy_per_day: 200.0,
                },
                crate::strategy::spread::premium::TriggerTier {
                    bandwidth: 10.0,
                    per_day: 8.0,
                    sell_per_day: 4.0,
                    buy_per_day: 4.0,
                },
            ],
            warnings: vec![],
        };
        let c = adapt_spread_manual_candidate(&inst, "NVDA", &analysis, true, Some(&lease), 5.0);
        assert_eq!(c.tier, "P", "native io:NVDA lease must match NVDA in Tier P");
        assert!(!c.actionable_now);
        // Closest trigger bucket to 10 bps is sell/buy=4/day (6.0h hold), not 1 bps bucket (200/day -> 0.12h).
        assert!(
            c.expected_hold_hours.is_some_and(|h| h >= 5.0),
            "got {:?}",
            c.expected_hold_hours
        );

        // When switched to record_only, must drop to Tier D and never be actionable_now.
        inst.record_only = true;
        let c_rec =
            adapt_spread_manual_candidate(&inst, "NVDA", &analysis, true, Some(&lease), 5.0);
        assert_eq!(c_rec.tier, "D");
        assert!(!c_rec.actionable_now);

        // 2) Rotation row with !has_fresh_book must be marked unfeasible (0 hold / 0 r_profit) and not outrank positive Tier C.
        let mut rot_inst = inst.clone();
        rot_inst.id = "rot-1".into();
        rot_inst.kind = "rotation".into();
        rot_inst.record_only = false;
        let mut no_book_row = crate::strategy::rotation::signal::RotationSignalRow {
            symbol: "NOBOOK".into(),
            leg_a_symbol: "NOBOOK".into(),
            leg_b_symbol: "NOBOOK-USD".into(),
            direction: "longAShortB".into(),
            direction_label: "多A空B".into(),
            tradable: false,
            block_reasons: vec!["实时盘口缺失或过期".into()],
            rank_score: 0.0,
            rate_a_1h_bps: 0.0,
            rate_b_1h_bps: 10.0,
            gross_spread_1h_bps: 10.0,
            gross_apr_pct: 876.0,
            net_apr_pct: 876.0,
            next_apr_pct: None,
            next_funding_time_ms: None,
            round_trip_fee_bps: 0.0,
            breakeven_hours: Some(0.0),
            floor_rate_warning: false,
            mark_px: 100.0,
            safe_leverage: 5.0,
            corridor_pct: 5.0,
            close_corridor_pct: 2.0,
            upper_liq_px: 105.0,
            lower_liq_px: 95.0,
            target_notional_usd: 1_000.0,
            target_qty: 10.0,
            basis_bps: None,
            raw_basis_bps: None,
            depth_cost_bps: None,
            volume_24h_usd: None,
            maker_leg_label: "双腿吃单".into(),
            recv_next_funding_ms: None,
            pay_next_funding_ms: None,
            elastic_tp_bps: 1.0,
            auto_hold_min: 5.0,
            auto_hold_max: 60.0,
            auto_maker_timeout_sec: 15.0,
            volume_score: 0.5,
            funding_score: 0.5,
            auto_depth_cap_bps: 5.0,
            expected_net_usd: 50.0,
            effective_cost_bps: 0.0,
            stress_cost_bps: 0.0,
            optimal_qty_ratio: 1.0,
            optimal_hold_hours: 1.0,
            diffusion_horizon_hours: 24.0,
            expected_net_bps: 50.0,
            has_fresh_book: false,
            is_active_holding: false,
            active_holding_notional_usd: None,
            active_holding_qty: None,
            active_effective_leverage: None,
        };
        let mut real_c_row = no_book_row.clone();
        real_c_row.symbol = "REAL".into();
        real_c_row.has_fresh_book = true;
        real_c_row.depth_cost_bps = Some(1.0);
        real_c_row.expected_net_usd = 2.0;
        real_c_row.expected_net_bps = 2.0;
        real_c_row.block_reasons = vec!["净年化不足".into()];
        no_book_row.expected_net_usd = 50.0;
        let rep = crate::strategy::rotation::signal::RotationSignalReport {
            exchange_a: "hyperliquid".into(),
            exchange_b: "arcus".into(),
            total_common: 2,
            tradable_count: 0,
            rows: vec![no_book_row, real_c_row],
            best_symbol: None,
            active_symbol: None,
            active_phase: None,
            generated_at_ms: 1_000,
        };
        let cands = adapt_rotation_candidates(&rot_inst, &rep, true, None);
        let (_, ranked, _) = rank_arbiter_candidates(cands);
        assert_eq!(ranked[0].symbol, "REAL", "fresh-book Tier C must outrank missing-book fallback");
        assert_eq!(ranked[1].symbol, "NOBOOK");
        assert_eq!(ranked[1].r_profit, None);
        assert_eq!(ranked[1].expected_hold_hours, None);
    }

    #[test]
    fn verify_confirmed_flat_matches_cross_venue_native_symbols_and_inflight_orders() {
        let cases = [
            ("BTC", "BTC-USD"),
            ("NVDA", "io:NVDA"),
            ("NVDA", "NVDA/USDG"),
            ("SPY", "rhSPY/USDC"),
            ("NVDA", "NVDA-USD.P"),
            ("BTC-USD", "BTC"),
        ];
        for (query_sym, live_pos_sym) in cases {
            let mut la = healthy_flat_live("acc-a");
            la.positions.push(crate::core::types::LivePosition {
                symbol: live_pos_sym.to_string(),
                side: "long".into(),
                qty: 0.25,
                entry_price: 100.0,
                mark_price: 100.0,
                unrealized_pnl: 0.0,
                liquidation_price: None,
                margin_used: Some(10.0),
                is_isolated: Some(true),
                leverage: Some(5.0),
                cum_funding_usd: None,
            });
            let lb = healthy_flat_live("acc-b");
            let proof = verify_confirmed_flat(FlatCheckInput {
                acc_a: "acc-a",
                acc_b: "acc-b",
                strategy_id: "s1",
                sym_a: query_sym,
                sym_b: query_sym,
                live_a: Some(&la),
                live_b: Some(&lb),
                step_a: 0.001,
                step_b: 0.001,
                has_inflight_order: false,
                has_unresolved_for_origin: false,
            });
            assert!(
                proof.is_none(),
                "must NOT report flat when live position {live_pos_sym} matches {query_sym}"
            );
        }
        let la = healthy_flat_live("acc-a");
        let lb = healthy_flat_live("acc-b");
        assert!(verify_confirmed_flat(FlatCheckInput {
            acc_a: "acc-a",
            acc_b: "acc-b",
            strategy_id: "s1",
            sym_a: "BTC",
            sym_b: "BTC",
            live_a: Some(&la),
            live_b: Some(&lb),
            step_a: 0.001,
            step_b: 0.001,
            has_inflight_order: true,
            has_unresolved_for_origin: false,
        }).is_none());
    }

    #[test]
    fn lease_phase_transitions_and_settling_debounce_enforces_3s_cooldown() {
        let mgr = PairLeaseManager::new();
        let t0: i64 = 1_700_000_000_000;
        let req = |strategy_id, kind, symbol| LeaseAcquireRequest {
            acc_a: "acc-a",
            acc_b: "acc-b",
            strategy_id,
            kind,
            symbol,
            master_enabled: true,
            record_only: false,
        };

        // Acquire starts in Pending, commit promotes to Holding.
        {
            let mut g = mgr.try_acquire_pending_at(req("s1", "spread", "BTC"), t0).unwrap();
            assert_eq!(mgr.get("acc-a", "acc-b").unwrap().phase, LeasePhase::Pending);
            g.commit();
            assert_eq!(mgr.get("acc-a", "acc-b").unwrap().phase, LeasePhase::Holding);
        }

        // Transition Holding -> Closing -> Rescuing.
        assert!(mgr.set_phase("acc-a", "acc-b", "s1", LeasePhase::Closing));
        assert_eq!(mgr.get("acc-a", "acc-b").unwrap().phase, LeasePhase::Closing);
        assert!(mgr.set_phase("acc-a", "acc-b", "s1", LeasePhase::Rescuing));
        assert_eq!(mgr.get("acc-a", "acc-b").unwrap().phase, LeasePhase::Rescuing);

        // Wrong owner cannot mutate phase or enter Settling.
        assert!(!mgr.set_phase("acc-a", "acc-b", "s2", LeasePhase::Closing));
        assert!(!mgr.begin_settling("acc-a", "acc-b", "s2", t0));

        // ConfirmedFlatProof transitions into Settling with 3s cooldown.
        let la = healthy_flat_live("acc-a");
        let lb = healthy_flat_live("acc-b");
        let proof = verify_confirmed_flat(FlatCheckInput {
            acc_a: "acc-a",
            acc_b: "acc-b",
            strategy_id: "s1",
            sym_a: "BTC",
            sym_b: "BTC",
            live_a: Some(&la),
            live_b: Some(&lb),
            step_a: 0.001,
            step_b: 0.001,
            has_inflight_order: false,
            has_unresolved_for_origin: false,
        })
        .unwrap();
        assert!(mgr.release_to_settling_if_confirmed_flat(proof, t0));
        let settling = mgr.get("acc-a", "acc-b").unwrap();
        assert_eq!(settling.phase, LeasePhase::Settling);
        assert_eq!(
            settling.settling_until_ms,
            Some(t0 + POST_CLOSE_SETTLE_DEBOUNCE_MS as i64)
        );

        // Within 3s debounce window, BOTH self and sibling are blocked.
        let t_mid = t0 + (POST_CLOSE_SETTLE_DEBOUNCE_MS as i64) - 1;
        assert!(matches!(
            mgr.check_access_at("acc-a", "acc-b", "s1", t_mid),
            PairAccess::BlockedBySibling(_)
        ));
        assert!(mgr
            .try_acquire_pending_at(req("s2", "rotation", "ETH"), t_mid)
            .is_err());
        assert!(mgr
            .try_acquire_pending_at(req("s1", "spread", "BTC"), t_mid)
            .is_err());

        // Settling lease does not reserve active_symbols_by_account.
        assert!(mgr.active_symbols_by_account().is_empty());

        // Once 3s elapses, pair becomes Vacant and rival can acquire.
        let t_after = t0 + POST_CLOSE_SETTLE_DEBOUNCE_MS as i64;
        assert!(matches!(
            mgr.check_access_at("acc-a", "acc-b", "s2", t_after),
            PairAccess::Vacant
        ));
        let mut g2 = mgr
            .try_acquire_pending_at(req("s2", "rotation", "ETH"), t_after)
            .unwrap();
        g2.commit();
        let held = mgr.get("acc-a", "acc-b").unwrap();
        assert_eq!(held.owner_strategy_id, "s2");
        assert_eq!(held.phase, LeasePhase::Holding);
    }

    #[test]
    fn tier_p_uses_holding_snapshot_and_trigger_summary_respects_28_char_cap() {
        // 1) UTF-8 safe truncation check.
        let long_cn = "多A空B · 费差+12.3 bps/h（距离回本还差 99.9 bps 超长文本测试）";
        let truncated = truncate_trigger_summary(long_cn, TRIGGER_SUMMARY_MAX_CHARS);
        assert!(truncated.chars().count() <= TRIGGER_SUMMARY_MAX_CHARS);
        assert!(truncated.ends_with('…'));

        // 2) Spread manual Tier "P" uses HoldingSnapshot instead of fresh-entry L2 notional.
        let inst = crate::strategy::StrategyInstance {
            id: "spr-h".into(),
            pair_id: Some("pair-1".into()),
            kind: "spread".into(),
            mode: "manual".into(),
            active_symbol: Some("BTC".into()),
            leg_a: crate::strategy::LegRef {
                exchange_id: "hyperliquid".into(),
                account_id: "acc-a".into(),
                symbol: "BTC".into(),
            },
            leg_b: crate::strategy::LegRef {
                exchange_id: "entropy".into(),
                account_id: "acc-b".into(),
                symbol: "BTC-USD".into(),
            },
            params: crate::strategy::SpreadParams {
                margin_per_leg_usd: 15.0,
                order_slice_frac: 1.0,
                leverage_a: 2.0,
                leverage_b: 2.0,
                ..Default::default()
            },
            rotation_params: None,
            enabled: true,
            record_only: false,
            created_at: 0,
        };
        let analysis = crate::strategy::spread::premium::PremiumAnalysis {
            minutes: 10, // still <30m warmup, but Tier P MUST still render live holding metrics
            samples: 20,
            midline: 0.0,
            upper: 12.0,
            lower: 12.0,
            min_trip_bps: crate::strategy::spread::premium::conservative_single_trip_bps(12.0, 12.0),
            trigger_per_day: vec![],
            warnings: vec![],
        };
        let holding = HoldingSnapshot {
            symbol: "BTC".into(),
            direction_label: "卖A买B".into(),
            qty_base: 0.025,
            notional_per_leg_usd: 2_500.0,
            margin_used_usd: 1_000.0,
            unrealized_pnl_usd: 12.34,
            held_since_ms: Some(1_000),
            phase: "holding".into(),
        };
        let spr_cand = adapt_spread_manual_candidate_with_holding(
            &inst,
            "BTC",
            &analysis,
            true,
            None,
            2.0,
            Some(&holding),
        );
        assert_eq!(spr_cand.tier, "P");
        assert_eq!(spr_cand.direction_label, "卖A买B");
        assert!((spr_cand.expected_volume_usd - 10_000.0).abs() < 1e-6);
        assert!((spr_cand.required_margin_usd - 1_000.0).abs() < 1e-6);
        assert!(spr_cand.trigger_summary.chars().count() <= TRIGGER_SUMMARY_MAX_CHARS);
        assert!(spr_cand.trigger_summary.contains("2500"));

        // 3) Rotation Tier "P" uses Track 2 row.active_holding_* when HoldingSnapshot is None.
        let mut rot_inst = inst.clone();
        rot_inst.id = "rot-h".into();
        rot_inst.kind = "rotation".into();
        rot_inst.active_symbol = None;
        let row = crate::strategy::rotation::signal::RotationSignalRow {
            symbol: "SOL".into(),
            leg_a_symbol: "SOL".into(),
            leg_b_symbol: "SOL-USD".into(),
            direction: "longAShortB".into(),
            direction_label: "多A空B".into(),
            tradable: false,
            block_reasons: vec![],
            rank_score: 0.0,
            rate_a_1h_bps: 0.0,
            rate_b_1h_bps: 5.0,
            gross_spread_1h_bps: 5.0,
            gross_apr_pct: 438.0,
            net_apr_pct: 400.0,
            next_apr_pct: None,
            next_funding_time_ms: None,
            round_trip_fee_bps: 4.0,
            breakeven_hours: Some(0.8),
            floor_rate_warning: false,
            mark_px: 150.0,
            safe_leverage: 5.0,
            corridor_pct: 5.0,
            close_corridor_pct: 2.0,
            upper_liq_px: 157.5,
            lower_liq_px: 142.5,
            target_notional_usd: 30.0, // fresh-entry L2 estimate that MUST NOT override holding notional
            target_qty: 0.2,
            basis_bps: None,
            raw_basis_bps: None,
            depth_cost_bps: None,
            volume_24h_usd: None,
            maker_leg_label: "双腿吃单".into(),
            recv_next_funding_ms: None,
            pay_next_funding_ms: None,
            elastic_tp_bps: 1.0,
            auto_hold_min: 5.0,
            auto_hold_max: 60.0,
            auto_maker_timeout_sec: 15.0,
            volume_score: 0.5,
            funding_score: 0.5,
            auto_depth_cap_bps: 5.0,
            expected_net_usd: 15.0,
            effective_cost_bps: 4.0,
            stress_cost_bps: 6.0,
            optimal_qty_ratio: 1.0,
            optimal_hold_hours: 2.0,
            diffusion_horizon_hours: 24.0,
            expected_net_bps: 50.0,
            has_fresh_book: true,
            is_active_holding: true,
            active_holding_notional_usd: Some(1_800.0),
            active_holding_qty: Some(12.0),
            active_effective_leverage: Some(3.0),
        };
        let rep = crate::strategy::rotation::signal::RotationSignalReport {
            exchange_a: "hyperliquid".into(),
            exchange_b: "entropy".into(),
            total_common: 1,
            tradable_count: 0,
            rows: vec![row],
            best_symbol: None,
            active_symbol: Some("SOL".into()),
            active_phase: Some("holding".into()),
            generated_at_ms: 1_000,
        };
        let rot_cands = adapt_rotation_candidates(&rot_inst, &rep, true, None);
        assert_eq!(rot_cands.len(), 1);
        assert_eq!(rot_cands[0].tier, "P");
        assert!(
            (rot_cands[0].expected_volume_usd - 7_200.0).abs() < 1e-6,
            "Tier P must use active_holding_notional_usd (1800*4=7200), not fresh-entry L2 $30"
        );
        assert!(rot_cands[0].trigger_summary.chars().count() <= TRIGGER_SUMMARY_MAX_CHARS);
        assert!(rot_cands[0].trigger_summary.contains("1800"));

        // Verify paired two-leg margin_used_usd matches the default 2.0 * margin_per_leg
        // denominator without 2x efficiency inflation.
        let paired_holding = HoldingSnapshot {
            symbol: "SOL".into(),
            direction_label: "多Hyperliquid/空Entropy".into(),
            qty_base: 12.0,
            notional_per_leg_usd: 1_800.0,
            margin_used_usd: 2.0 * rot_inst.rotation_params.as_ref().map(|p| p.margin_per_leg_usd).unwrap_or(1000.0),
            unrealized_pnl_usd: 0.0,
            held_since_ms: Some(1_000),
            phase: "Holding".into(),
        };
        let with_hold = adapt_rotation_candidates_with_holding(
            &rot_inst,
            &rep,
            true,
            None,
            Some(&paired_holding),
        );
        assert_eq!(with_hold.len(), 1);
        assert!(
            (with_hold[0].r_vol.unwrap() - rot_cands[0].r_vol.unwrap()).abs() < 1e-6,
            "Tier P r_vol with paired margin ({:?}) must match baseline ({:?})",
            with_hold[0].r_vol,
            rot_cands[0].r_vol
        );
        assert!(
            (with_hold[0].r_profit.unwrap() - rot_cands[0].r_profit.unwrap()).abs() < 1e-6,
            "Tier P r_profit with paired margin ({:?}) must match baseline ({:?})",
            with_hold[0].r_profit,
            rot_cands[0].r_profit
        );
    }

    fn make_test_spread_inst(id: &str, mode: &str) -> StrategyInstance {
        StrategyInstance {
            id: id.to_string(),
            pair_id: Some("pair-1".to_string()),
            kind: "spread".to_string(),
            mode: mode.to_string(),
            active_symbol: None,
            leg_a: crate::strategy::LegRef {
                account_id: "a1".to_string(),
                exchange_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
            },
            leg_b: crate::strategy::LegRef {
                account_id: "b1".to_string(),
                exchange_id: "entropy".to_string(),
                symbol: "BTC".to_string(),
            },
            params: crate::strategy::SpreadParams {
                margin_per_leg_usd: 100.0,
                leverage_a: 5.0,
                leverage_b: 5.0,
                order_slice_frac: 0.5,
                auto_min_upper_bps: 4.0,
                auto_min_lower_bps: 4.0,
                ..Default::default()
            },
            rotation_params: None,
            enabled: true,
            record_only: false,
            created_at: 0,
        }
    }

    fn make_test_pool_entry(sym: &str, upper: f64, lower: f64, is_top: bool) -> AutoPoolEntry {
        AutoPoolEntry {
            rank: Some(1),
            symbol: sym.to_string(),
            pair_key: format!("hyperliquid|{sym}|entropy|{sym}"),
            minutes: 60,
            samples: 120,
            is_warmup: false,
            midline_bps: Some(0.0),
            upper_bps: Some(upper),
            lower_bps: Some(lower),
            rt_room_bps: Some(upper + lower),
            min_trip_bps: Some(crate::strategy::spread::premium::conservative_single_trip_bps(
                upper, lower,
            )),
            sell_min_per_day: 24.0,
            buy_min_per_day: 24.0,
            min_freq_per_day: 24.0,
            space_score: 50.0,
            freq_score: 50.0,
            total_score: 50.0,
            upper_ok: upper >= 4.0,
            lower_ok: lower >= 4.0,
            drifting: false,
            vol_diverging: false,
            drift_bps: 0.0,
            qualified: upper >= 4.0 && lower >= 4.0,
            is_top_hit: is_top,
            tiers: vec![],
        }
    }

    #[test]
    fn spread_live_band_touch_separates_actionable_and_waiting() {
        let auto_inst = make_test_spread_inst("spr-auto", "auto");
        let pool = AutoPoolAnalysis {
            fees_bps: 0.0,
            min_upper_bps: 4.0,
            min_lower_bps: 4.0,
            window_hours: 24,
            total_pool: 2,
            ready_count: 2,
            warmup_count: 0,
            qualified_count: 2,
            entries: vec![
                make_test_pool_entry("BTC", 8.0, 8.0, true),
                make_test_pool_entry("ETH", 7.0, 7.0, false),
            ],
        };
        let untouched = adapt_spread_auto_candidates_with_opts(
            &auto_inst,
            &pool,
            true,
            None,
            |_| 5.0,
            SpreadAdaptOpts {
                holding: None,
                live_band_touch: Some(false),
            },
        );
        assert!(!untouched[0].actionable_now);
        assert_eq!(untouched[0].status_label, "池内首选·待触轨");
        assert!(!untouched[1].actionable_now);
        assert_eq!(untouched[1].status_label, "达标待触发");

        let touched = adapt_spread_auto_candidates_with_opts(
            &auto_inst,
            &pool,
            true,
            None,
            |_| 5.0,
            SpreadAdaptOpts {
                holding: None,
                live_band_touch: Some(true),
            },
        );
        assert!(touched[0].actionable_now);
        assert_eq!(touched[0].status_label, "触轨可开");
        assert!(!touched[1].actionable_now);
        assert_eq!(touched[1].status_label, "达标待触发");

        let man_inst = make_test_spread_inst("spr-man", "manual");
        let analysis = PremiumAnalysis {
            minutes: 60,
            samples: 120,
            midline: 0.0,
            upper: 8.0,
            lower: 8.0,
            min_trip_bps: crate::strategy::spread::premium::conservative_single_trip_bps(8.0, 8.0),
            trigger_per_day: vec![crate::strategy::spread::premium::TriggerTier {
                bandwidth: 4.0,
                per_day: 4.0,
                sell_per_day: 2.0,
                buy_per_day: 2.0,
            }],
            warnings: vec![],
        };
        let man_wait = adapt_spread_manual_candidate_with_opts(
            &man_inst,
            "BTC",
            &analysis,
            true,
            None,
            5.0,
            SpreadAdaptOpts {
                holding: None,
                live_band_touch: None,
            },
        );
        assert!(!man_wait.actionable_now);
        assert_eq!(man_wait.status_label, "达标待触发");

        let man_live = adapt_spread_manual_candidate_with_opts(
            &man_inst,
            "BTC",
            &analysis,
            true,
            None,
            5.0,
            SpreadAdaptOpts {
                holding: None,
                live_band_touch: Some(true),
            },
        );
        assert!(man_live.actionable_now);
        assert_eq!(man_live.status_label, "触轨可开");
    }

    #[test]
    fn spread_negative_band_orders_msft_above_nvda() {
        let inst = make_test_spread_inst("spr-neg", "auto");
        let pool = AutoPoolAnalysis {
            fees_bps: 0.0,
            min_upper_bps: 4.0,
            min_lower_bps: 4.0,
            window_hours: 24,
            total_pool: 2,
            ready_count: 2,
            warmup_count: 0,
            qualified_count: 0,
            entries: vec![
                make_test_pool_entry("MSFT", 4.0, -2.0, false),
                make_test_pool_entry("NVDA", 4.0, -10.0, false),
            ],
        };
        let cands = adapt_spread_auto_candidates(&inst, &pool, true, None, |_| 5.0);
        let msft = cands.iter().find(|c| c.symbol == "MSFT").unwrap();
        let nvda = cands.iter().find(|c| c.symbol == "NVDA").unwrap();
        assert!(
            msft.expected_net_usd > nvda.expected_net_usd,
            "MSFT ({}) must exceed NVDA ({})",
            msft.expected_net_usd,
            nvda.expected_net_usd
        );
        assert!(nvda.expected_net_usd < 0.0);
    }

    #[test]
    fn rotation_tier_p_scales_expected_net_usd_by_holding_notional() {
        let mut rot_inst = make_test_spread_inst("rot-1", "auto");
        rot_inst.kind = "rotation".to_string();
        rot_inst.active_symbol = Some("ETH".to_string());
        let mut report: RotationSignalReport = serde_json::from_str(r#"{
            "exchangeA": "hyperliquid",
            "exchangeB": "entropy",
            "totalCommon": 1,
            "tradableCount": 1,
            "bestSymbol": "ETH",
            "generatedAtMs": 1000,
            "rows": [{
                "symbol": "ETH",
                "legASymbol": "ETH",
                "legBSymbol": "ETH",
                "direction": "longAShortB",
                "directionLabel": "多A空B",
                "tradable": true,
                "blockReasons": [],
                "rankScore": 10.0,
                "rateA1hBps": 0.0,
                "rateB1hBps": 1.0,
                "grossSpread1hBps": 1.0,
                "grossAprPct": 87.6,
                "netAprPct": 43.8,
                "nextAprPct": null,
                "nextFundingTimeMs": null,
                "roundTripFeeBps": 10.0,
                "breakevenHours": 2.0,
                "floorRateWarning": false,
                "markPx": 2000.0,
                "safeLeverage": 5.0,
                "corridorPct": 10.0,
                "closeCorridorPct": 5.0,
                "upperLiqPx": 2200.0,
                "lowerLiqPx": 1800.0,
                "targetNotionalUsd": 1000.0,
                "targetQty": 0.5,
                "basisBps": 0.0,
                "depthCostBps": 0.0,
                "volume24hUsd": 1000000.0,
                "makerLegLabel": "Taker",
                "expectedNetUsd": 2.0,
                "expectedNetBps": 20.0,
                "optimalHoldHours": 4.0,
                "diffusionHorizonHours": 24.0,
                "hasFreshBook": true,
                "isActiveHolding": true
            }]
        }"#)
        .unwrap();
        report.active_symbol = Some("ETH".to_string());
        let holding = HoldingSnapshot {
            symbol: "ETH".to_string(),
            direction_label: "多A空B".to_string(),
            qty_base: 1.5,
            notional_per_leg_usd: 3000.0,
            margin_used_usd: 600.0,
            unrealized_pnl_usd: 5.0,
            held_since_ms: Some(1_000),
            phase: "holding".to_string(),
        };
        let cands = adapt_rotation_candidates_with_holding(&rot_inst, &report, true, None, Some(&holding));
        assert_eq!(cands[0].tier, "P");
        // 3000 * 20 / 10000 = 6.0 (not the stale targetNotional-based 2.0)
        assert!((cands[0].expected_net_usd - 6.0).abs() < 1e-6);
    }

    #[test]
    fn best_per_strategy_keys_by_strategy_id() {
        let mk_cand = |sid: &str, sym: &str, rv: f64, rp: f64| ArbiterCandidate {
            strategy_id: sid.to_string(),
            strategy_kind: "spread".to_string(),
            symbol: sym.to_string(),
            direction_label: "卖A买B".to_string(),
            tier: "A".to_string(),
            rank: None,
            actionable_now: true,
            expected_net_usd: 1.0,
            required_margin_usd: 100.0,
            expected_hold_hours: Some(1.0),
            expected_volume_usd: 400.0,
            r_vol: Some(rv),
            r_profit: Some(rp),
            s_vol: 0.0,
            s_profit: 0.0,
            composite_score: 0.0,
            trigger_summary: "test".to_string(),
            status_label: "触轨可开".to_string(),
            block_reason: None,
            proof_items: vec![],
            native_tab: "spread".to_string(),
        };
        let (anchor, _ranked, _unranked) = rank_arbiter_candidates(vec![
            mk_cand("spread-a", "BTC", 2.0, 10.0),
            mk_cand("spread-b", "ETH", 8.0, 40.0),
        ]);
        assert_eq!(anchor.active_strategy_count, 2);
        assert_eq!(anchor.strategy_leaders.len(), 2);
        // Geometric mean of 2 and 8 is 4.0; of 10 and 40 is 20.0
        assert!((anchor.m_vol - 4.0).abs() < 1e-6);
        assert!((anchor.m_profit - 20.0).abs() < 1e-6);
    }

    #[test]
    fn rotation_block_label_follows_unified_5_tier_priority_and_pnl_format() {
        assert_eq!(fmt_signed_usd_pnl(1.234), "+$1.23");
        assert_eq!(fmt_signed_usd_pnl(-1.234), "-$1.23");
        assert_eq!(fmt_signed_usd_pnl(0.002), "$0.00");
        assert_eq!(fmt_signed_usd_pnl(-0.002), "$0.00");
        assert_eq!(fmt_signed_usd_pnl(f64::NAN), "—");
        assert_eq!(pnl_tone(0.002), "neutral");
        assert_eq!(pnl_tone(-0.002), "neutral");
        assert_eq!(pnl_tone(0.01), "up");
        assert_eq!(pnl_tone(-0.01), "down");

        let mut row = crate::strategy::rotation::signal::RotationSignalRow {
            symbol: "ETH".into(),
            leg_a_symbol: "ETH".into(),
            leg_b_symbol: "ETH-USD".into(),
            direction: "longAShortB".into(),
            direction_label: "多A空B".into(),
            tradable: false,
            block_reasons: vec![],
            rank_score: 0.0,
            rate_a_1h_bps: 0.0,
            rate_b_1h_bps: 2.0,
            gross_spread_1h_bps: 2.0,
            gross_apr_pct: 20.0,
            net_apr_pct: 5.0,
            next_apr_pct: None,
            next_funding_time_ms: None,
            round_trip_fee_bps: 5.0,
            breakeven_hours: Some(3.0),
            floor_rate_warning: false,
            mark_px: 2000.0,
            safe_leverage: 3.0,
            corridor_pct: 2.0,
            close_corridor_pct: 1.0,
            upper_liq_px: 2040.0,
            lower_liq_px: 1960.0,
            target_notional_usd: 1000.0,
            target_qty: 0.5,
            basis_bps: Some(10.0),
            raw_basis_bps: Some(10.0),
            depth_cost_bps: Some(1.0),
            volume_24h_usd: Some(1e7),
            maker_leg_label: "A 腿 Maker".into(),
            recv_next_funding_ms: None,
            pay_next_funding_ms: None,
            elastic_tp_bps: 1.0,
            auto_hold_min: 5.0,
            auto_hold_max: 60.0,
            auto_maker_timeout_sec: 15.0,
            volume_score: 0.5,
            funding_score: 0.5,
            auto_depth_cap_bps: 5.0,
            expected_net_usd: 2.0,
            effective_cost_bps: 6.0,
            stress_cost_bps: 8.0,
            optimal_qty_ratio: 1.0,
            optimal_hold_hours: 6.0,
            diffusion_horizon_hours: 24.0,
            expected_net_bps: 20.0,
            has_fresh_book: true,
            is_active_holding: false,
            active_holding_notional_usd: None,
            active_holding_qty: None,
            active_effective_leverage: None,
        };

        // Tier 2: missing book > missing depth > economic > risk
        row.has_fresh_book = false;
        row.block_reasons = vec!["当前基差 350.0 bps 超过 300 bps 上限".into()];
        assert_eq!(classify_rotation_block_label(&row, true), "缺盘口");

        row.has_fresh_book = true;
        row.depth_cost_bps = None;
        assert_eq!(classify_rotation_block_label(&row, true), "深度缺");

        // Tier 3: zero gross APR > unfeasible > risk (even when risk reason is first!)
        row.depth_cost_bps = Some(1.0);
        row.gross_apr_pct = 0.0;
        assert_eq!(classify_rotation_block_label(&row, true), "无正差");

        row.gross_apr_pct = 20.0;
        assert_eq!(classify_rotation_block_label(&row, true), "无法回本");

        // Tier 4: scans ALL block_reasons (not just [0]) and maps corridor < min to 走廊不足
        row.block_reasons = vec![
            "净年化 2.0% < 门槛 5.0%".into(),
            "安全走廊 2.00% < 下限 3.00%".into(),
        ];
        assert_eq!(classify_rotation_block_label(&row, false), "走廊不足");

        row.block_reasons = vec![
            "净年化 2.0% < 门槛 5.0%".into(),
            "当前基差 350.0 bps 超过 300 bps 上限".into(),
        ];
        assert_eq!(classify_rotation_block_label(&row, false), "基差大");

        row.block_reasons = vec!["极端滑点 300.0 bps 超走廊偿付上限 150.0 bps".into()];
        assert_eq!(classify_rotation_block_label(&row, false), "超走廊");

        row.block_reasons = vec!["名义价值 5 USD < 最小下单 10 USD".into()];
        assert_eq!(classify_rotation_block_label(&row, false), "仓位小");

        row.block_reasons = vec!["净年化 2.0% < 门槛 5.0%".into()];
        assert_eq!(classify_rotation_block_label(&row, false), "年化低");

        row.block_reasons = vec!["其他未知风控规则".into()];
        assert_eq!(classify_rotation_block_label(&row, false), "风控拦截");
    }

    #[test]
    fn zero_trigger_spread_drops_to_tier_c_with_none_rates() {
        let auto_inst = make_test_spread_inst("spr-auto-zero", "auto");
        let mut entry = make_test_pool_entry("ZERO", 8.0, 8.0, true);
        entry.min_freq_per_day = 0.0;
        entry.sell_min_per_day = 0.0;
        entry.buy_min_per_day = 0.0;
        let pool = AutoPoolAnalysis {
            fees_bps: 0.0,
            min_upper_bps: 4.0,
            min_lower_bps: 4.0,
            window_hours: 24,
            total_pool: 1,
            ready_count: 1,
            warmup_count: 0,
            qualified_count: 1,
            entries: vec![entry],
        };
        let auto_cands = adapt_spread_auto_candidates_with_opts(
            &auto_inst,
            &pool,
            true,
            None,
            |_| 5.0,
            SpreadAdaptOpts::default(),
        );
        assert_eq!(auto_cands.len(), 1);
        assert_eq!(auto_cands[0].tier, "C");
        assert_eq!(auto_cands[0].status_label, "无触发");
        assert_eq!(auto_cands[0].expected_hold_hours, None);
        assert_eq!(auto_cands[0].r_vol, None);
        assert_eq!(auto_cands[0].r_profit, None);

        let manual_inst = make_test_spread_inst("spr-manual-zero", "manual");
        let analysis = crate::strategy::spread::premium::PremiumAnalysis {
            minutes: 60,
            samples: 120,
            midline: 0.0,
            upper: 8.0,
            lower: 8.0,
            min_trip_bps: crate::strategy::spread::premium::conservative_single_trip_bps(8.0, 8.0),
            trigger_per_day: vec![],
            warnings: vec![],
        };
        let manual_cand =
            adapt_spread_manual_candidate(&manual_inst, "ZERO", &analysis, true, None, 5.0);
        assert_eq!(manual_cand.tier, "C");
        assert_eq!(manual_cand.status_label, "无触发");
        assert_eq!(manual_cand.expected_hold_hours, None);
        assert_eq!(manual_cand.r_vol, None);
        assert_eq!(manual_cand.r_profit, None);
    }

    #[test]
    fn arbiter_profit_cutoff_never_collapses_small_positive_profit() {
        // $10,000 pair margin: $0.20/h (~17.5% APR) must have strictly positive cutoff
        // so $0.00/h breakeven candidates NEVER enter the top profit band.
        let cutoff_20c = arbiter_profit_cutoff(0.20, 10_000.0);
        assert!(cutoff_20c > 0.15 && cutoff_20c < 0.20, "got {cutoff_20c}");

        // Even tiny sub-penny positive profit ($0.005/h) keeps cutoff > 0.0.
        let cutoff_tiny = arbiter_profit_cutoff(0.005, 10_000.0);
        assert!(cutoff_tiny > 0.0 && cutoff_tiny < 0.005, "got {cutoff_tiny}");

        // Zero profit yields cutoff == 0.0 (Tier 3 breakeven+ turnover mode).
        assert_eq!(arbiter_profit_cutoff(0.0, 10_000.0), 0.0);
    }

    #[test]
    fn lease_yield_respects_tier1_small_profit_over_zero_profit_high_turnover() {
        let mgr = PairLeaseManager::new();
        let now = 1_700_000_000_000_i64;
        // Rotation has $0.20/h (~17.5% APR) on $10k margin, low turnover.
        mgr.update_top_bid_at(
            "acc-a",
            "acc-b",
            LeaseBidInput {
                strategy_id: "rot-1",
                kind: "rotation",
                symbol: "BTC",
                score: 0.20,
                vol_usd_per_h: 500.0,
                pair_margin_usd: 10_000.0,
                actionable_now: true,
            },
            now,
        );
        // Spread has $0.00/h breakeven, massive turnover.
        mgr.update_top_bid_at(
            "acc-a",
            "acc-b",
            LeaseBidInput {
                strategy_id: "spr-1",
                kind: "spread",
                symbol: "ETH",
                score: 0.0,
                vol_usd_per_h: 50_000.0,
                pair_margin_usd: 10_000.0,
                actionable_now: true,
            },
            now,
        );
        // Spread ($0.00/h) must yield to Rotation ($0.20/h).
        let err = mgr
            .try_acquire_pending_at(
                LeaseAcquireRequest {
                    acc_a: "acc-a",
                    acc_b: "acc-b",
                    strategy_id: "spr-1",
                    kind: "spread",
                    symbol: "ETH",
                    master_enabled: true,
                    record_only: false,
                },
                now + 100,
            )
            .expect_err("zero-profit spread must yield to positive-profit rotation");
        assert!(err.contains("预期时薪更高"), "unexpected yield msg: {err}");

        // Rotation ($0.20/h) must NOT yield to zero-profit Spread.
        let guard = mgr
            .try_acquire_pending_at(
                LeaseAcquireRequest {
                    acc_a: "acc-a",
                    acc_b: "acc-b",
                    strategy_id: "rot-1",
                    kind: "rotation",
                    symbol: "BTC",
                    master_enabled: true,
                    record_only: false,
                },
                now + 100,
            )
            .expect("positive-profit rotation must win lease");
        drop(guard);
    }

    #[test]
    fn lease_yield_tier2_similar_profit_uses_turnover_message() {
        let mgr = PairLeaseManager::new();
        let now = 1_700_000_000_000_i64;
        mgr.update_top_bid_at(
            "acc-a",
            "acc-b",
            LeaseBidInput {
                strategy_id: "rot-1",
                kind: "rotation",
                symbol: "BTC",
                score: 1.00,
                vol_usd_per_h: 1_000.0,
                pair_margin_usd: 2_000.0,
                actionable_now: true,
            },
            now,
        );
        mgr.update_top_bid_at(
            "acc-a",
            "acc-b",
            LeaseBidInput {
                strategy_id: "spr-1",
                kind: "spread",
                symbol: "ETH",
                score: 0.95,
                vol_usd_per_h: 5_000.0,
                pair_margin_usd: 2_000.0,
                actionable_now: true,
            },
            now,
        );
        let err = mgr
            .try_acquire_pending_at(
                LeaseAcquireRequest {
                    acc_a: "acc-a",
                    acc_b: "acc-b",
                    strategy_id: "rot-1",
                    kind: "rotation",
                    symbol: "BTC",
                    master_enabled: true,
                    record_only: false,
                },
                now + 100,
            )
            .expect_err("lower turnover in same profit band must yield");
        assert!(err.contains("成交量更高"), "expected Tier 2 turnover label, got: {err}");
    }

}
