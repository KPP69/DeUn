//! Pure 7-state finite state machine for `费率对冲轮换`.
//!
//! Zero I/O, zero network, zero side effects — every transition is a deterministic pure
//! function `(RotationState, RotationEvent, &RotationParams) -> (RotationState, Vec<RotationCommand>)`.
//!
//! Core safety invariants:
//! - Never auto-disables a strategy on error, rescue, or close (redline).
//! - Unhedged single-leg detection always transitions to `Reconciling` before resuming.
//! - Venue trading-bound errors (e.g. Arcus price band) transition to `Paused` for
//!   `ARCUS_BOUND_PAUSE_MINUTES` (`30` min) rather than spinning in a hot retry loop.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::strategy::funding::DirectionChoice;
use crate::strategy::rotation::corridor::CorridorPlan;
use crate::strategy::rotation::params::RotationParams;

/// Hedge size imbalance tolerance (`2%`) below which two legs are considered hedged.
pub const HEDGED_SIZE_TOLERANCE: f64 = 0.02;

/// Minimum hold duration (seconds) before early floating take-profit may trigger.
pub const TAKE_PROFIT_MIN_HOLD_SEC: i64 = 120;

/// Pause duration (minutes) when a venue returns a trading price-bound error.
pub const TRADING_BOUND_PAUSE_MINUTES: i64 = 30;

/// Multiplier for Funding-Cliff early profit-taking bypass before settlement.
pub const FUNDING_CLIFF_CAPTURE_MULT: f64 = 1.2;

/// Inputs for [`should_defer_for_settlement`].
#[derive(Clone, Copy, Debug)]
pub struct SettlementDeferInput {
    pub now_ms: i64,
    pub recv_next_funding_ms: Option<i64>,
    pub pay_next_funding_ms: Option<i64>,
    pub held_sec: i64,
    pub real_net_pnl_usd: f64,
    pub net_gain_bps: f64,
    pub next_settlement_carry_bps: Option<f64>,
}

/// True when a non-urgent exit should be deferred until the upcoming receiving
/// funding settlement (within [`SETTLEMENT_DEFER_WINDOW_MS`]).
///
/// Never defers when:
/// - The paying leg settles strictly before the receiving leg (split-clock guard).
/// - Position has been held `>= TAKE_PROFIT_MIN_HOLD_SEC` with `real_net_pnl_usd >= 0`
///   and `net_gain_bps >= 1.2 * next_settlement_carry_bps` (funding-cliff capture).
pub fn should_defer_for_settlement(input: &SettlementDeferInput) -> bool {
    let Some(recv_ms) = input.recv_next_funding_ms else {
        return false;
    };
    if recv_ms <= input.now_ms || (recv_ms - input.now_ms) > SETTLEMENT_DEFER_WINDOW_MS {
        return false;
    }
    if let Some(pay_ms) = input.pay_next_funding_ms {
        if pay_ms > input.now_ms && pay_ms < recv_ms {
            return false;
        }
    }
    if input.held_sec >= TAKE_PROFIT_MIN_HOLD_SEC
        && input.real_net_pnl_usd.is_finite()
        && input.real_net_pnl_usd >= 0.0
    {
        if let Some(carry_bps) = input.next_settlement_carry_bps {
            if carry_bps.is_finite()
                && carry_bps > 0.0
                && input.net_gain_bps.is_finite()
                && input.net_gain_bps >= FUNDING_CLIFF_CAPTURE_MULT * carry_bps
            {
                return false;
            }
        }
    }
    true
}

/// Window before the next funding settlement during which non-urgent closes are deferred
/// while the held position has positive carry (`5` minutes).
pub const SETTLEMENT_DEFER_WINDOW_MS: i64 = 5 * 60_000;

/// Severe negative gross APR threshold (%) that escalates funding-flip exit to `urgent = true`.
pub const SEVERE_NEGATIVE_APR_PCT: f64 = -20.0;

/// Persistence debounce (ms) for mild negative funding flips (`-20% <= gross APR < 0%`)
/// so transient 1-tick negative blips do not trigger unnecessary close churn (`60` seconds).
pub const MILD_NEG_DEBOUNCE_MS: i64 = 60_000;

/// Persistence cap (ms) for mild negative funding (`6` hours) before non-urgent Maker escape.
pub const MILD_NEG_PERSIST_EXIT_MS: i64 = 6 * 3_600_000;

/// Imminent settlement window (ms) before paying funding (`3` minutes).
pub const MILD_NEG_IMMINENT_MS: i64 = 3 * 60_000;

/// Approaching settlement window (ms) for Maker economic-gate exit (`10` minutes).
pub const MILD_NEG_APPROACH_MS: i64 = 10 * 60_000;

/// Severe extreme bleed threshold (%) that always escalates immediately to urgent IOC.
pub const EXTREME_NEGATIVE_APR_PCT: f64 = -50.0;

/// Hold duration threshold (seconds) for the `stale_yield_escape` escape valve (`5` hours).
pub const STALE_YIELD_ESCAPE_SEC: i64 = 5 * 3600;

/// Maximum minimum-hold lock (seconds) for breakeven `migration_switch` when carry decayed (`30` minutes).
pub const MIGRATION_DECAY_MIN_HOLD_CAP_SEC: i64 = 30 * 60;

/// Compute the cross-leg adverse basis stop-loss threshold (%):
/// `min(0.5 * corridor_pct, max(0.5, corridor_pct - protect_liq_buffer_pct))`.
pub fn adverse_basis_stop_pct(corridor_pct: f64, protect_liq_buffer_pct: f64) -> f64 {
    if !corridor_pct.is_finite() || corridor_pct <= 0.0 {
        return 0.5;
    }
    let buf = if protect_liq_buffer_pct.is_finite() && protect_liq_buffer_pct >= 0.0 {
        protect_liq_buffer_pct
    } else {
        1.0
    };
    (0.5 * corridor_pct).min((corridor_pct - buf).max(0.5))
}

/// Base per-symbol backoff duration (ms) after a stop-bleed/corridor loss (`15` minutes).
pub const SYMBOL_BACKOFF_BASE_MS: i64 = 15 * 60_000;

/// Per-symbol exponential backoff state (`15m -> 30m -> 60m -> 120m`).
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SymbolCooldown {
    pub consecutive_stops: u32,
    pub blocked_until_ms: i64,
}

/// 7-state lifecycle for one rotation strategy instance.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum RotationPhase {
    /// Flat on both legs; scanning `信号数据` for the best tradable symbol.
    #[default]
    Idle,
    /// Waiting on entry timing gate or executing open legs.
    Opening,
    /// Both legs hedged and active; monitoring corridor, protective TP/SL, funding, and hold time.
    Holding,
    /// Waiting on exit timing gate or executing close legs.
    Closing,
    /// Single-leg imbalance or orphan detected; flattening excess before returning to `Cooldown`.
    Reconciling,
    /// Temporarily paused (e.g. venue trading bound hit) until `resume_at_ms`.
    Paused,
    /// Post-close cooldown until `resume_at_ms` before scanning for the next cycle.
    Cooldown,
}

impl RotationPhase {
    pub fn label_cn(self) -> &'static str {
        match self {
            Self::Idle => "扫描中",
            Self::Opening => "建仓中",
            Self::Holding => "持仓监控",
            Self::Closing => "平仓中",
            Self::Reconciling => "单腿修复",
            Self::Paused => "暂停保护",
            Self::Cooldown => "冷却中",
        }
    }
}

/// Persisted runtime snapshot for one rotation strategy instance (stored in `rotation_state`).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RotationState {
    pub phase: RotationPhase,
    pub active_symbol: Option<String>,
    #[serde(default)]
    pub leg_a_symbol: Option<String>,
    #[serde(default)]
    pub leg_b_symbol: Option<String>,
    #[serde(default)]
    pub close_urgent: bool,
    pub direction: Option<DirectionChoice>,
    pub anchor_px: Option<f64>,
    pub safe_leverage: Option<f64>,
    pub target_qty: Option<f64>,
    pub opened_at_ms: Option<i64>,
    pub wait_started_ms: Option<i64>,
    pub resume_at_ms: Option<i64>,
    pub last_reason: Option<String>,
    pub cycle_count: u64,
    #[serde(default)]
    pub accrued_funding_usd: f64,
    /// REST-reconciled settled funding cash (USD) used to gate voluntary profit/breakeven exits.
    /// `None` until REST funding ledger reconciliation succeeds for the active cycle.
    #[serde(default)]
    pub ledger_funding_usd: Option<f64>,
    /// Per-leg REST-reconciled settled funding cash (USD), tracked separately so a faster
    /// leg's settlement (e.g. 1h) never overwrites or wipes a slower unsettled leg (e.g. 8h).
    #[serde(default)]
    pub ledger_funding_a_usd: Option<f64>,
    #[serde(default)]
    pub ledger_funding_b_usd: Option<f64>,
    /// Timestamp (epoch ms) of the last successful REST funding ledger reconciliation.
    #[serde(default)]
    pub last_ledger_reconcile_ms: Option<i64>,
    /// Per-leg last settled funding timestamp (epoch ms) so a 1h leg's settlement
    /// never resets an 8h paying leg's unpaid liability accrual clock.
    #[serde(default)]
    pub last_settled_ms_a: Option<i64>,
    #[serde(default)]
    pub last_settled_ms_b: Option<i64>,
    /// Timestamp (epoch ms) when mild negative funding (`-20% <= gross APR < 0%`) was first
    /// continuously observed during `Holding`, cleared whenever carry returns `>= 0%`.
    #[serde(default)]
    pub mild_neg_since_ms: Option<i64>,
    /// Realized entry fee (USD, signed: `0.0` for zero-fee venues, negative for maker rebates)
    /// recorded when opening fills complete so manual/close settlement uses exact `entry + exit`.
    #[serde(default)]
    pub entry_fee_usd: Option<f64>,
    /// Submitted close order `client_order_id`s for the active cycle (exact fee attribution).
    #[serde(default)]
    pub close_cloids: Vec<String>,
    #[serde(default)]
    pub last_funding_bucket: Option<i64>,
    #[serde(default)]
    pub last_funding_ts_ms: Option<i64>,
    #[serde(default)]
    pub closed_tranche_notional_usd: f64,
    #[serde(default)]
    pub closed_tranche_fee_usd: f64,
    #[serde(default)]
    pub closed_tranche_pnl_usd: f64,
    /// Canonical short machine key for the active close (e.g. `negative_funding`, `corridor_breach`),
    /// kept separate from human-readable `last_reason` so multi-tick Closing preserves both.
    #[serde(default)]
    pub close_reason: Option<String>,
    /// Locked maximum hold duration (minutes) captured when the cycle enters `Holding`,
    /// preventing mid-hold unfeasibility (`optimal_hold_hours == 0`) from collapsing the cap to 12m.
    #[serde(default)]
    pub locked_hold_max_min: Option<f64>,
    /// Optional per-leg slippage ceiling (bps) for profit-taking closes (`omega_elastic_tp`)
    /// so thin books never get swept worse than the profit cushion that triggered the exit.
    #[serde(default)]
    pub close_slippage_cap_bps: Option<f64>,
    /// Set by executor before `CloseCompleted` when the closed cycle realized net PnL < 0.
    #[serde(default)]
    pub last_close_loss_exit: bool,
    /// Per-symbol exponential backoff after stop-bleed/corridor exits (15m -> 30m -> 60m -> 120m).
    #[serde(default)]
    pub symbol_cooldowns: HashMap<String, SymbolCooldown>,
    /// True when a prior cycle's close accounting failed fail-closed validation (`!pnl_valid`)
    /// until cleared by a clean flat post-grace REST reconcile or manual re-enable.
    #[serde(default)]
    pub unreconciled_pnl: bool,
    /// Persistent fee-drift warning when realized fees deviate materially from configured fees
    /// across 2+ consecutive fills (surfaced in UI, never mutates user-configured account fees).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fee_drift_warning: Option<String>,
}

/// Settled accounting totals for manually closing a rotation strategy, preserving
/// any previously accumulated partial-close tranches (`closed_tranche_*`) and accrued funding.
#[derive(Clone, Debug, PartialEq)]
pub struct SettledRotationManualClose {
    pub opened_at: i64,
    pub symbol: String,
    pub notional_usd: f64,
    pub fee_usd: f64,
    pub price_pnl_usd: f64,
    pub accrued_funding_usd: f64,
    pub net_pnl_usd: f64,
}

impl RotationState {
    /// Reset all per-cycle accounting, funding, and tranche accumulators cleanly so no stale
    /// values can leak across cycles or recovery paths.
    pub fn reset_cycle_fields(&mut self) {
        self.accrued_funding_usd = 0.0;
        self.ledger_funding_usd = None;
        self.ledger_funding_a_usd = None;
        self.ledger_funding_b_usd = None;
        self.last_ledger_reconcile_ms = None;
        self.last_settled_ms_a = None;
        self.last_settled_ms_b = None;
        self.mild_neg_since_ms = None;
        self.entry_fee_usd = None;
        self.close_cloids.clear();
        self.last_funding_bucket = None;
        self.last_funding_ts_ms = None;
        self.closed_tranche_notional_usd = 0.0;
        self.closed_tranche_fee_usd = 0.0;
        self.closed_tranche_pnl_usd = 0.0;
        self.locked_hold_max_min = None;
        self.close_slippage_cap_bps = None;
        self.last_close_loss_exit = false;
    }

    /// True if `symbol` is currently in exponential backoff cooldown at `now_ms`.
    pub fn is_symbol_cooled_down(&self, symbol: &str, now_ms: i64) -> bool {
        let key = symbol.to_uppercase();
        self.symbol_cooldowns
            .get(&key)
            .is_some_and(|c| c.blocked_until_ms > now_ms)
    }

    pub fn settle_manual_close(
        state: Option<&Self>,
        fallback_notional: f64,
        exit_fee_usd: f64,
        realized_pnl: f64,
        inst_created_at: i64,
        fallback_symbol: &str,
        now: i64,
    ) -> SettledRotationManualClose {
        let opened_at = state
            .and_then(|s| s.opened_at_ms)
            .unwrap_or(inst_created_at)
            .min(now);
        let accrued_funding_usd = state
            .map(|s| s.accrued_funding_usd)
            .filter(|v| v.is_finite())
            .unwrap_or(0.0);
        let tranche_notional = state
            .map(|s| s.closed_tranche_notional_usd)
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(0.0);
        let tranche_fee = state
            .map(|s| s.closed_tranche_fee_usd)
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(0.0);
        let tranche_pnl = state
            .map(|s| s.closed_tranche_pnl_usd)
            .filter(|v| v.is_finite())
            .unwrap_or(0.0);
        let recorded_entry_fee = state
            .and_then(|s| s.entry_fee_usd)
            .filter(|v| v.is_finite());
        let notional_usd = tranche_notional + fallback_notional;
        let two_way_fee = match recorded_entry_fee {
            Some(ef) => {
                // When prior partial closes already booked their proportional entry fee
                // into `tranche_fee`, prorate `ef` to the remaining manual-close share
                // so the entry fee is not double-counted.
                let entry_share = if tranche_fee > 0.0 && notional_usd > 0.0 {
                    ef * (fallback_notional / notional_usd).clamp(0.0, 1.0)
                } else {
                    ef
                };
                entry_share + exit_fee_usd
            }
            None => exit_fee_usd * 2.0,
        };
        let fee_usd = tranche_fee + two_way_fee;
        let price_pnl_usd = tranche_pnl + realized_pnl;
        let net_pnl_usd = price_pnl_usd + accrued_funding_usd - fee_usd;
        let symbol = state
            .and_then(|s| s.active_symbol.clone())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| fallback_symbol.to_string());
        SettledRotationManualClose {
            opened_at,
            symbol,
            notional_usd,
            fee_usd,
            price_pnl_usd,
            accrued_funding_usd,
            net_pnl_usd,
        }
    }
}

/// Source of close PnL valuation used to gate voluntary profit/breakeven exits.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ClosePnlSource {
    /// Computed from live L2 orderbook VWAP (long -> bids, short -> asks) minus taker exit fees.
    ExecutableL2,
    /// Fallback using exchange mark-price unrealized PnL (cannot trigger voluntary exits).
    #[default]
    MarkPriceFallback,
}

/// Live position summary observed from both legs.
#[derive(Clone, Copy, Debug, Default)]
pub struct ObservedLegs {
    /// Signed quantity on Leg A (+long, -short, 0 flat).
    pub qty_a: f64,
    /// Signed quantity on Leg B (+long, -short, 0 flat).
    pub qty_b: f64,
    /// Combined unrealized PnL (USD) across both legs.
    pub unrealized_pnl_usd: f64,
    /// Current mark price of the active symbol.
    pub mark_px: f64,
    /// Estimated round-trip execution cost in USD (fees + depth).
    pub est_round_trip_cost_usd: f64,
    /// Accrued funding PnL (USD) accumulated during the current holding cycle (UI preview).
    pub accrued_funding_usd: f64,
    /// REST-settled funding cash (USD). When `Some`, voluntary profit/breakeven exits gate on
    /// settled funding rather than linear accrued preview so phantom funding cannot trigger exits.
    pub settled_funding_usd: Option<f64>,
    /// Optional Ω fee-elastic early profit-taking threshold in bps (`G_target(C_rt)`).
    /// When `Some`, triggers urgent immediate `omega_elastic_tp` once `held_sec >= 120` and
    /// executable L2 close valuation is available and meets threshold.
    pub elastic_tp_bps: Option<f64>,
    /// Next funding settlement timestamp (epoch ms) of the paying leg, if known.
    pub pay_next_funding_ms: Option<i64>,
    /// Expected single-settlement net carry (bps) at the next receiving settlement.
    pub next_settlement_carry_bps: Option<f64>,
    /// Auto-derived minimum hold duration (minutes); defaults to 60m when `None`.
    pub auto_hold_min: Option<f64>,
    /// Auto-derived maximum hold duration (minutes); defaults to 120m when `None`.
    pub auto_hold_max: Option<f64>,
    /// True when close PnL is backed by fresh executable L2 orderbook depth (VWAP bids/asks).
    /// All voluntary profit/breakeven exits MUST fail-closed when `false`.
    pub has_executable_close_pnl: bool,
    /// Provenance of close PnL valuation (`ExecutableL2` vs `MarkPriceFallback`).
    pub close_pnl_source: ClosePnlSource,
    /// Executable net close PnL (USD) excluding funding:
    /// sum of per-leg `(close_vwap - entry_px) * signed_qty` minus taker exit fees and `entry_fee_usd`.
    pub executable_close_pnl_usd: Option<f64>,
    /// Executable gross close price PnL (USD) before fees (`pnl_a + pnl_b` from live L2 VWAP).
    pub executable_close_gross_pnl_usd: Option<f64>,
    /// Cross-leg adverse basis divergence (%) relative to entry/mid for `adverse_basis_stop`.
    pub adverse_basis_pct: Option<f64>,
    /// True when the pair arbiter confirmed a strictly superior rival strategy bid
    /// (sustained >= 12s, >15% hysteresis, outside 180s cooldown) requesting a breakeven yield.
    pub arbiter_preempt_justified: bool,
}

impl ObservedLegs {
    pub fn both_flat(&self, step_a: f64, step_b: f64) -> bool {
        let eps_a = step_a.max(1e-9);
        let eps_b = step_b.max(1e-9);
        self.qty_a.abs() < eps_a && self.qty_b.abs() < eps_b
    }

    /// True if both legs are non-zero, opposite sign, and within `HEDGED_SIZE_TOLERANCE`.
    pub fn is_hedged(&self, step_a: f64, step_b: f64) -> bool {
        let eps_a = step_a.max(1e-9);
        let eps_b = step_b.max(1e-9);
        if self.qty_a.abs() < eps_a || self.qty_b.abs() < eps_b {
            return false;
        }
        if self.qty_a.signum() == self.qty_b.signum() {
            return false;
        }
        let max_q = self.qty_a.abs().max(self.qty_b.abs());
        let diff = (self.qty_a.abs() - self.qty_b.abs()).abs();
        diff / max_q <= HEDGED_SIZE_TOLERANCE
    }
}

/// Events fed into the pure rotation state machine.
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum RotationEvent {
    /// A best candidate symbol was selected while `Idle`.
    CandidateSelected {
        now_ms: i64,
        symbol: String,
        leg_a_symbol: String,
        leg_b_symbol: String,
        direction: DirectionChoice,
        anchor_px: f64,
        safe_leverage: f64,
        target_qty: f64,
    },
    /// Open execution succeeded and both legs are hedged.
    OpenCompleted {
        now_ms: i64,
        anchor_px: f64,
        filled_qty: f64,
    },
    /// Open execution aborted with both legs flat (no fill or clean rollback).
    OpenAborted { now_ms: i64, reason: String },
    /// Periodic holding tick with live positions, corridor plan, and current APR / funding state.
    HoldingTick {
        now_ms: i64,
        legs: ObservedLegs,
        step_a: f64,
        step_b: f64,
        corridor: Option<CorridorPlan>,
        current_gross_apr_pct: Option<f64>,
        current_net_apr_pct: Option<f64>,
        next_funding_time_ms: Option<i64>,
        switch_migration_justified: bool,
    },
    /// Abort a non-urgent voluntary close and return to `Holding` when executable L2
    /// close valuation no longer satisfies voluntary exit criteria.
    RevertClosingToHolding { now_ms: i64, reason: String },
    /// Close execution finished and both legs are flat.
    CloseCompleted { now_ms: i64, reason: String },
    /// Single-leg imbalance or orphan detected in any active phase.
    ImbalanceDetected { now_ms: i64, reason: String },
    /// Reconcile finished flattening excess leg.
    ReconcileCompleted { now_ms: i64, reason: String },
    /// Venue rejected order with a trading price-bound error.
    TradingBoundHit { now_ms: i64, reason: String },
    /// Timer tick (checks `Paused` / `Cooldown` expiry).
    TimerTick { now_ms: i64 },
}

/// High-level commands returned by the pure transition function for `exec.rs` to perform.
#[derive(Clone, Debug, PartialEq)]
pub enum RotationCommand {
    /// Emit a Chinese status log under source `"策略"`.
    Log(String),
    /// Begin open execution for `(symbol, direction, target_qty, safe_leverage)`.
    StartOpen {
        symbol: String,
        direction: DirectionChoice,
        target_qty: f64,
        safe_leverage: f64,
    },
    /// Synchronize protective TP/SL orders on both legs.
    SyncProtect,
    /// Begin close execution for the active symbol (`urgent == true` bypasses exit timing wait).
    StartClose { reason: String, urgent: bool },
    /// Flatten excess single-leg exposure.
    ReconcileOrphan { reason: String },
    /// Record a completed cycle to `rotation_cycles`.
    RecordCycle { reason: String },
}

/// Pure transition function: `(state, event, params) -> (next_state, commands)`.
pub fn step(
    state: &RotationState,
    event: RotationEvent,
    params: &RotationParams,
) -> (RotationState, Vec<RotationCommand>) {
    let mut next = state.clone();
    let mut cmds = Vec::new();

    match event {
        RotationEvent::TradingBoundHit { now_ms, reason } => {
            next.phase = RotationPhase::Paused;
            next.resume_at_ms = Some(now_ms + TRADING_BOUND_PAUSE_MINUTES * 60_000);
            next.last_reason = Some(reason.clone());
            cmds.push(RotationCommand::Log(format!(
                "触发交易所价格边界保护，暂停 {} 分钟: {reason}",
                TRADING_BOUND_PAUSE_MINUTES
            )));
        }

        RotationEvent::ImbalanceDetected { now_ms, reason } => {
            next.phase = RotationPhase::Reconciling;
            next.wait_started_ms = Some(now_ms);
            next.last_reason = Some(reason.clone());
            cmds.push(RotationCommand::ReconcileOrphan { reason });
        }

        RotationEvent::ReconcileCompleted { now_ms, reason } => {
            let had_active =
                next.phase == RotationPhase::Reconciling && next.active_symbol.is_some();
            if let Some(sym) = next.active_symbol.clone() {
                let key = sym.to_uppercase();
                let entry = next.symbol_cooldowns.entry(key).or_default();
                entry.consecutive_stops = entry.consecutive_stops.saturating_add(1);
                let shift = entry.consecutive_stops.saturating_sub(1).min(3);
                let backoff_ms = SYMBOL_BACKOFF_BASE_MS.saturating_mul(1i64 << shift);
                entry.blocked_until_ms = now_ms.saturating_add(backoff_ms);
            }
            next.phase = RotationPhase::Cooldown;
            next.active_symbol = None;
            next.leg_a_symbol = None;
            next.leg_b_symbol = None;
            next.close_urgent = false;
            next.close_reason = None;
            next.direction = None;
            next.anchor_px = None;
            next.target_qty = None;
            next.opened_at_ms = None;
            next.wait_started_ms = None;
            next.reset_cycle_fields();
            if had_active {
                next.cycle_count = next.cycle_count.saturating_add(1);
            }
            next.resume_at_ms = Some(now_ms.saturating_add((params.cooldown_seconds.clamp(0.0, 86_400.0) * 1000.0) as i64));
            next.last_reason = Some(reason.clone());
            cmds.push(RotationCommand::Log(format!(
                "单腿修复完成，进入冷却: {reason}"
            )));
        }

        RotationEvent::TimerTick { now_ms } => {
            if matches!(next.phase, RotationPhase::Paused | RotationPhase::Cooldown) {
                let expired = match next.resume_at_ms {
                    Some(resume_at) => now_ms >= resume_at,
                    // `Paused` with `resume_at_ms == None` is an indefinite fail-closed pause
                    // requiring manual intervention; never auto-resume on TimerTick.
                    None => next.phase == RotationPhase::Cooldown,
                };
                if expired {
                    let prev = next.phase;
                    next.resume_at_ms = None;
                    if prev == RotationPhase::Paused && next.active_symbol.is_some() {
                        next.phase = RotationPhase::Reconciling;
                        next.wait_started_ms = Some(now_ms);
                        next.last_reason = Some("暂停保护结束，恢复单腿修复检查".into());
                    } else {
                        next.phase = RotationPhase::Idle;
                        next.reset_cycle_fields();
                        next.last_reason = Some(format!("{}结束，恢复扫描", prev.label_cn()));
                    }
                }
            }
        }

        RotationEvent::CandidateSelected {
            now_ms,
            symbol,
            leg_a_symbol,
            leg_b_symbol,
            direction,
            anchor_px,
            safe_leverage,
            target_qty,
        } => {
            if next.phase == RotationPhase::Idle {
                next.phase = RotationPhase::Opening;
                next.active_symbol = Some(symbol.clone());
                next.leg_a_symbol = Some(leg_a_symbol);
                next.leg_b_symbol = Some(leg_b_symbol);
                next.close_urgent = false;
                next.close_reason = None;
                next.direction = Some(direction);
                next.anchor_px = Some(anchor_px);
                next.safe_leverage = Some(safe_leverage);
                next.target_qty = Some(target_qty);
                next.wait_started_ms = Some(now_ms);
                next.reset_cycle_fields();
                next.last_reason =
                    Some(format!("锁定最优标的 {symbol} ({})", direction.label_cn()));
                cmds.push(RotationCommand::StartOpen {
                    symbol,
                    direction,
                    target_qty,
                    safe_leverage,
                });
            }
        }

        RotationEvent::OpenCompleted {
            now_ms,
            anchor_px,
            filled_qty,
        } => {
            if next.phase == RotationPhase::Opening {
                next.phase = RotationPhase::Holding;
                next.anchor_px = Some(anchor_px);
                next.target_qty = Some(filled_qty);
                next.opened_at_ms = Some(now_ms);
                next.wait_started_ms = None;
                next.reset_cycle_fields();
                next.last_reason = Some("双腿建仓完成，进入持仓监控".into());
                if params.protect_orders {
                    cmds.push(RotationCommand::SyncProtect);
                }
            }
        }

        RotationEvent::OpenAborted { now_ms, reason } => {
            if next.phase == RotationPhase::Opening {
                next.phase = RotationPhase::Cooldown;
                next.active_symbol = None;
                next.leg_a_symbol = None;
                next.leg_b_symbol = None;
                next.close_urgent = false;
                next.close_reason = None;
                next.direction = None;
                next.anchor_px = None;
                next.target_qty = None;
                next.wait_started_ms = None;
                next.reset_cycle_fields();
                next.resume_at_ms = Some(
                    now_ms.saturating_add((params.cooldown_seconds.clamp(10.0, 86_400.0) * 1000.0) as i64),
                );
                next.last_reason = Some(reason.clone());
                cmds.push(RotationCommand::Log(format!(
                    "建仓中止，进入冷却: {reason}"
                )));
            }
        }

        RotationEvent::HoldingTick {
            now_ms,
            legs,
            step_a,
            step_b,
            corridor,
            current_gross_apr_pct,
            current_net_apr_pct,
            next_funding_time_ms,
            switch_migration_justified,
        } => {
            if next.phase != RotationPhase::Holding {
                return (next, cmds);
            }
            // 1. Check live position integrity first.
            if legs.both_flat(step_a, step_b) {
                next.phase = RotationPhase::Cooldown;
                next.active_symbol = None;
                next.leg_a_symbol = None;
                next.leg_b_symbol = None;
                next.close_urgent = false;
                next.close_reason = None;
                next.direction = None;
                next.anchor_px = None;
                next.target_qty = None;
                next.opened_at_ms = None;
                next.wait_started_ms = None;
                next.reset_cycle_fields();
                next.cycle_count += 1;
                next.resume_at_ms = Some(
                    now_ms.saturating_add((params.cooldown_seconds.clamp(0.0, 86_400.0) * 1000.0) as i64),
                );
                next.last_reason = Some("持仓已归零（可能触发保护单），进入冷却".into());
                cmds.push(RotationCommand::RecordCycle {
                    reason: "external_flat".into(),
                });
                return (next, cmds);
            }
            if !legs.is_hedged(step_a, step_b) {
                next.phase = RotationPhase::Reconciling;
                next.wait_started_ms = Some(now_ms);
                let reason = format!(
                    "持仓失衡 (A={:.6}, B={:.6})，触发单腿修复",
                    legs.qty_a, legs.qty_b
                );
                next.last_reason = Some(reason.clone());
                cmds.push(RotationCommand::ReconcileOrphan { reason });
                return (next, cmds);
            }

            let held_sec = next
                .opened_at_ms
                .map(|t| (now_ms - t).max(0) / 1000)
                .unwrap_or(0);
            let hold_min_m = legs
                .auto_hold_min
                .filter(|v| v.is_finite() && *v >= 1.0)
                .unwrap_or(60.0);
            if next.locked_hold_max_min.is_none() {
                if let Some(v) = legs
                    .auto_hold_max
                    .filter(|v| v.is_finite() && *v >= hold_min_m && *v >= 30.0)
                {
                    next.locked_hold_max_min = Some(v);
                }
            }
            let hold_max_m = next
                .locked_hold_max_min
                .or_else(|| legs.auto_hold_max.filter(|v| v.is_finite() && *v >= hold_min_m))
                .unwrap_or(120.0)
                .max(hold_min_m);
            let min_hold_sec = (hold_min_m * 60.0) as i64;
            let _ = hold_max_m;

            // 2. Urgent corridor breach exit (bypasses settlement defer & min_hold).
            if let Some(plan) = corridor {
                if crate::strategy::rotation::corridor::is_close_corridor_breached(
                    legs.mark_px,
                    &plan,
                ) {
                    next.phase = RotationPhase::Closing;
                    next.close_urgent = true;
                    next.wait_started_ms = Some(now_ms);
                    let detail = format!(
                        "价格触及平仓走廊 (mark={:.4}, [{:.4}, {:.4}])",
                        legs.mark_px, plan.lower_close_px, plan.upper_close_px
                    );
                    next.last_reason = Some(detail);
                    next.close_reason = Some("corridor_breach".into());
                    cmds.push(RotationCommand::StartClose {
                        reason: "corridor_breach".into(),
                        urgent: true,
                    });
                    return (next, cmds);
                }
            }

            // 2b. Hard Exit 2: Cross-leg adverse basis divergence stop-loss (`urgent: true`, 0 backoff).
            if let (Some(plan), Some(adv_pct)) = (
                corridor,
                legs.adverse_basis_pct.filter(|v| v.is_finite() && *v > 0.0),
            ) {
                let stop_pct = adverse_basis_stop_pct(plan.corridor_pct, params.protect_liq_buffer_pct);
                if adv_pct >= stop_pct {
                    next.phase = RotationPhase::Closing;
                    next.close_urgent = true;
                    next.wait_started_ms = Some(now_ms);
                    next.last_reason = Some(format!(
                        "跨所逆向基差扩大 ({adv_pct:.2}% >= {stop_pct:.2}%)，紧急吃单止损"
                    ));
                    next.close_reason = Some("adverse_basis_stop".into());
                    cmds.push(RotationCommand::StartClose {
                        reason: "adverse_basis_stop".into(),
                        urgent: true,
                    });
                    return (next, cmds);
                }
            }

            // 3. Real net PnL using REST-settled funding when provided (`Some(v)`, preventing
            //    phantom linear accrual from firing premature voluntary exits; `None` falls back to
            //    `accrued_funding_usd` when no ledger context is supplied) and executable L2 close
            //    PnL when backed by live orderbook depth (falling back to mark-price uPnL minus est cost).
            let exit_funding_usd = legs
                .settled_funding_usd
                .filter(|v| v.is_finite())
                .unwrap_or_else(|| {
                    if legs.accrued_funding_usd.is_finite() {
                        legs.accrued_funding_usd
                    } else {
                        0.0
                    }
                });
            let notional = legs.qty_a.abs() * legs.mark_px;
            let buffer_usd = notional * (params.tp_buffer_bps / 10_000.0);
            let l2_verified = legs.has_executable_close_pnl
                && legs.executable_close_pnl_usd.is_some_and(f64::is_finite);
            let net_after_costs_usd = match (l2_verified, legs.executable_close_pnl_usd) {
                (true, Some(exec_pnl)) => exec_pnl + exit_funding_usd,
                _ => legs.unrealized_pnl_usd + exit_funding_usd - legs.est_round_trip_cost_usd,
            };
            let real_net_pnl = net_after_costs_usd - buffer_usd;
            let net_gain_bps = if notional > 0.0 {
                (net_after_costs_usd / notional) * 10_000.0
            } else {
                0.0
            };

            // 4. Hard Exit 3: Settlement-aware & cost-aware funding reversal stop-bleed:
            //    - Severe bleed (gross APR < -20%): immediate IOC if < -50% or paying within 10m
            //      (or clock unknown), else non-urgent Maker first while time permits.
            //    - Mild flip (-20% <= gross APR < 0%): NEVER fire urgent IOC outside <= 3m before
            //      paying settlement; compare next-settlement cash bleed vs marginal close cost
            //      so we never burn 28 bps IOC to dodge a 0.2 bps funding tick.
            if let Some(g) = current_gross_apr_pct.filter(|v| v.is_finite()) {
                let tau_pay_ms = legs
                    .pay_next_funding_ms
                    .filter(|&t| t > now_ms)
                    .map(|t| t.saturating_sub(now_ms));
                let hourly_bleed_usd = if notional > 0.0 {
                    notional * (g.abs() / 100.0) / 8_760.0
                } else {
                    0.0
                };
                let carry_bleed_usd = legs
                    .next_settlement_carry_bps
                    .filter(|v| v.is_finite() && *v < 0.0)
                    .map(|bps| notional * (-bps) / 10_000.0)
                    .unwrap_or(0.0);
                let next_pay_loss_usd = hourly_bleed_usd.max(carry_bleed_usd);
                let marginal_close_cost_usd = 0.5 * legs.est_round_trip_cost_usd.max(0.0);

                if g < SEVERE_NEGATIVE_APR_PCT {
                    let urgent = g < EXTREME_NEGATIVE_APR_PCT
                        || tau_pay_ms.is_none_or(|t| t <= MILD_NEG_APPROACH_MS);
                    next.mild_neg_since_ms = None;
                    next.phase = RotationPhase::Closing;
                    next.close_urgent = urgent;
                    next.wait_started_ms = Some(now_ms);
                    next.last_reason = Some(if urgent {
                        format!("实时费率差严重倒贴 ({g:.1}%)，紧急平仓止血")
                    } else {
                        format!("实时费率差严重倒贴 ({g:.1}%)，距结算尚早先挂单平滑离场")
                    });
                    next.close_reason = Some("negative_funding".into());
                    cmds.push(RotationCommand::StartClose {
                        reason: "negative_funding".into(),
                        urgent,
                    });
                    return (next, cmds);
                } else if g < 0.0 {
                    let since = *next.mild_neg_since_ms.get_or_insert(now_ms);
                    let elapsed = now_ms.saturating_sub(since);
                    let free_maker_exit = l2_verified && real_net_pnl >= 0.0;
                    let bleed_beats_close =
                        next_pay_loss_usd > 0.0 && next_pay_loss_usd >= marginal_close_cost_usd;

                    if let Some(tau) = tau_pay_ms {
                        if tau <= MILD_NEG_IMMINENT_MS && bleed_beats_close {
                            next.mild_neg_since_ms = None;
                            next.phase = RotationPhase::Closing;
                            next.close_urgent = true;
                            next.wait_started_ms = Some(now_ms);
                            next.last_reason = Some(format!(
                                "临近扣费结算且单次倒贴 ({:.3} USD) 高于平仓成本，结算前快平止血",
                                next_pay_loss_usd
                            ));
                            next.close_reason = Some("negative_funding".into());
                            cmds.push(RotationCommand::StartClose {
                                reason: "negative_funding".into(),
                                urgent: true,
                            });
                            return (next, cmds);
                        } else if tau <= MILD_NEG_APPROACH_MS
                            && elapsed >= MILD_NEG_DEBOUNCE_MS
                            && (free_maker_exit || bleed_beats_close)
                        {
                            next.mild_neg_since_ms = None;
                            next.phase = RotationPhase::Closing;
                            next.close_urgent = false;
                            next.wait_started_ms = Some(now_ms);
                            next.last_reason = Some(
                                "轻度负费率临近结算，挂单平滑离场".to_string(),
                            );
                            next.close_reason = Some("negative_funding".into());
                            cmds.push(RotationCommand::StartClose {
                                reason: "negative_funding".into(),
                                urgent: false,
                            });
                            return (next, cmds);
                        } else if elapsed >= MILD_NEG_DEBOUNCE_MS
                            && (free_maker_exit || elapsed >= MILD_NEG_PERSIST_EXIT_MS)
                        {
                            next.mild_neg_since_ms = None;
                            next.phase = RotationPhase::Closing;
                            next.close_urgent = false;
                            next.wait_started_ms = Some(now_ms);
                            next.last_reason = Some(if free_maker_exit {
                                "轻度负费率已达保本线，挂单无痛离场".to_string()
                            } else {
                                "轻度负费率持续超过 6 小时，挂单平滑退出".to_string()
                            });
                            next.close_reason = Some("negative_funding".into());
                            cmds.push(RotationCommand::StartClose {
                                reason: "negative_funding".into(),
                                urgent: false,
                            });
                            return (next, cmds);
                        }
                    } else if elapsed >= MILD_NEG_DEBOUNCE_MS
                        && (free_maker_exit || elapsed >= MILD_NEG_PERSIST_EXIT_MS)
                    {
                        next.mild_neg_since_ms = None;
                        next.phase = RotationPhase::Closing;
                        next.close_urgent = false;
                        next.wait_started_ms = Some(now_ms);
                        next.last_reason = Some(if free_maker_exit {
                            "轻度负费率已达保本线，挂单无痛离场".to_string()
                        } else {
                            "轻度负费率持续超过 6 小时，挂单平滑退出".to_string()
                        });
                        next.close_reason = Some("negative_funding".into());
                        cmds.push(RotationCommand::StartClose {
                            reason: "negative_funding".into(),
                            urgent: false,
                        });
                        return (next, cmds);
                    }
                } else {
                    next.mild_neg_since_ms = None;
                }
            }

            // 5. Settlement-aware defer for positive carry within 5m of next funding settlement.
            if current_gross_apr_pct.is_some_and(|g| g > 0.0)
                && should_defer_for_settlement(&SettlementDeferInput {
                    now_ms,
                    recv_next_funding_ms: next_funding_time_ms,
                    pay_next_funding_ms: legs.pay_next_funding_ms,
                    held_sec,
                    real_net_pnl_usd: real_net_pnl,
                    net_gain_bps,
                    next_settlement_carry_bps: legs.next_settlement_carry_bps,
                })
            {
                if params.protect_orders {
                    cmds.push(RotationCommand::SyncProtect);
                }
                return (next, cmds);
            }

            // 6. Fast take-profit (only after TAKE_PROFIT_MIN_HOLD_SEC = 120s and L2 verified):
            //    - Explicit user threshold (`take_profit_min_usd > 0`): strictly respected.
            //    - Auto mode (`take_profit_min_usd <= 0`): wire fee-elastic `elastic_tp_bps`
            //      with hard `real_net_pnl >= 0.0` floor so small accounts rotate out fast on profit.
            let explicit_tp_hit =
                params.take_profit_min_usd > 0.0 && real_net_pnl >= params.take_profit_min_usd;
            let elastic_tp_hit = params.take_profit_min_usd <= 0.0
                && real_net_pnl >= 0.0
                && legs
                    .elastic_tp_bps
                    .is_some_and(|tp| tp.is_finite() && tp > 0.0 && net_gain_bps >= tp);
            if l2_verified
                && held_sec >= TAKE_PROFIT_MIN_HOLD_SEC
                && (explicit_tp_hit || elastic_tp_hit)
            {
                next.phase = RotationPhase::Closing;
                next.close_urgent = false;
                next.wait_started_ms = Some(now_ms);
                let detail = if explicit_tp_hit {
                    format!(
                        "触发浮盈止盈 (净浮盈 {:.2} USD >= {:.2} USD)",
                        real_net_pnl, params.take_profit_min_usd
                    )
                } else {
                    format!(
                        "触发弹性浮盈止盈 (净收益 {:.1} bps >= {:.1} bps，净浮盈 {:.2} USD)",
                        net_gain_bps,
                        legs.elastic_tp_bps.unwrap_or(0.0),
                        real_net_pnl
                    )
                };
                next.last_reason = Some(detail);
                next.close_reason = Some("take_profit".into());
                cmds.push(RotationCommand::StartClose {
                    reason: "take_profit".into(),
                    urgent: false,
                });
                return (next, cmds);
            }

            // 7. Cross-strategy breakeven preemption (`arbiter_preempt`, strictly Net PnL >= 0):
            if l2_verified
                && held_sec >= TAKE_PROFIT_MIN_HOLD_SEC
                && legs.arbiter_preempt_justified
                && real_net_pnl >= 0.0
            {
                next.phase = RotationPhase::Closing;
                next.close_urgent = false;
                next.wait_started_ms = Some(now_ms);
                next.last_reason =
                    Some("同组发现更优策略机会，保本让位释放资金".to_string());
                next.close_reason = Some("arbiter_preempt".into());
                cmds.push(RotationCommand::StartClose {
                    reason: "arbiter_preempt".into(),
                    urgent: false,
                });
                return (next, cmds);
            }

            // 8. Hard Exit 4: Migration switch to a strictly better candidate (breakeven gated, L2 verified).
            //    When carry decayed below target floor, cap min_hold_sec at 30m so auto_hold_min
            //    never traps a breakeven position for 12 hours.
            let _ = current_net_apr_pct;
            let carry_decayed = current_gross_apr_pct
                .is_some_and(|g| g.is_finite() && g < params.min_apr_pct.max(10.0));
            let effective_migration_min_hold = if carry_decayed {
                min_hold_sec.min(MIGRATION_DECAY_MIN_HOLD_CAP_SEC)
            } else {
                min_hold_sec
            };
            if l2_verified
                && held_sec >= effective_migration_min_hold
                && switch_migration_justified
                && real_net_pnl >= 0.0
            {
                next.phase = RotationPhase::Closing;
                next.close_urgent = false;
                next.wait_started_ms = Some(now_ms);
                next.last_reason =
                    Some("已满最短持仓且发现迁移回本更优标的，保本轮换".to_string());
                next.close_reason = Some("migration_switch".into());
                cmds.push(RotationCommand::StartClose {
                    reason: "migration_switch".into(),
                    urgent: false,
                });
                return (next, cmds);
            }

            // 9. Escape Valve (`stale_yield_escape`): held >= 5h, gross APR dropped below
            //    50% of `max(min_apr_pct, 10%)`, strictly L2-verified and breakeven (`real_net_pnl >= 0.0`).
            let stale_yield_floor_apr = params.min_apr_pct.max(10.0) * 0.5;
            if l2_verified
                && held_sec >= STALE_YIELD_ESCAPE_SEC
                && current_gross_apr_pct.is_some_and(|g| g.is_finite() && g < stale_yield_floor_apr)
                && real_net_pnl.is_finite()
                && real_net_pnl >= 0.0
            {
                next.phase = RotationPhase::Closing;
                next.close_urgent = false;
                next.wait_started_ms = Some(now_ms);
                next.last_reason = Some(format!(
                    "持仓满 5h 且毛年化低于 {:.1}% 阈值，保本退出释放资金",
                    stale_yield_floor_apr
                ));
                next.close_reason = Some("stale_yield_escape".into());
                cmds.push(RotationCommand::StartClose {
                    reason: "stale_yield_escape".into(),
                    urgent: false,
                });
                return (next, cmds);
            }

            // 10. Otherwise stay Holding and keep protective orders synced.
            if params.protect_orders {
                cmds.push(RotationCommand::SyncProtect);
            }
        }

        RotationEvent::RevertClosingToHolding { now_ms: _, reason } => {
            if next.phase == RotationPhase::Closing && !next.close_urgent {
                next.phase = RotationPhase::Holding;
                next.wait_started_ms = None;
                next.close_urgent = false;
                next.close_slippage_cap_bps = None;
                next.close_reason = None;
                next.last_reason = Some(reason.clone());
                cmds.push(RotationCommand::Log(format!(
                    "平仓前 L2 复核未达退出条件，撤回平仓恢复持仓监控: {reason}"
                )));
                if params.protect_orders {
                    cmds.push(RotationCommand::SyncProtect);
                }
            }
        }

        RotationEvent::CloseCompleted { now_ms, reason } => {
            if next.phase == RotationPhase::Closing {
                if let Some(sym) = next.active_symbol.clone() {
                    let key = sym.to_uppercase();
                    if matches!(
                        reason.as_str(),
                        "negative_funding" | "corridor_breach" | "adverse_basis_stop"
                    ) || next.last_close_loss_exit
                    {
                        let entry = next.symbol_cooldowns.entry(key).or_default();
                        entry.consecutive_stops = entry.consecutive_stops.saturating_add(1);
                        let shift = entry.consecutive_stops.saturating_sub(1).min(3);
                        let backoff_ms = SYMBOL_BACKOFF_BASE_MS.saturating_mul(1i64 << shift);
                        entry.blocked_until_ms = now_ms.saturating_add(backoff_ms);
                    } else if matches!(
                        reason.as_str(),
                        "take_profit" | "migration_switch" | "stale_yield_escape" | "arbiter_preempt"
                    ) {
                        next.symbol_cooldowns.remove(&key);
                    }
                }
                next.phase = RotationPhase::Cooldown;
                next.active_symbol = None;
                next.leg_a_symbol = None;
                next.leg_b_symbol = None;
                next.close_urgent = false;
                next.direction = None;
                next.anchor_px = None;
                next.target_qty = None;
                next.opened_at_ms = None;
                next.wait_started_ms = None;
                next.reset_cycle_fields();
                next.cycle_count += 1;
                next.close_reason = None;
                next.resume_at_ms = Some(
                    now_ms.saturating_add((params.cooldown_seconds.clamp(0.0, 86_400.0) * 1000.0) as i64),
                );
                let is_short_key = !reason.is_empty()
                    && reason
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
                if !is_short_key || next.last_reason.is_none() {
                    next.last_reason = Some(reason.clone());
                }
                cmds.push(RotationCommand::RecordCycle { reason });
            }
        }
    }

    (next, cmds)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const ALL_PHASES: [RotationPhase; 7] = [
        RotationPhase::Idle,
        RotationPhase::Opening,
        RotationPhase::Holding,
        RotationPhase::Closing,
        RotationPhase::Reconciling,
        RotationPhase::Paused,
        RotationPhase::Cooldown,
    ];

    fn populated_state(phase: RotationPhase) -> RotationState {
        RotationState {
            phase,
            active_symbol: Some("ETH".into()),
            leg_a_symbol: Some("ETH".into()),
            leg_b_symbol: Some("ETH-USD".into()),
            close_urgent: false,
            direction: Some(DirectionChoice::LongAShortB),
            anchor_px: Some(3_000.0),
            safe_leverage: Some(10.0),
            target_qty: Some(1.0),
            opened_at_ms: Some(10_000),
            wait_started_ms: Some(9_000),
            resume_at_ms: Some(50_000),
            last_reason: Some("prev".into()),
            cycle_count: 3,
            accrued_funding_usd: 1.25,
            ledger_funding_usd: None,
            ledger_funding_a_usd: None,
            ledger_funding_b_usd: None,
            last_ledger_reconcile_ms: None,
            last_settled_ms_a: None,
            last_settled_ms_b: None,
            mild_neg_since_ms: None,
            entry_fee_usd: None,
            close_cloids: Vec::new(),
            last_funding_bucket: Some(472_222),
            last_funding_ts_ms: Some(1_700_000_000_000),
            closed_tranche_notional_usd: 0.0,
            closed_tranche_fee_usd: 0.0,
            closed_tranche_pnl_usd: 0.0,
            close_reason: None,
            locked_hold_max_min: None,
            close_slippage_cap_bps: None,
            last_close_loss_exit: false,
            symbol_cooldowns: HashMap::new(),
            unreconciled_pnl: false,
            fee_drift_warning: None,
        }
    }

    fn hedged_legs(mark_px: f64) -> ObservedLegs {
        ObservedLegs {
            qty_a: 1.0,
            qty_b: -1.0,
            unrealized_pnl_usd: 0.0,
            mark_px,
            est_round_trip_cost_usd: 0.0,
            accrued_funding_usd: 0.0,
            settled_funding_usd: None,
            elastic_tp_bps: None,
            arbiter_preempt_justified: false,
            pay_next_funding_ms: None,
            next_settlement_carry_bps: None,
            auto_hold_min: None,
            auto_hold_max: None,
            has_executable_close_pnl: true,
            close_pnl_source: ClosePnlSource::ExecutableL2,
            executable_close_pnl_usd: None,
            executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
        }
    }

    fn sample_corridor(anchor: f64) -> CorridorPlan {
        CorridorPlan {
            safe_leverage: 10.0,
            corridor_fraction: 0.05,
            corridor_pct: 5.0,
            close_trigger_fraction: 0.02,
            upper_liq_px: anchor * 1.05,
            lower_liq_px: anchor * 0.95,
            upper_close_px: anchor * 1.02,
            lower_close_px: anchor * 0.98,
            meets_min_corridor: true,
        }
    }

    #[test]
    fn full_happy_cycle_idle_open_hold_close_cooldown_idle() {
        let params = RotationParams {
            take_profit_min_usd: 5.0,
            ..Default::default()
        };
        let s0 = RotationState::default();
        assert_eq!(s0.phase, RotationPhase::Idle);

        let (s1, c1) = step(
            &s0,
            RotationEvent::CandidateSelected {
                now_ms: 1_000,
                symbol: "BTC".into(),
                leg_a_symbol: "BTC".into(),
                leg_b_symbol: format!("{}-USD", "BTC"),
                direction: DirectionChoice::LongAShortB,
                anchor_px: 100_000.0,
                safe_leverage: 10.0,
                target_qty: 0.1,
            },
            &params,
        );
        assert_eq!(s1.phase, RotationPhase::Opening);
        assert!(matches!(c1[0], RotationCommand::StartOpen { .. }));

        let (s2, c2) = step(
            &s1,
            RotationEvent::OpenCompleted {
                now_ms: 2_000,
                anchor_px: 100_000.0,
                filled_qty: 0.1,
            },
            &params,
        );
        assert_eq!(s2.phase, RotationPhase::Holding);
        assert!(c2.contains(&RotationCommand::SyncProtect));

        // Take profit after min hold with positive real net PnL
        let (s3, c3) = step(
            &s2,
            RotationEvent::HoldingTick {
                now_ms: 2_000 + TAKE_PROFIT_MIN_HOLD_SEC * 1_000 + 1_000,
                legs: ObservedLegs {
                    qty_a: 0.1,
                    qty_b: -0.1,
                    unrealized_pnl_usd: 25.0,
                    mark_px: 100_100.0,
                    accrued_funding_usd: 0.0,
                    est_round_trip_cost_usd: 1.0,
                    settled_funding_usd: None,
                    elastic_tp_bps: None,
            arbiter_preempt_justified: false,
                    pay_next_funding_ms: None,
                    next_settlement_carry_bps: None,
                    auto_hold_min: None,
                    auto_hold_max: None,
                    has_executable_close_pnl: true,
                    close_pnl_source: ClosePnlSource::ExecutableL2,
                    executable_close_pnl_usd: Some(24.0),
                    executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
                },
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s3.phase, RotationPhase::Closing);
        assert!(matches!(
            c3[0],
            RotationCommand::StartClose { urgent: false, .. }
        ));

        let (s4, _) = step(
            &s3,
            RotationEvent::CloseCompleted {
                now_ms: 7_210_000,
                reason: "周期到期".into(),
            },
            &params,
        );
        assert_eq!(s4.phase, RotationPhase::Cooldown);
        assert_eq!(s4.cycle_count, 1);
        assert!(s4.active_symbol.is_none());

        let (s5, _) = step(
            &s4,
            RotationEvent::TimerTick {
                now_ms: 7_210_000 + 61_000,
            },
            &params,
        );
        assert_eq!(s5.phase, RotationPhase::Idle);
    }

    #[test]
    fn imbalance_forces_reconciling_and_trading_bound_pauses_30_min() {
        let params = RotationParams::default();
        let holding = RotationState {
            phase: RotationPhase::Holding,
            active_symbol: Some("ETH".into()),
            opened_at_ms: Some(1_000),
            ..Default::default()
        };
        let (s_rec, c_rec) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000,
                legs: ObservedLegs {
                    qty_a: 1.0,
                    qty_b: 0.0,
                    unrealized_pnl_usd: 0.0,
                    mark_px: 3000.0,
                    accrued_funding_usd: 0.0,
                    est_round_trip_cost_usd: 1.0,
                    settled_funding_usd: None,
                    elastic_tp_bps: None,
            arbiter_preempt_justified: false,
                    pay_next_funding_ms: None,
                    next_settlement_carry_bps: None,
                    auto_hold_min: None,
                    auto_hold_max: None,
                    has_executable_close_pnl: true,
                    close_pnl_source: ClosePnlSource::ExecutableL2,
                    executable_close_pnl_usd: None,
                    executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
                },
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(20.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_rec.phase, RotationPhase::Reconciling);
        assert!(matches!(c_rec[0], RotationCommand::ReconcileOrphan { .. }));

        let (s_pause, _) = step(
            &s_rec,
            RotationEvent::TradingBoundHit {
                now_ms: 20_000,
                reason: "price outside trading bound".into(),
            },
            &params,
        );
        assert_eq!(s_pause.phase, RotationPhase::Paused);
        assert_eq!(s_pause.resume_at_ms, Some(20_000 + 30 * 60_000));
    }

    #[test]
    fn phase_labels_are_all_distinct_and_non_empty() {
        let labels: Vec<&str> = ALL_PHASES.iter().map(|p| p.label_cn()).collect();
        assert_eq!(
            labels,
            vec![
                "扫描中",
                "建仓中",
                "持仓监控",
                "平仓中",
                "单腿修复",
                "暂停保护",
                "冷却中"
            ]
        );
    }

    #[test]
    fn observed_legs_both_flat_exact_boundaries() {
        let flat = ObservedLegs {
            qty_a: 0.0,
            qty_b: 0.0,
            ..Default::default()
        };
        assert!(flat.both_flat(0.01, 0.01));

        let below_eps = ObservedLegs {
            qty_a: 0.009999,
            qty_b: -0.009999,
            ..Default::default()
        };
        assert!(below_eps.both_flat(0.01, 0.01));

        // Exact boundary `== eps` must NOT be flat (kills `<` -> `<=`).
        assert!(!ObservedLegs {
            qty_a: 0.01,
            qty_b: 0.0,
            ..Default::default()
        }
        .both_flat(0.01, 0.01));
        assert!(!ObservedLegs {
            qty_a: 0.0,
            qty_b: -0.01,
            ..Default::default()
        }
        .both_flat(0.01, 0.01));

        // Zero/negative step_size falls back to 1e-9 floor.
        assert!(ObservedLegs {
            qty_a: 0.5e-9,
            qty_b: -0.5e-9,
            ..Default::default()
        }
        .both_flat(0.0, 0.0));
        assert!(!ObservedLegs {
            qty_a: 1e-9,
            qty_b: 0.0,
            ..Default::default()
        }
        .both_flat(-1.0, -1.0));
    }

    #[test]
    fn observed_legs_is_hedged_exact_boundaries() {
        // Sub-eps legs are not hedged.
        assert!(!ObservedLegs {
            qty_a: 0.009,
            qty_b: -0.009,
            ..Default::default()
        }
        .is_hedged(0.01, 0.01));
        assert!(ObservedLegs {
            qty_a: 0.01,
            qty_b: -0.01,
            ..Default::default()
        }
        .is_hedged(0.01, 0.01));

        // Same-sign legs are NEVER hedged.
        assert!(!ObservedLegs {
            qty_a: 1.0,
            qty_b: 1.0,
            ..Default::default()
        }
        .is_hedged(0.001, 0.001));
        assert!(!ObservedLegs {
            qty_a: -1.0,
            qty_b: -1.0,
            ..Default::default()
        }
        .is_hedged(0.001, 0.001));

        // Exact HEDGED_SIZE_TOLERANCE (2%): diff / max_q == 0.02 -> hedged; 0.0201 -> unhedged.
        assert!(ObservedLegs {
            qty_a: 100.0,
            qty_b: -98.0,
            ..Default::default()
        }
        .is_hedged(0.001, 0.001));
        assert!(!ObservedLegs {
            qty_a: 100.0,
            qty_b: -97.99,
            ..Default::default()
        }
        .is_hedged(0.001, 0.001));
        // Symmetric swap.
        assert!(ObservedLegs {
            qty_a: -98.0,
            qty_b: 100.0,
            ..Default::default()
        }
        .is_hedged(0.001, 0.001));
        assert!(!ObservedLegs {
            qty_a: -97.99,
            qty_b: 100.0,
            ..Default::default()
        }
        .is_hedged(0.001, 0.001));
    }

    #[test]
    fn exhaustive_transition_matrix_invalid_events_are_strict_noops() {
        let params = RotationParams::default();

        for &phase in &ALL_PHASES {
            let st = populated_state(phase);

            // CandidateSelected only valid in Idle.
            if phase != RotationPhase::Idle {
                let (next, cmds) = step(
                    &st,
                    RotationEvent::CandidateSelected {
                        now_ms: 100_000,
                        symbol: "SOL".into(),
                        leg_a_symbol: "SOL".into(),
                        leg_b_symbol: format!("{}-USD", "SOL"),
                        direction: DirectionChoice::ShortALongB,
                        anchor_px: 200.0,
                        safe_leverage: 5.0,
                        target_qty: 10.0,
                    },
                    &params,
                );
                assert_eq!(next, st, "CandidateSelected must be no-op in {phase:?}");
                assert!(cmds.is_empty());
            }

            // OpenCompleted only valid in Opening.
            if phase != RotationPhase::Opening {
                let (next, cmds) = step(
                    &st,
                    RotationEvent::OpenCompleted {
                        now_ms: 100_000,
                        anchor_px: 3_100.0,
                        filled_qty: 2.0,
                    },
                    &params,
                );
                assert_eq!(next, st, "OpenCompleted must be no-op in {phase:?}");
                assert!(cmds.is_empty());
            }

            // OpenAborted only valid in Opening.
            if phase != RotationPhase::Opening {
                let (next, cmds) = step(
                    &st,
                    RotationEvent::OpenAborted {
                        now_ms: 100_000,
                        reason: "aborted".into(),
                    },
                    &params,
                );
                assert_eq!(next, st, "OpenAborted must be no-op in {phase:?}");
                assert!(cmds.is_empty());
            }

            // HoldingTick only valid in Holding.
            if phase != RotationPhase::Holding {
                let (next, cmds) = step(
                    &st,
                    RotationEvent::HoldingTick {
                        now_ms: 9_999_999,
                        legs: ObservedLegs::default(),
                        step_a: 0.001,
                        step_b: 0.001,
                        corridor: Some(sample_corridor(3_000.0)),
                        current_gross_apr_pct: Some(50.0),
                        current_net_apr_pct: Some(-100.0),
                        next_funding_time_ms: None,
                        switch_migration_justified: true,
                    },
                    &params,
                );
                assert_eq!(next, st, "HoldingTick must be no-op in {phase:?}");
                assert!(cmds.is_empty());
            }

            // CloseCompleted only valid in Closing.
            if phase != RotationPhase::Closing {
                let (next, cmds) = step(
                    &st,
                    RotationEvent::CloseCompleted {
                        now_ms: 100_000,
                        reason: "done".into(),
                    },
                    &params,
                );
                assert_eq!(next, st, "CloseCompleted must be no-op in {phase:?}");
                assert!(cmds.is_empty());
            }

            // TimerTick only acts in Paused or Cooldown.
            if !matches!(phase, RotationPhase::Paused | RotationPhase::Cooldown) {
                let (next, cmds) =
                    step(&st, RotationEvent::TimerTick { now_ms: 9_999_999 }, &params);
                assert_eq!(next, st, "TimerTick must be no-op in {phase:?}");
                assert!(cmds.is_empty());
            }
        }
    }

    #[test]
    fn trading_bound_hit_from_every_state_pauses_exact_30_min_and_preserves_fields() {
        let params = RotationParams::default();
        let now_ms = 1_234_567i64;
        let expected_until = now_ms + TRADING_BOUND_PAUSE_MINUTES * 60_000;
        assert_eq!(expected_until - now_ms, 1_800_000);

        for &phase in &ALL_PHASES {
            let st = populated_state(phase);
            let (next, cmds) = step(
                &st,
                RotationEvent::TradingBoundHit {
                    now_ms,
                    reason: "arcus bound".into(),
                },
                &params,
            );
            assert_eq!(next.phase, RotationPhase::Paused);
            assert_eq!(next.resume_at_ms, Some(expected_until));
            assert_eq!(next.last_reason.as_deref(), Some("arcus bound"));
            // Preserves active position metadata & cycle_count.
            assert_eq!(next.active_symbol, st.active_symbol);
            assert_eq!(next.direction, st.direction);
            assert_eq!(next.anchor_px, st.anchor_px);
            assert_eq!(next.safe_leverage, st.safe_leverage);
            assert_eq!(next.target_qty, st.target_qty);
            assert_eq!(next.opened_at_ms, st.opened_at_ms);
            assert_eq!(next.cycle_count, st.cycle_count);
            assert_eq!(cmds.len(), 1);
            match &cmds[0] {
                RotationCommand::Log(msg) => {
                    assert!(msg.contains("30"));
                    assert!(msg.contains("arcus bound"));
                }
                other => panic!("expected Log command, got {other:?}"),
            }
        }
    }

    #[test]
    fn paused_and_cooldown_timer_tick_exact_expiry_boundaries() {
        let params = RotationParams::default();
        let until = 2_000_000i64;

        // Cooldown expires into Idle; Paused with active_symbol == None also expires into Idle.
        for phase in [RotationPhase::Paused, RotationPhase::Cooldown] {
            let mut st = populated_state(phase);
            st.active_symbol = None;
            st.leg_a_symbol = None;
            st.leg_b_symbol = None;
            st.resume_at_ms = Some(until);

            // now < until (until - 1): stays in phase, resume_at_ms untouched.
            let (s_before, c_before) =
                step(&st, RotationEvent::TimerTick { now_ms: until - 1 }, &params);
            assert_eq!(s_before, st);
            assert!(c_before.is_empty());

            // now == until: expires into Idle (kills `>=` -> `>`).
            let (s_exact, c_exact) = step(&st, RotationEvent::TimerTick { now_ms: until }, &params);
            assert_eq!(s_exact.phase, RotationPhase::Idle);
            assert_eq!(s_exact.resume_at_ms, None);
            assert_eq!(s_exact.cycle_count, st.cycle_count);
            assert_eq!(
                s_exact.last_reason.as_deref(),
                Some(format!("{}结束，恢复扫描", phase.label_cn()).as_str())
            );
            assert!(c_exact.is_empty());

            // now > until (until + 1): also expires into Idle.
            let (s_after, c_after) =
                step(&st, RotationEvent::TimerTick { now_ms: until + 1 }, &params);
            assert_eq!(s_after.phase, RotationPhase::Idle);
            assert_eq!(s_after.resume_at_ms, None);
            assert!(c_after.is_empty());

            // resume_at_ms == None: Cooldown transitions immediately to Idle, whereas
            // Paused without a deadline is an indefinite fail-closed manual pause.
            let mut st_none = st.clone();
            st_none.resume_at_ms = None;
            let (s_none, c_none) = step(&st_none, RotationEvent::TimerTick { now_ms: 0 }, &params);
            let expected_none = if phase == RotationPhase::Paused {
                RotationPhase::Paused
            } else {
                RotationPhase::Idle
            };
            assert_eq!(s_none.phase, expected_none);
            assert!(c_none.is_empty());
        }
    }

    #[test]
    fn trading_bound_paused_expiry_reconciles_when_active_symbol_is_present_and_idles_when_none() {
        let params = RotationParams::default();
        let mut holding = populated_state(RotationPhase::Holding);
        holding.active_symbol = Some("SOL".into());
        holding.leg_a_symbol = Some("SOL".into());
        holding.leg_b_symbol = Some("SOL-PERP".into());

        let (paused, _) = step(
            &holding,
            RotationEvent::TradingBoundHit {
                now_ms: 100_000,
                reason: "price band".into(),
            },
            &params,
        );
        assert_eq!(paused.phase, RotationPhase::Paused);
        let resume_at = paused.resume_at_ms.expect("resume_at_ms");

        // Before expiry: remains Paused.
        let (still_paused, _) = step(
            &paused,
            RotationEvent::TimerTick {
                now_ms: resume_at - 1,
            },
            &params,
        );
        assert_eq!(still_paused.phase, RotationPhase::Paused);

        // At expiry with active_symbol present: MUST enter Reconciling and keep active_symbol + leg symbols.
        let (resumed, _) = step(
            &paused,
            RotationEvent::TimerTick { now_ms: resume_at },
            &params,
        );
        assert_eq!(resumed.phase, RotationPhase::Reconciling);
        assert_eq!(resumed.active_symbol.as_deref(), Some("SOL"));
        assert_eq!(resumed.leg_a_symbol.as_deref(), Some("SOL"));
        assert_eq!(resumed.leg_b_symbol.as_deref(), Some("SOL-PERP"));
        assert_eq!(resumed.resume_at_ms, None);

        // At expiry with active_symbol == None: MUST enter Idle.
        let mut paused_flat = paused;
        paused_flat.active_symbol = None;
        paused_flat.leg_a_symbol = None;
        paused_flat.leg_b_symbol = None;
        let (resumed_idle, _) = step(
            &paused_flat,
            RotationEvent::TimerTick { now_ms: resume_at },
            &params,
        );
        assert_eq!(resumed_idle.phase, RotationPhase::Idle);
        assert_eq!(resumed_idle.active_symbol, None);
    }

    #[test]
    fn both_flat_and_is_hedged_respect_asymmetric_per_leg_step_sizes() {
        // Leg A step_a = 0.001, Leg B step_b = 0.1.
        // qty_a = 0.0005 (< 0.001, dust) and qty_b = -0.05 (< 0.1, dust) => both_flat == true!
        let dust = ObservedLegs {
            qty_a: 0.0005,
            qty_b: -0.05,
            ..Default::default()
        };
        assert!(dust.both_flat(0.001, 0.1));
        assert!(!dust.is_hedged(0.001, 0.1));

        // qty_a = 0.001 (== step_a, NOT dust) and qty_b = -0.05 (< step_b, dust) => NOT flat and NOT hedged!
        let leg_a_open = ObservedLegs {
            qty_a: 0.001,
            qty_b: -0.05,
            ..Default::default()
        };
        assert!(!leg_a_open.both_flat(0.001, 0.1));
        assert!(!leg_a_open.is_hedged(0.001, 0.1));

        // qty_a = 0.0005 (< step_a, dust) and qty_b = -0.1 (== step_b, NOT dust) => NOT flat!
        let leg_b_open = ObservedLegs {
            qty_a: 0.0005,
            qty_b: -0.1,
            ..Default::default()
        };
        assert!(!leg_b_open.both_flat(0.001, 0.1));
        assert!(!leg_b_open.is_hedged(0.001, 0.1));

        // Both legs >= their respective step sizes and opposite within 2% => hedged!
        let hedged = ObservedLegs {
            qty_a: 0.1,
            qty_b: -0.1,
            ..Default::default()
        };
        assert!(!hedged.both_flat(0.001, 0.1));
        assert!(hedged.is_hedged(0.001, 0.1));
    }

    #[test]
    fn imbalance_detected_from_every_state_and_reconcile_completed_clears_symbol() {
        let params = RotationParams {
            cooldown_seconds: 45.0,
            ..Default::default()
        };
        for &phase in &ALL_PHASES {
            let st = populated_state(phase);
            let (rec, cmds) = step(
                &st,
                RotationEvent::ImbalanceDetected {
                    now_ms: 500_000,
                    reason: "orphan leg".into(),
                },
                &params,
            );
            assert_eq!(rec.phase, RotationPhase::Reconciling);
            assert_eq!(rec.wait_started_ms, Some(500_000));
            assert_eq!(rec.active_symbol, st.active_symbol);
            assert_eq!(rec.cycle_count, st.cycle_count);
            assert_eq!(
                cmds,
                vec![RotationCommand::ReconcileOrphan {
                    reason: "orphan leg".into(),
                }]
            );

            let (cd, cd_cmds) = step(
                &rec,
                RotationEvent::ReconcileCompleted {
                    now_ms: 510_000,
                    reason: "flattened".into(),
                },
                &params,
            );
            assert_eq!(cd.phase, RotationPhase::Cooldown);
            assert!(cd.active_symbol.is_none());
            assert!(cd.direction.is_none());
            assert!(cd.anchor_px.is_none());
            assert!(cd.target_qty.is_none());
            assert!(cd.opened_at_ms.is_none());
            assert_eq!(cd.cycle_count, st.cycle_count + 1); // Reconcile increments cycle_count.
            assert_eq!(cd.resume_at_ms, Some(510_000 + 45_000));
            assert!(matches!(cd_cmds[0], RotationCommand::Log(_)));
        }

        // Negative cooldown_seconds clamps to 0.
        let neg_params = RotationParams {
            cooldown_seconds: -20.0,
            ..Default::default()
        };
        let (cd_zero, _) = step(
            &populated_state(RotationPhase::Reconciling),
            RotationEvent::ReconcileCompleted {
                now_ms: 100_000,
                reason: "ok".into(),
            },
            &neg_params,
        );
        assert_eq!(cd_zero.resume_at_ms, Some(100_000));
    }

    #[test]
    fn open_completed_and_open_aborted_field_updates_and_cooldown_floor() {
        let opening = populated_state(RotationPhase::Opening);

        // OpenCompleted with protect_orders == true emits SyncProtect.
        let (hold_prot, c_prot) = step(
            &opening,
            RotationEvent::OpenCompleted {
                now_ms: 20_000,
                anchor_px: 3_050.0,
                filled_qty: 0.95,
            },
            &RotationParams {
                protect_orders: true,
                ..Default::default()
            },
        );
        assert_eq!(hold_prot.phase, RotationPhase::Holding);
        assert_eq!(hold_prot.active_symbol.as_deref(), Some("ETH"));
        assert_eq!(hold_prot.anchor_px, Some(3_050.0));
        assert_eq!(hold_prot.target_qty, Some(0.95));
        assert_eq!(hold_prot.opened_at_ms, Some(20_000));
        assert_eq!(hold_prot.wait_started_ms, None);
        assert_eq!(hold_prot.cycle_count, opening.cycle_count);
        assert_eq!(c_prot, vec![RotationCommand::SyncProtect]);

        // OpenCompleted with protect_orders == false emits no commands.
        let (_, c_noprot) = step(
            &opening,
            RotationEvent::OpenCompleted {
                now_ms: 20_000,
                anchor_px: 3_050.0,
                filled_qty: 0.95,
            },
            &RotationParams {
                protect_orders: false,
                ..Default::default()
            },
        );
        assert!(c_noprot.is_empty());

        // OpenAborted enforces 10s minimum cooldown floor when cooldown_seconds < 10.
        for (cd_sec, expected_ms) in [(0.0, 10_000), (5.0, 10_000), (10.0, 10_000), (60.0, 60_000)]
        {
            let (aborted, cmds) = step(
                &opening,
                RotationEvent::OpenAborted {
                    now_ms: 30_000,
                    reason: "maker timeout".into(),
                },
                &RotationParams {
                    cooldown_seconds: cd_sec,
                    ..Default::default()
                },
            );
            assert_eq!(aborted.phase, RotationPhase::Cooldown);
            assert!(aborted.active_symbol.is_none());
            assert!(aborted.direction.is_none());
            assert!(aborted.anchor_px.is_none());
            assert!(aborted.target_qty.is_none());
            assert!(aborted.wait_started_ms.is_none());
            assert_eq!(aborted.cycle_count, opening.cycle_count);
            assert_eq!(aborted.resume_at_ms, Some(30_000 + expected_ms));
            assert!(matches!(cmds[0], RotationCommand::Log(_)));
        }
    }

    #[test]
    fn holding_tick_priority_order_and_both_flat_increments_cycle() {
        let params = RotationParams {
            cooldown_seconds: 30.0,
            ..Default::default()
        };
        let holding = populated_state(RotationPhase::Holding);
        let corridor = sample_corridor(3_000.0);

        // 1. both_flat beats corridor breach & max_hold, clears symbol, increments cycle_count.
        let (s_flat, c_flat) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 99_999_999,
                legs: ObservedLegs {
                    qty_a: 0.0,
                    qty_b: 0.0,
                    unrealized_pnl_usd: 0.0,
                    mark_px: 5_000.0, // breaches corridor
                    accrued_funding_usd: 0.0,
                    est_round_trip_cost_usd: 0.0,
                    settled_funding_usd: None,
                    elastic_tp_bps: None,
            arbiter_preempt_justified: false,
                    pay_next_funding_ms: None,
                    next_settlement_carry_bps: None,
                    auto_hold_min: None,
                    auto_hold_max: None,
                    has_executable_close_pnl: true,
                    close_pnl_source: ClosePnlSource::ExecutableL2,
                    executable_close_pnl_usd: None,
                    executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
                },
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(-10.0),
                next_funding_time_ms: None,
                switch_migration_justified: true,
            },
            &params,
        );
        assert_eq!(s_flat.phase, RotationPhase::Cooldown);
        assert!(s_flat.active_symbol.is_none());
        assert!(s_flat.direction.is_none());
        assert!(s_flat.anchor_px.is_none());
        assert!(s_flat.target_qty.is_none());
        assert!(s_flat.opened_at_ms.is_none());
        assert_eq!(s_flat.cycle_count, holding.cycle_count + 1);
        assert_eq!(s_flat.resume_at_ms, Some(99_999_999 + 30_000));
        assert!(matches!(c_flat[0], RotationCommand::RecordCycle { .. }));

        // 2. Unhedged beats corridor breach & max_hold, preserves symbol, does NOT increment cycle_count.
        let (s_imb, c_imb) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 99_999_999,
                legs: ObservedLegs {
                    qty_a: 1.0,
                    qty_b: -0.5,
                    unrealized_pnl_usd: 0.0,
                    mark_px: 5_000.0,
                    accrued_funding_usd: 0.0,
                    est_round_trip_cost_usd: 0.0,
                    settled_funding_usd: None,
                    elastic_tp_bps: None,
            arbiter_preempt_justified: false,
                    pay_next_funding_ms: None,
                    next_settlement_carry_bps: None,
                    auto_hold_min: None,
                    auto_hold_max: None,
                    has_executable_close_pnl: true,
                    close_pnl_source: ClosePnlSource::ExecutableL2,
                    executable_close_pnl_usd: None,
                    executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
                },
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(-10.0),
                next_funding_time_ms: None,
                switch_migration_justified: true,
            },
            &params,
        );
        assert_eq!(s_imb.phase, RotationPhase::Reconciling);
        assert_eq!(s_imb.active_symbol, holding.active_symbol);
        assert_eq!(s_imb.cycle_count, holding.cycle_count);
        assert!(matches!(c_imb[0], RotationCommand::ReconcileOrphan { .. }));

        // 3. Corridor breach beats max_hold (urgent: true vs urgent: false).
        let (s_corr, c_corr) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 99_999_999,
                legs: hedged_legs(corridor.upper_close_px),
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(-10.0),
                next_funding_time_ms: None,
                switch_migration_justified: true,
            },
            &params,
        );
        assert_eq!(s_corr.phase, RotationPhase::Closing);
        assert!(s_corr.close_urgent);
        assert_eq!(s_corr.active_symbol, holding.active_symbol);
        assert_eq!(s_corr.cycle_count, holding.cycle_count);
        assert!(matches!(
            c_corr[0],
            RotationCommand::StartClose { urgent: true, .. }
        ));
    }

    #[test]
    fn holding_tick_corridor_breach_exact_upper_and_lower_boundaries() {
        let params = RotationParams::default();
        let holding = populated_state(RotationPhase::Holding);
        let corridor = sample_corridor(3_000.0); // [2940.0, 3060.0]

        // Strictly inside -> stays Holding.
        let (s_in, c_in) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 20_000,
                legs: hedged_legs(3_059.99),
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_in.phase, RotationPhase::Holding);
        assert_eq!(c_in, vec![RotationCommand::SyncProtect]);

        // Exact upper_close_px and lower_close_px -> urgent close.
        for px in [corridor.upper_close_px, corridor.lower_close_px] {
            let (s_br, c_br) = step(
                &holding,
                RotationEvent::HoldingTick {
                    now_ms: 20_000,
                    legs: hedged_legs(px),
                    step_a: 0.001,
                    step_b: 0.001,
                    corridor: Some(corridor),
                    current_gross_apr_pct: Some(50.0),
                    current_net_apr_pct: Some(50.0),
                    next_funding_time_ms: None,
                    switch_migration_justified: false,
                },
                &params,
            );
            assert_eq!(s_br.phase, RotationPhase::Closing);
            assert_eq!(s_br.wait_started_ms, Some(20_000));
            assert!(matches!(
                c_br[0],
                RotationCommand::StartClose { urgent: true, .. }
            ));
        }
    }

    #[test]
    fn holding_tick_stale_yield_escape_exact_boundary_and_clock_skew() {
        let params = RotationParams {
            min_apr_pct: 20.0,
            ..Default::default()
        };
        let mut holding = populated_state(RotationPhase::Holding);
        holding.opened_at_ms = Some(10_000);
        let escape_ms = STALE_YIELD_ESCAPE_SEC * 1_000;

        // 1 second before 5h stale_yield_escape -> stays Holding even with low APR.
        let (s_before, _) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + escape_ms - 1_000,
                legs: hedged_legs(3_000.0),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(5.0),
                current_net_apr_pct: Some(4.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_before.phase, RotationPhase::Holding);

        // Exact 5h with APR < 50% * max(min_apr, 10%) and Net PnL >= 0 -> Closing (stale_yield_escape, urgent: false).
        let mut be_legs = hedged_legs(3_000.0);
        be_legs.executable_close_pnl_usd = Some(1.5);
        be_legs.has_executable_close_pnl = true;
        let (s_exact, c_exact) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + escape_ms,
                legs: be_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(5.0),
                current_net_apr_pct: Some(4.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_exact.phase, RotationPhase::Closing);
        assert!(!s_exact.close_urgent);
        assert!(matches!(
            &c_exact[0],
            RotationCommand::StartClose { reason, urgent: false } if reason == "stale_yield_escape"
        ));

        // Clock skew (now_ms < opened_at_ms) or opened_at_ms == None -> held_sec == 0 -> stays Holding.
        let (s_skew, _) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 5_000,
                legs: hedged_legs(3_000.0),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(-50.0),
                next_funding_time_ms: None,
                switch_migration_justified: true,
            },
            &params,
        );
        assert_eq!(s_skew.phase, RotationPhase::Holding);

        let mut no_open_ts = holding.clone();
        no_open_ts.opened_at_ms = None;
        let (s_none_ts, _) = step(
            &no_open_ts,
            RotationEvent::HoldingTick {
                now_ms: 99_999_999,
                legs: hedged_legs(3_000.0),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(-50.0),
                next_funding_time_ms: None,
                switch_migration_justified: true,
            },
            &params,
        );
        assert_eq!(s_none_ts.phase, RotationPhase::Holding);
    }

    #[test]
    fn holding_tick_take_profit_exact_hold_and_net_floating_boundaries() {
        let params = RotationParams {
            take_profit_min_usd: 10.0,
            tp_buffer_bps: 5.0, // 5 bps of notional
            ..Default::default()
        };
        let mut holding = populated_state(RotationPhase::Holding);
        holding.opened_at_ms = Some(10_000);

        // Use negative qty_a (-2.0) at mark 5_000.0 -> notional = 10_000.0 (kills removing `.abs()`).
        // buffer_usd = 10_000.0 * (5.0 / 10_000.0) = 5.0 USD.
        // est_round_trip_cost_usd = 3.0 USD.
        // To hit net_floating == 10.0 exactly: unrealized_pnl_usd = 18.0 USD.
        let tp_legs = |pnl: f64| ObservedLegs {
            qty_a: -2.0,
            qty_b: 2.0,
            unrealized_pnl_usd: pnl,
            mark_px: 5_000.0,
            accrued_funding_usd: 0.0,
            est_round_trip_cost_usd: 3.0,
            settled_funding_usd: None,
            elastic_tp_bps: None,
            arbiter_preempt_justified: false,
            pay_next_funding_ms: None,
            next_settlement_carry_bps: None,
            auto_hold_min: None,
            auto_hold_max: None,
            has_executable_close_pnl: true,
            close_pnl_source: ClosePnlSource::ExecutableL2,
            executable_close_pnl_usd: Some(pnl - 3.0),
            executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
        };

        // held_sec == 119 (< TAKE_PROFIT_MIN_HOLD_SEC = 120) -> does NOT trigger.
        let (s_early, _) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + (TAKE_PROFIT_MIN_HOLD_SEC - 1) * 1_000,
                legs: tp_legs(100.0),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_early.phase, RotationPhase::Holding);

        // held_sec == 120, net_floating == 9.999 (< 10.0) -> does NOT trigger.
        let (s_below, _) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + TAKE_PROFIT_MIN_HOLD_SEC * 1_000,
                legs: tp_legs(17.999),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_below.phase, RotationPhase::Holding);

        // held_sec == 120, net_floating == 10.0 (exact) -> triggers Closing (urgent: false).
        let (s_hit, c_hit) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + TAKE_PROFIT_MIN_HOLD_SEC * 1_000,
                legs: tp_legs(18.0),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_hit.phase, RotationPhase::Closing);
        assert!(matches!(
            c_hit[0],
            RotationCommand::StartClose { urgent: false, .. }
        ));

        // Disabled when take_profit_min_usd == 0.0.
        let disabled = RotationParams {
            take_profit_min_usd: 0.0,
            ..params
        };
        let (s_dis, _) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + TAKE_PROFIT_MIN_HOLD_SEC * 1_000,
                legs: tp_legs(500.0),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &disabled,
        );
        assert_eq!(s_dis.phase, RotationPhase::Holding);
    }

    #[test]
    fn holding_tick_min_hold_apr_and_better_candidate_exact_boundaries() {
        let params = RotationParams {
            min_apr_pct: 15.0,
            protect_orders: false,
            ..Default::default()
        };
        let mut holding = populated_state(RotationPhase::Holding);
        holding.opened_at_ms = Some(10_000);
        let min_hold_ms = 60 * 60_000;

        // 1s before min_hold -> stays Holding even with low APR and better candidate.
        let (s_early, c_early) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + min_hold_ms - 1_000,
                legs: hedged_legs(3_000.0),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(0.0),
                next_funding_time_ms: None,
                switch_migration_justified: true,
            },
            &params,
        );
        assert_eq!(s_early.phase, RotationPhase::Holding);
        assert!(c_early.is_empty()); // protect_orders == false

        // At exact min_hold with apr == min_apr_pct (not strictly `<`) and no better candidate -> stays Holding.
        let (s_eq, _) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + min_hold_ms,
                legs: hedged_legs(3_000.0),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(15.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_eq.phase, RotationPhase::Holding);

        // At exact min_hold with apr == None and no better candidate -> stays Holding.
        let (s_none, _) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + min_hold_ms,
                legs: hedged_legs(3_000.0),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: None,
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_none.phase, RotationPhase::Holding);

        // At exact min_hold with apr < min_apr_pct and real_net_pnl < 0 -> stays Holding (breakeven gate).
        let (s_apr_loss, _) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + min_hold_ms,
                legs: hedged_legs(3_000.0), // buffer_usd = 1.5 => real_net_pnl = -1.5 < 0
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(14.99),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_apr_loss.phase, RotationPhase::Holding);

        // At exact min_hold with apr < min_apr_pct and real_net_pnl >= 0 -> closes with APR reason.
        let mut be_legs = hedged_legs(3_000.0);
        be_legs.accrued_funding_usd = 1.5; // covers tp_buffer_bps (5 bps of 3000 = 1.5)
        be_legs.executable_close_pnl_usd = Some(0.0);
        let (s_apr, c_apr) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + min_hold_ms,
                legs: be_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(14.99),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        // breakeven_decay was removed: low APR alone does not force early exit before 5h stale_yield_escape.
        assert_eq!(s_apr.phase, RotationPhase::Holding);
        assert!(c_apr.iter().all(|c| !matches!(c, RotationCommand::StartClose { .. })));

        // At exact min_hold with healthy APR and switch_migration_justified == true & breakeven -> closes with better-candidate reason.
        let (s_bet, c_bet) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + min_hold_ms,
                legs: be_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(40.0),
                next_funding_time_ms: None,
                switch_migration_justified: true,
            },
            &params,
        );
        assert_eq!(s_bet.phase, RotationPhase::Closing);
        assert!(matches!(
            &c_bet[0],
            RotationCommand::StartClose { reason, urgent: false } if reason == "migration_switch"
        ));
    }

    #[test]
    fn close_completed_clears_all_position_fields_and_increments_cycle() {
        let closing = populated_state(RotationPhase::Closing);
        let (cd, cmds) = step(
            &closing,
            RotationEvent::CloseCompleted {
                now_ms: 800_000,
                reason: "cycle done".into(),
            },
            &RotationParams {
                cooldown_seconds: 90.0,
                ..Default::default()
            },
        );
        assert_eq!(cd.phase, RotationPhase::Cooldown);
        assert!(cd.active_symbol.is_none());
        assert!(cd.direction.is_none());
        assert!(cd.anchor_px.is_none());
        assert!(cd.target_qty.is_none());
        assert!(cd.opened_at_ms.is_none());
        assert!(cd.wait_started_ms.is_none());
        assert_eq!(cd.cycle_count, closing.cycle_count + 1);
        assert_eq!(cd.resume_at_ms, Some(800_000 + 90_000));
        assert_eq!(cd.last_reason.as_deref(), Some("cycle done"));
        assert_eq!(
            cmds,
            vec![RotationCommand::RecordCycle {
                reason: "cycle done".into(),
            }]
        );
    }

    #[test]
    fn holding_tick_est_round_trip_cost_blocks_false_take_profit_and_accrued_funding_counts() {
        let params = RotationParams {
            take_profit_min_usd: 10.0,
            tp_buffer_bps: 5.0,
            ..Default::default()
        };
        let mut holding = populated_state(RotationPhase::Holding);
        holding.opened_at_ms = Some(10_000);

        // Notional = 10_000, buffer = 5.0, est_round_trip_cost = 12.0.
        // Without accrued funding: unrealized = 20.0 => real_net_pnl = 20 - 12 - 5 = 3.0 < 10.0 (no false TP!).
        let (s_no_tp, _) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + TAKE_PROFIT_MIN_HOLD_SEC * 1_000,
                legs: ObservedLegs {
                    qty_a: 2.0,
                    qty_b: -2.0,
                    unrealized_pnl_usd: 20.0,
                    mark_px: 5_000.0,
                    est_round_trip_cost_usd: 12.0,
                    accrued_funding_usd: 0.0,
                    settled_funding_usd: None,
                    elastic_tp_bps: None,
            arbiter_preempt_justified: false,
                    pay_next_funding_ms: None,
                    next_settlement_carry_bps: None,
                    auto_hold_min: None,
                    auto_hold_max: None,
                    has_executable_close_pnl: true,
                    close_pnl_source: ClosePnlSource::ExecutableL2,
                    executable_close_pnl_usd: Some(8.0),
                    executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
                },
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_no_tp.phase, RotationPhase::Holding);

        // With accrued_funding_usd = 7.0 => real_net_pnl = 20 + 7 - 12 - 5 = 10.0 >= 10.0 => triggers TP.
        let (s_tp, c_tp) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + TAKE_PROFIT_MIN_HOLD_SEC * 1_000,
                legs: ObservedLegs {
                    qty_a: 2.0,
                    qty_b: -2.0,
                    unrealized_pnl_usd: 20.0,
                    mark_px: 5_000.0,
                    est_round_trip_cost_usd: 12.0,
                    accrued_funding_usd: 7.0,
                    settled_funding_usd: None,
                    elastic_tp_bps: None,
            arbiter_preempt_justified: false,
                    pay_next_funding_ms: None,
                    next_settlement_carry_bps: None,
                    auto_hold_min: None,
                    auto_hold_max: None,
                    has_executable_close_pnl: true,
                    close_pnl_source: ClosePnlSource::ExecutableL2,
                    executable_close_pnl_usd: Some(8.0),
                    executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
                },
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_tp.phase, RotationPhase::Closing);
        assert!(matches!(
            c_tp[0],
            RotationCommand::StartClose { urgent: false, .. }
        ));
    }

    #[test]
    fn holding_tick_negative_gross_apr_fast_exits_bypassing_min_hold_and_settlement_defer() {
        let params = RotationParams {
            ..Default::default()
        };
        let mut holding = populated_state(RotationPhase::Holding);
        holding.opened_at_ms = Some(10_000);

        // Mild negative (-12.5%) applies a 60s persistence debounce before non-urgent exit:
        // first tick records `mild_neg_since_ms` and stays Holding (no 1-tick churn).
        let now = 20_000;
        let (s_first, _) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: now,
                legs: hedged_legs(3_000.0),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(-12.5),
                current_net_apr_pct: Some(-20.0),
                next_funding_time_ms: Some(now + 2 * 60_000),
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_first.phase, RotationPhase::Holding);
        assert_eq!(s_first.mild_neg_since_ms, Some(now));

        // After 60s of continuous mild negative carry with imminent pay settlement (<= 3m)
        // where next-settlement bleed >= marginal close cost, transitions to Closing (`urgent: true`).
        let now_after = now + MILD_NEG_DEBOUNCE_MS;
        let mut imminent_legs = hedged_legs(3_000.0);
        imminent_legs.pay_next_funding_ms = Some(now_after + 2 * 60_000);
        imminent_legs.next_settlement_carry_bps = Some(-20.0);
        let (s_rev, c_rev) = step(
            &s_first,
            RotationEvent::HoldingTick {
                now_ms: now_after,
                legs: imminent_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(-12.5),
                current_net_apr_pct: Some(-20.0),
                next_funding_time_ms: Some(now_after + 2 * 60_000),
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_rev.phase, RotationPhase::Closing);
        assert!(matches!(
            &c_rev[0],
            RotationCommand::StartClose { reason, urgent: true }
            if reason == "negative_funding"
        ));

        // Extreme bleed (<= -50% APR) still exits immediately with `urgent: true` (zero debounce).
        let (s_sev, c_sev) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: now,
                legs: hedged_legs(3_000.0),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(-55.0),
                current_net_apr_pct: Some(-30.0),
                next_funding_time_ms: Some(now + 2 * 60_000),
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_sev.phase, RotationPhase::Closing);
        assert!(matches!(
            &c_sev[0],
            RotationCommand::StartClose { reason, urgent: true }
            if reason == "negative_funding"
        ));
    }

    #[test]
    fn holding_tick_settlement_defer_holds_positive_carry_within_5m_but_never_blocks_urgent_corridor(
    ) {
        let params = RotationParams {
            take_profit_min_usd: 10.0,
            protect_orders: true,
            ..Default::default()
        };
        let mut holding = populated_state(RotationPhase::Holding);
        holding.opened_at_ms = Some(10_000);
        let corridor = sample_corridor(3_000.0);

        // Past max_hold AND huge profit, positive carry, 2m before settlement -> DEFERRED!
        let now = 10_000 + 130 * 60_000;
        let mut profitable_legs = hedged_legs(3_000.0);
        profitable_legs.unrealized_pnl_usd = 100.0;
        profitable_legs.executable_close_pnl_usd = Some(100.0);
        let (s_def, c_def) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: now,
                legs: profitable_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(40.0),
                current_net_apr_pct: Some(30.0),
                next_funding_time_ms: Some(now + 2 * 60_000),
                switch_migration_justified: true,
            },
            &params,
        );
        assert_eq!(s_def.phase, RotationPhase::Holding);
        assert_eq!(c_def, vec![RotationCommand::SyncProtect]);

        // Exact boundary: 5m + 1ms away -> NOT deferred, triggers close.
        let (s_outside, c_outside) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: now,
                legs: profitable_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(40.0),
                current_net_apr_pct: Some(30.0),
                next_funding_time_ms: Some(now + SETTLEMENT_DEFER_WINDOW_MS + 1),
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_outside.phase, RotationPhase::Closing);
        assert!(matches!(
            c_outside[0],
            RotationCommand::StartClose { urgent: false, .. }
        ));

        // Urgent corridor breach inside 5m window -> MUST NOT defer (urgent: true).
        let (s_urg, c_urg) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: now,
                legs: hedged_legs(corridor.upper_close_px),
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(40.0),
                current_net_apr_pct: Some(30.0),
                next_funding_time_ms: Some(now + 2 * 60_000),
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_urg.phase, RotationPhase::Closing);
        assert!(matches!(
            c_urg[0],
            RotationCommand::StartClose { urgent: true, .. }
        ));
    }

    #[test]
    fn accrued_funding_fields_reset_on_lifecycle_transitions() {
        let params = RotationParams::default();

        let (s_cand, _) = step(
            &populated_state(RotationPhase::Idle),
            RotationEvent::CandidateSelected {
                now_ms: 1_000,
                symbol: "BTC".into(),
                leg_a_symbol: "BTC".into(),
                leg_b_symbol: format!("{}-USD", "BTC"),
                direction: DirectionChoice::LongAShortB,
                anchor_px: 100_000.0,
                safe_leverage: 10.0,
                target_qty: 0.1,
            },
            &params,
        );
        assert_eq!(s_cand.accrued_funding_usd, 0.0);
        assert_eq!(s_cand.last_funding_bucket, None);

        let (s_open, _) = step(
            &populated_state(RotationPhase::Opening),
            RotationEvent::OpenCompleted {
                now_ms: 2_000,
                anchor_px: 100_000.0,
                filled_qty: 0.1,
            },
            &params,
        );
        assert_eq!(s_open.accrued_funding_usd, 0.0);
        assert_eq!(s_open.last_funding_bucket, None);

        let (s_abort, _) = step(
            &populated_state(RotationPhase::Opening),
            RotationEvent::OpenAborted {
                now_ms: 2_000,
                reason: "abort".into(),
            },
            &params,
        );
        assert_eq!(s_abort.accrued_funding_usd, 0.0);
        assert_eq!(s_abort.last_funding_bucket, None);

        let (s_close, _) = step(
            &populated_state(RotationPhase::Closing),
            RotationEvent::CloseCompleted {
                now_ms: 3_000,
                reason: "done".into(),
            },
            &params,
        );
        assert_eq!(s_close.accrued_funding_usd, 0.0);
        assert_eq!(s_close.last_funding_bucket, None);

        let (s_rec, _) = step(
            &populated_state(RotationPhase::Reconciling),
            RotationEvent::ReconcileCompleted {
                now_ms: 4_000,
                reason: "flat".into(),
            },
            &params,
        );
        assert_eq!(s_rec.accrued_funding_usd, 0.0);
        assert_eq!(s_rec.last_funding_bucket, None);

        let (s_flat, _) = step(
            &populated_state(RotationPhase::Holding),
            RotationEvent::HoldingTick {
                now_ms: 5_000,
                legs: ObservedLegs::default(),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: None,
                current_net_apr_pct: None,
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_flat.accrued_funding_usd, 0.0);
        assert_eq!(s_flat.last_funding_bucket, None);
    }

    proptest! {
        #[test]
        fn cycle_count_is_monotonically_non_decreasing_and_idle_clears_symbol(
            steps in prop::collection::vec(0u8..7u8, 1..40),
        ) {
            let params = RotationParams::default();
            let mut state = RotationState::default();
            let mut now = 1_000_000i64;
            for code in steps {
                now += 65_000;
                let prev_cycles = state.cycle_count;
                let ev = match code {
                    0 => RotationEvent::CandidateSelected {
                        now_ms: now,
                        symbol: "BTC".into(),
                leg_a_symbol: "BTC".into(),
                leg_b_symbol: format!("{}-USD", "BTC"),
                        direction: DirectionChoice::LongAShortB,
                        anchor_px: 100_000.0,
                        safe_leverage: 10.0,
                        target_qty: 0.05,
                    },
                    1 => RotationEvent::OpenCompleted {
                        now_ms: now,
                        anchor_px: 100_000.0,
                        filled_qty: 0.05,
                    },
                    2 => RotationEvent::OpenAborted { now_ms: now, reason: "abort".into() },
                    3 => RotationEvent::CloseCompleted { now_ms: now, reason: "done".into() },
                    4 => RotationEvent::ImbalanceDetected { now_ms: now, reason: "imb".into() },
                    5 => RotationEvent::ReconcileCompleted { now_ms: now, reason: "ok".into() },
                    _ => RotationEvent::TimerTick { now_ms: now },
                };
                let (next, _) = step(&state, ev, &params);
                prop_assert!(next.cycle_count >= prev_cycles);
                if next.phase == RotationPhase::Idle {
                    prop_assert!(next.active_symbol.is_none());
                }
                state = next;
            }
        }

        #[test]
        fn strong_oracle_cycle_count_and_cooldown_invariants_across_all_events(
            steps in prop::collection::vec((0u8..11u8, 1_000i64..2_500_000i64), 1..60),
        ) {
            let params = RotationParams::default();
            let mut state = RotationState::default();
            let mut now = 1_000_000i64;

            for (code, dt) in steps {
                now += dt;
                let prev = state.clone();
                let (ev, is_close_completed, is_flat_holding_tick, is_trading_bound, is_imbalance) = match code {
                    0 => (
                        RotationEvent::CandidateSelected {
                            now_ms: now,
                            symbol: "BTC".into(),
                leg_a_symbol: "BTC".into(),
                leg_b_symbol: format!("{}-USD", "BTC"),
                            direction: DirectionChoice::LongAShortB,
                            anchor_px: 100_000.0,
                            safe_leverage: 10.0,
                            target_qty: 0.1,
                        },
                        false, false, false, false,
                    ),
                    1 => (
                        RotationEvent::OpenCompleted {
                            now_ms: now,
                            anchor_px: 100_000.0,
                            filled_qty: 0.1,
                        },
                        false, false, false, false,
                    ),
                    2 => (
                        RotationEvent::OpenAborted { now_ms: now, reason: "abort".into() },
                        false, false, false, false,
                    ),
                    3 => (
                        RotationEvent::CloseCompleted { now_ms: now, reason: "done".into() },
                        true, false, false, false,
                    ),
                    4 => (
                        RotationEvent::ImbalanceDetected { now_ms: now, reason: "imb".into() },
                        false, false, false, true,
                    ),
                    5 => (
                        RotationEvent::ReconcileCompleted { now_ms: now, reason: "ok".into() },
                        false, false, false, false,
                    ),
                    6 => (
                        RotationEvent::TradingBoundHit { now_ms: now, reason: "bound".into() },
                        false, false, true, false,
                    ),
                    7 => (
                        RotationEvent::HoldingTick {
                            now_ms: now,
                            legs: ObservedLegs::default(), // both flat
                            step_a: 0.001,
                step_b: 0.001,
                            corridor: None,
                            current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                            next_funding_time_ms: None,
                switch_migration_justified: false,
                        },
                        false, true, false, false,
                    ),
                    8 => (
                        RotationEvent::HoldingTick {
                            now_ms: now,
                            legs: ObservedLegs {
                                qty_a: 0.1,
                                qty_b: -0.1,
                                unrealized_pnl_usd: 0.0,
                                mark_px: 100_000.0,
                                accrued_funding_usd: 0.0,
                    est_round_trip_cost_usd: 1.0,
                                settled_funding_usd: None,
                                elastic_tp_bps: None,
            arbiter_preempt_justified: false,
                                pay_next_funding_ms: None,
                                next_settlement_carry_bps: None,
            auto_hold_min: None,
            auto_hold_max: None,
            has_executable_close_pnl: true,
            close_pnl_source: ClosePnlSource::ExecutableL2,
            executable_close_pnl_usd: None,
            executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
                            },
                            step_a: 0.001,
                step_b: 0.001,
                            corridor: None,
                            current_gross_apr_pct: Some(50.0),
                            current_net_apr_pct: Some(50.0),
                            next_funding_time_ms: None,
                            switch_migration_justified: false,
                        },
                        false, false, false, false,
                    ),
                    9 => (
                        RotationEvent::HoldingTick {
                            now_ms: now,
                            legs: ObservedLegs {
                                qty_a: 0.1,
                                qty_b: 0.0,
                                unrealized_pnl_usd: 0.0,
                                mark_px: 100_000.0,
                                accrued_funding_usd: 0.0,
                    est_round_trip_cost_usd: 1.0,
                                settled_funding_usd: None,
                                elastic_tp_bps: None,
            arbiter_preempt_justified: false,
                                pay_next_funding_ms: None,
                                next_settlement_carry_bps: None,
            auto_hold_min: None,
            auto_hold_max: None,
            has_executable_close_pnl: true,
            close_pnl_source: ClosePnlSource::ExecutableL2,
            executable_close_pnl_usd: None,
            executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
                            },
                            step_a: 0.001,
                step_b: 0.001,
                            corridor: None,
                            current_gross_apr_pct: Some(50.0),
                            current_net_apr_pct: Some(50.0),
                            next_funding_time_ms: None,
                            switch_migration_justified: false,
                        },
                        false, false, false, false,
                    ),
                    _ => (
                        RotationEvent::TimerTick { now_ms: now },
                        false, false, false, false,
                    ),
                };

                let is_reconcile_completed = matches!(ev, RotationEvent::ReconcileCompleted { .. });
                let (next, cmds) = step(&prev, ev, &params);
                let expected_inc = (prev.phase == RotationPhase::Closing && is_close_completed)
                    || (prev.phase == RotationPhase::Holding && is_flat_holding_tick)
                    || (prev.phase == RotationPhase::Reconciling && prev.active_symbol.is_some() && is_reconcile_completed);
                prop_assert_eq!(
                    next.cycle_count,
                    prev.cycle_count + u64::from(expected_inc)
                );

                if next.phase == RotationPhase::Cooldown {
                    prop_assert!(next.active_symbol.is_none());
                }
                if is_trading_bound {
                    prop_assert_eq!(next.phase, RotationPhase::Paused);
                    prop_assert_eq!(next.resume_at_ms, Some(now + TRADING_BOUND_PAUSE_MINUTES * 60_000));
                }
                if is_imbalance {
                    prop_assert_eq!(next.phase, RotationPhase::Reconciling);
                    let has_reconcile = matches!(cmds.first(), Some(RotationCommand::ReconcileOrphan { .. }));
                    prop_assert!(has_reconcile);
                }

                state = next;
            }
        }

        #[test]
        fn observed_legs_invariants_mutual_exclusion_and_symmetry(
            qty_a in -1_000.0f64..1_000.0f64,
            qty_b in -1_000.0f64..1_000.0f64,
            step_size in -1.0f64..1.0f64,
        ) {
            let legs = ObservedLegs {
                qty_a,
                qty_b,
                ..Default::default()
            };
            let swapped = ObservedLegs {
                qty_a: qty_b,
                qty_b: qty_a,
                ..Default::default()
            };
            let negated = ObservedLegs {
                qty_a: -qty_a,
                qty_b: -qty_b,
                ..Default::default()
            };
            prop_assert!(!(legs.both_flat(step_size, step_size) && legs.is_hedged(step_size, step_size)));
            prop_assert_eq!(legs.both_flat(step_size, step_size), swapped.both_flat(step_size, step_size));
            prop_assert_eq!(legs.is_hedged(step_size, step_size), swapped.is_hedged(step_size, step_size));
            prop_assert_eq!(legs.is_hedged(step_size, step_size), negated.is_hedged(step_size, step_size));
        }
    }

    #[test]
    fn settle_manual_close_includes_prior_closed_tranches_and_accrued_funding() {
        let st = RotationState {
            active_symbol: Some("ETH".to_string()),
            opened_at_ms: Some(1000),
            accrued_funding_usd: 4.5,
            ledger_funding_usd: None,
            last_ledger_reconcile_ms: None,
            last_settled_ms_a: None,
            last_settled_ms_b: None,
            mild_neg_since_ms: None,
            entry_fee_usd: None,
            closed_tranche_notional_usd: 600.0,
            closed_tranche_fee_usd: 0.72,
            closed_tranche_pnl_usd: 12.0,
            ..Default::default()
        };

        let settled =
            RotationState::settle_manual_close(Some(&st), 400.0, 0.24, 8.0, 500, "FALLBACK", 2000);
        assert_eq!(settled.opened_at, 1000);
        assert_eq!(settled.symbol, "ETH");
        assert!((settled.notional_usd - 1000.0).abs() < 1e-9);
        assert!((settled.fee_usd - (0.72 + 0.48)).abs() < 1e-9);
        assert!((settled.price_pnl_usd - 20.0).abs() < 1e-9);
        assert!((settled.accrued_funding_usd - 4.5).abs() < 1e-9);
        assert!((settled.net_pnl_usd - (20.0 + 4.5 - 1.2)).abs() < 1e-9);
    }

    #[test]
    fn omega_two_zone_stop_bleed_and_exponential_backoff() {
        let params = RotationParams::default();
        let mut holding = populated_state(RotationPhase::Holding);
        holding.opened_at_ms = Some(10_000);
        let now = 70_000;

        // Severe negative gross APR (-25%) -> urgent: true
        let (s_sev, c_sev) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: now,
                legs: hedged_legs(3_000.0),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(-25.0),
                current_net_apr_pct: Some(-30.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_sev.phase, RotationPhase::Closing);
        assert!(s_sev.close_urgent);
        assert!(matches!(
            &c_sev[0],
            RotationCommand::StartClose { reason, urgent: true } if reason == "negative_funding"
        ));

        // CloseCompleted records 15m backoff -> 30m on 2nd consecutive stop
        let (s_cd1, _) = step(
            &s_sev,
            RotationEvent::CloseCompleted {
                now_ms: now + 1_000,
                reason: "negative_funding".into(),
            },
            &params,
        );
        assert!(s_cd1.is_symbol_cooled_down("ETH", now + 1_000 + 10 * 60_000));
        assert!(!s_cd1.is_symbol_cooled_down("ETH", now + 1_000 + 15 * 60_000));

        // Second consecutive stop doubles to 30m
        let mut s_closing2 = s_cd1.clone();
        s_closing2.phase = RotationPhase::Closing;
        s_closing2.active_symbol = Some("ETH".into());
        let (s_cd2, _) = step(
            &s_closing2,
            RotationEvent::CloseCompleted {
                now_ms: now + 2_000,
                reason: "negative_funding".into(),
            },
            &params,
        );
        assert!(s_cd2.is_symbol_cooled_down("ETH", now + 2_000 + 25 * 60_000));
        assert!(!s_cd2.is_symbol_cooled_down("ETH", now + 2_000 + 30 * 60_000));
    }

    #[test]
    fn adverse_basis_stop_hard_exit_and_formula() {
        // Formula: min(0.5 * corridor_pct, max(corridor_pct - protect_liq_buffer_pct, 0.5))
        // corridor_pct = 5.0%, protect_liq_buffer_pct = 2.0% => min(2.5, 3.0) = 2.5%
        assert!((adverse_basis_stop_pct(5.0, 2.0) - 2.5).abs() < 1e-9);
        // corridor_pct = 3.0%, protect_liq_buffer_pct = 2.0% => min(1.5, 1.0) = 1.0%
        assert!((adverse_basis_stop_pct(3.0, 2.0) - 1.0).abs() < 1e-9);

        let params = RotationParams {
            min_corridor_pct: 5.0,
            protect_liq_buffer_pct: 2.0,
            ..Default::default()
        };
        let mut holding = populated_state(RotationPhase::Holding);
        holding.opened_at_ms = Some(10_000);
        let corridor = sample_corridor(3_000.0); // corridor_pct ~ 5%

        // Below threshold -> stays Holding
        let mut legs_ok = hedged_legs(3_000.0);
        legs_ok.adverse_basis_pct = Some(1.0);
        let (s_ok, _) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + 60_000,
                legs: legs_ok,
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(40.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_ok.phase, RotationPhase::Holding);

        // At/above threshold -> immediate urgent hard exit (adverse_basis_stop)
        let mut legs_breach = hedged_legs(3_000.0);
        legs_breach.adverse_basis_pct = Some(3.0);
        let (s_stop, c_stop) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + 60_000,
                legs: legs_breach,
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(40.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_stop.phase, RotationPhase::Closing);
        assert!(s_stop.close_urgent);
        assert!(matches!(
            &c_stop[0],
            RotationCommand::StartClose { reason, urgent: true } if reason == "adverse_basis_stop"
        ));
    }

    #[test]
    fn settlement_defer_respects_split_clock_and_funding_cliff_capture() {
        let now = 1_700_000_000_000i64;
        // Within 5m of recv settlement, no pay leg earlier, no cliff gain -> defer.
        assert!(should_defer_for_settlement(&SettlementDeferInput {
            now_ms: now,
            recv_next_funding_ms: Some(now + 120_000),
            pay_next_funding_ms: None,
            held_sec: 300,
            real_net_pnl_usd: 1.0,
            net_gain_bps: 2.0,
            next_settlement_carry_bps: Some(3.0),
        }));
        // Split-clock: paying leg settles at +60s, receiving leg at +120s -> do NOT defer.
        assert!(!should_defer_for_settlement(&SettlementDeferInput {
            now_ms: now,
            recv_next_funding_ms: Some(now + 120_000),
            pay_next_funding_ms: Some(now + 60_000),
            held_sec: 300,
            real_net_pnl_usd: 1.0,
            net_gain_bps: 2.0,
            next_settlement_carry_bps: Some(3.0),
        }));
        // Funding-cliff capture: net_gain_bps 3.6 >= 1.2 * 3.0 -> do NOT defer (lock gains early).
        assert!(!should_defer_for_settlement(&SettlementDeferInput {
            now_ms: now,
            recv_next_funding_ms: Some(now + 120_000),
            pay_next_funding_ms: Some(now + 180_000),
            held_sec: 300,
            real_net_pnl_usd: 1.0,
            net_gain_bps: 3.6,
            next_settlement_carry_bps: Some(3.0),
        }));
        // Before TAKE_PROFIT_MIN_HOLD_SEC -> still defer.
        assert!(should_defer_for_settlement(&SettlementDeferInput {
            now_ms: now,
            recv_next_funding_ms: Some(now + 120_000),
            pay_next_funding_ms: None,
            held_sec: 60,
            real_net_pnl_usd: 5.0,
            net_gain_bps: 10.0,
            next_settlement_carry_bps: Some(3.0),
        }));
    }

    #[test]
    fn phantom_accrued_funding_cannot_trigger_voluntary_tp_when_settled_is_zero() {
        let st = RotationState {
            phase: RotationPhase::Holding,
            active_symbol: Some("BTC".into()),
            direction: Some(DirectionChoice::LongAShortB),
            anchor_px: Some(100_000.0),
            safe_leverage: Some(5.0),
            target_qty: Some(0.1),
            opened_at_ms: Some(1_000_000),
            ..Default::default()
        };

        let params = RotationParams {
            take_profit_min_usd: 5.0,
            ..Default::default()
        };
        let legs = ObservedLegs {
            qty_a: 0.1,
            qty_b: -0.1,
            unrealized_pnl_usd: 0.0,
            mark_px: 100_000.0,
            est_round_trip_cost_usd: 1.0,
            accrued_funding_usd: 12.0,         // phantom linear preview
            settled_funding_usd: Some(0.0),    // REST-settled cash is still 0
            elastic_tp_bps: Some(5.0),
            arbiter_preempt_justified: false,
            ..Default::default()
        };
        let (next, cmds) = step(
            &st,
            RotationEvent::HoldingTick {
                now_ms: 1_000_000 + 300_000,
                legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(40.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(
            next.phase,
            RotationPhase::Holding,
            "phantom accrued funding must not trigger premature take-profit, cmds={:?}",
            cmds
        );
    }

    #[test]
    fn settle_manual_close_uses_recorded_entry_fee_instead_of_doubling_exit_fee() {
        let st = RotationState {
            active_symbol: Some("ETH".into()),
            opened_at_ms: Some(1_000),
            entry_fee_usd: Some(0.25), // maker entry
            accrued_funding_usd: 4.0,
            ..Default::default()
        };
        let settled = RotationState::settle_manual_close(
            Some(&st),
            1_000.0,
            1.50, // taker urgent exit
            2.0,
            500,
            "ETH",
            2_000,
        );
        assert!(
            (settled.fee_usd - 1.75).abs() < 1e-9,
            "expected entry(0.25) + exit(1.50) = 1.75, got {}",
            settled.fee_usd
        );
        assert!((settled.net_pnl_usd - (2.0 + 4.0 - 1.75)).abs() < 1e-9);
    }

    #[test]
    fn settle_manual_close_preserves_zero_and_negative_maker_rebate_entry_fee() {
        let st_zero = RotationState {
            active_symbol: Some("BTC".into()),
            opened_at_ms: Some(1_000),
            entry_fee_usd: Some(0.0), // zero-fee venue must NOT fall back to 2x exit_fee
            ..Default::default()
        };
        let settled_zero = RotationState::settle_manual_close(
            Some(&st_zero),
            1_000.0,
            1.50,
            2.0,
            500,
            "BTC",
            2_000,
        );
        assert!((settled_zero.fee_usd - 1.50).abs() < 1e-9);

        let st_rebate = RotationState {
            active_symbol: Some("BTC".into()),
            opened_at_ms: Some(1_000),
            entry_fee_usd: Some(-0.20), // negative maker rebate
            ..Default::default()
        };
        let settled_rebate = RotationState::settle_manual_close(
            Some(&st_rebate),
            1_000.0,
            1.50,
            2.0,
            500,
            "BTC",
            2_000,
        );
        assert!((settled_rebate.fee_usd - 1.30).abs() < 1e-9);
    }

    #[test]
    fn reconcile_open_aborted_and_both_flat_clear_stale_fields_and_backoff() {
        let params = RotationParams::default();

        // 1. ReconcileCompleted clears close_reason & wait_started_ms and applies exponential backoff.
        let st_rec = RotationState {
            phase: RotationPhase::Reconciling,
            active_symbol: Some("sol".into()),
            close_reason: Some("corridor_breach".into()),
            wait_started_ms: Some(1_000),
            ..Default::default()
        };
        let (after_rec, _) = step(
            &st_rec,
            RotationEvent::ReconcileCompleted {
                now_ms: 10_000,
                reason: "fixed".into(),
            },
            &params,
        );
        assert_eq!(after_rec.phase, RotationPhase::Cooldown);
        assert_eq!(after_rec.close_reason, None);
        assert_eq!(after_rec.wait_started_ms, None);
        assert!(after_rec.is_symbol_cooled_down("SOL", 10_001));
        assert_eq!(
            after_rec.symbol_cooldowns.get("SOL").map(|c| c.consecutive_stops),
            Some(1)
        );
        // Second ReconcileCompleted on same symbol doubles the backoff window.
        let mut st_rec2 = after_rec.clone();
        st_rec2.phase = RotationPhase::Reconciling;
        st_rec2.active_symbol = Some("SOL".into());
        let (after_rec2, _) = step(
            &st_rec2,
            RotationEvent::ReconcileCompleted {
                now_ms: 20_000,
                reason: "fixed again".into(),
            },
            &params,
        );
        let cd2 = after_rec2.symbol_cooldowns.get("SOL").expect("cooldown");
        assert_eq!(cd2.consecutive_stops, 2);
        assert_eq!(cd2.blocked_until_ms, 20_000 + SYMBOL_BACKOFF_BASE_MS * 2);

        // 2. OpenAborted clears close_reason & wait_started_ms.
        let st_open = RotationState {
            phase: RotationPhase::Opening,
            active_symbol: Some("BTC".into()),
            close_reason: Some("stale".into()),
            wait_started_ms: Some(2_000),
            ..Default::default()
        };
        let (after_abort, _) = step(
            &st_open,
            RotationEvent::OpenAborted {
                now_ms: 5_000,
                reason: "aborted".into(),
            },
            &params,
        );
        assert_eq!(after_abort.phase, RotationPhase::Cooldown);
        assert_eq!(after_abort.close_reason, None);
        assert_eq!(after_abort.wait_started_ms, None);

        // 3. HoldingTick::both_flat clears close_reason & wait_started_ms.
        let st_hold = RotationState {
            phase: RotationPhase::Holding,
            active_symbol: Some("ETH".into()),
            close_reason: Some("stale_close".into()),
            wait_started_ms: Some(3_000),
            opened_at_ms: Some(1_000),
            ..Default::default()
        };
        let (after_flat, _) = step(
            &st_hold,
            RotationEvent::HoldingTick {
                now_ms: 15_000,
                legs: ObservedLegs {
                    qty_a: 0.0,
                    qty_b: 0.0,
                    mark_px: 3_000.0,
                    unrealized_pnl_usd: 0.0,
                    est_round_trip_cost_usd: 0.0,
                    accrued_funding_usd: 0.0,
                    settled_funding_usd: None,
                    elastic_tp_bps: None,
            arbiter_preempt_justified: false,
                    auto_hold_min: None,
                    auto_hold_max: None,
                    has_executable_close_pnl: true,
                    close_pnl_source: ClosePnlSource::ExecutableL2,
                    executable_close_pnl_usd: None,
                    executable_close_gross_pnl_usd: None,
                    pay_next_funding_ms: None,
                    next_settlement_carry_bps: None,
                    adverse_basis_pct: None,
                },
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(0.0),
                current_net_apr_pct: Some(0.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(after_flat.phase, RotationPhase::Cooldown);
        assert_eq!(after_flat.close_reason, None);
        assert_eq!(after_flat.wait_started_ms, None);
    }

    #[test]
    fn voluntary_exits_fail_closed_on_mark_price_fallback_while_safety_exits_still_fire() {
        let params = RotationParams {
            take_profit_min_usd: 5.0,
            min_apr_pct: 10.0,
            tp_buffer_bps: 0.0,
            ..Default::default()
        };
        let mut holding = populated_state(RotationPhase::Holding);
        holding.opened_at_ms = Some(10_000);

        let mut fallback_legs = hedged_legs(3_000.0);
        fallback_legs.unrealized_pnl_usd = 50.0;
        fallback_legs.est_round_trip_cost_usd = 1.0;
        fallback_legs.elastic_tp_bps = Some(5.0);
        fallback_legs.has_executable_close_pnl = false;
        fallback_legs.close_pnl_source = ClosePnlSource::MarkPriceFallback;
        fallback_legs.executable_close_pnl_usd = None;

        // take_profit, omega_elastic_tp, breakeven_decay, migration_switch must ALL stay Holding.
        let (s_vol, c_vol) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + 65 * 60_000,
                legs: fallback_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(5.0),
                current_net_apr_pct: Some(2.0),
                next_funding_time_ms: None,
                switch_migration_justified: true,
            },
            &params,
        );
        assert_eq!(s_vol.phase, RotationPhase::Holding);
        assert!(!c_vol
            .iter()
            .any(|c| matches!(c, RotationCommand::StartClose { .. })));

        // Safety exit 1: corridor_breach fires even on MarkPriceFallback.
        let (s_corr, c_corr) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + 180_000,
                legs: fallback_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(sample_corridor(2_500.0)), // mark 3000 > upper_close 2550
                current_gross_apr_pct: Some(5.0),
                current_net_apr_pct: Some(2.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_corr.phase, RotationPhase::Closing);
        assert!(matches!(
            &c_corr[0],
            RotationCommand::StartClose { reason, urgent: true } if reason == "corridor_breach"
        ));

        // Safety exit 2: severe negative_funding fires even on MarkPriceFallback.
        let (s_neg, c_neg) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + 180_000,
                legs: fallback_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(-25.0),
                current_net_apr_pct: Some(-30.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_neg.phase, RotationPhase::Closing);
        assert!(matches!(
            &c_neg[0],
            RotationCommand::StartClose { reason, urgent: true } if reason == "negative_funding"
        ));

        // Safety exit 3: adverse_basis_stop fires even on MarkPriceFallback.
        let mut basis_fallback_legs = fallback_legs;
        basis_fallback_legs.adverse_basis_pct = Some(5.0);
        let (s_abs, c_abs) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + 180_000,
                legs: basis_fallback_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(sample_corridor(3_000.0)),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(40.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_abs.phase, RotationPhase::Closing);
        assert!(matches!(
            &c_abs[0],
            RotationCommand::StartClose { reason, urgent: true } if reason == "adverse_basis_stop"
        ));
    }

    #[test]
    fn take_profit_uses_executable_l2_pnl_not_mark_price_spike() {
        let params = RotationParams {
            take_profit_min_usd: 2.0,
            tp_buffer_bps: 0.0,
            ..Default::default()
        };
        let mut holding = populated_state(RotationPhase::Holding);
        holding.opened_at_ms = Some(10_000);

        // Mark price spikes +50 USD, but executable L2 close PnL is only +0.5 USD (< 2.0).
        let mut legs = hedged_legs(3_000.0);
        legs.unrealized_pnl_usd = 50.0;
        legs.est_round_trip_cost_usd = 1.0;
        legs.has_executable_close_pnl = true;
        legs.close_pnl_source = ClosePnlSource::ExecutableL2;
        legs.executable_close_pnl_usd = Some(0.5);

        let (s_hold, cmds_hold) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + TAKE_PROFIT_MIN_HOLD_SEC * 1_000,
                legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(30.0),
                current_net_apr_pct: Some(25.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_hold.phase, RotationPhase::Holding, "mark spike must not fire take_profit");
        assert!(!cmds_hold.iter().any(|c| matches!(c, RotationCommand::StartClose { .. })));

        // Once executable L2 close PnL reaches +3.0 USD (>= 2.0), take_profit fires.
        legs.executable_close_pnl_usd = Some(3.0);
        let (s_close, cmds_close) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + TAKE_PROFIT_MIN_HOLD_SEC * 1_000,
                legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(30.0),
                current_net_apr_pct: Some(25.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_close.phase, RotationPhase::Closing);
        assert!(cmds_close.iter().any(|c| matches!(c, RotationCommand::StartClose { reason, urgent: false } if reason == "take_profit")));
    }

    #[test]
    fn executable_close_pnl_usd_overrides_mark_price_in_voluntary_tp() {
        let params = RotationParams {
            take_profit_min_usd: 5.0,
            tp_buffer_bps: 0.0,
            ..Default::default()
        };
        let mut holding = populated_state(RotationPhase::Holding);
        holding.opened_at_ms = Some(10_000);

        // Mark price says +20 USD profit, but executable L2 close PnL is only +2 USD (< 5.0).
        let mut legs = hedged_legs(3_000.0);
        legs.unrealized_pnl_usd = 20.0;
        legs.est_round_trip_cost_usd = 1.0;
        legs.has_executable_close_pnl = true;
        legs.close_pnl_source = ClosePnlSource::ExecutableL2;
        legs.executable_close_pnl_usd = Some(2.0);
        let (s_no, _) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + TAKE_PROFIT_MIN_HOLD_SEC * 1_000,
                legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(30.0),
                current_net_apr_pct: Some(25.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_no.phase, RotationPhase::Holding);

        // Executable L2 close PnL >= 5.0 triggers take_profit cleanly.
        legs.executable_close_pnl_usd = Some(6.0);
        let (s_yes, c_yes) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + TAKE_PROFIT_MIN_HOLD_SEC * 1_000,
                legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(30.0),
                current_net_apr_pct: Some(25.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(s_yes.phase, RotationPhase::Closing);
        assert!(matches!(
            &c_yes[0],
            RotationCommand::StartClose { reason, urgent: false } if reason == "take_profit"
        ));
    }

    #[test]
    fn revert_closing_to_holding_preserves_cycle_fields_and_refuses_when_urgent() {
        let params = RotationParams {
            protect_orders: true,
            ..Default::default()
        };
        let mut closing = populated_state(RotationPhase::Closing);
        closing.opened_at_ms = Some(123_456);
        closing.wait_started_ms = Some(999_000);
        closing.close_urgent = false;
        closing.close_reason = Some("take_profit".into());
        closing.accrued_funding_usd = 4.5;
        closing.entry_fee_usd = Some(1.2);
        closing.closed_tranche_notional_usd = 500.0;
        closing.closed_tranche_fee_usd = 0.5;
        closing.closed_tranche_pnl_usd = 2.5;
        closing.cycle_count = 7;

        let (reverted, cmds) = step(
            &closing,
            RotationEvent::RevertClosingToHolding {
                now_ms: 1_000_000,
                reason: "L2 profit dropped below threshold".into(),
            },
            &params,
        );
        assert_eq!(reverted.phase, RotationPhase::Holding);
        assert!(!reverted.close_urgent);
        assert_eq!(reverted.wait_started_ms, None);
        assert_eq!(reverted.close_reason, None);
        assert_eq!(reverted.opened_at_ms, Some(123_456));
        assert!((reverted.accrued_funding_usd - 4.5).abs() < 1e-12);
        assert_eq!(reverted.entry_fee_usd, Some(1.2));
        assert!((reverted.closed_tranche_notional_usd - 500.0).abs() < 1e-12);
        assert!((reverted.closed_tranche_fee_usd - 0.5).abs() < 1e-12);
        assert!((reverted.closed_tranche_pnl_usd - 2.5).abs() < 1e-12);
        assert_eq!(reverted.cycle_count, 7);
        assert!(cmds.contains(&RotationCommand::SyncProtect));

        // Urgent close MUST NEVER revert.
        let mut urgent_closing = closing;
        urgent_closing.close_urgent = true;
        urgent_closing.close_reason = Some("omega_elastic_tp".into());
        let (stayed, stayed_cmds) = step(
            &urgent_closing,
            RotationEvent::RevertClosingToHolding {
                now_ms: 1_000_000,
                reason: "should be ignored".into(),
            },
            &params,
        );
        assert_eq!(stayed.phase, RotationPhase::Closing);
        assert!(stayed.close_urgent);
        assert_eq!(stayed.close_reason.as_deref(), Some("omega_elastic_tp"));
        assert_eq!(stayed.wait_started_ms, Some(999_000));
        assert!(stayed_cmds.is_empty());
    }
    #[test]
    fn omega_elastic_tp_uses_executable_gross_without_double_counting_depth_cost() {
        let mut st = populated_state(RotationPhase::Holding);
        st.opened_at_ms = Some(10_000);

        // Notional = 10_000 USD. Target = 12 bps (12 USD gross).
        // Real executable L2 gross PnL is only +8.0 USD (8 bps < 12 bps target),
        // net after 2 USD fees is +6.0 USD, while est_round_trip_cost_usd is 10.0 USD (fees + large depth_cost_bps).
        // Old bug: exec_pnl (6.0) + est_round_trip_cost_usd (10.0) = 16.0 USD (16 bps >= 12 bps) -> false early TP!
        // Fixed: uses executable_close_gross_pnl_usd (8.0 USD = 8 bps < 12 bps) -> holds position.
        let legs = ObservedLegs {
            qty_a: 0.1,
            qty_b: -0.1,
            unrealized_pnl_usd: 8.0,
            mark_px: 100_000.0,
            est_round_trip_cost_usd: 10.0,
            accrued_funding_usd: 0.0,
            settled_funding_usd: Some(0.0),
            elastic_tp_bps: Some(12.0),
            arbiter_preempt_justified: false,
            has_executable_close_pnl: true,
            close_pnl_source: ClosePnlSource::ExecutableL2,
            executable_close_pnl_usd: Some(6.0),
            executable_close_gross_pnl_usd: Some(8.0),
            ..ObservedLegs::default()
        };
        let params = RotationParams::default();
        let (next, cmds) = step(
            &st,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + TAKE_PROFIT_MIN_HOLD_SEC * 1_000,
                legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(30.0),
                current_net_apr_pct: Some(25.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(
            next.phase,
            RotationPhase::Holding,
            "must NOT false-trigger omega_elastic_tp by double-counting depth_cost_bps"
        );
        assert!(
            !cmds.iter().any(|c| matches!(c, RotationCommand::StartClose { .. })),
            "must NOT emit StartClose when real executable L2 gross PnL is below elastic_tp_bps"
        );
    }

    #[test]
    fn elastic_tp_triggers_on_net_gain_without_double_counting_round_trip_cost() {
        let mut st = populated_state(RotationPhase::Holding);
        st.opened_at_ms = Some(10_000);
        // With c_eff_bps = 18.0, net elastic_tp_bps = 0.80 + 0.14 * 18.0 = 3.32 bps.
        // Notional = 10_000 USD => 3.5 bps net = +3.50 USD executable net PnL (already net of fees/L2).
        let legs = ObservedLegs {
            qty_a: 0.1,
            qty_b: -0.1,
            unrealized_pnl_usd: 21.5,
            mark_px: 100_000.0,
            est_round_trip_cost_usd: 18.0,
            accrued_funding_usd: 0.0,
            settled_funding_usd: Some(0.0),
            elastic_tp_bps: Some(0.80 + 0.14 * 18.0),
            arbiter_preempt_justified: false,
            has_executable_close_pnl: true,
            close_pnl_source: ClosePnlSource::ExecutableL2,
            executable_close_pnl_usd: Some(3.5),
            executable_close_gross_pnl_usd: Some(21.5),
            ..ObservedLegs::default()
        };
        let params = RotationParams::default();
        let (next, cmds) = step(
            &st,
            RotationEvent::HoldingTick {
                now_ms: 10_000 + TAKE_PROFIT_MIN_HOLD_SEC * 1_000,
                legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(30.0),
                current_net_apr_pct: Some(25.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(next.phase, RotationPhase::Closing);
        assert!(
            cmds.iter().any(|c| matches!(
                c,
                RotationCommand::StartClose { reason, urgent: false } if reason == "take_profit"
            )),
            "must trigger take_profit once net_gain_bps clears net elastic_tp_bps without double-counting c_eff_bps"
        );
    }

    #[test]
    fn loss_exit_triggers_per_symbol_exponential_backoff() {
        let params = RotationParams::default();
        let mut closing = populated_state(RotationPhase::Closing);
        closing.close_reason = Some("max_hold".to_string());
        closing.last_close_loss_exit = true;
        let now_ms = 1_000_000;
        let (after, _) = step(
            &closing,
            RotationEvent::CloseCompleted {
                now_ms,
                reason: "max_hold".to_string(),
            },
            &params,
        );
        assert_eq!(after.phase, RotationPhase::Cooldown);
        assert!(!after.last_close_loss_exit);
        let cd = after
            .symbol_cooldowns
            .get("ETH")
            .expect("ETH should enter cooldown after loss exit");
        assert!(cd.blocked_until_ms > now_ms, "cooldown deadline must be in the future");
        assert!(cd.consecutive_stops >= 1);
    }

    #[test]
    fn locked_hold_max_min_freezes_hold_cap_during_holding() {
        let params = RotationParams::default();
        let mut holding = populated_state(RotationPhase::Holding);
        let opened_ms = 500_000;
        holding.opened_at_ms = Some(opened_ms);

        // First HoldingTick locks hold_max at 120m from legs.auto_hold_max.
        let mut legs1 = hedged_legs(3000.0);
        legs1.auto_hold_min = Some(10.0);
        legs1.auto_hold_max = Some(120.0);
        let (holding_locked, cmds1) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: opened_ms + 60_000,
                legs: legs1,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(25.0),
                current_net_apr_pct: Some(20.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(holding_locked.phase, RotationPhase::Holding);
        assert_eq!(holding_locked.locked_hold_max_min, Some(120.0));
        assert!(cmds1.iter().all(|c| !matches!(c, RotationCommand::StartClose { .. })));

        // Even if dynamic legs.auto_hold_max shrinks to 12m mid-holding, locked 120m prevents premature max_hold exit at 20m.
        let mut legs2 = hedged_legs(3000.0);
        legs2.auto_hold_min = Some(10.0);
        legs2.auto_hold_max = Some(12.0);
        let (still_holding, cmds2) = step(
            &holding_locked,
            RotationEvent::HoldingTick {
                now_ms: opened_ms + 20 * 60_000,
                legs: legs2,
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(25.0),
                current_net_apr_pct: Some(20.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(still_holding.phase, RotationPhase::Holding);
        assert_eq!(still_holding.locked_hold_max_min, Some(120.0));
        assert!(cmds2.iter().all(|c| !matches!(c, RotationCommand::StartClose { .. })));
    }

    #[test]
    fn nan_gross_apr_does_not_clear_mild_negative_debounce_timer() {
        let params = RotationParams::default();
        let opened_ms = 1_700_000_000_000i64;
        let mut s = populated_state(RotationPhase::Holding);
        s.opened_at_ms = Some(opened_ms);
        s.mild_neg_since_ms = Some(opened_ms + 10_000);

        let (next, cmds) = step(
            &s,
            RotationEvent::HoldingTick {
                now_ms: opened_ms + 30_000,
                legs: hedged_legs(3000.0),
                step_a: 0.001,
                step_b: 0.001,
                corridor: None,
                current_gross_apr_pct: Some(f64::NAN),
                current_net_apr_pct: None,
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
            &params,
        );
        assert_eq!(next.phase, RotationPhase::Holding);
        assert_eq!(
            next.mild_neg_since_ms,
            Some(opened_ms + 10_000),
            "transient NaN gross APR must not reset mild_neg_since_ms"
        );
        assert!(cmds.iter().all(|c| !matches!(c, RotationCommand::StartClose { .. })));
    }
}
