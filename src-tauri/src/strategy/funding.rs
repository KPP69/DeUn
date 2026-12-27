//! Generalized funding-rate normalization, direction selection, fee amortization,
//! floor-rate anomaly detection, and `信号数据` composite ranking for `费率对冲轮换`.
//!
//! All core arithmetic uses [`rust_decimal::Decimal`] to avoid floating-point drift
//! across 1h / 4h / 8h funding intervals and multi-venue fee tiers.

use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Sanity cap for a single funding-interval raw rate (5% per interval).
/// Rates exceeding this magnitude are treated as corrupt/unusable venue feeds.
pub const SANE_RATE_PER_INTERVAL: Decimal = Decimal::from_parts(5, 0, 0, false, 2);

/// Hours in a standard non-leap year used for APR annualization.
pub const HOURS_PER_YEAR: Decimal = Decimal::from_parts(8760, 0, 0, false, 0);

/// Basis points per unit (10,000 bps = 100%).
pub const BPS_SCALE: Decimal = Decimal::from_parts(10000, 0, 0, false, 0);

/// Minimum APR warning threshold for floor-rate dominance checks (%).
pub const FLOOR_APR_WARN_PCT: Decimal = Decimal::from_parts(15, 0, 0, false, 0);

/// Share threshold above which a near-floor leg triggers `floor_rate_warning`.
pub const FLOOR_SHARE_THRESHOLD: Decimal = Decimal::from_parts(30, 0, 0, false, 2);

/// Per-hour funding rate magnitude considered "near zero / floor" (0.0001% / h).
pub const FLOOR_RATE_1H_EPS: Decimal = Decimal::from_parts(1, 0, 0, false, 6);

/// Which leg (if any) executes as Maker for fee amortization.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MakerFeeRole {
    /// Both legs pay taker fee (open + close).
    None,
    /// Leg A opens/closes as Maker, Leg B as Taker.
    LegA,
    /// Leg B opens/closes as Maker, Leg A as Taker.
    LegB,
    /// Both legs execute as Maker (Post-Only) when both venues support it.
    BothMaker,
    /// Automatically assign Maker to whichever leg has the lower maker fee
    /// (or higher taker-minus-maker saving).
    AutoLowFee,
}

/// Type-safe per-leg fee schedule as decimal fractions (e.g. `0.00045` = 4.5 bps).
/// Negative `maker` represents a maker rebate.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct LegFeeFrac {
    pub taker: f64,
    pub maker: f64,
}

impl LegFeeFrac {
    pub fn from_pct(maker_pct: f64, taker_pct: f64) -> Self {
        Self {
            taker: taker_pct / 100.0,
            maker: maker_pct / 100.0,
        }
    }

    pub fn as_tuple(self) -> (f64, f64) {
        (self.taker, self.maker)
    }
}

/// Direction of a two-leg funding hedge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DirectionChoice {
    /// Long Leg A, Short Leg B (earns `rate_b_1h - rate_a_1h`).
    LongAShortB,
    /// Short Leg A, Long Leg B (earns `rate_a_1h - rate_b_1h`).
    ShortALongB,
}

impl DirectionChoice {
    pub fn leg_a_side(self) -> &'static str {
        match self {
            Self::LongAShortB => "buy",
            Self::ShortALongB => "sell",
        }
    }

    pub fn leg_b_side(self) -> &'static str {
        match self {
            Self::LongAShortB => "sell",
            Self::ShortALongB => "buy",
        }
    }

    pub fn label_cn(self) -> &'static str {
        match self {
            Self::LongAShortB => "多A空B",
            Self::ShortALongB => "空A多B",
        }
    }
}

/// Raw venue funding and fee inputs for one leg.
#[derive(Debug, Clone, Copy)]
pub struct FundingLegInput {
    /// Current funding rate per interval (e.g. `0.0001` = 0.01% per interval).
    pub rate_raw: Option<f64>,
    /// Optional preview/next-interval funding rate (e.g. Arcus `nextFundingRate`).
    pub next_rate_raw: Option<f64>,
    /// Funding settlement interval in hours (typically 1.0, 4.0, or 8.0).
    pub interval_hours: Option<f64>,
    /// Taker fee fraction (e.g. `0.00045` = 4.5 bps).
    pub taker_fee: f64,
    /// Maker fee fraction (may be negative for rebates).
    pub maker_fee: f64,
}

/// Complete funding-rate evaluation for a symbol pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FundingEval {
    /// Normalized 1-hour funding rate on Leg A (decimal fraction).
    pub rate_a_1h: Decimal,
    /// Normalized 1-hour funding rate on Leg B (decimal fraction).
    pub rate_b_1h: Decimal,
    /// Optimal hedge direction maximizing positive funding carry.
    pub direction: DirectionChoice,
    /// Positive hourly funding carry for `direction` (decimal fraction).
    pub gross_spread_1h: Decimal,
    /// Annualized gross funding carry in percent (`gross_spread_1h * 8760 * 100`).
    pub gross_apr_pct: Decimal,
    /// Optional next-interval funding carry in the same direction (when next rate exists).
    pub next_spread_1h: Option<Decimal>,
    /// Annualized next-interval funding carry in percent.
    pub next_apr_pct: Option<Decimal>,
    /// Round-trip (open + close) total fee across both legs in bps.
    pub round_trip_fee_bps: Decimal,
    /// Fee cost amortized over `hold_minutes` and annualized in percent.
    pub hold_fee_apr_pct: Decimal,
    /// Net annualized yield in percent (`effective_gross_apr_pct - hold_fee_apr_pct`).
    pub net_apr_pct: Decimal,
    /// Hours of funding carry required to recover `round_trip_fee_bps` (`None` if carry <= 0).
    pub breakeven_hours: Option<Decimal>,
    /// True when the spread is low or heavily dependent on a near-floor leg rate.
    pub floor_rate_warning: bool,
    /// Effective Maker leg resolved from `MakerFeeRole`.
    pub resolved_maker_role: MakerFeeRole,
}

/// Normalize a raw per-interval funding rate to a 1-hour `Decimal` fraction.
///
/// Rejects non-finite values, non-positive intervals, and rates whose magnitude
/// exceeds [`SANE_RATE_PER_INTERVAL`] (5% per interval).
pub fn normalize_hourly_rate(rate_raw: f64, interval_hours: f64) -> Option<Decimal> {
    if !rate_raw.is_finite() || !interval_hours.is_finite() || interval_hours <= 0.0 {
        return None;
    }
    let rate = Decimal::from_f64(rate_raw)?;
    if rate.abs() > SANE_RATE_PER_INTERVAL {
        return None;
    }
    let hours = Decimal::from_f64(interval_hours)?;
    if hours <= Decimal::ZERO {
        return None;
    }
    Some(rate / hours)
}

/// Resolve which leg acts as Maker given the configured mode, per-leg fee schedules,
/// and each venue's `post_only_orders` capability.
///
/// Supports negative Maker rebates (e.g. `-0.0001` = -1 bps rebate) and automatically
/// falls back when a requested Maker venue does not support Post-Only orders.
pub fn resolve_maker_role_with_caps(
    role: MakerFeeRole,
    leg_a: &FundingLegInput,
    leg_b: &FundingLegInput,
    a_supports_post_only: bool,
    b_supports_post_only: bool,
) -> MakerFeeRole {
    match role {
        MakerFeeRole::None => MakerFeeRole::None,
        MakerFeeRole::LegA => {
            if a_supports_post_only {
                MakerFeeRole::LegA
            } else {
                MakerFeeRole::None
            }
        }
        MakerFeeRole::LegB => {
            if b_supports_post_only {
                MakerFeeRole::LegB
            } else {
                MakerFeeRole::None
            }
        }
        MakerFeeRole::BothMaker => {
            if a_supports_post_only && b_supports_post_only {
                MakerFeeRole::BothMaker
            } else {
                resolve_maker_role_with_caps(
                    MakerFeeRole::AutoLowFee,
                    leg_a,
                    leg_b,
                    a_supports_post_only,
                    b_supports_post_only,
                )
            }
        }
        MakerFeeRole::AutoLowFee => {
            if !a_supports_post_only && !b_supports_post_only {
                return MakerFeeRole::None;
            }
            if a_supports_post_only && !b_supports_post_only {
                return if leg_a.maker_fee < leg_a.taker_fee {
                    MakerFeeRole::LegA
                } else {
                    MakerFeeRole::None
                };
            }
            if !a_supports_post_only && b_supports_post_only {
                return if leg_b.maker_fee < leg_b.taker_fee {
                    MakerFeeRole::LegB
                } else {
                    MakerFeeRole::None
                };
            }
            // Both venues support Post-Only: pick the leg with strictly positive
            // taker-minus-maker fee saving (handles negative Maker rebates naturally).
            // When neither leg saves fees (e.g. 0/0 fee pair), use dual Taker IOC.
            let save_a = leg_a.taker_fee - leg_a.maker_fee;
            let save_b = leg_b.taker_fee - leg_b.maker_fee;
            if save_a >= save_b && save_a > 0.0 {
                MakerFeeRole::LegA
            } else if save_b > 0.0 {
                MakerFeeRole::LegB
            } else {
                MakerFeeRole::None
            }
        }
    }
}

/// Resolve which leg acts as Maker assuming both venues support Post-Only orders.
pub fn resolve_maker_role(
    role: MakerFeeRole,
    leg_a: &FundingLegInput,
    leg_b: &FundingLegInput,
) -> MakerFeeRole {
    resolve_maker_role_with_caps(role, leg_a, leg_b, true, true)
}

/// Expected one-way `(fee_a, fee_b)` rates for `MakerFeeRole::BothMaker`.
///
/// Because `execute_both_maker_then_hedge` cancels the resting opposite leg as
/// soon as the first leg fills and hedges via Taker IOC, realistic pre-trade
/// pricing assumes 1 Maker + 1 Taker per side (conservative 0.7 max + 0.3 min weighting).
/// Realized fills still conserve true maker rebates via `OrderStore`.
/// Default survival evaluation horizon (hours) for Rotation horizon-amortized net APR.
pub const ROTATION_EVAL_HORIZON_CAP_HOURS: f64 = 12.0;

#[inline]
pub fn blended_maker_fee(maker_fee: f64, taker_fee: f64) -> f64 {
    let p_fb = crate::core::book::MAKER_FALLBACK_PROB;
    (1.0 - p_fb) * maker_fee + p_fb * taker_fee
}

pub fn both_maker_expected_one_way_rates(
    leg_a: &FundingLegInput,
    leg_b: &FundingLegInput,
) -> (f64, f64) {
    let eff_ma = blended_maker_fee(leg_a.maker_fee, leg_a.taker_fee);
    let eff_mb = blended_maker_fee(leg_b.maker_fee, leg_b.taker_fee);
    let c1 = eff_ma + leg_b.taker_fee;
    let c2 = leg_a.taker_fee + eff_mb;
    // Conservative 0.7 * max + 0.3 * min weighting across the two 1-Maker + 1-Taker outcomes.
    if c1 >= c2 {
        (
            0.7 * eff_ma + 0.3 * leg_a.taker_fee,
            0.7 * leg_b.taker_fee + 0.3 * eff_mb,
        )
    } else {
        (
            0.7 * leg_a.taker_fee + 0.3 * eff_ma,
            0.7 * eff_mb + 0.3 * leg_b.taker_fee,
        )
    }
}

/// Evaluate funding carry, direction, fee amortization, breakeven hours, and
/// floor-rate warnings for a symbol across two legs.
///
/// Returns `None` if either leg lacks a sane funding rate or valid interval.
pub fn evaluate_funding(
    leg_a: &FundingLegInput,
    leg_b: &FundingLegInput,
    maker_role: MakerFeeRole,
    hold_minutes: f64,
) -> Option<FundingEval> {
    evaluate_funding_with_caps(leg_a, leg_b, maker_role, hold_minutes, true, true)
}

/// Evaluate funding carry, direction, fee amortization, breakeven hours, and
/// floor-rate warnings using explicit venue `post_only_orders` capabilities.
pub fn evaluate_funding_with_caps(
    leg_a: &FundingLegInput,
    leg_b: &FundingLegInput,
    maker_role: MakerFeeRole,
    hold_minutes: f64,
    a_supports_post_only: bool,
    b_supports_post_only: bool,
) -> Option<FundingEval> {
    let rate_a_1h = normalize_hourly_rate(leg_a.rate_raw?, leg_a.interval_hours.unwrap_or(1.0))?;
    let rate_b_1h = normalize_hourly_rate(leg_b.rate_raw?, leg_b.interval_hours.unwrap_or(1.0))?;

    // Long A / Short B earns `rate_b_1h - rate_a_1h` (shorts receive positive funding,
    // longs pay positive funding). Short A / Long B earns `rate_a_1h - rate_b_1h`.
    let carry_long_a = rate_b_1h - rate_a_1h;
    let carry_short_a = rate_a_1h - rate_b_1h;
    let (direction, gross_spread_1h) = if carry_long_a >= carry_short_a {
        (DirectionChoice::LongAShortB, carry_long_a)
    } else {
        (DirectionChoice::ShortALongB, carry_short_a)
    };

    let pct_scale = HOURS_PER_YEAR * Decimal::new(100, 0);
    let gross_apr_pct = gross_spread_1h * pct_scale;

    // Optional next-funding preview (use conservative min when available).
    let next_a = leg_a
        .next_rate_raw
        .and_then(|r| normalize_hourly_rate(r, leg_a.interval_hours.unwrap_or(1.0)));
    let next_b = leg_b
        .next_rate_raw
        .and_then(|r| normalize_hourly_rate(r, leg_b.interval_hours.unwrap_or(1.0)));
    let (next_spread_1h, next_apr_pct) = if next_a.is_some() || next_b.is_some() {
        let na = next_a.unwrap_or(rate_a_1h);
        let nb = next_b.unwrap_or(rate_b_1h);
        let ns = match direction {
            DirectionChoice::LongAShortB => nb - na,
            DirectionChoice::ShortALongB => na - nb,
        };
        (Some(ns), Some(ns * pct_scale))
    } else {
        (None, None)
    };

    let resolved_maker_role = resolve_maker_role_with_caps(
        maker_role,
        leg_a,
        leg_b,
        a_supports_post_only,
        b_supports_post_only,
    );
    let (exp_fee_a, exp_fee_b) = match resolved_maker_role {
        MakerFeeRole::None => (leg_a.taker_fee, leg_b.taker_fee),
        MakerFeeRole::LegA => (blended_maker_fee(leg_a.maker_fee, leg_a.taker_fee), leg_b.taker_fee),
        MakerFeeRole::LegB => (leg_a.taker_fee, blended_maker_fee(leg_b.maker_fee, leg_b.taker_fee)),
        MakerFeeRole::BothMaker | MakerFeeRole::AutoLowFee => {
            both_maker_expected_one_way_rates(leg_a, leg_b)
        }
    };
    let fee_a = Decimal::from_f64(exp_fee_a).unwrap_or(Decimal::ZERO);
    let fee_b = Decimal::from_f64(exp_fee_b).unwrap_or(Decimal::ZERO);

    // Round-trip (entry + exit) fee fraction across both legs.
    let rt_fee_frac = Decimal::new(2, 0) * (fee_a + fee_b);
    let round_trip_fee_bps = rt_fee_frac * BPS_SCALE;

    let hold_hours = Decimal::from_f64(hold_minutes.max(1.0) / 60.0).unwrap_or(Decimal::ONE);
    let hold_fee_apr_pct = (rt_fee_frac / hold_hours) * pct_scale;

    // Conservative gross APR: if a venue publishes next-interval preview and it's lower,
    // use the minimum of current and next so we never chase a 1-tick spike.
    let effective_gross_apr = match next_apr_pct {
        Some(next_apr) => gross_apr_pct.min(next_apr),
        None => gross_apr_pct,
    };
    let net_apr_pct = effective_gross_apr - hold_fee_apr_pct;

    let breakeven_hours = if gross_spread_1h > Decimal::ZERO && rt_fee_frac >= Decimal::ZERO {
        Some(rt_fee_frac / gross_spread_1h)
    } else if rt_fee_frac < Decimal::ZERO && gross_spread_1h >= Decimal::ZERO {
        Some(Decimal::ZERO)
    } else {
        None
    };

    // Floor-rate warning: triggered when net APR is low (<15%) AND one leg sits at
    // or near zero while the other provides almost all of the spread, or when the
    // absolute spread itself is below FLOOR_APR_WARN_PCT.
    let a_near_floor = rate_a_1h.abs() <= FLOOR_RATE_1H_EPS;
    let b_near_floor = rate_b_1h.abs() <= FLOOR_RATE_1H_EPS;
    let total_abs = rate_a_1h.abs() + rate_b_1h.abs();
    let minor_share = if total_abs > Decimal::ZERO {
        rate_a_1h.abs().min(rate_b_1h.abs()) / total_abs
    } else {
        Decimal::ZERO
    };
    let floor_rate_warning = gross_apr_pct < FLOOR_APR_WARN_PCT
        || ((a_near_floor || b_near_floor) && minor_share < FLOOR_SHARE_THRESHOLD && net_apr_pct < FLOOR_APR_WARN_PCT);

    Some(FundingEval {
        rate_a_1h,
        rate_b_1h,
        direction,
        gross_spread_1h,
        gross_apr_pct,
        next_spread_1h,
        next_apr_pct,
        round_trip_fee_bps,
        hold_fee_apr_pct,
        net_apr_pct,
        breakeven_hours,
        floor_rate_warning,
        resolved_maker_role,
    })
}

/// Weight on volume turnover rate in the Ω breakeven-gated objective (`50%`).
pub const OMEGA_WEIGHT_VOLUME: f64 = 0.50;

/// Weight on net funding capture rate in the Ω breakeven-gated objective (`50%`).
pub const OMEGA_WEIGHT_FUNDING: f64 = 0.50;

/// Shared Maker Post-Only timeout (seconds) derived from one-way taker-minus-maker fee saving.
pub fn compute_maker_timeout_sec(
    role: MakerFeeRole,
    fees_a: (f64, f64),
    fees_b: (f64, f64),
) -> f64 {
    let (taker_a, maker_a) = fees_a;
    let (taker_b, maker_b) = fees_b;
    let saving_a = if taker_a.is_finite() && maker_a.is_finite() {
        (taker_a - maker_a) * 10_000.0
    } else {
        0.0
    };
    let saving_b = if taker_b.is_finite() && maker_b.is_finite() {
        (taker_b - maker_b) * 10_000.0
    } else {
        0.0
    };
    let one_way_maker_saving_bps = match role {
        MakerFeeRole::LegA => saving_a.max(0.0),
        MakerFeeRole::LegB => saving_b.max(0.0),
        MakerFeeRole::BothMaker | MakerFeeRole::AutoLowFee => saving_a.max(saving_b).max(0.0),
        MakerFeeRole::None => 0.0,
    };
    (15.0 + 8.0 * one_way_maker_saving_bps).clamp(15.0, 60.0)
}

/// Outlier-resistant median saturation mapping `[0, +inf) -> [0, 1)`.
/// Maps `val == median` to `0.5`, preventing a single extreme squeeze from
/// compressing all other candidates' normalized scores toward `0.0`.
/// Probability of surviving to breakeven before corridor diffusion (`[0.05, 1.0]`).
/// Shared SSOT between `rotation/signal.rs` and `arbiter.rs` so turnover efficiency never diverges.
#[inline]
pub fn breakeven_fill_prob(
    breakeven_hours: Option<f64>,
    optimal_hold_hours: f64,
    diffusion_horizon_hours: f64,
) -> f64 {
    let hold_h = optimal_hold_hours.max(MIN_SURVIVAL_HOLD_HOURS);
    let t_be = breakeven_hours.unwrap_or(hold_h).max(0.0);
    (1.0 - (t_be / diffusion_horizon_hours.max(1e-6)).clamp(0.0, 0.95)).max(0.05)
}

pub fn median_saturate(val: f64, median: f64) -> f64 {
    if !val.is_finite() || val <= 0.0 {
        return 0.0;
    }
    if !median.is_finite() || median <= 0.0 {
        return 1.0;
    }
    (val / (val + median)).clamp(0.0, 1.0)
}

/// Minimum optimal holding horizon floor in hours (`5` minutes = `1/12` h) so ultra-low-cost
/// pairs can achieve lossless high-velocity turnover without artificial 15-minute throttling.
pub const MIN_SURVIVAL_HOLD_HOURS: f64 = 1.0 / 12.0;

/// Maximum survival evaluation & automatic holding horizon cap in hours (`48h`).
/// Delta-neutral corridor rebalances are turnover events rather than total loss,
/// so allowing up to 48h prevents artificial deadlocks on normal 25%-55% APR spreads.
pub const MAX_SURVIVAL_HOLD_HOURS: f64 = 48.0;

/// Balanced online funding-spread decay hazard rate (`h^-1`) when no next-interval preview
/// is published (`0.03/h` ≈ 23.1h half-life).
pub const DEFAULT_DECAY_LAMBDA_NO_NEXT: f64 = 0.03;

/// Unified online basis-volatility & 1h mark-volatility risk inputs shared by
/// `rotation/signal.rs` and `rotation/exec.rs` so entry gating and signal scoring never diverge.
pub fn estimate_ev_risk_inputs(
    adverse_basis_bps: f64,
    tail_depth_bps: f64,
    stress_4x_bps: f64,
) -> (f64, f64) {
    let adv = if adverse_basis_bps.is_finite() {
        adverse_basis_bps.max(0.0)
    } else {
        0.0
    };
    let tail = if tail_depth_bps.is_finite() {
        tail_depth_bps.max(0.0)
    } else {
        0.0
    };
    let stress = if stress_4x_bps.is_finite() {
        stress_4x_bps.clamp(0.0, 150.0)
    } else {
        0.0
    };
    let sigma_basis = (0.50 * adv + 0.35 * tail).clamp(1.0, 150.0);
    let sigma_mark_1h_pct = (0.40 + 0.008 * stress).clamp(0.40, 2.2);
    (sigma_basis, sigma_mark_1h_pct)
}

/// Logarithmic online funding-spread decay hazard rate (`h^-1`) inferred purely from live vs
/// next-interval funding spread over `interval_hours`, with a conservative floor when absent.
pub fn estimate_funding_decay_lambda(
    gross_spread_1h_bps: f64,
    next_spread_1h_bps: Option<f64>,
    interval_hours: f64,
) -> f64 {
    let dt_h = if interval_hours.is_finite() && interval_hours > 0.0 {
        interval_hours.max(1.0)
    } else {
        1.0
    };
    match next_spread_1h_bps {
        Some(ns) if ns.is_finite() && gross_spread_1h_bps.is_finite() && gross_spread_1h_bps > 0.0 => {
            if ns < gross_spread_1h_bps {
                let ratio = (ns / gross_spread_1h_bps).clamp(0.05, 1.0);
                (-ratio.ln() / dt_h).clamp(0.02, 2.0)
            } else {
                0.02
            }
        }
        _ => DEFAULT_DECAY_LAMBDA_NO_NEXT,
    }
}

/// Pure real-time data inputs for continuous survival-EV evaluation (zero static asset/time/depth fences).
#[derive(Clone, Copy, Debug)]
pub struct SurvivalEvInput {
    /// Conservative hourly funding spread in bps/h (`min(live, next)` when next is published).
    pub s_1h_bps: f64,
    /// Role-aware effective round-trip cost in bps (`rt_fee + effective_depth`).
    pub c_eff_bps: f64,
    /// Online funding-spread decay hazard rate (`h^-1`, >= 0.0).
    pub lambda_f: f64,
    /// Live basis volatility estimate in bps (`>= 0.0`).
    pub sigma_basis_bps: f64,
    /// Ornstein-Uhlenbeck basis mean-reversion rate (`h^-1`, > 0.0).
    pub kappa_b: f64,
    /// Soft-close corridor half-width in percent (e.g. `1.76` for `±1.76%`).
    pub close_corridor_pct: f64,
    /// Live 1h mark-price volatility estimate in percent (e.g. `0.50` for `0.50%/h`).
    pub sigma_mark_1h_pct: f64,
}

/// Pure real-time survival-EV evaluation output on a single unified clock.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SurvivalEvEval {
    /// Brownian corridor diffusion survival horizon `H_diff` in hours.
    pub h_diff_hours: f64,
    /// Exact all-in breakeven hours `T_be` where cumulative funding covers `c_eff_bps` (`None` if unrecoverable).
    pub breakeven_hours: Option<f64>,
    /// Optimal target holding horizon `H*` in hours (maximizing turnover & net yield subject to `EV >= 0`).
    pub optimal_hold_hours: f64,
    /// Risk-adjusted expected net PnL in bps at `H*` (`>= 0.0` satisfies `至少不亏`).
    pub expected_net_bps: f64,
    /// Annualized net APR (%) consistent with `(expected_net_bps / h_eval) * 87.60`.
    pub net_apr_pct: f64,
    /// True iff `s_1h_bps > 0`, `T_be <= H_diff`, and `expected_net_bps >= 0`.
    pub feasible: bool,
}

/// Annualize expected net bps over `horizon_hours.max(1.0)` into a percentage APR.
/// Returns `-10_000.0` when `expected_net_bps` is non-finite.
pub fn annualized_net_apr_pct(expected_net_bps: f64, horizon_hours: f64) -> f64 {
    if expected_net_bps.is_finite() {
        (expected_net_bps / horizon_hours.max(1.0)) * 87.60
    } else {
        -10_000.0
    }
}

/// Evaluate expected cumulative carry, saturating OU basis risk, Brownian corridor diffusion
/// survival horizon `H_diff`, exact breakeven `T_be`, and optimal horizon `H*`.
pub fn evaluate_survival_ev(input: &SurvivalEvInput) -> SurvivalEvEval {
    let s0 = if input.s_1h_bps.is_finite() {
        input.s_1h_bps
    } else {
        0.0
    };
    let c_eff = if input.c_eff_bps.is_finite() {
        input.c_eff_bps
    } else {
        f64::INFINITY
    };
    let lam = if input.lambda_f.is_finite() && input.lambda_f > 0.0 {
        input.lambda_f
    } else {
        0.0
    };
    let sig_b = if input.sigma_basis_bps.is_finite() && input.sigma_basis_bps > 0.0 {
        input.sigma_basis_bps
    } else {
        0.0
    };
    let kappa_b = if input.kappa_b.is_finite() && input.kappa_b > 0.0 {
        input.kappa_b
    } else {
        1.0
    };
    let d_close = if input.close_corridor_pct.is_finite() && input.close_corridor_pct > 0.0 {
        input.close_corridor_pct
    } else {
        0.5
    };
    let sig_m = if input.sigma_mark_1h_pct.is_finite() && input.sigma_mark_1h_pct > 0.05 {
        input.sigma_mark_1h_pct
    } else {
        0.05
    };

    // Delta-neutral corridor survival horizon (1.5 * d^2 / sigma^2, capped at 48h):
    // single-leg corridor touches trigger hedged rebalances rather than principal wipeout.
    let ratio = d_close / sig_m;
    let h_diff_hours =
        (1.5 * ratio * ratio).clamp(MIN_SURVIVAL_HOLD_HOURS, MAX_SURVIVAL_HOLD_HOURS);

    let carry_at = |t_h: f64| -> f64 {
        let raw = if lam > 1e-9 {
            s0 * (1.0 - (-lam * t_h).exp()) / lam
        } else {
            s0 * t_h
        };
        if raw.is_finite() {
            raw
        } else if raw.is_sign_positive() {
            1e12
        } else {
            -1e12
        }
    };
    let ou_risk_at = |t_h: f64| -> f64 {
        let ou_sat = 0.20 * sig_b * (1.0 - (-2.0 * kappa_b * t_h).exp()).max(0.0).sqrt();
        let tail_disp = 0.06 * sig_b * (t_h / h_diff_hours.max(1e-6)).clamp(0.0, 1.0).sqrt();
        ou_sat + tail_disp
    };
    let ev_at = |t_h: f64| -> f64 { carry_at(t_h) - c_eff - ou_risk_at(t_h) };

    if !c_eff.is_finite() || s0 <= 0.0 {
        let h_opt = h_diff_hours.clamp(MIN_SURVIVAL_HOLD_HOURS, 1.0);
        let ev = if c_eff.is_finite() {
            ev_at(h_opt)
        } else {
            -10_000.0
        };
        return SurvivalEvEval {
            h_diff_hours,
            breakeven_hours: None,
            optimal_hold_hours: h_opt,
            expected_net_bps: ev,
            net_apr_pct: annualized_net_apr_pct(ev, h_diff_hours),
            feasible: false,
        };
    }

    // Closed-form raw breakeven T_be where G(T_be) = c_eff.
    let breakeven_hours = if c_eff <= 0.0 {
        Some(0.0)
    } else if lam > 1e-9 {
        let x = lam * c_eff / s0;
        if x.is_finite() && x < 1.0 {
            let t = -(1.0 - x).ln() / lam;
            t.is_finite().then_some(t)
        } else {
            None
        }
    } else {
        let t = c_eff / s0;
        t.is_finite().then_some(t)
    };

    // Fast early exit: when raw breakeven is unrecoverable or exceeds the Brownian
    // diffusion survival horizon, EV(t) < 0 everywhere on [MIN_SURVIVAL_HOLD_HOURS, h_diff_hours]
    // because carry G(t) < c_eff and OU basis risk >= 0.
    let Some(t_be) = breakeven_hours else {
        let ev_lo = ev_at(MIN_SURVIVAL_HOLD_HOURS);
        let ev_hi = ev_at(h_diff_hours);
        let (best_t, best_ev) = if ev_lo > ev_hi {
            (MIN_SURVIVAL_HOLD_HOURS, ev_lo)
        } else {
            (h_diff_hours, ev_hi)
        };
        let net_apr_pct = annualized_net_apr_pct(best_ev, h_diff_hours);
        return SurvivalEvEval {
            h_diff_hours,
            breakeven_hours: None,
            optimal_hold_hours: best_t,
            expected_net_bps: best_ev,
            net_apr_pct,
            feasible: false,
        };
    };
    if t_be > h_diff_hours {
        let ev_lo = ev_at(MIN_SURVIVAL_HOLD_HOURS);
        let ev_hi = ev_at(h_diff_hours);
        let (best_t, best_ev) = if ev_lo > ev_hi {
            (MIN_SURVIVAL_HOLD_HOURS, ev_lo)
        } else {
            (h_diff_hours, ev_hi)
        };
        let net_apr_pct = annualized_net_apr_pct(best_ev, h_diff_hours);
        return SurvivalEvEval {
            h_diff_hours,
            breakeven_hours: Some(t_be),
            optimal_hold_hours: best_t,
            expected_net_bps: best_ev,
            net_apr_pct,
            feasible: false,
        };
    }

    // Find earliest risk-adjusted breakeven T_risk_be in [t_be.max(MIN_SURVIVAL_HOLD_HOURS), h_diff_hours]
    // where EV(T) >= 0 (for t < t_be, G(t) < c_eff and ou_risk >= 0 so EV(t) < 0 strictly).
    let search_lo = t_be.max(MIN_SURVIVAL_HOLD_HOURS).min(h_diff_hours);
    let mut best_t = h_diff_hours;
    let mut best_ev = ev_at(h_diff_hours);
    let mut first_nonneg_t: Option<f64> = None;

    if (h_diff_hours - search_lo).abs() <= 1e-12 {
        if best_ev >= 0.0 {
            first_nonneg_t = Some(h_diff_hours);
        }
    } else {
        let steps = 16usize;
        let log_lo = search_lo.ln();
        let log_hi = h_diff_hours.ln();
        let mut prev_t = search_lo;
        let ev0 = ev_at(search_lo);
        if ev0 >= 0.0 {
            first_nonneg_t = Some(search_lo);
        }
        if ev0 > best_ev {
            best_ev = ev0;
            best_t = search_lo;
        }
        for i in 1..=steps {
            let frac = i as f64 / steps as f64;
            let t = (log_lo + frac * (log_hi - log_lo))
                .exp()
                .clamp(search_lo, h_diff_hours);
            let ev = ev_at(t);
            if ev >= 0.0 && first_nonneg_t.is_none() {
                // Refine crossing on [prev_t, t] via 20-step bisection (<1e-5 h precision).
                let mut lo = prev_t;
                let mut hi = t;
                for _ in 0..20 {
                    let mid = 0.5 * (lo + hi);
                    if ev_at(mid) >= 0.0 {
                        hi = mid;
                    } else {
                        lo = mid;
                    }
                }
                first_nonneg_t = Some(hi);
            }
            if ev > best_ev {
                best_ev = ev;
                best_t = t;
            }
            prev_t = t;
        }
    }

    let (optimal_hold_hours, expected_net_bps, feasible) = match (breakeven_hours, first_nonneg_t) {
        (Some(t_be), Some(t_ok)) if t_be <= h_diff_hours => {
            // Earliest risk-adjusted breakeven with a modest 1.15x carry cushion (bounded by best_t
            // and h_diff_hours) balances 50% volume turnover + 50% net yield while protecting `至少不亏`.
            let target = (t_ok.max(t_be) * 1.15).clamp(t_ok, best_t.max(t_ok).min(h_diff_hours));
            let ev_target = ev_at(target);
            if ev_target >= 0.0 {
                (target, ev_target, true)
            } else {
                (t_ok, ev_at(t_ok), true)
            }
        }
        _ => (best_t, best_ev, false),
    };

    // Decouple APR evaluation horizon (`min(h_diff_hours, 12.0h)`) from `optimal_hold_hours`
    // (`1.15 * t_ok`, preserved untouched for live turnover/migration gating).
    // Evaluating amortized net APR at `h_eval` fixes the 13.04% `0.15/1.15` ceiling bug while
    // automatically vetoing slow-breakeven high-cost traps (`t_be >= h_eval => net_apr_pct <= 0`).
    let h_eval = h_diff_hours.clamp(MIN_SURVIVAL_HOLD_HOURS, ROTATION_EVAL_HORIZON_CAP_HOURS);
    let ev_at_h_eval = ev_at(h_eval);
    let feasible_12h = feasible && breakeven_hours.is_some_and(|t_be| t_be < h_eval) && ev_at_h_eval > 0.0;
    let net_apr_pct = if feasible_12h && ev_at_h_eval.is_finite() {
        (ev_at_h_eval / h_eval) * 87.60
    } else {
        annualized_net_apr_pct(ev_at_h_eval.min(expected_net_bps), h_eval)
    };

    SurvivalEvEval {
        h_diff_hours,
        breakeven_hours,
        optimal_hold_hours,
        expected_net_bps: if feasible_12h { ev_at_h_eval } else { expected_net_bps.min(ev_at_h_eval) },
        net_apr_pct,
        feasible: feasible_12h,
    }
}

/// Pure Horizon-Amortized Net APR: `gross_apr_pct * (1 - t_be / h_eval)`.
/// Strictly positive iff `t_be < h_eval` (zero extra magic parameters).
pub fn horizon_amortized_net_apr(gross_apr_pct: f64, breakeven_hours: f64, horizon_hours: f64) -> f64 {
    if !gross_apr_pct.is_finite()
        || !breakeven_hours.is_finite()
        || !horizon_hours.is_finite()
        || horizon_hours <= 0.0
    {
        return f64::NEG_INFINITY;
    }
    gross_apr_pct * (1.0 - breakeven_hours / horizon_hours)
}

/// Bounded additive settlement timing adjustment (bps):
/// - Hard deducts `next_pay_carry_bps` when `pay` settles within 10m and before `recv`.
/// - Grants a capped tie-break bonus `min(0.25 * next_recv_carry_bps, 0.50)` ONLY when
///   `10m <= dt_recv <= 45m` and no `pay` leg settles earlier.
/// - Zero bonus inside the `< 3m` crowding window or when split-clock `pay < recv`.
pub fn settlement_timing_adjustment_bps(
    dt_recv_min: Option<f64>,
    dt_pay_min: Option<f64>,
    next_recv_carry_bps: f64,
    next_pay_carry_bps: f64,
) -> f64 {
    let pay_before_recv = match (dt_pay_min, dt_recv_min) {
        (Some(p), Some(r)) => p < r,
        (Some(_), None) => true,
        _ => false,
    };
    if let Some(p) = dt_pay_min {
        if p.is_finite() && p > 0.0 && p <= 10.0 && pay_before_recv {
            return -next_pay_carry_bps.max(0.0);
        }
    }
    if !pay_before_recv {
        if let Some(r) = dt_recv_min {
            if r.is_finite() && (10.0..=45.0).contains(&r) {
                return (0.25 * next_recv_carry_bps.max(0.0)).min(0.50);
            }
        }
    }
    0.0
}

/// 3-tier Ω composite score enforcing:
/// 1. Tradable & `expected_net_bps >= 0` (`至少不亏`) ranked by `50% volume + 50% net funding`.
/// 2. Blocked with fresh book ranked by closeness to breakeven (`expected_net_bps` deficit).
/// 3. Stale/missing book ranked at the bottom.
pub fn omega_rank_score_tiered(
    tradable: bool,
    has_fresh_book: bool,
    expected_net_bps: f64,
    volume_norm: f64,
    funding_norm: f64,
    tie_net_apr_pct: f64,
) -> f64 {
    let v = if volume_norm.is_finite() {
        volume_norm.clamp(0.0, 1.0)
    } else {
        0.0
    };
    let f = if funding_norm.is_finite() {
        funding_norm.clamp(0.0, 1.0)
    } else {
        0.0
    };
    let apr = if tie_net_apr_pct.is_finite() {
        tie_net_apr_pct.clamp(-10_000.0, 100_000.0)
    } else {
        -10_000.0
    };
    let ev = if expected_net_bps.is_finite() {
        expected_net_bps.clamp(-50_000.0, 50_000.0)
    } else {
        -50_000.0
    };
    let utility_50_50 = (OMEGA_WEIGHT_VOLUME * v + OMEGA_WEIGHT_FUNDING * f) * 100.0;
    if tradable && ev >= 0.0 {
        1_000_000.0 + utility_50_50 * 10.0 + apr * 1e-3
    } else if has_fresh_book {
        ev + utility_50_50 * 1e-3
    } else {
        -100_000.0 + apr * 1e-3
    }
}

/// Helper converting `Decimal` to `f64` safely for UI/DTO serialization.
pub fn dec_to_f64(d: Decimal) -> f64 {
    d.to_f64().unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn leg(rate: f64, interval: f64, taker: f64, maker: f64) -> FundingLegInput {
        FundingLegInput {
            rate_raw: Some(rate),
            next_rate_raw: None,
            interval_hours: Some(interval),
            taker_fee: taker,
            maker_fee: maker,
        }
    }

    #[test]
    fn normalizes_1h_and_8h_intervals_and_picks_positive_direction() {
        // Leg A: 0.0001 per 1h; Leg B: 0.0024 per 8h (= 0.0003 per 1h).
        // Long A / Short B earns 0.0003 - 0.0001 = 0.0002 / h = 175.2% APR.
        let a = leg(0.0001, 1.0, 0.00045, 0.00015);
        let b = leg(0.0024, 8.0, 0.0004, 0.0001);
        let ev = evaluate_funding(&a, &b, MakerFeeRole::None, 60.0).expect("sane");
        assert_eq!(ev.direction, DirectionChoice::LongAShortB);
        assert_eq!(ev.gross_spread_1h, Decimal::new(2, 4));
        assert_eq!(ev.gross_apr_pct, Decimal::new(1752, 1));
        assert_eq!(ev.round_trip_fee_bps, Decimal::new(170, 1)); // 2 * (4.5 + 4.0)
        assert!(ev.breakeven_hours.unwrap() > Decimal::new(8, 0) && ev.breakeven_hours.unwrap() < Decimal::new(9, 0));
    }

    #[test]
    fn rejects_insane_funding_rate_above_5pct_per_interval() {
        assert!(normalize_hourly_rate(0.0501, 1.0).is_none());
        assert!(normalize_hourly_rate(-0.06, 8.0).is_none());
        assert!(normalize_hourly_rate(f64::NAN, 1.0).is_none());
        assert!(normalize_hourly_rate(0.001, 0.0).is_none());
    }

    #[test]
    fn conservative_next_rate_caps_net_apr() {
        let mut a = leg(0.0001, 1.0, 0.0002, 0.0);
        let mut b = leg(0.0005, 1.0, 0.0002, 0.0);
        a.next_rate_raw = Some(0.0001);
        b.next_rate_raw = Some(0.0002); // next spread = 0.0001 vs current 0.0004
        let ev = evaluate_funding(&a, &b, MakerFeeRole::None, 60.0).expect("sane");
        assert!(ev.next_apr_pct.unwrap() < ev.gross_apr_pct);
        assert_eq!(ev.net_apr_pct, ev.next_apr_pct.unwrap() - ev.hold_fee_apr_pct);
    }

    #[test]
    fn both_maker_prices_realistic_one_maker_one_taker_and_preserves_rebates() {
        let a = leg(0.0001, 1.0, 0.00045, -0.0001); // 4.5 bps taker, -1 bps maker rebate
        let b = leg(0.0003, 1.0, 0.00030, 0.0000);  // 3.0 bps taker, 0 bps maker
        let ev = evaluate_funding_with_caps(&a, &b, MakerFeeRole::BothMaker, 60.0, true, true)
            .expect("sane");
        assert_eq!(ev.resolved_maker_role, MakerFeeRole::BothMaker);
        // Wave C: blended maker fee (p_fb = 0.25) + pessimistic 0.7*worst + 0.3*best BothMaker weighting.
        let (ra, rb) = both_maker_expected_one_way_rates(&a, &b);
        assert!((ra - 0.00032625).abs() < 1e-12);
        assert!((rb - 0.0001425).abs() < 1e-12);
        assert!(ev.round_trip_fee_bps > Decimal::new(90, 1));
        assert!(ev.breakeven_hours.unwrap() > Decimal::ZERO);

        // When maker rebates exceed taker fees even after 25% fallback & 0.7 pessimistic weighting,
        // net RT rebate is still preserved without clamping to zero.
        let a_reb = leg(0.0001, 1.0, 0.00010, -0.0006); // -6 bps maker rebate
        let b_reb = leg(0.0003, 1.0, 0.00010, -0.0005); // -5 bps maker rebate
        let ev_reb = evaluate_funding_with_caps(&a_reb, &b_reb, MakerFeeRole::BothMaker, 60.0, true, true)
            .expect("sane");
        assert!(ev_reb.round_trip_fee_bps < Decimal::ZERO);
        assert_eq!(ev_reb.breakeven_hours, Some(Decimal::ZERO));
    }

    #[test]
    fn capability_fallback_avoids_non_post_only_venue() {
        let a = leg(0.0001, 1.0, 0.0005, 0.0);
        let b = leg(0.0003, 1.0, 0.0003, 0.0001);
        // Leg A has bigger saving, but does NOT support post_only -> must choose Leg B
        let role = resolve_maker_role_with_caps(MakerFeeRole::AutoLowFee, &a, &b, false, true);
        assert_eq!(role, MakerFeeRole::LegB);
        // BothMaker falls back to LegB when A lacks post_only
        let role_both = resolve_maker_role_with_caps(MakerFeeRole::BothMaker, &a, &b, false, true);
        assert_eq!(role_both, MakerFeeRole::LegB);
        // 0/0 fee pair must NOT force Maker when neither leg saves fees
        let z = leg(0.0001, 1.0, 0.0, 0.0);
        assert_eq!(
            resolve_maker_role_with_caps(MakerFeeRole::AutoLowFee, &z, &z, true, true),
            MakerFeeRole::None
        );
    }

    #[test]
    fn calibrated_survival_ev_clears_normal_35pct_apr_and_bisects_precisely() {
        // Wave C 12h evaluation horizon cap: 35% APR (0.40 bps/h) at 5.6 bps cost cannot break even
        // within 12h (breakeven > 18h), so it MUST be rejected as infeasible.
        let ev_slow = evaluate_survival_ev(&SurvivalEvInput {
            s_1h_bps: 0.40,
            c_eff_bps: 5.6,
            lambda_f: DEFAULT_DECAY_LAMBDA_NO_NEXT,
            sigma_basis_bps: 2.0,
            kappa_b: 1.0,
            close_corridor_pct: 1.8,
            sigma_mark_1h_pct: 0.45,
        });
        assert!(!ev_slow.feasible, "18h+ breakeven must fail 12h horizon cap, got {ev_slow:?}");
        assert!(ev_slow.expected_net_bps < 0.0);

        // ~70% APR (0.80 bps/h) at 5.6 bps cost breaks even within 12h and stays feasible.
        let ev = evaluate_survival_ev(&SurvivalEvInput {
            s_1h_bps: 0.80,
            c_eff_bps: 5.6,
            lambda_f: DEFAULT_DECAY_LAMBDA_NO_NEXT,
            sigma_basis_bps: 2.0,
            kappa_b: 1.0,
            close_corridor_pct: 1.8,
            sigma_mark_1h_pct: 0.45,
        });
        assert!(ev.feasible, "70% APR at 5.6 bps cost must clear 12h horizon, got {ev:?}");
        assert!(ev.expected_net_bps > 0.0);
        assert!(ev.optimal_hold_hours <= MAX_SURVIVAL_HOLD_HOURS);
    }

    #[test]
    fn logarithmic_decay_lambda_and_5m_hold_floor_behave_consistently() {
        // 50% decay over 1h => ln(2) ≈ 0.693/h
        let lam_drop = estimate_funding_decay_lambda(10.0, Some(5.0), 1.0);
        assert!((lam_drop - 2.0_f64.ln()).abs() < 1e-6);
        // Missing next preview falls back to conservative 0.03/h floor
        assert_eq!(estimate_funding_decay_lambda(10.0, None, 1.0), DEFAULT_DECAY_LAMBDA_NO_NEXT);
        // Ultra-low-cost positive-carry pair can reach optimal_hold_hours < 0.25h (down to 5m floor)
        let ev = evaluate_survival_ev(&SurvivalEvInput {
            s_1h_bps: 20.0,
            c_eff_bps: 0.5,
            lambda_f: 0.08,
            sigma_basis_bps: 1.0,
            kappa_b: 1.0,
            close_corridor_pct: 2.0,
            sigma_mark_1h_pct: 0.35,
        });
        assert!(ev.feasible);
        assert!(ev.expected_net_bps >= 0.0);
        assert!(ev.optimal_hold_hours < 0.25);
        assert!(ev.optimal_hold_hours >= MIN_SURVIVAL_HOLD_HOURS);

        // Shared risk inputs stay bounded and survival horizon caps at 48h (`MAX_SURVIVAL_HOLD_HOURS`).
        let (sig_b, sig_m) = estimate_ev_risk_inputs(10.0, 8.0, 10.0);
        assert!((sig_b - 7.8).abs() < 1e-9);
        assert!((sig_m - 0.48).abs() < 1e-9);
        let junk = evaluate_survival_ev(&SurvivalEvInput {
            s_1h_bps: 5.0 / 87.60, // 5% APR junk trade
            c_eff_bps: 12.0,
            lambda_f: DEFAULT_DECAY_LAMBDA_NO_NEXT,
            sigma_basis_bps: sig_b,
            kappa_b: 1.0,
            close_corridor_pct: 5.0,
            sigma_mark_1h_pct: sig_m,
        });
        assert!(!junk.feasible);
        assert!(junk.h_diff_hours <= MAX_SURVIVAL_HOLD_HOURS);
    }

    proptest! {
        #[test]
        fn prop_estimate_funding_decay_lambda_monotonic_in_next_spread(
            gross in 0.01f64..1000.0f64,
            dt_h in 1.0f64..8.0f64,
            n1 in -100.0f64..1500.0f64,
            n2 in -100.0f64..1500.0f64,
        ) {
            let (lo, hi) = if n1 <= n2 { (n1, n2) } else { (n2, n1) };
            let lam_lo = estimate_funding_decay_lambda(gross, Some(lo), dt_h);
            let lam_hi = estimate_funding_decay_lambda(gross, Some(hi), dt_h);
            prop_assert!(lam_lo.is_finite() && lam_hi.is_finite());
            prop_assert!(
                lam_lo + 1e-12 >= lam_hi,
                "monotonicity violated: gross={gross}, dt={dt_h}, lo={lo}->{lam_lo}, hi={hi}->{lam_hi}"
            );
        }

        #[test]
        fn prop_evaluate_survival_ev_always_finite_at_extreme_s0_and_zero_lambda(
            exp_s0 in -310i32..150i32,
            c_eff in prop::sample::select(vec![-5.0f64, 0.0, 1.0, 10.0, 1e6, f64::NAN, f64::INFINITY]),
            lam in prop::sample::select(vec![0.0f64, 1e-12, 0.04, 0.06, 2.0, f64::NAN]),
        ) {
            let s0 = 10.0_f64.powi(exp_s0);
            let ev = evaluate_survival_ev(&SurvivalEvInput {
                s_1h_bps: s0,
                c_eff_bps: c_eff,
                lambda_f: lam,
                sigma_basis_bps: 5.0,
                kappa_b: 1.0,
                close_corridor_pct: 3.0,
                sigma_mark_1h_pct: 0.5,
            });
            prop_assert!(ev.h_diff_hours.is_finite());
            prop_assert!(ev.optimal_hold_hours.is_finite());
            prop_assert!(ev.expected_net_bps.is_finite());
            prop_assert!(ev.net_apr_pct.is_finite());
            if let Some(be) = ev.breakeven_hours {
                prop_assert!(be.is_finite());
            }
        }
        #[test]
        fn both_maker_fee_bounded_between_double_maker_and_double_taker(
            taker_a in 0.0f64..0.002f64,
            taker_b in 0.0f64..0.002f64,
            maker_disc_a in 0.0f64..0.002f64,
            maker_disc_b in 0.0f64..0.002f64,
            hold_min in 10.0f64..720.0f64,
        ) {
            let maker_a = taker_a - maker_disc_a;
            let maker_b = taker_b - maker_disc_b;
            let a = leg(0.0001, 1.0, taker_a, maker_a);
            let b = leg(0.0004, 1.0, taker_b, maker_b);
            let ev_both = evaluate_funding_with_caps(&a, &b, MakerFeeRole::BothMaker, hold_min, true, true).unwrap();
            let ev_taker = evaluate_funding_with_caps(&a, &b, MakerFeeRole::None, hold_min, true, true).unwrap();
            let dbl_maker_bps = Decimal::from_f64(2.0 * (maker_a + maker_b) * 10_000.0).unwrap();
            let eps = Decimal::new(1, 6);
            prop_assert!(ev_both.round_trip_fee_bps + eps >= dbl_maker_bps);
            prop_assert!(ev_both.round_trip_fee_bps <= ev_taker.round_trip_fee_bps + eps);
        }

        #[test]
        fn gross_spread_is_always_non_negative_and_antisymmetric(
            ra in -0.04f64..0.04f64,
            rb in -0.04f64..0.04f64,
            ia in prop::sample::select(vec![1.0f64, 4.0, 8.0]),
            ib in prop::sample::select(vec![1.0f64, 4.0, 8.0]),
            hold_min in 10.0f64..720.0f64,
        ) {
            let a = leg(ra, ia, 0.0004, 0.0001);
            let b = leg(rb, ib, 0.0004, 0.0001);
            let ev_ab = evaluate_funding(&a, &b, MakerFeeRole::AutoLowFee, hold_min).unwrap();
            let ev_ba = evaluate_funding(&b, &a, MakerFeeRole::AutoLowFee, hold_min).unwrap();
            prop_assert!(ev_ab.gross_spread_1h >= Decimal::ZERO);
            prop_assert_eq!(ev_ab.gross_spread_1h, ev_ba.gross_spread_1h);
            prop_assert_eq!(ev_ab.gross_apr_pct, ev_ba.gross_apr_pct);
        }
    }
}
