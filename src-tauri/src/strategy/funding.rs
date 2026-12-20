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
                return if leg_a.maker_fee <= leg_a.taker_fee {
                    MakerFeeRole::LegA
                } else {
                    MakerFeeRole::None
                };
            }
            if !a_supports_post_only && b_supports_post_only {
                return if leg_b.maker_fee <= leg_b.taker_fee {
                    MakerFeeRole::LegB
                } else {
                    MakerFeeRole::None
                };
            }
            // Both venues support Post-Only: pick the leg with larger taker-minus-maker
            // fee saving (handles negative Maker rebates naturally).
            let save_a = leg_a.taker_fee - leg_a.maker_fee;
            let save_b = leg_b.taker_fee - leg_b.maker_fee;
            if save_a >= save_b && save_a > 0.0 {
                MakerFeeRole::LegA
            } else if save_b > 0.0 {
                MakerFeeRole::LegB
            } else if leg_a.maker_fee <= leg_b.maker_fee {
                MakerFeeRole::LegA
            } else {
                MakerFeeRole::LegB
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
/// pricing assumes 1 Maker + 1 Taker per side (picking the cheaper side pairing).
/// Realized fills still conserve true maker rebates via `OrderStore`.
pub fn both_maker_expected_one_way_rates(
    leg_a: &FundingLegInput,
    leg_b: &FundingLegInput,
) -> (f64, f64) {
    if leg_a.maker_fee + leg_b.taker_fee <= leg_a.taker_fee + leg_b.maker_fee {
        (leg_a.maker_fee, leg_b.taker_fee)
    } else {
        (leg_a.taker_fee, leg_b.maker_fee)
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
        MakerFeeRole::LegA => (leg_a.maker_fee, leg_b.taker_fee),
        MakerFeeRole::LegB => (leg_a.taker_fee, leg_b.maker_fee),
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

/// Deterministic composite ranking score for `信号数据` (higher is better).
///
/// Tradable symbols always rank ahead of blocked symbols. Within tradable symbols,
/// ranking favors higher `net_apr_pct`, lower round-trip depth cost (`depth_cost_bps`),
/// and faster breakeven (`breakeven_hours`).
pub fn composite_rank_score(
    tradable: bool,
    net_apr_pct: f64,
    depth_cost_bps: Option<f64>,
    breakeven_hours: Option<f64>,
) -> f64 {
    let apr = if net_apr_pct.is_finite() {
        net_apr_pct
    } else {
        -1e6
    };
    let depth_penalty = depth_cost_bps
        .filter(|d| d.is_finite() && *d >= 0.0)
        .map(|d| d * 2.5)
        .unwrap_or(25.0);
    let be_penalty = breakeven_hours
        .filter(|h| h.is_finite() && *h >= 0.0)
        .map(|h| h.min(168.0) * 0.5)
        .unwrap_or(50.0);
    let base = apr - depth_penalty - be_penalty;
    if tradable {
        1_000_000.0 + base
    } else {
        base
    }
}

/// Weight on volume turnover rate in the Ω breakeven-gated objective (`60%`).
pub const OMEGA_WEIGHT_VOLUME: f64 = 0.60;

/// Weight on net funding capture rate in the Ω breakeven-gated objective (`40%`).
pub const OMEGA_WEIGHT_FUNDING: f64 = 0.40;

/// Ω composite utility score (`至少不亏` hard floor + `60% 交易量 + 40% 资金费`).
///
/// - `tradable`: all hard risk/corridor/depth/breakeven gates passed.
/// - `expected_net_bps`: expected net profit per cycle in bps (`>= 0.0` satisfies `至少不亏`).
/// - `volume_norm`: normalized `[0.0, 1.0]` hourly volume turnover score within the pool.
/// - `funding_norm`: normalized `[0.0, 1.0]` hourly net funding capture score within the pool.
/// - `tie_net_apr_pct`: fallback tie-breaker (net APR %).
pub fn omega_rank_score(
    tradable: bool,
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
    let utility_60_40 = (OMEGA_WEIGHT_VOLUME * v + OMEGA_WEIGHT_FUNDING * f) * 100.0;
    if tradable && expected_net_bps.is_finite() && expected_net_bps >= 0.0 {
        1_000_000.0 + utility_60_40 * 10.0 + apr * 1e-3
    } else if tradable {
        500_000.0 + expected_net_bps.clamp(-10_000.0, 0.0) + utility_60_40
    } else {
        apr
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
        // Cheaper 1-maker + 1-taker combo is A maker (-1 bps) + B taker (3 bps) = 2 bps/side => 4 bps RT.
        assert_eq!(both_maker_expected_one_way_rates(&a, &b), (-0.0001, 0.00030));
        assert_eq!(ev.round_trip_fee_bps, Decimal::new(40, 1));
        assert!(ev.breakeven_hours.unwrap() > Decimal::ZERO);

        // When maker rebate exceeds the other leg's taker fee, net RT rebate is still preserved.
        let a_reb = leg(0.0001, 1.0, 0.00030, -0.0005); // -5 bps maker rebate
        let b_reb = leg(0.0003, 1.0, 0.00020, -0.0004); // -4 bps maker rebate
        let ev_reb = evaluate_funding_with_caps(&a_reb, &b_reb, MakerFeeRole::BothMaker, 60.0, true, true)
            .expect("sane");
        // 2 * (-5.0 + 2.0) = -6.0 bps net RT rebate
        assert_eq!(ev_reb.round_trip_fee_bps, Decimal::new(-60, 1));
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
    }

    #[test]
    fn omega_rank_score_enforces_breakeven_floor_and_60_40_weights() {
        let breakeven_high_vol = omega_rank_score(true, 1.0, 1.0, 0.2, 20.0);
        let breakeven_high_fund = omega_rank_score(true, 1.0, 0.2, 1.0, 80.0);
        let negative_net = omega_rank_score(true, -0.5, 1.0, 1.0, 100.0);
        // 0.60*1.0 + 0.40*0.2 = 0.68 > 0.60*0.2 + 0.40*1.0 = 0.52
        assert!(breakeven_high_vol > breakeven_high_fund);
        // Breakeven-positive always beats negative expected net PnL
        assert!(breakeven_high_fund > negative_net);
    }

    #[test]
    fn composite_rank_always_puts_tradable_ahead_of_blocked() {
        let tradable_low = composite_rank_score(true, 5.0, Some(3.0), Some(10.0));
        let blocked_high = composite_rank_score(false, 500.0, Some(0.5), Some(1.0));
        assert!(tradable_low > blocked_high);
    }

    proptest! {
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
