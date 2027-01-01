//! Liquidation corridor, safe leverage (`L_safe`), and Rebase math for `费率对冲轮换`.
//!
//! Pure, zero-I/O module ported and generalized from `Parallax-Hedge v1.12.0` (`ae_v112`/`al_v112`).
//! All venue-specific parameters (max leverage, maintenance margin fraction, native liquidation
//! price) are passed in explicitly as data so this module works identically across all 6 venues.

use serde::{Deserialize, Serialize};

/// Safety factor applied to theoretical max safe leverage (`0.95`).
pub const SAFETY_FACTOR: f64 = 0.95;

/// Open fee + slippage buffer deducted from effective initial margin (`5 bps = 0.0005`).
pub const OPEN_FEE_SLIPPAGE_BUFFER: f64 = 0.0005;

/// Minimum anchor price drift (`1% = 0.01`) required before considering a corridor Rebase.
pub const REBASE_MIN_DELTA_PCT: f64 = 0.01;

/// Hard minimum leverage floor (`1.0x`).
pub const MIN_LEVERAGE: f64 = 1.0;

/// Venue margin & leverage constraints for one leg.
#[derive(Debug, Clone, Copy)]
pub struct LegMarginSpec {
    /// Venue/instrument maximum leverage (e.g. `20.0`, `50.0`).
    pub max_leverage: f64,
    /// Maintenance margin fraction (`mmf`, e.g. `0.005` = 0.5%).
    /// When `None`, derived conservatively as `1.0 / (2.0 * max_leverage)`.
    pub maintenance_margin_fraction: Option<f64>,
    /// Whether this leg is Long (`true`) or Short (`false`).
    pub is_long: bool,
}

impl LegMarginSpec {
    /// Effective maintenance margin fraction in `(0.0, 0.5)`.
    pub fn effective_mmf(&self) -> f64 {
        if let Some(m) = self.maintenance_margin_fraction {
            if m.is_finite() && m > 0.0 && m < 0.5 {
                return m;
            }
        }
        let max_lev = self.max_leverage.max(MIN_LEVERAGE);
        (1.0 / (2.0 * max_lev)).clamp(0.0025, 0.25)
    }
}

/// Result of computing safe leverage and the liquidation corridor around `anchor_px`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CorridorPlan {
    /// Selected integer-floored safe leverage (`>= 1.0`).
    pub safe_leverage: f64,
    /// Distance fraction `x_cross` from anchor price to the tighter leg's liquidation (`0.0..1.0`).
    pub corridor_fraction: f64,
    /// `corridor_fraction * 100.0` (%).
    pub corridor_pct: f64,
    /// Effective close-trigger fraction (`min(close_corridor_pct/100, corridor_fraction * monitor_close_fraction)`).
    pub close_trigger_fraction: f64,
    /// Upper liquidation boundary (`anchor_px * (1 + corridor_fraction)`).
    pub upper_liq_px: f64,
    /// Lower liquidation boundary (`anchor_px * (1 - corridor_fraction)`).
    pub lower_liq_px: f64,
    /// Upper soft close trigger (`anchor_px * (1 + close_trigger_fraction)`).
    pub upper_close_px: f64,
    /// Lower soft close trigger (`anchor_px * (1 - close_trigger_fraction)`).
    pub lower_close_px: f64,
    /// True if `corridor_pct >= min_corridor_pct`.
    pub meets_min_corridor: bool,
}

/// Default fraction of the effective liquidation corridor used as the automatic
/// soft-close trigger (`50%`).
pub const AUTO_MONITOR_CLOSE_FRACTION: f64 = 0.50;

/// Automatic upper bound for absolute close corridor (`80%`), letting
/// `corridor_fraction * AUTO_MONITOR_CLOSE_FRACTION` and native liquidation
/// tightening govern wide low-leverage corridors without false 1.5% stops.
pub const AUTO_CLOSE_CORRIDOR_MAX_PCT: f64 = 80.0;

/// Configuration for computing a [`CorridorPlan`] with an explicit margin buffer.
#[derive(Debug, Clone, Copy)]
pub struct CorridorConfig {
    pub min_corridor_pct: f64,
    pub close_corridor_pct: f64,
    pub monitor_close_fraction: f64,
    pub buffer_fraction: f64,
}

impl CorridorConfig {
    /// Unified automatic corridor configuration derived from `min_corridor_pct`
    /// and a dynamic open fee + depth `buffer_fraction`.
    pub fn auto_for(min_corridor_pct: f64, buffer_fraction: f64) -> Self {
        Self {
            min_corridor_pct,
            close_corridor_pct: AUTO_CLOSE_CORRIDOR_MAX_PCT,
            monitor_close_fraction: AUTO_MONITOR_CLOSE_FRACTION,
            buffer_fraction,
        }
    }
}

/// Compute a dynamic open fee + depth slippage buffer fraction, floored at
/// [`OPEN_FEE_SLIPPAGE_BUFFER`] and capped at `5%` (`0.05`).
pub fn dynamic_corridor_buffer_fraction(
    depth_cost_bps: Option<f64>,
    fee_round_trip_bps: f64,
) -> f64 {
    let depth = depth_cost_bps
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(0.0);
    let fee = if fee_round_trip_bps.is_finite() && fee_round_trip_bps > 0.0 {
        fee_round_trip_bps
    } else {
        0.0
    };
    ((depth + fee) / 10_000.0).clamp(OPEN_FEE_SLIPPAGE_BUFFER, 0.05)
}

/// Compute the liquidation move fraction `x` for a single isolated/cross leg at `leverage`
/// using an explicit fee/slippage margin `buffer_fraction`.
pub fn leg_liq_distance_fraction_with_buffer(
    leverage: f64,
    mmf: f64,
    is_long: bool,
    buffer_fraction: f64,
) -> f64 {
    if !leverage.is_finite() || leverage <= 0.0 || !mmf.is_finite() || mmf < 0.0 || mmf >= 0.5 {
        return 0.0;
    }
    let buf = if buffer_fraction.is_finite() {
        buffer_fraction.clamp(0.0, 0.25)
    } else {
        OPEN_FEE_SLIPPAGE_BUFFER
    };
    let avail = (1.0 / leverage) - buf - mmf;
    if avail <= 0.0 {
        return 0.0;
    }
    if is_long {
        (avail / (1.0 - mmf)).clamp(0.0, 0.99)
    } else {
        (avail / (1.0 + mmf)).clamp(0.0, 0.99)
    }
}

/// Compute the liquidation move fraction `x` for a single isolated/cross leg at `leverage`.
///
/// For a position with initial margin fraction `1/L`, fee/slippage buffer `b`, and
/// maintenance margin fraction `mmf`:
/// `x = max(0, (1/L - b - mmf) / (1 - mmf))` for longs (and conservatively symmetric
/// bounded by `1/L - b - mmf` for shorts so both directions are protected equally).
pub fn leg_liq_distance_fraction(leverage: f64, mmf: f64, is_long: bool) -> f64 {
    leg_liq_distance_fraction_with_buffer(leverage, mmf, is_long, OPEN_FEE_SLIPPAGE_BUFFER)
}

/// Cross-venue corridor fraction `x_cross` using an explicit fee/slippage `buffer_fraction`.
pub fn cross_corridor_fraction_with_buffer(
    leverage: f64,
    leg_a: LegMarginSpec,
    leg_b: LegMarginSpec,
    buffer_fraction: f64,
) -> f64 {
    let dist_a = leg_liq_distance_fraction_with_buffer(
        leverage,
        leg_a.effective_mmf(),
        leg_a.is_long,
        buffer_fraction,
    );
    let dist_b = leg_liq_distance_fraction_with_buffer(
        leverage,
        leg_b.effective_mmf(),
        leg_b.is_long,
        buffer_fraction,
    );
    dist_a.min(dist_b)
}

/// Cross-venue corridor fraction `x_cross`: the tighter of Leg A and Leg B's liquidation distances.
pub fn cross_corridor_fraction(leverage: f64, leg_a: LegMarginSpec, leg_b: LegMarginSpec) -> f64 {
    cross_corridor_fraction_with_buffer(leverage, leg_a, leg_b, OPEN_FEE_SLIPPAGE_BUFFER)
}

/// Compute safe integer leverage `L_safe` and full [`CorridorPlan`] from [`CorridorConfig`].
pub fn compute_corridor_plan_with_config(
    anchor_px: f64,
    leg_a: LegMarginSpec,
    leg_b: LegMarginSpec,
    cfg: CorridorConfig,
) -> Option<CorridorPlan> {
    if !anchor_px.is_finite() || anchor_px <= 0.0 {
        return None;
    }
    let min_corr = (cfg.min_corridor_pct.max(0.5) / 100.0).min(0.80);
    let close_abs = (cfg.close_corridor_pct.max(0.1) / 100.0).min(0.80);
    let close_frac = if cfg.monitor_close_fraction.is_finite() { cfg.monitor_close_fraction.clamp(0.1, 0.95) } else { 0.85 };
    let buf = if cfg.buffer_fraction.is_finite() {
        cfg.buffer_fraction.clamp(OPEN_FEE_SLIPPAGE_BUFFER, 0.05)
    } else {
        OPEN_FEE_SLIPPAGE_BUFFER
    };

    let max_venue_lev = leg_a
        .max_leverage
        .min(leg_b.max_leverage)
        .max(MIN_LEVERAGE)
        .floor();

    let max_lev_for_leg = |spec: LegMarginSpec| -> f64 {
        let mmf = spec.effective_mmf();
        let req_im = if spec.is_long {
            min_corr * (1.0 - mmf) + mmf + buf
        } else {
            min_corr * (1.0 + mmf) + mmf + buf
        };
        if req_im <= 0.0 || !req_im.is_finite() {
            MIN_LEVERAGE
        } else {
            (1.0 / req_im) * SAFETY_FACTOR
        }
    };

    let raw_safe = max_lev_for_leg(leg_a)
        .min(max_lev_for_leg(leg_b))
        .min(max_venue_lev);
    let mut safe_lev = raw_safe.floor().max(MIN_LEVERAGE);

    while safe_lev > MIN_LEVERAGE
        && cross_corridor_fraction_with_buffer(safe_lev, leg_a, leg_b, buf) < min_corr
    {
        safe_lev -= 1.0;
    }

    let corridor_fraction = cross_corridor_fraction_with_buffer(safe_lev, leg_a, leg_b, buf);
    let corridor_pct = corridor_fraction * 100.0;
    let close_trigger_fraction = if corridor_fraction <= 0.0 {
        0.0
    } else {
        (corridor_fraction * close_frac)
            .min(close_abs)
            .min(corridor_fraction)
            .max(0.001_f64.min(corridor_fraction))
    };

    Some(CorridorPlan {
        safe_leverage: safe_lev,
        corridor_fraction,
        corridor_pct,
        close_trigger_fraction,
        upper_liq_px: anchor_px * (1.0 + corridor_fraction),
        lower_liq_px: (anchor_px * (1.0 - corridor_fraction)).max(f64::EPSILON),
        upper_close_px: anchor_px * (1.0 + close_trigger_fraction),
        lower_close_px: (anchor_px * (1.0 - close_trigger_fraction)).max(f64::EPSILON),
        meets_min_corridor: corridor_pct + 1e-9 >= cfg.min_corridor_pct,
    })
}

/// Compute the maximum safe integer leverage `L_safe` and full [`CorridorPlan`].
///
/// Guarantees:
/// - `1.0 <= safe_leverage <= min(leg_a.max_leverage, leg_b.max_leverage).floor()`
/// - When `min_corridor_pct` is achievable at `1x`, `corridor_pct >= min_corridor_pct`.
/// - Applies [`SAFETY_FACTOR`] (`0.95`) before flooring to integer leverage.
pub fn compute_corridor_plan(
    anchor_px: f64,
    leg_a: LegMarginSpec,
    leg_b: LegMarginSpec,
    min_corridor_pct: f64,
    close_corridor_pct: f64,
    monitor_close_fraction: f64,
) -> Option<CorridorPlan> {
    compute_corridor_plan_with_config(
        anchor_px,
        leg_a,
        leg_b,
        CorridorConfig {
            min_corridor_pct,
            close_corridor_pct,
            monitor_close_fraction,
            buffer_fraction: OPEN_FEE_SLIPPAGE_BUFFER,
        },
    )
}

/// Tighten a theoretical [`CorridorPlan`] against live exchange-reported liquidation prices.
///
/// Strictly monotonic: only ever pulls `upper_*` downward or `lower_*` upward, preserving
/// `lower_liq_px <= lower_close_px <= anchor_px <= upper_close_px <= upper_liq_px`.
pub fn tighten_corridor_with_native_liq(
    mut plan: CorridorPlan,
    anchor_px: f64,
    liq_a: Option<f64>,
    liq_b: Option<f64>,
    monitor_close_fraction: f64,
) -> CorridorPlan {
    if !anchor_px.is_finite() || anchor_px <= 0.0 {
        return plan;
    }
    let close_frac = if monitor_close_fraction.is_finite() {
        monitor_close_fraction.clamp(0.1, 0.95)
    } else {
        0.85
    };
    for liq in [liq_a, liq_b].into_iter().flatten() {
        if !liq.is_finite() || liq <= 0.0 {
            continue;
        }
        if liq > anchor_px {
            let soft_hi = (anchor_px + (liq - anchor_px) * close_frac).min(liq);
            plan.upper_liq_px = plan.upper_liq_px.min(liq);
            plan.upper_close_px = plan.upper_close_px.min(soft_hi).min(plan.upper_liq_px);
        } else if liq < anchor_px {
            let soft_lo = (anchor_px - (anchor_px - liq) * close_frac).max(liq);
            plan.lower_liq_px = plan.lower_liq_px.max(liq);
            plan.lower_close_px = plan.lower_close_px.max(soft_lo).max(plan.lower_liq_px);
        }
    }
    let up_frac = ((plan.upper_liq_px - anchor_px) / anchor_px).max(0.0);
    let dn_frac = ((anchor_px - plan.lower_liq_px) / anchor_px).max(0.0);
    plan.corridor_fraction = up_frac.min(dn_frac);
    plan.corridor_pct = plan.corridor_fraction * 100.0;
    let up_close = ((plan.upper_close_px - anchor_px) / anchor_px).max(0.0);
    let dn_close = ((anchor_px - plan.lower_close_px) / anchor_px).max(0.0);
    plan.close_trigger_fraction = up_close.min(dn_close);
    plan
}

/// Check whether the current mark price has breached the soft close corridor.
pub fn is_close_corridor_breached(mark_px: f64, plan: &CorridorPlan) -> bool {
    if !mark_px.is_finite() || mark_px <= 0.0 {
        return false;
    }
    mark_px >= plan.upper_close_px || mark_px <= plan.lower_close_px
}

/// Evaluate whether an open position's corridor anchor can safely Rebase to `current_mid_px`.
///
/// Rebase is fail-closed and only permitted when:
/// 1. `|current_mid_px - anchor_px| / anchor_px >= REBASE_MIN_DELTA_PCT` (1%).
/// 2. BOTH legs report finite positive live liquidation prices (`Some(v)` with `v > 0.0`)
///    and neither is closer than `min_corridor_pct` to `current_mid_px`.
pub fn can_safely_rebase(
    anchor_px: f64,
    current_mid_px: f64,
    liq_a: Option<f64>,
    liq_b: Option<f64>,
    min_corridor_pct: f64,
) -> bool {
    if !anchor_px.is_finite()
        || anchor_px <= 0.0
        || !current_mid_px.is_finite()
        || current_mid_px <= 0.0
    {
        return false;
    }
    let drift = (current_mid_px - anchor_px).abs() / anchor_px;
    if drift < REBASE_MIN_DELTA_PCT {
        return false;
    }
    let (Some(la), Some(lb)) = (liq_a, liq_b) else {
        return false;
    };
    if !la.is_finite() || la <= 0.0 || !lb.is_finite() || lb <= 0.0 {
        return false;
    }
    let min_frac = (min_corridor_pct.max(0.5) / 100.0).min(0.80);
    for liq in [la, lb] {
        let dist = (current_mid_px - liq).abs() / current_mid_px;
        if dist < min_frac {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn computes_safe_leverage_and_corridor_for_standard_pair() {
        let a = LegMarginSpec {
            max_leverage: 50.0,
            maintenance_margin_fraction: Some(0.01),
            is_long: true,
        };
        let b = LegMarginSpec {
            max_leverage: 20.0,
            maintenance_margin_fraction: Some(0.02),
            is_long: false,
        };
        let plan = compute_corridor_plan(100_000.0, a, b, 3.0, 1.5, 0.5).unwrap();
        assert!(plan.safe_leverage >= 1.0 && plan.safe_leverage <= 20.0);
        assert!(plan.meets_min_corridor);
        assert!(plan.corridor_pct >= 3.0);
        assert!(plan.upper_close_px < plan.upper_liq_px);
        assert!(plan.lower_close_px > plan.lower_liq_px);
    }

    #[test]
    fn rebase_rejects_tiny_drift_or_tight_liquidation() {
        assert!(!can_safely_rebase(
            100.0,
            100.5,
            Some(90.0),
            Some(110.0),
            3.0
        ));
        assert!(!can_safely_rebase(
            100.0,
            102.0,
            Some(100.0),
            Some(115.0),
            3.0
        ));
        assert!(can_safely_rebase(
            100.0,
            102.0,
            Some(95.0),
            Some(112.0),
            3.0
        ));
    }

    #[test]
    fn rebase_fails_closed_when_either_liquidation_price_is_missing_or_invalid() {
        // Missing liq on either or both legs must NEVER allow rebase.
        assert!(!can_safely_rebase(100.0, 102.0, None, Some(112.0), 3.0));
        assert!(!can_safely_rebase(100.0, 102.0, Some(95.0), None, 3.0));
        assert!(!can_safely_rebase(100.0, 102.0, None, None, 3.0));
        // Non-positive or non-finite liquidation prices must also fail closed.
        for bad in [0.0, -50.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(!can_safely_rebase(
                100.0,
                102.0,
                Some(bad),
                Some(112.0),
                3.0
            ));
            assert!(!can_safely_rebase(100.0, 102.0, Some(95.0), Some(bad), 3.0));
        }
        // Exact boundary: 3% of 100.0 = 3.0 => liq at 97.0 & 103.0 is safe; 97.01 is too close.
        assert!(can_safely_rebase(98.0, 100.0, Some(97.0), Some(103.0), 3.0));
        assert!(!can_safely_rebase(
            98.0,
            100.0,
            Some(97.01),
            Some(103.0),
            3.0
        ));
        assert!(!can_safely_rebase(
            98.0,
            100.0,
            Some(97.0),
            Some(102.99),
            3.0
        ));
    }

    #[test]
    fn dynamic_buffer_and_native_liq_tightening_only_shrink_bounds() {
        assert_eq!(
            dynamic_corridor_buffer_fraction(None, 0.0),
            OPEN_FEE_SLIPPAGE_BUFFER
        );
        assert!((dynamic_corridor_buffer_fraction(Some(10.0), 15.0) - 0.0025).abs() < 1e-12);
        assert_eq!(dynamic_corridor_buffer_fraction(Some(900.0), 100.0), 0.05);

        let a = LegMarginSpec {
            max_leverage: 20.0,
            maintenance_margin_fraction: Some(0.01),
            is_long: true,
        };
        let b = LegMarginSpec {
            max_leverage: 20.0,
            maintenance_margin_fraction: Some(0.01),
            is_long: false,
        };
        let base = compute_corridor_plan_with_config(
            100.0,
            a,
            b,
            CorridorConfig {
                min_corridor_pct: 4.0,
                close_corridor_pct: 3.0,
                monitor_close_fraction: 0.5,
                buffer_fraction: dynamic_corridor_buffer_fraction(Some(20.0), 20.0),
            },
        )
        .unwrap();
        let tightened = tighten_corridor_with_native_liq(base, 100.0, Some(98.0), Some(102.0), 0.5);
        assert!(tightened.upper_liq_px <= base.upper_liq_px && tightened.upper_liq_px == 102.0);
        assert!(tightened.lower_liq_px >= base.lower_liq_px && tightened.lower_liq_px == 98.0);
        assert!((tightened.upper_close_px - 101.0).abs() < 1e-12);
        assert!((tightened.lower_close_px - 99.0).abs() < 1e-12);
        assert!(tightened.lower_liq_px <= tightened.lower_close_px);
        assert!(tightened.lower_close_px < 100.0);
        assert!(100.0 < tightened.upper_close_px);
        assert!(tightened.upper_close_px <= tightened.upper_liq_px);
        // Wider native liq must never loosen the theoretical corridor.
        let untouched = tighten_corridor_with_native_liq(base, 100.0, Some(50.0), Some(150.0), 0.5);
        assert_eq!(untouched.upper_liq_px, base.upper_liq_px);
        assert_eq!(untouched.lower_liq_px, base.lower_liq_px);
    }

    proptest! {
        #[test]
        fn safe_leverage_respects_bounds_and_corridor_monotonicity(
            anchor in 1.0f64..200_000.0f64,
            max_lev_a in 2.0f64..100.0f64,
            max_lev_b in 2.0f64..100.0f64,
            mmf_a in 0.002f64..0.10f64,
            mmf_b in 0.002f64..0.10f64,
            min_corr_pct in 1.0f64..25.0f64,
            close_corr_pct in 0.5f64..15.0f64,
            close_frac in 0.2f64..0.9f64,
        ) {
            let a = LegMarginSpec {
                max_leverage: max_lev_a,
                maintenance_margin_fraction: Some(mmf_a),
                is_long: true,
            };
            let b = LegMarginSpec {
                max_leverage: max_lev_b,
                maintenance_margin_fraction: Some(mmf_b),
                is_long: false,
            };
            let plan = compute_corridor_plan(
                anchor,
                a,
                b,
                min_corr_pct,
                close_corr_pct,
                close_frac,
            ).unwrap();
            prop_assert!(plan.safe_leverage >= 1.0);
            prop_assert!(plan.safe_leverage <= max_lev_a.min(max_lev_b).floor());
            prop_assert!(plan.lower_liq_px < anchor && anchor < plan.upper_liq_px);
            prop_assert!(plan.lower_close_px >= plan.lower_liq_px - 1e-6);
            prop_assert!(plan.upper_close_px <= plan.upper_liq_px + 1e-6);
            // Monotonicity: lowering leverage never shrinks the corridor.
            if plan.safe_leverage > 1.0 {
                let wider = cross_corridor_fraction(plan.safe_leverage - 1.0, a, b);
                prop_assert!(wider >= plan.corridor_fraction - 1e-12);
            }
        }
    }
}
