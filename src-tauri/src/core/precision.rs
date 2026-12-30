//! Strict order precision with `rust_decimal` (phase 5A §3).
//!
//! Prices and quantities are aligned in `Decimal`, never in `f64`:
//! float error must never fudge an order onto a wrong tick. The tick /
//! step need not be a power of ten — `0.5` and `5` work exactly the same
//! as `0.01`, because alignment is integer division on the step, not
//! decimal-place counting.
//!
//! Direction matters for limit orders: a buy aligned UP would pay more
//! than the user asked, a sell aligned DOWN would accept less. The order
//! path aligns buys down / sells up; the execution layer then verifies the
//! result is exactly aligned and rejects anything that is not.

use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;

/// `f64` → `Decimal` via its shortest string form. Order inputs arrive
/// as JSON numbers, so this is the honest conversion — no binary float
/// residue leaks into the alignment math.
pub fn to_decimal(v: f64) -> Decimal {
    Decimal::from_f64(v).unwrap_or(Decimal::ZERO)
}

/// True when `qty` is effectively flat (smaller than half a step or `1e-12`).
pub fn is_flat(qty: f64, step: f64) -> bool {
    if !qty.is_finite() || !step.is_finite() {
        return false;
    }
    qty.abs() < (step * 0.5).max(1e-12)
}

/// True when `qty` is effectively flat or uncloseable dust smaller than one step (`step.max(1e-12)`).
pub fn is_order_flat(qty: f64, step: f64) -> bool {
    if !qty.is_finite() || !step.is_finite() {
        return false;
    }
    let s = step.max(1e-12);
    let eps = (s * 1e-9).max(1e-12);
    is_flat(qty, step) || (qty.abs() + eps) < s
}

/// Round `value` DOWN to a whole multiple of `step`.
/// Uses checked arithmetic so extreme values never panic.
pub fn align_down(value: Decimal, step: Decimal) -> Decimal {
    if step <= Decimal::ZERO {
        return value;
    }
    match value.checked_div(step) {
        Some(q) => q.floor().checked_mul(step).unwrap_or(value),
        None => value,
    }
}

/// Round `value` UP to a whole multiple of `step`.
/// Uses checked arithmetic so extreme values never panic.
pub fn align_up(value: Decimal, step: Decimal) -> Decimal {
    if step <= Decimal::ZERO {
        return value;
    }
    match value.checked_div(step) {
        Some(q) => q.ceil().checked_mul(step).unwrap_or(value),
        None => value,
    }
}

/// True when `value` is exactly a whole multiple of `step`.
/// Uses checked remainder so extreme Decimal combinations never panic (N17).
pub fn is_aligned(value: Decimal, step: Decimal) -> bool {
    if step <= Decimal::ZERO {
        return true;
    }
    value.checked_rem(step) == Some(Decimal::ZERO)
}

/// Align a limit price for a side: buys round down (never pay more than
/// asked), sells round up (never accept less than asked).
pub fn align_price_for_side(price: Decimal, tick: Decimal, is_buy: bool) -> Decimal {
    if is_buy {
        align_down(price, tick)
    } else {
        align_up(price, tick)
    }
}

/// Align a taker (aggressive) price for a side: buys round UP (ensure fill),
/// sells round DOWN (ensure fill).
pub fn align_price_for_taker(price: Decimal, tick: Decimal, is_buy: bool) -> Decimal {
    if is_buy {
        align_up(price, tick)
    } else {
        align_down(price, tick)
    }
}

/// Align a price according to order type: `"ioc"` and `"market"` use taker
/// directional rounding; all other (passive/limit) types use `align_price_for_side`.
pub fn align_price_for_order_type(
    price: Decimal,
    tick: Decimal,
    is_buy: bool,
    order_type: &str,
) -> Decimal {
    match order_type.to_ascii_lowercase().as_str() {
        "ioc" | "fok" | "market" => align_price_for_taker(price, tick, is_buy),
        _ => align_price_for_side(price, tick, is_buy),
    }
}

/// Align a trigger price toward EARLIER trigger (宁早勿晚):
/// - Buy TP (short TP, fires on drop) or Sell SL (long SL, fires on drop): round UP.
/// - Buy SL (short SL, fires on rise) or Sell TP (long TP, fires on rise): round DOWN.
pub fn align_trigger_price(price: Decimal, tick: Decimal, is_buy: bool, tpsl: &str) -> Decimal {
    let earlier_up = (is_buy && tpsl.eq_ignore_ascii_case("tp"))
        || (!is_buy && tpsl.eq_ignore_ascii_case("sl"));
    if earlier_up {
        align_up(price, tick)
    } else {
        align_down(price, tick)
    }
}

fn gcd_u128(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

pub fn lcm_decimal(a: Decimal, b: Decimal) -> Option<Decimal> {
    let a = a.normalize();
    let b = b.normalize();
    if a <= Decimal::ZERO || b <= Decimal::ZERO {
        return None;
    }
    let scale = a.scale().max(b.scale());
    let scale_pow = |diff: u32| -> Option<u128> { 10u128.checked_pow(diff) };
    let ia = (a.mantissa().unsigned_abs()).checked_mul(scale_pow(scale - a.scale())?)?;
    let ib = (b.mantissa().unsigned_abs()).checked_mul(scale_pow(scale - b.scale())?)?;
    let g = gcd_u128(ia, ib);
    if g == 0 {
        return None;
    }
    let lcm_int = (ia / g).checked_mul(ib)?;
    let lcm_i128 = i128::try_from(lcm_int).ok()?;
    Decimal::try_from_i128_with_scale(lcm_i128, scale)
        .ok()
        .map(|d| d.normalize())
}

/// Align `qty` down to an exact multiple of `lcm(step_a, step_b)` in
/// `Decimal` (zero binary float drift such as `0.3 / 0.1 = 2.9999...`).
pub fn align_qty_pair(qty: f64, step_a: f64, step_b: f64) -> f64 {
    let q = to_decimal(qty);
    let sa = to_decimal(step_a);
    let sb = if step_a == step_b { sa } else { to_decimal(step_b) };
    if q <= Decimal::ZERO || sa <= Decimal::ZERO || sb <= Decimal::ZERO {
        return 0.0;
    }
    let lcm = if sa == sb {
        sa
    } else {
        match lcm_decimal(sa, sb) {
            Some(l) => l,
            None => {
                tracing::warn!("align_qty_pair: lcm_decimal 溢出或无效 (step_a={step_a}, step_b={step_b})");
                return 0.0;
            }
        }
    };
    align_down(q, lcm).to_f64().unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::dec;

    #[test]
    fn tick_half_rounds_both_ways() {
        let tick = dec!(0.5);
        assert_eq!(align_down(dec!(100.3), tick), dec!(100.0));
        assert_eq!(align_up(dec!(100.3), tick), dec!(100.5));
        assert!(is_aligned(dec!(100.5), tick));
        assert!(!is_aligned(dec!(100.3), tick));
    }

    #[test]
    fn tick_five_rounds_both_ways() {
        let tick = dec!(5);
        assert_eq!(align_down(dec!(103), tick), dec!(100));
        assert_eq!(align_up(dec!(103), tick), dec!(105));
        assert!(is_aligned(dec!(105), tick));
        assert!(!is_aligned(dec!(103), tick));
    }

    #[test]
    fn tick_cent_and_exact_values() {
        let tick = dec!(0.01);
        assert_eq!(align_down(dec!(90000.005), tick), dec!(90000.00));
        assert_eq!(align_up(dec!(90000.005), tick), dec!(90000.01));
        assert!(is_aligned(dec!(90000.00), tick));
        // An already-aligned value is unchanged by every direction.
        assert_eq!(align_down(dec!(100.5), dec!(0.5)), dec!(100.5));
        assert_eq!(align_up(dec!(100.5), dec!(0.5)), dec!(100.5));
    }

    #[test]
    fn side_aware_price_alignment() {
        let tick = dec!(0.5);
        // Buy 100.3 → 100.0 (never pay more than asked).
        assert_eq!(align_price_for_side(dec!(100.3), tick, true), dec!(100.0));
        // Sell 100.3 → 100.5 (never accept less than asked).
        assert_eq!(align_price_for_side(dec!(100.3), tick, false), dec!(100.5));
    }

    #[test]
    fn degenerate_step_is_a_noop() {
        assert_eq!(align_down(dec!(100.3), Decimal::ZERO), dec!(100.3));
        assert_eq!(align_up(dec!(100.3), Decimal::ZERO), dec!(100.3));
        assert!(is_aligned(dec!(100.3), Decimal::ZERO));
        // Negative steps are also degenerate no-ops (kills <= vs < mutants).
        assert_eq!(align_down(dec!(100.3), dec!(-0.5)), dec!(100.3));
        assert_eq!(align_up(dec!(100.3), dec!(-0.5)), dec!(100.3));
        assert!(is_aligned(dec!(100.3), dec!(-0.5)));
    }

    #[test]
    fn f64_conversion_is_exact_for_order_inputs() {
        // 0.1 as f64 is 0.1000000000000000055…; Decimal takes the
        // shortest repr, so alignment math sees exactly 0.1.
        assert_eq!(to_decimal(0.1), dec!(0.1));
        assert_eq!(to_decimal(-0.1), dec!(-0.1));
        assert_eq!(to_decimal(90000.5), dec!(90000.5));
        assert_eq!(to_decimal(0.0), Decimal::ZERO);
        assert_eq!(to_decimal(-0.0), Decimal::ZERO);
        // Non-finite and out-of-range f64 values degrade cleanly to ZERO.
        assert_eq!(to_decimal(f64::NAN), Decimal::ZERO);
        assert_eq!(to_decimal(f64::INFINITY), Decimal::ZERO);
        assert_eq!(to_decimal(f64::NEG_INFINITY), Decimal::ZERO);
        assert_eq!(to_decimal(1e30), Decimal::ZERO);
        assert_eq!(to_decimal(-1e30), Decimal::ZERO);
        assert_eq!(to_decimal(f64::MAX), Decimal::ZERO);
        assert_eq!(to_decimal(f64::MIN), Decimal::ZERO);
    }

    #[test]
    fn is_flat_uses_half_step_and_floor() {
        // Exact 0.5 * step boundary (< vs <=) on both positive and negative qty.
        let step = 0.01;
        assert!(is_flat(0.0, step));
        assert!(is_flat(0.499999 * step, step));
        assert!(is_flat(-0.499999 * step, step));
        assert!(!is_flat(0.5 * step, step));
        assert!(!is_flat(-0.5 * step, step));
        assert!(!is_flat(0.500001 * step, step));
        assert!(!is_flat(-0.500001 * step, step));

        // Step = 2.0 -> threshold = 1.0 (kills * 0.5 -> / 0.5, + 0.5, - 0.5, * 1.0).
        assert!(is_flat(0.999999, 2.0));
        assert!(!is_flat(1.0, 2.0));
        assert!(!is_flat(1.000001, 2.0));
        assert!(is_flat(-0.999999, 2.0));
        assert!(!is_flat(-1.0, 2.0));

        // Exact 1e-12 floor when step = 0, negative, or < 2e-12.
        for small_step in [0.0, -1.0, 1e-13] {
            assert!(is_flat(0.999999e-12, small_step), "step={small_step}");
            assert!(is_flat(-0.999999e-12, small_step), "step={small_step}");
            assert!(!is_flat(1e-12, small_step), "step={small_step}");
            assert!(!is_flat(-1e-12, small_step), "step={small_step}");
            assert!(!is_flat(1.000001e-12, small_step), "step={small_step}");
        }

        // Non-finite qty/step behavior (fail-closed: never treat abnormal step or qty as flat).
        assert!(!is_flat(f64::NAN, 0.01));
        assert!(!is_flat(f64::INFINITY, 0.01));
        assert!(!is_flat(f64::NEG_INFINITY, 0.01));
        assert!(!is_flat(0.0, f64::NAN));
        assert!(!is_flat(1e-12, f64::NAN));
        assert!(!is_flat(1.0, f64::INFINITY));
        assert!(!is_flat(0.0, f64::NEG_INFINITY));
    }

    #[test]
    fn is_order_flat_treats_sub_step_dust_as_flat_and_rejects_non_finite() {
        let step = 0.01;
        assert!(is_order_flat(0.0, step));
        assert!(is_order_flat(0.4 * step, step));
        assert!(is_order_flat(-0.4 * step, step));
        assert!(is_order_flat(0.7 * step, step));
        assert!(is_order_flat(-0.7 * step, step));
        assert!(!is_order_flat(1.0 * step, step));
        assert!(!is_order_flat(-step, step));
        assert!(!is_order_flat(f64::NAN, step));
        assert!(!is_order_flat(f64::INFINITY, step));
        assert!(!is_order_flat(f64::NEG_INFINITY, step));
        // Floor when step is 0.
        assert!(is_order_flat(0.5e-12, 0.0));
        assert!(!is_order_flat(1e-12, 0.0));
    }

    #[test]
    fn taker_and_order_type_alignment() {
        let tick = dec!(0.5);
        assert_eq!(align_price_for_taker(dec!(100.3), tick, true), dec!(100.5));
        assert_eq!(align_price_for_taker(dec!(100.3), tick, false), dec!(100.0));

        // Exhaustive matrix of taker vs maker order types for both sides.
        for taker_ty in ["ioc", "market", "IOC", "Market"] {
            assert_eq!(align_price_for_order_type(dec!(100.3), tick, true, taker_ty), dec!(100.5));
            assert_eq!(align_price_for_order_type(dec!(100.3), tick, false, taker_ty), dec!(100.0));
            assert_eq!(align_price_for_order_type(dec!(100.5), tick, true, taker_ty), dec!(100.5));
            assert_eq!(align_price_for_order_type(dec!(100.5), tick, false, taker_ty), dec!(100.5));
        }
        for maker_ty in ["limit", "post_only", "alo", "", "LIMIT"] {
            assert_eq!(align_price_for_order_type(dec!(100.3), tick, true, maker_ty), dec!(100.0));
            assert_eq!(align_price_for_order_type(dec!(100.3), tick, false, maker_ty), dec!(100.5));
            assert_eq!(align_price_for_order_type(dec!(100.5), tick, true, maker_ty), dec!(100.5));
            assert_eq!(align_price_for_order_type(dec!(100.5), tick, false, maker_ty), dec!(100.5));
        }
    }

    #[test]
    fn align_trigger_price_all_sides_and_tpsl_branches() {
        let tick = dec!(0.5);
        let p = dec!(100.3);
        // Buy TP (short TP, fires on drop) -> UP
        assert_eq!(align_trigger_price(p, tick, true, "tp"), dec!(100.5));
        // Sell SL (long SL, fires on drop) -> UP
        assert_eq!(align_trigger_price(p, tick, false, "sl"), dec!(100.5));
        // Buy SL (short SL, fires on rise) -> DOWN
        assert_eq!(align_trigger_price(p, tick, true, "sl"), dec!(100.0));
        // Sell TP (long TP, fires on rise) -> DOWN
        assert_eq!(align_trigger_price(p, tick, false, "tp"), dec!(100.0));
        // Unknown tpsl falls through to DOWN for both sides
        assert_eq!(align_trigger_price(p, tick, true, "other"), dec!(100.0));
        assert_eq!(align_trigger_price(p, tick, false, "other"), dec!(100.0));
        // Exact multiple is unchanged
        assert_eq!(align_trigger_price(dec!(100.5), tick, true, "tp"), dec!(100.5));
        assert_eq!(align_trigger_price(dec!(100.5), tick, true, "sl"), dec!(100.5));
    }

    #[test]
    fn align_down_and_up_negative_values_kill_trunc_and_round_mutants() {
        let tick = dec!(0.5);
        // Positive values near upper/lower half kill round() mutants.
        assert_eq!(align_down(dec!(100.4), tick), dec!(100.0));
        assert_eq!(align_up(dec!(100.1), tick), dec!(100.5));
        assert_eq!(align_down(dec!(0.49), tick), dec!(0.0));
        assert_eq!(align_up(dec!(0.01), tick), dec!(0.5));
        assert_eq!(align_down(dec!(0), tick), dec!(0));
        assert_eq!(align_up(dec!(0), tick), dec!(0));

        // Negative values kill trunc() vs floor()/ceil() mutants.
        assert_eq!(align_down(dec!(-100.1), tick), dec!(-100.5));
        assert_eq!(align_up(dec!(-100.4), tick), dec!(-100.0));
        assert_eq!(align_down(dec!(-100.5), tick), dec!(-100.5));
        assert_eq!(align_up(dec!(-100.5), tick), dec!(-100.5));
        assert!(is_aligned(dec!(-100.5), tick));
        assert!(!is_aligned(dec!(-100.1), tick));
        assert!(is_aligned(dec!(0), tick));
    }

    #[test]
    fn checked_div_and_mul_overflow_return_original_without_panic() {
        let tiny = dec!(0.0000000000000000000000000001);
        // checked_div overflow path
        assert_eq!(align_down(Decimal::MAX, tiny), Decimal::MAX);
        assert_eq!(align_up(Decimal::MAX, tiny), Decimal::MAX);
        assert!(is_aligned(Decimal::MAX, tiny));
        assert!(!is_aligned(Decimal::MAX, dec!(10)));
        // checked_mul overflow path (ceil(MAX/10)*10 > MAX; floor(MIN/10)*10 < MIN)
        assert_eq!(align_up(Decimal::MAX, dec!(10)), Decimal::MAX);
        assert_eq!(align_down(Decimal::MIN, dec!(10)), Decimal::MIN);
    }

    #[test]
    fn gcd_u128_and_lcm_decimal_exact_and_degenerate() {
        assert_eq!(gcd_u128(0, 5), 5);
        assert_eq!(gcd_u128(5, 0), 5);
        assert_eq!(gcd_u128(0, 0), 0);
        assert_eq!(gcd_u128(12, 18), 6);
        assert_eq!(gcd_u128(18, 12), 6);
        assert_eq!(gcd_u128(17, 13), 1);
        assert_eq!(gcd_u128(u128::MAX, u128::MAX), u128::MAX);

        // Exact LCM cases covering coprime, non-trivial GCD, different scales, and trailing zeros.
        assert_eq!(lcm_decimal(dec!(0.1), dec!(0.2)), Some(dec!(0.2)));
        assert_eq!(lcm_decimal(dec!(0.2), dec!(0.3)), Some(dec!(0.6)));
        assert_eq!(lcm_decimal(dec!(0.05), dec!(0.02)), Some(dec!(0.1)));
        assert_eq!(lcm_decimal(dec!(0.001), dec!(0.01)), Some(dec!(0.01)));
        assert_eq!(lcm_decimal(dec!(0.01), dec!(0.001)), Some(dec!(0.01)));
        assert_eq!(lcm_decimal(dec!(0.15), dec!(0.25)), Some(dec!(0.75)));
        assert_eq!(lcm_decimal(dec!(1.5), dec!(2.0)), Some(dec!(6)));
        assert_eq!(lcm_decimal(dec!(0.100), dec!(0.2000)), Some(dec!(0.2)));

        // Non-positive inputs return None (kills <= vs < and || vs &&).
        assert_eq!(lcm_decimal(Decimal::ZERO, dec!(1)), None);
        assert_eq!(lcm_decimal(dec!(1), Decimal::ZERO), None);
        assert_eq!(lcm_decimal(Decimal::ZERO, Decimal::ZERO), None);
        assert_eq!(lcm_decimal(dec!(-0.1), dec!(0.2)), None);
        assert_eq!(lcm_decimal(dec!(0.1), dec!(-0.2)), None);
        assert_eq!(lcm_decimal(dec!(-0.1), dec!(-0.2)), None);

        // Overflowing LCM returns None without panic.
        assert_eq!(lcm_decimal(Decimal::MAX, dec!(2)), None);
        assert_eq!(
            lcm_decimal(dec!(100000000000000000000), dec!(0.00000000000000000001)),
            None
        );
    }

    #[test]
    fn align_qty_pair_exact_float_drift_and_degenerate() {
        // Classic IEEE-754 drift: 0.3 / 0.1 == 2.9999999999999996 in f64; Decimal keeps 0.3 exact.
        assert_eq!(align_qty_pair(0.3, 0.1, 0.1), 0.3);
        assert_eq!(align_qty_pair(1.0, 0.2, 0.3), 0.6);
        assert_eq!(align_qty_pair(1.5, 0.15, 0.25), 1.5);
        assert_eq!(align_qty_pair(1.49, 0.15, 0.25), 0.75);
        assert_eq!(align_qty_pair(0.74, 0.15, 0.25), 0.0);

        // Degenerate / non-positive / non-finite inputs return 0.0.
        assert_eq!(align_qty_pair(0.0, 0.1, 0.1), 0.0);
        assert_eq!(align_qty_pair(-1.0, 0.1, 0.1), 0.0);
        assert_eq!(align_qty_pair(1.0, 0.0, 0.1), 0.0);
        assert_eq!(align_qty_pair(1.0, 0.1, 0.0), 0.0);
        assert_eq!(align_qty_pair(1.0, -0.1, 0.1), 0.0);
        assert_eq!(align_qty_pair(1.0, 0.1, -0.1), 0.0);
        assert_eq!(align_qty_pair(f64::NAN, 0.1, 0.1), 0.0);
        assert_eq!(align_qty_pair(f64::INFINITY, 0.1, 0.1), 0.0);
        assert_eq!(align_qty_pair(1.0, f64::NAN, 0.1), 0.0);
        assert_eq!(align_qty_pair(1.0, 0.1, f64::INFINITY), 0.0);
    }
}

#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;
    use rust_decimal::Decimal;

    use super::{
        align_down, align_price_for_order_type, align_qty_pair, align_trigger_price, align_up,
        gcd_u128, is_aligned, is_flat, lcm_decimal, to_decimal,
    };

    proptest! {
        #[test]
        fn p7_precision_alignment_invariants(
            price_units in -10_000_000i64..10_000_000,
            tick_exp in 0u32..=4,
            tick_mantissa in prop::sample::select(vec![1i64, 2, 5]),
            is_buy in any::<bool>()
        ) {
            let price = Decimal::new(price_units, 4);
            let tick = Decimal::new(tick_mantissa, tick_exp);

            let down = align_down(price, tick);
            let up = align_up(price, tick);
            let taker = align_price_for_order_type(price, tick, is_buy, "ioc");
            let maker = align_price_for_order_type(price, tick, is_buy, "limit");

            // Alignment and idempotence.
            prop_assert!(is_aligned(down, tick));
            prop_assert!(is_aligned(up, tick));
            prop_assert!(is_aligned(taker, tick));
            prop_assert!(is_aligned(maker, tick));
            prop_assert_eq!(align_down(down, tick), down);
            prop_assert_eq!(align_up(up, tick), up);
            prop_assert_eq!(align_price_for_order_type(taker, tick, is_buy, "ioc"), taker);
            prop_assert_eq!(align_price_for_order_type(maker, tick, is_buy, "limit"), maker);

            // Directional bounds AND tightness (< 1 tick gap).
            prop_assert!(down <= price);
            prop_assert!(price - down < tick);
            prop_assert!(up >= price);
            prop_assert!(up - price < tick);
            if is_aligned(price, tick) {
                prop_assert_eq!(down, price);
                prop_assert_eq!(up, price);
            } else {
                prop_assert_eq!(up - down, tick);
            }

            if is_buy {
                prop_assert_eq!(taker, up);
                prop_assert_eq!(maker, down);
            } else {
                prop_assert_eq!(taker, down);
                prop_assert_eq!(maker, up);
            }
            let s = taker.to_string();
            prop_assert!(!s.contains('e') && !s.contains('E'));
        }

        #[test]
        fn p7_is_flat_invariants(
            qty in -1000.0f64..1000.0,
            step in 0.0f64..10.0,
            extra_step in 0.0f64..5.0,
        ) {
            let flat = is_flat(qty, step);
            // Sign symmetry
            prop_assert_eq!(is_flat(-qty, step), flat);
            // Zero is always flat
            prop_assert!(is_flat(0.0, step));
            // Monotonicity in |qty|: halving qty preserves flatness
            if flat {
                prop_assert!(is_flat(qty * 0.5, step));
            }
            // Monotonicity in step: increasing step preserves flatness
            if flat {
                prop_assert!(is_flat(qty, step + extra_step));
            }
            // Floor invariant: |qty| < 1e-12 is always flat; >= step (for step >= 2e-12) is never flat
            if qty.abs() < 1e-12 {
                prop_assert!(flat);
            }
            if step >= 2e-12 && qty.abs() >= step {
                prop_assert!(!flat);
            }
        }

        #[test]
        fn p_n17_is_aligned_extreme_decimals_never_panic(
            lo in any::<u32>(),
            mid in any::<u32>(),
            hi in any::<u32>(),
            neg in any::<bool>(),
            scale in 0u32..=28,
            step_mant in 1i128..1_000_000,
            step_scale in 0u32..=12,
        ) {
            let val = Decimal::from_parts(lo, mid, hi, neg, scale);
            let step = Decimal::from_i128_with_scale(step_mant, step_scale);
            let _ = is_aligned(val, step);
        }

        #[test]
        fn prop_lcm_decimal_never_panics(
            ma in 1i64..=1_000_000_000_000i64,
            sa in 0u32..=18u32,
            mb in 1i64..=1_000_000_000_000i64,
            sb in 0u32..=18u32,
        ) {
            let a = Decimal::new(ma, sa);
            let b = Decimal::new(mb, sb);
            let ab = lcm_decimal(a, b);
            let ba = lcm_decimal(b, a);
            // Commutativity
            prop_assert_eq!(ab, ba);
            // Idempotence
            prop_assert_eq!(lcm_decimal(a, a), Some(a.normalize()));
            if let Some(l) = ab {
                prop_assert!(l > Decimal::ZERO);
                prop_assert_eq!(l % a, Decimal::ZERO);
                prop_assert_eq!(l % b, Decimal::ZERO);
                // Strong oracle: minimality — gcd(l/a, l/b) MUST equal 1.
                if let (Some(qa), Some(qb)) = (l.checked_div(a), l.checked_div(b)) {
                    let qa_n = qa.normalize();
                    let qb_n = qb.normalize();
                    prop_assert_eq!(qa_n.scale(), 0);
                    prop_assert_eq!(qb_n.scale(), 0);
                    prop_assert_eq!(
                        gcd_u128(qa_n.mantissa().unsigned_abs(), qb_n.mantissa().unsigned_abs()),
                        1,
                        "lcm({}, {}) = {} is not minimal",
                        a,
                        b,
                        l
                    );
                }
            }
        }

        #[test]
        fn prop_align_qty_pair_exact_and_tight(
            raw in 0.001f64..500.0,
            step_a in prop_oneof![
                Just(0.001), Just(0.002), Just(0.005), Just(0.01),
                Just(0.02), Just(0.05), Just(0.1), Just(0.2), Just(0.25), Just(0.3), Just(0.5), Just(1.0)
            ],
            step_b in prop_oneof![
                Just(0.001), Just(0.002), Just(0.005), Just(0.01),
                Just(0.02), Just(0.05), Just(0.1), Just(0.2), Just(0.25), Just(0.3), Just(0.5), Just(1.0)
            ],
        ) {
            let qty = align_qty_pair(raw, step_a, step_b);
            prop_assert!(qty.is_finite() && qty >= 0.0);
            let qd = to_decimal(qty);
            let raw_d = to_decimal(raw);
            let sa = to_decimal(step_a);
            let sb = to_decimal(step_b);
            prop_assert!(qd <= raw_d, "aligned qty {} exceeded raw {}", qd, raw_d);
            prop_assert!(is_aligned(qd, sa), "qty {} not aligned to step_a {}", qty, step_a);
            prop_assert!(is_aligned(qd, sb), "qty {} not aligned to step_b {}", qty, step_b);
            if let Some(lcm) = lcm_decimal(sa, sb) {
                prop_assert!(qd + lcm > raw_d, "qty {} not tight for raw {} and lcm {}", qd, raw_d, lcm);
            }
        }

        #[test]
        fn prop_align_trigger_price_direction_and_tightness(
            price_units in 1i64..10_000_000,
            tick_exp in 0u32..=4,
            tick_mantissa in prop::sample::select(vec![1i64, 2, 5]),
            is_buy in any::<bool>(),
            tpsl in prop_oneof![Just("tp"), Just("sl")],
        ) {
            let price = Decimal::new(price_units, 4);
            let tick = Decimal::new(tick_mantissa, tick_exp);
            let aligned = align_trigger_price(price, tick, is_buy, tpsl);

            prop_assert!(is_aligned(aligned, tick));
            prop_assert_eq!(align_trigger_price(aligned, tick, is_buy, tpsl), aligned);
            let expect_up = (is_buy && tpsl == "tp") || (!is_buy && tpsl == "sl");
            if expect_up {
                prop_assert!(aligned >= price && aligned - price < tick);
            } else {
                prop_assert!(aligned <= price && price - aligned < tick);
            }
        }

        #[test]
        fn prop_align_qty_decimal_aligned_both_legs(
            raw in 0.001f64..500.0,
            step_a in prop_oneof![Just(0.001), Just(0.01), Just(0.1), Just(1.0)],
            step_b in prop_oneof![Just(0.001), Just(0.01), Just(0.1), Just(1.0)],
        ) {
            let qty = crate::strategy::spread::align_qty(raw, step_a, step_b);
            prop_assert!(qty <= raw + 1e-12);
            if qty > 0.0 {
                let qd = to_decimal(qty);
                prop_assert!(is_aligned(qd, to_decimal(step_a)), "qty {} not aligned to step_a {}", qty, step_a);
                prop_assert!(is_aligned(qd, to_decimal(step_b)), "qty {} not aligned to step_b {}", qty, step_b);
            }
        }
    }

    #[test]
    fn align_price_for_order_type_is_case_insensitive() {
        let tick = Decimal::new(5, 1);
        assert_eq!(align_price_for_order_type(Decimal::new(1003, 1), tick, true, "IOC"), Decimal::new(1005, 1));
        assert_eq!(align_price_for_order_type(Decimal::new(1003, 1), tick, false, "Market"), Decimal::new(1000, 1));
        assert_eq!(align_price_for_order_type(Decimal::new(1003, 1), tick, true, "LIMIT"), Decimal::new(1000, 1));
    }
}
