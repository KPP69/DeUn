//! Strict order precision arithmetic with `rust_decimal`.
//!
//! Prices and quantities are aligned in `Decimal`, never in `f64`, so binary
//! float residue never nudges an order onto an invalid tick or step.

use rust_decimal::Decimal;
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};

/// `f64` -> `Decimal` via its shortest decimal representation.
pub fn to_decimal(v: f64) -> Decimal {
    Decimal::from_f64(v).unwrap_or(Decimal::ZERO)
}

/// True when `qty` is effectively flat (smaller than half a step or `1e-12`).
pub fn is_flat(qty: f64, step: f64) -> bool {
    qty.abs() < (step * 0.5).max(1e-12)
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
pub fn is_aligned(value: Decimal, step: Decimal) -> bool {
    if step <= Decimal::ZERO {
        return true;
    }
    value.checked_rem(step) == Some(Decimal::ZERO)
}

/// Align a passive/limit price for a side: buys round DOWN (never pay more
/// than asked), sells round UP (never accept less than asked).
pub fn align_price_for_side(price: Decimal, tick: Decimal, is_buy: bool) -> Decimal {
    if is_buy {
        align_down(price, tick)
    } else {
        align_up(price, tick)
    }
}

/// Align a taker/aggressive price for a side: buys round UP (ensure fill),
/// sells round DOWN (ensure fill).
pub fn align_price_for_taker(price: Decimal, tick: Decimal, is_buy: bool) -> Decimal {
    if is_buy {
        align_up(price, tick)
    } else {
        align_down(price, tick)
    }
}

/// Align a price according to order type: `"ioc"` and `"market"` use taker
/// directional rounding; all other types use [`align_price_for_side`].
pub fn align_price_for_order_type(
    price: Decimal,
    tick: Decimal,
    is_buy: bool,
    order_type: &str,
) -> Decimal {
    match order_type {
        "ioc" | "market" => align_price_for_taker(price, tick, is_buy),
        _ => align_price_for_side(price, tick, is_buy),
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

/// Least common multiple of two positive `Decimal` step sizes.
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

/// Align `qty` down to an exact multiple of `lcm(step_a, step_b)` in `Decimal`
/// so both legs of a cross-venue pair share an identical legal quantity.
pub fn align_qty_pair(qty: f64, step_a: f64, step_b: f64) -> f64 {
    let q = to_decimal(qty);
    let sa = to_decimal(step_a);
    let sb = to_decimal(step_b);
    if q <= Decimal::ZERO || sa <= Decimal::ZERO || sb <= Decimal::ZERO {
        return 0.0;
    }
    let Some(lcm) = lcm_decimal(sa, sb) else {
        return 0.0;
    };
    align_down(q, lcm).to_f64().unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::dec;

    #[test]
    fn tick_half_and_five_round_both_ways() {
        let tick = dec!(0.5);
        assert_eq!(align_down(dec!(100.3), tick), dec!(100.0));
        assert_eq!(align_up(dec!(100.3), tick), dec!(100.5));
        assert!(is_aligned(dec!(100.5), tick));
        assert!(!is_aligned(dec!(100.3), tick));

        let tick5 = dec!(5);
        assert_eq!(align_down(dec!(103), tick5), dec!(100));
        assert_eq!(align_up(dec!(103), tick5), dec!(105));
    }

    #[test]
    fn side_and_taker_alignment() {
        let tick = dec!(0.5);
        assert_eq!(align_price_for_side(dec!(100.3), tick, true), dec!(100.0));
        assert_eq!(align_price_for_side(dec!(100.3), tick, false), dec!(100.5));
        assert_eq!(align_price_for_taker(dec!(100.3), tick, true), dec!(100.5));
        assert_eq!(align_price_for_taker(dec!(100.3), tick, false), dec!(100.0));
        assert_eq!(
            align_price_for_order_type(dec!(100.3), tick, true, "ioc"),
            dec!(100.5)
        );
        assert_eq!(
            align_price_for_order_type(dec!(100.3), tick, true, "limit"),
            dec!(100.0)
        );
    }

    #[test]
    fn pair_qty_uses_exact_decimal_lcm() {
        assert_eq!(lcm_decimal(dec!(0.02), dec!(0.05)), Some(dec!(0.1)));
        assert!((align_qty_pair(0.3, 0.02, 0.05) - 0.3).abs() < 1e-12);
        assert!((align_qty_pair(0.29, 0.02, 0.05) - 0.2).abs() < 1e-12);
    }

    #[test]
    fn is_flat_uses_half_step_and_floor() {
        assert!(is_flat(0.0, 0.01));
        assert!(is_flat(0.0049, 0.01));
        assert!(!is_flat(0.005, 0.01));
        assert!(is_flat(1e-13, 0.0));
        assert!(!is_flat(1e-11, 0.0));
    }

    #[test]
    fn checked_div_overflow_returns_original() {
        let tiny = dec!(0.0000000000000000000000000001);
        assert_eq!(align_down(Decimal::MAX, tiny), Decimal::MAX);
        assert_eq!(align_up(Decimal::MAX, tiny), Decimal::MAX);
    }
}
