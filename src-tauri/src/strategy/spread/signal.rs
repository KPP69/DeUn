//! Mean-reversion spread evaluation: a pure function of two books,
//! two market specs, the parameters and the armed state. No I/O, no
//! timers — every rule below is covered by unit tests here.
//!
//! The spread is quoted in leg-A units. Two premiums are tracked:
//!
//!   - sell-A premium: `bid_a / ask_b - 1` (A expensive vs B)
//!   - buy-A premium: `bid_b / ask_a - 1` (A cheap vs B)
//!
//! Each must clear its threshold — midline ± the leg's band, plus the
//! two legs' fees — and hold for `persist_sec` before firing.
//!
//! The returned intents are `[leg-A intent, leg-B intent]` in that
//! order; the runner attaches the account / exchange / symbol.

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use crate::core::precision::{align_down, align_qty_pair, align_up, lcm_decimal, to_decimal};

pub use crate::strategy::guard::{BookSnapshot, MarketSpec};
use crate::strategy::SpreadParams;

/// In-memory armed state for one instance (restart resets it).
#[derive(Clone, Debug, Default)]
pub struct SpreadState {
    pub armed_at_ms: Option<i64>,
    pub armed_side: Option<String>,
}

impl SpreadState {
    pub fn clear(&mut self) {
        self.armed_at_ms = None;
        self.armed_side = None;
    }
}

/// One leg's order intent, in leg order `[A, B]`. The runner fills
/// in the account / exchange / symbol and the `strategy:<id>` origin.
#[derive(Clone, Debug, PartialEq)]
pub struct PlaceIntent {
    /// "buy" | "sell".
    pub side: String,
    pub order_type: String,
    pub quantity: f64,
    pub price: f64,
}

/// Full evaluation output including the volume-weighted post-fee executable
/// net edge in bps for the aligned order quantity `intents[0].quantity`.
#[derive(Clone, Debug, PartialEq)]
pub struct EvaluateDetail {
    pub intents: Vec<PlaceIntent>,
    pub exec_net_bps: f64,
    pub exec_notional_usd: f64,
}

/// A book older than this is stale: the evaluator returns None and
/// clears the armed state (spec 4a).
pub const STALE_MS: i64 = 10_000;

/// Closing target sits halfway between midline (0.0) and the opposite band (1.0).
pub const CLOSE_BAND_RATIO: f64 = 0.5;

/// Unified flatness predicate shared by signal evaluation and engine execution:
/// sub-1-step dust (`|qty| < step`) cannot be closed by even a single step and
/// counts as flat.
pub(crate) fn is_flat_pos(qty: f64, step: f64) -> bool {
    crate::core::precision::is_order_flat(qty, step)
}



#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Dir {
    SellA,
    BuyA,
}


/// Exact reciprocal midline for the Buy-A (`bid_b / ask_a - 1`) leg:
/// if `mid_a / mid_b = 1 + m` (`midline_bps = m * 10_000`), then at zero spread
/// `mid_b / mid_a - 1 = -m / (1 + m)`, avoiding the `+m^2 / (1 + m) * 10_000`
/// AM-GM phantom edge bias of linear `-midline_bps`.
pub(crate) fn reciprocal_midline_bps(midline_bps: f64) -> f64 {
    let m = midline_bps / 10_000.0;
    let denom = 1.0 + m;
    if denom > 1e-9 && denom.is_finite() {
        (-m / denom) * 10_000.0
    } else {
        -midline_bps
    }
}

/// Both premiums in bps: (sell-A, buy-A). `None` on a side whose
/// top-of-book is missing.
pub fn premiums(a: &BookSnapshot, b: &BookSnapshot) -> (Option<f64>, Option<f64>) {
    let sell_a = match (a.best_bid(), b.best_ask()) {
        (Some(bid_a), Some(ask_b)) if ask_b > 0.0 => Some((bid_a / ask_b - 1.0) * 10_000.0),
        _ => None,
    };
    let buy_a = match (b.best_bid(), a.best_ask()) {
        (Some(bid_b), Some(ask_a)) if ask_a > 0.0 => Some((bid_b / ask_a - 1.0) * 10_000.0),
        _ => None,
    };
    (sell_a, buy_a)
}

/// Venues that only expose BBO quotes with a placeholder top-level quantity (`1.0`).
pub(crate) fn is_bbo_only_venue(exchange_id: &str) -> bool {
    crate::venues::is_bbo_only_book(exchange_id)
}

/// Walk both books level by level, accumulating `min(remaining)` while
/// the post-fee prices still clear the required band. Returns
/// `(total_qty, Some((worst_px_a, worst_px_b)))` where `worst_px_*` are
/// the marginal prices of the deepest consumed level pair (used to price
/// multi-level IOC orders so deeper levels remain reachable).
#[cfg(test)]
fn walk_depth(
    a: &BookSnapshot,
    b: &BookSnapshot,
    fee_a: f64,
    fee_b: f64,
    theta: f64,
    sell_a: bool,
) -> (f64, Option<(f64, f64)>) {
    walk_depth_with_bbo(a, b, fee_a, fee_b, theta, sell_a, (false, false))
}

/// Walk both books level by level; if exactly one leg is BBO-only (`arch`),
/// match against its top-of-book price without truncating quantity at the
/// placeholder size `1.0`.
fn walk_depth_with_bbo(
    a: &BookSnapshot,
    b: &BookSnapshot,
    fee_a: f64,
    fee_b: f64,
    theta: f64,
    sell_a: bool,
    bbo_only: (bool, bool),
) -> (f64, Option<(f64, f64)>) {
    let (bbo_only_a, bbo_only_b) = bbo_only;
    let (levels_a, levels_b) = if sell_a {
        (&a.bids, &b.asks)
    } else {
        (&a.asks, &b.bids)
    };
    let clears_band = |px_a: f64, px_b: f64| -> bool {
        if !(px_a > 0.0 && px_b > 0.0 && px_a.is_finite() && px_b.is_finite()) {
            return false;
        }
        let (net_a, gross_b) = if sell_a {
            (px_a * (1.0 - fee_a), px_b * (1.0 + fee_b) * (1.0 + theta))
        } else {
            (px_b * (1.0 - fee_b), px_a * (1.0 + fee_a) * (1.0 + theta))
        };
        net_a.is_finite() && gross_b.is_finite() && net_a >= gross_b
    };

    // Conservative BBO-only slippage buffer (2.0..=8.0 bps scaled by cumulative notional).
    let bbo_buf_frac = |cum_notional_usd: f64| -> f64 {
        let bps = (2.0 + 0.5 * (cum_notional_usd.max(0.0) / 10_000.0)).clamp(2.0, 8.0);
        bps / 10_000.0
    };
    if bbo_only_a && !bbo_only_b {
        let Some(&(px_a, _)) = levels_a.first() else {
            return (0.0, None);
        };
        if !(px_a > 0.0 && px_a.is_finite()) {
            return (0.0, None);
        }
        let mut accum = 0.0f64;
        let mut worst: Option<(f64, f64)> = None;
        for &(px_b, sz_b) in levels_b {
            if !sz_b.is_finite() || sz_b <= 0.0 {
                break;
            }
            let next_notional = (accum + sz_b) * px_a;
            let buf = bbo_buf_frac(next_notional);
            let eff_px_a = if sell_a { px_a * (1.0 - buf) } else { px_a * (1.0 + buf) };
            if !clears_band(eff_px_a, px_b) {
                break;
            }
            accum += sz_b;
            worst = Some((px_a, px_b));
        }
        return (accum, worst);
    }
    if !bbo_only_a && bbo_only_b {
        let Some(&(px_b, _)) = levels_b.first() else {
            return (0.0, None);
        };
        if !(px_b > 0.0 && px_b.is_finite()) {
            return (0.0, None);
        }
        let mut accum = 0.0f64;
        let mut worst: Option<(f64, f64)> = None;
        for &(px_a, sz_a) in levels_a {
            if !sz_a.is_finite() || sz_a <= 0.0 {
                break;
            }
            let next_notional = (accum + sz_a) * px_b;
            let buf = bbo_buf_frac(next_notional);
            let eff_px_b = if sell_a { px_b * (1.0 + buf) } else { px_b * (1.0 - buf) };
            if !clears_band(px_a, eff_px_b) {
                break;
            }
            accum += sz_a;
            worst = Some((px_a, px_b));
        }
        return (accum, worst);
    }
    if bbo_only_a && bbo_only_b {
        let (Some(&(px_a, sz_a)), Some(&(px_b, sz_b))) = (levels_a.first(), levels_b.first()) else {
            return (0.0, None);
        };
        if !(px_a > 0.0 && px_a.is_finite() && px_b > 0.0 && px_b.is_finite())
            || !(sz_a.is_finite() && sz_a > 0.0 && sz_b.is_finite() && sz_b > 0.0)
        {
            return (0.0, None);
        }
        let qty = sz_a.min(sz_b);
        let notional = qty * px_a.min(px_b);
        let buf = bbo_buf_frac(notional);
        let eff_px_a = if sell_a { px_a * (1.0 - buf) } else { px_a * (1.0 + buf) };
        let eff_px_b = if sell_a { px_b * (1.0 + buf) } else { px_b * (1.0 - buf) };
        if !clears_band(eff_px_a, eff_px_b) {
            return (0.0, None);
        }
        return (qty, Some((px_a, px_b)));
    }

    let mut i = 0usize;
    let mut j = 0usize;
    let mut rem_a = 0.0f64;
    let mut rem_b = 0.0f64;
    let mut accum = 0.0f64;
    let mut worst: Option<(f64, f64)> = None;
    loop {
        if rem_a <= 0.0 {
            let Some(l) = levels_a.get(i) else { break };
            if !l.1.is_finite() || l.1 <= 0.0 {
                break;
            }
            rem_a = l.1;
            i += 1;
        }
        if rem_b <= 0.0 {
            let Some(l) = levels_b.get(j) else { break };
            if !l.1.is_finite() || l.1 <= 0.0 {
                break;
            }
            rem_b = l.1;
            j += 1;
        }
        if !rem_a.is_finite() || rem_a <= 0.0 || !rem_b.is_finite() || rem_b <= 0.0 {
            break;
        }
        let (px_a, px_b) = (levels_a[i - 1].0, levels_b[j - 1].0);
        if !clears_band(px_a, px_b) {
            break;
        }
        let take = rem_a.min(rem_b);
        if take > 0.0 && take.is_finite() {
            accum += take;
            worst = Some((px_a, px_b));
        }
        rem_a -= take;
        rem_b -= take;
    }
    (accum, worst)
}

/// Align `qty` down to an exact multiple of `lcm(step_a, step_b)` in
/// `Decimal` (zero binary float drift such as `0.3 / 0.1 = 2.9999...`).
pub(crate) fn align_qty(qty: f64, step_a: f64, step_b: f64) -> f64 {
    align_qty_pair(qty, step_a, step_b)
}

/// Volume-weighted average execution price when sweeping `qty` across `levels`.
pub(crate) fn vwap_for_qty(levels: &[(f64, f64)], qty: f64) -> Option<f64> {
    if !(qty > 0.0 && qty.is_finite()) {
        return None;
    }
    let mut rem = qty;
    let mut notional = 0.0;
    let mut filled = 0.0;
    for &(px, sz) in levels {
        if rem <= 0.0 {
            break;
        }
        if !(px.is_finite() && px > 0.0 && sz.is_finite() && sz > 0.0) {
            break;
        }
        let take = rem.min(sz);
        if take > 0.0 && take.is_finite() {
            notional += take * px;
            filled += take;
            rem -= take;
        }
    }
    if filled > 0.0 && filled.is_finite() && notional.is_finite() {
        let vwap = notional / filled;
        if vwap.is_finite() && vwap > 0.0 {
            Some(vwap)
        } else {
            None
        }
    } else {
        None
    }
}

/// Single-pass sweep returning `(vwap, marginal_px)` for `qty` across `levels`.
pub(crate) fn sweep_vwap_and_marginal(
    levels: &[(f64, f64)],
    qty: f64,
) -> (Option<f64>, Option<f64>) {
    if !(qty > 0.0 && qty.is_finite()) {
        return (None, None);
    }
    let mut rem = qty;
    let mut notional = 0.0;
    let mut filled = 0.0;
    let mut last_px = None;
    for &(px, sz) in levels {
        if rem <= 1e-12 {
            break;
        }
        if !(px.is_finite() && px > 0.0 && sz.is_finite() && sz > 0.0) {
            break;
        }
        let take = rem.min(sz);
        if take > 0.0 && take.is_finite() {
            notional += take * px;
            filled += take;
            last_px = Some(px);
            rem -= take;
        }
    }
    let vwap = if filled > 0.0 && filled.is_finite() && notional.is_finite() {
        let v = notional / filled;
        (v.is_finite() && v > 0.0).then_some(v)
    } else {
        None
    };
    (vwap, last_px.filter(|&p| p.is_finite() && p > 0.0))
}

/// Deepest price level actually touched when sweeping `qty` across `levels`.
pub(crate) fn marginal_px_for_qty(levels: &[(f64, f64)], qty: f64) -> Option<f64> {
    sweep_vwap_and_marginal(levels, qty).1
}

/// Evaluate one spread instance. Returns the two leg intents
/// `[A, B]` when a signal fires, else `None`.
///
/// - (a) Either book stale → None, armed cleared.
/// - (b) Premium vs threshold (midline ± band + both fees).
/// - (c) The direction must persist `persist_sec` (armed state).
/// - (d) Position state machine: flat → any open; short A → only
///   buy-A (close), plus sell-A (add) while pairs < cap; long A →
///   only sell-A (close), plus buy-A (add) while pairs < cap. Pairs
///   are counted in notional: |net| * mid / (margin * leverage).
/// - (e) Quantity from the executable depth, capped by
///   `take_fraction` and the per-order notional (margin * leverage,
///   per leg), step-aligned, and above both legs' minimum notional.
/// - (f) Limit = the opposite side's top price × (1 ∓ protection).
///
/// Combined order-book snapshot and contract spec for one leg in signal evaluation.
#[derive(Clone, Copy, Debug)]
pub struct LegMarket<'a> {
    pub book: &'a BookSnapshot,
    pub spec: &'a MarketSpec,
}

pub fn evaluate(
    leg_a: LegMarket<'_>,
    leg_b: LegMarket<'_>,
    p: &SpreadParams,
    st: &mut SpreadState,
    net_qty: f64,
    now_ms: i64,
) -> Option<Vec<PlaceIntent>> {
    evaluate_detailed_with_bbo(leg_a, leg_b, p, st, net_qty, now_ms, (false, false)).map(|d| d.intents)
}

pub fn evaluate_with_bbo(
    leg_a: LegMarket<'_>,
    leg_b: LegMarket<'_>,
    p: &SpreadParams,
    st: &mut SpreadState,
    net_qty: f64,
    now_ms: i64,
    bbo_only: (bool, bool),
) -> Option<Vec<PlaceIntent>> {
    evaluate_detailed_with_bbo(leg_a, leg_b, p, st, net_qty, now_ms, bbo_only)
        .map(|d| d.intents)
}

/// Pure-`Decimal` minimum retained remainder quantity aligned up to `lcm` so
/// `aligned * px >= min` holds without `f64` rounding fallback.
fn min_rem_qty_decimal(min: Decimal, px: Decimal, lcm: Decimal) -> Decimal {
    if min <= Decimal::ZERO || px <= Decimal::ZERO || lcm <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let Some(need) = min.checked_div(px) else {
        return Decimal::MAX;
    };
    let mut aligned = align_up(need, lcm);
    if aligned.checked_mul(px).is_some_and(|n| n < min) {
        aligned = aligned.checked_add(lcm).unwrap_or(Decimal::MAX);
    }
    aligned
}

pub fn evaluate_detailed(
    leg_a: LegMarket<'_>,
    leg_b: LegMarket<'_>,
    p: &SpreadParams,
    st: &mut SpreadState,
    net_qty: f64,
    now_ms: i64,
) -> Option<EvaluateDetail> {
    evaluate_detailed_with_bbo(leg_a, leg_b, p, st, net_qty, now_ms, (false, false))
}

/// Static venue fast-cancel capability lookup for deterministic auto bounded slippage.
pub fn is_fast_cancel_venue(exchange_id: &str) -> bool {
    crate::venues::by_id(exchange_id)
        .map(|v| v.capabilities().fast_cancel)
        .unwrap_or(true)
}

/// Resolve per-leg IOC slippage protection (bps):
/// - Explicit `configured_bps > 0` is strictly obeyed symmetrically on both legs.
/// - `0` (auto bounded): tighter cap on fast legs `[2, 6]` bps, jitter-buffered cap on slow/300ms legs `[4, 12]` bps.
pub fn resolved_leg_slippage_bps(
    configured_bps: f64,
    net_edge_bps: f64,
    fast_cancel: (bool, bool),
) -> (f64, f64) {
    if configured_bps.is_finite() && configured_bps > 0.0 {
        return (configured_bps, configured_bps);
    }
    let edge = if net_edge_bps.is_finite() {
        net_edge_bps.max(0.0)
    } else {
        0.0
    };
    let cap = |fast: bool| -> f64 {
        if fast {
            (0.35 * edge).clamp(2.0, 6.0)
        } else {
            (0.65 * edge + 2.0).clamp(4.0, 12.0)
        }
    };
    (cap(fast_cancel.0), cap(fast_cancel.1))
}

#[derive(Clone, Copy, Debug)]
pub struct VenuePairCaps {
    pub bbo_only: (bool, bool),
    pub fast_cancel: (bool, bool),
}

pub fn evaluate_detailed_with_bbo(
    leg_a: LegMarket<'_>,
    leg_b: LegMarket<'_>,
    p: &SpreadParams,
    st: &mut SpreadState,
    net_qty: f64,
    now_ms: i64,
    bbo_only: (bool, bool),
) -> Option<EvaluateDetail> {
    evaluate_detailed_with_venue_caps(
        leg_a,
        leg_b,
        p,
        st,
        net_qty,
        now_ms,
        VenuePairCaps {
            bbo_only,
            fast_cancel: (true, true),
        },
    )
}

pub fn evaluate_detailed_with_venue_caps(
    leg_a: LegMarket<'_>,
    leg_b: LegMarket<'_>,
    p: &SpreadParams,
    st: &mut SpreadState,
    net_qty: f64,
    now_ms: i64,
    caps: VenuePairCaps,
) -> Option<EvaluateDetail> {
    let bbo_only = caps.bbo_only;
    let fast_cancel = caps.fast_cancel;
    let LegMarket { book: a, spec: spec_a } = leg_a;
    let LegMarket { book: b, spec: spec_b } = leg_b;
    if now_ms - a.last_update_ms > STALE_MS || now_ms - b.last_update_ms > STALE_MS {
        st.clear();
        return None;
    }
    if p.midline_unready {
        st.clear();
        return None;
    }
    let fees_bps = p.effective_fee_a() + p.effective_fee_b();
    let (prem_sell, prem_buy) = premiums(a, b);
    let mid_a = match (a.best_bid(), a.best_ask()) {
        (Some(bid), Some(ask)) => (bid + ask) / 2.0,
        (Some(bid), None) => bid,
        (None, Some(ask)) => ask,
        (None, None) => 0.0,
    };
    // Total position notional cap is strictly locked to `margin_per_leg_usd * min(lev_a, lev_b)`
    // (never multiplied by `pairs`), while single-order opening/adding notional is capped at
    // `max_pos_usd * order_slice_frac` (default 0.5).
    let max_pos_usd = p.spread_max_pos_usd();
    let pos_usd = if mid_a > 0.0 { net_qty.abs() * mid_a } else { 0.0 };
    let util = if max_pos_usd > 0.0 && mid_a > 0.0 {
        (pos_usd / max_pos_usd).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let slice_frac = p.effective_order_slice_frac();
    let inv_ramp = if util > p.inventory_floor_frac
        && p.inventory_floor_frac < 1.0
        && p.inventory_scale_bps > 0.0
    {
        p.inventory_scale_bps * ((util - p.inventory_floor_frac) / slice_frac)
    } else {
        0.0
    };
    // Inventory skew applies ONLY to the opening/adding direction;
    // closing direction always receives 0.0 inventory penalty.
    // Sub-1-step dust on leg A (`|net_qty| < spec_a.step_size`) cannot be closed
    // by even a single step on A and counts as flat (never uses `max(step_a, step_b)`
    // so asymmetric step pairs like 0.01 vs 1.0 are not falsely treated as flat).
    let flat_pos = is_flat_pos(net_qty, spec_a.step_size);
    let sell_is_closing = !flat_pos && net_qty > 0.0;
    let buy_is_closing = !flat_pos && net_qty < 0.0;
    let eff_upper = if sell_is_closing {
        p.upper_bps.max(0.0) * CLOSE_BAND_RATIO
    } else {
        p.upper_bps.max(0.0)
    };
    let eff_lower = if buy_is_closing {
        p.lower_bps.max(0.0) * CLOSE_BAND_RATIO
    } else {
        p.lower_bps.max(0.0)
    };
    let skew_sell_a = if sell_is_closing { 0.0 } else { inv_ramp };
    let skew_buy_a = if buy_is_closing { 0.0 } else { inv_ramp };
    let buy_midline = reciprocal_midline_bps(p.midline_bps);
    let sell_ok = prem_sell.is_some_and(|prem| prem > p.midline_bps + eff_upper + fees_bps + skew_sell_a);
    let buy_ok = prem_buy.is_some_and(|prem| prem > buy_midline + eff_lower + fees_bps + skew_buy_a);
    // (d) position state machine: when holding a position, ALWAYS evaluate the
    // closing direction first so a saturated adding direction can never shadow
    // a valid close signal.
    let can_add = !p.close_only && pos_usd + 1e-6 < max_pos_usd;
    let dir = if flat_pos {
        if !p.close_only {
            if sell_ok {
                Some(Dir::SellA)
            } else if buy_ok {
                Some(Dir::BuyA)
            } else {
                None
            }
        } else {
            None
        }
    } else if net_qty < 0.0 {
        if buy_ok {
            Some(Dir::BuyA)
        } else if sell_ok && can_add {
            Some(Dir::SellA)
        } else {
            None
        }
    } else if sell_ok {
        Some(Dir::SellA)
    } else if buy_ok && can_add {
        Some(Dir::BuyA)
    } else {
        None
    };
    let Some(dir) = dir else {
        st.clear();
        return None;
    };
    // (c) persistence gate: zero-allocation fast-path when `persist_sec <= 0`.
    let side = match dir {
        Dir::SellA => "sell_a",
        Dir::BuyA => "buy_a",
    };
    if p.persist_sec > 0.0 {
        if st.armed_side.as_deref() != Some(side) {
            st.armed_side = Some(side.to_string());
            st.armed_at_ms = Some(now_ms);
        }
        let armed_at = st.armed_at_ms.unwrap_or(now_ms);
        if now_ms - armed_at < (p.persist_sec * 1000.0) as i64 {
            return None;
        }
    } else if st.armed_side.is_some() || st.armed_at_ms.is_some() {
        st.clear();
    }
    // (e) quantity: executable depth must clear the full band + fees
    // (not just fees + protection), capped, step-aligned. Only clear
    // `st` once all sizing checks pass so temporary depth/min-notional
    // skips do not wipe the `persist_sec` arming timer.
    // N16b: include inventory skew in the multi-level depth threshold.
    let required_band = match dir {
        Dir::SellA => (p.midline_bps + eff_upper + skew_sell_a) / 10_000.0,
        Dir::BuyA => (buy_midline + eff_lower + skew_buy_a) / 10_000.0,
    };
    let fee_a = p.effective_fee_a() / 10_000.0;
    let fee_b = p.effective_fee_b() / 10_000.0;
    let (accum, worst) = walk_depth_with_bbo(
        a,
        b,
        fee_a,
        fee_b,
        required_band,
        dir == Dir::SellA,
        bbo_only,
    );
    let (worst_px_a, worst_px_b) = worst?;
    if accum <= 0.0 {
        return None;
    }
    // I-6: Price notional caps off the conservative upper bound of walked prices
    // (`max(worst_px, best_bid)` on bid-sweeping legs, `worst_px` on ask-sweeping
    // legs) so multi-level sweeps can never exceed `margin * leverage`.
    if !p.take_fraction.is_finite() || p.take_fraction <= 0.0 {
        return None;
    }
    let is_closing = !flat_pos
        && ((net_qty > 0.0 && dir == Dir::SellA) || (net_qty < 0.0 && dir == Dir::BuyA));
    let raw_qty = if is_closing {
        // Closing orders are never truncated by `cap_a`/`cap_b` (whose base qty
        // shrinks when price ticks up, slicing off an uncloseable dust tail),
        // and always clamp unconditionally to `net_qty.abs()` (fixing M7).
        (accum * p.take_fraction).min(net_qty.abs())
    } else {
        let slice_usd = p.spread_single_order_usd();
        let cap_px_a = if dir == Dir::SellA {
            worst_px_a.max(a.best_bid().unwrap_or(worst_px_a))
        } else {
            worst_px_a
        };
        let cap_px_b = if dir == Dir::BuyA {
            worst_px_b.max(b.best_bid().unwrap_or(worst_px_b))
        } else {
            worst_px_b
        };
        let cap_a = slice_usd / cap_px_a;
        let cap_b = slice_usd / cap_px_b;
        let mut q = (accum * p.take_fraction).min(cap_a).min(cap_b);
        if max_pos_usd > 0.0 {
            // Never overshoot `margin * eff_lev` on opening/adding orders.
            let rem_a = (max_pos_usd - net_qty.abs() * cap_px_a).max(0.0) / cap_px_a;
            let rem_b = (max_pos_usd - net_qty.abs() * cap_px_b).max(0.0) / cap_px_b;
            q = q.min(rem_a).min(rem_b);
        }
        q
    };
    let mut qty = align_qty(raw_qty, spec_a.step_size, spec_b.step_size);
    let mut is_asymmetric_full_close = false;
    if qty <= 0.0 {
        if is_closing && raw_qty >= net_qty.abs() - 1e-12 {
            let solo_a = align_down(to_decimal(net_qty.abs()), to_decimal(spec_a.step_size))
                .to_f64()
                .unwrap_or(0.0);
            if solo_a > 0.0 {
                qty = solo_a;
                is_asymmetric_full_close = true;
            } else {
                return None;
            }
        } else {
            return None;
        }
    }
    let full_close_qty = if is_closing {
        if is_asymmetric_full_close {
            qty
        } else {
            align_qty(net_qty.abs(), spec_a.step_size, spec_b.step_size)
        }
    } else {
        0.0
    };
    let mut is_full_close = is_asymmetric_full_close
        || (is_closing && full_close_qty > 0.0 && (full_close_qty - qty).abs() < 1e-12);
    if is_closing && !is_full_close && full_close_qty > qty {
        // Prevent a depth-limited partial close from leaving an uncloseable
        // dust tail below either leg's `min_notional`. Use `align_up` to
        // `lcm(step_a, step_b)` so the retained remainder is guaranteed >= min.
        let rem_qty = full_close_qty - qty;
        let rem_too_small_a = spec_a
            .min_notional
            .is_some_and(|min| rem_qty * worst_px_a < min);
        let rem_too_small_b = spec_b
            .min_notional
            .is_some_and(|min| rem_qty * worst_px_b < min);
        if rem_too_small_a || rem_too_small_b {
            let lcm = lcm_decimal(to_decimal(spec_a.step_size), to_decimal(spec_b.step_size))?;
            let min_rem_for = |min_opt: Option<f64>, px: f64| -> Decimal {
                match min_opt {
                    Some(min) if min > 0.0 && px > 0.0 => {
                        min_rem_qty_decimal(to_decimal(min), to_decimal(px), lcm)
                    }
                    _ => Decimal::ZERO,
                }
            };
            let min_rem = min_rem_for(spec_a.min_notional, worst_px_a)
                .max(min_rem_for(spec_b.min_notional, worst_px_b));
            let full_dec = to_decimal(full_close_qty);
            let adj_dec = align_down((full_dec - min_rem).max(Decimal::ZERO), lcm);
            let adj_qty = adj_dec.to_f64().unwrap_or(0.0);
            if adj_qty <= 0.0 {
                return None;
            }
            qty = adj_qty;
            is_full_close = (full_close_qty - qty).abs() < 1e-12;
        }
    }
    let (levels_a, levels_b) = match dir {
        Dir::SellA => (&a.bids, &b.asks),
        Dir::BuyA => (&a.asks, &b.bids),
    };
    // Compute exact post-slippage limit prices BEFORE min-notional checks so
    // `signal::evaluate_detailed` and `execution::place_order` agree 100% on
    // whether an opening/adding leg passes `min_notional` (prevents single-leg naked fills).
    let raw_edge_bps = match dir {
        Dir::SellA => prem_sell
            .map(|prem| (prem - (p.midline_bps + eff_upper + fees_bps + skew_sell_a)).max(0.0))
            .unwrap_or(0.0),
        Dir::BuyA => prem_buy
            .map(|prem| (prem - (buy_midline + eff_lower + fees_bps + skew_buy_a)).max(0.0))
            .unwrap_or(0.0),
    };
    let (slip_a_bps, slip_b_bps) =
        resolved_leg_slippage_bps(p.effective_leg_slippage_bps(), raw_edge_bps, fast_cancel);
    let prot_a = slip_a_bps / 10_000.0;
    let prot_b = slip_b_bps / 10_000.0;
    let (vwap_a_opt, marg_a_opt) = sweep_vwap_and_marginal(levels_a, qty);
    let (vwap_b_opt, marg_b_opt) = sweep_vwap_and_marginal(levels_b, qty);
    let lim_base_a = marg_a_opt.unwrap_or(worst_px_a);
    let lim_base_b = marg_b_opt.unwrap_or(worst_px_b);
    let (raw_lim_a, raw_lim_b, buy_a, buy_b) = match dir {
        Dir::SellA => (
            lim_base_a * (1.0 - prot_a),
            lim_base_b * (1.0 + prot_b),
            false,
            true,
        ),
        Dir::BuyA => (
            lim_base_a * (1.0 + prot_a),
            lim_base_b * (1.0 - prot_b),
            true,
            false,
        ),
    };
    if !is_full_close {
        let min_a = spec_a.min_notional.filter(|&m| m > 0.0);
        let min_b = spec_b.min_notional.filter(|&m| m > 0.0);
        // Conservative f64 lower-bound fast-path avoids Decimal alignment when well above min_notional.
        let need_dec_a = min_a.is_some_and(|min| {
            raw_lim_a.min(lim_base_a) - spec_a.tick_size.max(0.0) <= min / qty * 1.001
        });
        let need_dec_b = min_b.is_some_and(|min| {
            raw_lim_b.min(lim_base_b) - spec_b.tick_size.max(0.0) <= min / qty * 1.001
        });
        if need_dec_a || need_dec_b {
            let aligned_lim = |raw: f64, tick: f64, is_buy: bool| -> Decimal {
                let d = to_decimal(raw);
                let t = to_decimal(tick);
                if t > Decimal::ZERO {
                    crate::core::precision::align_price_for_taker(d, t, is_buy)
                } else {
                    d
                }
            };
            let qty_dec = to_decimal(qty);
            if need_dec_a {
                if let Some(min) = min_a {
                    let eff_px_a = aligned_lim(raw_lim_a, spec_a.tick_size, buy_a)
                        .min(to_decimal(lim_base_a));
                    if eff_px_a * qty_dec < to_decimal(min) {
                        return None;
                    }
                }
            }
            if need_dec_b {
                if let Some(min) = min_b {
                    let eff_px_b = aligned_lim(raw_lim_b, spec_b.tick_size, buy_b)
                        .min(to_decimal(lim_base_b));
                    if eff_px_b * qty_dec < to_decimal(min) {
                        return None;
                    }
                }
            }
        }
    }
    let vwap_a = vwap_a_opt.unwrap_or(worst_px_a);
    let vwap_b = vwap_b_opt.unwrap_or(worst_px_b);
    let exec_net_bps = match dir {
        Dir::SellA if vwap_b > 0.0 => {
            ((vwap_a * (1.0 - fee_a)) / (vwap_b * (1.0 + fee_b)) - 1.0) * 10_000.0 - p.midline_bps
        }
        Dir::BuyA if vwap_a > 0.0 => {
            ((vwap_b * (1.0 - fee_b)) / (vwap_a * (1.0 + fee_a)) - 1.0) * 10_000.0 - buy_midline
        }
        _ => 0.0,
    };
    st.clear();
    let (intent_a, intent_b) = match dir {
        Dir::SellA => (
            PlaceIntent {
                side: "sell".to_string(),
                order_type: "ioc".to_string(),
                quantity: qty,
                price: raw_lim_a,
            },
            PlaceIntent {
                side: "buy".to_string(),
                order_type: "ioc".to_string(),
                quantity: qty,
                price: raw_lim_b,
            },
        ),
        Dir::BuyA => (
            PlaceIntent {
                side: "buy".to_string(),
                order_type: "ioc".to_string(),
                quantity: qty,
                price: raw_lim_a,
            },
            PlaceIntent {
                side: "sell".to_string(),
                order_type: "ioc".to_string(),
                quantity: qty,
                price: raw_lim_b,
            },
        ),
    };
    Some(EvaluateDetail {
        intents: vec![intent_a, intent_b],
        exec_net_bps,
        exec_notional_usd: qty * vwap_a,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::strategy::testkit;

    fn book(bids: &[(f64, f64)], asks: &[(f64, f64)], ts: i64) -> BookSnapshot {
        BookSnapshot {
            bids: bids.to_vec(),
            asks: asks.to_vec(),
            last_update_ms: ts,
        }
    }

    fn spec(step: f64, min_notional: Option<f64>) -> MarketSpec {
        MarketSpec {
            tick_size: 0.5,
            step_size: step,
            min_notional,
        }
    }

    /// A wide spread: A bid 91000 / B ask 90000 → sell-A premium
    /// 111.1 bps, buy-A premium deeply negative.
    fn wide_books(ts: i64) -> (BookSnapshot, BookSnapshot) {
        (
            book(&[(91000.0, 1.0)], &[(91010.0, 1.0)], ts),
            book(&[(89990.0, 1.0)], &[(90000.0, 1.0)], ts),
        )
    }

    fn params() -> SpreadParams {
        testkit::params()
    }


    #[test]
    fn close_only_never_opens_when_flat_or_sub_step_dust() {
        let (a, b) = wide_books(1000);
        let mut p = params();
        p.close_only = true;
        let sp = spec(0.01, Some(10.0));
        let mut st = SpreadState::default();
        // Sub-1-step dust (`net_qty = 0.007 < step = 0.01`) is treated as flat_pos
        // and must NEVER open a new position when `close_only == true`.
        assert!(evaluate(LegMarket { book: &a, spec: &sp }, LegMarket { book: &b, spec: &sp }, &p, &mut st, 0.007, 1000).is_none());
        assert!(evaluate(LegMarket { book: &a, spec: &sp }, LegMarket { book: &b, spec: &sp }, &p, &mut st, -0.007, 1000).is_none());
        assert!(evaluate(LegMarket { book: &a, spec: &sp }, LegMarket { book: &b, spec: &sp }, &p, &mut st, 0.0, 1000).is_none());
        // Control: disabling `close_only` fires on the exact same inputs.
        p.close_only = false;
        assert!(evaluate(LegMarket { book: &a, spec: &sp }, LegMarket { book: &b, spec: &sp }, &p, &mut st, 0.007, 1000).is_some());
    }

    #[test]
    fn fires_above_threshold_flat_book() {
        let (a, b) = wide_books(1000);
        let mut st = SpreadState::default();
        let intents = evaluate(LegMarket { book: &a, spec: &spec(0.001, Some(10.0)) }, LegMarket { book: &b, spec: &spec(0.001, Some(10.0)) }, &params(), &mut st, 0.0, 1000)
        .expect("signal fires");
        assert_eq!(intents.len(), 2);
        // A sells at its bid less 2 bps protection; B buys at its ask
        // plus 2 bps. Same quantity on both legs.
        assert_eq!(intents[0].side, "sell");
        assert_eq!(intents[1].side, "buy");
        assert!((intents[0].price - 91000.0 * 0.9998).abs() < 1e-9);
        assert!((intents[1].price - 90000.0 * 1.0002).abs() < 1e-9);
        assert_eq!(intents[0].quantity, intents[1].quantity);
        // Depth 1.0, take 1.0, per-order cap min(5000/91000,
        // 5000/90000) = 0.0549…, step-aligned to 0.054.
        assert!((intents[0].quantity - 0.054).abs() < 1e-12);
        // Firing clears the armed state.
        assert!(st.armed_side.is_none());
    }

    #[test]
    fn inside_threshold_does_not_fire() {
        let (a, b) = wide_books(1000);
        let mut p = params();
        // Threshold 111.2 bps > the 111.1 bps premium.
        p.upper_bps = 111.2;
        let mut st = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &p, &mut st, 0.0, 1000)
        .is_none());
        // Exactly at the threshold does not fire either.
        let prem = (91000.0f64 / 90000.0 - 1.0) * 10_000.0;
        p.upper_bps = prem;
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &p, &mut st, 0.0, 1000)
        .is_none());
    }

    #[test]
    fn persistence_gate_holds_until_persist_sec() {
        let (a, b) = wide_books(1000);
        let mut p = params();
        p.persist_sec = 5.0;
        let mut st = SpreadState::default();
        // First sight arms but does not fire.
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &p, &mut st, 0.0, 1000)
        .is_none());
        assert_eq!(st.armed_side.as_deref(), Some("sell_a"));
        // 4.9s later: still held.
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &p, &mut st, 0.0, 5900)
        .is_none());
        // 5s: fires.
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &p, &mut st, 0.0, 6000)
        .is_some());
    }

    #[test]
    fn direction_change_rearms() {
        // Sell-A premium first, then the mirror: A cheap vs B.
        let (a, b) = wide_books(1000);
        let mut p = params();
        p.persist_sec = 5.0;
        let mut st = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &p, &mut st, 0.0, 1000)
        .is_none());
        assert_eq!(st.armed_side.as_deref(), Some("sell_a"));
        // Mirror books: A ask 90000 / B bid 91000 → buy-A premium 111 bps.
        let a2 = book(&[(89990.0, 1.0)], &[(90000.0, 1.0)], 2000);
        let b2 = book(&[(91000.0, 1.0)], &[(91010.0, 1.0)], 2000);
        assert!(evaluate(LegMarket { book: &a2, spec: &spec(0.001, None) }, LegMarket { book: &b2, spec: &spec(0.001, None) }, &p, &mut st, 0.0, 2000)
        .is_none());
        assert_eq!(st.armed_side.as_deref(), Some("buy_a"));
        assert_eq!(st.armed_at_ms, Some(2000));
    }

    #[test]
    fn stale_book_returns_none_and_clears_armed() {
        let (a, b) = wide_books(1000);
        let mut p = params();
        p.persist_sec = 5.0;
        let mut st = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &p, &mut st, 0.0, 1000)
        .is_none());
        assert!(st.armed_side.is_some());
        // B's book is STALE_MS + 1ms old: stale.
        let b_old = book(&[(89990.0, 1.0)], &[(90000.0, 1.0)], 1000);
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b_old, spec: &spec(0.001, None) }, &p, &mut st, 0.0, 1000 + STALE_MS + 1)
        .is_none());
        assert!(st.armed_side.is_none());
    }

    #[test]
    fn depth_walk_takes_only_executable_levels() {
        // A bids: 91000 x 0.02 (clears), then 90500 x 1.0 (post-fee
        // 90500 < 90000*1.0002 = 90018? No: 90500 > 90018, clears
        // too — use 89900 for the second level so it fails).
        let a = book(&[(91000.0, 0.02), (89900.0, 1.0)], &[(91010.0, 1.0)], 1000);
        let b = book(&[(89990.0, 1.0)], &[(90000.0, 0.5)], 1000);
        let mut p = params();
        p.take_fraction = 1.0;
        p.margin_per_leg_usd = 100_000.0;
        let mut st = SpreadState::default();
        let intents = evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &p, &mut st, 0.0, 1000)
        .expect("signal fires");
        // Only the first level pair clears: min(0.02, 0.5) = 0.02.
        assert!((intents[0].quantity - 0.02).abs() < 1e-12);
    }

    #[test]
    fn aligned_to_zero_or_below_min_notional_returns_none() {
        let (a, b) = wide_books(1000);
        // Step 1.0: the 0.055 qty aligns to 0.
        let mut st = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a, spec: &spec(1.0, None) }, LegMarket { book: &b, spec: &spec(1.0, None) }, &params(), &mut st, 0.0, 1000)
        .is_none());
        // Notional 0.055 * 90000 ≈ 4950 < 5000 min on leg B.
        let mut st = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, Some(10.0)) }, LegMarket { book: &b, spec: &spec(0.001, Some(5000.0)) }, &params(), &mut st, 0.0, 1000)
        .is_none());
    }

    #[test]
    fn position_state_machine() {
        let (a, b) = wide_books(1000);
        let mut st = SpreadState::default();
        // Flat: sell-A signal fires.
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &params(), &mut st, 0.0, 1000)
        .is_some());
        // Short A (-0.1): only the buy-A direction may fire; the
        // sell-A signal is ignored.
        let mut st = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &params(), &mut st, -0.1, 1000)
        .is_none());
        // Long A (+0.1): the sell-A signal fires (close direction).
        let mut st = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &params(), &mut st, 0.1, 1000)
        .is_some());
        // A dust position below one step counts as flat.
        let mut st = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &params(), &mut st, 0.0005, 1000)
        .is_some());
        // Mirror: short A + buy-A signal fires.
        let a2 = book(&[(89990.0, 1.0)], &[(90000.0, 1.0)], 1000);
        let b2 = book(&[(91000.0, 1.0)], &[(91010.0, 1.0)], 1000);
        let mut st = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a2, spec: &spec(0.001, None) }, LegMarket { book: &b2, spec: &spec(0.001, None) }, &params(), &mut st, -0.1, 1000)
        .is_some());
        // Long A + buy-A signal is ignored (would add).
        let mut st = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a2, spec: &spec(0.001, None) }, LegMarket { book: &b2, spec: &spec(0.001, None) }, &params(), &mut st, 0.1, 1000)
        .is_none());
    }

    #[test]
    fn fees_raise_the_threshold() {
        let (a, b) = wide_books(1000);
        let mut p = params();
        // 111.1 bps premium vs threshold 10 + 200 fees = 210: no fire.
        p.fee_bps_a = 100.0;
        p.fee_bps_b = 100.0;
        let mut st = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &p, &mut st, 0.0, 1000)
        .is_none());
    }

    #[test]
    fn align_qty_needs_a_multiple_of_both_steps() {
        assert!((align_qty(0.0555, 0.001, 0.001) - 0.055).abs() < 1e-12);
        // The fine step does not loosen the coarse one: 0.0555 is a
        // multiple of 0.0001 but not of 0.001, so the result is 0.055.
        assert!((align_qty(0.0555, 0.001, 0.0001) - 0.055).abs() < 1e-12);
        assert_eq!(align_qty(0.0005, 0.001, 0.001), 0.0);
        // 0.002 / 0.005 steps: 0.015 is not a multiple of 0.002,
        // the walk steps down to 0.01.
        assert!((align_qty(0.015, 0.002, 0.005) - 0.01).abs() < 1e-12);
        // Decimal exactness: 0.3 / 0.1 must stay 0.3 (not float-drifted 0.2).
        assert!((align_qty(0.3, 0.1, 0.1) - 0.3).abs() < 1e-12);
        // LCM(0.02, 0.03) = 0.06 -> 0.5 aligns down to 0.48.
        assert!((align_qty(0.5, 0.02, 0.03) - 0.48).abs() < 1e-12);
    }

    #[test]
    fn multi_level_depth_prices_off_deepest_walked_level() {
        let a = book(&[(91000.0, 0.01), (90950.0, 0.05)], &[(91010.0, 1.0)], 1000);
        let b = book(&[(89990.0, 1.0)], &[(90000.0, 0.1)], 1000);
        let mut p = params();
        p.margin_per_leg_usd = 100_000.0;
        let mut st = SpreadState::default();
        let intents = evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &p, &mut st, 0.0, 1000)
        .expect("fires across both levels");
        assert!((intents[0].quantity - 0.06).abs() < 1e-12);
        // Sell limit must price off deepest walked level (90950), not L1 (91000).
        assert!(
            (intents[0].price - 90950.0 * 0.9998).abs() < 1e-9,
            "got {}",
            intents[0].price
        );
    }

    #[test]
    fn inventory_skew_ramps_adding_direction_only_never_closing() {
        // Sell-A premium is ~25 bps: A bid 10025 / B ask 10000 -> 25 bps.
        let a = book(&[(10025.0, 2.0)], &[(10030.0, 2.0)], 1000);
        let b = book(&[(9995.0, 2.0)], &[(10000.0, 2.0)], 1000);
        let mut p = params();
        p.margin_per_leg_usd = 10000.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;
        p.order_slice_frac = 0.5; // max_pos = $10,000, single slice = $5,000
        p.upper_bps = 20.0;
        p.inventory_scale_bps = 20.0;
        p.inventory_floor_frac = 0.5;
        // Already short A by 0.75 ($7,520 => u = 0.752 > 0.5 => ramp ~ 10.08 bps).
        // Adding short A needs > 20 + 10.08 = 30.08 bps -> 25 bps must NOT fire.
        let mut st = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &p, &mut st, -0.75, 1000).is_none());
        // Holding long A (+0.75): SellA is CLOSING -> 0 inventory skew -> 25 > 20 FIRES!
        let mut st2 = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &p, &mut st2, 0.75, 1000).is_some());
    }

    #[test]
    fn leg_slippage_bps_controls_ioc_protection_and_auto_bounds_on_zero() {
        // Explicit user override (> 0) is strictly obeyed symmetrically.
        assert_eq!(resolved_leg_slippage_bps(13.0, 50.0, (true, false)), (13.0, 13.0));
        // Auto bounded (0): fast leg clamped [2, 6], slow/300ms leg clamped [4, 12].
        assert_eq!(resolved_leg_slippage_bps(0.0, 0.0, (true, false)), (2.0, 4.0));
        assert_eq!(resolved_leg_slippage_bps(0.0, 100.0, (true, false)), (6.0, 12.0));

        let (a, b) = wide_books(1000);
        let mut p = params();
        p.leg_slippage_bps = 0.0; // auto bounded: fast/fast caps at 6 bps on wide 111bps edge
        let mut st_open = SpreadState::default();
        let open_intents = evaluate_detailed_with_venue_caps(
            LegMarket { book: &a, spec: &spec(0.001, None) },
            LegMarket { book: &b, spec: &spec(0.001, None) },
            &p,
            &mut st_open,
            0.0,
            1000,
            VenuePairCaps {
                bbo_only: (false, false),
                fast_cancel: (true, false),
            },
        )
        .expect("opening fires")
        .intents;
        assert_eq!(open_intents[0].order_type, "ioc");
        assert_eq!(open_intents[1].order_type, "ioc");
        assert!((open_intents[0].price - 91000.0 * (1.0 - 6.0 / 10_000.0)).abs() < 1e-9);
        assert!((open_intents[1].price - 90000.0 * (1.0 + 12.0 / 10_000.0)).abs() < 1e-9);
    }

    #[test]
    fn is_flat_pos_treats_sub_step_dust_as_flat() {
        assert!(is_flat_pos(0.0, 0.01));
        assert!(is_flat_pos(0.0099, 0.01));
        assert!(is_flat_pos(-0.0099, 0.01));
        assert!(!is_flat_pos(0.01, 0.01));
        assert!(!is_flat_pos(-0.01, 0.01));
        assert!(is_flat_pos(1e-13, 0.0));
        assert!(!is_flat_pos(1e-6, 0.0));
    }

    #[test]
    fn opening_and_closing_honor_full_configured_slippage_without_truncation() {
        // SellA net edge = 11.5 bps, configured leg_slippage_bps = 8.0 -> must NOT be truncated to 4.0 bps!
        let a = book(&[(100.115, 5.0)], &[(100.125, 5.0)], 1000);
        let b = book(&[(99.99, 5.0)], &[(100.00, 5.0)], 1000);
        let mut p = params();
        p.upper_bps = 9.0;
        p.fee_bps_a = 0.0;
        p.fee_bps_b = 0.0;
        p.leg_slippage_bps = 8.0;
        p.margin_per_leg_usd = 500.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;

        let sp = MarketSpec { tick_size: 0.001, step_size: 0.01, min_notional: None };
        let mut st = SpreadState::default();
        let d = evaluate_detailed(LegMarket { book: &a, spec: &sp }, LegMarket { book: &b, spec: &sp }, &p, &mut st, 0.0, 1000).expect("fires");
        let slip_a_bps = (1.0 - d.intents[0].price / 100.115) * 10_000.0;
        let slip_b_bps = (d.intents[1].price / 100.00 - 1.0) * 10_000.0;
        assert!((slip_a_bps - 8.0).abs() < 1e-4, "expected full 8.0 bps on leg A, got {slip_a_bps}");
        assert!((slip_b_bps - 8.0).abs() < 1e-4, "expected full 8.0 bps on leg B, got {slip_b_bps}");
    }

    #[test]
    fn closing_triggers_cleanly_on_reversion_band_without_time_decay_guard() {
        // Holding Long A / Short B (+1.0), closing via SellA directly on the reversion band.
        let a = book(&[(100.00, 5.0)], &[(100.02, 5.0)], 1000);
        let b = book(&[(100.03, 5.0)], &[(100.05, 5.0)], 1000);
        let mut p = params();
        p.midline_bps = -10.0;
        p.upper_bps = 1.0;
        p.fee_bps_a = 0.0;
        p.fee_bps_b = 0.0;
        p.margin_per_leg_usd = 500.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;

        let mut st = SpreadState::default();
        assert!(evaluate(LegMarket { book: &a, spec: &spec(0.01, None) }, LegMarket { book: &b, spec: &spec(0.01, None) }, &p, &mut st, 1.0, 1000).is_some());
    }

    #[test]
    fn closing_order_quantity_is_capped_to_remaining_position() {
        // Short A (-0.3413), BuyA signal fires with per-order cap >> 0.3413:
        // closing order must be capped to 0.3413 instead of oversizing to 1.0+.
        let a = book(&[(96.40, 10.0)], &[(96.45, 10.0)], 1000);
        let b = book(&[(96.60, 10.0)], &[(96.65, 10.0)], 1000);
        let mut p = params();
        p.margin_per_leg_usd = 100.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;
        p.take_fraction = 1.0;
        let mut st = SpreadState::default();
        let intents = evaluate(LegMarket { book: &a, spec: &spec(0.0001, None) }, LegMarket { book: &b, spec: &spec(0.0001, None) }, &p, &mut st, -0.3413, 1000)
        .expect("closing buy-A fires");
        assert_eq!(intents[0].side, "buy");
        assert!((intents[0].quantity - 0.3413).abs() < 1e-9);
        assert!((intents[1].quantity - 0.3413).abs() < 1e-9);
    }

    #[test]
    fn evaluate_detailed_computes_vwap_net_bps_across_multiple_levels() {
        let mut p = testkit::params();
        p.midline_bps = 0.0;
        p.upper_bps = 5.0;
        p.lower_bps = 5.0;
        p.fee_bps_a = 1.0;
        p.fee_bps_b = 1.0;
        p.persist_sec = 0.0;
        p.take_fraction = 1.0;
        p.margin_per_leg_usd = 10_000.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;
        // Leg A has 1.0 @ 100.20 (20 bps) and 1.0 @ 100.10 (10 bps); VWAP = 100.15 (15 bps)
        // Minus 2 bps fees => ~13 bps net edge.
        let a = book(&[(100.20, 1.0), (100.10, 1.0)], &[(100.25, 2.0)], 1000);
        let b = book(&[(99.95, 2.0)], &[(100.00, 2.0)], 1000);
        let spec = MarketSpec {
            tick_size: 0.01,
            step_size: 0.1,
            min_notional: Some(10.0),
        };
        let mut st = SpreadState::default();
        let detail = evaluate_detailed(LegMarket { book: &a, spec: &spec }, LegMarket { book: &b, spec: &spec }, &p, &mut st, 0.0, 1000)
            .expect("should produce executable detail");
        assert!((detail.intents[0].quantity - 2.0).abs() < 1e-6);
        assert!(
            detail.exec_net_bps > 12.0 && detail.exec_net_bps < 14.0,
            "VWAP net bps should be ~13, got {}",
            detail.exec_net_bps
        );
    }

    #[test]
    fn order_slice_frac_caps_single_order_and_ramps_from_zero_floor() {
        // Total cap = $100 * 10 = $1,000; order_slice_frac = 0.3 -> single order <= $300.
        // inventory_floor_frac = 0.0, inventory_scale_bps = 3.0 -> +3 bps per slice (+3 at 30%, +6 at 60%).
        let mut p = params();
        p.margin_per_leg_usd = 100.0;
        p.leverage_a = 10.0;
        p.leverage_b = 10.0;
        p.order_slice_frac = 0.3;
        p.upper_bps = 10.0;
        p.lower_bps = 10.0;
        p.fee_bps_a = 0.0;
        p.fee_bps_b = 0.0;
        p.inventory_scale_bps = 3.0;
        p.inventory_floor_frac = 0.0;
        p.take_fraction = 1.0;

        // Slice 1 from flat: +12 bps (> 10 bps) -> opens <= $300.
        let a1 = book(&[(100.12, 20.0)], &[(100.14, 20.0)], 1000);
        let b1 = book(&[(99.98, 20.0)], &[(100.00, 20.0)], 1000);
        let mut st1 = SpreadState::default();
        let intents1 = evaluate(LegMarket { book: &a1, spec: &spec(0.01, None) }, LegMarket { book: &b1, spec: &spec(0.01, None) }, &p, &mut st1, 0.0, 1000)
            .expect("slice 1 fires");
        assert!(
            intents1[0].quantity * 100.12 <= 300.0 + 1e-6,
            "slice 1 must be capped at $300, got {}",
            intents1[0].quantity * 100.12
        );

        // Slice 2 at 30% short (-3.0 @ 100 = $300): needs > 10 + 3 = 13 bps.
        // +12 bps must NOT fire.
        let mut st2 = SpreadState::default();
        assert!(
            evaluate(LegMarket { book: &a1, spec: &spec(0.01, None) }, LegMarket { book: &b1, spec: &spec(0.01, None) }, &p, &mut st2, -3.0, 1000)
                .is_none()
        );
        // +14 bps (> 13 bps) MUST fire.
        let a2 = book(&[(100.14, 20.0)], &[(100.16, 20.0)], 2000);
        let b2 = book(&[(99.98, 20.0)], &[(100.00, 20.0)], 2000);
        let mut st3 = SpreadState::default();
        let intents2 = evaluate(LegMarket { book: &a2, spec: &spec(0.01, None) }, LegMarket { book: &b2, spec: &spec(0.01, None) }, &p, &mut st3, -3.0, 2000)
            .expect("slice 2 fires at +14 bps");
        assert!(intents2[0].quantity * 100.14 <= 300.0 + 1e-4);

        // Slice 3 at 60% short (-6.0 @ 100 = $600): needs > 10 + 6 = 16 bps -> +14 bps blocked, +17 bps fires.
        let mut st4 = SpreadState::default();
        assert!(
            evaluate(LegMarket { book: &a2, spec: &spec(0.01, None) }, LegMarket { book: &b2, spec: &spec(0.01, None) }, &p, &mut st4, -6.0, 2000)
                .is_none()
        );
        let a3 = book(&[(100.17, 20.0)], &[(100.19, 20.0)], 3000);
        let mut st5 = SpreadState::default();
        assert!(
            evaluate(LegMarket { book: &a3, spec: &spec(0.01, None) }, LegMarket { book: &b2, spec: &spec(0.01, None) }, &p, &mut st5, -6.0, 3000)
                .is_some()
        );
    }


    #[test]
    fn closing_short_a_triggers_at_half_lower_band_and_walks_depth_at_half_band() {
        // Short A / Long B (-1.0): midline = 0, upper = 20, lower = 20, fees = 1 + 1 = 2 bps.
        // Closing BuyA target: prem_buy > 0.5 * 20 - 0 + 2 = 12 bps.
        let mut p = params();
        p.midline_bps = 0.0;
        p.upper_bps = 20.0;
        p.lower_bps = 20.0;
        p.fee_bps_a = 1.0;
        p.fee_bps_b = 1.0;
        p.take_fraction = 1.0;
        p.margin_per_leg_usd = 10_000.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;
        let sp = spec(0.01, None);

        // 1. At midline (prem_buy = 0 bps): must NOT close.
        let a_mid = book(&[(99.99, 5.0)], &[(100.00, 5.0)], 1000);
        let b_mid = book(&[(100.00, 5.0)], &[(100.01, 5.0)], 1000);
        let mut st = SpreadState::default();
        assert!(evaluate_detailed(LegMarket { book: &a_mid, spec: &sp }, LegMarket { book: &b_mid, spec: &sp }, &p, &mut st, -1.0, 1000).is_none());

        // 2. Past midline but below 0.5 * lower + fees (prem_buy = 10 bps < 12 bps): must NOT close.
        let a_sub = book(&[(99.99, 5.0)], &[(100.00, 5.0)], 1000);
        let b_sub = book(&[(100.10, 5.0)], &[(100.11, 5.0)], 1000);
        let mut st = SpreadState::default();
        assert!(evaluate_detailed(LegMarket { book: &a_sub, spec: &sp }, LegMarket { book: &b_sub, spec: &sp }, &p, &mut st, -1.0, 1000).is_none());

        // 3. Past 12 bps: L1 = 18 bps (0.4), L2 = 14 bps (0.4, clears 12 bps half-band but < 22 bps full-band),
        //    L3 = 5 bps (1.0, does not clear 12 bps). walk_depth must accumulate 0.8 (L1 + L2 only).
        let a_ok = book(&[(99.99, 5.0)], &[(100.00, 5.0)], 1000);
        let b_ok = book(
            &[(100.18, 0.4), (100.14, 0.4), (100.05, 1.0)],
            &[(100.20, 5.0)],
            1000,
        );
        let mut st = SpreadState::default();
        let d = evaluate_detailed(LegMarket { book: &a_ok, spec: &sp }, LegMarket { book: &b_ok, spec: &sp }, &p, &mut st, -1.0, 1000)
            .expect("closes past 50% lower band");
        assert_eq!(d.intents[0].side, "buy");
        assert_eq!(d.intents[1].side, "sell");
        assert!(
            (d.intents[0].quantity - 0.8).abs() < 1e-9,
            "walk_depth must use 0.5 * lower_bps (expected 0.8, got {})",
            d.intents[0].quantity
        );
    }

    #[test]
    fn closing_long_a_triggers_at_half_upper_band() {
        // Mirror: Long A / Short B (+1.0): midline = 0, upper = 20, lower = 20, fees = 2 bps.
        // Closing SellA target: prem_sell > 0 + 0.5 * 20 + 2 = 12 bps.
        let mut p = params();
        p.midline_bps = 0.0;
        p.upper_bps = 20.0;
        p.lower_bps = 20.0;
        p.fee_bps_a = 1.0;
        p.fee_bps_b = 1.0;
        p.take_fraction = 1.0;
        p.margin_per_leg_usd = 10_000.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;
        let sp = spec(0.01, None);

        // At midline (0 bps): no close.
        let a_mid = book(&[(100.00, 5.0)], &[(100.01, 5.0)], 1000);
        let b_mid = book(&[(99.99, 5.0)], &[(100.00, 5.0)], 1000);
        let mut st = SpreadState::default();
        assert!(evaluate_detailed(LegMarket { book: &a_mid, spec: &sp }, LegMarket { book: &b_mid, spec: &sp }, &p, &mut st, 1.0, 1000).is_none());

        // Below 12 bps (11 bps): no close.
        let a_sub = book(&[(100.11, 5.0)], &[(100.12, 5.0)], 1000);
        let mut st = SpreadState::default();
        assert!(evaluate_detailed(LegMarket { book: &a_sub, spec: &sp }, LegMarket { book: &b_mid, spec: &sp }, &p, &mut st, 1.0, 1000).is_none());

        // Above 12 bps (15 bps, still below 22 bps full band): closes!
        let a_ok = book(&[(100.15, 5.0)], &[(100.16, 5.0)], 1000);
        let mut st = SpreadState::default();
        let d = evaluate_detailed(LegMarket { book: &a_ok, spec: &sp }, LegMarket { book: &b_mid, spec: &sp }, &p, &mut st, 1.0, 1000)
            .expect("closes past 50% upper band");
        assert_eq!(d.intents[0].side, "sell");
        assert_eq!(d.intents[1].side, "buy");
        assert!((d.intents[0].quantity - 1.0).abs() < 1e-9);
    }

    #[test]
    fn ioc_limit_uses_qty_marginal_price_not_full_walked_worst_px() {
        // Both L1 and L2 clear the 10 bps band (accum = 0.5 + 0.5 = 1.0, worst_px = 90900 / 90100),
        // but slice cap ($5,000 -> qty = 0.054) only touches L1 (0.5 depth @ 91000 / 90000).
        // IOC limit must price off L1 ± prot, NOT L2 worst_px ± prot.
        let a = book(&[(91000.0, 0.5), (90900.0, 0.5)], &[(91010.0, 1.0)], 1000);
        let b = book(&[(89990.0, 1.0)], &[(90000.0, 0.5), (90100.0, 0.5)], 1000);
        let mut p = params();
        p.take_fraction = 1.0;
        p.leg_slippage_bps = 2.0; // prot = 0.0002
        let mut st = SpreadState::default();
        let intents = evaluate(LegMarket { book: &a, spec: &spec(0.001, None) }, LegMarket { book: &b, spec: &spec(0.001, None) }, &p, &mut st, 0.0, 1000)
        .expect("fires");
        assert!(intents[0].quantity < 0.5, "qty should stay inside L1");
        assert!(
            (intents[0].price - 91000.0 * 0.9998).abs() < 1e-9,
            "leg A limit must use L1 marginal price 91000, got {}",
            intents[0].price
        );
        assert!(
            (intents[1].price - 90000.0 * 1.0002).abs() < 1e-9,
            "leg B limit must use L1 marginal price 90000, got {}",
            intents[1].price
        );
    }

    #[test]
    fn min_rem_qty_decimal_never_panics_on_extreme_overflow() {
        let huge = Decimal::MAX;
        let tiny_px = Decimal::new(1, 28);
        let lcm = Decimal::new(1, 0);
        assert_eq!(min_rem_qty_decimal(huge, tiny_px, lcm), Decimal::MAX);
        assert_eq!(min_rem_qty_decimal(Decimal::ZERO, tiny_px, lcm), Decimal::ZERO);
    }

    #[test]
    fn walk_depth_stops_on_invalid_deeper_levels() {
        // level 0 is valid (sell_a: bid_a=101, ask_b=100, qty=2.0 on both sides)
        // level 1 contains invalid price (0.0 / NaN / Inf) or invalid qty (0.0 / -1.0 / NaN / Inf)
        type Levels<'a> = &'a [(f64, f64)];
        let cases: &[(Levels<'_>, Levels<'_>, bool)] = &[
            // sell_a = true: levels_a = bids, levels_b = asks
            (&[(101.0, 2.0), (0.0, 5.0)], &[(100.0, 2.0), (99.0, 5.0)], true),
            (&[(101.0, 2.0), (100.5, 5.0)], &[(100.0, 2.0), (0.0, 5.0)], true),
            (&[(101.0, 2.0), (f64::NAN, 5.0)], &[(100.0, 2.0), (99.0, 5.0)], true),
            (&[(101.0, 2.0), (100.5, 5.0)], &[(100.0, 2.0), (f64::NAN, 5.0)], true),
            (&[(101.0, 2.0), (f64::INFINITY, 5.0)], &[(100.0, 2.0), (99.0, 5.0)], true),
            (&[(101.0, 2.0), (100.5, f64::NAN)], &[(100.0, 2.0), (99.0, 5.0)], true),
            (&[(101.0, 2.0), (100.5, f64::INFINITY)], &[(100.0, 2.0), (99.0, 5.0)], true),
            (&[(101.0, 2.0), (100.5, 0.0)], &[(100.0, 2.0), (99.0, 5.0)], true),
            (&[(101.0, 2.0), (100.5, -1.0)], &[(100.0, 2.0), (99.0, 5.0)], true),
            (&[(101.0, 2.0), (100.5, 5.0)], &[(100.0, 2.0), (99.0, f64::NAN)], true),
            (&[(101.0, 2.0), (100.5, 5.0)], &[(100.0, 2.0), (99.0, f64::INFINITY)], true),
            // sell_a = false: levels_a = asks, levels_b = bids
            (&[(100.0, 2.0), (0.0, 5.0)], &[(101.0, 2.0), (102.0, 5.0)], false),
            (&[(100.0, 2.0), (f64::NAN, 5.0)], &[(101.0, 2.0), (102.0, 5.0)], false),
            (&[(100.0, 2.0), (100.5, f64::NAN)], &[(101.0, 2.0), (102.0, 5.0)], false),
        ];
        for (la, lb, sell_a) in cases {
            let (a, b) = if *sell_a {
                (book(la, &[(102.0, 1.0)], 1000), book(&[(99.0, 1.0)], lb, 1000))
            } else {
                (book(&[(99.0, 1.0)], la, 1000), book(lb, &[(102.0, 1.0)], 1000))
            };
            let (qty, worst) = walk_depth(&a, &b, 0.0, 0.0, 0.0, *sell_a);
            assert!((qty - 2.0).abs() < 1e-12, "sell_a={sell_a} expected qty 2.0, got {qty}");
            let expected_worst = if *sell_a { (101.0, 100.0) } else { (100.0, 101.0) };
            assert_eq!(worst, Some(expected_worst), "sell_a={sell_a} worst polluted: {worst:?}");
        }
    }

    #[test]
    fn marginal_px_and_vwap_for_qty_stop_on_invalid_deeper_levels() {
        // Valid level 0 followed by invalid level 1 (0.0 / NaN / Inf price, or invalid qty)
        let deeper_invalid: &[&[(f64, f64)]] = &[
            &[(101.0, 2.0), (0.0, 5.0)],
            &[(101.0, 2.0), (-10.0, 5.0)],
            &[(101.0, 2.0), (f64::NAN, 5.0)],
            &[(101.0, 2.0), (f64::INFINITY, 5.0)],
            &[(101.0, 2.0), (f64::NEG_INFINITY, 5.0)],
            &[(101.0, 2.0), (99.0, 0.0)],
            &[(101.0, 2.0), (99.0, -1.0)],
            &[(101.0, 2.0), (99.0, f64::NAN)],
            &[(101.0, 2.0), (99.0, f64::INFINITY)],
            &[(101.0, 2.0), (99.0, f64::NEG_INFINITY)],
        ];
        for levels in deeper_invalid {
            assert_eq!(
                vwap_for_qty(levels, 5.0),
                Some(101.0),
                "vwap_for_qty should stop before invalid level 1: {levels:?}"
            );
            assert_eq!(
                marginal_px_for_qty(levels, 5.0),
                Some(101.0),
                "marginal_px_for_qty should stop before invalid level 1: {levels:?}"
            );
        }

        // Invalid level 0 should immediately stop and return None
        let first_invalid: &[&[(f64, f64)]] = &[
            &[(0.0, 2.0), (100.0, 5.0)],
            &[(-5.0, 2.0), (100.0, 5.0)],
            &[(f64::NAN, 2.0), (100.0, 5.0)],
            &[(f64::INFINITY, 2.0), (100.0, 5.0)],
            &[(100.0, 0.0), (99.0, 5.0)],
            &[(100.0, -1.0), (99.0, 5.0)],
            &[(100.0, f64::NAN), (99.0, 5.0)],
            &[(100.0, f64::INFINITY), (99.0, 5.0)],
        ];
        for levels in first_invalid {
            assert_eq!(
                vwap_for_qty(levels, 2.0),
                None,
                "vwap_for_qty should return None on invalid level 0: {levels:?}"
            );
            assert_eq!(
                marginal_px_for_qty(levels, 2.0),
                None,
                "marginal_px_for_qty should return None on invalid level 0: {levels:?}"
            );
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(128))]

        /// CE2 invariant: For any legal non-crossed books (`bid < ask`), non-negative
        /// thresholds & fees, and any non-flat position (including saturated `pos >= max_pos`),
        /// whenever the closing direction passes its threshold with executable depth,
        /// `evaluate_detailed` MUST emit a `reduce_only` close — never shadowed by an
        /// add signal that happens to fire simultaneously under AM-GM asymmetry.
        #[test]
        fn prop_spread_signal_closing_never_shadowed_by_add(
            bid_b in 80.0f64..=120.0f64,
            spread_a in 0.001f64..=0.05f64,
            spread_b in 0.001f64..=0.05f64,
            ratio_bps in 300.0f64..=500.0f64,
            upper in 0.0f64..=6.0f64,
            lower in 0.0f64..=6.0f64,
            fees in 0.0f64..=6.0f64,
            is_long_a in proptest::bool::ANY,
            saturated in proptest::bool::ANY,
        ) {
            let ask_b = bid_b + spread_b;
            let bid_a = bid_b * (1.0 + ratio_bps / 10_000.0);
            let ask_a = bid_a + spread_a;
            let a = book(&[(bid_a, 50.0)], &[(ask_a, 50.0)], 1000);
            let b = book(&[(bid_b, 50.0)], &[(ask_b, 50.0)], 1000);
            let (prem_sell, prem_buy) = premiums(&a, &b);
            let (prem_sell, prem_buy) = (prem_sell.unwrap(), prem_buy.unwrap());
            // Midline near the midpoint between prem_sell and -prem_buy puts both
            // directions simultaneously above threshold when spread is tight.
            let midline = (prem_sell - prem_buy) / 2.0;

            let mut p = params();
            p.midline_bps = midline;
            p.upper_bps = upper;
            p.lower_bps = lower;
            p.fee_bps_a = fees / 2.0;
            p.fee_bps_b = fees / 2.0;
            p.margin_per_leg_usd = 100.0;
            p.leverage_a = 10.0;
            p.leverage_b = 10.0;
            p.take_fraction = 1.0;
            p.persist_sec = 0.0;

            let sp = spec(0.01, Some(5.0));
            let net_qty = if saturated {
                if is_long_a { 12.0 } else { -12.0 } // > $1000 max_pos_usd
            } else if is_long_a {
                3.0
            } else {
                -3.0
            };

            let close_ok = if is_long_a {
                prem_sell > upper * CLOSE_BAND_RATIO + midline + fees + 1.0
            } else {
                prem_buy > lower * CLOSE_BAND_RATIO + reciprocal_midline_bps(midline) + fees + 1.0
            };
            let mut st = SpreadState::default();
            let res = evaluate_detailed(LegMarket { book: &a, spec: &sp }, LegMarket { book: &b, spec: &sp }, &p, &mut st, net_qty, 1000);
            if close_ok {
                let d = res.expect("closing direction passed threshold and must not be shadowed");
                let expected_side_a = if is_long_a { "sell" } else { "buy" };
                let expected_side_b = if is_long_a { "buy" } else { "sell" };
                proptest::prop_assert_eq!(d.intents[0].side.as_str(), expected_side_a);
                proptest::prop_assert_eq!(d.intents[1].side.as_str(), expected_side_b);
                proptest::prop_assert!(d.intents[0].quantity <= net_qty.abs() + 1e-6);
            }
        }

        /// P0-1 invariant: for any non-zero midline in [-500, +500] bps, at exact
        /// midline prices with zero spread, both `sell_edge - midline` and
        /// `buy_edge - reciprocal_midline_bps(midline)` are 0.0 and `evaluate_detailed`
        /// NEVER fires a phantom BuyA or SellA open.
        #[test]
        fn prop_reciprocal_midline_zero_edge_symmetry(
            mid_b in 10.0f64..=1000.0f64,
            midline_bps in -500.0f64..=500.0f64,
            band in 2.0f64..=30.0f64,
        ) {
            let mid_a = mid_b * (1.0 + midline_bps / 10_000.0);
            let a = book(&[(mid_a, 100.0)], &[(mid_a, 100.0)], 1000);
            let b = book(&[(mid_b, 100.0)], &[(mid_b, 100.0)], 1000);
            let (ps, pb) = premiums(&a, &b);
            let (ps, pb) = (ps.unwrap(), pb.unwrap());
            proptest::prop_assert!((ps - midline_bps).abs() < 1e-6);
            proptest::prop_assert!((pb - reciprocal_midline_bps(midline_bps)).abs() < 1e-6);

            let mut p = params();
            p.midline_bps = midline_bps;
            p.upper_bps = band;
            p.lower_bps = band;
            p.fee_bps_a = 1.0;
            p.fee_bps_b = 1.0;
            p.persist_sec = 0.0;
            let sp = spec(0.01, Some(5.0));
            let mut st = SpreadState::default();
            let got = evaluate_detailed(
                LegMarket { book: &a, spec: &sp },
                LegMarket { book: &b, spec: &sp },
                &p,
                &mut st,
                0.0,
                1000,
            );
            proptest::prop_assert!(got.is_none());
        }

        /// P0-2 + P0-5 + multi-level SellA cap invariant:
        /// 1) `close_only = true` blocks adding slices while preserving closes;
        /// 2) multi-level `SellA` open never exceeds `max_pos_usd`;
        /// 3) every non-full-close signal emitted passes post-slippage tick-aligned `min_notional`.
        #[test]
        fn prop_close_only_multi_level_cap_and_post_slippage_min_notional(
            mid in 50.0f64..=300.0f64,
            l2_drop_bps in 5.0f64..=100.0f64,
            min_notional in 5.0f64..=25.0f64,
            slip_bps in 5.0f64..=40.0f64,
        ) {
            let bid1 = mid * 1.02;
            let bid2 = bid1 * (1.0 - l2_drop_bps / 10_000.0);
            let a = book(&[(bid1, 2.0), (bid2, 50.0)], &[(bid1 + 0.5, 50.0)], 1000);
            let b = book(&[(mid - 0.5, 50.0)], &[(mid, 100.0)], 1000);
            let sp = MarketSpec {
                tick_size: 0.01,
                step_size: 0.01,
                min_notional: Some(min_notional),
            };
            let mut p = params();
            p.midline_bps = 0.0;
            p.upper_bps = 10.0;
            p.lower_bps = 10.0;
            p.margin_per_leg_usd = 100.0;
            p.leverage_a = 1.0;
            p.leverage_b = 1.0;
            p.order_slice_frac = 1.0;
            p.take_fraction = 1.0;
            p.persist_sec = 0.0;
            p.leg_slippage_bps = slip_bps;

            // 1) Multi-level SellA open must respect `max_pos_usd = 100` AND post-slippage min_notional.
            let mut st = SpreadState::default();
            if let Some(d) = evaluate_detailed(LegMarket { book: &a, spec: &sp }, LegMarket { book: &b, spec: &sp }, &p, &mut st, 0.0, 1000) {
                proptest::prop_assert!(
                    d.exec_notional_usd <= 100.0 + 1e-6,
                    "SellA open overshoot: {} > 100",
                    d.exec_notional_usd
                );
                let ia = &d.intents[0];
                let ib = &d.intents[1];
                let pa = crate::core::precision::align_price_for_taker(
                    to_decimal(ia.price),
                    to_decimal(sp.tick_size),
                    ia.side == "buy",
                );
                let pb = crate::core::precision::align_price_for_taker(
                    to_decimal(ib.price),
                    to_decimal(sp.tick_size),
                    ib.side == "buy",
                );
                proptest::prop_assert!(pa * to_decimal(ia.quantity) >= to_decimal(min_notional));
                proptest::prop_assert!(pb * to_decimal(ib.quantity) >= to_decimal(min_notional));
            }

            // 2) `close_only = true` blocks adding into Short A when SellA fires.
            p.close_only = true;
            let mut st2 = SpreadState::default();
            proptest::prop_assert!(
                evaluate_detailed(LegMarket { book: &a, spec: &sp }, LegMarket { book: &b, spec: &sp }, &p, &mut st2, -0.1, 1000).is_none(),
                "close_only must block adding to existing Short A"
            );
            // But Long A closing via SellA MUST still fire.
            let mut st3 = SpreadState::default();
            let close_res = evaluate_detailed(LegMarket { book: &a, spec: &sp }, LegMarket { book: &b, spec: &sp }, &p, &mut st3, 0.5, 1000);
            proptest::prop_assert!(close_res.is_some(), "close_only must still allow closing");
        }

        #[test]
        fn prop_min_rem_qty_decimal_satisfies_min_notional(
            min_cents in 100u64..100_000u64,
            px_cents in 1u64..10_000_000u64,
            step_exp in 0u32..5u32,
            step_mul in 1u64..10u64,
        ) {
            let min = Decimal::new(min_cents as i64, 2);
            let px = Decimal::new(px_cents as i64, 2);
            let lcm = Decimal::new(step_mul as i64, step_exp);
            let rem = min_rem_qty_decimal(min, px, lcm);
            proptest::prop_assert!(
                rem * px >= min,
                "aligned remainder {} * px {} < min {}",
                rem, px, min
            );
            proptest::prop_assert_eq!(rem % lcm, Decimal::ZERO, "remainder not aligned to lcm");
            if rem > lcm {
                proptest::prop_assert!(
                    (rem - lcm) * px < min,
                    "remainder {} is larger than minimal aligned multiple for min {} / px {}",
                    rem, min, px
                );
            }
        }
    }

    #[test]
    fn evaluate_detailed_rejects_non_finite_take_fraction() {
        let mut p = params();
        p.take_fraction = f64::NAN;
        let a = book(&[(100.5, 5.0)], &[(100.6, 5.0)], 1000);
        let b = book(&[(99.9, 5.0)], &[(100.0, 5.0)], 1000);
        let sp = spec(0.01, Some(10.0));
        let mut st = SpreadState::default();
        assert!(evaluate_detailed(LegMarket { book: &a, spec: &sp }, LegMarket { book: &b, spec: &sp }, &p, &mut st, 0.0, 1000).is_none());
        p.take_fraction = f64::INFINITY;
        assert!(evaluate_detailed(LegMarket { book: &a, spec: &sp }, LegMarket { book: &b, spec: &sp }, &p, &mut st, 0.0, 1000).is_none());
    }

    #[test]
    fn walk_depth_arch_bbo_only_does_not_truncate_at_placeholder_one() {
        // Low-priced coin on arch (placeholder qty=1.0) vs real L2 counterparty with 5000 qty.
        let arch_a = book(&[(0.0510, 1.0)], &[(0.0511, 1.0)], 1000);
        let hedge_b = book(&[(0.0499, 5_000.0)], &[(0.0500, 3_000.0), (0.0502, 2_000.0)], 1000);

        let (qty_std, _) = walk_depth_with_bbo(&arch_a, &hedge_b, 0.0, 0.0, 0.0, true, (false, false));
        assert!((qty_std - 1.0).abs() < 1e-12, "standard L2 path truncates at 1.0, got {qty_std}");

        let (qty_bbo_a, worst_a) = walk_depth_with_bbo(&arch_a, &hedge_b, 0.0, 0.0, 0.0, true, (true, false));
        assert!((qty_bbo_a - 5_000.0).abs() < 1e-9, "arch leg A must not truncate at 1.0, got {qty_bbo_a}");
        assert_eq!(worst_a, Some((0.0510, 0.0502)));

        // Symmetric: arch on leg B (buy-A: sell B into arch bid placeholder 1.0).
        let hedge_a = book(&[(0.0490, 5_000.0)], &[(0.0500, 2_000.0), (0.0501, 2_500.0)], 1000);
        let arch_b = book(&[(0.0510, 1.0)], &[(0.0512, 1.0)], 1000);
        let (qty_bbo_b, worst_b) = walk_depth_with_bbo(&hedge_a, &arch_b, 0.0, 0.0, 0.0, false, (false, true));
        assert!((qty_bbo_b - 4_500.0).abs() < 1e-9, "arch leg B must not truncate at 1.0, got {qty_bbo_b}");
        assert_eq!(worst_b, Some((0.0501, 0.0510)));
    }

    #[test]
    fn h2_1_midline_unready_blocks_closing_against_fabricated_zero_midline() {
        let mut p = params();
        p.midline_bps = 0.0;
        p.upper_bps = 0.0;
        p.lower_bps = 0.0;
        p.close_only = true;
        p.midline_unready = true;
        p.persist_sec = 0.0;
        let a = book(&[(100.0, 10.0)], &[(100.01, 10.0)], 1_000);
        let b = book(&[(100.50, 10.0)], &[(100.51, 10.0)], 1_000);
        let mut st = SpreadState::default();
        let out = evaluate_detailed(
            LegMarket { book: &a, spec: &spec(0.01, None) },
            LegMarket { book: &b, spec: &spec(0.01, None) },
            &p,
            &mut st,
            -1.0,
            1_000,
        );
        assert!(out.is_none(), "midline_unready must block pre-warmup signal closes");
    }
}
