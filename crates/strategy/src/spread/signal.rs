//! Mean-reversion spread signal engine (`SpreadSignalEngine`).
//!
//! - Marginal-profit multi-level depth walking (`crossable_base`): jointly walks
//!   sell bids and buy asks, accumulating size only while each marginal level
//!   satisfies the net-of-fee threshold.
//! - Normalized dual-leg inventory ramp: `scale * (u - floor) / (1 - floor)`
//!   taking the max across adding legs (`0.0` on closing).
//! - 50% take-profit mean-reversion closing thresholds (`midline ± 0.5 * net_band`).
//! - Strict `Decimal` LCM alignment for opens & partial closes; exact per-leg
//!   (`|pos_a|`, `|pos_b|`) sizing on full closes to clear micro-dust at zero extra cost.

use deun_core::precision::{align_down, align_qty_pair, lcm_decimal, to_decimal};
use deun_core::{OrderBook, PriceLevel};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

use crate::spread::config::SpreadParams;

/// Direction of a dual-leg spread trade.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpreadDirection {
    /// Buy leg A, sell leg B (triggered when A is cheap relative to B).
    LongAShortB,
    /// Sell leg A, buy leg B (triggered when A is rich relative to B).
    ShortALongB,
}

/// Depth-walk summary across multiple price levels of one book side.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DepthWalk {
    /// Total base quantity fillable up to `target_qty`.
    pub fillable_qty: f64,
    /// Quantity-weighted average execution price across consumed levels.
    pub vwap_price: f64,
    /// Worst (deepest) level price touched by `fillable_qty`.
    pub worst_price: f64,
}

/// Walk `levels` (bids descending or asks ascending) to fill up to `target_qty`.
///
/// Returns `None` if `target_qty <= 0` or no valid positive level exists.
pub fn walk_depth(levels: &[PriceLevel], target_qty: f64) -> Option<DepthWalk> {
    if !target_qty.is_finite() || target_qty <= 0.0 {
        return None;
    }
    let mut remaining = target_qty;
    let mut filled = 0.0;
    let mut notional = 0.0;
    let mut worst = 0.0;

    for PriceLevel(px, sz) in levels {
        if !px.is_finite() || !sz.is_finite() || *px <= 0.0 || *sz <= 0.0 {
            continue;
        }
        let take = remaining.min(*sz);
        filled += take;
        notional += take * *px;
        worst = *px;
        remaining -= take;
        if remaining <= 1e-12 {
            break;
        }
    }

    if filled <= 0.0 {
        return None;
    }
    Some(DepthWalk {
        fillable_qty: filled,
        vwap_price: notional / filled,
        worst_price: worst,
    })
}

/// Result of marginal-profit two-book depth walking ([`crossable_base`]).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CrossableDepth {
    /// Total base quantity across all marginally profitable level pairs.
    pub fillable_qty: f64,
    /// Quantity-weighted average sell-leg execution price.
    pub vwap_sell: f64,
    /// Quantity-weighted average buy-leg execution price.
    pub vwap_buy: f64,
    /// Deepest (lowest) profitable bid price touched on the sell leg.
    pub worst_sell: f64,
    /// Deepest (highest) profitable ask price touched on the buy leg.
    pub worst_buy: f64,
    /// Quantity-weighted net spread in bps (`((vwap_sell - vwap_buy) / mid) * 10_000 - fee_bps`).
    pub vwap_net_spread_bps: f64,
}

/// Jointly walk `sell_bids` (descending) and `buy_asks` (ascending), accumulating
/// base quantity ONLY while each marginal level pair satisfies:
/// `((sell_px - buy_px) / mid) * 10_000 - fee_bps >= net_threshold_bps`.
pub fn crossable_base(
    sell_bids: &[PriceLevel],
    buy_asks: &[PriceLevel],
    mid: f64,
    fee_bps: f64,
    net_threshold_bps: f64,
    max_qty: f64,
) -> Option<CrossableDepth> {
    if !mid.is_finite() || mid <= 0.0 || !max_qty.is_finite() || max_qty <= 0.0 {
        return None;
    }
    let fee = fee_bps.max(0.0);
    let mut i = 0usize;
    let mut j = 0usize;
    let mut rem_sell = 0.0;
    let mut rem_buy = 0.0;
    let mut filled = 0.0;
    let mut sell_notional = 0.0;
    let mut buy_notional = 0.0;
    let mut worst_sell = 0.0;
    let mut worst_buy = 0.0;

    while filled + 1e-12 < max_qty {
        while i < sell_bids.len() && rem_sell <= 1e-12 {
            let PriceLevel(px, sz) = sell_bids[i];
            if px.is_finite() && sz.is_finite() && px > 0.0 && sz > 0.0 {
                rem_sell = sz;
                break;
            }
            i += 1;
        }
        while j < buy_asks.len() && rem_buy <= 1e-12 {
            let PriceLevel(px, sz) = buy_asks[j];
            if px.is_finite() && sz.is_finite() && px > 0.0 && sz > 0.0 {
                rem_buy = sz;
                break;
            }
            j += 1;
        }
        if i >= sell_bids.len() || j >= buy_asks.len() || rem_sell <= 1e-12 || rem_buy <= 1e-12 {
            break;
        }

        let sell_px = sell_bids[i].0;
        let buy_px = buy_asks[j].0;
        let marginal_net_bps = ((sell_px - buy_px) / mid) * 10_000.0 - fee;
        if marginal_net_bps + 1e-12 < net_threshold_bps {
            break;
        }

        let take = (max_qty - filled).min(rem_sell).min(rem_buy);
        if take <= 1e-12 {
            break;
        }
        filled += take;
        sell_notional += take * sell_px;
        buy_notional += take * buy_px;
        worst_sell = sell_px;
        worst_buy = buy_px;
        rem_sell -= take;
        rem_buy -= take;
        if rem_sell <= 1e-12 {
            i += 1;
        }
        if rem_buy <= 1e-12 {
            j += 1;
        }
    }

    if filled <= 0.0 {
        return None;
    }
    let vwap_sell = sell_notional / filled;
    let vwap_buy = buy_notional / filled;
    let vwap_net_spread_bps = ((vwap_sell - vwap_buy) / mid) * 10_000.0 - fee;
    Some(CrossableDepth {
        fillable_qty: filled,
        vwap_sell,
        vwap_buy,
        worst_sell,
        worst_buy,
        vwap_net_spread_bps,
    })
}

/// Snapshot of executable spreads derived from two live order books.
#[derive(Clone, Copy, Debug)]
pub struct SpreadQuote {
    pub bid_a: f64,
    pub ask_a: f64,
    pub bid_qty_a: f64,
    pub ask_qty_a: f64,
    pub bid_b: f64,
    pub ask_b: f64,
    pub bid_qty_b: f64,
    pub ask_qty_b: f64,
    pub mid_a: f64,
    pub mid_b: f64,
    /// `(mid_a - mid_b) / mid * 10_000`.
    pub mid_premium_bps: f64,
    /// Executable spread for selling A and buying B: `(bid_a - ask_b) / mid * 10_000`.
    pub sell_a_buy_b_bps: f64,
    /// Executable spread for buying A and selling B: `(bid_b - ask_a) / mid * 10_000`.
    pub buy_a_sell_b_bps: f64,
}

impl SpreadQuote {
    /// Extract top-of-book quotes from both [`OrderBook`]s. Returns `None` if either
    /// book is empty, crossed, or has non-finite prices.
    pub fn from_books(book_a: &OrderBook, book_b: &OrderBook) -> Option<Self> {
        let ba = book_a.bids.first()?;
        let aa = book_a.asks.first()?;
        let bb = book_b.bids.first()?;
        let ab = book_b.asks.first()?;
        if ba.0 <= 0.0
            || aa.0 <= 0.0
            || bb.0 <= 0.0
            || ab.0 <= 0.0
            || ba.0 >= aa.0
            || bb.0 >= ab.0
        {
            return None;
        }
        let mid_a = 0.5 * (ba.0 + aa.0);
        let mid_b = 0.5 * (bb.0 + ab.0);
        let mid = 0.5 * (mid_a + mid_b);
        if !mid.is_finite() || mid <= 0.0 {
            return None;
        }
        let mid_premium_bps = ((mid_a - mid_b) / mid) * 10_000.0;
        let sell_a_buy_b_bps = ((ba.0 - ab.0) / mid) * 10_000.0;
        let buy_a_sell_b_bps = ((bb.0 - aa.0) / mid) * 10_000.0;
        Some(Self {
            bid_a: ba.0,
            ask_a: aa.0,
            bid_qty_a: ba.1,
            ask_qty_a: aa.1,
            bid_b: bb.0,
            ask_b: ab.0,
            bid_qty_b: bb.1,
            ask_qty_b: ab.1,
            mid_a,
            mid_b,
            mid_premium_bps,
            sell_a_buy_b_bps,
            buy_a_sell_b_bps,
        })
    }
}

/// Actionable dual-leg execution signal after persistence, depth, and sizing checks pass.
#[derive(Clone, Debug)]
pub struct SpreadSignal {
    pub direction: SpreadDirection,
    /// `true` when this trade reduces an existing hedged position toward flat.
    pub is_close: bool,
    /// `true` when this close flattens the entire position on both legs (including micro-dust).
    pub is_full_close: bool,
    /// Net executable spread (bps, after deducting dual-leg fees).
    pub spread_bps: f64,
    /// Matched base quantity (`qty_a.min(qty_b)`).
    pub qty: f64,
    /// Exact order quantity for leg A (may differ from `qty_b` on full close to clear micro-dust).
    pub qty_a: f64,
    /// Exact order quantity for leg B (may differ from `qty_a` on full close to clear micro-dust).
    pub qty_b: f64,
    pub limit_px_a: f64,
    pub limit_px_b: f64,
    pub ref_px_a: f64,
    pub ref_px_b: f64,
}

/// Plan for closing a hedged position: either a strict LCM-aligned partial close,
/// or a full close returning each leg's exact `|pos|` so micro-dust is cleared cleanly.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ClosePlan {
    Partial(f64),
    Full { qty_a: f64, qty_b: f64 },
}

/// Compute normalized dual-leg inventory ramp penalty in bps:
/// `scale * (u - floor) / (1.0 - floor)` with `floor` clamped to `[0.0, 0.99]`
/// and `u = (|pos| * mid / cap_usd).min(1.0)`.
pub fn normalized_inventory_ramp(
    signed_pos_a: f64,
    signed_pos_b: f64,
    dir: SpreadDirection,
    mid: f64,
    pos_cap_usd: f64,
    floor_frac: f64,
    scale_bps: f64,
) -> f64 {
    if !mid.is_finite() || mid <= 0.0 || !pos_cap_usd.is_finite() || pos_cap_usd <= 0.0 {
        return 0.0;
    }
    let floor = floor_frac.clamp(0.0, 0.99);
    let scale = scale_bps.max(0.0);
    if scale <= 0.0 {
        return 0.0;
    }
    let leg_ramp = |pos: f64| -> f64 {
        let u = (pos.abs() * mid / pos_cap_usd).min(1.0);
        if u > floor {
            scale * (u - floor) / (1.0 - floor)
        } else {
            0.0
        }
    };
    match dir {
        // Selling A adds when pos_a <= 0; buying B adds when pos_b >= 0.
        SpreadDirection::ShortALongB => {
            let ra = if signed_pos_a <= 0.0 { leg_ramp(signed_pos_a) } else { 0.0 };
            let rb = if signed_pos_b >= 0.0 { leg_ramp(signed_pos_b) } else { 0.0 };
            ra.max(rb)
        }
        // Buying A adds when pos_a >= 0; selling B adds when pos_b <= 0.
        SpreadDirection::LongAShortB => {
            let ra = if signed_pos_a >= 0.0 { leg_ramp(signed_pos_a) } else { 0.0 };
            let rb = if signed_pos_b <= 0.0 { leg_ramp(signed_pos_b) } else { 0.0 };
            ra.max(rb)
        }
    }
}

/// Compute anti-dust closing plan:
/// - Partial close is STRICTLY aligned down to `lcm(step_a, step_b)` so dual-leg
///   step differences never tear open an exposure.
/// - Full close returns `ClosePlan::Full { qty_a: pos_a_abs, qty_b: pos_b_abs }`
///   so any tiny micro-dust difference (e.g. `+2.11` vs `-2.10`) is flattened
///   simultaneously via `reduce_only` with zero extra cost.
#[allow(clippy::too_many_arguments)]
pub fn plan_close_qty_anti_dust(
    desired_qty: f64,
    pos_a_abs: f64,
    pos_b_abs: f64,
    step_a: f64,
    step_b: f64,
    mid_px: f64,
    min_notional_a: f64,
    min_notional_b: f64,
) -> Option<ClosePlan> {
    let matched_pos = pos_a_abs.min(pos_b_abs);
    if matched_pos <= 0.0 || desired_qty <= 0.0 || mid_px <= 0.0 {
        return None;
    }
    let min_ntl = min_notional_a.max(min_notional_b).max(0.0);
    let lcm_step = if step_a > 0.0 && step_b > 0.0 {
        lcm_decimal(to_decimal(step_a), to_decimal(step_b))
    } else if step_a > 0.0 {
        Some(to_decimal(step_a))
    } else if step_b > 0.0 {
        Some(to_decimal(step_b))
    } else {
        None
    };

    // If desired close already covers the full matched position, do a clean full close.
    if desired_qty + 1e-12 >= matched_pos {
        return Some(ClosePlan::Full {
            qty_a: pos_a_abs,
            qty_b: pos_b_abs,
        });
    }

    let aligned = match lcm_step {
        Some(s) if s > Decimal::ZERO => align_down(to_decimal(desired_qty), s)
            .to_f64()
            .unwrap_or(0.0),
        _ => desired_qty,
    };

    if aligned <= 0.0 {
        // Desired slice fell below 1 LCM step -> if full position is closeable, close full.
        if matched_pos * mid_px + 1e-9 >= min_ntl || min_ntl <= 0.0 {
            return Some(ClosePlan::Full {
                qty_a: pos_a_abs,
                qty_b: pos_b_abs,
            });
        }
        return None;
    }

    let rem = (matched_pos - aligned).max(0.0);
    if rem <= 1e-12 {
        return Some(ClosePlan::Full {
            qty_a: pos_a_abs,
            qty_b: pos_b_abs,
        });
    }

    // Would leaving `rem` create an un-closeable dust tail?
    if min_ntl > 0.0 && rem * mid_px + 1e-9 < min_ntl {
        if let Some(s) = lcm_step {
            let min_rem_qty = (min_ntl * 1.05) / mid_px;
            let trimmed = (matched_pos - min_rem_qty).max(0.0);
            let trimmed_aligned = align_down(to_decimal(trimmed), s)
                .to_f64()
                .unwrap_or(0.0);
            if trimmed_aligned > 0.0
                && trimmed_aligned * mid_px + 1e-9 >= min_ntl
                && (matched_pos - trimmed_aligned) * mid_px + 1e-9 >= min_ntl
            {
                return Some(ClosePlan::Partial(trimmed_aligned));
            }
        }
        return Some(ClosePlan::Full {
            qty_a: pos_a_abs,
            qty_b: pos_b_abs,
        });
    }

    Some(ClosePlan::Partial(aligned))
}

/// Convenience wrapper for single-quantity anti-dust calculation (used by tests/tools).
pub fn align_close_qty_anti_dust(
    desired_qty: f64,
    total_pos_abs: f64,
    step_a: f64,
    step_b: f64,
    mid_px: f64,
    min_notional_a: f64,
    min_notional_b: f64,
) -> f64 {
    match plan_close_qty_anti_dust(
        desired_qty,
        total_pos_abs,
        total_pos_abs,
        step_a,
        step_b,
        mid_px,
        min_notional_a,
        min_notional_b,
    ) {
        Some(ClosePlan::Partial(q)) => q,
        Some(ClosePlan::Full { qty_a, .. }) => qty_a,
        None => 0.0,
    }
}

/// Stateful per-strategy persistence & cooldown evaluator.
#[derive(Default)]
pub struct SpreadSignalEngine {
    armed_direction: Option<SpreadDirection>,
    armed_since_ms: Option<i64>,
    last_trigger_ms: Option<i64>,
}

impl SpreadSignalEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn reset_arm(&mut self) {
        self.armed_direction = None;
        self.armed_since_ms = None;
    }

    /// Remaining milliseconds until `persist_sec` completes, if currently armed.
    pub fn pending_persist_ms(&self, params: &SpreadParams, now_ms: i64) -> Option<u64> {
        let since = self.armed_since_ms?;
        let persist_ms = (params.persist_sec.max(0.0) * 1000.0) as i64;
        let rem = persist_ms.saturating_sub(now_ms.saturating_sub(since));
        if rem > 0 { Some(rem as u64) } else { None }
    }

    /// Remaining milliseconds until `cooldown_sec` expires, if currently cooling down.
    pub fn pending_cooldown_ms(&self, params: &SpreadParams, now_ms: i64) -> Option<u64> {
        let last = self.last_trigger_ms?;
        let cooldown_ms = (params.cooldown_sec.max(0.0) * 1000.0) as i64;
        let rem = cooldown_ms.saturating_sub(now_ms.saturating_sub(last));
        if rem > 0 { Some(rem as u64) } else { None }
    }

    /// Full multi-level marginal-profit depth-walking evaluator with:
    /// - 50% take-profit close thresholds (`midline ± 0.5 * net_band`);
    /// - normalized dual-leg inventory ramp on opens/adds (`0` on closes);
    /// - strict LCM alignment on opens & partial closes;
    /// - exact per-leg (`|pos_a|`, `|pos_b|`) full close to clear micro-dust.
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_with_books(
        &mut self,
        book_a: &OrderBook,
        book_b: &OrderBook,
        params: &SpreadParams,
        signed_pos_a: f64,
        signed_pos_b: f64,
        step_a: f64,
        step_b: f64,
        min_notional_a: f64,
        min_notional_b: f64,
        venue_max_lev_a: Option<f64>,
        venue_max_lev_b: Option<f64>,
        now_ms: i64,
    ) -> Option<SpreadSignal> {
        let quote = SpreadQuote::from_books(book_a, book_b)?;
        let mid = 0.5 * (quote.mid_a + quote.mid_b);
        if !mid.is_finite() || mid <= 0.0 {
            self.reset_arm();
            return None;
        }

        // Guard against extreme cross-venue price divergence (stale/bad tick).
        let max_diff = if params.max_price_diff_bps > 0.0 {
            params.max_price_diff_bps
        } else {
            500.0
        };
        if quote.mid_premium_bps.abs() > max_diff {
            self.reset_arm();
            return None;
        }

        // Cooldown between consecutive triggers.
        let cooldown_ms = (params.cooldown_sec.max(0.0) * 1000.0) as i64;
        if let Some(last) = self.last_trigger_ms
            && now_ms - last < cooldown_ms
        {
            return None;
        }

        let pos_cap_usd = params.position_cap_usd(venue_max_lev_a, venue_max_lev_b);
        if pos_cap_usd <= 0.0 {
            return None;
        }
        let pos_notional = signed_pos_a.abs().max(signed_pos_b.abs()) * mid;
        let fee_bps = params.fee_bps_a.max(0.0) + params.fee_bps_b.max(0.0);

        // Determine closing directions from true dual-leg positions.
        let closing_short_a = signed_pos_a > 1e-10 && signed_pos_b < -1e-10;
        let closing_long_a = signed_pos_a < -1e-10 && signed_pos_b > 1e-10;

        let inv_shift_short_a = if closing_short_a {
            0.0
        } else {
            normalized_inventory_ramp(
                signed_pos_a,
                signed_pos_b,
                SpreadDirection::ShortALongB,
                mid,
                pos_cap_usd,
                params.inventory_floor_frac,
                params.inventory_scale_bps,
            )
        };
        let inv_shift_long_a = if closing_long_a {
            0.0
        } else {
            normalized_inventory_ramp(
                signed_pos_a,
                signed_pos_b,
                SpreadDirection::LongAShortB,
                mid,
                pos_cap_usd,
                params.inventory_floor_frac,
                params.inventory_scale_bps,
            )
        };

        // All thresholds are NET-OF-FEE (`upper_bps` / `lower_bps` are net-of-fee bands).
        // 50% take-profit close thresholds:
        // - Holding Long A / Short B -> close by ShortALongB when net sell_a_buy_b >= midline + 0.5 * upper
        // - Holding Short A / Long B -> close by LongAShortB when net buy_a_sell_b >= -midline + 0.5 * lower
        let net_short_a_threshold = if closing_short_a {
            params.midline_bps + 0.5 * params.upper_bps.max(0.0)
        } else {
            params.midline_bps + params.upper_bps.max(0.0) + inv_shift_short_a
        };
        let net_long_a_threshold = if closing_long_a {
            -params.midline_bps + 0.5 * params.lower_bps.max(0.0)
        } else {
            -params.midline_bps + params.lower_bps.max(0.0) + inv_shift_long_a
        };

        let net_sell_a_buy_b = quote.sell_a_buy_b_bps - fee_bps;
        let net_buy_a_sell_b = quote.buy_a_sell_b_bps - fee_bps;

        // Closing always has priority over adding when a hedged position is open.
        let candidate = if closing_short_a && net_sell_a_buy_b + 1e-12 >= net_short_a_threshold {
            Some((SpreadDirection::ShortALongB, true, net_short_a_threshold))
        } else if closing_long_a && net_buy_a_sell_b + 1e-12 >= net_long_a_threshold {
            Some((SpreadDirection::LongAShortB, true, net_long_a_threshold))
        } else if net_sell_a_buy_b + 1e-12 >= net_short_a_threshold {
            Some((SpreadDirection::ShortALongB, closing_short_a, net_short_a_threshold))
        } else if net_buy_a_sell_b + 1e-12 >= net_long_a_threshold {
            Some((SpreadDirection::LongAShortB, closing_long_a, net_long_a_threshold))
        } else {
            None
        };

        let Some((dir, is_close, net_threshold)) = candidate else {
            self.reset_arm();
            return None;
        };

        // Compute target base qty before marginal-profit depth walking.
        let slice_usd = params.slice_notional_usd(venue_max_lev_a, venue_max_lev_b);
        let matched_pos = signed_pos_a.abs().min(signed_pos_b.abs());
        let target_base_qty = if is_close {
            let slice_qty = slice_usd / mid;
            matched_pos.min(slice_qty.max(matched_pos * 0.5))
        } else {
            let remaining_cap_usd = (pos_cap_usd - pos_notional).max(0.0);
            if remaining_cap_usd < 1e-6 {
                self.reset_arm();
                return None;
            }
            slice_usd.min(remaining_cap_usd) / mid
        };

        let take_frac = params.take_fraction.clamp(0.01, 1.0);
        let probe_qty = target_base_qty / take_frac;

        // Marginal-profit joint depth walk (`crossable_base`).
        let cross = match dir {
            SpreadDirection::ShortALongB => crossable_base(
                &book_a.bids,
                &book_b.asks,
                mid,
                fee_bps,
                net_threshold,
                probe_qty,
            ),
            SpreadDirection::LongAShortB => crossable_base(
                &book_b.bids,
                &book_a.asks,
                mid,
                fee_bps,
                net_threshold,
                probe_qty,
            ),
        };
        let Some(cross) = cross else {
            self.reset_arm();
            return None;
        };

        let liq_cap = cross.fillable_qty * take_frac;
        let raw_qty = target_base_qty.min(liq_cap);

        let (qty_a, qty_b, is_full_close) = if is_close {
            match plan_close_qty_anti_dust(
                raw_qty,
                signed_pos_a.abs(),
                signed_pos_b.abs(),
                step_a,
                step_b,
                mid,
                min_notional_a,
                min_notional_b,
            ) {
                Some(ClosePlan::Partial(q)) => (q, q, false),
                Some(ClosePlan::Full { qty_a, qty_b }) => (qty_a, qty_b, true),
                None => {
                    self.reset_arm();
                    return None;
                }
            }
        } else {
            let aligned = if step_a > 0.0 && step_b > 0.0 {
                align_qty_pair(raw_qty, step_a, step_b)
            } else {
                raw_qty
            };
            (aligned, aligned, false)
        };

        let matched_qty = qty_a.min(qty_b);
        if matched_qty <= 0.0 {
            self.reset_arm();
            return None;
        }

        // Validate dual-leg min_notional before firing (full closes are allowed to pass
        // `reduce_only` directly so exchanges that allow full position flattening clear dust).
        let (ref_px_a, ref_px_b, worst_a, worst_b) = match dir {
            SpreadDirection::ShortALongB => (
                cross.vwap_sell,
                cross.vwap_buy,
                cross.worst_sell,
                cross.worst_buy,
            ),
            SpreadDirection::LongAShortB => (
                cross.vwap_buy,
                cross.vwap_sell,
                cross.worst_buy,
                cross.worst_sell,
            ),
        };

        if !is_full_close {
            let min_ntl = min_notional_a.max(min_notional_b);
            if min_ntl > 0.0 {
                let ntl_a = qty_a * ref_px_a;
                let ntl_b = qty_b * ref_px_b;
                if ntl_a + 1e-9 < min_notional_a || ntl_b + 1e-9 < min_notional_b {
                    self.reset_arm();
                    return None;
                }
            }
        }

        // Persistence confirmation (`persist_sec`).
        let persist_ms = (params.persist_sec.max(0.0) * 1000.0) as i64;
        if self.armed_direction != Some(dir) {
            self.armed_direction = Some(dir);
            self.armed_since_ms = Some(now_ms);
        }
        let since = self.armed_since_ms.unwrap_or(now_ms);
        if now_ms - since < persist_ms {
            return None;
        }

        self.last_trigger_ms = Some(now_ms);
        self.reset_arm();

        let slip = params.leg_slippage_bps.max(0.0) / 10_000.0;
        let (limit_px_a, limit_px_b) = match dir {
            SpreadDirection::ShortALongB => {
                ((worst_a * (1.0 - slip)).max(1e-9), worst_b * (1.0 + slip))
            }
            SpreadDirection::LongAShortB => {
                (worst_a * (1.0 + slip), (worst_b * (1.0 - slip)).max(1e-9))
            }
        };

        Some(SpreadSignal {
            direction: dir,
            is_close,
            is_full_close,
            spread_bps: cross.vwap_net_spread_bps,
            qty: matched_qty,
            qty_a,
            qty_b,
            limit_px_a,
            limit_px_b,
            ref_px_a,
            ref_px_b,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_book(ex: &str, sym: &str, bid: f64, ask: f64, qty: f64) -> OrderBook {
        OrderBook {
            adapter_id: ex.to_string(),
            symbol: sym.to_string(),
            bids: vec![PriceLevel(bid, qty)],
            asks: vec![PriceLevel(ask, qty)],
            ts: 1,
        }
    }

    #[test]
    fn walk_depth_computes_vwap_and_worst_price() {
        let levels = vec![PriceLevel(100.0, 2.0), PriceLevel(101.0, 3.0)];
        let w = walk_depth(&levels, 4.0).expect("walk");
        assert!((w.fillable_qty - 4.0).abs() < 1e-12);
        assert!((w.vwap_price - 100.5).abs() < 1e-12);
        assert!((w.worst_price - 101.0).abs() < 1e-12);
    }

    #[test]
    fn crossable_base_stops_at_first_unprofitable_marginal_level() {
        // Level 1: sell 100.20 vs buy 100.00 -> +20 bps raw, -4 bps fee = +16 bps (>= 10 bps OK)
        // Level 2: sell 100.05 vs buy 100.00 -> +5 bps raw, -4 bps fee = +1 bps (< 10 bps STOP!)
        let sell_bids = vec![PriceLevel(100.20, 2.0), PriceLevel(100.05, 5.0)];
        let buy_asks = vec![PriceLevel(100.00, 10.0)];
        let c = crossable_base(&sell_bids, &buy_asks, 100.10, 4.0, 10.0, 10.0).expect("cross");
        assert!((c.fillable_qty - 2.0).abs() < 1e-9);
        assert!((c.worst_sell - 100.20).abs() < 1e-9);
        assert!((c.worst_buy - 100.00).abs() < 1e-9);
    }

    #[test]
    fn normalized_inventory_ramp_reaches_full_scale_at_cap_and_zero_below_floor() {
        // floor = 0.5, scale = 10.0:
        // u = 0.4 <= 0.5 -> 0.0
        // u = 0.75 -> 10 * (0.75 - 0.5) / 0.5 = 5.0
        // u = 1.0 -> 10.0
        let r0 = normalized_inventory_ramp(
            -0.4, 0.4, SpreadDirection::ShortALongB, 100.0, 100.0, 0.5, 10.0,
        );
        assert!((r0 - 0.0).abs() < 1e-9);

        let r_mid = normalized_inventory_ramp(
            -0.75, 0.5, SpreadDirection::ShortALongB, 100.0, 100.0, 0.5, 10.0,
        );
        assert!((r_mid - 5.0).abs() < 1e-9);

        let r_full = normalized_inventory_ramp(
            -1.0, 1.0, SpreadDirection::ShortALongB, 100.0, 100.0, 0.5, 10.0,
        );
        assert!((r_full - 10.0).abs() < 1e-9);
    }

    #[test]
    fn fifty_percent_take_profit_close_threshold_triggers_accurately() {
        let mut eng = SpreadSignalEngine::new();
        let params = SpreadParams {
            midline_bps: 0.0,
            upper_bps: 10.0,
            lower_bps: 8.0,
            persist_sec: 0.0,
            take_fraction: 1.0,
            margin_per_leg_usd: 100.0,
            leverage_a: 2.0,
            leverage_b: 2.0,
            order_slice_frac: 1.0,
            cooldown_sec: 0.0,
            fee_bps_a: 1.0,
            fee_bps_b: 1.0, // total fee = 2 bps
            ..SpreadParams::default()
        };

        // Holding Short A (-1.0) / Long B (+1.0) -> close via LongAShortB when
        // net buy_a_sell_b >= -midline + 0.5 * lower = 4.0 bps (raw >= 6.0 bps).
        // Raw = 5.0 bps -> net = 3.0 bps (< 4.0) -> must NOT close.
        let book_a_low = make_book("hyperliquid", "SOL", 99.99, 100.00, 10.0);
        let book_b_low = make_book("lighter", "SOL", 100.05, 100.06, 10.0);
        assert!(
            eng.evaluate_with_books(
                &book_a_low, &book_b_low, &params, -1.0, 1.0, 0.01, 0.01, 0.0, 0.0, None, None, 1000
            )
            .is_none()
        );

        // Raw = 7.0 bps -> net = 5.0 bps (>= 4.0) -> MUST close!
        let book_a_ok = make_book("hyperliquid", "SOL", 99.99, 100.00, 10.0);
        let book_b_ok = make_book("lighter", "SOL", 100.07, 100.08, 10.0);
        let sig = eng
            .evaluate_with_books(
                &book_a_ok, &book_b_ok, &params, -1.0, 1.0, 0.01, 0.01, 0.0, 0.0, None, None, 2000
            )
            .expect("50% TP close must fire");
        assert!(sig.is_close);
        assert_eq!(sig.direction, SpreadDirection::LongAShortB);
    }

    #[test]
    fn full_close_outputs_exact_per_leg_qty_to_clear_micro_dust() {
        // A = +2.11, B = -2.10 -> full close must output qty_a = 2.11, qty_b = 2.10!
        let plan = plan_close_qty_anti_dust(2.10, 2.11, 2.10, 0.01, 0.05, 100.0, 10.0, 10.0)
            .expect("full close");
        assert_eq!(
            plan,
            ClosePlan::Full {
                qty_a: 2.11,
                qty_b: 2.10
            }
        );

        // Partial close with step_a=0.01, step_b=0.05 -> lcm=0.05, strictly aligned!
        let partial = plan_close_qty_anti_dust(0.53, 2.10, 2.10, 0.01, 0.05, 100.0, 10.0, 10.0)
            .expect("partial close");
        assert_eq!(partial, ClosePlan::Partial(0.50));
    }

    #[test]
    fn anti_dust_close_avoids_sub_min_notional_tail() {
        // Large position: trims partial close so both closed and remaining legs stay >= min_notional ($15).
        let trimmed = align_close_qty_anti_dust(0.90, 1.0, 0.01, 0.01, 100.0, 15.0, 15.0);
        assert!(trimmed * 100.0 >= 15.0 && (1.0 - trimmed) * 100.0 >= 15.0);
        // Small position where trimming is impossible: promotes to full close (0.20) to leave 0 dust.
        let full = align_close_qty_anti_dust(0.15, 0.20, 0.01, 0.01, 100.0, 15.0, 15.0);
        assert!((full - 0.20).abs() < 1e-9);
    }

    #[test]
    fn persistence_and_mean_reversion_signal_trigger_accurately() {
        let mut eng = SpreadSignalEngine::new();
        let params = SpreadParams {
            midline_bps: 0.0,
            upper_bps: 10.0,
            lower_bps: 10.0,
            persist_sec: 0.3,
            take_fraction: 0.5,
            margin_per_leg_usd: 100.0,
            leverage_a: 2.0,
            leverage_b: 2.0,
            order_slice_frac: 0.5,
            cooldown_sec: 1.0,
            ..SpreadParams::default()
        };

        let book_a = make_book("hyperliquid", "SOL", 100.20, 100.22, 10.0);
        let book_b = make_book("lighter", "SOL", 99.98, 100.00, 10.0);
        let q = SpreadQuote::from_books(&book_a, &book_b).unwrap();
        assert!(q.sell_a_buy_b_bps > 19.0);

        assert!(
            eng.evaluate_with_books(
                &book_a, &book_b, &params, 0.0, 0.0, 0.01, 0.05, 0.0, 0.0, None, None, 1000
            )
            .is_none()
        );
        assert!(
            eng.evaluate_with_books(
                &book_a, &book_b, &params, 0.0, 0.0, 0.01, 0.05, 0.0, 0.0, None, None, 1200
            )
            .is_none()
        );

        let sig = eng
            .evaluate_with_books(
                &book_a, &book_b, &params, 0.0, 0.0, 0.01, 0.05, 0.0, 0.0, None, None, 1350
            )
            .expect("signal must fire");
        assert_eq!(sig.direction, SpreadDirection::ShortALongB);
        assert!(!sig.is_close);
        assert!((sig.qty - 0.95).abs() < 1e-9);
    }
}
