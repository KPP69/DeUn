//! Mean-reversion spread signal engine (`SpreadSignalEngine`).
//!
//! - Multi-level order-book depth walking (`walk_depth`) for executable VWAP
//!   and worst-level slippage pricing (P0-7).
//! - Dual-leg `min_notional` validation before opening/closing.
//! - Anti-dust closing alignment: avoids leaving a sub-`min_notional` residual
//!   by closing full via `align_up` or trimming via `align_down` to keep a
//!   tradeable remainder.
//! - Exact `Decimal` LCM pair alignment via `deun_core::precision::align_qty_pair`.

use deun_core::precision::{align_down, align_qty_pair, align_up, lcm_decimal, to_decimal};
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
    pub spread_bps: f64,
    pub qty: f64,
    pub limit_px_a: f64,
    pub limit_px_b: f64,
    pub ref_px_a: f64,
    pub ref_px_b: f64,
}

/// Compute anti-dust closing quantity so closing does not leave a residual
/// position whose notional is below `max(min_notional_a, min_notional_b)`.
pub fn align_close_qty_anti_dust(
    desired_qty: f64,
    total_pos_abs: f64,
    step_a: f64,
    step_b: f64,
    mid_px: f64,
    min_notional_a: f64,
    min_notional_b: f64,
) -> f64 {
    if total_pos_abs <= 0.0 || desired_qty <= 0.0 || mid_px <= 0.0 {
        return 0.0;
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

    let aligned = match lcm_step {
        Some(s) if s > Decimal::ZERO => align_down(to_decimal(desired_qty), s)
            .to_f64()
            .unwrap_or(0.0),
        _ => desired_qty,
    };
    if aligned <= 0.0 {
        // If total position itself can be closed in one shot, align up to close it cleanly.
        if let Some(s) = lcm_step {
            let up = align_up(to_decimal(total_pos_abs), s).to_f64().unwrap_or(0.0);
            if up > 0.0 && up * mid_px >= min_ntl && up <= total_pos_abs + s.to_f64().unwrap_or(0.0) {
                return total_pos_abs.min(up);
            }
        }
        return 0.0;
    }

    let rem = (total_pos_abs - aligned).max(0.0);
    if rem <= 1e-12 || min_ntl <= 0.0 {
        return aligned;
    }
    // Would leaving `rem` create an un-closeable dust tail?
    if rem * mid_px + 1e-9 < min_ntl {
        // Prefer closing the entire position in one shot via align_up (capped at total_pos_abs).
        if let Some(s) = lcm_step {
            let full_down = align_down(to_decimal(total_pos_abs), s)
                .to_f64()
                .unwrap_or(total_pos_abs);
            let full_up = align_up(to_decimal(total_pos_abs), s)
                .to_f64()
                .unwrap_or(total_pos_abs);
            if (total_pos_abs - full_down) * mid_px < min_ntl && full_up > 0.0 {
                return total_pos_abs;
            }
            // Otherwise trim close qty down so remaining position still satisfies min_notional.
            let min_rem_qty = (min_ntl * 1.05) / mid_px;
            let trimmed = (total_pos_abs - min_rem_qty).max(0.0);
            let trimmed_aligned = align_down(to_decimal(trimmed), s)
                .to_f64()
                .unwrap_or(0.0);
            if trimmed_aligned > 0.0 && trimmed_aligned * mid_px >= min_ntl {
                return trimmed_aligned;
            }
            return total_pos_abs;
        }
        return total_pos_abs;
    }
    aligned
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

    /// Backwards-compatible BBO-only evaluator (used by existing unit & property tests).
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate(
        &mut self,
        quote: &SpreadQuote,
        params: &SpreadParams,
        signed_pos_a: f64,
        step_a: f64,
        step_b: f64,
        venue_max_lev_a: Option<f64>,
        venue_max_lev_b: Option<f64>,
        now_ms: i64,
    ) -> Option<SpreadSignal> {
        let book_a = OrderBook {
            adapter_id: String::new(),
            symbol: String::new(),
            bids: vec![PriceLevel(quote.bid_a, quote.bid_qty_a)],
            asks: vec![PriceLevel(quote.ask_a, quote.ask_qty_a)],
            ts: now_ms,
        };
        let book_b = OrderBook {
            adapter_id: String::new(),
            symbol: String::new(),
            bids: vec![PriceLevel(quote.bid_b, quote.bid_qty_b)],
            asks: vec![PriceLevel(quote.ask_b, quote.ask_qty_b)],
            ts: now_ms,
        };
        self.evaluate_with_books(
            &book_a,
            &book_b,
            params,
            signed_pos_a,
            step_a,
            step_b,
            0.0,
            0.0,
            venue_max_lev_a,
            venue_max_lev_b,
            now_ms,
        )
    }

    /// Full multi-level depth-walking evaluator with dual-leg `min_notional`
    /// enforcement and anti-dust closing alignment.
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_with_books(
        &mut self,
        book_a: &OrderBook,
        book_b: &OrderBook,
        params: &SpreadParams,
        signed_pos_a: f64,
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
        let pos_notional = signed_pos_a.abs() * mid;
        let inv_ratio = (pos_notional / pos_cap_usd).clamp(0.0, 1.0);
        let inv_shift = if inv_ratio > params.inventory_floor_frac.max(0.0) {
            (inv_ratio - params.inventory_floor_frac.max(0.0)) * params.inventory_scale_bps.max(0.0)
        } else {
            0.0
        };

        let fee_bps = params.fee_bps_a.max(0.0) + params.fee_bps_b.max(0.0);

        let closing_short_a = signed_pos_a > 1e-10;
        let closing_long_a = signed_pos_a < -1e-10;

        let short_a_threshold = if closing_short_a {
            params.midline_bps + fee_bps
        } else {
            params.midline_bps + params.upper_bps + fee_bps + inv_shift
        };
        let long_a_threshold = if closing_long_a {
            -params.midline_bps + fee_bps
        } else {
            -params.midline_bps + params.lower_bps + fee_bps + inv_shift
        };

        let candidate = if quote.sell_a_buy_b_bps >= short_a_threshold {
            Some((SpreadDirection::ShortALongB, closing_short_a))
        } else if quote.buy_a_sell_b_bps >= long_a_threshold {
            Some((SpreadDirection::LongAShortB, closing_long_a))
        } else {
            None
        };

        let Some((dir, is_close)) = candidate else {
            self.reset_arm();
            return None;
        };

        // Compute target base qty before depth walking.
        let slice_usd = params.slice_notional_usd(venue_max_lev_a, venue_max_lev_b);
        let target_base_qty = if is_close {
            let slice_qty = slice_usd / mid;
            signed_pos_a.abs().min(slice_qty.max(signed_pos_a.abs() * 0.5))
        } else {
            let remaining_cap_usd = (pos_cap_usd - pos_notional).max(0.0);
            if remaining_cap_usd < 1e-6 {
                self.reset_arm();
                return None;
            }
            slice_usd.min(remaining_cap_usd) / mid
        };

        // Walk multi-level depth on both books for `target_base_qty / take_fraction`
        // so we capture real depth beyond level-1 and compute VWAP slippage price.
        let take_frac = params.take_fraction.clamp(0.01, 1.0);
        let probe_qty = target_base_qty / take_frac;
        let (walk_a, walk_b) = match dir {
            SpreadDirection::ShortALongB => (
                walk_depth(&book_a.bids, probe_qty)?,
                walk_depth(&book_b.asks, probe_qty)?,
            ),
            SpreadDirection::LongAShortB => (
                walk_depth(&book_a.asks, probe_qty)?,
                walk_depth(&book_b.bids, probe_qty)?,
            ),
        };

        // Re-verify executable spread at depth-weighted VWAP.
        let depth_spread_bps = match dir {
            SpreadDirection::ShortALongB => {
                ((walk_a.vwap_price - walk_b.vwap_price) / mid) * 10_000.0
            }
            SpreadDirection::LongAShortB => {
                ((walk_b.vwap_price - walk_a.vwap_price) / mid) * 10_000.0
            }
        };
        let threshold = match dir {
            SpreadDirection::ShortALongB => short_a_threshold,
            SpreadDirection::LongAShortB => long_a_threshold,
        };
        if depth_spread_bps < threshold {
            self.reset_arm();
            return None;
        }

        let liq_cap = walk_a.fillable_qty.min(walk_b.fillable_qty) * take_frac;
        let raw_qty = target_base_qty.min(liq_cap);

        let aligned_qty = if is_close {
            align_close_qty_anti_dust(
                raw_qty,
                signed_pos_a.abs(),
                step_a,
                step_b,
                mid,
                min_notional_a,
                min_notional_b,
            )
        } else if step_a > 0.0 && step_b > 0.0 {
            align_qty_pair(raw_qty, step_a, step_b)
        } else {
            raw_qty
        };
        if aligned_qty <= 0.0 {
            self.reset_arm();
            return None;
        }

        // Validate dual-leg min_notional before firing.
        let min_ntl = min_notional_a.max(min_notional_b);
        if min_ntl > 0.0 {
            let ntl_a = aligned_qty * walk_a.vwap_price;
            let ntl_b = aligned_qty * walk_b.vwap_price;
            if ntl_a + 1e-9 < min_notional_a || ntl_b + 1e-9 < min_notional_b {
                self.reset_arm();
                return None;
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
        let (limit_px_a, limit_px_b, ref_px_a, ref_px_b) = match dir {
            SpreadDirection::ShortALongB => (
                (walk_a.worst_price * (1.0 - slip)).max(1e-9),
                walk_b.worst_price * (1.0 + slip),
                walk_a.vwap_price,
                walk_b.vwap_price,
            ),
            SpreadDirection::LongAShortB => (
                walk_a.worst_price * (1.0 + slip),
                (walk_b.worst_price * (1.0 - slip)).max(1e-9),
                walk_a.vwap_price,
                walk_b.vwap_price,
            ),
        };

        Some(SpreadSignal {
            direction: dir,
            is_close,
            spread_bps: depth_spread_bps,
            qty: aligned_qty,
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
        // (2*100 + 2*101)/4 = 100.5
        assert!((w.vwap_price - 100.5).abs() < 1e-12);
        assert!((w.worst_price - 101.0).abs() < 1e-12);
    }

    #[test]
    fn anti_dust_close_avoids_sub_min_notional_tail() {
        // Total pos = 1.0 @ 100 = 100 USD, min_notional = 15 USD.
        // Desired close = 0.90 would leave 0.10 (10 USD < 15 USD) -> must close full 1.0!
        let qty = align_close_qty_anti_dust(0.90, 1.0, 0.01, 0.01, 100.0, 15.0, 15.0);
        assert!((qty - 1.0).abs() < 1e-9);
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

        assert!(eng.evaluate(&q, &params, 0.0, 0.01, 0.05, None, None, 1000).is_none());
        assert!(eng.evaluate(&q, &params, 0.0, 0.01, 0.05, None, None, 1200).is_none());

        let sig = eng
            .evaluate(&q, &params, 0.0, 0.01, 0.05, None, None, 1350)
            .expect("signal must fire");
        assert_eq!(sig.direction, SpreadDirection::ShortALongB);
        assert!(!sig.is_close);
        assert!((sig.qty - 0.95).abs() < 1e-9);
    }
}
