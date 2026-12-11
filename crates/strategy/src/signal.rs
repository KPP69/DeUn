//! Mean-reversion spread signal engine (`SpreadSignalEngine`).
//!
//! Computes executable cross-venue BBO spreads, tracks `persist_sec`
//! confirmation windows, applies inventory skew, aligns dual-leg quantities
//! with `deun_core::precision::align_qty_pair`, and produces IOC limit prices.

use deun_core::OrderBook;
use deun_core::precision::align_qty_pair;

use crate::config::SpreadParams;

/// Direction of a dual-leg spread trade.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpreadDirection {
    /// Buy leg A, sell leg B (triggered when A is cheap relative to B).
    LongAShortB,
    /// Sell leg A, buy leg B (triggered when A is rich relative to B).
    ShortALongB,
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

/// Actionable dual-leg execution signal after persistence and sizing checks pass.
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

    /// Evaluate live dual-leg books against `params` and current signed leg-A position.
    ///
    /// - `signed_pos_a`: current signed base qty on leg A (`> 0` long A / short B,
    ///   `< 0` short A / long B, `0.0` flat).
    /// - `step_a` / `step_b`: contract step sizes for exact Decimal LCM alignment.
    /// - `venue_max_lev_a` / `venue_max_lev_b`: venue max leverage caps (for auto leverage).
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

        // Thresholds:
        // - ShortALongB (sell A, buy B):
        //   - If currently LongAShortB (signed_pos_a > 0): closing back toward midline.
        //   - Otherwise: opening/adding above midline + upper_bps + fee + inv_shift.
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
            Some((SpreadDirection::ShortALongB, closing_short_a, quote.sell_a_buy_b_bps))
        } else if quote.buy_a_sell_b_bps >= long_a_threshold {
            Some((SpreadDirection::LongAShortB, closing_long_a, quote.buy_a_sell_b_bps))
        } else {
            None
        };

        let Some((dir, is_close, spread_bps)) = candidate else {
            self.reset_arm();
            return None;
        };

        // Check capacity when opening/adding.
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

        // Cap by available top-of-book liquidity * take_fraction.
        let top_liq = match dir {
            SpreadDirection::ShortALongB => quote.bid_qty_a.min(quote.ask_qty_b),
            SpreadDirection::LongAShortB => quote.ask_qty_a.min(quote.bid_qty_b),
        };
        let liq_cap = top_liq * params.take_fraction.clamp(0.01, 1.0);
        let raw_qty = target_base_qty.min(liq_cap);

        let aligned_qty = if step_a > 0.0 && step_b > 0.0 {
            align_qty_pair(raw_qty, step_a, step_b)
        } else {
            raw_qty
        };
        if aligned_qty <= 0.0 {
            self.reset_arm();
            return None;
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

        // Signal confirmed: record trigger timestamp and reset arm.
        self.last_trigger_ms = Some(now_ms);
        self.reset_arm();

        let slip = params.leg_slippage_bps.max(0.0) / 10_000.0;
        let (limit_px_a, limit_px_b, ref_px_a, ref_px_b) = match dir {
            SpreadDirection::ShortALongB => (
                (quote.bid_a * (1.0 - slip)).max(1e-9),
                quote.ask_b * (1.0 + slip),
                quote.bid_a,
                quote.ask_b,
            ),
            SpreadDirection::LongAShortB => (
                quote.ask_a * (1.0 + slip),
                (quote.bid_b * (1.0 - slip)).max(1e-9),
                quote.ask_a,
                quote.bid_b,
            ),
        };

        Some(SpreadSignal {
            direction: dir,
            is_close,
            spread_bps,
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
    use deun_core::PriceLevel;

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

        // A is rich (bid 100.20) vs B (ask 100.00) -> sell_a_buy_b_bps ~ +20 bps > 10 bps
        let book_a = make_book("hyperliquid", "SOL", 100.20, 100.22, 10.0);
        let book_b = make_book("lighter", "SOL", 99.98, 100.00, 10.0);
        let q = SpreadQuote::from_books(&book_a, &book_b).unwrap();
        assert!(q.sell_a_buy_b_bps > 19.0);

        // First sample arms, does not fire before persist_sec (300ms).
        assert!(eng.evaluate(&q, &params, 0.0, 0.01, 0.05, None, None, 1000).is_none());
        assert!(eng.evaluate(&q, &params, 0.0, 0.01, 0.05, None, None, 1200).is_none());

        // At 1350ms (>= 300ms persisted), fires ShortALongB!
        let sig = eng
            .evaluate(&q, &params, 0.0, 0.01, 0.05, None, None, 1350)
            .expect("signal must fire");
        assert_eq!(sig.direction, SpreadDirection::ShortALongB);
        assert!(!sig.is_close);
        // slice_usd = 200 * 0.5 = 100 USD -> ~0.999 SOL aligned down to lcm(0.01, 0.05) = 0.05 -> 0.95
        assert!((sig.qty - 0.95).abs() < 1e-9);
    }
}
