//! Pure in-memory order-book state machine shared by the real adapters.
//!
//! No I/O, no timers — every transition is a pure function, so the
//! continuity rules are covered by unit tests here instead of against a
//! live exchange.
//!
//! - Hyperliquid `l2Book` frames carry the full book: use `apply_snapshot`.
//! - Lighter `order_book` frames are incremental: use `apply_delta`, which
//!   validates continuity with `begin_nonce` only. Lighter's `offset` is
//!   explicitly NOT a continuity counter (the docs say it is server-scoped
//!   and may jump), so it is never used as a gap signal.

use crate::core::types::{OrderBook, PriceLevel};

/// Maximum price levels retained per side to prevent unbounded stale-level buildup.
const MAX_BOOK_LEVELS: usize = 200;

/// One side of the book, kept sorted best-first after every mutation.
#[derive(Clone, Debug, Default)]
struct Side {
    /// (price, qty), sorted best-first (bids desc, asks asc).
    levels: Vec<(f64, f64)>,
    desc: bool,
}

impl Side {
    fn new(desc: bool) -> Self {
        Self {
            levels: Vec::new(),
            desc,
        }
    }

    fn replace(&mut self, levels: &[(f64, f64)]) {
        self.levels.clear();
        self.levels.extend(
            levels
                .iter()
                .copied()
                .filter(|&(p, q)| p.is_finite() && p > 0.0 && q.is_finite() && q > 0.0),
        );
        // Fast-path: exchange L2 snapshots normally arrive strictly sorted with
        // unique prices; skip O(N log N) sort + dedup when already strictly ordered.
        let strictly_sorted = if self.desc {
            self.levels
                .windows(2)
                .all(|w| w[0].0.total_cmp(&w[1].0).is_gt())
        } else {
            self.levels
                .windows(2)
                .all(|w| w[0].0.total_cmp(&w[1].0).is_lt())
        };
        if !strictly_sorted {
            // `Vec::sort_by` is a stable sort, so duplicate prices remain in
            // input order; `dedup_by` keeps the last valid non-zero level for
            // each price so later zero-qty deletions cannot expose ghost levels.
            self.sort();
            self.levels.dedup_by(|later, earlier| {
                if earlier.0.total_cmp(&later.0).is_eq() {
                    earlier.1 = later.1;
                    true
                } else {
                    false
                }
            });
        }
        if self.levels.len() > MAX_BOOK_LEVELS {
            self.levels.truncate(MAX_BOOK_LEVELS);
        }
    }

    /// Compute the resulting best price after applying `updates` without cloning
    /// `self.levels`, so `apply_delta` can reject crossed updates with zero heap
    /// allocation and mutate `self.levels` in place when uncrossed.
    fn candidate_best_after_delta(&self, updates: &[(f64, f64)]) -> Option<f64> {
        let mut best_update: Option<f64> = None;
        let mut deleted_any = false;
        let mut mutated_existing = false;
        let is_better = |a: f64, b: f64| if self.desc { a > b } else { a < b };

        for &(px, qty) in updates {
            if !px.is_finite() || px <= 0.0 || !qty.is_finite() || qty < 0.0 {
                continue;
            }
            if qty == 0.0 {
                deleted_any = true;
            } else if best_update.is_none_or(|b| is_better(px, b)) {
                best_update = Some(px);
            }
            if self.levels.first().is_some_and(|&(top_px, _)| top_px.to_bits() == px.to_bits())
                && qty == 0.0
            {
                mutated_existing = true;
            }
        }

        // Fast path: only valid when no deletions occurred in this batch.
        // An intra-batch add-then-delete leaves `deleted_any = true` even if
        // the original top level was untouched, so deletions must resolve final
        // per-price quantities in O(L + U).
        if !deleted_any {
            return match (self.levels.first().map(|&(p, _)| p), best_update) {
                (Some(cur), Some(upd)) => Some(if is_better(upd, cur) { upd } else { cur }),
                (Some(cur), None) => Some(cur),
                (None, Some(upd)) => Some(upd),
                (None, None) => None,
            };
        }

        // Slow path (O(L + U)): record the final valid quantity for each updated price.
        // Zero-allocation stack linear scan for typical small deltas (<= 16 entries).
        if updates.len() <= 16 {
            let mut entries: [(u64, f64, f64); 16] = [(0, 0.0, 0.0); 16];
            let mut len = 0usize;
            for &(upx, uqty) in updates {
                if !upx.is_finite() || upx <= 0.0 || !uqty.is_finite() || uqty < 0.0 {
                    continue;
                }
                let bits = upx.to_bits();
                let mut found = false;
                for e in &mut entries[..len] {
                    if e.0 == bits {
                        e.1 = upx;
                        e.2 = uqty;
                        found = true;
                        break;
                    }
                }
                if !found {
                    entries[len] = (bits, upx, uqty);
                    len += 1;
                }
            }
            let slice = &entries[..len];
            let best_existing = if mutated_existing {
                self.levels
                    .iter()
                    .find(|&&(px, _)| {
                        let bits = px.to_bits();
                        slice
                            .iter()
                            .find(|e| e.0 == bits)
                            .is_none_or(|e| e.2 > 0.0)
                    })
                    .map(|&(px, _)| px)
            } else {
                self.levels.first().map(|&(px, _)| px)
            };
            let mut best_pos_update: Option<f64> = None;
            for &(_, upx, uqty) in slice {
                if uqty > 0.0 && best_pos_update.is_none_or(|b| is_better(upx, b)) {
                    best_pos_update = Some(upx);
                }
            }
            return match (best_existing, best_pos_update) {
                (Some(e), Some(u)) => Some(if is_better(u, e) { u } else { e }),
                (Some(e), None) => Some(e),
                (None, Some(u)) => Some(u),
                (None, None) => None,
            };
        }

        let mut final_qty: std::collections::HashMap<u64, (f64, f64)> =
            std::collections::HashMap::with_capacity(updates.len());
        for &(upx, uqty) in updates {
            if !upx.is_finite() || upx <= 0.0 || !uqty.is_finite() || uqty < 0.0 {
                continue;
            }
            final_qty.insert(upx.to_bits(), (upx, uqty));
        }
        let best_existing = if mutated_existing {
            self.levels
                .iter()
                .find(|&&(px, _)| final_qty.get(&px.to_bits()).is_none_or(|&(_, q)| q > 0.0))
                .map(|&(px, _)| px)
        } else {
            self.levels.first().map(|&(px, _)| px)
        };
        let mut best_pos_update: Option<f64> = None;
        for &(upx, uqty) in final_qty.values() {
            if uqty > 0.0 && best_pos_update.is_none_or(|b| is_better(upx, b)) {
                best_pos_update = Some(upx);
            }
        }
        match (best_existing, best_pos_update) {
            (Some(e), Some(u)) => Some(if is_better(u, e) { u } else { e }),
            (Some(e), None) => Some(e),
            (None, Some(u)) => Some(u),
            (None, None) => None,
        }
    }

    fn apply(&mut self, levels: &[(f64, f64)]) {
        // Maintain sorted order incrementally via binary search (O(log N)
        // lookup, zero full-book re-sort on Lighter deltas).
        for &(px, qty) in levels {
            if !px.is_finite() || px <= 0.0 || !qty.is_finite() || qty < 0.0 {
                continue;
            }
            let res = if self.desc {
                self.levels.binary_search_by(|(p, _)| px.total_cmp(p))
            } else {
                self.levels.binary_search_by(|(p, _)| p.total_cmp(&px))
            };
            match res {
                Ok(pos) => {
                    if qty == 0.0 {
                        self.levels.remove(pos);
                    } else {
                        self.levels[pos].1 = qty;
                    }
                }
                Err(pos) => {
                    if qty > 0.0 {
                        self.levels.insert(pos, (px, qty));
                    }
                }
            }
        }
        if self.levels.len() > MAX_BOOK_LEVELS {
            self.levels.truncate(MAX_BOOK_LEVELS);
        }
    }

    fn sort(&mut self) {
        if self.desc {
            self.levels.sort_by(|a, b| b.0.total_cmp(&a.0));
        } else {
            self.levels.sort_by(|a, b| a.0.total_cmp(&b.0));
        }
    }

    fn top(&self, depth: usize) -> Vec<PriceLevel> {
        self.levels
            .iter()
            .take(depth)
            .map(|&(p, q)| PriceLevel(p, q))
            .collect()
    }
}

/// Synchronization state of a local order book (N2): deltas arriving before
/// the initial snapshot or after `clear()` are discarded instead of creating
/// a fake single-level book.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncState {
    AwaitingSnapshot,
    Synced { last_nonce: Option<u64> },
}

/// Local order book for one market.
#[derive(Clone, Debug)]
pub struct BookState {
    bids: Side,
    asks: Side,
    sync: SyncState,
}

impl Default for BookState {
    fn default() -> Self {
        Self::new()
    }
}

impl BookState {
    pub fn new() -> Self {
        Self {
            bids: Side::new(true),
            asks: Side::new(false),
            sync: SyncState::AwaitingSnapshot,
        }
    }

    pub fn clear(&mut self) {
        self.bids.levels.clear();
        self.asks.levels.clear();
        self.sync = SyncState::AwaitingSnapshot;
    }

    pub fn is_synced(&self) -> bool {
        matches!(self.sync, SyncState::Synced { .. })
    }

    pub fn is_empty(&self) -> bool {
        self.bids.levels.is_empty() && self.asks.levels.is_empty()
    }

    /// Full-book frame (Hyperliquid l2Book): replace both sides.
    /// Validates `best_bid < best_ask` when both sides are non-empty; a crossed
    /// snapshot returns `Err(BookGap::Crossed)` without mutating `self`.
    pub fn apply_snapshot(
        &mut self,
        bids: &[(f64, f64)],
        asks: &[(f64, f64)],
    ) -> Result<(), BookGap> {
        self.apply_snapshot_with_nonce(None, bids, asks)
    }

    /// Incremental frame (Lighter order_book). Continuity is checked with
    /// `begin_nonce` (must equal previous frame's `nonce`) AND post-update
    /// book integrity (`best_bid < best_ask`). While `AwaitingSnapshot`, deltas
    /// are silently discarded without mutating the book. A nonce mismatch or
    /// crossed book while synced returns `Err(BookGap)` so the caller clears
    /// and resubscribes for a fresh snapshot.
    pub fn apply_delta(
        &mut self,
        bids: &[(f64, f64)],
        asks: &[(f64, f64)],
        begin_nonce: Option<u64>,
        nonce: Option<u64>,
    ) -> Result<(), BookGap> {
        let last_nonce = match self.sync {
            SyncState::AwaitingSnapshot => return Ok(()),
            SyncState::Synced { last_nonce } => last_nonce,
        };
        match (begin_nonce, last_nonce) {
            (Some(begin), Some(prev)) => {
                if begin != prev {
                    return Err(BookGap::NonceGap {
                        expected: prev,
                        got: begin,
                    });
                }
            }
            (None, Some(prev)) => {
                if let Some(end) = nonce {
                    return Err(BookGap::NonceGap {
                        expected: prev,
                        got: end,
                    });
                }
            }
            _ => {}
        }
        // Compute candidate best bid/ask with zero Vec cloning before mutating
        // `self` in place so a rejected `BookGap::Crossed` leaves the book and
        // `last_nonce` completely untouched.
        if let (Some(best_bid), Some(best_ask)) = (
            self.bids.candidate_best_after_delta(bids),
            self.asks.candidate_best_after_delta(asks),
        ) {
            if best_bid >= best_ask {
                return Err(BookGap::Crossed { best_bid, best_ask });
            }
        }
        self.bids.apply(bids);
        self.asks.apply(asks);
        if nonce.is_some() {
            self.sync = SyncState::Synced { last_nonce: nonce };
        }
        Ok(())
    }

    /// Snapshot frame with a nonce (Lighter resync): replace both sides
    /// and record the nonce as the new baseline. Validates `best_bid < best_ask`
    /// when both sides are non-empty; a crossed snapshot returns
    /// `Err(BookGap::Crossed)` without mutating `self`.
    pub fn apply_snapshot_with_nonce(
        &mut self,
        nonce: Option<u64>,
        bids: &[(f64, f64)],
        asks: &[(f64, f64)],
    ) -> Result<(), BookGap> {
        let mut next_bids = Side::new(true);
        let mut next_asks = Side::new(false);
        next_bids.replace(bids);
        next_asks.replace(asks);
        if let (Some(&(best_bid, _)), Some(&(best_ask, _))) =
            (next_bids.levels.first(), next_asks.levels.first())
        {
            if best_bid >= best_ask {
                return Err(BookGap::Crossed { best_bid, best_ask });
            }
        }
        self.bids = next_bids;
        self.asks = next_asks;
        self.sync = SyncState::Synced { last_nonce: nonce };
        Ok(())
    }

    pub fn to_book(&self, adapter_id: &str, symbol: &str, depth: usize, ts: i64) -> OrderBook {
        OrderBook {
            adapter_id: adapter_id.to_string(),
            symbol: symbol.to_string(),
            bids: self.bids.top(depth),
            asks: self.asks.top(depth),
            ts,
        }
    }
}

/// Incremental order-book integrity failure: either `begin_nonce` skipped
/// past the previous frame's `nonce`, or a stale level caused `best_bid >= best_ask`.
#[derive(Clone, Debug, PartialEq)]
pub enum BookGap {
    NonceGap { expected: u64, got: u64 },
    Crossed { best_bid: f64, best_ask: f64 },
}

impl std::fmt::Display for BookGap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BookGap::NonceGap { expected, got } => write!(
                f,
                "order book nonce gap: expected begin_nonce == {}, got {}",
                expected, got
            ),
            BookGap::Crossed { best_bid, best_ask } => write!(
                f,
                "order book crossed: best_bid {} >= best_ask {}",
                best_bid, best_ask
            ),
        }
    }
}

impl std::error::Error for BookGap {}

const QTY_EPS: f64 = 1e-12;

/// Strict volume-weighted average price to execute `qty` across sorted book levels
/// (`(price, size)` ascending for asks, descending for bids).
/// Returns `None` if `qty <= 0.0`, non-finite, or book depth is insufficient (`remaining > 1e-12`).
pub fn strict_vwap_for_qty(levels: &[(f64, f64)], qty: f64) -> Option<f64> {
    if !qty.is_finite() || qty <= QTY_EPS {
        return None;
    }
    let mut remaining = qty;
    let mut notional = 0.0_f64;

    for &(px, sz) in levels {
        if !px.is_finite() || !sz.is_finite() || px <= 0.0 || sz <= 0.0 {
            continue;
        }
        let take = remaining.min(sz);
        notional += take * px;
        remaining -= take;
        if remaining <= QTY_EPS {
            let vwap = notional / qty;
            return vwap.is_finite().then_some(vwap);
        }
    }
    None
}

/// Signed basis in bps between `short_px` (sell leg) and `long_px` (buy leg):
/// positive means selling higher than buying.
pub fn basis_bps(long_px: f64, short_px: f64) -> Option<f64> {
    if !long_px.is_finite() || !short_px.is_finite() || long_px <= 0.0 || short_px <= 0.0 {
        return None;
    }
    let mid = 0.5 * (long_px + short_px);
    if !mid.is_finite() || mid <= 0.0 {
        return None;
    }
    let bps = ((short_px - long_px) / mid) * 10_000.0;
    bps.is_finite().then_some(bps)
}

/// Round-trip spread + slippage cost in bps for entering and exiting `qty` on a two-venue pair.
/// Returns `None` if any side lacks depth for `qty`.
pub fn round_trip_cost_bps(
    long_asks: &[(f64, f64)],
    long_bids: &[(f64, f64)],
    short_asks: &[(f64, f64)],
    short_bids: &[(f64, f64)],
    qty: f64,
) -> Option<f64> {
    let long_buy = strict_vwap_for_qty(long_asks, qty)?;
    let long_sell = strict_vwap_for_qty(long_bids, qty)?;
    let short_buy = strict_vwap_for_qty(short_asks, qty)?;
    let short_sell = strict_vwap_for_qty(short_bids, qty)?;
    let mid4 = 0.25 * (long_buy + long_sell + short_buy + short_sell);
    if !mid4.is_finite() || mid4 <= 0.0 {
        return None;
    }
    let cost = (((long_buy - long_sell) + (short_buy - short_sell)) / mid4) * 10_000.0;
    cost.is_finite().then_some(cost)
}

/// Executable basis in bps using actual top-of-book taker prices (`long_ask` to buy,
/// `short_bid` to sell): positive means selling higher than buying.
pub fn executable_bbo_basis_bps(
    long_asks: &[(f64, f64)],
    short_bids: &[(f64, f64)],
) -> Option<f64> {
    let long_ask = long_asks.first().map(|l| l.0)?;
    let short_bid = short_bids.first().map(|l| l.0)?;
    basis_bps(long_ask, short_bid)
}

/// Role-aware round-trip execution depth cost `(effective_depth_bps, stress_4x_depth_bps)` for `qty`.
///
/// - `stress_4x_depth_bps` is always the worst-case 4x Taker L2 sweep cost (used for corridor solvency).
/// - `effective_depth_bps` prices Taker legs at exact L2 VWAP round-trip cost, and Maker legs at a
///   realistic fallback + adverse-selection expectation (`p_fb = 0.25` taker fallback + `0.75` passive
///   adverse-selection reserve bounded in `[0.30, 1.50] bps` per leg).
/// - When both legs are flagged as Maker (`BothMaker`), one leg fills passively and the other hedges
///   as Taker, priced conservatively as `0.70 * max(leg_a_taker, leg_b_taker) + 0.30 * min(...)`.
///
/// Expected probability that a resting Maker leg falls back to Taker IOC.
pub const MAKER_FALLBACK_PROB: f64 = 0.25;

pub fn role_aware_depth_cost_bps(
    long_asks: &[(f64, f64)],
    long_bids: &[(f64, f64)],
    short_asks: &[(f64, f64)],
    short_bids: &[(f64, f64)],
    qty: f64,
    long_is_maker: bool,
    short_is_maker: bool,
) -> Option<(f64, f64)> {
    let long_buy = strict_vwap_for_qty(long_asks, qty)?;
    let long_sell = strict_vwap_for_qty(long_bids, qty)?;
    let short_buy = strict_vwap_for_qty(short_asks, qty)?;
    let short_sell = strict_vwap_for_qty(short_bids, qty)?;
    let mid4 = 0.25 * (long_buy + long_sell + short_buy + short_sell);
    if !mid4.is_finite() || mid4 <= 0.0 {
        return None;
    }
    let long_taker_bps = ((long_buy - long_sell).max(0.0) / mid4) * 10_000.0;
    let short_taker_bps = ((short_buy - short_sell).max(0.0) / mid4) * 10_000.0;
    let stress_4x = long_taker_bps + short_taker_bps;
    if !stress_4x.is_finite() {
        return None;
    }

    let top_spread_bps = |asks: &[(f64, f64)], bids: &[(f64, f64)]| -> f64 {
        match (asks.first(), bids.first()) {
            (Some(&(a, _)), Some(&(b, _))) if a > b && b > 0.0 => {
                ((a - b) / (0.5 * (a + b))) * 10_000.0
            }
            _ => 0.0,
        }
    };
    let maker_leg_cost = |taker_bps: f64, top_sp: f64| -> f64 {
        let p_fb = MAKER_FALLBACK_PROB;
        let adv_reserve = (0.25 * top_sp).clamp(0.30, 1.50);
        // Never exceed full taker crossing cost on ultra-tight books.
        (p_fb * taker_bps + (1.0 - p_fb) * adv_reserve).min(taker_bps)
    };

    let long_top = top_spread_bps(long_asks, long_bids);
    let short_top = top_spread_bps(short_asks, short_bids);

    let effective = match (long_is_maker, short_is_maker) {
        (false, false) => stress_4x,
        (true, false) => maker_leg_cost(long_taker_bps, long_top) + short_taker_bps,
        (false, true) => long_taker_bps + maker_leg_cost(short_taker_bps, short_top),
        (true, true) => {
            // BothMaker executes as 1 Maker + 1 Taker hedge; weight conservatively toward the
            // thinner/wider leg (0.7 * max + 0.3 * min) where passive fill systematically fails.
            let c1 = maker_leg_cost(long_taker_bps, long_top) + short_taker_bps;
            let c2 = long_taker_bps + maker_leg_cost(short_taker_bps, short_top);
            0.7 * c1.max(c2) + 0.3 * c1.min(c2)
        }
    };
    effective.is_finite().then_some((effective, stress_4x))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> BookState {
        BookState::new()
    }

    #[test]
    fn snapshot_sorts_best_first() {
        let mut b = state();
        b.apply_snapshot(&[(100.0, 1.0), (99.5, 2.0)], &[(101.0, 1.0), (100.5, 3.0)])
            .expect("snapshot");
        let book = b.to_book("hl", "BTC", 10, 0);
        assert_eq!(book.bids[0].0, 100.0);
        assert_eq!(book.asks[0].0, 100.5);
    }

    #[test]
    fn delta_upserts_and_removes_zero_qty() {
        let mut b = state();
        b.apply_snapshot_with_nonce(Some(10), &[(100.0, 1.0)], &[(101.0, 1.0)])
            .expect("snapshot");
        b.apply_delta(
            &[(100.0, 0.0), (99.0, 5.0)],
            &[(101.0, 2.0)],
            Some(10),
            Some(12),
        )
        .expect("delta");
        let book = b.to_book("li", "BTC-USDC", 10, 0);
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.bids[0].0, 99.0);
        assert_eq!(book.asks[0].1, 2.0);
    }

    #[test]
    fn delta_rejects_nonce_gap() {
        let mut b = state();
        b.apply_snapshot_with_nonce(Some(10), &[], &[])
            .expect("snapshot");
        assert!(b.apply_delta(&[], &[], Some(9), Some(11)).is_err());
        assert!(b.apply_delta(&[], &[], Some(10), Some(11)).is_ok());
        // After the accepted frame the baseline is its nonce (11).
        assert!(b.apply_delta(&[], &[], Some(10), Some(12)).is_err());
        assert!(b.apply_delta(&[], &[], Some(11), Some(12)).is_ok());
    }

    #[test]
    fn clear_resets_nonce_baseline() {
        let mut b = state();
        b.apply_snapshot_with_nonce(Some(10), &[(100.0, 1.0)], &[])
            .expect("snapshot");
        b.clear();
        assert!(b.is_empty());
        assert!(b
            .apply_delta(&[(100.0, 1.0)], &[], Some(5), Some(6))
            .is_ok());
    }

    #[test]
    fn filters_non_finite_and_non_positive_levels() {
        let mut b = state();
        b.apply_snapshot(
            &[
                (f64::NAN, 1.0),
                (f64::INFINITY, 1.0),
                (-10.0, 1.0),
                (100.0, 0.0),
                (100.0, -2.0),
                (99.0, 2.5),
            ],
            &[(101.0, f64::NAN), (102.0, 1.5)],
        )
        .expect("snapshot");
        let book = b.to_book("hl", "BTC", 10, 0);
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.bids[0].0, 99.0);
        assert_eq!(book.asks.len(), 1);
        assert_eq!(book.asks[0].0, 102.0);

        // Delta ignores NaN / negative qty, removes on qty == 0.0.
        b.apply_delta(
            &[(f64::NAN, 1.0), (99.0, -1.0), (99.0, 0.0)],
            &[(103.0, f64::INFINITY)],
            None,
            None,
        )
        .expect("delta");
        let book2 = b.to_book("hl", "BTC", 10, 0);
        assert!(book2.bids.is_empty());
        assert_eq!(book2.asks.len(), 1);
    }

    #[test]
    fn delta_detects_crossed_book_even_when_nonce_is_contiguous() {
        let mut b = state();
        b.apply_snapshot_with_nonce(Some(10), &[(100.0, 1.0)], &[(101.0, 1.0)])
            .expect("snapshot");
        // Server pushes a lower ask (99.5) without deleting stale bid (100.0).
        let err = b
            .apply_delta(&[], &[(99.5, 2.0)], Some(10), Some(11))
            .expect_err("crossed book must trigger resync");
        assert_eq!(
            err,
            BookGap::Crossed {
                best_bid: 100.0,
                best_ask: 99.5
            }
        );
    }

    #[test]
    fn snapshot_deduplicates_identical_prices_keeping_last_valid_nonzero() {
        let mut b = state();
        b.apply_snapshot(
            &[
                (100.0, 1.0),
                (100.0, 4.5),
                (100.0, 0.0),
                (99.0, 2.0),
                (99.0, 3.0),
            ],
            &[(101.0, 2.0), (101.0, 6.0), (102.0, 1.5)],
        )
        .expect("snapshot");
        let book = b.to_book("hl", "BTC", 10, 0);
        assert_eq!(book.bids.len(), 2);
        assert_eq!((book.bids[0].0, book.bids[0].1), (100.0, 4.5));
        assert_eq!((book.bids[1].0, book.bids[1].1), (99.0, 3.0));
        assert_eq!(book.asks.len(), 2);
        assert_eq!((book.asks[0].0, book.asks[0].1), (101.0, 6.0));
        assert_eq!((book.asks[1].0, book.asks[1].1), (102.0, 1.5));

        // Deleting 100.0 and 101.0 must not expose any ghost duplicate level.
        b.apply_delta(&[(100.0, 0.0)], &[(101.0, 0.0)], None, None)
            .expect("delete");
        let after = b.to_book("hl", "BTC", 10, 0);
        assert_eq!(after.bids.len(), 1);
        assert_eq!(after.bids[0].0, 99.0);
        assert_eq!(after.asks.len(), 1);
        assert_eq!(after.asks[0].0, 102.0);
    }

    #[test]
    fn delta_rejects_missing_begin_nonce_when_synced_with_nonce() {
        let mut b = state();
        b.apply_snapshot_with_nonce(Some(10), &[(100.0, 1.0)], &[(101.0, 1.0)])
            .expect("snapshot");
        let err = b
            .apply_delta(&[(99.0, 2.0)], &[], None, Some(15))
            .expect_err("missing begin_nonce must not silently advance last_nonce");
        assert_eq!(
            err,
            BookGap::NonceGap {
                expected: 10,
                got: 15,
            }
        );
        // Book and nonce baseline (10) must remain intact.
        let snap = b.to_book("li", "BTC", 10, 0);
        assert_eq!(snap.bids.len(), 1);
        assert_eq!(snap.bids[0].0, 100.0);
        assert!(b
            .apply_delta(&[(99.0, 2.0)], &[], Some(10), Some(11))
            .is_ok());
    }

    #[test]
    fn delta_crossed_error_leaves_book_and_nonce_untouched() {
        let mut b = state();
        b.apply_snapshot_with_nonce(Some(10), &[(100.0, 1.0)], &[(101.0, 1.0)])
            .expect("snapshot");
        let err = b
            .apply_delta(&[(99.0, 5.0)], &[(99.5, 2.0)], Some(10), Some(11))
            .expect_err("crossed delta must fail");
        assert_eq!(
            err,
            BookGap::Crossed {
                best_bid: 100.0,
                best_ask: 99.5,
            }
        );
        // Existing levels must be completely unchanged.
        let snap = b.to_book("li", "BTC", 10, 0);
        assert_eq!(snap.bids.len(), 1);
        assert_eq!((snap.bids[0].0, snap.bids[0].1), (100.0, 1.0));
        assert_eq!(snap.asks.len(), 1);
        assert_eq!((snap.asks[0].0, snap.asks[0].1), (101.0, 1.0));
        // Baseline nonce must still be 10, not 11.
        assert!(b.apply_delta(&[], &[], Some(11), Some(12)).is_err());
        assert!(b
            .apply_delta(&[(99.0, 5.0)], &[], Some(10), Some(11))
            .is_ok());
    }

    #[test]
    fn snapshot_rejects_crossed_book_and_preserves_prior_state() {
        // Fresh AwaitingSnapshot state stays unsynced and empty on a crossed snapshot.
        let mut fresh = state();
        let err = fresh
            .apply_snapshot(&[(101.0, 1.0)], &[(100.5, 1.0)])
            .expect_err("crossed snapshot must fail");
        assert_eq!(
            err,
            BookGap::Crossed {
                best_bid: 101.0,
                best_ask: 100.5,
            }
        );
        assert!(!fresh.is_synced());
        assert!(fresh.is_empty());

        // Seeded synced state keeps prior levels and nonce when a crossed snapshot arrives.
        let mut b = state();
        b.apply_snapshot_with_nonce(Some(42), &[(100.0, 2.0)], &[(101.0, 3.0)])
            .expect("valid initial snapshot");

        // Strictly crossed (best_bid > best_ask).
        let err_gt = b
            .apply_snapshot_with_nonce(Some(99), &[(105.0, 1.0)], &[(104.0, 1.0)])
            .expect_err("best_bid > best_ask must fail");
        assert_eq!(
            err_gt,
            BookGap::Crossed {
                best_bid: 105.0,
                best_ask: 104.0,
            }
        );

        // Locked book (best_bid == best_ask).
        let err_eq = b
            .apply_snapshot(&[(102.0, 1.0)], &[(102.0, 1.0)])
            .expect_err("best_bid == best_ask must fail");
        assert_eq!(
            err_eq,
            BookGap::Crossed {
                best_bid: 102.0,
                best_ask: 102.0,
            }
        );

        // Prior book levels and nonce baseline (42) remain completely intact.
        let snap = b.to_book("li", "BTC", 10, 0);
        assert_eq!(snap.bids.len(), 1);
        assert_eq!((snap.bids[0].0, snap.bids[0].1), (100.0, 2.0));
        assert_eq!(snap.asks.len(), 1);
        assert_eq!((snap.asks[0].0, snap.asks[0].1), (101.0, 3.0));
        assert!(b.apply_delta(&[], &[], Some(99), Some(100)).is_err());
        assert!(b.apply_delta(&[], &[], Some(42), Some(43)).is_ok());
    }

    #[test]
    fn candidate_best_after_delta_stack_scan_matches_hashmap_and_handles_last_write_wins() {
        let mut bids = Side::new(true);
        bids.replace(&[(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)]);
        let mut asks = Side::new(false);
        asks.replace(&[(101.0, 1.0), (102.0, 2.0), (103.0, 3.0)]);

        // Small batch (<= 16): intra-batch add-then-delete + delete top + re-add.
        let small_bids = [
            (100.0, 0.0),      // delete top
            (105.0, 1.0),      // add better
            (105.0, 0.0),      // delete it again (last-write-wins)
            (f64::NAN, 1.0),   // invalid
            (99.5, -1.0),      // invalid
            (99.0, 0.0),       // delete second
            (99.0, 4.0),       // re-add second (last-write-wins)
        ];
        assert_eq!(bids.candidate_best_after_delta(&small_bids), Some(99.0));

        // Same logic padded past 16 entries with no-op invalid tuples -> HashMap fallback.
        let mut large_bids = small_bids.to_vec();
        while large_bids.len() <= 16 {
            large_bids.push((f64::NAN, 0.0));
        }
        assert_eq!(
            bids.candidate_best_after_delta(&small_bids),
            bids.candidate_best_after_delta(&large_bids)
        );

        // Delete all existing asks (<= 16 vs > 16).
        let del_all_asks = [(101.0, 0.0), (102.0, 0.0), (103.0, 0.0)];
        let mut large_del_asks = del_all_asks.to_vec();
        while large_del_asks.len() <= 16 {
            large_del_asks.push((-5.0, 0.0));
        }
        assert_eq!(asks.candidate_best_after_delta(&del_all_asks), None);
        assert_eq!(asks.candidate_best_after_delta(&large_del_asks), None);

        // Delete top ask and expose next existing level (102.0).
        let del_top_ask = [(101.0, 0.0), (100.5, 2.0), (100.5, 0.0)];
        assert_eq!(asks.candidate_best_after_delta(&del_top_ask), Some(102.0));
    }
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::{BookGap, BookState};

    proptest! {
        #[test]
        fn p20_book_state_random_snapshots_and_deltas_never_panic(
            snap_bids in prop::collection::vec((prop::num::f64::ANY, prop::num::f64::ANY), 0..20),
            snap_asks in prop::collection::vec((prop::num::f64::ANY, prop::num::f64::ANY), 0..20),
            delta_bids in prop::collection::vec((prop::num::f64::ANY, prop::num::f64::ANY), 0..20),
            delta_asks in prop::collection::vec((prop::num::f64::ANY, prop::num::f64::ANY), 0..20),
        ) {
            let mut book = BookState::new();
            let _ = book.apply_snapshot(&snap_bids, &snap_asks);
            let _ = book.apply_delta(&delta_bids, &delta_asks, None, None);
            let out = book.to_book("hl", "BTC", 20, 1);

            for w in out.bids.windows(2) {
                prop_assert!(w[0].0 >= w[1].0, "bids must be descending");
            }
            for w in out.asks.windows(2) {
                prop_assert!(w[0].0 <= w[1].0, "asks must be ascending");
            }
            for lvl in out.bids.iter().chain(out.asks.iter()) {
                prop_assert!(lvl.0.is_finite() && lvl.0 > 0.0);
                prop_assert!(lvl.1.is_finite() && lvl.1 > 0.0);
            }
        }

        #[test]
        fn p_n2_book_state_awaiting_snapshot_ignores_deltas(
            px in 1.0f64..100_000.0,
            qty in 0.001f64..100.0,
            nonce in 1u64..10_000,
        ) {
            let mut book = BookState::new();
            prop_assert!(!book.is_synced());
            prop_assert!(book.apply_delta(&[(px, qty)], &[(px + 1.0, qty)], Some(nonce), Some(nonce + 1)).is_ok());
            prop_assert!(book.is_empty());

            prop_assert!(book
                .apply_snapshot_with_nonce(Some(nonce), &[(px, qty)], &[(px + 1.0, qty)])
                .is_ok());
            prop_assert!(book.is_synced());
            prop_assert!(!book.is_empty());

            book.clear();
            prop_assert!(!book.is_synced());
            prop_assert!(book.is_empty());
            prop_assert!(book.apply_delta(&[(px, qty)], &[(px + 1.0, qty)], Some(nonce + 1), Some(nonce + 2)).is_ok());
            prop_assert!(book.is_empty());
        }

        #[test]
        fn prop_lighter_crossed_book_always_detected_and_capped(
            mid in 10.0f64..10_000.0,
            n_levels in 210usize..280,
            cross_bump in 0.0f64..5.0,
            nonce in 1u64..100_000,
        ) {
            let mut st = BookState::new();
            let bids: Vec<(f64, f64)> = (1..=n_levels)
                .map(|i| (mid - i as f64 * 0.01, 1.0))
                .collect();
            let asks: Vec<(f64, f64)> = (1..=n_levels)
                .map(|i| (mid + i as f64 * 0.01, 1.0))
                .collect();
            prop_assert!(st
                .apply_snapshot_with_nonce(Some(nonce), &bids, &asks)
                .is_ok());
            let snap = st.to_book("lighter", "BTC", 500, 1000);
            prop_assert!(snap.bids.len() <= 200, "bids exceeded 200 cap: {}", snap.bids.len());
            prop_assert!(snap.asks.len() <= 200, "asks exceeded 200 cap: {}", snap.asks.len());
            let best_ask = snap.asks[0].0;
            let res = st.apply_delta(
                &[(best_ask + cross_bump, 2.0)],
                &[],
                Some(nonce),
                Some(nonce + 1),
            );
            prop_assert!(
                matches!(res, Err(BookGap::Crossed { .. })),
                "contiguous delta crossing best_bid >= best_ask must return BookGap::Crossed, got {res:?}"
            );
            // Atomic rollback invariant: crossed delta leaves book and nonce untouched.
            let after = st.to_book("lighter", "BTC", 500, 1000);
            prop_assert_eq!(after.bids.len(), snap.bids.len());
            prop_assert_eq!(after.bids[0].0, snap.bids[0].0);
            prop_assert!(st.apply_delta(&[], &[], Some(nonce), Some(nonce + 1)).is_ok());
        }

        #[test]
        fn prop_snapshot_dedup_ensures_strictly_unique_prices(
            bid_ticks in prop::collection::vec((1u32..=20, 0.01f64..100.0), 0..40),
            ask_ticks in prop::collection::vec((21u32..=40, 0.01f64..100.0), 0..40),
        ) {
            let bids: Vec<(f64, f64)> = bid_ticks.into_iter().map(|(p, q)| (p as f64, q)).collect();
            let asks: Vec<(f64, f64)> = ask_ticks.into_iter().map(|(p, q)| (p as f64, q)).collect();
            let mut st = BookState::new();
            prop_assert!(st.apply_snapshot(&bids, &asks).is_ok());
            let out = st.to_book("hl", "BTC", 100, 1);
            for w in out.bids.windows(2) {
                prop_assert!(w[0].0 > w[1].0, "duplicate or unsorted bid prices: {} vs {}", w[0].0, w[1].0);
            }
            for w in out.asks.windows(2) {
                prop_assert!(w[0].0 < w[1].0, "duplicate or unsorted ask prices: {} vs {}", w[0].0, w[1].0);
            }
        }

        #[test]
        fn prop_crossed_snapshot_never_mutates_prior_state(
            bid in 10.0f64..10_000.0,
            spread in 0.01f64..100.0,
            cross_px in 10.0f64..10_000.0,
            cross_excess in 0.0f64..100.0,
            nonce in 1u64..100_000,
        ) {
            let mut st = BookState::new();
            let ask = bid + spread;
            prop_assert!(st
                .apply_snapshot_with_nonce(Some(nonce), &[(bid, 1.5)], &[(ask, 2.5)])
                .is_ok());
            let crossed_res = st.apply_snapshot_with_nonce(
                Some(nonce + 5),
                &[(cross_px + cross_excess, 1.0)],
                &[(cross_px, 1.0)],
            );
            let is_crossed = matches!(crossed_res, Err(BookGap::Crossed { .. }));
            prop_assert!(is_crossed);
            let snap = st.to_book("li", "BTC", 10, 0);
            prop_assert_eq!(snap.bids.len(), 1);
            prop_assert_eq!(snap.bids[0].0, bid);
            prop_assert_eq!(snap.asks.len(), 1);
            prop_assert_eq!(snap.asks[0].0, ask);
            prop_assert!(st.apply_delta(&[], &[], Some(nonce), Some(nonce + 1)).is_ok());
        }

        #[test]
        fn prop_intra_batch_add_then_delete_never_triggers_false_crossed(
            base_bid in 100.0f64..1000.0,
            spread in 1.0f64..5.0,
            offset in 0.0f64..10.0,
            nonce in 1u64..100_000,
        ) {
            let mut st = BookState::new();
            let ask = base_bid + spread;
            prop_assert!(st
                .apply_snapshot_with_nonce(Some(nonce), &[(base_bid, 2.0)], &[(ask, 2.0)])
                .is_ok());
            // Temporarily cross bid above ask, then delete it inside the SAME delta batch.
            let cross_bid = ask + offset;
            let res = st.apply_delta(
                &[(cross_bid, 1.0), (cross_bid, 0.0)],
                &[],
                Some(nonce),
                Some(nonce + 1),
            );
            prop_assert!(res.is_ok(), "intra-batch add-then-delete must not trigger Crossed: {res:?}");
            let out = st.to_book("li", "BTC", 10, 0);
            prop_assert_eq!(out.bids.len(), 1);
            prop_assert_eq!(out.bids[0].0, base_bid);
            prop_assert_eq!(out.asks[0].0, ask);
        }
    }

    #[test]
    fn slow_path_candidate_best_matches_naive_reference_with_deletes_and_adds() {
        let mut st = BookState::new();
        let bids: Vec<(f64, f64)> = (1..=200).map(|i| (1000.0 - i as f64, 1.0)).collect();
        let asks: Vec<(f64, f64)> = (1..=200).map(|i| (1000.0 + i as f64, 1.0)).collect();
        st.apply_snapshot_with_nonce(Some(1), &bids, &asks).expect("snap");
        // Delete top 3 bids, insert a higher non-crossing bid (999.5), update an ask to 0.0,
        // and add+delete a temporarily crossing bid (1005.0) in the same batch.
        let bid_updates = vec![
            (999.0, 0.0),
            (998.0, 0.0),
            (997.0, 0.0),
            (1005.0, 1.0),
            (1005.0, 0.0),
            (999.5, 3.0),
        ];
        let ask_updates = vec![(1001.0, 0.0), (1000.5, 2.0)];
        assert!(st.apply_delta(&bid_updates, &ask_updates, Some(1), Some(2)).is_ok());
        let out = st.to_book("li", "BTC", 5, 0);
        assert_eq!(out.bids[0].0, 999.5);
        assert_eq!(out.bids[0].1, 3.0);
        assert_eq!(out.bids[1].0, 996.0);
        assert_eq!(out.asks[0].0, 1000.5);
        assert_eq!(out.asks[1].0, 1002.0);
    }
}
