//! Pure in-memory order-book types and continuity state machine.
//!
//! No I/O, no timers — every transition is a pure function:
//! - Full-book snapshots (e.g. Hyperliquid `l2Book`): [`BookState::apply_snapshot`].
//! - Incremental deltas (e.g. Lighter `order_book`): [`BookState::apply_delta`],
//!   validating `begin_nonce` continuity and post-update integrity (`best_bid < best_ask`).

use serde::{Deserialize, Serialize};

/// One price level of an order book: `[price, quantity]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PriceLevel(pub f64, pub f64);

/// Full order-book snapshot for one market (top levels only, best first).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderBook {
    pub adapter_id: String,
    pub symbol: String,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
    pub ts: i64,
}

/// Maximum price levels retained per side to prevent unbounded stale-level buildup.
const MAX_BOOK_LEVELS: usize = 200;

/// One side of the book, kept sorted best-first after every mutation.
#[derive(Clone, Debug, Default)]
struct Side {
    /// `(price, qty)`, sorted best-first (bids desc, asks asc).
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
        let already_sorted = if self.desc {
            self.levels
                .windows(2)
                .all(|w| w[0].0.total_cmp(&w[1].0).is_ge())
        } else {
            self.levels
                .windows(2)
                .all(|w| w[0].0.total_cmp(&w[1].0).is_le())
        };
        if !already_sorted {
            self.sort();
        }
        if self.levels.len() > MAX_BOOK_LEVELS {
            self.levels.truncate(MAX_BOOK_LEVELS);
        }
    }

    fn apply(&mut self, levels: &[(f64, f64)]) {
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

/// Synchronization state of a local order book: deltas arriving before the
/// initial snapshot or after [`BookState::clear`] are discarded.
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

    /// Full-book frame (e.g. Hyperliquid `l2Book`): replace both sides.
    pub fn apply_snapshot(&mut self, bids: &[(f64, f64)], asks: &[(f64, f64)]) {
        self.bids.replace(bids);
        self.asks.replace(asks);
        self.sync = SyncState::Synced { last_nonce: None };
    }

    /// Incremental frame (e.g. Lighter `order_book`). Validates `begin_nonce`
    /// continuity and post-update integrity (`best_bid < best_ask`).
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
        if let (Some(begin), Some(prev)) = (begin_nonce, last_nonce)
            && begin != prev
        {
            return Err(BookGap::NonceGap {
                expected: prev,
                got: begin,
            });
        }
        self.bids.apply(bids);
        self.asks.apply(asks);
        if nonce.is_some() {
            self.sync = SyncState::Synced { last_nonce: nonce };
        }
        if let (Some(&(best_bid, _)), Some(&(best_ask, _))) =
            (self.bids.levels.first(), self.asks.levels.first())
            && best_bid >= best_ask
        {
            return Err(BookGap::Crossed { best_bid, best_ask });
        }
        Ok(())
    }

    /// Snapshot frame with a nonce (e.g. Lighter resync): replace both sides
    /// and record the nonce as the new baseline.
    pub fn apply_snapshot_with_nonce(
        &mut self,
        nonce: Option<u64>,
        bids: &[(f64, f64)],
        asks: &[(f64, f64)],
    ) {
        self.bids.replace(bids);
        self.asks.replace(asks);
        self.sync = SyncState::Synced { last_nonce: nonce };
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
                "order book nonce gap: expected begin_nonce == {expected}, got {got}"
            ),
            BookGap::Crossed { best_bid, best_ask } => write!(
                f,
                "order book crossed: best_bid {best_bid} >= best_ask {best_ask}"
            ),
        }
    }
}

impl std::error::Error for BookGap {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_sorts_best_first() {
        let mut b = BookState::new();
        b.apply_snapshot(&[(99.5, 2.0), (100.0, 1.0)], &[(101.0, 1.0), (100.5, 3.0)]);
        let book = b.to_book("hyperliquid", "BTC", 10, 0);
        assert_eq!(book.bids[0].0, 100.0);
        assert_eq!(book.asks[0].0, 100.5);
    }

    #[test]
    fn delta_upserts_and_removes_zero_qty() {
        let mut b = BookState::new();
        b.apply_snapshot_with_nonce(Some(10), &[(100.0, 1.0)], &[(101.0, 1.0)]);
        b.apply_delta(
            &[(100.0, 0.0), (99.0, 5.0)],
            &[(101.0, 2.0)],
            Some(10),
            Some(12),
        )
        .expect("delta");
        let book = b.to_book("lighter", "BTC/USDC", 10, 0);
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.bids[0].0, 99.0);
        assert_eq!(book.asks[0].1, 2.0);
    }

    #[test]
    fn delta_rejects_nonce_gap() {
        let mut b = BookState::new();
        b.apply_snapshot_with_nonce(Some(10), &[], &[]);
        assert!(b.apply_delta(&[], &[], Some(9), Some(11)).is_err());
        assert!(b.apply_delta(&[], &[], Some(10), Some(11)).is_ok());
        assert!(b.apply_delta(&[], &[], Some(10), Some(12)).is_err());
        assert!(b.apply_delta(&[], &[], Some(11), Some(12)).is_ok());
    }

    #[test]
    fn clear_resets_to_awaiting_snapshot() {
        let mut b = BookState::new();
        b.apply_snapshot_with_nonce(Some(10), &[(100.0, 1.0)], &[]);
        assert!(b.is_synced());
        b.clear();
        assert!(!b.is_synced());
        assert!(b.is_empty());
        // Deltas while awaiting snapshot are ignored without mutating.
        assert!(
            b.apply_delta(&[(100.0, 1.0)], &[], Some(5), Some(6))
                .is_ok()
        );
        assert!(b.is_empty());
    }

    #[test]
    fn filters_non_finite_and_non_positive_levels() {
        let mut b = BookState::new();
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
        );
        let book = b.to_book("hyperliquid", "BTC", 10, 0);
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.bids[0].0, 99.0);
        assert_eq!(book.asks.len(), 1);
        assert_eq!(book.asks[0].0, 102.0);
    }

    #[test]
    fn delta_detects_crossed_book() {
        let mut b = BookState::new();
        b.apply_snapshot_with_nonce(Some(10), &[(100.0, 1.0)], &[(101.0, 1.0)]);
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
}
