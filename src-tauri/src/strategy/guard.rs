//! Low-level read-only helpers for strategy modules.
//!
//! Each strategy (`spread`, `rotation`) owns its own independent readiness gate,
//! auto-pool, signal, execution, and exposure policy so editing one strategy
//! can never affect another.

use std::sync::Arc;

use crate::core::types::{AccountLive, OrderBook};
use crate::execution::ExecDeps;

use super::LegRef;

/// One side of the book the evaluator reads: levels best-first plus
/// the receipt time of the last frame.
#[derive(Clone, Debug)]
pub struct BookSnapshot {
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
    pub last_update_ms: i64,
}

impl BookSnapshot {
    pub fn from_order_book_with_ts(book: &OrderBook, last_update_ms: i64) -> Self {
        Self {
            bids: book.bids.iter().map(|l| (l.0, l.1)).collect(),
            asks: book.asks.iter().map(|l| (l.0, l.1)).collect(),
            last_update_ms,
        }
    }

    pub fn best_bid(&self) -> Option<f64> {
        self.bids.first().map(|l| l.0)
    }

    pub fn best_ask(&self) -> Option<f64> {
        self.asks.first().map(|l| l.0)
    }

    pub fn mid(&self) -> Option<f64> {
        match (self.best_bid(), self.best_ask()) {
            (Some(b), Some(a)) if b > 0.0 && a > 0.0 => Some(0.5 * (b + a)),
            (Some(b), None) if b > 0.0 => Some(b),
            (None, Some(a)) if a > 0.0 => Some(a),
            _ => None,
        }
    }
}

/// Static contract facts the evaluator needs, from the catalog row.
/// `None` when the row has no usable step — without a step the
/// quantity cannot be aligned, so the runner skips the round.
#[derive(Clone, Debug)]
pub struct MarketSpec {
    pub tick_size: f64,
    pub step_size: f64,
    pub min_notional: Option<f64>,
}


/// A book older than this (when connection has no heartbeat) is stale (10s).
pub const BOOK_STALE_MS: i64 = 10_000;
/// Fresh Unresolved orders younger than this block new strategy fires.
pub const UNRESOLVED_GATE_MS: i64 = 60_000;

/// Effective freshness timestamp `max(book.ts, stream.last_update_at)` so
/// quiet-venue heartbeats stay preserved inside `BookSnapshot`.
pub fn effective_book_ts(exec: &ExecDeps, leg: &LegRef, book: &OrderBook) -> i64 {
    exec.streams
        .last_update_at(&(leg.exchange_id.clone(), leg.symbol.clone()))
        .map(|alive| book.ts.max(alive))
        .unwrap_or(book.ts)
}

/// Freshness and structural sanity check for one leg:
/// fails closed on empty, non-finite, non-positive, or crossed books, and
/// enforces two-tier stream freshness (`STREAM_STALE_MS` / `SYMBOL_QUIET_MAX_MS`).
pub fn book_is_fresh(exec: &ExecDeps, leg: &LegRef, book: &OrderBook, now: i64) -> bool {
    let (Some(bid_lvl), Some(ask_lvl)) = (book.bids.first(), book.asks.first()) else {
        return false;
    };
    let (bid, ask) = (bid_lvl.0, ask_lvl.0);
    if !bid.is_finite() || !ask.is_finite() || bid <= 0.0 || bid >= ask {
        return false;
    }
    exec.streams
        .is_fresh_at(&(leg.exchange_id.clone(), leg.symbol.clone()), Some(book.ts), now)
}

/// Strict entry-only freshness check for one leg:
/// enforces finite/positive/uncrossed BBO plus 10s per-symbol freshness (no 60s quiet bypass).
pub fn book_is_fresh_for_entry(exec: &ExecDeps, leg: &LegRef, book: &OrderBook, now: i64) -> bool {
    let (Some(bid_lvl), Some(ask_lvl)) = (book.bids.first(), book.asks.first()) else {
        return false;
    };
    let (bid, ask) = (bid_lvl.0, ask_lvl.0);
    if !bid.is_finite() || !ask.is_finite() || bid <= 0.0 || bid >= ask {
        return false;
    }
    exec.streams
        .is_entry_fresh_at(&(leg.exchange_id.clone(), leg.symbol.clone()), Some(book.ts), now)
}

/// Verified inputs for one strategy evaluation round.
pub struct ReadyContext {
    pub book_a: Arc<OrderBook>,
    pub book_b: Arc<OrderBook>,
    pub live_a: AccountLive,
    pub live_b: AccountLive,
    pub spec_a: MarketSpec,
    pub spec_b: MarketSpec,
}

/// Outcome of a strategy's independent readiness check.
pub enum ReadyResult {
    Ready(Box<ReadyContext>),
    RecordOnly {
        book_a: Arc<OrderBook>,
        book_b: Arc<OrderBook>,
    },
    Skip(String),
}

pub fn find_book(exec: &ExecDeps, leg: &LegRef) -> Option<Arc<OrderBook>> {
    exec.bus.get_book(&leg.exchange_id, &leg.symbol)
}

pub fn live_of(exec: &ExecDeps, account_id: &str) -> Option<AccountLive> {
    exec.sync.get_live(account_id)
}

/// Signed net position of one symbol in a live snapshot (long +, short -).
pub fn net_qty(live: &AccountLive, symbol: &str) -> f64 {
    live.positions
        .iter()
        .filter(|p| p.symbol.eq_ignore_ascii_case(symbol))
        .map(|p| if p.side == "short" { -p.qty } else { p.qty })
        .sum()
}

pub fn spec_for(exec: &ExecDeps, leg: &LegRef) -> Option<MarketSpec> {
    let ins = exec.catalog.get_exact(&leg.exchange_id, &leg.symbol)?;
    let step = ins.step_size.filter(|s| *s > 0.0)?;
    Some(MarketSpec {
        tick_size: ins.tick_size.unwrap_or(0.0),
        step_size: step,
        min_notional: ins.min_notional,
    })
}

/// True while this instance has a non-terminal, non-trigger order in flight (O(1) scan).
pub fn has_inflight_order(exec: &ExecDeps, inst_id: &str) -> bool {
    let origin = format!("strategy:{inst_id}");
    exec.orders.has_active_for_origin(&origin)
}

/// First Unresolved strategy order younger than 60s, with its age in seconds.
pub fn fresh_unresolved(exec: &ExecDeps, inst_id: &str, now: i64) -> Option<(String, u64)> {
    let origin = format!("strategy:{inst_id}");
    exec.orders
        .fresh_unresolved_for_origin(&origin, now, UNRESOLVED_GATE_MS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::util::now_ms;
    use crate::strategy::{spread, testkit, StrategyInstance};

    fn setup(now: i64) -> (ExecDeps, StrategyInstance) {
        let env = testkit::pair_env(now, testkit::input());
        (env.exec, env.instance)
    }

    #[test]
    fn independent_engines_block_degraded_cold_start_and_allow_connected_live() {
        let now = now_ms();
        let (exec, mut inst) = setup(now);

        assert!(matches!(
            spread::engine::check_ready(&exec, &inst, now, None),
            ReadyResult::Ready(_)
        ));

        // Even 8s after last live.ts, connected + !degraded + ts > 0 stays Ready
        // (no redundant 5s position staleness gate in strategy layer).
        assert!(matches!(
            spread::engine::check_ready(&exec, &inst, now + 8_000, None),
            ReadyResult::Ready(_)
        ));

        inst.record_only = true;
        assert!(matches!(
            spread::engine::check_ready(&exec, &inst, now, None),
            ReadyResult::RecordOnly { .. }
        ));
        inst.record_only = false;

        // Cold-start (ts == 0, no initial authoritative REST sync yet) must skip.
        {
            let map = exec.sync.live_map();
            map.write().unwrap().get_mut(&inst.leg_a.account_id).unwrap().ts = 0;
        }
        assert!(matches!(
            spread::engine::check_ready(&exec, &inst, now, None),
            ReadyResult::Skip(_)
        ));

        // Degraded channel (NaN) must skip.
        {
            let map = exec.sync.live_map();
            let mut m = map.write().unwrap();
            let l = m.get_mut(&inst.leg_a.account_id).unwrap();
            l.ts = now;
            l.degraded = true;
        }
        assert!(matches!(
            spread::engine::check_ready(&exec, &inst, now, None),
            ReadyResult::Skip(_)
        ));
    }

    #[test]
    fn degraded_connected_account_allows_check_ready_when_holding_position() {
        use crate::core::types::LivePosition;

        let now = now_ms();
        let (exec, inst) = setup(now);

        {
            let map = exec.sync.live_map();
            let mut m = map.write().unwrap();
            let l = m.get_mut(&inst.leg_a.account_id).unwrap();
            l.ts = now;
            l.status = "connected".to_string();
            l.degraded = true;
            l.positions.push(LivePosition {
                symbol: inst.leg_a.symbol.clone(),
                side: "long".to_string(),
                qty: 1.0,
                entry_price: 100.0,
                mark_price: 100.0,
                unrealized_pnl: 0.0,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: Some(1.0),
                cum_funding_usd: None,
            });
        }

        // Connected + ts > 0 + degraded WITH an open position must pass check_ready
        // so the engine can still execute closing/reducing orders.
        assert!(matches!(
            spread::engine::check_ready(&exec, &inst, now, None),
            ReadyResult::Ready(_)
        ));

        // Disconnected with open position must still skip the round.
        {
            let map = exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.get_mut(&inst.leg_a.account_id).unwrap().status = "disconnected".to_string();
        }
        assert!(matches!(
            spread::engine::check_ready(&exec, &inst, now, None),
            ReadyResult::Skip(_)
        ));
    }

    #[test]
    fn book_is_fresh_fails_closed_on_empty_crossed_invalid_and_stalled_books() {
        use crate::core::types::PriceLevel;

        let now = now_ms();
        let (exec, inst) = setup(now);
        let leg = &inst.leg_a;
        let mk = |bids: Vec<PriceLevel>, asks: Vec<PriceLevel>, ts: i64| OrderBook {
            adapter_id: leg.exchange_id.clone(),
            symbol: leg.symbol.clone(),
            bids,
            asks,
            ts,
        };

        // Valid fresh book passes.
        let valid = mk(vec![PriceLevel(100.0, 1.0)], vec![PriceLevel(100.5, 1.0)], now);
        assert!(book_is_fresh(&exec, leg, &valid, now));

        // Empty bids or asks fail closed.
        let empty_bids = mk(vec![], vec![PriceLevel(100.5, 1.0)], now);
        assert!(!book_is_fresh(&exec, leg, &empty_bids, now));
        let empty_asks = mk(vec![PriceLevel(100.0, 1.0)], vec![], now);
        assert!(!book_is_fresh(&exec, leg, &empty_asks, now));

        // Crossed (bid == ask or bid > ask) fails closed.
        let locked = mk(vec![PriceLevel(100.0, 1.0)], vec![PriceLevel(100.0, 1.0)], now);
        assert!(!book_is_fresh(&exec, leg, &locked, now));
        let crossed = mk(vec![PriceLevel(101.0, 1.0)], vec![PriceLevel(100.0, 1.0)], now);
        assert!(!book_is_fresh(&exec, leg, &crossed, now));

        // Non-positive or non-finite prices fail closed.
        let zero_bid = mk(vec![PriceLevel(0.0, 1.0)], vec![PriceLevel(100.0, 1.0)], now);
        assert!(!book_is_fresh(&exec, leg, &zero_bid, now));
        let nan_ask = mk(vec![PriceLevel(100.0, 1.0)], vec![PriceLevel(f64::NAN, 1.0)], now);
        assert!(!book_is_fresh(&exec, leg, &nan_ask, now));

        // Stalled book (> 10s without socket heartbeat) fails closed.
        let stale_no_hb = mk(
            vec![PriceLevel(100.0, 1.0)],
            vec![PriceLevel(100.5, 1.0)],
            now - 15_000,
        );
        assert!(!book_is_fresh(&exec, leg, &stale_no_hb, now));

        // Even with a fresh exchange socket heartbeat, a symbol stalled > 60s fails closed.
        exec.streams.touch_alive_all(&leg.exchange_id, &std::collections::HashSet::new());
        let quiet_ok = mk(
            vec![PriceLevel(100.0, 1.0)],
            vec![PriceLevel(100.5, 1.0)],
            now - 30_000,
        );
        assert!(book_is_fresh(&exec, leg, &quiet_ok, now));
        let stalled_over_60s = mk(
            vec![PriceLevel(100.0, 1.0)],
            vec![PriceLevel(100.5, 1.0)],
            now - 65_000,
        );
        assert!(!book_is_fresh(&exec, leg, &stalled_over_60s, now));
    }
}
