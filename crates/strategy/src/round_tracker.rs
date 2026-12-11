//! Dual-leg round lifecycle and realized PnL tracker (`RoundTracker`).
//!
//! Tracks each open hedged round per strategy (volume-weighted entry prices on
//! both legs, total notional, fees) and produces a finalized [`StrategyRecord`]
//! when the hedged pair closes back to flat.

use std::collections::{HashMap, VecDeque};
use std::sync::RwLock;

use deun_venues::common::now_ms;

use crate::spread::config::StrategyRecord;

/// Maximum completed round records retained in memory.
pub const MAX_RECORDS: usize = 500;

/// In-flight hedged round for one strategy.
#[derive(Clone, Debug)]
pub struct ActiveRound {
    pub strategy_id: String,
    pub strategy_kind: String,
    pub symbol: String,
    pub exchange_a: String,
    pub exchange_b: String,
    pub opened_at: i64,
    /// Signed net quantity on leg A (`> 0` long A / short B, `< 0` short A / long B).
    pub signed_qty_a: f64,
    pub avg_entry_a: f64,
    pub avg_entry_b: f64,
    pub total_fee_usd: f64,
    pub realized_pnl_usd: f64,
    pub peak_notional_usd: f64,
}

#[derive(Default)]
struct Inner {
    active: HashMap<String, ActiveRound>,
    records: VecDeque<StrategyRecord>,
    seq: u64,
}

/// Thread-safe round tracker shared across all running strategies.
pub struct RoundTracker {
    inner: RwLock<Inner>,
}

impl Default for RoundTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl RoundTracker {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(Inner::default()),
        }
    }

    /// Record a dual-leg opening/adding execution (`leg_a_buy`: true when buying A and selling B).
    #[allow(clippy::too_many_arguments)]
    pub fn record_open(
        &self,
        strategy_id: &str,
        strategy_kind: &str,
        symbol: &str,
        exchange_a: &str,
        exchange_b: &str,
        leg_a_buy: bool,
        qty: f64,
        price_a: f64,
        price_b: f64,
        fee_bps_a: f64,
        fee_bps_b: f64,
        ts_ms: i64,
    ) {
        if qty <= 0.0 || !qty.is_finite() {
            return;
        }
        let signed = if leg_a_buy { qty } else { -qty };
        let notional = qty * 0.5 * (price_a + price_b);
        let fee_usd = qty * price_a * (fee_bps_a.max(0.0) / 10_000.0)
            + qty * price_b * (fee_bps_b.max(0.0) / 10_000.0);

        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let entry = g
            .active
            .entry(strategy_id.to_string())
            .or_insert_with(|| ActiveRound {
                strategy_id: strategy_id.to_string(),
                strategy_kind: strategy_kind.to_string(),
                symbol: symbol.to_string(),
                exchange_a: exchange_a.to_string(),
                exchange_b: exchange_b.to_string(),
                opened_at: ts_ms,
                signed_qty_a: 0.0,
                avg_entry_a: price_a,
                avg_entry_b: price_b,
                total_fee_usd: 0.0,
                realized_pnl_usd: 0.0,
                peak_notional_usd: 0.0,
            });

        let prev_abs = entry.signed_qty_a.abs();
        let new_abs = prev_abs + qty;
        if new_abs > 0.0 {
            entry.avg_entry_a = (entry.avg_entry_a * prev_abs + price_a * qty) / new_abs;
            entry.avg_entry_b = (entry.avg_entry_b * prev_abs + price_b * qty) / new_abs;
        }
        entry.signed_qty_a += signed;
        entry.total_fee_usd += fee_usd;
        entry.peak_notional_usd = entry
            .peak_notional_usd
            .max(entry.signed_qty_a.abs() * 0.5 * (entry.avg_entry_a + entry.avg_entry_b))
            .max(notional);
    }

    /// Record a dual-leg closing execution. When remaining open qty reaches flat,
    /// finalizes and returns the completed [`StrategyRecord`].
    #[allow(clippy::too_many_arguments)]
    pub fn record_close(
        &self,
        strategy_id: &str,
        qty: f64,
        price_a: f64,
        price_b: f64,
        fee_bps_a: f64,
        fee_bps_b: f64,
        close_reason: &str,
        ts_ms: i64,
    ) -> Option<StrategyRecord> {
        if qty <= 0.0 || !qty.is_finite() {
            return None;
        }
        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let round = g.active.get_mut(strategy_id)?;

        let was_long_a = round.signed_qty_a > 0.0;
        let close_qty = qty.min(round.signed_qty_a.abs());
        let pnl_a = if was_long_a {
            (price_a - round.avg_entry_a) * close_qty
        } else {
            (round.avg_entry_a - price_a) * close_qty
        };
        let pnl_b = if was_long_a {
            // Leg B was short
            (round.avg_entry_b - price_b) * close_qty
        } else {
            // Leg B was long
            (price_b - round.avg_entry_b) * close_qty
        };
        let close_fee = close_qty * price_a * (fee_bps_a.max(0.0) / 10_000.0)
            + close_qty * price_b * (fee_bps_b.max(0.0) / 10_000.0);

        round.realized_pnl_usd += pnl_a + pnl_b;
        round.total_fee_usd += close_fee;
        if was_long_a {
            round.signed_qty_a = (round.signed_qty_a - close_qty).max(0.0);
        } else {
            round.signed_qty_a = (round.signed_qty_a + close_qty).min(0.0);
        }

        if round.signed_qty_a.abs() <= 1e-10 {
            let finished = g.active.remove(strategy_id)?;
            g.seq = g.seq.wrapping_add(1);
            let net_pnl = finished.realized_pnl_usd - finished.total_fee_usd;
            let notional = finished.peak_notional_usd.max(1e-9);
            let return_pct = (net_pnl / notional) * 100.0;
            let record = StrategyRecord {
                id: format!("rec-{}-{}", now_ms(), g.seq),
                strategy_id: finished.strategy_id,
                strategy_kind: finished.strategy_kind,
                symbol: finished.symbol,
                exchange_a: finished.exchange_a,
                exchange_b: finished.exchange_b,
                opened_at: finished.opened_at,
                closed_at: ts_ms,
                notional_usd: finished.peak_notional_usd,
                fee_usd: finished.total_fee_usd,
                net_pnl_usd: net_pnl,
                return_pct,
                close_reason: close_reason.to_string(),
            };
            g.records.push_front(record.clone());
            while g.records.len() > MAX_RECORDS {
                g.records.pop_back();
            }
            return Some(record);
        }
        None
    }

    pub fn clear_active(&self, strategy_id: &str) {
        self.inner.write().unwrap_or_else(|e| e.into_inner()).active.remove(strategy_id);
    }

    pub fn active_round(&self, strategy_id: &str) -> Option<ActiveRound> {
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .active
            .get(strategy_id)
            .cloned()
    }

    pub fn list_records(&self, strategy_id: Option<&str>, limit: usize) -> Vec<StrategyRecord> {
        let g = self.inner.read().unwrap_or_else(|e| e.into_inner());
        g.records
            .iter()
            .filter(|r| strategy_id.is_none_or(|id| r.strategy_id == id))
            .take(limit)
            .cloned()
            .collect()
    }

    pub fn hydrate_records(&self, records: Vec<StrategyRecord>) {
        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
        for rec in records.into_iter().rev() {
            g.records.push_front(rec);
            while g.records.len() > MAX_RECORDS {
                g.records.pop_back();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_tracker_computes_net_pnl_and_return_pct() {
        let tracker = RoundTracker::new();
        // Buy A @ 100, Sell B @ 101 (100 bps positive spread), qty = 10
        tracker.record_open(
            "s1",
            "spread",
            "SOL",
            "hyperliquid",
            "lighter",
            true,
            10.0,
            100.0,
            101.0,
            2.0,
            2.0,
            1000,
        );
        // Mean reversion: Sell A @ 100.5, Buy B @ 100.5 -> gross PnL = +5 (A) + +5 (B) = +10 USD
        let rec = tracker
            .record_close("s1", 10.0, 100.5, 100.5, 2.0, 2.0, "reverted", 2000)
            .expect("round closed");
        assert!((rec.net_pnl_usd - (10.0 - rec.fee_usd)).abs() < 1e-6);
        assert!(rec.net_pnl_usd > 9.0);
        assert!(tracker.active_round("s1").is_none());
        assert_eq!(tracker.list_records(Some("s1"), 10).len(), 1);
    }
}
