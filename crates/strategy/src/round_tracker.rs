//! Dual-leg round lifecycle and realized PnL tracker (`RoundTracker`).
//!
//! Tracks each open hedged round per strategy (volume-weighted entry prices on
//! both legs, total notional, fees) and produces a finalized [`StrategyRecord`]
//! when the hedged pair closes back to flat. Supports optional [`RoundStore`]
//! injection to persist in-flight `open_rounds` across restarts.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, RwLock};

use deun_venues::common::now_ms;
use serde::{Deserialize, Serialize};

use crate::spread::config::StrategyRecord;
use crate::store::RoundStore;

/// Maximum completed round records retained in memory.
pub const MAX_RECORDS: usize = 500;

/// In-flight hedged round for one strategy.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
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
    store: RwLock<Option<Arc<dyn RoundStore>>>,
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
            store: RwLock::new(None),
        }
    }

    /// Inject an optional persistence backend for in-flight `open_rounds`.
    pub fn set_store(&self, store: Arc<dyn RoundStore>) {
        *self.store.write().unwrap_or_else(|e| e.into_inner()) = Some(store);
    }

    /// Hydrate persisted in-flight `open_rounds` from the injected [`RoundStore`],
    /// filtering out invalid or zero-quantity entries.
    pub fn hydrate_open_rounds(&self) -> usize {
        let store = {
            self.store
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        };
        let Some(store) = store else {
            return 0;
        };
        let loaded = match store.load_open_rounds() {
            Ok(map) => map,
            Err(err) => {
                tracing::warn!(err = %err, "failed to hydrate open_rounds from RoundStore");
                return 0;
            }
        };
        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let mut count = 0usize;
        for (id, round) in loaded {
            let valid = !id.trim().is_empty()
                && !round.strategy_id.trim().is_empty()
                && round.signed_qty_a.is_finite()
                && round.signed_qty_a.abs() > 1e-10
                && round.avg_entry_a.is_finite()
                && round.avg_entry_a > 0.0
                && round.avg_entry_b.is_finite()
                && round.avg_entry_b > 0.0
                && round.total_fee_usd.is_finite()
                && round.realized_pnl_usd.is_finite()
                && round.peak_notional_usd.is_finite();
            if valid {
                g.active.insert(id, round);
                count += 1;
            }
        }
        count
    }

    fn persist_snapshot(&self, snapshot: &HashMap<String, ActiveRound>) {
        let store = {
            self.store
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        };
        if let Some(store) = store
            && let Err(err) = store.save_open_rounds(snapshot)
        {
            tracing::warn!(err = %err, "failed to persist open_rounds snapshot");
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

        let snapshot = {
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
            g.active.clone()
        };
        self.persist_snapshot(&snapshot);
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
        let (record_opt, snapshot_opt) = {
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
                (Some(record), Some(g.active.clone()))
            } else {
                (None, Some(g.active.clone()))
            }
        };
        if let Some(snapshot) = snapshot_opt {
            self.persist_snapshot(&snapshot);
        }
        record_opt
    }

    pub fn clear_active(&self, strategy_id: &str) {
        let snapshot_opt = {
            let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
            if g.active.remove(strategy_id).is_some() {
                Some(g.active.clone())
            } else {
                None
            }
        };
        if let Some(snapshot) = snapshot_opt {
            self.persist_snapshot(&snapshot);
        }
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
    use std::sync::Mutex;

    struct MemRoundStore {
        saved: Mutex<HashMap<String, ActiveRound>>,
    }

    impl MemRoundStore {
        fn new() -> Self {
            Self {
                saved: Mutex::new(HashMap::new()),
            }
        }
    }

    impl RoundStore for MemRoundStore {
        fn load_open_rounds(&self) -> Result<HashMap<String, ActiveRound>, String> {
            Ok(self.saved.lock().unwrap().clone())
        }

        fn save_open_rounds(&self, rounds: &HashMap<String, ActiveRound>) -> Result<(), String> {
            *self.saved.lock().unwrap() = rounds.clone();
            Ok(())
        }
    }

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
            .record_close("s1", 10.0, 100.5, 100.5, 2.0, 2.0, "tp", 2000)
            .expect("round should finalize");
        assert!(rec.net_pnl_usd > 9.0 && rec.net_pnl_usd < 10.0);
        assert!(rec.return_pct > 0.9);
        assert!(tracker.active_round("s1").is_none());
    }

    #[test]
    fn round_tracker_persists_and_hydrates_open_rounds_across_restart() {
        let store = Arc::new(MemRoundStore::new());
        let t1 = RoundTracker::new();
        t1.set_store(Arc::clone(&store) as Arc<dyn RoundStore>);

        t1.record_open(
            "s-persist",
            "spread",
            "ETH",
            "hyperliquid",
            "lighter",
            true,
            2.0,
            2000.0,
            2010.0,
            2.0,
            1.0,
            10_000,
        );
        assert!(store.saved.lock().unwrap().contains_key("s-persist"));

        // Inject an invalid zero-qty entry into the backing store to test filtering.
        store.saved.lock().unwrap().insert(
            "s-bad".to_string(),
            ActiveRound {
                strategy_id: "s-bad".into(),
                strategy_kind: "spread".into(),
                symbol: "BTC".into(),
                exchange_a: "hyperliquid".into(),
                exchange_b: "lighter".into(),
                opened_at: 1,
                signed_qty_a: 0.0,
                avg_entry_a: 50_000.0,
                avg_entry_b: 50_000.0,
                total_fee_usd: 0.0,
                realized_pnl_usd: 0.0,
                peak_notional_usd: 0.0,
            },
        );

        // Simulate restart with a fresh RoundTracker.
        let t2 = RoundTracker::new();
        t2.set_store(Arc::clone(&store) as Arc<dyn RoundStore>);
        let hydrated = t2.hydrate_open_rounds();
        assert_eq!(hydrated, 1);
        assert!(t2.active_round("s-bad").is_none());

        let round = t2.active_round("s-persist").expect("hydrated open round");
        assert_eq!(round.opened_at, 10_000);
        assert!((round.signed_qty_a - 2.0).abs() < 1e-9);
        assert!((round.avg_entry_a - 2000.0).abs() < 1e-9);
        assert!((round.avg_entry_b - 2010.0).abs() < 1e-9);

        // Closing after restart yields accurate StrategyRecord and clears persisted map.
        let rec = t2
            .record_close("s-persist", 2.0, 2005.0, 2005.0, 2.0, 1.0, "tp", 20_000)
            .expect("finalized record after restart");
        assert_eq!(rec.opened_at, 10_000);
        assert_eq!(rec.closed_at, 20_000);
        assert!(rec.net_pnl_usd > 15.0);
        assert!(store.saved.lock().unwrap().is_empty());
    }
}
