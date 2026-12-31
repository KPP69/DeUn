//! Plane 1 — 24x7 Read-Only Pair Data Plane.
//!
//! Coordinates per-pair cold-start ring hydration (`spawn_blocking`), 1-second
//! sampling rate-limiting, and read-only symbol pool resolution so market-data
//! recording and warmup (`N/30m`) continue uninterrupted regardless of which
//! strategy holds the sibling position lease (`BlockedBySibling`).
//!
//! Hard invariants:
//! - Strictly read-only: ZERO order placements, ZERO leverage writes, ZERO
//!   position-lease mutations.
//! - Zero cross-imports with `strategy/rotation/`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::core::util::lock_recover;
use crate::data_engine::DataEngine;
use crate::strategy::pairs::canonical_pair_key;
use crate::strategy::spread::premium;
use crate::strategy::StrategyInstance;

const DEFAULT_SAMPLE_INTERVAL_MS: i64 = 1_000;
const DEFAULT_HYDRATION_TTL_MS: i64 = 60_000;
const MAX_TRACKED_KEYS: usize = 512;

/// Thread-safe, strictly read-only coordinator for Plane 1 (24x7 data plane).
#[derive(Debug, Default)]
pub struct PairDataPlane {
    /// Last 1s sampling bucket (`now_ms / 1000`) per logical sample key.
    last_sample_sec: Mutex<HashMap<String, i64>>,
    /// Last cold-start ring hydration timestamp (`ms`) per canonical pair key.
    hydrated_at_ms: Mutex<HashMap<String, i64>>,
}

impl PairDataPlane {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Canonical key for an account pair `(acc_a, acc_b)` (order-independent).
    #[inline]
    pub fn pair_key(acc_a: &str, acc_b: &str) -> String {
        canonical_pair_key(acc_a, acc_b)
    }

    /// Gate 1m-ring sampling to at most once per second per `sample_key`.
    pub fn should_sample_sec(&self, sample_key: &str, now_ms: i64) -> bool {
        let sample_sec = now_ms.div_euclid(DEFAULT_SAMPLE_INTERVAL_MS);
        let mut map = lock_recover(&self.last_sample_sec);
        if map.get(sample_key).copied() == Some(sample_sec) {
            return false;
        }
        if map.len() > MAX_TRACKED_KEYS {
            map.retain(|_, &mut s| (sample_sec - s).abs() <= 60);
        }
        map.insert(sample_key.to_string(), sample_sec);
        true
    }

    /// Peek whether `sample_key` has not yet been sampled in `now_ms`'s 1s bucket
    /// without advancing the timestamp.
    pub fn peek_needs_sample(&self, sample_key: &str, now_ms: i64) -> bool {
        let sample_sec = now_ms.div_euclid(DEFAULT_SAMPLE_INTERVAL_MS);
        let map = lock_recover(&self.last_sample_sec);
        map.get(sample_key).copied() != Some(sample_sec)
    }

    /// Record that `pair_key`'s rings were checked/hydrated at `now_ms`.
    pub fn mark_hydrated(&self, pair_key: &str, now_ms: i64) {
        let mut map = lock_recover(&self.hydrated_at_ms);
        if map.len() > MAX_TRACKED_KEYS {
            map.retain(|_, &mut ts| now_ms.saturating_sub(ts) < DEFAULT_HYDRATION_TTL_MS * 10);
        }
        map.insert(pair_key.to_string(), now_ms);
    }

    /// Returns `true` if `pair_key` has not been hydrated within `ttl_ms`.
    pub fn needs_hydration(&self, pair_key: &str, now_ms: i64, ttl_ms: i64) -> bool {
        let map = lock_recover(&self.hydrated_at_ms);
        match map.get(pair_key).copied() {
            Some(ts) => now_ms < ts || now_ms.saturating_sub(ts) >= ttl_ms,
            None => true,
        }
    }

    /// Resolve read-only `(symbol_a, symbol_b)` pairs to sample for `inst`,
    /// supporting BOTH pinned manual legs AND flat auto mode (where
    /// `leg_a.symbol` / `leg_b.symbol` are empty).
    pub fn resolve_readonly_pairs(
        inst: &StrategyInstance,
        cached_pool_pairs: &[(String, String)],
    ) -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = Vec::new();
        if !inst.leg_a.symbol.is_empty() && !inst.leg_b.symbol.is_empty() {
            out.push((inst.leg_a.symbol.clone(), inst.leg_b.symbol.clone()));
        }
        for pair in cached_pool_pairs {
            if !pair.0.is_empty() && !pair.1.is_empty() && !out.contains(pair) {
                out.push(pair.clone());
            }
        }
        out
    }

    /// Offload cold-start SQLite ring hydration to `tokio::task::spawn_blocking`
    /// so Tokio worker threads never block and warmup runs 24x7 regardless of
    /// sibling lease state.
    pub async fn hydrate_pair_rings_async(
        &self,
        db: Arc<DataEngine>,
        pair_key: &str,
        candidate_pair_keys: Vec<String>,
        hours: i64,
        now_ms: i64,
    ) {
        if candidate_pair_keys.is_empty() {
            return;
        }
        if !self.needs_hydration(pair_key, now_ms, DEFAULT_HYDRATION_TTL_MS) {
            return;
        }
        let missing = premium::unhydrated_pair_keys(&db, &candidate_pair_keys, hours);
        if missing.is_empty() {
            self.mark_hydrated(pair_key, now_ms);
            return;
        }
        match tokio::task::spawn_blocking(move || {
            premium::hydrate_rings_batch(&db, &missing, hours)
        })
        .await
        {
            Ok(Ok(())) => self.mark_hydrated(pair_key, now_ms),
            Ok(Err(e)) => {
                tracing::warn!("[data_plane] hydrate_rings_batch failed for {pair_key}: {e}");
            }
            Err(e) => tracing::warn!("[data_plane] hydrate_rings_batch join error for {pair_key}: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::strategy::{LegRef, SpreadParams};

    fn dummy_inst(sym_a: &str, sym_b: &str) -> StrategyInstance {
        StrategyInstance {
            id: "s-dp".into(),
            pair_id: Some("p-1".into()),
            kind: "spread".into(),
            mode: "auto".into(),
            active_symbol: None,
            leg_a: LegRef {
                exchange_id: "hyperliquid".into(),
                account_id: "acc-a".into(),
                symbol: sym_a.into(),
            },
            leg_b: LegRef {
                exchange_id: "entropy".into(),
                account_id: "acc-b".into(),
                symbol: sym_b.into(),
            },
            params: SpreadParams::default(),
            rotation_params: None,
            enabled: true,
            record_only: false,
            created_at: 0,
        }
    }

    #[test]
    fn sample_gate_limits_to_once_per_second() {
        let dp = PairDataPlane::new();
        assert!(dp.peek_needs_sample("k1", 10_100));
        assert!(dp.should_sample_sec("k1", 10_100));
        assert!(!dp.peek_needs_sample("k1", 10_900));
        assert!(!dp.should_sample_sec("k1", 10_900));
        assert!(dp.should_sample_sec("k1", 11_000));
    }

    #[test]
    fn hydration_ttl_is_order_independent_and_respects_ttl() {
        let dp = PairDataPlane::new();
        let pk_ab = PairDataPlane::pair_key("acc-a", "acc-b");
        let pk_ba = PairDataPlane::pair_key("acc-b", "acc-a");
        assert_eq!(pk_ab, pk_ba);
        assert!(dp.needs_hydration(&pk_ab, 1_000, 60_000));
        dp.mark_hydrated(&pk_ab, 1_000);
        assert!(!dp.needs_hydration(&pk_ba, 30_000, 60_000));
        assert!(dp.needs_hydration(&pk_ba, 61_000, 60_000));
    }

    #[test]
    fn resolve_readonly_pairs_includes_auto_pool_when_legs_empty() {
        let flat_auto = dummy_inst("", "");
        let pool = vec![
            ("BTC".into(), "BTC-USD".into()),
            ("ETH".into(), "ETH-USD".into()),
        ];
        let pairs = PairDataPlane::resolve_readonly_pairs(&flat_auto, &pool);
        assert_eq!(pairs, pool);

        let pinned = dummy_inst("SOL", "SOL-USD");
        let merged = PairDataPlane::resolve_readonly_pairs(&pinned, &pool);
        assert_eq!(merged.len(), 3);
        assert_eq!(merged[0], ("SOL".into(), "SOL-USD".into()));
    }
}
