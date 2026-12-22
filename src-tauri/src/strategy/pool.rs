//! Auto-mode Top-5 candidate pool (with hysteresis & dynamic refresh),
//! isolated-margin top-up math, and atomic cross-strategy margin reservations.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

/// Cached Top-5 auto-mode candidate pool entry (I6).
#[derive(Clone)]
pub struct AutoPoolCacheEntry {
    pub ts_ms: i64,
    pub exchange_a: String,
    pub exchange_b: String,
    pub extra_pair: Option<(String, String)>,
    pub auto_pool_size: usize,
    pub max_price_diff_bps_bits: u64,
    pub top5: Vec<crate::market::catalog::CommonSymbolRank>,
}

/// Effective margin reservation key for an account: uses `wallet_key` when
/// non-empty so venues sharing one wallet (e.g. Hyperliquid + Entropy) cannot
/// double-reserve the same collateral pool.
pub fn effective_margin_key(live: &crate::core::types::AccountLive) -> String {
    live.wallet_key
        .as_deref()
        .filter(|k| !k.is_empty())
        .unwrap_or(&live.account_id)
        .to_string()
}

/// Atomic per-account margin reservation pool (I4).
#[derive(Default)]
pub struct MarginReservations {
    reserved: Mutex<HashMap<String, f64>>,
}

/// RAII guard releasing reserved margin automatically when dropped.
pub struct MarginReservationGuard {
    pool: Arc<MarginReservations>,
    items: Vec<(String, f64)>,
}

impl Drop for MarginReservationGuard {
    fn drop(&mut self) {
        let mut m = self.pool.reserved.lock().unwrap_or_else(|e| e.into_inner());
        for (acc, amt) in &self.items {
            if let Some(v) = m.get_mut(acc) {
                *v = (*v - amt).max(0.0);
                if *v <= 1e-9 {
                    m.remove(acc);
                }
            }
        }
    }
}

impl MarginReservations {
    /// Currently reserved margin USD for `key` (wallet key or account id).
    pub fn reserved_for(&self, key: &str) -> f64 {
        self.reserved
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .copied()
            .unwrap_or(0.0)
    }

    pub fn try_reserve_pair(
        self: &Arc<Self>,
        acc_a: &str,
        margin_a: f64,
        avail_a: f64,
        acc_b: &str,
        margin_b: f64,
        avail_b: f64,
    ) -> Result<MarginReservationGuard, String> {
        if !(margin_a.is_finite()
            && margin_b.is_finite()
            && avail_a.is_finite()
            && avail_b.is_finite()
            && margin_a >= 0.0
            && margin_b >= 0.0)
        {
            return Err("保证金参数无效（非有限数值）".to_string());
        }
        let mut m = self.reserved.lock().unwrap_or_else(|e| e.into_inner());
        if acc_a == acc_b {
            let cur = m.get(acc_a).copied().unwrap_or(0.0);
            let need = margin_a + margin_b;
            let eff_avail = (avail_a.min(avail_b) - cur).max(0.0);
            if need > eff_avail + 1e-9 {
                return Err(format!(
                    "账户所需保证金 {need:.2}，扣除并发预留后可用 {eff_avail:.2}"
                ));
            }
            *m.entry(acc_a.to_string()).or_insert(0.0) += need;
            return Ok(MarginReservationGuard {
                pool: Arc::clone(self),
                items: vec![(acc_a.to_string(), need)],
            });
        }
        let cur_a = m.get(acc_a).copied().unwrap_or(0.0);
        let eff_a = (avail_a - cur_a).max(0.0);
        if margin_a > eff_a + 1e-9 {
            return Err(format!("A 腿所需保证金 {margin_a:.2}，可用 {eff_a:.2}"));
        }
        let cur_b = m.get(acc_b).copied().unwrap_or(0.0);
        let eff_b = (avail_b - cur_b).max(0.0);
        if margin_b > eff_b + 1e-9 {
            return Err(format!("B 腿所需保证金 {margin_b:.2}，可用 {eff_b:.2}"));
        }
        *m.entry(acc_a.to_string()).or_insert(0.0) += margin_a;
        *m.entry(acc_b.to_string()).or_insert(0.0) += margin_b;
        Ok(MarginReservationGuard {
            pool: Arc::clone(self),
            items: vec![
                (acc_a.to_string(), margin_a),
                (acc_b.to_string(), margin_b),
            ],
        })
    }
}

/// Permanent full-recording Auto pool maintenance (no eviction / no rotation thrashing):
/// - Removes only symbols that disappeared from `ranked_bases`.
/// - Keeps all remaining pooled symbols permanently (from minute 0 up to 24h),
///   deduplicating and capping at `max_len`.
/// - Appends any newly discovered symbols from `ranked_bases` up to `max_len`.
pub(crate) fn update_auto_recording_pool_simple(
    pool: &mut Vec<String>,
    ranked_bases: &[String],
    max_len: usize,
) {
    let valid: HashSet<&str> = ranked_bases.iter().map(|s| s.as_str()).collect();
    let mut kept = Vec::with_capacity(max_len.min(ranked_bases.len()));
    let mut seen = HashSet::new();
    for s in pool.drain(..) {
        if kept.len() >= max_len {
            break;
        }
        if valid.contains(s.as_str()) && seen.insert(s.clone()) {
            kept.push(s);
        }
    }
    for s in ranked_bases {
        if kept.len() >= max_len {
            break;
        }
        if seen.insert(s.clone()) {
            kept.push(s.clone());
        }
    }
    *pool = kept;
}

#[cfg(test)]
pub(crate) fn update_auto_recording_pool(
    pool: &mut Vec<String>,
    ranked_bases: &[String],
    _progress: &HashMap<String, usize>,
    max_len: usize,
) {
    update_auto_recording_pool_simple(pool, ranked_bases, max_len);
}

#[cfg(test)]
pub(crate) fn update_auto_recording_pool_with_quality(
    pool: &mut Vec<String>,
    ranked_bases: &[String],
    _progress: &HashMap<String, usize>,
    _quality: &HashMap<String, f64>,
    max_len: usize,
) {
    update_auto_recording_pool_simple(pool, ranked_bases, max_len);
}

/// Pure isolated-margin top-up formula (N37):
/// `max(0, (avail_usd - consumed_this_fill) - remaining_pairs * margin_per_leg - 1)`.
pub(crate) fn isolated_margin_top_up_usd(
    avail_usd: f64,
    remaining_pairs: f64,
    margin_per_leg_usd: f64,
    consumed_this_fill_usd: f64,
) -> f64 {
    if !avail_usd.is_finite()
        || !remaining_pairs.is_finite()
        || !margin_per_leg_usd.is_finite()
        || !consumed_this_fill_usd.is_finite()
    {
        return 0.0;
    }
    let after_fill = (avail_usd - consumed_this_fill_usd.max(0.0)).max(0.0);
    let reserve = remaining_pairs.max(0.0) * margin_per_leg_usd.max(0.0) + 1.0;
    let raw = (after_fill - reserve).max(0.0);
    (raw * 100.0).floor() / 100.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::strategy::testkit;
    use crate::venues::hyperliquid::sign::usd_to_ntli;

    fn reserved_snapshot(pool: &MarginReservations) -> HashMap<String, f64> {
        pool.reserved
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    #[test]
    fn margin_reservations_prevent_concurrent_double_spend_and_release_on_drop() {
        let pool = Arc::new(MarginReservations::default());
        let g1 = pool
            .try_reserve_pair("acc-a", 15.0, 20.0, "acc-b", 12.0, 20.0)
            .expect("first reservation fits");
        let err = pool
            .try_reserve_pair("acc-a", 10.0, 20.0, "acc-b", 5.0, 20.0)
            .err()
            .expect("second reservation must fail");
        assert!(err.contains("A 腿"), "{err}");
        drop(g1);
        let _g2 = pool
            .try_reserve_pair("acc-a", 10.0, 20.0, "acc-b", 5.0, 20.0)
            .expect("after drop, reservation succeeds");
    }

    #[test]
    fn margin_reservations_same_account_min_avail_and_exact_boundary() {
        let pool = Arc::new(MarginReservations::default());

        // Kills avail_a.min(avail_b) -> max mutation in both orientations.
        let err1 = pool
            .try_reserve_pair("acc-a", 6.0, 100.0, "acc-a", 5.0, 10.0)
            .err()
            .expect("must use min(100, 10) = 10 < 11");
        assert!(err1.contains("账户所需保证金"), "{err1}");
        assert!(reserved_snapshot(&pool).is_empty());

        let err2 = pool
            .try_reserve_pair("acc-a", 6.0, 10.0, "acc-a", 5.0, 100.0)
            .err()
            .expect("must use min(10, 100) = 10 < 11");
        assert!(err2.contains("账户所需保证金"), "{err2}");
        assert!(reserved_snapshot(&pool).is_empty());

        // Exact boundary: need == eff_avail succeeds.
        let g1 = pool
            .try_reserve_pair("acc-a", 6.0, 100.0, "acc-a", 4.0, 10.0)
            .expect("6 + 4 == min(100, 10) fits");
        assert!((reserved_snapshot(&pool)["acc-a"] - 10.0).abs() < 1e-12);

        // Within 1e-9 tolerance succeeds; above 1e-9 fails without mutation.
        let err_over = pool
            .try_reserve_pair("acc-a", 2e-9, 10.0, "acc-a", 0.0, 10.0)
            .err()
            .expect("exceeding eff_avail by 2e-9 must fail");
        assert!(err_over.contains("账户所需保证金"), "{err_over}");
        assert!((reserved_snapshot(&pool)["acc-a"] - 10.0).abs() < 1e-12);

        let g_eps = pool
            .try_reserve_pair("acc-a", 5e-10, 10.0, "acc-a", 0.0, 10.0)
            .expect("within 1e-9 epsilon fits");
        drop(g_eps);
        drop(g1);
        assert!(
            reserved_snapshot(&pool).is_empty(),
            "dropping all guards must clear reserved map"
        );
    }

    #[test]
    fn reserved_for_tracks_active_and_released_margin() {
        let pool = Arc::new(MarginReservations::default());
        assert_eq!(pool.reserved_for("0xshared"), 0.0);
        let g = pool
            .try_reserve_pair("0xshared", 12.0, 100.0, "acc-b", 8.0, 50.0)
            .expect("reservation fits");
        assert!((pool.reserved_for("0xshared") - 12.0).abs() < 1e-12);
        assert!((pool.reserved_for("acc-b") - 8.0).abs() < 1e-12);
        assert_eq!(pool.reserved_for("unrelated"), 0.0);
        drop(g);
        assert_eq!(pool.reserved_for("0xshared"), 0.0);
        assert_eq!(pool.reserved_for("acc-b"), 0.0);
    }

    #[test]
    fn effective_margin_key_prefers_non_empty_wallet_key() {
        let mut live = crate::core::types::AccountLive {
            account_id: "hl-acc-1".to_string(),
            adapter_id: "hyperliquid".to_string(),
            wallet_key: Some("0xshared".to_string()),
            status: "connected".to_string(),
            latency_ms: None,
            equity_usd: 1000.0,
            available_usd: Some(500.0),
            pnl_usd: Some(0.0),
            currency: "USDC".to_string(),
            positions: Vec::new(),
            error: None,
            source: "ws".to_string(),
            degraded: false,
            ts: 1_000,
        };
        assert_eq!(effective_margin_key(&live), "0xshared");

        live.wallet_key = Some(String::new());
        assert_eq!(effective_margin_key(&live), "hl-acc-1");

        live.wallet_key = None;
        assert_eq!(effective_margin_key(&live), "hl-acc-1");
    }

    #[test]
    fn margin_reservations_rejects_non_finite_and_negative_without_mutation() {
        let pool = Arc::new(MarginReservations::default());
        let _seed = pool
            .try_reserve_pair("acc-a", 5.0, 50.0, "acc-b", 3.0, 50.0)
            .expect("seed reservation");
        let before = reserved_snapshot(&pool);

        let bad_cases = [
            (f64::NAN, 1.0, 50.0, 50.0),
            (1.0, f64::NAN, 50.0, 50.0),
            (1.0, 1.0, f64::NAN, 50.0),
            (1.0, 1.0, 50.0, f64::NAN),
            (f64::INFINITY, 1.0, 50.0, 50.0),
            (1.0, f64::INFINITY, 50.0, 50.0),
            (1.0, 1.0, f64::INFINITY, 50.0),
            (1.0, 1.0, 50.0, f64::INFINITY),
            (f64::NEG_INFINITY, 1.0, 50.0, 50.0),
            (1.0, f64::NEG_INFINITY, 50.0, 50.0),
            (1.0, 1.0, f64::NEG_INFINITY, 50.0),
            (1.0, 1.0, 50.0, f64::NEG_INFINITY),
            (-1e-12, 1.0, 50.0, 50.0),
            (1.0, -1e-12, 50.0, 50.0),
            (-5.0, 0.0, 50.0, 50.0),
            (0.0, -5.0, 50.0, 50.0),
        ];

        for (ma, mb, aa, ab) in bad_cases {
            assert!(
                pool.try_reserve_pair("acc-a", ma, aa, "acc-b", mb, ab)
                    .is_err(),
                "distinct-account bad args ({ma}, {mb}, {aa}, {ab}) must fail"
            );
            assert!(
                pool.try_reserve_pair("acc-a", ma, aa, "acc-a", mb, ab)
                    .is_err(),
                "same-account bad args ({ma}, {mb}, {aa}, {ab}) must fail"
            );
            assert_eq!(reserved_snapshot(&pool), before);
        }
    }

    #[test]
    fn margin_reservations_zero_margin_and_negative_avail_boundaries() {
        let pool = Arc::new(MarginReservations::default());

        // Zero margin is valid even with zero or negative available balance (kills >= -> >).
        let g_zero_distinct = pool
            .try_reserve_pair("acc-a", 0.0, 0.0, "acc-b", 0.0, -25.0)
            .expect("zero margin must succeed");
        let g_zero_same = pool
            .try_reserve_pair("acc-c", 0.0, -10.0, "acc-c", 0.0, -5.0)
            .expect("same-account zero margin must succeed");
        drop(g_zero_distinct);
        drop(g_zero_same);
        assert!(reserved_snapshot(&pool).is_empty());

        // Negative available balance clamps eff_avail to 0.0, rejecting positive margins.
        assert!(pool
            .try_reserve_pair("acc-a", 1e-6, -10.0, "acc-b", 0.0, 50.0)
            .is_err());
        assert!(pool
            .try_reserve_pair("acc-a", 0.0, 50.0, "acc-b", 1e-6, -10.0)
            .is_err());
        assert!(pool
            .try_reserve_pair("acc-a", 1e-6, -10.0, "acc-a", 0.0, 50.0)
            .is_err());
        assert!(reserved_snapshot(&pool).is_empty());
    }

    #[test]
    fn margin_reservations_leg_b_failure_is_atomic_and_respects_epsilon() {
        let pool = Arc::new(MarginReservations::default());

        // Leg A fits, leg B fails -> neither account may be mutated.
        let err = pool
            .try_reserve_pair("acc-a", 50.0, 100.0, "acc-b", 20.0, 10.0)
            .err()
            .expect("leg B insufficient");
        assert!(err.contains("B 腿"), "{err}");
        assert!(
            reserved_snapshot(&pool).is_empty(),
            "failed leg B must not leave partial reservation on leg A"
        );

        // Exact boundary and 1e-9 tolerance on distinct legs.
        let g = pool
            .try_reserve_pair("acc-a", 10.0 + 5e-10, 10.0, "acc-b", 20.0 + 5e-10, 20.0)
            .expect("within 1e-9 epsilon on both legs");
        assert!(pool
            .try_reserve_pair("acc-a", 2e-9, 10.0, "acc-b", 0.0, 20.0)
            .is_err());
        assert!(pool
            .try_reserve_pair("acc-a", 0.0, 10.0, "acc-b", 2e-9, 20.0)
            .is_err());
        drop(g);
        assert!(reserved_snapshot(&pool).is_empty());
    }

    #[test]
    fn margin_reservations_drop_cleanup_threshold_and_double_release_safety() {
        let pool = Arc::new(MarginReservations::default());

        // Remaining > 1e-9 stays in map; remaining <= 1e-9 removes key.
        let g1 = pool
            .try_reserve_pair("acc-a", 10.0, 50.0, "acc-b", 0.0, 50.0)
            .expect("g1");
        let g2 = pool
            .try_reserve_pair("acc-a", 2e-9, 50.0, "acc-b", 0.0, 50.0)
            .expect("g2");
        drop(g1);
        let snap = reserved_snapshot(&pool);
        assert!(
            snap.contains_key("acc-a"),
            "residual 2e-9 > 1e-9 must remain tracked"
        );
        assert!((snap["acc-a"] - 2e-9).abs() < 1e-12);
        drop(g2);
        assert!(
            !reserved_snapshot(&pool).contains_key("acc-a"),
            "residual <= 1e-9 must be cleaned from map"
        );

        // Residual <= 1e-9 triggers early cleanup; dropping remaining tiny guard is safe (double-release safety).
        let g3 = pool
            .try_reserve_pair("acc-a", 10.0, 50.0, "acc-b", 0.0, 50.0)
            .expect("g3");
        let g4 = pool
            .try_reserve_pair("acc-a", 5e-10, 50.0, "acc-b", 0.0, 50.0)
            .expect("g4");
        drop(g3);
        assert!(
            !reserved_snapshot(&pool).contains_key("acc-a"),
            "residual 5e-10 <= 1e-9 must be removed"
        );
        drop(g4);
        assert!(reserved_snapshot(&pool).is_empty());

        // External clear before guard drop must not panic or underflow.
        let g5 = pool
            .try_reserve_pair("acc-x", 7.0, 20.0, "acc-y", 8.0, 20.0)
            .expect("g5");
        pool.reserved
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        drop(g5);
        assert!(reserved_snapshot(&pool).is_empty());
    }

    #[test]
    fn margin_reservations_concurrent_threads_conserve_balance() {
        let pool = Arc::new(MarginReservations::default());
        let avail = 100.0;
        std::thread::scope(|s| {
            for t in 0..8 {
                let pool = Arc::clone(&pool);
                s.spawn(move || {
                    for iter in 0..25 {
                        let req = 7.0 + ((t + iter) % 5) as f64 * 3.0;
                        let res = if iter % 3 == 0 {
                            pool.try_reserve_pair("shared", req, avail, "shared", 4.0, avail)
                        } else {
                            pool.try_reserve_pair("shared", req, avail, "other", 5.0, avail)
                        };
                        if let Ok(guard) = res {
                            let snap = reserved_snapshot(&pool);
                            let used_shared = snap.get("shared").copied().unwrap_or(0.0);
                            let used_other = snap.get("other").copied().unwrap_or(0.0);
                            assert!(
                                used_shared <= avail + 1e-6,
                                "shared over-reserved: {used_shared}"
                            );
                            assert!(
                                used_other <= avail + 1e-6,
                                "other over-reserved: {used_other}"
                            );
                            std::thread::yield_now();
                            drop(guard);
                        }
                    }
                });
            }
        });
        assert!(reserved_snapshot(&pool).is_empty());
        let _full = pool
            .try_reserve_pair("shared", avail, avail, "other", avail, avail)
            .expect("full balance reservable after all threads finish");
    }

    #[test]
    fn auto_pool_permanently_retains_valid_symbols_from_minute_zero_without_eviction() {
        let mut pool = vec![
            "WARM".to_string(),
            "READY_SYMBOL".to_string(),
            "ZERO_NEW".to_string(),
            "DELISTED".to_string(),
        ];
        let ranked: Vec<String> = vec![
            "NEW1", "NEW2", "NEW3", "WARM", "READY_SYMBOL", "ZERO_NEW",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let mut progress = HashMap::new();
        progress.insert("WARM".to_string(), 15);
        progress.insert("READY_SYMBOL".to_string(), 60);
        progress.insert("ZERO_NEW".to_string(), 0);

        update_auto_recording_pool(&mut pool, &ranked, &progress, 200);
        assert_eq!(pool.len(), 6);
        assert!(pool.contains(&"WARM".to_string()));
        assert!(pool.contains(&"READY_SYMBOL".to_string()));
        assert!(pool.contains(&"ZERO_NEW".to_string()), "0-min newcomer must never be evicted");
        assert!(!pool.contains(&"DELISTED".to_string()), "delisted symbol is dropped");
        assert!(pool.contains(&"NEW1".to_string()));
    }

    #[test]
    fn auto_pool_caps_at_max_len_and_deduplicates() {
        let mut pool = vec!["A".to_string(), "A".to_string(), "B".to_string()];
        let ranked: Vec<String> = vec!["A", "B", "C", "D"]
            .into_iter()
            .map(String::from)
            .collect();
        let progress = HashMap::new();
        let quality = HashMap::new();
        update_auto_recording_pool_with_quality(&mut pool, &ranked, &progress, &quality, 3);
        assert_eq!(pool, vec!["A".to_string(), "B".to_string(), "C".to_string()]);
    }

    #[test]
    fn auto_pool_edge_cases_zero_cap_empty_ranked_order_duplicates_and_whitespace() {
        // max_len == 0 always empties pool.
        let mut pool = vec!["A".to_string(), "B".to_string()];
        let ranked: Vec<String> = vec!["A", "B", "C"].into_iter().map(String::from).collect();
        update_auto_recording_pool_simple(&mut pool, &ranked, 0);
        assert!(pool.is_empty());

        // Empty ranked_bases clears pool.
        let mut pool = vec!["A".to_string(), "B".to_string()];
        update_auto_recording_pool_simple(&mut pool, &[], 10);
        assert!(pool.is_empty());

        // Existing pool exceeds max_len -> truncates to exact max_len preserving order (kills >= -> >).
        let mut pool = vec!["C".to_string(), "A".to_string(), "B".to_string()];
        update_auto_recording_pool_simple(&mut pool, &ranked, 2);
        assert_eq!(pool, vec!["C".to_string(), "A".to_string()]);

        // Duplicates in ranked_bases are deduplicated in first-seen order; idempotent on repeat.
        let mut pool = vec!["Z".to_string()];
        let dup_ranked: Vec<String> = vec!["X", "X", "Y", "Z", "Y", "W"]
            .into_iter()
            .map(String::from)
            .collect();
        update_auto_recording_pool_simple(&mut pool, &dup_ranked, 3);
        assert_eq!(pool, vec!["Z".to_string(), "X".to_string(), "Y".to_string()]);
        let after_first = pool.clone();
        update_auto_recording_pool_simple(&mut pool, &dup_ranked, 3);
        assert_eq!(pool, after_first, "update must be idempotent");

        // Empty and whitespace strings are treated deterministically without panicking.
        let mut pool = vec!["".to_string(), " ".to_string(), "BTC".to_string()];
        let clean_ranked = vec!["BTC".to_string(), "ETH".to_string()];
        update_auto_recording_pool_simple(&mut pool, &clean_ranked, 5);
        assert_eq!(pool, vec!["BTC".to_string(), "ETH".to_string()]);

        let mut pool = vec!["".to_string(), "".to_string(), " ".to_string()];
        let ws_ranked = vec!["".to_string(), " ".to_string(), " ".to_string(), "SOL".to_string()];
        update_auto_recording_pool_simple(&mut pool, &ws_ranked, 3);
        assert_eq!(pool, vec!["".to_string(), " ".to_string(), "SOL".to_string()]);
    }

    #[test]
    fn effective_auto_pool_size_exact_boundaries() {
        for (raw, expected) in [
            (0usize, 200usize),
            (1, 1),
            (2, 2),
            (199, 199),
            (200, 200),
            (201, 200),
            (usize::MAX, 200),
        ] {
            let mut p = testkit::params();
            p.auto_pool_size = raw;
            assert_eq!(
                p.effective_auto_pool_size(),
                expected,
                "raw auto_pool_size={raw}"
            );
        }
    }

    #[test]
    fn isolated_margin_top_up_exact_formula_boundaries_and_ntli() {
        // Exact arithmetic: (100 - 10) - (2 * 20 + 1) = 49.00.
        let top_up = isolated_margin_top_up_usd(100.0, 2.0, 20.0, 10.0);
        assert_eq!(top_up, 49.0);
        assert_eq!(usd_to_ntli(top_up).expect("ntli"), 49_000_000);

        // Exact $1.00 buffer boundary and cent floor.
        assert_eq!(isolated_margin_top_up_usd(1.0, 0.0, 0.0, 0.0), 0.0);
        assert_eq!(isolated_margin_top_up_usd(1.009, 0.0, 0.0, 0.0), 0.0);
        assert_eq!(isolated_margin_top_up_usd(1.01, 0.0, 0.0, 0.0), 0.01);
        assert_eq!(usd_to_ntli(0.01).expect("ntli"), 10_000);

        // Floor to cents (kills round/ceil/unrounded mutants).
        assert_eq!(isolated_margin_top_up_usd(10.999, 0.0, 0.0, 0.0), 9.99);
        assert_eq!(isolated_margin_top_up_usd(10.996, 0.0, 0.0, 0.0), 9.99);

        // Negative clamping on every parameter independently.
        assert_eq!(isolated_margin_top_up_usd(-50.0, 0.0, 0.0, 0.0), 0.0);
        assert_eq!(isolated_margin_top_up_usd(10.0, 0.0, 0.0, -100.0), 9.0);
        assert_eq!(isolated_margin_top_up_usd(10.0, -5.0, 10.0, 0.0), 9.0);
        assert_eq!(isolated_margin_top_up_usd(10.0, 5.0, -10.0, 0.0), 9.0);

        // Non-finite inputs on every parameter independently.
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(isolated_margin_top_up_usd(bad, 1.0, 10.0, 0.0), 0.0);
            assert_eq!(isolated_margin_top_up_usd(100.0, bad, 10.0, 0.0), 0.0);
            assert_eq!(isolated_margin_top_up_usd(100.0, 1.0, bad, 0.0), 0.0);
            assert_eq!(isolated_margin_top_up_usd(100.0, 1.0, 10.0, bad), 0.0);
        }
    }
}

#[cfg(test)]
mod prop_tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    use proptest::prelude::*;

    use super::{
        isolated_margin_top_up_usd, update_auto_recording_pool, update_auto_recording_pool_simple,
        MarginReservationGuard, MarginReservations,
    };
    use crate::strategy::testkit;
    use crate::venues::hyperliquid::sign::{
        update_isolated_margin_action_json, update_isolated_margin_action_mp, usd_to_ntli,
    };

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn p_i4_margin_reservations_conservation(
            avail_a in 10.0f64..1000.0,
            avail_b in 10.0f64..1000.0,
            reqs in prop::collection::vec((1.0f64..300.0, 1.0f64..300.0, any::<bool>()), 1..20),
        ) {
            let pool = Arc::new(MarginReservations::default());
            let mut guards = Vec::new();
            let mut used_a = 0.0;
            let mut used_b = 0.0;

            for (ma, mb, same_acc) in reqs {
                if same_acc {
                    let res = pool.try_reserve_pair("acc-a", ma, avail_a, "acc-a", mb, avail_a);
                    let fits = ma + mb <= (avail_a - used_a).max(0.0) + 1e-9;
                    prop_assert_eq!(res.is_ok(), fits);
                    if let Ok(g) = res {
                        used_a += ma + mb;
                        guards.push(g);
                    }
                } else {
                    let res = pool.try_reserve_pair("acc-a", ma, avail_a, "acc-b", mb, avail_b);
                    let fits = ma <= (avail_a - used_a).max(0.0) + 1e-9
                        && mb <= (avail_b - used_b).max(0.0) + 1e-9;
                    prop_assert_eq!(res.is_ok(), fits);
                    if let Ok(g) = res {
                        used_a += ma;
                        used_b += mb;
                        guards.push(g);
                    }
                }
                prop_assert!(used_a <= avail_a + 1e-6);
                prop_assert!(used_b <= avail_b + 1e-6);
            }

            drop(guards);
            let full = pool.try_reserve_pair("acc-a", avail_a, avail_a, "acc-b", avail_b, avail_b);
            prop_assert!(full.is_ok(), "after releasing all guards, full balance must be reservable");
        }

        #[test]
        fn p_i4_margin_reservations_exact_ledger_with_interleaved_drops(
            avail_a in 0.0f64..500.0,
            avail_b in 0.0f64..500.0,
            ops in prop::collection::vec(
                (0u8..3, 0.0f64..200.0, 0.0f64..200.0, 0usize..16),
                1..40,
            ),
        ) {
            let pool = Arc::new(MarginReservations::default());
            let mut active: Vec<(MarginReservationGuard, f64, f64)> = Vec::new();
            let mut used_a = 0.0f64;
            let mut used_b = 0.0f64;

            for (kind, ma, mb, drop_idx) in ops {
                match kind {
                    0 => {
                        // Same-account with distinct avail_a, avail_b (exercises min).
                        let eff = (avail_a.min(avail_b) - used_a).max(0.0);
                        let res = pool.try_reserve_pair("acc-a", ma, avail_a, "acc-a", mb, avail_b);
                        let fits = ma + mb <= eff + 1e-9;
                        prop_assert_eq!(res.is_ok(), fits);
                        if let Ok(g) = res {
                            used_a += ma + mb;
                            active.push((g, ma + mb, 0.0));
                        }
                    }
                    1 => {
                        // Distinct accounts.
                        let eff_a = (avail_a - used_a).max(0.0);
                        let eff_b = (avail_b - used_b).max(0.0);
                        let res = pool.try_reserve_pair("acc-a", ma, avail_a, "acc-b", mb, avail_b);
                        let fits = ma <= eff_a + 1e-9 && mb <= eff_b + 1e-9;
                        prop_assert_eq!(res.is_ok(), fits);
                        if let Ok(g) = res {
                            used_a += ma;
                            used_b += mb;
                            active.push((g, ma, mb));
                        }
                    }
                    _ => {
                        // Interleaved drop of an arbitrary active guard.
                        if !active.is_empty() {
                            let idx = drop_idx % active.len();
                            let (g, da, db) = active.swap_remove(idx);
                            drop(g);
                            used_a = (used_a - da).max(0.0);
                            if used_a <= 1e-9 {
                                used_a = 0.0;
                            }
                            used_b = (used_b - db).max(0.0);
                            if used_b <= 1e-9 {
                                used_b = 0.0;
                            }
                        }
                    }
                }
                let snap = pool.reserved.lock().unwrap_or_else(|e| e.into_inner());
                let got_a = snap.get("acc-a").copied().unwrap_or(0.0);
                let got_b = snap.get("acc-b").copied().unwrap_or(0.0);
                prop_assert!((got_a - used_a).abs() < 1e-7, "acc-a mismatch: got={got_a}, expected={used_a}");
                prop_assert!((got_b - used_b).abs() < 1e-7, "acc-b mismatch: got={got_b}, expected={used_b}");
            }

            drop(active);
            let snap = pool.reserved.lock().unwrap_or_else(|e| e.into_inner());
            prop_assert!(snap.is_empty(), "reserved map must be empty after dropping all guards");
        }

        #[test]
        fn p_i6_auto_recording_pool_invariants(
            max_len1 in 1usize..=20,
            max_len2 in 1usize..=20,
            universe_sz in 1usize..=30,
            init_indices in prop::collection::vec(0usize..30, 0..10),
            mins in prop::collection::vec(0usize..90, 30..=30),
        ) {
            let ranked: Vec<String> = (0..universe_sz).map(|i| format!("SYM{i}")).collect();
            let mut progress: HashMap<String, usize> = HashMap::new();
            for (i, sym) in ranked.iter().enumerate() {
                progress.insert(sym.clone(), mins[i]);
            }
            let mut pool: Vec<String> = init_indices
                .into_iter()
                .map(|i| format!("SYM{i}"))
                .collect();
            let valid_set: HashSet<&str> = ranked.iter().map(|s| s.as_str()).collect();
            let prev_valid: Vec<String> = {
                let mut seen = HashSet::new();
                pool.iter()
                    .filter(|s| valid_set.contains(s.as_str()) && seen.insert((*s).clone()))
                    .cloned()
                    .collect()
            };

            update_auto_recording_pool(&mut pool, &ranked, &progress, max_len1);
            prop_assert_eq!(pool.len(), ranked.len().min(max_len1));
            let uniq: HashSet<&str> = pool.iter().map(|s| s.as_str()).collect();
            prop_assert_eq!(uniq.len(), pool.len());
            for s in &pool {
                prop_assert!(valid_set.contains(s.as_str()));
            }
            for s in prev_valid.iter().take(max_len1) {
                prop_assert!(pool.contains(s));
            }

            let mut reversed = ranked.clone();
            reversed.reverse();
            let before_rev = pool.clone();
            update_auto_recording_pool(&mut pool, &reversed, &progress, max_len2);
            prop_assert!(pool.len() <= max_len2);
            for s in before_rev.iter().take(max_len2) {
                prop_assert!(pool.contains(s));
            }
        }

        #[test]
        fn p_i6_auto_recording_pool_exact_order_and_idempotence(
            max_len in 0usize..=15,
            init_ids in prop::collection::vec(0usize..12, 0..20),
            ranked_ids in prop::collection::vec(0usize..12, 0..20),
        ) {
            let mut pool: Vec<String> = init_ids.iter().map(|i| format!("S{i}")).collect();
            let ranked: Vec<String> = ranked_ids.iter().map(|i| format!("S{i}")).collect();

            // Independent reference oracle:
            // 1. Unique valid symbols from `pool` in original order.
            // 2. Followed by unique remaining symbols from `ranked` in `ranked` order.
            // 3. Truncated to `max_len`.
            let valid: HashSet<&str> = ranked.iter().map(|s| s.as_str()).collect();
            let mut oracle: Vec<String> = Vec::new();
            for s in &pool {
                if valid.contains(s.as_str()) && !oracle.contains(s) {
                    oracle.push(s.clone());
                }
            }
            for s in &ranked {
                if !oracle.contains(s) {
                    oracle.push(s.clone());
                }
            }
            oracle.truncate(max_len);

            update_auto_recording_pool_simple(&mut pool, &ranked, max_len);
            prop_assert_eq!(&pool, &oracle);

            // Idempotence: a second update with the same ranked_bases and max_len is a no-op.
            update_auto_recording_pool_simple(&mut pool, &ranked, max_len);
            prop_assert_eq!(&pool, &oracle);
        }

        #[test]
        fn prop_effective_auto_pool_size_bounds(raw in 0usize..500) {
            let mut p = testkit::params();
            p.auto_pool_size = raw;
            let eff = p.effective_auto_pool_size();
            if raw == 0 {
                prop_assert_eq!(eff, 200);
            } else if raw <= 200 {
                prop_assert_eq!(eff, raw);
            } else {
                prop_assert_eq!(eff, 200);
            }
        }

        #[test]
        fn p_n37_isolated_margin_top_up_and_ntli_invariants(
            avail in -100.0f64..100_000.0,
            delta_avail in 0.0f64..1_000.0,
            rem_pairs in -5.0f64..20.0,
            margin in -50.0f64..5_000.0,
            consumed in -50.0f64..5_000.0,
        ) {
            let top_up = isolated_margin_top_up_usd(avail, rem_pairs, margin, consumed);
            prop_assert!(top_up >= 0.0 && top_up.is_finite());

            // Exact closed-form oracle check.
            let eff_avail = (avail - consumed.max(0.0)).max(0.0);
            let reserve = rem_pairs.max(0.0) * margin.max(0.0) + 1.0;
            let raw = (eff_avail - reserve).max(0.0);
            let expected = (raw * 100.0).floor() / 100.0;
            prop_assert!((top_up - expected).abs() < 1e-12, "top_up={top_up}, expected={expected}");

            // Cent-floor bounds: top_up <= raw and (if raw > 0) top_up > raw - 0.01.
            prop_assert!(top_up <= raw + 1e-12);
            if raw > 0.0 {
                prop_assert!(top_up + 0.01 > raw - 1e-9);
            }
            // Exact 2-decimal-place quantization.
            prop_assert!((top_up * 100.0 - (top_up * 100.0).round()).abs() < 1e-9);

            // Monotonicity.
            prop_assert!(isolated_margin_top_up_usd(avail + delta_avail, rem_pairs, margin, consumed) + 1e-9 >= top_up);
            prop_assert!(isolated_margin_top_up_usd(avail, rem_pairs.max(0.0) + 1.0, margin.max(0.0), consumed) <= top_up + 1e-9);
            prop_assert!(isolated_margin_top_up_usd(avail, rem_pairs, margin, consumed.max(0.0) + 10.0) <= top_up + 1e-9);
            prop_assert_eq!(isolated_margin_top_up_usd(f64::NAN, rem_pairs, margin, consumed), 0.0);
            prop_assert_eq!(isolated_margin_top_up_usd(f64::INFINITY, rem_pairs, margin, consumed), 0.0);

            if top_up > 0.0 {
                let left = eff_avail - top_up;
                prop_assert!(left + 1e-6 >= rem_pairs.max(0.0) * margin.max(0.0) + 1.0);
                let ntli = usd_to_ntli(top_up).expect("finite USD must encode to ntli");
                prop_assert_eq!(ntli, (top_up * 1_000_000.0).round() as i64);
                prop_assert!(ntli >= 0);
                let mp = update_isolated_margin_action_mp(0, true, ntli);
                let mut buf = Vec::new();
                crate::venues::hyperliquid::signing::encode_msgpack(&mp, &mut buf);
                prop_assert!(!buf.is_empty());
                let j = update_isolated_margin_action_json(0, true, ntli);
                prop_assert_eq!(j["type"].as_str(), Some("updateIsolatedMargin"));
                prop_assert_eq!(j["ntli"].as_i64(), Some(ntli));
            }
        }
    }
}
