//! 1-minute bucketed 24h spread premium tracker (`PremiumTracker`).
//!
//! Fixes P0-4, P0-8, and P1-3:
//! - Aggregates high-frequency ticks into 1-minute buckets (`minute_ts = ts_ms / 60_000 * 60_000`),
//!   capping memory at [`MAX_MINUTE_BUCKETS`] (`1440` = 24h) per pair regardless of tick rate.
//! - Caches [`PremiumAnalysis`] per `(pair_key, minute_ts, fee_bps)` so repeated reads inside
//!   the same minute are O(1) with zero array sorting on the 100ms hot path.
//! - Judges warmup strictly by true valid minute count ([`WARMUP_MIN_MINUTES`]), never defeated
//!   by 10Hz ticks completing in 3 seconds.
//! - Computes full 11-tier trigger frequencies: `[1.0, 1.5, 2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0, 15.0, 20.0]`.
//! - Persists & hydrates 24h minute buckets via an optional injected [`PremiumStore`].

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, RwLock};

use crate::spread::config::{PremiumAnalysis, TriggerTier};
use crate::store::{PremiumMinuteRow, PremiumStore};

/// 24-hour rolling window in milliseconds.
pub const PREMIUM_WINDOW_MS: i64 = 24 * 60 * 60 * 1000;
/// Maximum 1-minute buckets retained per pair (24h = 1440 minutes).
pub const MAX_MINUTE_BUCKETS: usize = 1440;
/// Minimum distinct valid minutes required before a pair leaves warmup.
pub const WARMUP_MIN_MINUTES: usize = 30;
/// Full 11-tier trigger frequency bandwidths in bps.
pub const PREMIUM_TIERS_BPS: [f64; 11] = [
    1.0, 1.5, 2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0, 15.0, 20.0,
];

/// One timestamped executable spread sample for a symbol pair.
#[derive(Clone, Copy, Debug)]
pub struct PremiumSample {
    pub ts_ms: i64,
    pub mid_premium_bps: f64,
    pub sell_a_buy_b_bps: f64,
    pub buy_a_sell_b_bps: f64,
}

#[derive(Clone, Debug)]
pub struct MinuteBucket {
    pub minute_ts: i64,
    pub mid_bps: f64,
    pub sell_a_buy_b_bps: f64,
    pub buy_a_sell_b_bps: f64,
    pub count: u32,
}

impl MinuteBucket {
    fn from_sample(minute_ts: i64, s: PremiumSample) -> Self {
        Self {
            minute_ts,
            mid_bps: s.mid_premium_bps,
            sell_a_buy_b_bps: s.sell_a_buy_b_bps,
            buy_a_sell_b_bps: s.buy_a_sell_b_bps,
            count: 1,
        }
    }

    fn merge(&mut self, s: PremiumSample) {
        let n = f64::from(self.count);
        let next_n = n + 1.0;
        self.mid_bps = (self.mid_bps * n + s.mid_premium_bps) / next_n;
        // Track peak executable spread excursion within the minute so p90 &
        // trigger-tier frequencies accurately reflect tradable opportunities.
        self.sell_a_buy_b_bps = self.sell_a_buy_b_bps.max(s.sell_a_buy_b_bps);
        self.buy_a_sell_b_bps = self.buy_a_sell_b_bps.max(s.buy_a_sell_b_bps);
        self.count = self.count.saturating_add(1);
    }

    fn to_row(&self, pair_key: &str) -> PremiumMinuteRow {
        PremiumMinuteRow {
            pair_key: pair_key.to_string(),
            minute_ts: self.minute_ts,
            mid_bps: self.mid_bps,
            sell_a_buy_b_bps: self.sell_a_buy_b_bps,
            buy_a_sell_b_bps: self.buy_a_sell_b_bps,
        }
    }
}

#[derive(Clone)]
struct CachedStats {
    minute_ts: i64,
    bucket_len: usize,
    fee_bits: u64,
    analysis: PremiumAnalysis,
}

#[derive(Default)]
struct TrackerInner {
    buckets: HashMap<String, VecDeque<MinuteBucket>>,
    cache: HashMap<String, CachedStats>,
}

/// Floor any millisecond timestamp to its 1-minute bucket start.
pub fn floor_minute_ts(ts_ms: i64) -> i64 {
    ts_ms.div_euclid(60_000) * 60_000
}

/// Thread-safe 1-minute bucketed 24h premium sampler with O(1) per-minute stats cache.
pub struct PremiumTracker {
    inner: RwLock<TrackerInner>,
    store: RwLock<Option<Arc<dyn PremiumStore>>>,
}

impl Default for PremiumTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl PremiumTracker {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(TrackerInner::default()),
            store: RwLock::new(None),
        }
    }

    /// Inject an optional [`PremiumStore`] for 24h hydration and non-blocking minute writes.
    pub fn set_store(&self, store: Arc<dyn PremiumStore>) {
        *self.store.write().unwrap_or_else(|e| e.into_inner()) = Some(store);
    }

    /// Hydrate recent 24h minute buckets from the injected [`PremiumStore`].
    pub fn hydrate_from_store(&self, now_ms: i64) -> usize {
        let store = self.store.read().unwrap_or_else(|e| e.into_inner()).clone();
        let Some(store) = store else {
            return 0;
        };
        let since_ms = floor_minute_ts(now_ms - PREMIUM_WINDOW_MS);
        let rows = match store.load_recent_minutes(since_ms) {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!("[premium] failed to hydrate recent minutes from store: {e}");
                return 0;
            }
        };
        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let mut loaded = 0usize;
        for row in rows {
            if !row.mid_bps.is_finite()
                || !row.sell_a_buy_b_bps.is_finite()
                || !row.buy_a_sell_b_bps.is_finite()
            {
                continue;
            }
            let q = g.buckets.entry(row.pair_key.clone()).or_default();
            if let Some(last) = q.back_mut()
                && last.minute_ts == row.minute_ts
            {
                last.mid_bps = row.mid_bps;
                last.sell_a_buy_b_bps = row.sell_a_buy_b_bps;
                last.buy_a_sell_b_bps = row.buy_a_sell_b_bps;
            } else {
                q.push_back(MinuteBucket {
                    minute_ts: row.minute_ts,
                    mid_bps: row.mid_bps,
                    sell_a_buy_b_bps: row.sell_a_buy_b_bps,
                    buy_a_sell_b_bps: row.buy_a_sell_b_bps,
                    count: 1,
                });
                while q.len() > MAX_MINUTE_BUCKETS {
                    q.pop_front();
                }
            }
            loaded += 1;
        }
        g.cache.clear();
        loaded
    }

    /// Record one spread sample into its 1-minute bucket.
    ///
    /// - Caps memory at [`MAX_MINUTE_BUCKETS`] (1440) per pair.
    /// - Persists completed or updated minute buckets asynchronously via [`PremiumStore`].
    pub fn record_sample(&self, pair_key: &str, sample: PremiumSample) {
        if !sample.mid_premium_bps.is_finite()
            || !sample.sell_a_buy_b_bps.is_finite()
            || !sample.buy_a_sell_b_bps.is_finite()
        {
            return;
        }
        let minute_ts = floor_minute_ts(sample.ts_ms);
        let cutoff = minute_ts - PREMIUM_WINDOW_MS;
        let mut persist_rows: Vec<PremiumMinuteRow> = Vec::new();

        {
            let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
            let q = g.buckets.entry(pair_key.to_string()).or_default();
            let mut rolled_new_minute = false;

            if let Some(back) = q.back_mut() {
                if back.minute_ts == minute_ts {
                    back.merge(sample);
                    // Persist updated current minute bucket on first sample or significant change.
                    if back.count == 1 || back.count.is_multiple_of(30) {
                        persist_rows.push(back.to_row(pair_key));
                    }
                } else if minute_ts > back.minute_ts {
                    // Flush finalized previous minute bucket + persist new minute bucket.
                    persist_rows.push(back.to_row(pair_key));
                    let nb = MinuteBucket::from_sample(minute_ts, sample);
                    persist_rows.push(nb.to_row(pair_key));
                    q.push_back(nb);
                    rolled_new_minute = true;
                } else {
                    // Ignore out-of-order stale tick from an earlier minute.
                    return;
                }
            } else {
                let nb = MinuteBucket::from_sample(minute_ts, sample);
                persist_rows.push(nb.to_row(pair_key));
                q.push_back(nb);
                rolled_new_minute = true;
            }

            while let Some(front) = q.front() {
                if front.minute_ts < cutoff || q.len() > MAX_MINUTE_BUCKETS {
                    q.pop_front();
                } else {
                    break;
                }
            }

            if rolled_new_minute {
                g.cache.remove(pair_key);
            }
        }

        if !persist_rows.is_empty()
            && let Some(store) = self.store.read().unwrap_or_else(|e| e.into_inner()).clone()
        {
            for row in persist_rows {
                store.upsert_minute(row);
            }
        }
    }

    /// Number of distinct 1-minute buckets currently retained for `pair_key`.
    pub fn minute_count(&self, pair_key: &str) -> usize {
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .buckets
            .get(pair_key)
            .map_or(0, VecDeque::len)
    }

    /// Analyze a pair with O(1) per-minute cache hit.
    pub fn analyze_pair(&self, pair_key: &str, fee_bps_total: f64) -> PremiumAnalysis {
        let fee_bits = fee_bps_total.to_bits();
        {
            let g = self.inner.read().unwrap_or_else(|e| e.into_inner());
            let Some(q) = g.buckets.get(pair_key) else {
                return empty_analysis();
            };
            let Some(back) = q.back() else {
                return empty_analysis();
            };
            if let Some(c) = g.cache.get(pair_key)
                && c.minute_ts == back.minute_ts
                && c.bucket_len == q.len()
                && c.fee_bits == fee_bits
            {
                return c.analysis.clone();
            }
        }

        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let Some(q) = g.buckets.get(pair_key) else {
            return empty_analysis();
        };
        let Some(back) = q.back() else {
            return empty_analysis();
        };
        let minute_ts = back.minute_ts;
        let bucket_len = q.len();
        let analysis = analyze_minute_buckets(q, fee_bps_total);
        g.cache.insert(
            pair_key.to_string(),
            CachedStats {
                minute_ts,
                bucket_len,
                fee_bits,
                analysis: analysis.clone(),
            },
        );
        analysis
    }
}

fn empty_analysis() -> PremiumAnalysis {
    PremiumAnalysis {
        minutes: 0.0,
        samples: 0,
        midline: 0.0,
        upper: 0.0,
        lower: 0.0,
        trigger_per_day: vec![],
        warnings: vec!["暂无采样数据".to_string()],
    }
}

/// Compute p50 midline, p90 upper/lower excursions, and full 11-tier daily
/// trigger frequencies over a deque of 1-minute buckets.
pub fn analyze_minute_buckets(
    buckets: &VecDeque<MinuteBucket>,
    fee_bps_total: f64,
) -> PremiumAnalysis {
    let valid_minutes = buckets.len();
    if valid_minutes == 0 {
        return empty_analysis();
    }

    let minutes = valid_minutes as f64;
    let scale_to_day = 1440.0 / minutes.max(1.0);

    let mut mids: Vec<f64> = buckets.iter().map(|b| b.mid_bps).collect();
    mids.sort_by(|a, b| a.total_cmp(b));
    let midline = percentile_sorted(&mids, 0.50);

    let mut up_devs: Vec<f64> = buckets
        .iter()
        .map(|b| b.sell_a_buy_b_bps - midline)
        .collect();
    let mut lo_devs: Vec<f64> = buckets
        .iter()
        .map(|b| b.buy_a_sell_b_bps + midline)
        .collect();
    up_devs.sort_by(|a, b| a.total_cmp(b));
    lo_devs.sort_by(|a, b| a.total_cmp(b));

    let upper = percentile_sorted(&up_devs, 0.90).max(0.0);
    let lower = percentile_sorted(&lo_devs, 0.90).max(0.0);

    let fee = fee_bps_total.max(0.0);
    let mut tiers = Vec::with_capacity(PREMIUM_TIERS_BPS.len());
    for bw in PREMIUM_TIERS_BPS {
        let thresh = bw + fee;
        let sell_hits = if upper > 0.0 {
            buckets
                .iter()
                .filter(|b| b.sell_a_buy_b_bps - midline >= thresh)
                .count()
        } else {
            0
        };
        let buy_hits = if lower > 0.0 {
            buckets
                .iter()
                .filter(|b| b.buy_a_sell_b_bps + midline >= thresh)
                .count()
        } else {
            0
        };
        let sell_pd = (sell_hits as f64) * scale_to_day;
        let buy_pd = (buy_hits as f64) * scale_to_day;
        tiers.push(TriggerTier {
            bandwidth: bw,
            per_day: sell_pd + buy_pd,
            sell_per_day: sell_pd,
            buy_per_day: buy_pd,
        });
    }

    let mut warnings = Vec::new();
    if valid_minutes < WARMUP_MIN_MINUTES {
        warnings.push(format!(
            "有效分钟样本不足（{valid_minutes}/{WARMUP_MIN_MINUTES} 分钟），统计仍在预热"
        ));
    }

    PremiumAnalysis {
        minutes,
        samples: valid_minutes,
        midline,
        upper,
        lower,
        trigger_per_day: tiers,
        warnings,
    }
}

/// Legacy/test helper accepting raw [`PremiumSample`]s and aggregating them into
/// 1-minute buckets before computing [`PremiumAnalysis`].
pub fn analyze_samples(samples: &VecDeque<PremiumSample>, fee_bps_total: f64) -> PremiumAnalysis {
    let mut buckets: VecDeque<MinuteBucket> = VecDeque::new();
    for &s in samples {
        if !s.mid_premium_bps.is_finite()
            || !s.sell_a_buy_b_bps.is_finite()
            || !s.buy_a_sell_b_bps.is_finite()
        {
            continue;
        }
        let m = floor_minute_ts(s.ts_ms);
        if let Some(back) = buckets.back_mut()
            && back.minute_ts == m
        {
            back.merge(s);
        } else {
            buckets.push_back(MinuteBucket::from_sample(m, s));
            while buckets.len() > MAX_MINUTE_BUCKETS {
                buckets.pop_front();
            }
        }
    }
    analyze_minute_buckets(&buckets, fee_bps_total)
}

pub(crate) fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p.clamp(0.0, 1.0)).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn minute_bucketing_caps_24h_at_1440_even_under_10hz_ticks() {
        let tracker = PremiumTracker::new();
        let pk = "hyperliquid:BTC|lighter:BTC";
        // Simulate 1500 minutes with 10 ticks per minute (15,000 samples).
        for m in 0..1500i64 {
            for t in 0..10i64 {
                tracker.record_sample(
                    pk,
                    PremiumSample {
                        ts_ms: m * 60_000 + t * 100,
                        mid_premium_bps: 0.5,
                        sell_a_buy_b_bps: 8.0,
                        buy_a_sell_b_bps: 7.0,
                    },
                );
            }
        }
        assert_eq!(tracker.minute_count(pk), MAX_MINUTE_BUCKETS);
        let analysis = tracker.analyze_pair(pk, 1.0);
        assert_eq!(analysis.samples, MAX_MINUTE_BUCKETS);
        assert_eq!(analysis.trigger_per_day.len(), 11);
        assert_eq!(analysis.trigger_per_day[0].bandwidth, 1.0);
        assert_eq!(analysis.trigger_per_day[10].bandwidth, 20.0);
    }

    #[test]
    fn high_freq_ticks_within_one_minute_cannot_bypass_warmup() {
        let tracker = PremiumTracker::new();
        let pk = "hyperliquid:SOL|lighter:SOL";
        // 500 ticks in 50 seconds -> still only 1 valid minute!
        for i in 0..500i64 {
            tracker.record_sample(
                pk,
                PremiumSample {
                    ts_ms: 60_000 + i * 100,
                    mid_premium_bps: 0.0,
                    sell_a_buy_b_bps: 12.0,
                    buy_a_sell_b_bps: 12.0,
                },
            );
        }
        assert_eq!(tracker.minute_count(pk), 1);
        let a = tracker.analyze_pair(pk, 0.0);
        assert_eq!(a.samples, 1);
        assert!(!a.warnings.is_empty());
    }
}
