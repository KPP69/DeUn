//! Auto-mode common-symbol pool and 50/50 average-rank percentile ranker (`AutoPool`).
//!
//! Fixes P0-3, P0-4, P0-8:
//! - Delegates 24h 1-minute bucket recording & caching to [`PremiumTracker`].
//! - Ranks qualified symbols by **50/50 average-rank percentile**
//!   (`0.5 * space_percentile + 0.5 * min_freq_percentile`).
//! - Enforces **strict position-holding symbol lock** ([`select_active_symbol`]):
//!   while `active_symbol` has any open position or active round on either leg,
//!   ranking changes NEVER switch `active_symbol`.
//! - Designed to be refreshed on a low-frequency cadence ([`POOL_SYNC_INTERVAL_MS`], 20s)
//!   rather than inside the 100ms signal loop.

use std::sync::Arc;

use deun_market_data::{CommonSymbolRank, MarketCatalog, RealtimeEngine};

use crate::spread::config::{
    AUTO_MIN_LOWER_BPS, AUTO_MIN_UPPER_BPS, AutoPoolAnalysis, AutoPoolEntry,
    MAX_AUTO_RECORDING_SYMBOLS, PremiumAnalysis,
};
use crate::spread::premium::{PremiumSample, PremiumTracker, WARMUP_MIN_MINUTES};
use crate::store::PremiumStore;

/// Low-frequency pool sync & ranking interval (20 seconds).
pub const POOL_SYNC_INTERVAL_MS: i64 = 20_000;

/// Rolling 24h premium sampler and Auto-mode candidate ranker.
pub struct AutoPool {
    catalog: Arc<MarketCatalog>,
    realtime: Arc<RealtimeEngine>,
    premium: Arc<PremiumTracker>,
}

impl AutoPool {
    pub fn new(catalog: Arc<MarketCatalog>, realtime: Arc<RealtimeEngine>) -> Self {
        Self {
            catalog,
            realtime,
            premium: Arc::new(PremiumTracker::new()),
        }
    }

    pub fn premium(&self) -> Arc<PremiumTracker> {
        Arc::clone(&self.premium)
    }

    pub fn set_store(&self, store: Arc<dyn PremiumStore>) {
        self.premium.set_store(store);
    }

    pub fn hydrate_from_store(&self, now_ms: i64) -> usize {
        self.premium.hydrate_from_store(now_ms)
    }

    pub fn pair_key(ex_a: &str, sym_a: &str, ex_b: &str, sym_b: &str) -> String {
        format!("{ex_a}:{sym_a}|{ex_b}:{sym_b}")
    }

    /// Refresh the Auto-mode common-symbol pool and pin their books in [`RealtimeEngine`].
    pub fn sync_pinned_pool(
        &self,
        owner_id: &str,
        exchange_a: &str,
        exchange_b: &str,
        max_price_diff_bps: f64,
        pool_size: usize,
    ) -> Vec<CommonSymbolRank> {
        let cap = if pool_size == 0 {
            MAX_AUTO_RECORDING_SYMBOLS
        } else {
            pool_size.min(MAX_AUTO_RECORDING_SYMBOLS)
        };
        let ranked = self.catalog.rank_common_symbols_with_max_diff(
            exchange_a,
            exchange_b,
            "spread",
            max_price_diff_bps,
        );
        let selected: Vec<CommonSymbolRank> = ranked.iter().take(cap).cloned().collect();

        let mut pairs = Vec::with_capacity(selected.len() * 2);
        for item in &selected {
            pairs.push((exchange_a.to_string(), item.symbol_a.clone()));
            pairs.push((exchange_b.to_string(), item.symbol_b.clone()));
        }
        self.realtime.replace_wanted_for(owner_id, pairs);
        selected
    }

    /// Release all pinned subscriptions owned by `owner_id`.
    pub fn clear_pinned(&self, owner_id: &str) {
        self.realtime.release_all_for(owner_id);
    }

    /// Record one spread sample into its 1-minute bucket.
    pub fn record_sample(&self, pair_key: &str, sample: PremiumSample) {
        self.premium.record_sample(pair_key, sample);
    }

    /// Compute mean-reversion calibration ([`PremiumAnalysis`]) for one pair (O(1) within minute).
    pub fn analyze_pair(&self, pair_key: &str, fee_bps_total: f64) -> PremiumAnalysis {
        self.premium.analyze_pair(pair_key, fee_bps_total)
    }

    /// Rank ALL ready symbols (`valid_minutes >= 30`) across the entire pool using
    /// **50/50 average-rank percentile** (`0.5 * space_percentile + 0.5 * min_freq_percentile`),
    /// then scan top-down to mark the first symbol meeting `net_upper >= min_upper && net_lower >= min_lower`
    /// as `is_top_hit = true`.
    ///
    /// All `upper_bps`, `lower_bps`, and `rt_room_bps` values are net-of-fee.
    pub fn analyze_pool(
        &self,
        exchange_a: &str,
        exchange_b: &str,
        candidates: &[CommonSymbolRank],
        fee_bps_total: f64,
        min_upper_bps: f64,
        min_lower_bps: f64,
    ) -> AutoPoolAnalysis {
        let min_up = if min_upper_bps > 0.0 {
            min_upper_bps
        } else {
            AUTO_MIN_UPPER_BPS
        };
        let min_lo = if min_lower_bps > 0.0 {
            min_lower_bps
        } else {
            AUTO_MIN_LOWER_BPS
        };

        let mut entries = Vec::with_capacity(candidates.len());
        let mut ready_count = 0usize;
        let mut warmup_count = 0usize;
        let mut qualified_count = 0usize;
        let mut ready_indices: Vec<usize> = Vec::new();

        for c in candidates {
            let pk = Self::pair_key(exchange_a, &c.symbol_a, exchange_b, &c.symbol_b);
            let valid_minutes = self.premium.minute_count(&pk);
            if valid_minutes == 0 {
                warmup_count += 1;
                entries.push(AutoPoolEntry {
                    rank: None,
                    symbol: c.base_symbol.clone(),
                    pair_key: pk,
                    minutes: 0.0,
                    samples: 0,
                    is_warmup: true,
                    midline_bps: None,
                    upper_bps: None,
                    lower_bps: None,
                    rt_room_bps: None,
                    sell_min_per_day: 0.0,
                    buy_min_per_day: 0.0,
                    min_freq_per_day: 0.0,
                    space_score: 0.0,
                    freq_score: 0.0,
                    total_score: 0.0,
                    upper_ok: false,
                    lower_ok: false,
                    qualified: false,
                    is_top_hit: false,
                    tiers: vec![],
                });
                continue;
            }

            let analysis = self.premium.analyze_pair(&pk, fee_bps_total);
            let is_warmup = valid_minutes < WARMUP_MIN_MINUTES;
            let idx = entries.len();
            if is_warmup {
                warmup_count += 1;
            } else {
                ready_count += 1;
                ready_indices.push(idx);
            }

            // `analysis.upper` and `analysis.lower` are already net-of-fee.
            let net_upper = analysis.upper;
            let net_lower = analysis.lower;
            let upper_ok = !is_warmup && net_upper >= min_up;
            let lower_ok = !is_warmup && net_lower >= min_lo;
            let qualified = upper_ok && lower_ok;
            if qualified {
                qualified_count += 1;
            }
            let rt_room = net_upper + net_lower;

            // Pick the tier closest to `min_up.min(min_lo)` (default 4.0 bps) for min_freq_per_day.
            let target_bw = min_up.min(min_lo);
            let (sell_pd, buy_pd) = analysis
                .trigger_per_day
                .iter()
                .min_by(|a, b| {
                    (a.bandwidth - target_bw)
                        .abs()
                        .total_cmp(&(b.bandwidth - target_bw).abs())
                })
                .map(|t| (t.sell_per_day, t.buy_per_day))
                .unwrap_or((0.0, 0.0));
            let min_freq = sell_pd.min(buy_pd);

            entries.push(AutoPoolEntry {
                rank: None,
                symbol: c.base_symbol.clone(),
                pair_key: pk,
                minutes: analysis.minutes,
                samples: analysis.samples,
                is_warmup,
                midline_bps: Some(analysis.midline),
                upper_bps: Some(net_upper),
                lower_bps: Some(net_lower),
                rt_room_bps: Some(rt_room),
                sell_min_per_day: sell_pd,
                buy_min_per_day: buy_pd,
                min_freq_per_day: min_freq,
                space_score: 0.0,
                freq_score: 0.0,
                total_score: 0.0,
                upper_ok,
                lower_ok,
                qualified,
                is_top_hit: false,
                tiers: analysis.trigger_per_day,
            });
        }

        // Rank ALL ready symbols (>= 30m) across the entire pool before threshold matching.
        if !ready_indices.is_empty() {
            let space_vals: Vec<f64> = ready_indices
                .iter()
                .map(|&i| entries[i].rt_room_bps.unwrap_or(0.0))
                .collect();
            let freq_vals: Vec<f64> = ready_indices
                .iter()
                .map(|&i| entries[i].min_freq_per_day)
                .collect();

            let space_pcts = average_rank_percentiles(&space_vals);
            let freq_pcts = average_rank_percentiles(&freq_vals);

            for (pos, &entry_idx) in ready_indices.iter().enumerate() {
                let s_pct = space_pcts[pos] * 100.0;
                let f_pct = freq_pcts[pos] * 100.0;
                entries[entry_idx].space_score = s_pct;
                entries[entry_idx].freq_score = f_pct;
                entries[entry_idx].total_score = 0.5 * s_pct + 0.5 * f_pct;
            }
        }

        // Sort: ready before warmup, then total_score desc, rt_room desc, samples desc, symbol asc.
        entries.sort_by(|a, b| {
            a.is_warmup
                .cmp(&b.is_warmup)
                .then_with(|| {
                    b.total_score
                        .partial_cmp(&a.total_score)
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
                .then_with(|| {
                    b.rt_room_bps
                        .unwrap_or(0.0)
                        .partial_cmp(&a.rt_room_bps.unwrap_or(0.0))
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
                .then_with(|| b.samples.cmp(&a.samples))
                .then_with(|| a.symbol.cmp(&b.symbol))
        });

        // Assign full-pool rank to all ready symbols, and mark the first qualified hit top-down.
        let mut next_rank = 1usize;
        let mut found_top_hit = false;
        for entry in &mut entries {
            if !entry.is_warmup {
                entry.rank = Some(next_rank);
                next_rank += 1;
                if entry.qualified && !found_top_hit {
                    entry.is_top_hit = true;
                    found_top_hit = true;
                }
            }
        }

        AutoPoolAnalysis {
            fees_bps: fee_bps_total,
            min_upper_bps: min_up,
            min_lower_bps: min_lo,
            window_hours: 24.0,
            total_pool: candidates.len(),
            ready_count,
            warmup_count,
            qualified_count,
            entries,
        }
    }
}

/// Compute average-rank percentiles in `[0.0, 1.0]` for a slice of metric values.
/// Higher value = higher percentile (1.0 for unique maximum; 1.0 for single item;
/// tied values share the mean of their rank positions).
pub fn average_rank_percentiles(values: &[f64]) -> Vec<f64> {
    let n = values.len();
    if n == 0 {
        return vec![];
    }
    if n == 1 {
        return vec![1.0];
    }
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by(|&a, &b| values[a].total_cmp(&values[b]));

    let mut out = vec![0.0; n];
    let denom = (n - 1) as f64;
    let mut i = 0;
    while i < n {
        let mut j = i + 1;
        while j < n && (values[order[j]] - values[order[i]]).abs() <= 1e-12 {
            j += 1;
        }
        // Average zero-based rank of tied group [i, j).
        let avg_rank = 0.5 * ((i + (j - 1)) as f64);
        let pct = (avg_rank / denom).clamp(0.0, 1.0);
        for &idx in &order[i..j] {
            out[idx] = pct;
        }
        i = j;
    }
    out
}

/// Enforce **P0-3 strict position-holding symbol lock** in Auto mode:
/// - If `has_open_position_or_round` is true and `current_active` is `Some(sym)`,
///   ALWAYS keep `sym` locked — NEVER switch to a new rank #1!
/// - Otherwise select the highest-ranked qualified symbol not currently in cooldown.
pub fn select_active_symbol(
    current_active: Option<&str>,
    has_open_position_or_round: bool,
    analysis: &AutoPoolAnalysis,
    is_symbol_cooled_down: impl Fn(&str) -> bool,
) -> Option<String> {
    if has_open_position_or_round
        && let Some(active) = current_active
        && !active.is_empty()
    {
        return Some(active.to_string());
    }
    analysis
        .entries
        .iter()
        .find(|e| e.qualified && !is_symbol_cooled_down(&e.symbol))
        .map(|e| e.symbol.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn average_rank_percentiles_handles_ties_and_order() {
        let p = average_rank_percentiles(&[10.0, 20.0, 20.0, 40.0]);
        // Ranks: 10->0, 20->avg(1,2)=1.5, 40->3; /3 => [0.0, 0.5, 0.5, 1.0]
        assert!((p[0] - 0.0).abs() < 1e-9);
        assert!((p[1] - 0.5).abs() < 1e-9);
        assert!((p[2] - 0.5).abs() < 1e-9);
        assert!((p[3] - 1.0).abs() < 1e-9);
    }

    #[test]
    fn select_active_symbol_strictly_locks_during_open_position() {
        let analysis = AutoPoolAnalysis {
            fees_bps: 2.0,
            min_upper_bps: 4.0,
            min_lower_bps: 4.0,
            window_hours: 24.0,
            total_pool: 2,
            ready_count: 2,
            warmup_count: 0,
            qualified_count: 2,
            entries: vec![
                AutoPoolEntry {
                    rank: Some(1),
                    symbol: "ETH".into(),
                    pair_key: "a:ETH|b:ETH".into(),
                    minutes: 60.0,
                    samples: 60,
                    is_warmup: false,
                    midline_bps: Some(0.0),
                    upper_bps: Some(15.0),
                    lower_bps: Some(15.0),
                    rt_room_bps: Some(26.0),
                    sell_min_per_day: 20.0,
                    buy_min_per_day: 20.0,
                    min_freq_per_day: 20.0,
                    space_score: 100.0,
                    freq_score: 100.0,
                    total_score: 100.0,
                    upper_ok: true,
                    lower_ok: true,
                    qualified: true,
                    is_top_hit: true,
                    tiers: vec![],
                },
                AutoPoolEntry {
                    rank: Some(2),
                    symbol: "BTC".into(),
                    pair_key: "a:BTC|b:BTC".into(),
                    minutes: 60.0,
                    samples: 60,
                    is_warmup: false,
                    midline_bps: Some(0.0),
                    upper_bps: Some(10.0),
                    lower_bps: Some(10.0),
                    rt_room_bps: Some(16.0),
                    sell_min_per_day: 10.0,
                    buy_min_per_day: 10.0,
                    min_freq_per_day: 10.0,
                    space_score: 0.0,
                    freq_score: 0.0,
                    total_score: 0.0,
                    upper_ok: true,
                    lower_ok: true,
                    qualified: true,
                    is_top_hit: false,
                    tiers: vec![],
                },
            ],
        };

        // Holding BTC -> MUST stay locked on BTC even though ETH is rank #1!
        assert_eq!(
            select_active_symbol(Some("BTC"), true, &analysis, |_| false),
            Some("BTC".to_string())
        );
        // Flat -> rotates to rank #1 ETH!
        assert_eq!(
            select_active_symbol(Some("BTC"), false, &analysis, |_| false),
            Some("ETH".to_string())
        );
        // Flat with ETH cooled down -> skips to BTC!
        assert_eq!(
            select_active_symbol(Some("BTC"), false, &analysis, |s| s == "ETH"),
            Some("BTC".to_string())
        );
    }
}
