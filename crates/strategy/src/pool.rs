//! Auto-mode common-symbol pool and rolling 24h premium analyzer (`AutoPool`).
//!
//! - Uses [`MarketCatalog::rank_common_symbols_with_max_diff`] to discover
//!   tradeable common symbols between two venues (capped at 200).
//! - Pins/unpins live order books via [`RealtimeEngine::set_pinned_for`] under
//!   an owner-scoped key (`strategy:<id>`) so subscriptions never leak.
//! - Records rolling 24h executable spread samples and ranks candidates by
//!   net space + trigger frequency to produce [`AutoPoolAnalysis`] and
//!   [`PremiumAnalysis`].

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, RwLock};

use deun_market_data::{CommonSymbolRank, MarketCatalog, RealtimeEngine};

use crate::config::{
    AUTO_MIN_LOWER_BPS, AUTO_MIN_UPPER_BPS, AutoPoolAnalysis, AutoPoolEntry,
    MAX_AUTO_RECORDING_SYMBOLS, PremiumAnalysis, TriggerTier,
};

const WINDOW_MS: i64 = 24 * 60 * 60 * 1000;
const MAX_SAMPLES_PER_PAIR: usize = 86_400;
const WARMUP_MIN_SAMPLES: usize = 30;
const DEFAULT_TIERS_BPS: [f64; 5] = [4.0, 8.0, 12.0, 20.0, 30.0];

/// One timestamped executable spread sample for a symbol pair.
#[derive(Clone, Copy, Debug)]
pub struct PremiumSample {
    pub ts_ms: i64,
    pub mid_premium_bps: f64,
    pub sell_a_buy_b_bps: f64,
    pub buy_a_sell_b_bps: f64,
}

/// Rolling premium sampler and Auto-mode candidate ranker.
pub struct AutoPool {
    catalog: Arc<MarketCatalog>,
    realtime: Arc<RealtimeEngine>,
    /// Keyed by canonical `pair_key` (`"{ex_a}:{sym_a}|{ex_b}:{sym_b}"`).
    samples: RwLock<HashMap<String, VecDeque<PremiumSample>>>,
}

impl AutoPool {
    pub fn new(catalog: Arc<MarketCatalog>, realtime: Arc<RealtimeEngine>) -> Self {
        Self {
            catalog,
            realtime,
            samples: RwLock::new(HashMap::new()),
        }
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

    /// Record one spread sample for `pair_key`, pruning samples older than 24h.
    pub fn record_sample(&self, pair_key: &str, sample: PremiumSample) {
        if !sample.mid_premium_bps.is_finite()
            || !sample.sell_a_buy_b_bps.is_finite()
            || !sample.buy_a_sell_b_bps.is_finite()
        {
            return;
        }
        let mut g = self.samples.write().unwrap_or_else(|e| e.into_inner());
        let q = g.entry(pair_key.to_string()).or_default();
        q.push_back(sample);
        let cutoff = sample.ts_ms - WINDOW_MS;
        while let Some(front) = q.front() {
            if front.ts_ms < cutoff || q.len() > MAX_SAMPLES_PER_PAIR {
                q.pop_front();
            } else {
                break;
            }
        }
    }

    /// Compute mean-reversion calibration ([`PremiumAnalysis`]) for one pair.
    pub fn analyze_pair(&self, pair_key: &str, fee_bps_total: f64) -> PremiumAnalysis {
        let g = self.samples.read().unwrap_or_else(|e| e.into_inner());
        let Some(buf) = g.get(pair_key) else {
            return PremiumAnalysis {
                minutes: 0.0,
                samples: 0,
                midline: 0.0,
                upper: 0.0,
                lower: 0.0,
                trigger_per_day: vec![],
                warnings: vec!["暂无采样数据".to_string()],
            };
        };
        analyze_samples(buf, fee_bps_total)
    }

    /// Rank all monitored symbols in `candidates` and produce [`AutoPoolAnalysis`].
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

        let g = self.samples.read().unwrap_or_else(|e| e.into_inner());
        let mut entries = Vec::with_capacity(candidates.len());
        let mut ready_count = 0usize;
        let mut warmup_count = 0usize;
        let mut qualified_count = 0usize;

        for c in candidates {
            let pk = Self::pair_key(exchange_a, &c.symbol_a, exchange_b, &c.symbol_b);
            let Some(buf) = g.get(&pk) else {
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
            };

            let analysis = analyze_samples(buf, fee_bps_total);
            let is_warmup = analysis.samples < WARMUP_MIN_SAMPLES;
            if is_warmup {
                warmup_count += 1;
            } else {
                ready_count += 1;
            }

            let net_upper = (analysis.upper - fee_bps_total).max(0.0);
            let net_lower = (analysis.lower - fee_bps_total).max(0.0);
            let upper_ok = !is_warmup && net_upper >= min_up;
            let lower_ok = !is_warmup && net_lower >= min_lo;
            let qualified = upper_ok && lower_ok;
            if qualified {
                qualified_count += 1;
            }

            let rt_room = net_upper + net_lower;
            let (sell_pd, buy_pd) = analysis
                .trigger_per_day
                .first()
                .map(|t| (t.sell_per_day, t.buy_per_day))
                .unwrap_or((0.0, 0.0));
            let min_freq = sell_pd.min(buy_pd);
            let space_score = rt_room.min(60.0) / 60.0 * 60.0;
            let freq_score = (min_freq.min(48.0) / 48.0) * 40.0;
            let total_score = if qualified {
                space_score + freq_score
            } else {
                0.0
            };

            entries.push(AutoPoolEntry {
                rank: None,
                symbol: c.base_symbol.clone(),
                pair_key: pk,
                minutes: analysis.minutes,
                samples: analysis.samples,
                is_warmup,
                midline_bps: Some(analysis.midline),
                upper_bps: Some(analysis.upper),
                lower_bps: Some(analysis.lower),
                rt_room_bps: Some(rt_room),
                sell_min_per_day: sell_pd,
                buy_min_per_day: buy_pd,
                min_freq_per_day: min_freq,
                space_score,
                freq_score,
                total_score,
                upper_ok,
                lower_ok,
                qualified,
                is_top_hit: false,
                tiers: analysis.trigger_per_day,
            });
        }

        entries.sort_by(|a, b| {
            b.qualified
                .cmp(&a.qualified)
                .then_with(|| {
                    b.total_score
                        .partial_cmp(&a.total_score)
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
                .then_with(|| b.samples.cmp(&a.samples))
                .then_with(|| a.symbol.cmp(&b.symbol))
        });

        let mut next_rank = 1usize;
        for entry in &mut entries {
            if entry.qualified {
                entry.rank = Some(next_rank);
                if next_rank == 1 {
                    entry.is_top_hit = true;
                }
                next_rank += 1;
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

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if sorted.len() == 1 {
        return sorted[0];
    }
    let pos = (sorted.len() - 1) as f64 * p.clamp(0.0, 1.0);
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    if lo == hi {
        sorted[lo]
    } else {
        let frac = pos - lo as f64;
        sorted[lo] * (1.0 - frac) + sorted[hi] * frac
    }
}

fn analyze_samples(buf: &VecDeque<PremiumSample>, fee_bps_total: f64) -> PremiumAnalysis {
    let n = buf.len();
    if n == 0 {
        return PremiumAnalysis {
            minutes: 0.0,
            samples: 0,
            midline: 0.0,
            upper: 0.0,
            lower: 0.0,
            trigger_per_day: vec![],
            warnings: vec!["暂无采样数据".to_string()],
        };
    }

    let first_ts = buf.front().map(|s| s.ts_ms).unwrap_or(0);
    let last_ts = buf.back().map(|s| s.ts_ms).unwrap_or(first_ts);
    let minutes = ((last_ts - first_ts).max(0) as f64) / 60_000.0;

    let mut mids: Vec<f64> = buf.iter().map(|s| s.mid_premium_bps).collect();
    mids.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let midline = percentile(&mids, 0.50);

    let mut up_devs: Vec<f64> = buf
        .iter()
        .map(|s| s.sell_a_buy_b_bps - midline)
        .collect();
    up_devs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let upper = percentile(&up_devs, 0.90);

    let mut lo_devs: Vec<f64> = buf
        .iter()
        .map(|s| s.buy_a_sell_b_bps + midline)
        .collect();
    lo_devs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let lower = percentile(&lo_devs, 0.90);

    let days = (minutes / 1440.0).max(1.0 / 1440.0);
    let tiers: Vec<TriggerTier> = DEFAULT_TIERS_BPS
        .iter()
        .map(|&bw| {
            // I14 / CE4 invariant: when net p90 space is non-positive, trigger frequency must be 0.0.
            let sell_pd = if upper <= 0.0 {
                0.0
            } else {
                let sell_hits = buf
                    .iter()
                    .filter(|s| s.sell_a_buy_b_bps >= midline + bw + fee_bps_total)
                    .count() as f64;
                (sell_hits / days).min(1440.0)
            };
            let buy_pd = if lower <= 0.0 {
                0.0
            } else {
                let buy_hits = buf
                    .iter()
                    .filter(|s| s.buy_a_sell_b_bps >= -midline + bw + fee_bps_total)
                    .count() as f64;
                (buy_hits / days).min(1440.0)
            };
            TriggerTier {
                bandwidth: bw,
                per_day: sell_pd.min(buy_pd),
                sell_per_day: sell_pd,
                buy_per_day: buy_pd,
            }
        })
        .collect();

    let mut warnings = Vec::new();
    if n < WARMUP_MIN_SAMPLES {
        warnings.push(format!("样本数不足（{n}/{WARMUP_MIN_SAMPLES}），仍在预热中"));
    }

    PremiumAnalysis {
        minutes,
        samples: n,
        midline,
        upper,
        lower,
        trigger_per_day: tiers,
        warnings,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_pool_ranks_qualified_symbol_as_top_hit() {
        let catalog = Arc::new(MarketCatalog::new());
        let realtime = RealtimeEngine::new(Arc::clone(&catalog));
        let pool = AutoPool::new(catalog, realtime);

        let pk_good = AutoPool::pair_key("hyperliquid", "SOL", "lighter", "SOL");
        let pk_flat = AutoPool::pair_key("hyperliquid", "BTC", "lighter", "BTC");
        for i in 0..60 {
            let ts = 1_000_000 + i * 60_000;
            let swing = if i % 2 == 0 { 15.0 } else { -15.0 };
            pool.record_sample(
                &pk_good,
                PremiumSample {
                    ts_ms: ts,
                    mid_premium_bps: swing,
                    sell_a_buy_b_bps: swing.max(0.0),
                    buy_a_sell_b_bps: (-swing).max(0.0),
                },
            );
            pool.record_sample(
                &pk_flat,
                PremiumSample {
                    ts_ms: ts,
                    mid_premium_bps: 0.5,
                    sell_a_buy_b_bps: 0.5,
                    buy_a_sell_b_bps: 0.5,
                },
            );
        }

        let candidates = vec![
            CommonSymbolRank {
                base_symbol: "BTC".into(),
                symbol_a: "BTC".into(),
                symbol_b: "BTC".into(),
                price_a: Some(90000.0),
                price_b: Some(90000.0),
                spread_bps: 0.5,
                max_leverage_a: Some(50),
                max_leverage_b: Some(50),
                max_leverage: Some(50),
                volume_24h_usd: 1e9,
            },
            CommonSymbolRank {
                base_symbol: "SOL".into(),
                symbol_a: "SOL".into(),
                symbol_b: "SOL".into(),
                price_a: Some(100.0),
                price_b: Some(100.0),
                spread_bps: 15.0,
                max_leverage_a: Some(20),
                max_leverage_b: Some(20),
                max_leverage: Some(20),
                volume_24h_usd: 5e8,
            },
        ];

        let analysis = pool.analyze_pool("hyperliquid", "lighter", &candidates, 2.0, 4.0, 4.0);
        assert_eq!(analysis.qualified_count, 1);
        assert_eq!(analysis.entries[0].symbol, "SOL");
        assert!(analysis.entries[0].is_top_hit);
        assert_eq!(analysis.entries[0].rank, Some(1));
        assert!(!analysis.entries[1].qualified);
    }
}
