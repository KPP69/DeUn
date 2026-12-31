//! Mean-reversion calibration (record-only): sample the
//! two legs' books once a second into per-minute premium rows, and
//! analyze those rows into a midline / upper / lower band.
//!
//! The recorder is driven by the runner: a `record_only` instance
//! never evaluates or orders, it only feeds `Recorder::sample`.
//! One sampling task per pair_key — the recorder throttles to one
//! sample per second per pair_key, so several instances sharing a
//! pair deduplicate naturally. Rows live in SQLite
//! (`premium_minutes`, 90-day retention, pruned at startup).

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use serde::Serialize;

use crate::core::types::OrderBook;
use crate::core::util::now_ms;
use crate::data_engine::DataEngine;

use crate::strategy::LegRef;

/// Rows older than this are deleted at startup.
const RETENTION_MS: i64 = 90 * 24 * 3600 * 1000;
/// A minute with fewer valid seconds is dropped by the analysis.
const MIN_SAMPLES: i64 = 10;
/// Fewer valid minutes than this, and the analysis warns.
const MIN_MINUTES: usize = 30;
/// Candidate bandwidths (bps) for the per-day trigger count.
const BANDWIDTHS: [f64; 11] = [1.0, 1.5, 2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0, 15.0, 20.0];

/// Stable pair key: `exchangeA|symbolA|exchangeB|symbolB`. `|` never
/// appears in exchange ids or symbols (symbols may contain `:` like
/// `io:BTC`, so `:` is NOT a safe separator). The frontend builds the
/// same string for the analyze call.
pub fn pair_key(a: &LegRef, b: &LegRef) -> String {
    format!(
        "{}|{}|{}|{}",
        a.exchange_id, a.symbol, b.exchange_id, b.symbol
    )
}

/// One minute row (only the fields the analysis and tests use).
#[derive(Clone, Debug)]
struct Minute {
    minute_ts: i64,
    premium_close: f64,
    sell_edge_max: f64,
    buy_edge_max: f64,
    samples: i64,
}

/// Default lookback hydrated into the in-memory midline ring cache (24h).
const DEFAULT_CACHE_WINDOW_MS: i64 = 24 * 3_600_000;
/// Short-term lookback window (2h) for midline drift detection against 24h midline.
const DRIFT_WINDOW_MS: i64 = 2 * 3_600_000;
/// Minimum valid minutes within the last 2h required to evaluate midline drift.
const DRIFT_MIN_MINUTES: usize = 15;
/// Floor tolerance (bps) for 2h-vs-24h midline drift.
const DRIFT_FLOOR_BPS: f64 = 6.0;

/// Qualification constants (0.0 = pure live-data auto-adaptation requiring strict > 0.0 net room):
/// - `upper_bps >= min_upper_bps` when `min_upper_bps > 0.0`, else `upper_bps > 0.0` (default 0.0)
/// - `lower_bps >= min_lower_bps` when `min_lower_bps > 0.0`, else `lower_bps > 0.0` (default 0.0)
/// - Auto-filled execution bands use the measured p90 `upper_bps` / `lower_bps` directly.
pub const AUTO_MIN_UPPER_BPS: f64 = 0.0;
pub const AUTO_MIN_LOWER_BPS: f64 = 0.0;

/// Rolling 24h statistical profile for one pair (computed from recorded
/// `premium_minutes`, cached in O(1) per minute bucket).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RollingProfile {
    pub midline_bps: f64,
    /// Measured p90 upper net room (after `fees_bps`, unclamped).
    pub upper_bps: f64,
    /// Measured p90 lower net room (after `fees_bps`, unclamped).
    pub lower_bps: f64,
    /// Whether this pair passes the historical qualification gate:
    /// `upper_bps >= min_upper && lower_bps >= min_lower`.
    pub qualified: bool,
    /// Sell-direction (upper) trigger minutes scaled to 24h at `upper_bps`.
    pub sell_min_per_day: f64,
    /// Buy-direction (lower) trigger minutes scaled to 24h at `lower_bps`.
    pub buy_min_per_day: f64,
    /// Bidirectional min trigger minutes per day (`min(sell_min_per_day, buy_min_per_day)`).
    pub min_freq_per_day: f64,
    pub valid_minutes: usize,
    /// Median premium (bps) over the last 2h (`None` when < `DRIFT_MIN_MINUTES`).
    pub midline_2h_bps: Option<f64>,
    /// Absolute drift `|midline_2h_bps - midline_bps|` (0.0 when `midline_2h_bps` is `None`).
    pub drift_bps: f64,
    /// True when recent 2h midline drifted away from 24h midline beyond `max(min(upper, lower), 6.0)`
    /// or 6h-vs-18h normalized net drift ratio `NDR >= 0.5`.
    pub drifting: bool,
    /// Time-decayed exclusive single-slot round-trips per day (2-bar confirmed, 5m gap reset).
    pub rt_per_day: f64,
    /// Unweighted completed round-trips in the rolling window.
    pub raw_rt: usize,
    /// Recent 2h IQR divided by 24h IQR (1.0 when < 15 recent minutes).
    pub vol_ratio: f64,
    /// True when `vol_ratio > 2.5` over >= 15 recent 2h minutes (pre-depeg whipsaw veto).
    pub vol_diverging: bool,
    /// Expected conservative daily yield in bps:
    /// `trip_bps * w_rt_day * (raw_rt / (raw_rt + 2.0)) * vol_pen * tail_pen`.
    pub expected_bps_per_day: f64,
}

/// Per-`(db_path, pair_key)` in-memory ring of qualifying minute summaries
/// `(minute_ts, premium_close, sell_edge_max, buy_edge_max)` with
/// `samples >= MIN_SAMPLES`, ordered by ascending `minute_ts`.
#[derive(Default)]
struct MidlineRing {
    points: VecDeque<(i64, f64, f64, f64)>,
    window_ms: i64,
    /// Cached `(cutoff_minute, window_ms, rounded_midline, valid_count)` so
    /// hot-path `rolling_midline` / `recent_minute_count` run in O(1) with
    /// zero heap allocation and zero sorting between minute rollovers.
    cached_summary: Option<(i64, i64, f64, usize)>,
    /// Cached `(cutoff_minute, window_ms, fees_bits, min_side_bits, min_rt_bits, RollingProfile)`
    /// so hot-path `rolling_profile_with_thresholds` runs in O(1) between minute rollovers.
    cached_profile: Option<(i64, i64, u64, u64, u64, RollingProfile)>,
}

/// Global per-DB in-memory ring cache for `rolling_midline` / `recent_minute_count`.
/// Keyed by `(db.paths.db_path, pair_key)` so parallel unit tests stay 100% isolated.
static MIDLINE_CACHE: OnceLock<RwLock<HashMap<(PathBuf, String), MidlineRing>>> = OnceLock::new();

fn midline_cache() -> &'static RwLock<HashMap<(PathBuf, String), MidlineRing>> {
    MIDLINE_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

fn cache_push_minute(
    db: &DataEngine,
    pair_key: &str,
    minute_ts: i64,
    premium_close: f64,
    sell_edge_max: f64,
    buy_edge_max: f64,
    samples: i64,
) {
    let key = (db.paths.db_path.clone(), pair_key.to_string());
    let mut map = crate::core::util::write_recover(midline_cache());
    let Some(ring) = map.get_mut(&key) else {
        // Not hydrated yet; first `rolling_midline` / `rolling_profile` will hydrate from SQLite.
        return;
    };
    ring.cached_summary = None;
    ring.cached_profile = None;
    if samples < MIN_SAMPLES {
        ring.points.retain(|&(ts, _, _, _)| ts != minute_ts);
        return;
    }
    let pt = (minute_ts, premium_close, sell_edge_max, buy_edge_max);
    match ring.points.back_mut() {
        Some(last) if last.0 == minute_ts => {
            *last = pt;
        }
        Some(last) if last.0 < minute_ts => {
            ring.points.push_back(pt);
        }
        None => {
            ring.points.push_back(pt);
        }
        Some(_) => {
            // Out-of-order insert: replace if present, else insert keeping ascending order.
            if let Some(existing) = ring.points.iter_mut().find(|p| p.0 == minute_ts) {
                *existing = pt;
            } else {
                let pos = ring
                    .points
                    .iter()
                    .position(|&(ts, _, _, _)| ts > minute_ts)
                    .unwrap_or(ring.points.len());
                ring.points.insert(pos, pt);
            }
        }
    }
    let cutoff = minute_ts - ring.window_ms;
    while matches!(ring.points.front(), Some(&(ts, _, _, _)) if ts < cutoff) {
        ring.points.pop_front();
    }
}

fn cache_clear_db(db: &DataEngine) {
    crate::core::util::write_recover(midline_cache()).retain(|(p, _), _| p != &db.paths.db_path);
}

#[cfg(test)]
pub(crate) fn invalidate_midline_cache(db: &DataEngine, pair_key: &str) {
    crate::core::util::write_recover(midline_cache())
        .remove(&(db.paths.db_path.clone(), pair_key.to_string()));
}

/// Ensure the per-`(db_path, pair_key)` RAM ring is hydrated for at least
/// `window_ms` (one-time SQLite read on cold start, zero SQLite I/O thereafter).
fn ensure_ring_hydrated(db: &DataEngine, pair_key: &str, window_ms: i64, now: i64) -> Option<()> {
    let key = (db.paths.db_path.clone(), pair_key.to_string());
    {
        let map = crate::core::util::read_recover(midline_cache());
        if let Some(ring) = map.get(&key) {
            if ring.window_ms >= window_ms {
                return Some(());
            }
        }
    }
    let hydrate_window_ms = window_ms.max(DEFAULT_CACHE_WINDOW_MS);
    let hydrate_since = now - hydrate_window_ms;
    let rows = query_minutes(db, pair_key, hydrate_since).ok()?;
    let points: VecDeque<(i64, f64, f64, f64)> = rows
        .into_iter()
        .filter(|r| r.samples >= MIN_SAMPLES)
        .map(|r| (r.minute_ts, r.premium_close, r.sell_edge_max, r.buy_edge_max))
        .collect();
    crate::core::util::write_recover(midline_cache()).insert(
        key,
        MidlineRing {
            points,
            window_ms: hydrate_window_ms,
            cached_summary: None,
            cached_profile: None,
        },
    );
    Some(())
}

/// Return `(rounded_median_bps, valid_count)` in O(1) when the current minute
/// bucket is already cached, recomputing at most once per minute per pair.
fn cached_midline_summary(
    db: &DataEngine,
    pair_key: &str,
    window_hours: i64,
) -> Option<(f64, usize)> {
    let now = now_ms();
    let window_ms = window_hours.max(1) * 3_600_000;
    let cutoff = now - window_ms;
    let cutoff_min = cutoff / 60_000;
    ensure_ring_hydrated(db, pair_key, window_ms, now)?;
    let key = (db.paths.db_path.clone(), pair_key.to_string());

    // Fast path: shared read lock, O(1), zero allocation, zero sorting.
    {
        let map = crate::core::util::read_recover(midline_cache());
        if let Some(ring) = map.get(&key) {
            if let Some((c_min, c_win, mid, cnt)) = ring.cached_summary {
                if c_min == cutoff_min && c_win == window_ms {
                    return Some((mid, cnt));
                }
            }
        }
    }

    // Recompute once per minute bucket and cache on the ring.
    {
        let mut map = crate::core::util::write_recover(midline_cache());
        if let Some(ring) = map.get_mut(&key) {
            let mut vals: Vec<f64> = ring
                .points
                .iter()
                .filter(|&&(ts, _, _, _)| ts >= cutoff)
                .map(|&(_, close, _, _)| close)
                .collect();
            let cnt = vals.len();
            let mid = round1(median_in_place(&mut vals));
            ring.cached_summary = Some((cutoff_min, window_ms, mid, cnt));
            return Some((mid, cnt));
        }
    }
    None
}

/// One bandwidth tier's expected trigger minutes per day of observation.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct TriggerTier {
    pub bandwidth: f64,
    /// Combined (either direction) trigger minutes per day.
    pub per_day: f64,
    /// Sell-A / Buy-B (upper band) trigger minutes per day.
    pub sell_per_day: f64,
    /// Buy-A / Sell-B (lower band) trigger minutes per day.
    pub buy_per_day: f64,
}

/// Conservative single-trip net spread (bps) assuming entering at one band and
/// closing at 50% reversion toward the opposite band (no `.max(0.0)` clamping).
/// Returns `0.0` if either input is non-finite.
pub fn conservative_single_trip_bps(upper_bps: f64, lower_bps: f64) -> f64 {
    if !upper_bps.is_finite() || !lower_bps.is_finite() {
        return 0.0;
    }
    (upper_bps + 0.5 * lower_bps).min(lower_bps + 0.5 * upper_bps)
}

/// What `analyze_premium` returns (manual single-symbol 24h calibration).
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct PremiumAnalysis {
    /// Valid minutes used (samples >= 10).
    #[cfg_attr(test, ts(type = "number"))]
    pub minutes: i64,
    /// Total valid seconds across those minutes.
    #[cfg_attr(test, ts(type = "number"))]
    pub samples: i64,
    pub midline: f64,
    pub upper: f64,
    pub lower: f64,
    pub min_trip_bps: f64,
    pub trigger_per_day: Vec<TriggerTier>,
    pub warnings: Vec<String>,
}

/// One symbol row in the Auto-pool 24h calibration ranking table.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct AutoPoolEntry {
    pub rank: Option<usize>,
    pub symbol: String,
    pub pair_key: String,
    pub minutes: usize,
    #[cfg_attr(test, ts(type = "number"))]
    pub samples: i64,
    pub is_warmup: bool,
    pub midline_bps: Option<f64>,
    pub upper_bps: Option<f64>,
    pub lower_bps: Option<f64>,
    pub rt_room_bps: Option<f64>,
    pub min_trip_bps: Option<f64>,
    pub sell_min_per_day: f64,
    pub buy_min_per_day: f64,
    pub min_freq_per_day: f64,
    pub space_score: f64,
    pub freq_score: f64,
    pub total_score: f64,
    pub upper_ok: bool,
    pub lower_ok: bool,
    pub drifting: bool,
    #[serde(default)]
    pub vol_diverging: bool,
    pub drift_bps: f64,
    pub qualified: bool,
    pub is_top_hit: bool,
    pub tiers: Vec<TriggerTier>,
}

/// Full Auto-pool 24h calibration ranking returned to the frontend `AnalyzePanel`.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct AutoPoolAnalysis {
    pub fees_bps: f64,
    pub min_upper_bps: f64,
    pub min_lower_bps: f64,
    #[cfg_attr(test, ts(type = "number"))]
    pub window_hours: i64,
    pub total_pool: usize,
    pub ready_count: usize,
    pub warmup_count: usize,
    pub qualified_count: usize,
    pub entries: Vec<AutoPoolEntry>,
}

/// In-memory aggregation for one pair_key's current minute.
#[derive(Clone, Debug, Default)]
pub(crate) struct MinuteAgg {
    minute_ts: i64,
    bid_a: f64,
    ask_a: f64,
    bid_b: f64,
    ask_b: f64,
    premium_open: f64,
    premium_high: f64,
    premium_low: f64,
    premium_close: f64,
    premium_sum: f64,
    premium_sum_sq: f64,
    sell_edge_max: f64,
    buy_edge_max: f64,
    samples: i64,
    last_sample_sec: i64,
}

/// Per-pair minute aggregator. `sample` is called on each event-driven
/// strategy tick; it records at most once per second per pair.
#[derive(Default)]
pub struct Recorder {
    aggs: HashMap<String, MinuteAgg>,
}

#[cfg(test)]
impl Recorder {
    /// Samples recorded for one pair_key in the current minute.
    pub fn samples_for(&self, pair_key: &str) -> i64 {
        self.aggs.get(pair_key).map(|a| a.samples).unwrap_or(0)
    }
}

impl Recorder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Pure in-memory aggregation for one sample; returns `Some((pair_key, done))`
    /// on minute rollover so callers can batch-flush up to 200 pairs in a single
    /// SQLite transaction off the Tokio worker thread.
    pub(crate) fn sample_collect_finished(
        &mut self,
        pair_key: &str,
        book_a: &OrderBook,
        book_b: &OrderBook,
        now: i64,
    ) -> Option<(String, MinuteAgg)> {
        let second = now / 1000;
        let minute = now / 60_000 * 60_000;
        let agg = self.aggs.entry(pair_key.to_string()).or_default();
        if agg.samples > 0 && agg.last_sample_sec == second {
            return None;
        }
        let mut finished = None;
        if agg.samples > 0 && agg.minute_ts != minute {
            let done = std::mem::take(agg);
            if done.samples > 0 {
                finished = Some((pair_key.to_string(), done));
            }
            agg.minute_ts = minute;
        }
        if agg.samples == 0 {
            agg.minute_ts = minute;
        }
        // Zero-allocation L1 read directly off `&OrderBook` (eliminates 4 Vec clones/sec/pair).
        let (Some(bid_a), Some(ask_a), Some(bid_b), Some(ask_b)) = (
            book_a.bids.first().map(|l| l.0),
            book_a.asks.first().map(|l| l.0),
            book_b.bids.first().map(|l| l.0),
            book_b.asks.first().map(|l| l.0),
        ) else {
            return finished;
        };
        if !(bid_a > 0.0
            && ask_a > 0.0
            && bid_b > 0.0
            && ask_b > 0.0
            && bid_a.is_finite()
            && ask_a.is_finite()
            && bid_b.is_finite()
            && ask_b.is_finite())
        {
            return finished;
        }
        let mid_a = (bid_a + ask_a) / 2.0;
        let mid_b = (bid_b + ask_b) / 2.0;
        if mid_b <= 0.0 {
            return finished;
        }
        // Mid premium: positive when A is expensive (same direction
        // as the sell edge). Edges match `spread::premiums` identically.
        let premium = (mid_a / mid_b - 1.0) * 10_000.0;
        let sell_edge = (bid_a / ask_b - 1.0) * 10_000.0;
        let buy_edge = (bid_b / ask_a - 1.0) * 10_000.0;
        if !premium.is_finite() || !sell_edge.is_finite() || !buy_edge.is_finite() {
            return finished;
        }
        if agg.samples == 0 {
            agg.premium_open = premium;
            agg.premium_high = premium;
            agg.premium_low = premium;
            agg.sell_edge_max = sell_edge;
            agg.buy_edge_max = buy_edge;
        } else {
            agg.premium_high = agg.premium_high.max(premium);
            agg.premium_low = agg.premium_low.min(premium);
            agg.sell_edge_max = agg.sell_edge_max.max(sell_edge);
            agg.buy_edge_max = agg.buy_edge_max.max(buy_edge);
        }
        agg.premium_close = premium;
        agg.premium_sum += premium;
        agg.premium_sum_sq += premium * premium;
        agg.bid_a = bid_a;
        agg.ask_a = ask_a;
        agg.bid_b = bid_b;
        agg.ask_b = ask_b;
        agg.samples += 1;
        agg.last_sample_sec = second;
        finished
    }

    /// Record one sample (both books must already be fresh). On a
    /// minute rollover the finished minute is written to SQLite.
    /// A DB error is returned, never panics; the runner logs it.
    pub fn sample(
        &mut self,
        db: &DataEngine,
        pair_key: &str,
        book_a: &OrderBook,
        book_b: &OrderBook,
        now: i64,
    ) -> Result<(), String> {
        if let Some((pk, done)) = self.sample_collect_finished(pair_key, book_a, book_b, now) {
            insert_minutes_batch(db, &[(pk, done)])?;
        }
        Ok(())
    }
}

/// Batch-write finished minute aggregations inside a single SQLite transaction.
pub(crate) fn insert_minutes_batch(
    db: &DataEngine,
    batch: &[(String, MinuteAgg)],
) -> Result<(), String> {
    if batch.is_empty() {
        return Ok(());
    }
    {
        let conn = db.lock();
        conn.execute_batch("BEGIN IMMEDIATE")
            .map_err(|e| format!("开启溢价批写事务失败：{e}"))?;
        let mut stmt = match conn.prepare_cached(
            "INSERT OR REPLACE INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
               premium_open, premium_high, premium_low, premium_close, premium_mean,
               premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
        ) {
            Ok(s) => s,
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(format!("准备溢价批写语句失败：{e}"));
            }
        };
        for (pair_key, agg) in batch {
            if agg.samples == 0 {
                continue;
            }
            let mean = agg.premium_sum / agg.samples as f64;
            let var = (agg.premium_sum_sq / agg.samples as f64 - mean * mean).max(0.0);
            if let Err(e) = stmt.execute(rusqlite::params![
                pair_key,
                agg.minute_ts,
                agg.bid_a,
                agg.ask_a,
                agg.bid_b,
                agg.ask_b,
                agg.premium_open,
                agg.premium_high,
                agg.premium_low,
                agg.premium_close,
                mean,
                var.sqrt(),
                agg.sell_edge_max,
                agg.buy_edge_max,
                agg.samples,
            ]) {
                drop(stmt);
                let _ = conn.execute_batch("ROLLBACK");
                return Err(format!("批量写入溢价分钟数据失败：{e}"));
            }
        }
        drop(stmt);
        conn.execute_batch("COMMIT")
            .map_err(|e| format!("提交溢价批写事务失败：{e}"))?;
    }
    for (pair_key, agg) in batch {
        if agg.samples > 0 {
            cache_push_minute(
                db,
                pair_key,
                agg.minute_ts,
                agg.premium_close,
                agg.sell_edge_max,
                agg.buy_edge_max,
                agg.samples,
            );
        }
    }
    Ok(())
}

/// Cold-start batch hydration: loads all unhydrated `pair_keys` in a single
/// `WHERE pair_key IN (...)` query instead of up to 200 individual SELECTs.
/// Pure-RAM check returning all `pair_keys` whose ring is not yet hydrated for `hours`.
pub(crate) fn unhydrated_pair_keys(
    db: &DataEngine,
    pair_keys: &[String],
    hours: i64,
) -> Vec<String> {
    let window_ms = hours.max(1) * 3_600_000;
    let map = crate::core::util::read_recover(midline_cache());
    pair_keys
        .iter()
        .filter(|pk| {
            !map.get(&(db.paths.db_path.clone(), (*pk).clone()))
                .is_some_and(|ring| ring.window_ms >= window_ms)
        })
        .cloned()
        .collect()
}

fn chunked_in_params(since: i64, chunk: &[String]) -> (String, Vec<rusqlite::types::Value>) {
    let placeholders: String = (0..chunk.len())
        .map(|i| format!("?{}", i + 2))
        .collect::<Vec<_>>()
        .join(",");
    let mut params: Vec<rusqlite::types::Value> = Vec::with_capacity(chunk.len() + 1);
    params.push(rusqlite::types::Value::Integer(since));
    for pk in chunk {
        params.push(rusqlite::types::Value::Text(pk.clone()));
    }
    (placeholders, params)
}

pub(crate) fn hydrate_rings_batch(
    db: &DataEngine,
    pair_keys: &[String],
    hours: i64,
) -> Result<(), String> {
    let window_ms = (hours.max(1) * 3_600_000).max(DEFAULT_CACHE_WINDOW_MS);
    let missing = unhydrated_pair_keys(db, pair_keys, window_ms / 3_600_000);
    if missing.is_empty() {
        return Ok(());
    }
    let since = now_ms() - window_ms;
    let fetched = match query_minutes_batch(db, &missing, since) {
        Ok(m) => m,
        Err(e) => {
            tracing::warn!(
                "[premium] hydrate_rings_batch SQLite query failed ({} keys): {e}",
                missing.len()
            );
            return Err(e);
        }
    };
    let mut map = crate::core::util::write_recover(midline_cache());
    for pk in missing {
        let points = fetched
            .get(&pk)
            .into_iter()
            .flatten()
            .filter(|m| m.samples >= MIN_SAMPLES)
            .map(|m| (m.minute_ts, m.premium_close, m.sell_edge_max, m.buy_edge_max))
            .collect();
        map.insert(
            (db.paths.db_path.clone(), pk),
            MidlineRing {
                points,
                window_ms,
                cached_summary: None,
                cached_profile: None,
            },
        );
    }
    Ok(())
}

fn query_minutes(db: &DataEngine, pair_key: &str, since: i64) -> Result<Vec<Minute>, String> {
    let mut map = query_minutes_batch(db, &[pair_key.to_string()], since)?;
    Ok(map.remove(pair_key).unwrap_or_default())
}

/// Batch-fetch minute rows for many `pair_keys` under a single SQLite lock
/// (chunked by 100 to stay well below SQLite's bind-parameter limit).
fn query_minutes_batch(
    db: &DataEngine,
    pair_keys: &[String],
    since: i64,
) -> Result<HashMap<String, Vec<Minute>>, String> {
    let mut grouped: HashMap<String, Vec<Minute>> = HashMap::with_capacity(pair_keys.len());
    if pair_keys.is_empty() {
        return Ok(grouped);
    }
    let conn = db.lock();
    for chunk in pair_keys.chunks(100) {
        let (placeholders, params) = chunked_in_params(since, chunk);
        let sql = format!(
            "SELECT pair_key, minute_ts, premium_close, sell_edge_max_bps,
                    buy_edge_max_bps, samples
             FROM premium_minutes
             WHERE minute_ts >= ?1 AND pair_key IN ({placeholders})
             ORDER BY pair_key, minute_ts"
        );
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|e| format!("准备批量溢价查询失败：{e}"))?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params), |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    Minute {
                        minute_ts: r.get(1)?,
                        premium_close: r.get(2)?,
                        sell_edge_max: r.get(3)?,
                        buy_edge_max: r.get(4)?,
                        samples: r.get(5)?,
                    },
                ))
            })
            .map_err(|e| format!("批量查询溢价分钟数据失败：{e}"))?;
        for row in rows {
            let (pk, m) = row.map_err(|e| format!("读取批量溢价分钟数据失败：{e}"))?;
            grouped.entry(pk).or_default().push(m);
        }
    }
    Ok(grouped)
}

/// Delete rows older than 90 days in bounded batches of 10,000 rows,
/// releasing the SQLite mutex between batches so live trading writes are
/// never starved.
pub fn prune_old(db: &DataEngine) -> Result<(), String> {
    const BATCH_LIMIT: usize = 10_000;
    let cutoff = now_ms() - RETENTION_MS;
    loop {
        let deleted = {
            let conn = db.lock();
            conn.execute(
                "DELETE FROM premium_minutes WHERE rowid IN (SELECT rowid FROM premium_minutes WHERE minute_ts < ?1 LIMIT ?2)",
                rusqlite::params![cutoff, BATCH_LIMIT as i64],
            )
            .map_err(|e| format!("清理旧溢价分钟数据失败：{e}"))?
        };
        if deleted < BATCH_LIMIT {
            break;
        }
    }
    cache_clear_db(db);
    Ok(())
}

/// In-place median (average of the two middles for even counts) without extra copy.
fn median_in_place(v: &mut [f64]) -> f64 {
    let n = v.len();
    if n == 0 {
        return 0.0;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    }
}

/// Median (average of the two middles for even counts).
#[cfg(test)]
fn median(vals: &[f64]) -> f64 {
    let mut v = vals.to_vec();
    median_in_place(&mut v)
}

/// Quantile by nearest rank (p in [0, 1]).
fn quantile(vals: &[f64], p: f64) -> f64 {
    let mut v = vals.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    if v.is_empty() {
        return 0.0;
    }
    let rank = (p * v.len() as f64).ceil() as usize;
    v[rank.max(1).min(v.len()) - 1]
}

fn round1(x: f64) -> f64 {
    (x * 10.0).round() / 10.0
}

fn round_half(x: f64) -> f64 {
    (x * 2.0).round() / 2.0
}

/// Evaluate 2h-vs-24h midline drift from `(minute_ts, premium_close)` pairs.
/// Returns `(midline_2h_bps, drift_bps, drifting)`.
fn evaluate_midline_drift<I>(
    points: I,
    now_ms: i64,
    midline_24h: f64,
    upper_bps: f64,
    lower_bps: f64,
) -> (Option<f64>, f64, bool)
where
    I: IntoIterator<Item = (i64, f64)>,
{
    let drift_cutoff = now_ms - DRIFT_WINDOW_MS;
    let mut recent: Vec<f64> = points
        .into_iter()
        .filter_map(|(ts, close)| (ts >= drift_cutoff && close.is_finite()).then_some(close))
        .collect();
    if recent.len() < DRIFT_MIN_MINUTES {
        return (None, 0.0, false);
    }
    let mid_2h = round1(median_in_place(&mut recent));
    let drift = (mid_2h - midline_24h).abs();
    let limit = (0.5 * (upper_bps + lower_bps)).max(DRIFT_FLOOR_BPS);
    (Some(mid_2h), drift, drift > limit)
}

const SPREAD_GAP_RESET_MS: i64 = 300_000;
const SPREAD_RT_HALF_LIFE_MS: f64 = 12.0 * 3_600_000.0;
const SPREAD_BBO_ONLY_HAIRCUT_BPS: f64 = 2.0;
const SPREAD_NDR_VETO_THRESHOLD: f64 = 0.5;
const SPREAD_VOL_RATIO_VETO: f64 = 2.5;
const SPREAD_VOL_PEN_START: f64 = 1.5;

pub(crate) fn pair_key_has_bbo_only_venue(pair_key: &str) -> bool {
    let mut parts = pair_key.split('|');
    let ex_a = parts.next().unwrap_or("");
    let _sym_a = parts.next();
    let ex_b = parts.next().unwrap_or("");
    super::is_bbo_only_venue(ex_a) || super::is_bbo_only_venue(ex_b)
}

/// Evaluate 6h-vs-18h Normalized Net Drift Ratio `|median_6h - median_18h| / max(band_width, 1.0)`.
/// Returns `Some(ndr)` when both windows have enough samples (`>= 15` recent 6h, `>= 30` prev 18h).
pub fn evaluate_ndr_24h<I>(points: I, now_ms: i64, upper_bps: f64, lower_bps: f64) -> Option<f64>
where
    I: IntoIterator<Item = (i64, f64)>,
{
    let recent_cutoff = now_ms - 6 * 3_600_000;
    let mut recent_6h = Vec::new();
    let mut prev_18h = Vec::new();
    for (ts, close) in points {
        if !close.is_finite() {
            continue;
        }
        if ts >= recent_cutoff {
            recent_6h.push(close);
        } else {
            prev_18h.push(close);
        }
    }
    if recent_6h.len() < 15 || prev_18h.len() < 30 {
        return None;
    }
    let m_recent = median_in_place(&mut recent_6h);
    let m_prev = median_in_place(&mut prev_18h);
    let band_width = (upper_bps.max(0.0) + lower_bps.max(0.0)).max(1.0);
    Some((m_recent - m_prev).abs() / band_width)
}

/// Simulate exclusive single-slot round trips on `(minute_ts, sell_room, buy_room)`
/// with 5m gap reset, 2-consecutive-bar entry confirmation (anti-1-tick BBO flicker),
/// and `0.5 * band` hysteresis close. Returns `(raw_rt, w_rt_per_day, open_at_end)`.
pub fn simulate_exclusive_round_trips(
    timestamps: &[i64],
    sell_rooms: &[f64],
    buy_rooms: &[f64],
    upper_bps: f64,
    lower_bps: f64,
    now_ms: i64,
    damp_short_window: bool,
) -> (usize, f64, bool) {
    let n = timestamps.len().min(sell_rooms.len()).min(buy_rooms.len());
    if n == 0 {
        return (0, 0.0, false);
    }
    let thresh_u = upper_bps.max(0.0);
    let thresh_l = lower_bps.max(0.0);
    if thresh_u <= 0.0 || thresh_l <= 0.0 {
        return (0, 0.0, false);
    }
    let close_sell = thresh_u * 0.5;
    let close_buy = thresh_l * 0.5;

    let mut state: i8 = 0; // 0=flat, -1=short_a, +1=long_a
    let mut rt_close_ts: Vec<i64> = Vec::new();
    for i in 0..n {
        if i > 0 && (timestamps[i] - timestamps[i - 1]) > SPREAD_GAP_RESET_MS {
            state = 0;
        }
        let s = sell_rooms[i];
        let b = buy_rooms[i];
        if !s.is_finite() || !b.is_finite() {
            continue;
        }
        if state == -1 {
            if b >= close_buy {
                rt_close_ts.push(timestamps[i]);
                state = 0;
            }
        } else if state == 1 {
            if s >= close_sell {
                rt_close_ts.push(timestamps[i]);
                state = 0;
            }
        } else {
            let adj_prev = i > 0 && (timestamps[i] - timestamps[i - 1]) <= SPREAD_GAP_RESET_MS;
            if adj_prev
                && s >= thresh_u
                && sell_rooms[i - 1].is_finite()
                && sell_rooms[i - 1] >= thresh_u
                && s >= b
            {
                state = -1;
            } else if adj_prev
                && b >= thresh_l
                && buy_rooms[i - 1].is_finite()
                && buy_rooms[i - 1] >= thresh_l
            {
                state = 1;
            }
        }
    }

    let raw_rt = rt_close_ts.len();
    if raw_rt == 0 {
        return (0, 0.0, state != 0);
    }
    // Minute-align reference time to match minute_ts buckets and rolling_profile's
    // per-minute cache key so UI and live runner produce identical decay weights.
    let ref_ms = (now_ms / 60_000) * 60_000;
    let decay = |ts: i64| -> f64 {
        let age_ms = (ref_ms - ts).max(0) as f64;
        0.5f64.powf(age_ms / SPREAD_RT_HALF_LIFE_MS)
    };
    let w_rt: f64 = rt_close_ts.iter().map(|&ts| decay(ts)).sum();
    let w_mins: f64 = (0..n)
        .filter(|&i| sell_rooms[i].is_finite() && buy_rooms[i].is_finite())
        .map(|i| decay(timestamps[i]))
        .sum();
    let eff_w_mins = if damp_short_window { w_mins.max(120.0) } else { w_mins.max(1.0) };
    let w_rt_day = w_rt / (eff_w_mins / 1440.0);
    (raw_rt, w_rt_day, state != 0)
}

/// Unified pair window statistics shared identically by `analyze_premium`,
/// `rolling_profile_with_thresholds`, and `analyze_auto_pool`.
struct PairWindowStats {
    midline: f64,
    upper: f64,
    lower: f64,
    days: f64,
    sell_min_per_day: f64,
    buy_min_per_day: f64,
    min_freq_per_day: f64,
    midline_2h_bps: Option<f64>,
    drift_bps: f64,
    drifting: bool,
    rt_per_day: f64,
    raw_rt: usize,
    vol_ratio: f64,
    vol_diverging: bool,
    expected_bps_per_day: f64,
    sell_rooms: Vec<f64>,
    buy_rooms: Vec<f64>,
}

/// Compute midline, fixed p90 bands, exclusive round-trip rate, pre-drift/whipsaw
/// gates, and expected conservative daily bps yield from
/// `(minute_ts, premium_close, sell_edge_max, buy_edge_max)` points.
fn compute_pair_stats(
    points: &[(i64, f64, f64, f64)],
    now: i64,
    fees_bps: f64,
    bbo_haircut_bps: f64,
    min_upper_bps: Option<f64>,
    min_lower_bps: Option<f64>,
    damp_short_window: bool,
) -> PairWindowStats {
    let mut closes: Vec<f64> = points.iter().map(|p| p.1).filter(|v| v.is_finite()).collect();
    let midline = round1(median_in_place(&mut closes));
    let buy_midline = super::signal::reciprocal_midline_bps(midline);
    let total_deduct = fees_bps + bbo_haircut_bps.max(0.0);
    let sell_rooms: Vec<f64> = points
        .iter()
        .map(|p| {
            let v = p.2 - midline - total_deduct;
            if v.is_finite() { v } else { 0.0 }
        })
        .collect();
    let buy_rooms: Vec<f64> = points
        .iter()
        .map(|p| {
            let v = p.3 - buy_midline - total_deduct;
            if v.is_finite() { v } else { 0.0 }
        })
        .collect();
    let upper = round_half(quantile(&sell_rooms, 0.9));
    let lower = round_half(quantile(&buy_rooms, 0.9));
    let (midline_2h_bps, drift_bps, drifting_2h) = evaluate_midline_drift(
        points.iter().map(|&(ts, close, _, _)| (ts, close)),
        now,
        midline,
        upper,
        lower,
    );
    let ndr_veto = evaluate_ndr_24h(
        points.iter().map(|&(ts, close, _, _)| (ts, close)),
        now,
        upper,
        lower,
    )
    .is_some_and(|ndr| ndr >= SPREAD_NDR_VETO_THRESHOLD);
    let drifting = drifting_2h || ndr_veto;

    // Recent 2h vs 24h IQR volatility divergence ratio (anti pre-depeg whipsaw).
    let recent_2h_cutoff = now - DRIFT_WINDOW_MS;
    let recent_2h_closes: Vec<f64> = points
        .iter()
        .filter_map(|&(ts, close, _, _)| (ts >= recent_2h_cutoff && close.is_finite()).then_some(close))
        .collect();
    let all_closes: Vec<f64> = points
        .iter()
        .filter_map(|&(_, close, _, _)| close.is_finite().then_some(close))
        .collect();
    let (vol_ratio, vol_diverging) = if recent_2h_closes.len() >= DRIFT_MIN_MINUTES && !all_closes.is_empty() {
        let iqr_2h = (quantile(&recent_2h_closes, 0.75) - quantile(&recent_2h_closes, 0.25)).max(0.0);
        let iqr_24h = (quantile(&all_closes, 0.75) - quantile(&all_closes, 0.25)).max(1.0);
        let vr = iqr_2h / iqr_24h;
        (vr, vr > SPREAD_VOL_RATIO_VETO)
    } else {
        (1.0, false)
    };
    let vol_pen = 1.0 / (1.0 + (vol_ratio - SPREAD_VOL_PEN_START).max(0.0).powi(2));

    let n = points.len();
    let eff_n = if damp_short_window { n.max(120) } else { n };
    let days = (eff_n as f64 / 1440.0).max(1.0 / 1440.0);
    let mut sell_hits = 0usize;
    let mut buy_hits = 0usize;
    let sell_thresh = min_upper_bps.filter(|v| v.is_finite() && *v > 0.0).unwrap_or(upper);
    let buy_thresh = min_lower_bps.filter(|v| v.is_finite() && *v > 0.0).unwrap_or(lower);
    for i in 0..n {
        if sell_thresh > 0.0 && sell_rooms[i] >= sell_thresh {
            sell_hits += 1;
        }
        if buy_thresh > 0.0 && buy_rooms[i] >= buy_thresh {
            buy_hits += 1;
        }
    }
    let sell_min_per_day = sell_hits as f64 / days;
    let buy_min_per_day = buy_hits as f64 / days;

    let timestamps: Vec<i64> = points.iter().map(|p| p.0).collect();
    let (raw_rt, rt_per_day, open_at_end) = simulate_exclusive_round_trips(
        &timestamps,
        &sell_rooms,
        &buy_rooms,
        upper,
        lower,
        now,
        damp_short_window,
    );
    let trip_bps = conservative_single_trip_bps(upper, lower);
    let confidence = (raw_rt as f64) / (raw_rt as f64 + 2.0);
    let tail_pen = if open_at_end { 0.85 } else { 1.0 };
    let expected_bps_per_day = if trip_bps <= 0.0 || raw_rt == 0 || drifting || vol_diverging {
        0.0
    } else {
        trip_bps * rt_per_day * confidence * vol_pen * tail_pen
    };

    PairWindowStats {
        midline,
        upper,
        lower,
        days,
        sell_min_per_day,
        buy_min_per_day,
        min_freq_per_day: rt_per_day,
        midline_2h_bps,
        drift_bps,
        drifting,
        rt_per_day,
        raw_rt,
        vol_ratio,
        vol_diverging,
        expected_bps_per_day,
        sell_rooms,
        buy_rooms,
    }
}

fn compute_trigger_tiers(sell_rooms: &[f64], buy_rooms: &[f64], days: f64) -> Vec<TriggerTier> {
    BANDWIDTHS
        .iter()
        .map(|&w| {
            let mut sell_cnt = 0usize;
            let mut buy_cnt = 0usize;
            let mut either_cnt = 0usize;
            for i in 0..sell_rooms.len() {
                let s_hit = sell_rooms[i] >= w;
                let b_hit = buy_rooms[i] >= w;
                if s_hit {
                    sell_cnt += 1;
                }
                if b_hit {
                    buy_cnt += 1;
                }
                if s_hit || b_hit {
                    either_cnt += 1;
                }
            }
            TriggerTier {
                bandwidth: w,
                per_day: either_cnt as f64 / days,
                sell_per_day: sell_cnt as f64 / days,
                buy_per_day: buy_cnt as f64 / days,
            }
        })
        .collect()
}

/// Analyze one pair's recorded minutes. Minutes with samples < 10
/// are dropped; fewer than 30 valid minutes still returns a result
/// but with a warning. `fees_bps` is the combined taker fee.
pub fn analyze_premium(
    db: &DataEngine,
    pair_key: &str,
    hours: f64,
    fees_bps: f64,
) -> Result<PremiumAnalysis, String> {
    let now = now_ms();
    let since = now - (hours * 3600.0 * 1000.0) as i64;
    let rows = query_minutes(db, pair_key, since)?;
    let valid: Vec<&Minute> = rows.iter().filter(|r| r.samples >= MIN_SAMPLES).collect();
    let mut warnings = Vec::new();
    if valid.is_empty() {
        warnings.push("暂无符合条件的分钟数据（samples ≥ 10）".to_string());
    } else if valid.len() < MIN_MINUTES {
        warnings.push(format!(
            "有效分钟仅 {} 分钟，不足 30 分钟，结果仅供参考",
            valid.len()
        ));
    }
    let pts: Vec<(i64, f64, f64, f64)> = valid
        .iter()
        .map(|r| (r.minute_ts, r.premium_close, r.sell_edge_max, r.buy_edge_max))
        .collect();
    let bbo_haircut = if pair_key_has_bbo_only_venue(pair_key) { SPREAD_BBO_ONLY_HAIRCUT_BPS } else { 0.0 };
    let stats = compute_pair_stats(&pts, now, fees_bps, bbo_haircut, None, None, false);
    if stats.drifting {
        warnings.push(format!(
            "中枢漂移 {:.1} bps（超阈值），当前暂停开新仓",
            stats.drift_bps
        ));
    }
    let trigger_per_day = compute_trigger_tiers(&stats.sell_rooms, &stats.buy_rooms, stats.days);
    Ok(PremiumAnalysis {
        minutes: valid.len() as i64,
        samples: valid.iter().map(|r| r.samples).sum(),
        midline: stats.midline,
        upper: stats.upper,
        lower: stats.lower,
        min_trip_bps: conservative_single_trip_bps(stats.upper, stats.lower),
        trigger_per_day,
        warnings,
    })
}

/// Rolling median midline (bps) over the last `window_hours`.
/// Returns `Some((midline_bps, valid_minutes))` ONLY when there are at
/// least `min_minutes` valid minutes (`samples >= MIN_SAMPLES`);
/// otherwise returns `None`.
pub fn rolling_midline(
    db: &DataEngine,
    pair_key: &str,
    window_hours: i64,
    min_minutes: usize,
) -> Option<(f64, usize)> {
    let (mid, cnt) = cached_midline_summary(db, pair_key, window_hours)?;
    if cnt < min_minutes {
        return None;
    }
    Some((mid, cnt))
}

/// Compute the rolling 24h statistical profile (`midline_bps`, p90 `upper_bps`
/// and `lower_bps` net of `fees_bps`, and `min_freq_per_day` bidirectional trigger
/// yield) in O(1) when cached for the current minute bucket. Returns `None`
/// until at least `min_minutes` qualifying minutes are recorded.
pub fn rolling_profile_with_thresholds(
    db: &DataEngine,
    pair_key: &str,
    window_hours: i64,
    min_minutes: usize,
    fees_bps: f64,
    min_upper_bps: f64,
    min_lower_bps: f64,
) -> Option<RollingProfile> {
    let now = now_ms();
    let window_ms = window_hours.max(1) * 3_600_000;
    let cutoff = now - window_ms;
    let cutoff_min = cutoff / 60_000;
    let fees = if fees_bps.is_finite() { fees_bps.max(0.0) } else { 0.0 };
    let min_upper = if min_upper_bps.is_finite() && min_upper_bps > 0.0 {
        min_upper_bps
    } else {
        AUTO_MIN_UPPER_BPS
    };
    let min_lower = if min_lower_bps.is_finite() && min_lower_bps > 0.0 {
        min_lower_bps
    } else {
        AUTO_MIN_LOWER_BPS
    };
    let fees_bits = fees.to_bits();
    let min_upper_bits = min_upper.to_bits();
    let min_lower_bits = min_lower.to_bits();
    ensure_ring_hydrated(db, pair_key, window_ms, now)?;
    let key = (db.paths.db_path.clone(), pair_key.to_string());

    {
        let map = crate::core::util::read_recover(midline_cache());
        if let Some(ring) = map.get(&key) {
            if let Some((c_min, c_win, c_fees, c_upper, c_lower, prof)) = ring.cached_profile {
                if c_min == cutoff_min
                    && c_win == window_ms
                    && c_fees == fees_bits
                    && c_upper == min_upper_bits
                    && c_lower == min_lower_bits
                {
                    return if prof.valid_minutes >= min_minutes {
                        Some(prof)
                    } else {
                        None
                    };
                }
            }
        }
    }

    {
        let mut map = crate::core::util::write_recover(midline_cache());
        if let Some(ring) = map.get_mut(&key) {
            let pts: Vec<(i64, f64, f64, f64)> = ring
                .points
                .iter()
                .copied()
                .filter(|&(ts, _, _, _)| ts >= cutoff)
                .collect();
            let valid_minutes = pts.len();
            if valid_minutes == 0 {
                // Cache empty cold-start result so 200 warming symbols do not take
                // `MIDLINE_CACHE.write()` on every 8ms tick.
                let empty_prof = RollingProfile {
                    midline_bps: 0.0,
                    upper_bps: 0.0,
                    lower_bps: 0.0,
                    qualified: false,
                    sell_min_per_day: 0.0,
                    buy_min_per_day: 0.0,
                    min_freq_per_day: 0.0,
                    valid_minutes: 0,
                    midline_2h_bps: None,
                    drift_bps: 0.0,
                    drifting: false,
                    rt_per_day: 0.0,
                    raw_rt: 0,
                    vol_ratio: 1.0,
                    vol_diverging: false,
                    expected_bps_per_day: 0.0,
                };
                ring.cached_profile = Some((
                    cutoff_min,
                    window_ms,
                    fees_bits,
                    min_upper_bits,
                    min_lower_bits,
                    empty_prof,
                ));
                return None;
            }
            let bbo_haircut = if pair_key_has_bbo_only_venue(pair_key) { SPREAD_BBO_ONLY_HAIRCUT_BPS } else { 0.0 };
            let stats = compute_pair_stats(&pts, now, fees, bbo_haircut, Some(min_upper), Some(min_lower), true);
            let upper_ok = if min_upper > 0.0 {
                stats.upper >= min_upper
            } else {
                stats.upper > 0.0
            };
            let lower_ok = if min_lower > 0.0 {
                stats.lower >= min_lower
            } else {
                stats.lower > 0.0
            };
            let qualified = upper_ok
                && lower_ok
                && !stats.drifting
                && !stats.vol_diverging;
            let prof = RollingProfile {
                midline_bps: stats.midline,
                upper_bps: stats.upper,
                lower_bps: stats.lower,
                qualified,
                sell_min_per_day: stats.sell_min_per_day,
                buy_min_per_day: stats.buy_min_per_day,
                min_freq_per_day: stats.min_freq_per_day,
                valid_minutes,
                midline_2h_bps: stats.midline_2h_bps,
                drift_bps: stats.drift_bps,
                drifting: stats.drifting,
                rt_per_day: stats.rt_per_day,
                raw_rt: stats.raw_rt,
                vol_ratio: stats.vol_ratio,
                vol_diverging: stats.vol_diverging,
                expected_bps_per_day: stats.expected_bps_per_day,
            };
            ring.cached_profile = Some((
                cutoff_min,
                window_ms,
                fees_bits,
                min_upper_bits,
                min_lower_bits,
                prof,
            ));
            return if valid_minutes >= min_minutes {
                Some(prof)
            } else {
                None
            };
        }
    }
    None
}

/// Legacy test-only helper preserved for regression tests verifying negative
/// `rt_room_bps` tie-breaking; production ranking uses `rank_pool_by_expected_yield`.
#[cfg(test)]
pub(crate) fn rank_pool_scores(items: &[(f64, f64, &str)]) -> Vec<(usize, f64, f64, f64)> {
    let space_vals: Vec<f64> = items.iter().map(|&(rt, _, _)| rt).collect();
    let freq_vals: Vec<f64> = items.iter().map(|&(_, freq, _)| freq).collect();
    let space_pcts = percentile_scores(&space_vals);
    let freq_pcts = percentile_scores(&freq_vals);
    let mut out: Vec<(usize, f64, f64, f64)> = (0..items.len())
        .map(|i| {
            let sp = if items[i].0 > 0.0 { space_pcts[i] } else { space_pcts[i] * 0.20 };
            let fq = if items[i].1 > 0.0 { freq_pcts[i] } else { 0.0 };
            (i, sp, fq, 0.5 * sp + 0.5 * fq)
        })
        .collect();
    out.sort_by(|a, b| {
        b.3.partial_cmp(&a.3)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| {
                items[b.0]
                    .0
                    .partial_cmp(&items[a.0].0)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| items[a.0].2.cmp(items[b.0].2))
    });
    out
}

/// Decoupled Spread pool ranking by conservative expected daily yield (`expected_bps_per_day`).
/// Input items: `(expected_bps_per_day, trip_bps, rt_per_day, symbol)`.
/// Returns `(orig_idx, space_pct, freq_pct, expected_bps_per_day)` sorted best-first.
pub(crate) fn rank_pool_by_expected_yield(items: &[(f64, f64, f64, &str)]) -> Vec<(usize, f64, f64, f64)> {
    let trip_vals: Vec<f64> = items.iter().map(|&(_, trip, _, _)| trip).collect();
    let freq_vals: Vec<f64> = items.iter().map(|&(_, _, rt, _)| rt).collect();
    let space_pcts = percentile_scores(&trip_vals);
    let freq_pcts = percentile_scores(&freq_vals);
    let mut out: Vec<(usize, f64, f64, f64)> = (0..items.len())
        .map(|i| {
            let exp_bps = if items[i].0.is_finite() { items[i].0.max(0.0) } else { 0.0 };
            let sp = if items[i].1 > 0.0 { space_pcts[i] } else { space_pcts[i] * 0.20 };
            let fq = if items[i].2 > 0.0 { freq_pcts[i] } else { 0.0 };
            (i, sp, fq, exp_bps)
        })
        .collect();
    out.sort_by(|a, b| {
        b.3.partial_cmp(&a.3)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| {
                items[b.0]
                    .1
                    .partial_cmp(&items[a.0].1)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| items[a.0].3.cmp(items[b.0].3))
    });
    out
}

pub fn percentile_scores(values: &[f64]) -> Vec<f64> {
    let n = values.len();
    if n == 0 {
        return Vec::new();
    }
    if n == 1 {
        return vec![100.0];
    }
    let norm = |x: f64| if x.is_finite() { x } else { f64::NEG_INFINITY };
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by(|&a, &b| {
        norm(values[a])
            .partial_cmp(&norm(values[b]))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    let mut out = vec![0.0; n];
    let mut i = 0;
    while i < n {
        let v = norm(values[order[i]]);
        let mut j = i;
        while j + 1 < n {
            let next_v = norm(values[order[j + 1]]);
            let tied = (v == next_v) || (v.is_finite() && next_v.is_finite() && (next_v - v).abs() < 1e-9);
            if tied {
                j += 1;
            } else {
                break;
            }
        }
        let avg_rank = (i + j) as f64 / 2.0;
        let pct = (avg_rank / (n - 1) as f64) * 100.0;
        for &idx in &order[i..=j] {
            out[idx] = pct;
        }
        i = j + 1;
    }
    out
}

/// Analyze an entire Auto-mode recording pool:
/// 1. Independently compute each symbol's 24h midline, p90 upper/lower, bidirectional trigger freq,
///    and 1.0..=20.0 bps tier breakdown.
/// 2. Rank all ready symbols (`minutes >= 30`) by conservative `expected_bps_per_day` descending.
/// 3. Walk top-to-bottom matching `upper >= min_upper && lower >= min_lower`; mark the first
///    match as `is_top_hit`. Warmup symbols (`minutes < 30`) follow sorted by `minutes DESC`.
pub fn analyze_auto_pool(
    db: &DataEngine,
    pool: &[(String, String)],
    window_hours: i64,
    fees_bps: f64,
    min_upper_bps: f64,
    min_lower_bps: f64,
) -> Result<AutoPoolAnalysis, String> {
    let fees = if fees_bps.is_finite() { fees_bps.max(0.0) } else { 0.0 };
    let min_upper = if min_upper_bps.is_finite() && min_upper_bps > 0.0 {
        min_upper_bps
    } else {
        AUTO_MIN_UPPER_BPS
    };
    let min_lower = if min_lower_bps.is_finite() && min_lower_bps > 0.0 {
        min_lower_bps
    } else {
        AUTO_MIN_LOWER_BPS
    };
    let now = now_ms();
    let since = now - window_hours.max(1) * 3_600_000;

    let all_keys: Vec<String> = pool.iter().map(|(_, pk)| pk.clone()).collect();
    let grouped = query_minutes_batch(db, &all_keys, since)?;

    let mut ready_entries: Vec<AutoPoolEntry> = Vec::new();
    let mut warmup_entries: Vec<AutoPoolEntry> = Vec::new();
    let empty_rows: Vec<Minute> = Vec::new();

    for (symbol, pk) in pool {
        let rows = grouped.get(pk).unwrap_or(&empty_rows);
        let valid: Vec<&Minute> = rows.iter().filter(|r| r.samples >= MIN_SAMPLES).collect();
        let minutes = valid.len();
        let samples: i64 = valid.iter().map(|r| r.samples).sum();
        if minutes < MIN_MINUTES {
            warmup_entries.push(AutoPoolEntry {
                rank: None,
                symbol: symbol.clone(),
                pair_key: pk.clone(),
                minutes,
                samples,
                is_warmup: true,
                midline_bps: None,
                upper_bps: None,
                lower_bps: None,
                rt_room_bps: None,
                min_trip_bps: None,
                sell_min_per_day: 0.0,
                buy_min_per_day: 0.0,
                min_freq_per_day: 0.0,
                space_score: 0.0,
                freq_score: 0.0,
                total_score: 0.0,
                upper_ok: false,
                lower_ok: false,
                drifting: false,
                vol_diverging: false,
                drift_bps: 0.0,
                qualified: false,
                is_top_hit: false,
                tiers: Vec::new(),
            });
            continue;
        }
        let pts: Vec<(i64, f64, f64, f64)> = valid
            .iter()
            .map(|r| (r.minute_ts, r.premium_close, r.sell_edge_max, r.buy_edge_max))
            .collect();
        let bbo_haircut = if pair_key_has_bbo_only_venue(pk) { SPREAD_BBO_ONLY_HAIRCUT_BPS } else { 0.0 };
        let stats = compute_pair_stats(&pts, now, fees, bbo_haircut, Some(min_upper), Some(min_lower), true);
        let tiers = compute_trigger_tiers(&stats.sell_rooms, &stats.buy_rooms, stats.days);
        let upper_ok = if min_upper > 0.0 {
            stats.upper >= min_upper
        } else {
            stats.upper > 0.0
        };
        let lower_ok = if min_lower > 0.0 {
            stats.lower >= min_lower
        } else {
            stats.lower > 0.0
        };
        let qualified = upper_ok && lower_ok && !stats.drifting && !stats.vol_diverging;

        ready_entries.push(AutoPoolEntry {
            rank: None,
            symbol: symbol.clone(),
            pair_key: pk.clone(),
            minutes,
            samples,
            is_warmup: false,
            midline_bps: Some(stats.midline),
            upper_bps: Some(stats.upper),
            lower_bps: Some(stats.lower),
            rt_room_bps: Some(stats.upper + stats.lower),
            min_trip_bps: Some(conservative_single_trip_bps(stats.upper, stats.lower)),
            sell_min_per_day: stats.sell_min_per_day,
            buy_min_per_day: stats.buy_min_per_day,
            min_freq_per_day: stats.min_freq_per_day,
            space_score: 0.0,
            freq_score: 0.0,
            total_score: stats.expected_bps_per_day,
            upper_ok,
            lower_ok,
            drifting: stats.drifting,
            vol_diverging: stats.vol_diverging,
            drift_bps: stats.drift_bps,
            qualified,
            is_top_hit: false,
            tiers,
        });
    }

    let rank_inputs: Vec<(f64, f64, f64, &str)> = ready_entries
        .iter()
        .map(|e| {
            (
                e.total_score,
                e.min_trip_bps.unwrap_or(0.0),
                e.min_freq_per_day,
                e.symbol.as_str(),
            )
        })
        .collect();
    let ranked_scores = rank_pool_by_expected_yield(&rank_inputs);
    for &(idx, sp, fq, tot) in &ranked_scores {
        ready_entries[idx].space_score = sp;
        ready_entries[idx].freq_score = fq;
        ready_entries[idx].total_score = tot;
    }
    let mut ranked_entries = Vec::with_capacity(ready_entries.len());
    let mut slots: Vec<Option<AutoPoolEntry>> = ready_entries.into_iter().map(Some).collect();
    for (idx, _, _, _) in ranked_scores {
        if let Some(entry) = slots[idx].take() {
            ranked_entries.push(entry);
        }
    }
    let mut ready_entries = ranked_entries;

    let mut top_hit_assigned = false;
    let mut qualified_count = 0usize;
    for (idx, e) in ready_entries.iter_mut().enumerate() {
        e.rank = Some(idx + 1);
        if e.qualified {
            qualified_count += 1;
            if !top_hit_assigned {
                e.is_top_hit = true;
                top_hit_assigned = true;
            }
        }
    }

    warmup_entries.sort_by(|a, b| b.minutes.cmp(&a.minutes).then_with(|| a.symbol.cmp(&b.symbol)));

    let ready_count = ready_entries.len();
    let warmup_count = warmup_entries.len();
    let mut entries = ready_entries;
    entries.extend(warmup_entries);

    Ok(AutoPoolAnalysis {
        fees_bps: fees,
        min_upper_bps: min_upper,
        min_lower_bps: min_lower,
        window_hours: window_hours.max(1),
        total_pool: pool.len(),
        ready_count,
        warmup_count,
        qualified_count,
        entries,
    })
}

pub fn recent_minute_count(db: &DataEngine, pair_key: &str, window_hours: i64) -> usize {
    let now = now_ms();
    let window_ms = window_hours.max(1) * 3_600_000;
    let cutoff = now - window_ms;
    if ensure_ring_hydrated(db, pair_key, window_ms, now).is_none() {
        return 0;
    }
    let key = (db.paths.db_path.clone(), pair_key.to_string());
    crate::core::util::read_recover(midline_cache())
        .get(&key)
        .map(|ring| ring.points.iter().filter(|&&(ts, _, _, _)| ts >= cutoff).count())
        .unwrap_or(0)
}

/// Recorder state type for the runner (one per process).
pub type RecorderState = Arc<Mutex<Recorder>>;

/// Non-blocking 1m premium sampling: updates the in-memory accumulator under
/// `recorder` and offloads any completed minute flush to `spawn_blocking`
/// (falling back inline outside a Tokio runtime).
pub fn sample_nonblocking(
    recorder: &RecorderState,
    db: &Arc<DataEngine>,
    pair_key: &str,
    book_a: &OrderBook,
    book_b: &OrderBook,
    now: i64,
) {
    let finished = {
        let mut rec = recorder.lock().unwrap_or_else(|e| e.into_inner());
        rec.sample_collect_finished(pair_key, book_a, book_b, now)
    };
    if let Some(done) = finished {
        let db = Arc::clone(db);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                if let Err(e) = insert_minutes_batch(&db, &[done]) {
                    tracing::warn!("[premium] insert_minutes_batch failed: {e}");
                }
            });
        } else if let Err(e) = insert_minutes_batch(&db, &[done]) {
            tracing::warn!("[premium] insert_minutes_batch failed: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::types::PriceLevel;

    fn temp_db() -> (Arc<DataEngine>, std::path::PathBuf) {
        let root =
            std::env::temp_dir().join(format!("deun-premium-test-{}", uuid::Uuid::new_v4()));
        let data = root.join("data");
        let paths = crate::portable::PortablePaths {
            root: root.clone(),
            data_dir: data.clone(),
            db_path: data.join("deun.db"),
            log_dir: data.join("logs"),
            vault_key_path: data.join("vault.key"),
            vault_enc_path: data.join("vault.enc"),
        };
        let db = Arc::new(DataEngine::open(paths).expect("open temp db"));
        (db, root)
    }

    fn book(adapter: &str, symbol: &str, bid: f64, ask: f64, ts: i64) -> OrderBook {
        OrderBook {
            adapter_id: adapter.to_string(),
            symbol: symbol.to_string(),
            bids: vec![PriceLevel(bid, 1.0)],
            asks: vec![PriceLevel(ask, 1.0)],
            ts,
        }
    }

    fn legs() -> (LegRef, LegRef) {
        (
            LegRef {
                account_id: "acc-a".to_string(),
                exchange_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
            },
            LegRef {
                account_id: "acc-b".to_string(),
                exchange_id: "entropy".to_string(),
                symbol: "io:BTC".to_string(),
            },
        )
    }

    fn insert_row(db: &DataEngine, pair_key: &str, minute_ts: i64, close: f64, samples: i64) {
        let conn = db.lock();
        conn.execute(
            "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
               premium_open, premium_high, premium_low, premium_close, premium_mean,
               premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
             VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, ?3, ?3, ?3, ?3, ?3, 0.0, ?4, ?5, ?6)",
            rusqlite::params![
                pair_key,
                minute_ts,
                close,
                close + 5.0,
                close + 3.0,
                samples
            ],
        )
        .expect("insert test row");
        drop(conn);
        invalidate_midline_cache(db, pair_key);
    }

    #[test]
    fn pair_key_uses_pipe_separator() {
        let (a, b) = legs();
        assert_eq!(pair_key(&a, &b), "hyperliquid|BTC|entropy|io:BTC");
    }

    #[test]
    fn recorder_throttles_to_one_sample_per_second_and_rolls_the_minute() {
        let (db, _dir) = temp_db();
        let (a, b) = legs();
        let key = pair_key(&a, &b);
        let mut rec = Recorder::new();
        // Minute M starts at a round ms boundary.
        let base = 1_700_000_000_000i64;
        let minute = base / 60_000 * 60_000;
        let book_a = book("hyperliquid", "BTC", 100.0, 100.1, base);
        let book_b = book("entropy", "io:BTC", 99.9, 100.0, base);
        // Three calls in the same second count once; +1s and +2s count.
        rec.sample(&db, &key, &book_a, &book_b, minute + 500)
            .expect("sample");
        rec.sample(&db, &key, &book_a, &book_b, minute + 600)
            .expect("sample");
        rec.sample(&db, &key, &book_a, &book_b, minute + 700)
            .expect("sample");
        rec.sample(&db, &key, &book_a, &book_b, minute + 1500)
            .expect("sample");
        rec.sample(&db, &key, &book_a, &book_b, minute + 2500)
            .expect("sample");
        assert_eq!(rec.samples_for(&key), 3);
        // Nothing written yet: the minute is still open.
        assert!(query_minutes(&db, &key, 0).expect("query").is_empty());
        // First sample of the next minute flushes the finished one.
        rec.sample(&db, &key, &book_a, &book_b, minute + 60_000 + 500)
            .expect("sample");
        let rows = query_minutes(&db, &key, 0).expect("query");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].minute_ts, minute);
        assert_eq!(rows[0].samples, 3);
        // Mid premium (100.05/99.95 - 1) * 10000 ≈ 10.005 bps.
        assert!((rows[0].premium_close - 10.005).abs() < 0.01);
        // Sell edge (100/100.0 - 1) * 10000 = 0; buy edge ≈ -19.98.
        assert!((rows[0].sell_edge_max - 0.0).abs() < 0.01);
        assert!((rows[0].buy_edge_max + 19.98).abs() < 0.01);
    }

    #[test]
    fn analyze_matches_hand_computation() {
        let (db, _dir) = temp_db();
        let (a, b) = legs();
        let key = pair_key(&a, &b);
        // 40 minutes, close = 0..40, sell_edge = close + 5,
        // buy_edge = close + 3, fees = 2.
        let base = now_ms() - 40 * 60_000;
        for i in 0..40 {
            insert_row(&db, &key, base + i * 60_000, i as f64, 60);
        }
        let r = analyze_premium(&db, &key, 24.0, 2.0).expect("analyze");
        assert_eq!(r.minutes, 40);
        assert_eq!(r.samples, 40 * 60);
        assert!(r.warnings.is_empty());
        // Median of 0..40 = 19.5.
        assert!((r.midline - 19.5).abs() < 1e-9, "midline {}", r.midline);
        // sell_room = close + 5 - 19.5 - 2 = close - 16.5; p90 = 18.6
        // -> round to 0.5 = 18.5.
        assert!((r.upper - 18.5).abs() < 1e-9, "upper {}", r.upper);
        // buy_room = close + 3 + 19.5 - 2 = close + 20.5; p90 = 55.6
        // -> round to 0.5 = 55.5.
        assert!((r.lower - 55.5).abs() < 1e-9, "lower {}", r.lower);
        assert_eq!(r.trigger_per_day.len(), 11);
        // Bandwidth 1: buy_room >= 20.5 > 1 for all 40 minutes, so
        // 40 triggers over 40/1440 days = 1440/day.
        assert!((r.trigger_per_day[0].per_day - 1440.0).abs() < 1e-9);
    }

    #[test]
    fn analyze_warns_and_drops_thin_minutes() {
        let (db, _dir) = temp_db();
        let (a, b) = legs();
        let key = pair_key(&a, &b);
        let base = now_ms() - 20 * 60_000;
        // 20 valid minutes + 5 thin ones (samples 3 < 10, dropped).
        for i in 0..20 {
            insert_row(&db, &key, base + i * 60_000, 5.0, 60);
        }
        for i in 20..25 {
            insert_row(&db, &key, base + i * 60_000, 5.0, 3);
        }
        let r = analyze_premium(&db, &key, 24.0, 0.0).expect("analyze");
        assert_eq!(r.minutes, 20);
        assert_eq!(r.samples, 20 * 60);
        assert!(!r.warnings.is_empty(), "expected a <30-minute warning");
    }

    #[test]
    fn prune_old_removes_rows_past_90_days() {
        let (db, _dir) = temp_db();
        let (a, b) = legs();
        let key = pair_key(&a, &b);
        let now = now_ms();
        insert_row(&db, &key, now - 91 * 24 * 3600 * 1000, 1.0, 60);
        insert_row(&db, &key, now - 10 * 24 * 3600 * 1000, 1.0, 60);
        prune_old(&db).expect("prune");
        let rows = query_minutes(&db, &key, 0).expect("query");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].minute_ts, now - 10 * 24 * 3600 * 1000);
    }

    #[test]
    fn rolling_midline_requires_min_minutes() {
        let (db, _dir) = temp_db();
        let (a, b) = legs();
        let key = pair_key(&a, &b);
        let base = now_ms() - 40 * 60_000;
        for i in 0..29 {
            insert_row(&db, &key, base + i * 60_000, 10.0 + i as f64, 60);
        }
        assert_eq!(recent_minute_count(&db, &key, 24), 29);
        assert_eq!(rolling_midline(&db, &key, 24, 30), None);
        // Add the 30th valid minute: now rolling_midline returns Some.
        insert_row(&db, &key, base + 29 * 60_000, 39.0, 60);
        assert_eq!(recent_minute_count(&db, &key, 24), 30);
        let (mid, count) = rolling_midline(&db, &key, 24, 30).expect("ready at 30 min");
        assert_eq!(count, 30);
        assert!((mid - 24.5).abs() < 1e-9, "median of 10..=39 is 24.5, got {mid}");
    }

    #[test]
    fn rolling_midline_ring_cache_updates_on_recorder_rollover() {
        let (db, _dir) = temp_db();
        let (a, b) = legs();
        let key = pair_key(&a, &b);
        let base = (now_ms() - 40 * 60_000) / 60_000 * 60_000;
        for i in 0..29 {
            insert_row(&db, &key, base + i * 60_000, 10.0, 60);
        }
        // Hydrate the ring cache at 29 minutes (< 30).
        assert_eq!(rolling_midline(&db, &key, 24, 30), None);
        // Feed 10 one-second samples into minute 29, then roll over into minute 30 via Recorder.
        let mut rec = Recorder::new();
        let m29 = base + 29 * 60_000;
        let ba = book("hyperliquid", "BTC", 100.1, 100.2, m29);
        let bb = book("entropy", "io:BTC", 100.0, 100.1, m29);
        for sec in 0..10 {
            rec.sample(&db, &key, &ba, &bb, m29 + sec * 1_000)
                .expect("sample m29");
        }
        // Trigger rollover into minute 30 -> insert_minute updates the ring cache incrementally.
        rec.sample(&db, &key, &ba, &bb, base + 30 * 60_000)
            .expect("rollover m30");
        let (mid, count) =
            rolling_midline(&db, &key, 24, 30).expect("ring cache updated on rollover");
        assert_eq!(count, 30);
        assert!((mid - 10.0).abs() < 0.2, "got {mid}");
    }

    #[test]
    fn rolling_profile_computes_p90_bands_and_min_freq_per_day() {
        let (db, root) = temp_db();
        let pk = "hyperliquid|BTC|entropy|io:BTC";
        let now = now_ms() / 60_000 * 60_000;
        let conn = db.lock();
        for i in 0..40 {
            let ts = now - (40 - i) * 60_000;
            // 36 calm minutes (edge ~8 bps) + 4 spiky minutes (edge ~24 bps)
            let edge = if i >= 36 { 24.0 } else { 8.0 };
            conn.execute(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                   premium_open, premium_high, premium_low, premium_close, premium_mean,
                   premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, 1.0, 1.0, 1.0, 1.0, 1.0, 0.0, ?3, ?4, 30)",
                rusqlite::params![pk, ts, 1.0 + edge, -1.0 + edge],
            )
            .unwrap();
        }
        drop(conn);
        let prof = rolling_profile_with_thresholds(&db, pk, 24, 30, 0.0, AUTO_MIN_UPPER_BPS, AUTO_MIN_LOWER_BPS).expect("40 mins >= 30");
        assert!((prof.midline_bps - 1.0).abs() < 1e-6);
        // With fees=0: raw_upper=8.0, raw_lower=8.0 => both >= 4.0 => qualified!
        // Auto-filled bands equal raw p90 directly (no -0.3 offset).
        assert!(prof.qualified);
        assert!(prof.sell_min_per_day > 0.0);
        assert!(prof.buy_min_per_day > 0.0);
        assert!(prof.min_freq_per_day > 0.0);
        assert_eq!(prof.valid_minutes, 40);

        // With fees=5.0: raw_upper=3.0, raw_lower=3.0 => under explicit 4.0 threshold disqualified,
        // while under 0.0 adaptive threshold (strict > 0.0) qualifies cleanly!
        let prof_narrow_strict = rolling_profile_with_thresholds(&db, pk, 24, 30, 5.0, 4.0, 4.0).expect("40 mins >= 30");
        assert!(!prof_narrow_strict.qualified);
        assert!(prof_narrow_strict.min_freq_per_day > 0.0);
        let prof_narrow_adaptive = rolling_profile_with_thresholds(&db, pk, 24, 30, 5.0, 0.0, 0.0).expect("40 mins >= 30");
        assert!(prof_narrow_adaptive.qualified);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn rolling_profile_ranks_symmetric_bidirectional_pair_above_one_sided_spike() {
        let (db, root) = temp_db();
        let now = now_ms() / 60_000 * 60_000;
        let pk_sym = "arcus|SYM-USD|lighter|SYM";
        let pk_one = "arcus|ONE-USD|lighter|ONE";
        let conn = db.lock();
        for i in 0..40 {
            let ts = now - (40 - i) * 60_000;
            // SYM: steady bidirectional 12 bps both ways every minute -> 40 round-trips
            conn.execute(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                   premium_open, premium_high, premium_low, premium_close, premium_mean,
                   premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 12.0, 12.0, 30)",
                rusqlite::params![pk_sym, ts],
            )
            .unwrap();
            // ONE: sells spike to 22 bps only on 4 minutes, buys barely touch 2 bps on 4 minutes
            let (s, b) = if i >= 36 { (22.0, 2.0) } else { (1.0, 0.0) };
            conn.execute(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                   premium_open, premium_high, premium_low, premium_close, premium_mean,
                   premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, ?3, ?4, 30)",
                rusqlite::params![pk_one, ts, s, b],
            )
            .unwrap();
        }
        drop(conn);
        let p_sym = rolling_profile_with_thresholds(&db, pk_sym, 24, 30, 0.0, AUTO_MIN_UPPER_BPS, AUTO_MIN_LOWER_BPS).expect("sym");
        let p_one = rolling_profile_with_thresholds(&db, pk_one, 24, 30, 0.0, AUTO_MIN_UPPER_BPS, AUTO_MIN_LOWER_BPS).expect("one");
        assert!(p_sym.qualified);
        assert!(!p_one.qualified);
        assert!(
            p_sym.upper_bps + p_sym.lower_bps > p_one.upper_bps + p_one.lower_bps,
            "steady bidirectional pair ({}+{}) must have larger p90 space than sparse/one-sided ({}+{})",
            p_sym.upper_bps,
            p_sym.lower_bps,
            p_one.upper_bps,
            p_one.lower_bps
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn rolling_profile_rejects_asymmetric_one_sided_band() {
        let (db, root) = temp_db();
        let pk = "entropy|io:ASYM|lighter|ASYM";
        let now = now_ms() / 60_000 * 60_000;
        let conn = db.lock();
        for i in 0..35 {
            let ts = now - (35 - i) * 60_000;
            // sell_room = 16 bps, buy_room = 2 bps => sum = 18 >= 16, but lower = 2.0 < 3.0 => unqualified!
            conn.execute(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                   premium_open, premium_high, premium_low, premium_close, premium_mean,
                   premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 18.0, 4.0, 30)",
                rusqlite::params![pk, ts],
            )
            .unwrap();
        }
        drop(conn);
        let prof = rolling_profile_with_thresholds(&db, pk, 24, 30, 2.0, 4.0, 4.0).expect("35 mins >= 30");
        assert!((prof.upper_bps - 16.0).abs() < 1e-6);
        assert!((prof.lower_bps - 2.0).abs() < 1e-6);
        assert!(!prof.qualified, "lower band 2.0 < explicit min_lower 4.0 must not qualify");
        // Under 0.0 adaptive threshold (strict > 0.0), lower=2.0 > 0 qualifies; zero room does not.
        let prof_zero = rolling_profile_with_thresholds(&db, pk, 24, 30, 4.0, 0.0, 0.0).expect("35 mins >= 30");
        assert!(!prof_zero.qualified, "lower band 0.0 must not qualify in adaptive mode");

        // Custom per-strategy thresholds (min_upper=4.0, min_lower=2.0) make the same pair qualify
        // without stale cache hit, and auto-filled bands use raw p90 directly (16.0 / 2.0).
        let prof_relaxed = rolling_profile_with_thresholds(&db, pk, 24, 30, 2.0, 4.0, 2.0)
            .expect("35 mins >= 30");
        assert!(prof_relaxed.qualified, "custom min_lower=2.0 must qualify");
        assert!((prof_relaxed.upper_bps - 16.0).abs() < 1e-6);
        assert!((prof_relaxed.lower_bps - 2.0).abs() < 1e-6);
        assert!(prof_relaxed.min_freq_per_day > 0.0);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn percentile_scores_handles_ties_and_single_item() {
        assert_eq!(percentile_scores(&[]), Vec::<f64>::new());
        assert_eq!(percentile_scores(&[42.0]), vec![100.0]);
        // Ties average their ranks: [10, 20, 20, 30] -> ranks [0, 1.5, 1.5, 3] / 3 * 100
        let scores = percentile_scores(&[10.0, 20.0, 20.0, 30.0]);
        assert!((scores[0] - 0.0).abs() < 1e-6);
        assert!((scores[1] - 50.0).abs() < 1e-6);
        assert!((scores[2] - 50.0).abs() < 1e-6);
        assert!((scores[3] - 100.0).abs() < 1e-6);
    }

    #[test]
    fn analyze_auto_pool_ranks_expected_yield_and_matches_top_down() {
        let (db, root) = temp_db();
        let now = now_ms() / 60_000 * 60_000;
        let pk_top_unqual = "hyperliquid|UNQ|entropy|io:UNQ";
        let pk_hit = "hyperliquid|HIT|entropy|io:HIT";
        let pk_warm = "hyperliquid|WARM|entropy|io:WARM";
        let conn = db.lock();
        // UNQ: huge upper (20 bps) + frequent, but lower = 2 bps (< 4 bps threshold)
        // HIT: upper = 6 bps, lower = 6 bps (>= 4 bps threshold) every minute
        for i in 0..40 {
            let ts = now - (40 - i) * 60_000;
            conn.execute(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                   premium_open, premium_high, premium_low, premium_close, premium_mean,
                   premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 20.0, 2.0, 30)",
                rusqlite::params![pk_top_unqual, ts],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                   premium_open, premium_high, premium_low, premium_close, premium_mean,
                   premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 6.0, 6.0, 30)",
                rusqlite::params![pk_hit, ts],
            )
            .unwrap();
        }
        // WARM: only 10 valid minutes (< 30)
        for i in 0..10 {
            let ts = now - (10 - i) * 60_000;
            conn.execute(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                   premium_open, premium_high, premium_low, premium_close, premium_mean,
                   premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 30)",
                rusqlite::params![pk_warm, ts],
            )
            .unwrap();
        }
        drop(conn);

        let pool = vec![
            ("WARM".to_string(), pk_warm.to_string()),
            ("HIT".to_string(), pk_hit.to_string()),
            ("UNQ".to_string(), pk_top_unqual.to_string()),
        ];
        let res = analyze_auto_pool(&db, &pool, 24, 0.0, 4.0, 4.0).expect("analyze_auto_pool");
        assert_eq!(res.ready_count, 2);
        assert_eq!(res.warmup_count, 1);
        assert_eq!(res.qualified_count, 1);
        assert_eq!(res.entries.len(), 3);
        // UNQ outranks HIT on conservative expected_bps_per_day (bigger space, tied freq), so UNQ is #1 (unqualified),
        // HIT is #2 (qualified & is_top_hit), WARM is last (rank None, is_warmup true).
        assert_eq!(res.entries[0].symbol, "UNQ");
        assert_eq!(res.entries[0].rank, Some(1));
        assert!(!res.entries[0].qualified);
        assert!(!res.entries[0].is_top_hit);

        assert_eq!(res.entries[1].symbol, "HIT");
        assert_eq!(res.entries[1].rank, Some(2));
        assert!(res.entries[1].qualified);
        assert!(res.entries[1].is_top_hit);
        assert_eq!(res.entries[1].tiers.len(), BANDWIDTHS.len());

        assert_eq!(res.entries[2].symbol, "WARM");
        assert_eq!(res.entries[2].rank, None);
        assert!(res.entries[2].is_warmup);
        assert_eq!(res.entries[2].minutes, 10);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn rolling_profile_steady_oscillation_not_drifting() {
        let (db, root) = temp_db();
        let pk = "hyperliquid|STEADY|entropy|io:STEADY";
        let now = now_ms() / 60_000 * 60_000;
        let conn = db.lock();
        // 180 minutes earlier in the 24h window + 30 minutes in the last 2h,
        // all oscillating symmetrically around 0 bps.
        for i in 0..180 {
            let ts = now - (20 * 60 - i) * 60_000;
            conn.execute(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                   premium_open, premium_high, premium_low, premium_close, premium_mean,
                   premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 30)",
                rusqlite::params![pk, ts],
            )
            .unwrap();
        }
        for i in 1..=30 {
            let ts = now - i * 60_000;
            conn.execute(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                   premium_open, premium_high, premium_low, premium_close, premium_mean,
                   premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 30)",
                rusqlite::params![pk, ts],
            )
            .unwrap();
        }
        drop(conn);

        let prof = rolling_profile_with_thresholds(&db, pk, 24, 30, 2.0, 4.0, 4.0)
            .expect("steady profile ready");
        assert!((prof.midline_bps - 0.0).abs() < 1e-9);
        assert_eq!(prof.midline_2h_bps, Some(0.0));
        assert!((prof.drift_bps - 0.0).abs() < 1e-9);
        assert!(!prof.drifting);
        assert!(prof.qualified);

        let pool = vec![("STEADY".to_string(), pk.to_string())];
        let analysis = analyze_auto_pool(&db, &pool, 24, 2.0, 4.0, 4.0).expect("analyze");
        assert!(analysis.entries[0].qualified);
        assert!(!analysis.entries[0].drifting);
        assert!((analysis.entries[0].drift_bps - 0.0).abs() < 1e-9);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn rolling_profile_and_analyze_auto_pool_reject_2h_midline_drift() {
        let (db, root) = temp_db();
        let pk = "hyperliquid|DRIFT|entropy|io:DRIFT";
        let now = now_ms() / 60_000 * 60_000;
        let conn = db.lock();
        // Earlier 22h: 200 minutes centered at 0 bps with 10 bps edges.
        for i in 0..200 {
            let ts = now - (22 * 60 - i) * 60_000;
            conn.execute(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                   premium_open, premium_high, premium_low, premium_close, premium_mean,
                   premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 30)",
                rusqlite::params![pk, ts],
            )
            .unwrap();
        }
        // Last 2h: 30 minutes shifted up to +15 bps (drift = 15 > min(upper, lower).max(6.0) = 8.0).
        for i in 1..=30 {
            let ts = now - i * 60_000;
            conn.execute(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                   premium_open, premium_high, premium_low, premium_close, premium_mean,
                   premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, 25.0, 25.0, 25.0, 25.0, 25.0, 0.0, 25.0, -5.0, 30)",
                rusqlite::params![pk, ts],
            )
            .unwrap();
        }
        drop(conn);

        let prof = rolling_profile_with_thresholds(&db, pk, 24, 30, 2.0, 4.0, 4.0)
            .expect("drifting profile ready");
        assert!((prof.midline_bps - 0.0).abs() < 1e-9);
        assert_eq!(prof.midline_2h_bps, Some(25.0));
        assert!((prof.drift_bps - 25.0).abs() < 1e-9);
        assert!(prof.drifting, "2h midline +15 vs 24h 0 must flag drifting");
        assert!(!prof.qualified, "drifting pair must be disqualified");

        let pool = vec![("DRIFT".to_string(), pk.to_string())];
        let analysis = analyze_auto_pool(&db, &pool, 24, 2.0, 4.0, 4.0).expect("analyze");
        assert!(analysis.entries[0].upper_ok);
        assert!(analysis.entries[0].lower_ok);
        assert!(
            analysis.entries[0].drifting,
            "analyze_auto_pool must surface drifting = true"
        );
        assert!(
            analysis.entries[0].drift_bps > 6.0,
            "analyze_auto_pool must surface drift_bps > 6.0, got {}",
            analysis.entries[0].drift_bps
        );
        assert!(
            !analysis.entries[0].qualified,
            "analyze_auto_pool must also disqualify drifting pair"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(32))]

        /// CE4 invariant: Whenever `upper_bps <= 0.0`, `sell_min_per_day` MUST be 0.0;
        /// whenever `lower_bps <= 0.0`, `buy_min_per_day` MUST be 0.0; and `min_freq_per_day`
        /// MUST be 0.0 whenever either p90 room is non-positive (never 1440 min/day).
        #[test]
        fn prop_premium_negative_p90_zero_freq(
            fees in 6.0f64..=20.0f64,
            sell_offset in -15.0f64..=-0.1f64,
            buy_offset in -15.0f64..=15.0f64,
        ) {
            let (db, dir) = temp_db();
            let pk = "hyperliquid|NEG|entropy|NEG";
            let now = crate::core::util::now_ms();
            let base_min = (now / 60_000) * 60_000;
            let mut batch = Vec::new();
            for i in 1..=40i64 {
                batch.push((
                    pk.to_string(),
                    MinuteAgg {
                        minute_ts: base_min - i * 60_000,
                        bid_a: 100.0,
                        ask_a: 100.01,
                        bid_b: 100.0,
                        ask_b: 100.01,
                        premium_open: 0.0,
                        premium_high: sell_offset.max(0.0),
                        premium_low: (-buy_offset).min(0.0),
                        premium_close: 0.0,
                        premium_sum: 0.0,
                        premium_sum_sq: 0.0,
                        sell_edge_max: fees + sell_offset,
                        buy_edge_max: fees + buy_offset,
                        samples: 20,
                        last_sample_sec: 0,
                    },
                ));
            }
            insert_minutes_batch(&db, &batch).expect("insert");

            let prof = rolling_profile_with_thresholds(&db, pk, 24, 30, fees, 4.0, 4.0)
                .expect("profile ready");
            proptest::prop_assert!(prof.upper_bps <= 0.0);
            proptest::prop_assert_eq!(prof.sell_min_per_day, 0.0);
            proptest::prop_assert_eq!(prof.min_freq_per_day, 0.0);
            if prof.lower_bps <= 0.0 {
                proptest::prop_assert_eq!(prof.buy_min_per_day, 0.0);
            }

            let pool = vec![("NEG".to_string(), pk.to_string())];
            let analysis = analyze_auto_pool(&db, &pool, 24, fees, 4.0, 4.0).expect("analyze");
            let e = &analysis.entries[0];
            proptest::prop_assert_eq!(e.sell_min_per_day, 0.0);
            proptest::prop_assert_eq!(e.min_freq_per_day, 0.0);
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// Invariant: `analyze_auto_pool` (UI ranking) and `rolling_profile_with_thresholds`
        /// + `rank_pool_by_expected_yield` (live `resolve_auto` ranking) MUST produce identical symbol
        /// order and identical `total_score` across arbitrary pools.
        #[test]
        fn prop_analyze_and_resolve_auto_ranking_identical(
            specs in proptest::collection::vec(
                (-5.0f64..=25.0f64, -5.0f64..=25.0f64, 0.0f64..=10.0f64),
                2..=8
            ),
        ) {
            let (db, dir) = temp_db();
            let fees = 4.0;
            let now = crate::core::util::now_ms();
            let base_min = (now / 60_000) * 60_000;
            let mut pool = Vec::new();
            let mut batch = Vec::new();

            for (idx, &(s_base, b_base, amp)) in specs.iter().enumerate() {
                let sym = format!("SYM{idx}");
                let pk = format!("hyperliquid|{sym}|entropy|{sym}");
                pool.push((sym, pk.clone()));
                for m in 1..=35i64 {
                    let wave = if m % 3 == 0 { amp } else { 0.0 };
                    batch.push((
                        pk.clone(),
                        MinuteAgg {
                            minute_ts: base_min - m * 60_000,
                            bid_a: 100.0,
                            ask_a: 100.01,
                            bid_b: 100.0,
                            ask_b: 100.01,
                            premium_open: 0.0,
                            premium_high: 1.0,
                            premium_low: -1.0,
                            premium_close: 0.0,
                            premium_sum: 0.0,
                            premium_sum_sq: 0.0,
                            sell_edge_max: fees + s_base + wave,
                            buy_edge_max: fees + b_base + wave,
                            samples: 20,
                            last_sample_sec: 0,
                        },
                    ));
                }
            }
            insert_minutes_batch(&db, &batch).expect("insert");

            let analysis = analyze_auto_pool(&db, &pool, 24, fees, 4.0, 4.0).expect("analyze");
            let ui_order: Vec<(String, f64)> = analysis
                .entries
                .iter()
                .map(|e| (e.symbol.clone(), e.total_score))
                .collect();

            let mut profiles = Vec::new();
            for (sym, pk) in &pool {
                let prof = rolling_profile_with_thresholds(&db, pk, 24, 30, fees, 4.0, 4.0)
                    .expect("profile ready");
                profiles.push((sym.as_str(), prof));
            }
            let inputs: Vec<(f64, f64, f64, &str)> = profiles
                .iter()
                .map(|(sym, p)| (p.expected_bps_per_day, conservative_single_trip_bps(p.upper_bps, p.lower_bps), p.min_freq_per_day, *sym))
                .collect();
            let ranked = rank_pool_by_expected_yield(&inputs);
            let runner_order: Vec<(String, f64)> = ranked
                .iter()
                .map(|&(i, _, _, tot)| (profiles[i].0.to_string(), tot))
                .collect();

            proptest::prop_assert_eq!(ui_order.len(), runner_order.len());
            for (u, r) in ui_order.iter().zip(runner_order.iter()) {
                proptest::prop_assert_eq!(&u.0, &r.0);
                proptest::prop_assert!((u.1 - r.1).abs() < 1e-9);
            }
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// 2h-vs-24h drift gate (`2425c1e`) + NaN quote guard (`premium.rs:414`).
        #[test]
        fn prop_midline_drift_gate_and_nan_quote_guard(
            old_closes in proptest::collection::vec(-80.0f64..=80.0f64, 30..60),
            recent_shift in -60.0f64..=60.0f64,
            recent_n in 0usize..25,
            upper in 0.0f64..=40.0f64,
            lower in 0.0f64..=40.0f64,
        ) {
            let now = 1_800_000_000_000i64;
            let mut pts: Vec<(i64, f64)> = old_closes
                .iter()
                .enumerate()
                .map(|(i, &c)| (now - (20 * 60 - i as i64) * 60_000, c))
                .collect();
            let mid_24h = round1(median(&old_closes));
            for i in 1..=recent_n {
                pts.push((now - (i as i64) * 60_000, mid_24h + recent_shift));
            }
            let (mid_2h, drift, drifting) =
                evaluate_midline_drift(pts, now, mid_24h, upper, lower);
            if recent_n < DRIFT_MIN_MINUTES {
                proptest::prop_assert!(mid_2h.is_none() && drift == 0.0 && !drifting);
            } else {
                let limit = (0.5 * (upper + lower)).max(DRIFT_FLOOR_BPS);
                proptest::prop_assert!(mid_2h.is_some() && drift.is_finite());
                proptest::prop_assert_eq!(drifting, drift > limit);
            }

            // NaN quotes must never poison MinuteAgg.
            let mut rec = Recorder::default();
            let bad_a = OrderBook {
                adapter_id: "hl".into(),
                symbol: "BTC".into(),
                bids: vec![crate::core::types::PriceLevel(f64::NAN, 1.0)],
                asks: vec![crate::core::types::PriceLevel(100.0, 1.0)],
                ts: now,
            };
            let good_b = OrderBook {
                adapter_id: "lt".into(),
                symbol: "BTC".into(),
                bids: vec![crate::core::types::PriceLevel(99.9, 1.0)],
                asks: vec![crate::core::types::PriceLevel(100.1, 1.0)],
                ts: now,
            };
            let _ = rec.sample_collect_finished("hl|BTC|lt|BTC", &bad_a, &good_b, now);
            proptest::prop_assert_eq!(rec.samples_for("hl|BTC|lt|BTC"), 0);
        }
    }
}


#[cfg(test)]
mod prop_tests {
    use super::{conservative_single_trip_bps, rank_pool_scores};
    use proptest::prelude::*;

    use super::{
        hydrate_rings_batch, insert_minutes_batch, invalidate_midline_cache, percentile_scores,
        recent_minute_count, Recorder,
    };
    use crate::core::types::{OrderBook, PriceLevel};
    use crate::core::util::now_ms;
    use crate::strategy::testkit;

    #[test]
    fn p7_08_premium_batch_write_and_batch_hydration() {
        let now = now_ms();
        let env = testkit::pair_env(now, testkit::input());
        let mut rec = Recorder::new();

        let base_min = (now / 60_000) * 60_000 - 120_000;
        let pks = ["hyperliquid|BTC|entropy|BTC", "hyperliquid|ETH|entropy|ETH"];
        let book_a = OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(100.0, 1.0)],
            asks: vec![PriceLevel(100.2, 1.0)],
            ts: base_min,
        };
        let book_b = OrderBook {
            adapter_id: "entropy".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(99.8, 1.0)],
            asks: vec![PriceLevel(100.0, 1.0)],
            ts: base_min,
        };

        for sec in 0..12 {
            for pk in pks {
                assert!(rec
                    .sample_collect_finished(pk, &book_a, &book_b, base_min + sec * 1000)
                    .is_none());
            }
        }
        let mut finished = Vec::new();
        for pk in pks {
            if let Some(done) = rec.sample_collect_finished(pk, &book_a, &book_b, base_min + 60_000)
            {
                finished.push(done);
            }
        }
        assert_eq!(finished.len(), 2);

        insert_minutes_batch(&env.db, &finished).unwrap();
        for pk in pks {
            invalidate_midline_cache(&env.db, pk);
        }
        let pk_vec: Vec<String> = pks.iter().map(|s| s.to_string()).collect();
        hydrate_rings_batch(&env.db, &pk_vec, 24).expect("hydrate_rings_batch");
        for pk in pks {
            assert_eq!(recent_minute_count(&env.db, pk, 24), 1);
        }
    }

    proptest! {
        #[test]
        fn p7_18_percentile_scores_bounded_and_monotonic(
            raw in prop::collection::vec(
                prop_oneof![
                    3 => -1000.0f64..1000.0f64,
                    1 => prop::sample::select(vec![-10.0, 0.0, 0.0, 5.0, 5.0, f64::NAN, f64::NEG_INFINITY]),
                ],
                0..40,
            )
        ) {
            let scores = percentile_scores(&raw);
            prop_assert_eq!(scores.len(), raw.len());
            for &s in &scores {
                prop_assert!(s.is_finite(), "score must be finite, got {s}");
                prop_assert!((0.0..=100.0).contains(&s), "score out of [0, 100]: {s}");
            }
            let norm = |x: f64| if x.is_finite() { x } else { f64::NEG_INFINITY };
            for i in 0..raw.len() {
                for j in 0..raw.len() {
                    let a = norm(raw[i]);
                    let b = norm(raw[j]);
                    if a.is_finite() && b.is_finite() {
                        if b - a >= 1e-6 {
                            prop_assert!(
                                scores[i] < scores[j],
                                "strict order violated: raw[{i}]={a} (s={}) vs raw[{j}]={b} (s={})",
                                scores[i],
                                scores[j]
                            );
                        } else if (b - a).abs() < 1e-12 {
                            prop_assert!(
                                (scores[i] - scores[j]).abs() < 1e-9,
                                "tie equality violated: raw[{i}]={a} (s={}) vs raw[{j}]={b} (s={})",
                                scores[i],
                                scores[j]
                            );
                        }
                    } else if !a.is_finite() && b.is_finite() {
                        prop_assert!(scores[i] < scores[j]);
                    } else if !a.is_finite() && !b.is_finite() {
                        prop_assert!((scores[i] - scores[j]).abs() < 1e-9);
                    }
                }
            }
        }
    }

    #[test]
    fn conservative_single_trip_bps_handles_negative_and_symmetry() {
        assert!((conservative_single_trip_bps(10.0, 6.0) - (6.0 + 0.5 * 10.0)).abs() < 1e-9);
        assert!(
            (conservative_single_trip_bps(6.0, 10.0) - conservative_single_trip_bps(10.0, 6.0))
                .abs()
                < 1e-9
        );
        // Asymmetric negative band: MSFT (4.0, -2.0) vs NVDA (4.0, -10.0)
        let msft = conservative_single_trip_bps(4.0, -2.0);
        let nvda = conservative_single_trip_bps(4.0, -10.0);
        assert!((msft - 0.0).abs() < 1e-9);
        assert!((nvda - (-8.0)).abs() < 1e-9);
        assert!(msft > nvda);
        // Both negative: stays negative (no max(0.0) clamp)
        assert!((conservative_single_trip_bps(-4.0, -6.0) - (-8.0)).abs() < 1e-9);
        // Non-finite falls back to 0.0
        assert_eq!(conservative_single_trip_bps(f64::NAN, 5.0), 0.0);
        assert_eq!(conservative_single_trip_bps(5.0, f64::INFINITY), 0.0);
    }

    #[test]
    fn rank_pool_scores_preserves_negative_rt_room_ordering() {
        let items = [(-12.0, 0.0, "NVDA"), (-4.0, 0.0, "MSFT"), (2.0, 0.0, "BTC")];
        let ranked = rank_pool_scores(&items);
        assert_eq!(ranked.len(), 3);
        assert_eq!(items[ranked[0].0].2, "BTC");
        assert_eq!(items[ranked[1].0].2, "MSFT");
        assert_eq!(items[ranked[2].0].2, "NVDA");
        // Strictly distinct space scores even for negative rt_room_bps
        assert!(ranked[1].1 > ranked[2].1);
    }
}
