//! Multi-venue in-memory market catalog (`MarketCatalog`).
//!
//! - Zero-network search: static [`Instrument`] metadata can be seeded at startup
//!   from persistent storage, while live [`Quote`] fields live in memory only.
//! - Concurrent bulk refreshes (`refresh_exchanges`) and lightweight quote-only
//!   refreshes (`refresh_quotes`) across all registered [`deun_venues::PublicVenue`]s.
//! - Per-exchange 60s failure backoff preserving last known good rows.
//! - Bounded-concurrency per-symbol BBO enrichment (`enrich_rows` / `merge_enriched`).
//! - Version-keyed O(1) cache for cross-venue common-symbol arbitrage ranking.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use deun_core::symbol::normalize_base_symbol;
use deun_core::{Instrument, MarketInfo, QuoteUpdate};
use deun_venues::common::now_ms;
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, broadcast};

use crate::{MarketEvent, MarketEventTx};

const BACKOFF_DURATION: Duration = Duration::from_secs(60);
const QUOTE_REFRESH_MIN_INTERVAL: Duration = Duration::from_secs(5);
const ENRICH_CONCURRENCY: usize = 6;
const FALLBACK_TOP_N: usize = 5;
const FALLBACK_COOLDOWN: Duration = Duration::from_secs(10);

/// Outcome of a single venue's lightweight quote refresh.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuoteVenueResult {
    pub exchange_id: String,
    pub updated: usize,
    pub ok: bool,
    pub error: Option<String>,
}

/// One matched common base symbol across two venues for arbitrage / pair selection.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommonSymbolRank {
    pub base_symbol: String,
    pub symbol_a: String,
    pub symbol_b: String,
    pub price_a: Option<f64>,
    pub price_b: Option<f64>,
    pub spread_bps: f64,
    pub max_leverage_a: Option<u32>,
    pub max_leverage_b: Option<u32>,
    pub max_leverage: Option<u32>,
    pub volume_24h_usd: f64,
}

#[derive(Default)]
struct VenueMetaState {
    last_success_at: Option<i64>,
    last_error: Option<String>,
    backoff_until: Option<Instant>,
    last_quote_refresh_at: Option<Instant>,
}

type RankCacheKey = (String, String, u64);
type RankCacheValue = (u64, Arc<Vec<CommonSymbolRank>>);

/// Thread-safe, zero-network-search market catalog across all registered venues.
pub struct MarketCatalog {
    data: RwLock<HashMap<(String, String), MarketInfo>>,
    venue_state: Mutex<HashMap<String, VenueMetaState>>,
    version: AtomicU64,
    rank_cache: Mutex<HashMap<RankCacheKey, RankCacheValue>>,
    enrich_sem: Semaphore,
    last_fallback: Mutex<Option<Instant>>,
    events_tx: MarketEventTx,
}

impl MarketCatalog {
    /// Default maximum allowed cross-venue price deviation in bps (500 bps = 5%).
    pub const DEFAULT_MAX_PRICE_DIFF_BPS: f64 = 500.0;

    /// Create an empty catalog with its own broadcast event channel.
    pub fn new() -> Self {
        let (events_tx, _) = broadcast::channel(512);
        Self::with_events(events_tx)
    }

    /// Create an empty catalog attached to a shared [`MarketEventTx`].
    pub fn with_events(events_tx: MarketEventTx) -> Self {
        Self {
            data: RwLock::new(HashMap::new()),
            venue_state: Mutex::new(HashMap::new()),
            version: AtomicU64::new(1),
            rank_cache: Mutex::new(HashMap::new()),
            enrich_sem: Semaphore::new(ENRICH_CONCURRENCY),
            last_fallback: Mutex::new(None),
            events_tx,
        }
    }

    /// Subscribe to outbound [`MarketEvent`]s.
    pub fn subscribe(&self) -> broadcast::Receiver<MarketEvent> {
        self.events_tx.subscribe()
    }

    /// Shared event sender handle (for pairing with [`crate::RealtimeEngine`]).
    pub fn events_tx(&self) -> MarketEventTx {
        self.events_tx.clone()
    }

    /// Monotonic version bumped on every catalog/quote mutation.
    pub fn catalog_version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    fn bump_version(&self) {
        self.version.fetch_add(1, Ordering::Release);
    }

    /// Seed static [`Instrument`] rows at startup (e.g. loaded from SQLite)
    /// without making any network requests. Existing live quotes are preserved.
    pub fn seed_instruments(&self, instruments: Vec<Instrument>) -> usize {
        if instruments.is_empty() {
            return 0;
        }
        let mut data = self.data.write().unwrap_or_else(|e| e.into_inner());
        let mut inserted = 0usize;
        for ins in instruments {
            let key = (ins.exchange_id.clone(), ins.symbol.clone());
            let quote = data
                .get(&key)
                .map(|cur| cur.split().1)
                .unwrap_or_default();
            data.insert(key, MarketInfo::assemble(&ins, &quote));
            inserted += 1;
        }
        drop(data);
        if inserted > 0 {
            self.bump_version();
        }
        inserted
    }

    /// Export static [`Instrument`] rows for one exchange (or all exchanges when `None`),
    /// ready for persistence in upper-layer storage.
    pub fn export_instruments(&self, exchange_id: Option<&str>) -> Vec<Instrument> {
        let data = self.data.read().unwrap_or_else(|e| e.into_inner());
        data.values()
            .filter(|row| exchange_id.is_none_or(|ex| row.exchange_id == ex))
            .map(|row| row.split().0)
            .collect()
    }

    /// Directly upsert rows for an exchange (useful for tests and external feeds).
    pub fn upsert_rows(&self, exchange_id: &str, rows: Vec<MarketInfo>) {
        let mut data = self.data.write().unwrap_or_else(|e| e.into_inner());
        let incoming_syms: HashSet<String> = rows.iter().map(|r| r.symbol.clone()).collect();
        data.retain(|(ex, sym), _| ex != exchange_id || incoming_syms.contains(sym));
        for mut row in rows {
            let key = (row.exchange_id.clone(), row.symbol.clone());
            if let Some(prev) = data.get(&key) {
                if row.bid_px.is_none() {
                    row.bid_px = prev.bid_px;
                }
                if row.ask_px.is_none() {
                    row.ask_px = prev.ask_px;
                }
                if row.mid_px.is_none() {
                    row.mid_px = prev.mid_px;
                }
            }
            data.insert(key, row);
        }
        drop(data);
        self.bump_version();
    }

    pub fn has_rows_for(&self, exchange_id: &str) -> bool {
        self.data
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .any(|(ex, _)| ex == exchange_id)
    }

    pub fn last_refresh_error(&self, exchange_id: &str) -> Option<String> {
        self.venue_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(exchange_id)
            .and_then(|s| s.last_error.clone())
    }

    /// Return `(row_count, last_success_at_ms)` for a given exchange.
    pub fn venue_status(&self, exchange_id: &str) -> (usize, Option<i64>) {
        let count = self
            .data
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .filter(|(ex, _)| ex == exchange_id)
            .count();
        let ts = self
            .venue_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(exchange_id)
            .and_then(|s| s.last_success_at);
        (count, ts)
    }

    /// Most recent successful refresh timestamp across all exchanges.
    pub fn last_success_at(&self) -> Option<i64> {
        self.venue_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter_map(|s| s.last_success_at)
            .max()
    }

    /// Ensure an exchange has rows loaded; if empty, triggers one refresh for it.
    pub async fn ensure_exchange_loaded(&self, exchange_id: &str) -> bool {
        if self.has_rows_for(exchange_id) {
            return true;
        }
        self.refresh_exchanges(&[exchange_id.to_string()], false)
            .await;
        self.has_rows_for(exchange_id)
    }

    /// Concurrently refresh full instrument catalogs for the requested exchanges.
    /// When `exchange_ids` is empty, refreshes all registered venues.
    /// Unless `force` is true, venues currently in 60s failure backoff are skipped.
    pub async fn refresh_exchanges(&self, exchange_ids: &[String], force: bool) {
        let targets: Vec<&'static dyn deun_core::PublicVenue> = if exchange_ids.is_empty() {
            deun_venues::all_public_venues().to_vec()
        } else {
            exchange_ids
                .iter()
                .filter_map(|id| deun_venues::find_public_venue(id))
                .collect()
        };

        let futs = targets.into_iter().map(|venue| async move {
            let ex_id = venue.id();
            if !force {
                let in_backoff = self
                    .venue_state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(ex_id)
                    .and_then(|s| s.backoff_until)
                    .is_some_and(|until| Instant::now() < until);
                if in_backoff {
                    return;
                }
            }

            match venue.fetch_catalog().await {
                Ok(rows) => {
                    let count = rows.len();
                    let ts = now_ms();
                    self.upsert_rows(ex_id, rows);
                    {
                        let mut st = self.venue_state.lock().unwrap_or_else(|e| e.into_inner());
                        let entry = st.entry(ex_id.to_string()).or_default();
                        entry.last_success_at = Some(ts);
                        entry.last_error = None;
                        entry.backoff_until = None;
                    }
                    let _ = self.events_tx.send(MarketEvent::CatalogRefreshed {
                        exchange_id: ex_id.to_string(),
                        instrument_count: count,
                        ts,
                    });
                }
                Err(e) => {
                    let err_str = e.to_string();
                    tracing::warn!(exchange = ex_id, err = %err_str, "catalog refresh failed");
                    let mut st = self.venue_state.lock().unwrap_or_else(|e| e.into_inner());
                    let entry = st.entry(ex_id.to_string()).or_default();
                    entry.last_error = Some(err_str);
                    entry.backoff_until = Some(Instant::now() + BACKOFF_DURATION);
                }
            }
        });
        join_all(futs).await;
    }

    /// Lightweight batch quote refresh (`mark_px`, `index_px`, `funding`, `volume`, `OI`)
    /// for the requested exchanges (or all registered venues when empty).
    ///
    /// When `force == false`, venues in failure backoff or refreshed within the last 5s are
    /// skipped to avoid redundant polling; `force == true` bypasses both gates.
    pub async fn refresh_quotes(&self, exchange_ids: &[String], force: bool) -> Vec<QuoteVenueResult> {
        let targets: Vec<&'static dyn deun_core::PublicVenue> = if exchange_ids.is_empty() {
            deun_venues::all_public_venues().to_vec()
        } else {
            exchange_ids
                .iter()
                .filter_map(|id| deun_venues::find_public_venue(id))
                .collect()
        };

        let futs = targets.into_iter().map(|venue| async move {
            let ex_id = venue.id();
            if !force {
                let skip_result = {
                    let st = self.venue_state.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(meta) = st.get(ex_id) {
                        if meta.backoff_until.is_some_and(|until| Instant::now() < until) {
                            Some(QuoteVenueResult {
                                exchange_id: ex_id.to_string(),
                                updated: 0,
                                ok: false,
                                error: meta.last_error.clone(),
                            })
                        } else if meta
                            .last_quote_refresh_at
                            .is_some_and(|t| t.elapsed() < QUOTE_REFRESH_MIN_INTERVAL)
                        {
                            Some(QuoteVenueResult {
                                exchange_id: ex_id.to_string(),
                                updated: 0,
                                ok: true,
                                error: None,
                            })
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                };
                if let Some(res) = skip_result {
                    return res;
                }
            }

            match venue.fetch_quotes().await {
                Ok(updates) => {
                    let updated = self.apply_quote_updates(ex_id, updates);
                    let ts = now_ms();
                    {
                        let mut st = self.venue_state.lock().unwrap_or_else(|e| e.into_inner());
                        let entry = st.entry(ex_id.to_string()).or_default();
                        entry.last_success_at = Some(ts);
                        entry.last_error = None;
                        entry.backoff_until = None;
                        entry.last_quote_refresh_at = Some(Instant::now());
                    }
                    QuoteVenueResult {
                        exchange_id: ex_id.to_string(),
                        updated,
                        ok: true,
                        error: None,
                    }
                }
                Err(e) => {
                    let err_str = e.to_string();
                    tracing::warn!(exchange = ex_id, err = %err_str, "quote refresh failed");
                    let mut st = self.venue_state.lock().unwrap_or_else(|e| e.into_inner());
                    let entry = st.entry(ex_id.to_string()).or_default();
                    entry.last_error = Some(err_str.clone());
                    entry.backoff_until = Some(Instant::now() + BACKOFF_DURATION);
                    QuoteVenueResult {
                        exchange_id: ex_id.to_string(),
                        updated: 0,
                        ok: false,
                        error: Some(err_str),
                    }
                }
            }
        });
        join_all(futs).await
    }

    /// Merge live quote updates into existing catalog rows (preserving static specs & BBO).
    pub fn apply_quote_updates(&self, exchange_id: &str, updates: Vec<QuoteUpdate>) -> usize {
        if updates.is_empty() {
            return 0;
        }
        let ts = now_ms();
        let mut data = self.data.write().unwrap_or_else(|e| e.into_inner());
        let mut updated = 0usize;
        for u in updates {
            let key = (exchange_id.to_string(), u.symbol);
            if let Some(row) = data.get_mut(&key) {
                if u.mark_px.is_some() {
                    row.mark_px = u.mark_px;
                }
                if u.index_px.is_some() {
                    row.index_px = u.index_px;
                }
                if u.funding_rate_raw.is_some() {
                    row.funding_rate_raw = u.funding_rate_raw;
                }
                if u.funding_1h.is_some() {
                    row.funding_1h = u.funding_1h;
                }
                if u.funding_apr.is_some() {
                    row.funding_apr = u.funding_apr;
                }
                if u.next_funding_time.is_some() {
                    row.next_funding_time = u.next_funding_time;
                }
                if u.volume_24h_usd.is_some() {
                    row.volume_24h_usd = u.volume_24h_usd;
                }
                if u.open_interest_usd.is_some() {
                    row.open_interest_usd = u.open_interest_usd;
                }
                if u.change_24h.is_some() {
                    row.change_24h = u.change_24h;
                }
                row.quote_at = Some(ts);
                updated += 1;
            }
        }
        drop(data);
        if updated > 0 {
            self.bump_version();
        }
        updated
    }

    /// Write live top-of-book (`bid_px`, `ask_px`, `mid_px`) directly from a
    /// WebSocket order-book frame into the cached row.
    pub fn apply_bbo(&self, exchange_id: &str, symbol: &str, bid: Option<f64>, ask: Option<f64>) {
        let mut data = self.data.write().unwrap_or_else(|e| e.into_inner());
        let key = (exchange_id.to_string(), symbol.to_string());
        if let Some(row) = data.get_mut(&key) {
            let mid = match (bid, ask) {
                (Some(b), Some(a)) if b > 0.0 && a > 0.0 => Some((b + a) * 0.5),
                _ => row.mid_px,
            };
            if row.bid_px != bid || row.ask_px != ask || row.mid_px != mid {
                row.bid_px = bid;
                row.ask_px = ask;
                row.mid_px = mid;
                row.quote_at = Some(now_ms());
                drop(data);
                self.bump_version();
            }
        }
    }

    /// Zero-network search over cached rows restricted to `exchange_ids`.
    /// An empty query returns nothing.
    pub fn search(&self, query: &str, exchange_ids: &[String]) -> Vec<MarketInfo> {
        let q = query.trim().to_lowercase();
        if q.is_empty() || exchange_ids.is_empty() {
            return Vec::new();
        }
        let data = self.data.read().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<MarketInfo> = data
            .values()
            .filter(|row| {
                if !exchange_ids.iter().any(|x| x == &row.exchange_id) {
                    return false;
                }
                let base = row.base_symbol.to_lowercase();
                base == q || base.starts_with(&q) || row.symbol.to_lowercase().contains(&q)
            })
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            a.exchange_id
                .cmp(&b.exchange_id)
                .then_with(|| a.symbol.cmp(&b.symbol))
        });
        out
    }

    /// Concurrently fill per-symbol BBO/OI gaps for a small set of rows (bounded by semaphore).
    pub async fn enrich_rows(&self, rows: Vec<MarketInfo>) -> Vec<MarketInfo> {
        let futs: Vec<_> = rows
            .into_iter()
            .map(|mut row| async move {
                let _permit = self
                    .enrich_sem
                    .acquire()
                    .await
                    .expect("enrich semaphore is never closed");
                if let Some(venue) = deun_venues::find_public_venue(&row.exchange_id)
                    && let Err(e) = venue.enrich_market(&mut row).await
                {
                    tracing::warn!(
                        exchange = %row.exchange_id,
                        symbol = %row.symbol,
                        err = %e,
                        "per-symbol BBO enrichment failed"
                    );
                }
                row
            })
            .collect();
        join_all(futs).await
    }

    /// Select up to top 5 rows whose WS book is currently stale.
    pub fn stale_top5(
        rows: &[MarketInfo],
        is_stale: impl Fn(&str, &str) -> bool,
    ) -> Vec<MarketInfo> {
        rows.iter()
            .take(FALLBACK_TOP_N)
            .filter(|r| is_stale(&r.exchange_id, &r.symbol))
            .cloned()
            .collect()
    }

    /// Enrich rows via REST and merge changed live fields back into memory.
    /// Returns `true` when at least one row changed.
    pub async fn merge_enriched(&self, rows: Vec<MarketInfo>) -> bool {
        let enriched = self.enrich_rows(rows).await;
        let mut changed = false;
        let mut data = self.data.write().unwrap_or_else(|e| e.into_inner());
        for row in enriched {
            if let Some(cur) = data.get_mut(&(row.exchange_id.clone(), row.symbol.clone()))
                && (cur.bid_px != row.bid_px
                    || cur.ask_px != row.ask_px
                    || cur.mid_px != row.mid_px
                    || cur.open_interest_usd != row.open_interest_usd)
            {
                cur.bid_px = row.bid_px;
                cur.ask_px = row.ask_px;
                cur.mid_px = row.mid_px;
                cur.open_interest_usd = row.open_interest_usd;
                cur.updated_at = row.updated_at;
                changed = true;
            }
        }
        drop(data);
        if changed {
            self.bump_version();
        }
        changed
    }

    /// Claim the 10s fallback slot so periodic search ticks never pile up REST enrichments.
    pub fn claim_fallback_slot(&self) -> bool {
        let mut slot = self.last_fallback.lock().unwrap_or_else(|e| e.into_inner());
        let due = slot
            .map(|t| t.elapsed() > FALLBACK_COOLDOWN)
            .unwrap_or(true);
        if due {
            *slot = Some(Instant::now());
        }
        due
    }

    pub fn market_id(&self, exchange_id: &str, symbol: &str) -> Option<u64> {
        self.data
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(exchange_id.to_string(), symbol.to_string()))
            .and_then(|row| row.market_id)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn len(&self) -> usize {
        self.data.read().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// O(1) exact static instrument lookup by `(exchange_id, symbol)`.
    pub fn get_exact(&self, exchange_id: &str, symbol: &str) -> Option<Instrument> {
        self.data
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(exchange_id.to_string(), symbol.to_string()))
            .map(|row| row.split().0)
    }

    /// O(1) exact full [`MarketInfo`] lookup by `(exchange_id, symbol)`.
    pub fn get_market(&self, exchange_id: &str, symbol: &str) -> Option<MarketInfo> {
        self.data
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(exchange_id.to_string(), symbol.to_string()))
            .cloned()
    }

    /// O(1) latest catalog quote reference price (`mark_px -> mid_px -> index_px`).
    pub fn get_quote_px(&self, exchange_id: &str, symbol: &str) -> Option<f64> {
        self.data
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(exchange_id.to_string(), symbol.to_string()))
            .and_then(|row| row.mark_px.or(row.mid_px).or(row.index_px))
            .filter(|px| px.is_finite() && *px > 0.0)
    }

    /// Resolve a numeric `market_id` back to its canonical symbol for `exchange_id`.
    pub fn symbol_for_market_id(&self, exchange_id: &str, market_id: u64) -> Option<String> {
        self.data
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .find(|row| row.exchange_id == exchange_id && row.market_id == Some(market_id))
            .map(|row| row.symbol.clone())
    }

    /// Absolute cross-venue price deviation in bps: `|pa - pb| / mid * 10_000`.
    pub fn price_deviation_bps(pa: f64, pb: f64) -> Option<f64> {
        if !pa.is_finite() || !pb.is_finite() || pa <= 0.0 || pb <= 0.0 {
            return None;
        }
        let mid = 0.5 * (pa + pb);
        if mid <= 0.0 {
            return None;
        }
        Some(((pa - pb).abs() / mid) * 10_000.0)
    }

    pub fn rank_common_symbols(
        &self,
        exchange_a: &str,
        exchange_b: &str,
        kind: &str,
    ) -> Vec<CommonSymbolRank> {
        self.rank_common_symbols_with_max_diff(
            exchange_a,
            exchange_b,
            kind,
            Self::DEFAULT_MAX_PRICE_DIFF_BPS,
        )
    }

    /// Match active instruments available on both `exchange_a` and `exchange_b`
    /// by normalized base symbol, filtering out abnormal price deviations and
    /// sorting descending by `|spread_bps|` then `volume_24h_usd`.
    pub fn rank_common_symbols_with_max_diff(
        &self,
        exchange_a: &str,
        exchange_b: &str,
        _kind: &str,
        max_price_diff_bps: f64,
    ) -> Vec<CommonSymbolRank> {
        let ver = self.catalog_version();
        let cache_key = (
            exchange_a.to_string(),
            exchange_b.to_string(),
            max_price_diff_bps.to_bits(),
        );
        if let Ok(c) = self.rank_cache.lock()
            && let Some((cached_ver, rows)) = c.get(&cache_key)
            && *cached_ver == ver
        {
            return (**rows).clone();
        }

        let data = self.data.read().unwrap_or_else(|e| e.into_inner());
        let mut map_a: HashMap<String, &MarketInfo> = HashMap::new();
        let mut map_b: HashMap<String, &MarketInfo> = HashMap::new();
        for row in data.values() {
            let base = normalize_base_symbol(&row.symbol);
            if base.is_empty() {
                continue;
            }
            if row.exchange_id == exchange_a {
                let replace = map_a
                    .get(&base)
                    .map(|cur| row.volume_24h_usd.unwrap_or(0.0) > cur.volume_24h_usd.unwrap_or(0.0))
                    .unwrap_or(true);
                if replace {
                    map_a.insert(base, row);
                }
            } else if row.exchange_id == exchange_b {
                let replace = map_b
                    .get(&base)
                    .map(|cur| row.volume_24h_usd.unwrap_or(0.0) > cur.volume_24h_usd.unwrap_or(0.0))
                    .unwrap_or(true);
                if replace {
                    map_b.insert(base, row);
                }
            }
        }

        fn best_price(row: &MarketInfo) -> Option<f64> {
            match (row.bid_px, row.ask_px) {
                (Some(b), Some(a)) if b > 0.0 && a > 0.0 => Some((b + a) * 0.5),
                _ => row
                    .mid_px
                    .filter(|p| *p > 0.0)
                    .or_else(|| row.mark_px.filter(|p| *p > 0.0)),
            }
        }

        fn lev_u32(v: Option<f64>) -> Option<u32> {
            v.filter(|x| x.is_finite() && *x >= 1.0)
                .map(|x| x.floor() as u32)
        }

        let mut out = Vec::new();
        for (base, row_a) in map_a {
            let Some(row_b) = map_b.get(&base) else {
                continue;
            };
            let price_a = best_price(row_a);
            let price_b = best_price(row_b);
            let spread_bps = match (price_a, price_b) {
                (Some(pa), Some(pb)) => {
                    if let Some(dev) = Self::price_deviation_bps(pa, pb)
                        && max_price_diff_bps > 0.0
                        && dev > max_price_diff_bps
                    {
                        continue;
                    }
                    let mid = (pa + pb) * 0.5;
                    if mid > 0.0 {
                        ((pa - pb) / mid) * 10_000.0
                    } else {
                        0.0
                    }
                }
                _ => 0.0,
            };
            let max_leverage_a = lev_u32(row_a.max_leverage);
            let max_leverage_b = lev_u32(row_b.max_leverage);
            let max_leverage = match (max_leverage_a, max_leverage_b) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            let volume_24h_usd = row_a
                .volume_24h_usd
                .unwrap_or(0.0)
                .min(row_b.volume_24h_usd.unwrap_or(0.0));
            out.push(CommonSymbolRank {
                base_symbol: base,
                symbol_a: row_a.symbol.clone(),
                symbol_b: row_b.symbol.clone(),
                price_a,
                price_b,
                spread_bps,
                max_leverage_a,
                max_leverage_b,
                max_leverage,
                volume_24h_usd,
            });
        }

        out.sort_by(|a, b| {
            b.spread_bps
                .abs()
                .total_cmp(&a.spread_bps.abs())
                .then_with(|| b.volume_24h_usd.total_cmp(&a.volume_24h_usd))
                .then_with(|| a.base_symbol.cmp(&b.base_symbol))
        });

        if let Ok(mut c) = self.rank_cache.lock() {
            if c.len() > 64 {
                c.clear();
            }
            c.insert(cache_key, (ver, Arc::new(out.clone())));
        }
        out
    }
}

impl Default for MarketCatalog {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_row(ex: &str, sym: &str, base: &str, mark: f64, vol: f64, lev: f64) -> MarketInfo {
        MarketInfo {
            exchange_id: ex.into(),
            symbol: sym.into(),
            base_symbol: base.into(),
            market_id: if ex == "lighter" && sym == "BTC" { Some(1) } else { None },
            settlement_currency: "USDC".into(),
            max_leverage: Some(lev),
            tick_size: Some(0.1),
            step_size: Some(0.01),
            min_notional: Some(10.0),
            bid_px: None,
            ask_px: None,
            mid_px: None,
            mark_px: Some(mark),
            index_px: Some(mark),
            funding_rate_raw: Some(0.0001),
            funding_interval_hours: Some(1.0),
            funding_1h: Some(0.0001),
            funding_apr: Some(87.6),
            next_funding_time: None,
            volume_24h_usd: Some(vol),
            open_interest_usd: Some(500_000.0),
            change_24h: Some(0.01),
            quote_at: Some(1_700_000_000_000),
            updated_at: 1_700_000_000_000,
        }
    }

    #[test]
    fn seed_search_and_bbo_update_are_zero_network() {
        let cat = MarketCatalog::new();
        let row = mk_row("hyperliquid", "BTC", "BTC", 95_000.0, 10_000_000.0, 40.0);
        let (ins, _) = row.split();
        assert_eq!(cat.seed_instruments(vec![ins]), 1);
        assert_eq!(cat.len(), 1);
        assert!(cat.search("", &["hyperliquid".into()]).is_empty());

        let hits = cat.search("bt", &["hyperliquid".into()]);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].symbol, "BTC");
        assert_eq!(hits[0].bid_px, None);

        cat.apply_bbo("hyperliquid", "BTC", Some(94_999.5), Some(95_000.5));
        let updated = cat.get_market("hyperliquid", "BTC").unwrap();
        assert_eq!(updated.bid_px, Some(94_999.5));
        assert_eq!(updated.ask_px, Some(95_000.5));
        assert_eq!(updated.mid_px, Some(95_000.0));
        assert_eq!(cat.get_quote_px("hyperliquid", "BTC"), Some(95_000.0));
    }

    #[test]
    fn rank_common_symbols_filters_outliers_and_uses_version_cache() {
        let cat = MarketCatalog::new();
        cat.upsert_rows(
            "hyperliquid",
            vec![
                mk_row("hyperliquid", "BTC", "BTC", 95_000.0, 50_000_000.0, 40.0),
                mk_row("hyperliquid", "BAD", "BAD", 100.0, 1_000_000.0, 10.0),
            ],
        );
        cat.upsert_rows(
            "lighter",
            vec![
                mk_row("lighter", "BTC", "BTC", 95_100.0, 20_000_000.0, 25.0),
                // >500 bps deviation -> filtered out
                mk_row("lighter", "BAD", "BAD", 120.0, 1_000_000.0, 10.0),
            ],
        );

        let ranked = cat.rank_common_symbols("hyperliquid", "lighter", "spread");
        assert_eq!(ranked.len(), 1);
        assert_eq!(ranked[0].base_symbol, "BTC");
        assert_eq!(ranked[0].max_leverage, Some(25));
        assert_eq!(ranked[0].volume_24h_usd, 20_000_000.0);
        assert!(ranked[0].spread_bps < 0.0);

        // Second call hits version cache cleanly.
        let cached = cat.rank_common_symbols("hyperliquid", "lighter", "spread");
        assert_eq!(cached.len(), 1);
        assert_eq!(cat.symbol_for_market_id("lighter", 1).as_deref(), Some("BTC"));
    }

    #[test]
    fn apply_quote_updates_preserves_static_specs_and_live_bbo() {
        let cat = MarketCatalog::new();
        cat.upsert_rows(
            "lighter",
            vec![mk_row("lighter", "BTC", "BTC", 95_000.0, 10_000_000.0, 25.0)],
        );
        cat.apply_bbo("lighter", "BTC", Some(94_998.0), Some(95_002.0));

        let updated = cat.apply_quote_updates(
            "lighter",
            vec![QuoteUpdate {
                symbol: "BTC".into(),
                mark_px: Some(96_000.0),
                index_px: Some(95_990.0),
                funding_rate_raw: Some(0.0002),
                funding_1h: Some(0.0002),
                funding_apr: Some(175.2),
                next_funding_time: None,
                volume_24h_usd: Some(25_000_000.0),
                open_interest_usd: Some(900_000.0),
                change_24h: Some(0.02),
            }],
        );
        assert_eq!(updated, 1);
        let row = cat.get_market("lighter", "BTC").expect("row");
        assert_eq!(row.tick_size, Some(0.1));
        assert_eq!(row.step_size, Some(0.01));
        assert_eq!(row.min_notional, Some(10.0));
        assert_eq!(row.market_id, Some(1));
        assert_eq!(row.bid_px, Some(94_998.0));
        assert_eq!(row.ask_px, Some(95_002.0));
        assert_eq!(row.mark_px, Some(96_000.0));
    }

    #[tokio::test]
    async fn refresh_quotes_respects_backoff_and_cooldown_when_not_forced() {
        let cat = MarketCatalog::new();
        {
            let mut st = cat.venue_state.lock().unwrap();
            let entry = st.entry("hyperliquid".to_string()).or_default();
            entry.backoff_until = Some(Instant::now() + Duration::from_secs(60));
            entry.last_error = Some("simulated backoff".to_string());
        }
        let res = cat.refresh_quotes(&["hyperliquid".into()], false).await;
        assert_eq!(res.len(), 1);
        assert!(!res[0].ok);
        assert_eq!(res[0].updated, 0);
        assert_eq!(res[0].error.as_deref(), Some("simulated backoff"));

        // Recent quote refresh within cooldown window also skips cleanly (ok: true, updated: 0).
        {
            let mut st = cat.venue_state.lock().unwrap();
            let entry = st.entry("hyperliquid".to_string()).or_default();
            entry.backoff_until = None;
            entry.last_error = None;
            entry.last_quote_refresh_at = Some(Instant::now());
        }
        let res2 = cat.refresh_quotes(&["hyperliquid".into()], false).await;
        assert_eq!(res2.len(), 1);
        assert!(res2[0].ok);
        assert_eq!(res2[0].updated, 0);

        // Concurrent claim_fallback_slot only grants once within cooldown window.
        assert!(cat.claim_fallback_slot());
        assert!(!cat.claim_fallback_slot());
    }
}
