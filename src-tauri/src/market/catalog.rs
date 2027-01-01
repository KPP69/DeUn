//! Bulk market catalog (phase 4): contract specs + live prices + funding rates
//! for all seven exchanges, standardized into [`MarketInfo`] and served to the
//! Data page's symbol search.
//!
//! Search is zero-network: static fields live in SQLite
//! `instruments` as [`Instrument`] and load into memory at startup, so
//! the first search after a restart reads local data only; live fields
//! ([`Quote`]) stay in memory and come from bulk refreshes, WS frames,
//! or the one-time 5s-staleness REST fallback for the top rows. The
//! catalog refreshes in the background (startup, every 6h, manual,
//! or a search/order miss) — never on the search path. A search
//! therefore makes zero requests; a failed exchange backs off 60s and
//! its last good rows stay in place.
//!
//! Design notes (all endpoints probed live 2026-11-25/26, no keys needed):
//! - Hyperliquid / Entropy: one `POST metaAndAssetCtxs` each (weight 20).
//!   Funding is the **hourly** rate; tick size is derived from price level
//!   and `szDecimals`; the bulk response carries NO bid/ask (its
//!   `impactPxs` is an execution-price proxy, never top-of-book) — the
//!   true BBO comes only from the per-hit `POST l2Book` fill (coin =
//!   native symbol, `io:NVDA` works for Entropy); a failed fill leaves
//!   bid/ask `None`, never a proxy number.
//! - Lighter / RH Lighter: `GET orderBookDetails` (all markets) +
//!   `GET funding-rates` (filter `exchange == "lighter"`). The funding rate
//!   is an **8h-equivalent quote** (settlement itself is hourly); divide by
//!   8 for the hourly rate. No bid/ask in bulk REST — the BBO is filled
//!   per search hit via `GET orderBookOrders?market_id=..&limit=2`.
//! - Arcus: `GET /v1/markets` alone covers specs, prices and funding.
//!   Funding is already the **hourly** rate. No bid/ask in bulk REST —
//!   the BBO is filled per search hit via `GET /v1/bbo/{market}`
//!   (e.g. `BTC-USD`).
//!   funding, and open interest; BBO from `depthBooksPerps` WS or REST fallback.
//! - Liquidity: Hyperliquid `dayNtlVlm` + `openInterest * markPx`,
//!   Lighter `daily_quote_token_volume` + `open_interest_usd` (direct),
//!   Arcus `volume24hNotional` + `openInterest * markPrice`,
//! - Search matches `base_symbol` exactly or by prefix, or the native
//!   `symbol` by substring (case insensitive) — e.g. "BT" finds BTC but a
//!   mid-string fragment of a base name alone does not.
//! - Funding APR is a simple multiple everywhere: `funding_1h * 24 * 365`.
//! - Refresh failures are logged to the console as warnings (never errors,
//!   so they don't light the red dot) and only when the message changes,
//!   so a persistently failing exchange doesn't spam the console. The last
//!   good data for that exchange stays in the cache.
//! - Concurrency: each exchange has its own async `Mutex`, so at most one
//!   refresh (bulk or live) per exchange runs at a time while different
//!   exchanges still refresh concurrently; per-market enrichment (BBO /
//!   OI fills) is capped at [`ENRICH_CONCURRENCY`] concurrent requests
//!   by a `Semaphore`, so a wide search cannot trigger 429s.
//! - Two halves: the static catalog ([`Instrument`]: specs, leverage,
//!   tick sizes) persists in SQLite and keeps the 30s bulk cache; the
//!   live half ([`Quote`]: mark, funding, BBO) is memory-only and
//!   arrives with each bulk refresh, from WS frames on the Data page,
//!   or from the one-time 5s-staleness REST fallback for a search's
//!   top 5 rows. A watched search re-reads memory every 2s — zero
//!   requests — and re-searches once when a background refresh
//!   completes (`CatalogUpdated`).
//! - `last_success_at` records the last cycle in which at least one
//!   exchange actually succeeded — attempt time is never recorded, so a
//!   fully failed cycle leaves the "缓存更新于" timestamp untouched.
//! - This module is Tauri-free, so it runs in the scratch test crate.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use crate::bus::EventBus;
use crate::core::market::{Instrument, MarketInfo, Quote, QuoteUpdate};
use crate::net::shared_http_client;

/// Cached rows are fresh for 30s: a search inside that window serves the
/// cache with no request; older rows are refetched on demand.
pub const CACHE_TTL: Duration = Duration::from_secs(30);
/// One exchange's bulk fetch may take at most this long: a slow venue
/// fails into backoff instead of holding a search hostage. Startup bulk
/// pull uses 10s timeout + 1 automatic retry for failed venues.
pub const REFRESH_TIMEOUT: Duration = Duration::from_secs(10);
/// After a failed refresh, automatic refreshes skip the exchange for
/// this long (manual refresh bypasses it). One failure never retries
/// on every keystroke.
pub const ERROR_BACKOFF: Duration = Duration::from_secs(60);
/// After a failed *quote* refresh, automatic quote refreshes skip the
/// exchange for this long (manual refresh bypasses it). Shorter than
/// the bulk 60s — quotes are the live path, and the Data page calls
/// every 5s.
pub const QUOTE_ERROR_BACKOFF: Duration = Duration::from_secs(30);
/// The WS-staleness fallback covers at most this many of a search's
/// top rows, once, in the background.
pub const FALLBACK_TOP_N: usize = 5;
/// Max concurrent per-market enrichment requests (BBO / OI fills): wide
/// searches fan out over many symbols, and the venues rate-limit (429)
/// above roughly a dozen parallel calls.
const ENRICH_CONCURRENCY: usize = 10;

/// Outcome of one exchange's refresh attempt, for the `refresh`
/// instrumentation line: skipped (fresh or backed off — not a
/// failure), stored (new rows), or failed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RefreshOutcome {
    Skipped,
    Stored,
    Failed,
}

/// Per-venue result of a batch quote refresh (PR-B1), for the
/// `refresh_quotes` command: whether the venue's quotes are fresh
/// after the call, how many rows moved, and the failure text when one
/// applies (backoff skips report the backoff, not a fetch error).
#[derive(Clone, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct QuoteVenueResult {
    pub exchange_id: String,
    pub ok: bool,
    pub rows: usize,
    pub error: Option<String>,
}

/// Cross-exchange common symbol ranking row (Auto-mode strategy selection).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct CommonSymbolRank {
    pub base_symbol: String,
    pub symbol_a: String,
    pub symbol_b: String,
    pub spread_bps: f64,
    pub max_leverage_a: Option<u32>,
    pub max_leverage_b: Option<u32>,
    pub max_leverage: Option<u32>,
    pub price_a: Option<f64>,
    pub price_b: Option<f64>,
    pub volume_24h_usd: Option<f64>,
}

type RankCacheKey = (String, String, u64);
type RankCacheMap = HashMap<RankCacheKey, (u64, Option<Instant>, Arc<Vec<CommonSymbolRank>>)>;


/// Per-key error-backoff tracker shared by catalog & quote refresh paths.
#[derive(Default)]
struct BackoffMap {
    inner: Mutex<HashMap<String, Instant>>,
}

impl BackoffMap {
    fn is_active(&self, key: &str, ttl: Duration) -> bool {
        crate::core::util::lock_recover(&self.inner)
            .get(key)
            .map(|t| t.elapsed() < ttl)
            .unwrap_or(false)
    }

    fn record_failure(&self, key: &str) {
        crate::core::util::lock_recover(&self.inner).insert(key.to_string(), Instant::now());
    }

    fn clear_key(&self, key: &str) {
        crate::core::util::lock_recover(&self.inner).remove(key);
    }

    fn clear_all(&self) {
        crate::core::util::lock_recover(&self.inner).clear();
    }
}

pub struct MarketCatalog {
    bus: EventBus,
    /// SQLite handle for the `instruments` table. `None` in tests and
    /// in any catalog built without a database (memory-only, no
    /// persistence); `Some` in the app via [`MarketCatalog::with_db`].
    db: Option<Arc<crate::data_engine::DataEngine>>,
    /// 2-level index `exchange_id -> symbol -> MarketInfo` for O(1) per-exchange
    /// checks and zero-allocation lookups without scanning the entire catalog.
    data: RwLock<HashMap<String, HashMap<String, MarketInfo>>>,
    /// O(1) reverse index `exchange_id -> market_id -> symbol` kept in sync
    /// whenever catalog instruments are loaded or replaced.
    market_id_index: RwLock<HashMap<String, HashMap<u64, String>>>,
    /// Timestamps of on-demand REST BBO enrichments (`(exchange_id, symbol) -> Instant`)
    /// so `rank_common_symbols` expires stale enriched BBO after 60s.
    enriched_at: RwLock<HashMap<(String, String), Instant>>,
    last_errors: Mutex<HashMap<String, String>>,
    /// When each exchange last failed a refresh (unix `Instant`):
    /// automatic refreshes skip it inside [`ERROR_BACKOFF`].
    error_at: BackoffMap,
    /// When each exchange last failed a *quote* refresh (unix
    /// `Instant`): automatic quote refreshes skip it inside
    /// [`QUOTE_ERROR_BACKOFF`]. Separate from `error_at` — a quote
    /// failure must not surface as a catalog error.
    quote_error_at: BackoffMap,
    /// Latest quote-refresh failure text per exchange (deduped log).
    last_quote_errors: Mutex<HashMap<String, String>>,
    /// Last time the 5s-staleness fallback was claimed, to keep the
    /// 2s search tick from spawning one fallback task per tick.
    last_fallback: Mutex<Option<Instant>>,
    /// When each exchange's rows were last fetched successfully.
    fetched_at: Mutex<HashMap<String, Instant>>,
    /// Last time any exchange actually succeeded in a refresh cycle
    /// (unix ms) — the "缓存更新于" timestamp. Attempt time is never
    /// recorded: a cycle where every exchange failed leaves this
    /// untouched.
    last_success_at: Mutex<Option<i64>>,
    /// One async mutex per exchange: at most one refresh (bulk or live)
    /// per exchange runs at a time, while different exchanges still run
    /// concurrently. The registry lock itself is held only to get or
    /// insert the entry, never across an await.
    refresh_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Caps concurrent per-market enrichment requests (BBO / OI fills).
    enrich_sem: tokio::sync::Semaphore,
    /// P3/P1: monotonic version bumped on every `self.data` mutation so
    /// `rank_common_symbols` cache stays bit-for-bit fresh.
    version: std::sync::atomic::AtomicU64,
    /// P3: O(1) version-keyed cache for `rank_common_symbols_with_max_diff`.
    rank_cache: Mutex<RankCacheMap>,
    /// Per-exchange monotonic persistence generation so out-of-order `spawn_blocking`
    /// SQLite writes can never overwrite a newer catalog snapshot with a stale one.
    persist_gen: Arc<Mutex<HashMap<String, u64>>>,
    /// Serializes `spawn_blocking` SQLite `replace_instruments` calls so the
    /// `persist_gen` check and SQLite write execute atomically without TOCTOU races.
    persist_write_lock: Arc<Mutex<()>>,
}

impl MarketCatalog {
    pub fn new(bus: EventBus) -> Self {
        Self {
            bus,
            db: None,
            data: RwLock::new(HashMap::new()),
            market_id_index: RwLock::new(HashMap::new()),
            enriched_at: RwLock::new(HashMap::new()),
            last_errors: Mutex::new(HashMap::new()),
            error_at: BackoffMap::default(),
            quote_error_at: BackoffMap::default(),
            last_quote_errors: Mutex::new(HashMap::new()),
            last_fallback: Mutex::new(None),
            fetched_at: Mutex::new(HashMap::new()),
            last_success_at: Mutex::new(None),
            refresh_locks: Mutex::new(HashMap::new()),
            enrich_sem: tokio::sync::Semaphore::new(ENRICH_CONCURRENCY),
            version: std::sync::atomic::AtomicU64::new(1),
            rank_cache: Mutex::new(HashMap::new()),
            persist_gen: Arc::new(Mutex::new(HashMap::new())),
            persist_write_lock: Arc::new(Mutex::new(())),
        }
    }

    /// Monotonic catalog version (bumps on every catalog / quote / BBO update).
    pub fn catalog_version(&self) -> u64 {
        self.version.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The app's catalog: like [`MarketCatalog::new`] but with the
    /// `instruments` table attached, so a cold start loads the last
    /// stored catalog with no network. A load failure is logged and
    /// the catalog starts empty (a background refresh refills it).
    pub fn with_db(bus: EventBus, db: Arc<crate::data_engine::DataEngine>) -> Self {
        let catalog = Self {
            db: Some(db.clone()),
            ..Self::new(bus)
        };
        match db.load_instruments() {
            Ok(instruments) => {
                let mut data = crate::core::util::write_recover(&catalog.data);
                let mut id_idx = crate::core::util::write_recover(&catalog.market_id_index);
                for ins in &instruments {
                    let row = MarketInfo::assemble(ins, &Quote::default());
                    if let Some(mid) = row.market_id {
                        id_idx
                            .entry(row.exchange_id.clone())
                            .or_default()
                            .insert(mid, row.symbol.clone());
                    }
                    data.entry(row.exchange_id.clone())
                        .or_default()
                        .insert(row.symbol.clone(), row);
                }
                tracing::info!(
                    "catalog loaded {} instruments from sqlite, network=0",
                    instruments.len()
                );
            }
            Err(e) => tracing::warn!("catalog sqlite load failed: {e}"),
        }
        catalog
    }

    /// The per-exchange refresh lock (created on first use). Two tasks
    /// refreshing the same exchange serialize on it; different exchanges
    /// use different locks and proceed concurrently.
    fn refresh_lock(&self, exchange_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut registry = self.refresh_locks.lock().unwrap_or_else(|e| e.into_inner());
        registry
            .entry(exchange_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// True when the exchange's cached rows are still inside the TTL.
    fn is_fresh(&self, exchange_id: &str) -> bool {
        self.fetched_at
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(exchange_id)
            .map(|t| t.elapsed() < CACHE_TTL)
            .unwrap_or(false)
    }

    /// True when the exchange has cached catalog rows. The order path
    /// uses this to detect a cold start: a user who never visited the
    /// Data page has an empty catalog, and ordering must not fail with
    /// "不在标的目录中" before even trying to load it.
    pub fn has_rows_for(&self, exchange_id: &str) -> bool {
        let data = self.data.read().unwrap_or_else(|e| e.into_inner());
        data.get(exchange_id).is_some_and(|m| !m.is_empty())
    }

    /// Return the subset of `exchanges` that currently have 0 cached instruments in `self.data`.
    pub fn empty_exchanges(&self, exchanges: &[&str]) -> Vec<String> {
        let data = self.data.read().unwrap_or_else(|e| e.into_inner());
        exchanges
            .iter()
            .filter(|&&ex| !data.get(ex).is_some_and(|m| !m.is_empty()))
            .map(|&ex| ex.to_string())
            .collect()
    }

    /// Clear both catalog (`ERROR_BACKOFF`) and quote (`QUOTE_ERROR_BACKOFF`) error backoffs.
    pub fn clear_error_backoffs(&self) {
        self.error_at.clear_all();
        self.quote_error_at.clear_all();
    }

    /// The latest refresh failure for one exchange, if its most recent
    /// attempt failed (a success clears it). Lets callers — and tests —
    /// tell "a load was attempted but failed" apart from "never tried".
    pub fn last_refresh_error(&self, exchange_id: &str) -> Option<String> {
        self.last_errors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(exchange_id)
            .cloned()
    }

    /// Load this one exchange's catalog when it has no cached rows yet
    /// (cold start). Other exchanges are never touched. Returns true
    /// when rows are available afterwards — already loaded, or the fetch
    /// just succeeded. False means the fetch failed; the caller then
    /// reports the symbol as missing, with the failure already logged
    /// to the console by the refresh itself.
    pub async fn ensure_exchange_loaded(&self, exchange_id: &str) -> bool {
        if self.has_rows_for(exchange_id) {
            return true;
        }
        self.refresh_exchanges(&[exchange_id.to_string()], false)
            .await;
        self.has_rows_for(exchange_id)
    }

    /// Log a refresh failure as a console warning, but only when the
    /// message changed since the last failure for this `key` — a
    /// persistently failing exchange must not spam the console on every
    /// search. `key` is usually the exchange id (or a sub-endpoint key).
    fn log_dedup_error(&self, map: &Mutex<HashMap<String, String>>, key: &str, message: String) {
        let mut last = map.lock().unwrap_or_else(|e| e.into_inner());
        if last.get(key).map(String::as_str) != Some(message.as_str()) {
            last.insert(key.to_string(), message.clone());
            self.bus.log("warn", "行情", message);
        }
    }

    fn log_refresh_error(&self, key: &str, message: String) {
        self.log_dedup_error(&self.last_errors, key, message);
    }

    fn log_refresh_ok(&self, exchange_id: &str) {
        self.last_errors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(exchange_id);
    }

    /// Replace one exchange's rows in memory, persist their static
    /// halves to SQLite, and log the symbol diff. Quotes are never
    /// persisted. A first load logs the whole list (capped at 10
    /// symbols per side); later cycles log only what changed.
    pub fn store(&self, exchange_id: &str, rows: Vec<MarketInfo>) {
        let old: std::collections::HashSet<String> = {
            let data = self.data.read().unwrap_or_else(|e| e.into_inner());
            data.get(exchange_id)
                .map(|m| m.keys().cloned().collect())
                .unwrap_or_default()
        };
        let new: std::collections::HashSet<String> =
            rows.iter().map(|r| r.symbol.clone()).collect();
        let mut added: Vec<&str> = new.difference(&old).map(|s| s.as_str()).collect();
        let mut removed: Vec<&str> = old.difference(&new).map(|s| s.as_str()).collect();
        added.sort_unstable();
        removed.sort_unstable();
        let instruments: Vec<Instrument> = rows.iter().map(|r| r.split().0).collect();
        if let Some(db) = self.db.clone() {
            let gen_id = {
                let mut gens = crate::core::util::lock_recover(&self.persist_gen);
                let next = gens.get(exchange_id).copied().unwrap_or(0).saturating_add(1);
                gens.insert(exchange_id.to_string(), next);
                next
            };
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let ex_owned = exchange_id.to_string();
                let persist_gen = Arc::clone(&self.persist_gen);
                let persist_write_lock = Arc::clone(&self.persist_write_lock);
                handle.spawn_blocking(move || {
                    let _write_guard = crate::core::util::lock_recover(&persist_write_lock);
                    let latest = crate::core::util::lock_recover(&persist_gen)
                        .get(&ex_owned)
                        .copied()
                        .unwrap_or(0);
                    if gen_id < latest {
                        return;
                    }
                    if let Err(e) = db.replace_instruments(&ex_owned, &instruments) {
                        tracing::warn!("catalog sqlite persist failed ({ex_owned}): {e}");
                    }
                });
            } else {
                let _write_guard = crate::core::util::lock_recover(&self.persist_write_lock);
                let latest = crate::core::util::lock_recover(&self.persist_gen)
                    .get(exchange_id)
                    .copied()
                    .unwrap_or(0);
                if gen_id >= latest {
                    if let Err(e) = db.replace_instruments(exchange_id, &instruments) {
                        tracing::warn!("catalog sqlite persist failed ({exchange_id}): {e}");
                    }
                }
            }
        }
        {
            let mut data = crate::core::util::write_recover(&self.data);
            let mut id_idx = crate::core::util::write_recover(&self.market_id_index);
            let prev_bucket = data.remove(exchange_id).unwrap_or_default();
            let mut next_bucket = HashMap::with_capacity(rows.len());
            let mut next_ids = HashMap::with_capacity(rows.len());
            let mut fresh_bbo_syms: Vec<String> = Vec::new();
            for mut row in rows {
                let has_fresh_bulk_bbo = matches!(
                    (row.bid_px, row.ask_px),
                    (Some(b), Some(a)) if b.is_finite() && a.is_finite() && b > 0.0 && a > 0.0 && b < a
                );
                if has_fresh_bulk_bbo {
                    fresh_bbo_syms.push(row.symbol.clone());
                } else if row.bid_px.is_some() || row.ask_px.is_some() {
                    // Drop crossed, invalid, or one-sided incoming BBO so we never pair a
                    // fresh side with a stale opposite side from the previous snapshot.
                    row.bid_px = None;
                    row.ask_px = None;
                }
                if let Some(prev) = prev_bucket.get(&row.symbol) {
                    // Preserve fresher live Quote fields when a periodic 6h catalog
                    // refresh returns None for dynamic pricing/funding columns.
                    let has_incoming_price = row.mark_px.is_some()
                        || has_fresh_bulk_bbo
                        || row.mid_px.is_some()
                        || row.index_px.is_some();
                    let has_incoming_funding = row.funding_rate_raw.is_some()
                        || row.funding_1h.is_some()
                        || row.funding_apr.is_some()
                        || row.next_funding_rate.is_some()
                        || row.next_funding_time.is_some();

                    if row.mark_px.is_none() {
                        row.mark_px = prev.mark_px;
                    }
                    if row.bid_px.is_none() {
                        row.bid_px = prev.bid_px;
                    }
                    if row.ask_px.is_none() {
                        row.ask_px = prev.ask_px;
                    }
                    if let (Some(b), Some(a)) = (row.bid_px, row.ask_px) {
                        if !(b.is_finite() && a.is_finite() && b > 0.0 && a > 0.0 && b < a) {
                            row.bid_px = None;
                            row.ask_px = None;
                        }
                    }
                    if row.mid_px.is_none() {
                        row.mid_px = prev.mid_px;
                    }
                    if row.index_px.is_none() {
                        row.index_px = prev.index_px;
                    }
                    if row.funding_rate_raw.is_none() {
                        row.funding_rate_raw = prev.funding_rate_raw;
                    }
                    if row.funding_1h.is_none() {
                        row.funding_1h = prev.funding_1h;
                    }
                    if row.funding_apr.is_none() {
                        row.funding_apr = prev.funding_apr;
                    }
                    if row.next_funding_rate.is_none() {
                        row.next_funding_rate = prev.next_funding_rate;
                    }
                    if row.next_funding_time.is_none() {
                        row.next_funding_time = prev.next_funding_time;
                    }
                    if row.open_interest_usd.is_none() {
                        row.open_interest_usd = prev.open_interest_usd;
                    }
                    if row.volume_24h_usd.is_none() {
                        row.volume_24h_usd = prev.volume_24h_usd;
                    }
                    if row.change_24h.is_none() {
                        row.change_24h = prev.change_24h;
                    }
                    if !has_incoming_price && !has_incoming_funding {
                        row.quote_at = prev.quote_at;
                    }
                }
                if let Some(mid) = row.market_id {
                    next_ids.insert(mid, row.symbol.clone());
                }
                next_bucket.insert(row.symbol.clone(), row);
            }
            if !next_bucket.is_empty() {
                data.insert(exchange_id.to_string(), next_bucket);
            }
            if next_ids.is_empty() {
                id_idx.remove(exchange_id);
            } else {
                id_idx.insert(exchange_id.to_string(), next_ids);
            }
            drop(id_idx);
            drop(data);
            if !removed.is_empty() || !fresh_bbo_syms.is_empty() {
                let mut ts_map = self.enriched_at.write().unwrap_or_else(|e| e.into_inner());
                let now_inst = Instant::now();
                for sym in &removed {
                    ts_map.remove(&(exchange_id.to_string(), (*sym).to_string()));
                }
                for sym in fresh_bbo_syms {
                    ts_map.insert((exchange_id.to_string(), sym), now_inst);
                }
            }
            self.version
                .fetch_add(1, std::sync::atomic::Ordering::Release);
        }
        if !added.is_empty() || !removed.is_empty() {
            tracing::info!(
                "catalog venue={exchange_id} added=[{}] removed=[{}]",
                Self::diff_list(&added),
                Self::diff_list(&removed),
            );
        }
    }

    /// A diff side for the log: up to 10 symbols, then `…+N more`.
    fn diff_list(items: &[&str]) -> String {
        let shown: Vec<&str> = items.iter().take(10).copied().collect();
        let mut out = shown.join(", ");
        if items.len() > 10 {
            if !out.is_empty() {
                out.push_str(", ");
            }
            out.push_str(&format!("…+{} more", items.len() - 10));
        }
        out
    }

    /// Per-venue catalog status for the System page and the refresh
    /// button: row count and the newest row's `updated_at` (the
    /// "目录更新于" time — a failed cycle leaves it untouched).
    pub fn venue_status(&self, exchange_id: &str) -> (usize, Option<i64>) {
        let data = self.data.read().unwrap_or_else(|e| e.into_inner());
        let Some(bucket) = data.get(exchange_id) else {
            return (0, None);
        };
        let mut updated_at = None;
        for row in bucket.values() {
            updated_at = Some(updated_at.unwrap_or(0).max(row.updated_at));
        }
        (bucket.len(), updated_at)
    }

    fn mark_fetched(&self, exchange_id: &str) {
        self.fetched_at
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(exchange_id.to_string(), Instant::now());
    }

    /// Store freshly fetched rows and mark the exchange fetched (success
    /// time only — a failed fetch never refreshes the TTL). Returns true
    /// on success.
    fn apply(&self, exchange_id: &str, result: Result<Vec<MarketInfo>, String>) -> bool {
        match result {
            Ok(rows) => {
                if rows.is_empty() {
                    let (existing_rows, _) = self.venue_status(exchange_id);
                    if existing_rows > 0 {
                        self.error_at.record_failure(exchange_id);
                        tracing::warn!(
                            "[REST] {} 全量行情刷新返回空列表，保留现有 {existing_rows} 个交易对",
                            crate::core::util::exchange_label(exchange_id)
                        );
                        return false;
                    }
                }
                self.log_refresh_ok(exchange_id);
                self.error_at.clear_key(exchange_id);
                self.store(exchange_id, rows);
                self.mark_fetched(exchange_id);
                true
            }
            Err(e) => {
                self.error_at.record_failure(exchange_id);
                self.log_refresh_error(exchange_id, format!("[REST] {} 全量行情刷新失败：{e}", crate::core::util::exchange_label(exchange_id)));
                false
            }
        }
    }

    /// True when the exchange failed a refresh inside [`ERROR_BACKOFF`]:
    /// automatic refreshes skip it (manual refresh bypasses this).
    fn in_backoff(&self, exchange_id: &str) -> bool {
        self.error_at.is_active(exchange_id, ERROR_BACKOFF)
    }

    /// Pure refresh gate (no network): fresh (inside [`CACHE_TTL`])
    /// or backed off (failed inside [`ERROR_BACKOFF`]) means skip;
    /// `force` (manual refresh) overrides both. Unit-tested without
    /// network.
    fn should_refresh(&self, exchange_id: &str, force: bool) -> bool {
        if force {
            return true;
        }
        if self.is_fresh(exchange_id) {
            return false;
        }
        if self.in_backoff(exchange_id) {
            return false;
        }
        true
    }

    /// Fetch one exchange's bulk rows under that exchange's refresh lock,
    /// so two concurrent refreshes of the same exchange serialize while
    /// different exchanges still run concurrently. Freshness is re-checked
    /// under the lock: a concurrent refresh may have just finished while
    /// this task was waiting. The whole per-exchange fetch runs under a
    /// [`REFRESH_TIMEOUT`] timeout, so one slow venue can never hold a
    /// search hostage; a timeout is recorded as a failure (60s backoff).
    async fn refresh_one(&self, exchange_id: &str, force: bool) -> RefreshOutcome {
        let lock = self.refresh_lock(exchange_id);
        let _guard = lock.lock().await;
        if !self.should_refresh(exchange_id, force) {
            return RefreshOutcome::Skipped;
        }
        let started = Instant::now();
        let fetched = async {
            let Some(v) = crate::venues::all().iter().find(|v| v.id() == exchange_id) else {
                return false;
            };
            let http = shared_http_client();
            self.apply(exchange_id, v.catalog(&http).await)
        };
        let ok = match tokio::time::timeout(REFRESH_TIMEOUT, fetched).await {
            Ok(ok) => ok,
            Err(_) => self.apply(
                exchange_id,
                Err(format!("刷新超时（{}s）", REFRESH_TIMEOUT.as_secs())),
            ),
        };
        let rows = if ok {
            self.venue_status(exchange_id).0
        } else {
            0
        };
        tracing::info!(
            "catalog venue={exchange_id} took={}ms ok={ok} rows={rows}",
            started.elapsed().as_millis()
        );
        if ok {
            RefreshOutcome::Stored
        } else {
            RefreshOutcome::Failed
        }
    }

    /// Fetch (concurrently) the requested exchanges whose cache is stale
    /// (older than [`CACHE_TTL`]) — or all of them when `force` is set
    /// (manual refresh). Each exchange refreshes under its own lock, so
    /// concurrent callers cannot run two fetches for the same exchange.
    /// A single exchange failing leaves its last good rows in place and
    /// logs a warning. Unknown ids are ignored. `last_success_at` moves
    /// only when at least one exchange actually succeeded — and the
    /// page is told to re-search once via `CatalogUpdated`.
    pub async fn refresh_exchanges(&self, exchange_ids: &[String], force: bool) {
        use futures_util::future::join_all;
        let started = Instant::now();
        let wanted: Vec<&str> = crate::venues::all()
            .iter()
            .map(|v| v.id())
            .filter(|id| exchange_ids.iter().any(|x| x == id))
            .collect();
        let todo: Vec<&str> = wanted
            .into_iter()
            .filter(|id| force || !self.is_fresh(id))
            .collect();
        if todo.is_empty() {
            return;
        }
        let outcomes = join_all(todo.iter().map(|id| self.refresh_one(id, force))).await;
        let stored = outcomes
            .iter()
            .filter(|o| **o == RefreshOutcome::Stored)
            .count();
        let failed = outcomes
            .iter()
            .filter(|o| **o == RefreshOutcome::Failed)
            .count();
        tracing::info!(
            "refresh venues={} took={}ms ok={stored} fail={failed}",
            todo.len(),
            started.elapsed().as_millis()
        );
        if stored > 0 {
            let mut last = self
                .last_success_at
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *last = Some(crate::core::util::now_ms());
            self.bus.publish(crate::bus::AppEvent::CatalogUpdated);
        }
    }

    /// Merge one venue's batch quote updates into the in-memory rows
    /// (PR-B1). Memory-only — SQLite `instruments` are untouched, and
    /// `updated_at` (the "目录更新于" time) is untouched too. Only the
    /// quote fields move; definition fields and bid/ask/mid are left
    /// alone. A `None` field in an update leaves the stored value in
    /// place (never cleared). Rows missing from the update keep their
    /// old `quote_at` — they age out and the frontend shows
    /// 无实时数据. `quote_at` is set to `now_ms` when at least one quote
    /// field is present, while `self.version` and the returned changed-row
    /// count only bump when at least one quote field value actually changed.
    pub(crate) fn apply_quotes(
        &self,
        exchange_id: &str,
        updates: Vec<QuoteUpdate>,
        now_ms: i64,
    ) -> usize {
        let mut data = self.data.write().unwrap_or_else(|e| e.into_inner());
        let Some(bucket) = data.get_mut(exchange_id) else {
            return 0;
        };
        let mut updated = 0;
        for u in updates {
            let Some(row) = bucket.get_mut(&u.symbol) else {
                continue;
            };
            let mut core_moved = false;
            let mut stats_moved = false;
            let mut changed = false;
            fn apply_f64(dst: &mut Option<f64>, val: Option<f64>, changed: &mut bool, moved: &mut bool) {
                if let Some(v) = val.filter(|v| v.is_finite()) {
                    if *dst != Some(v) {
                        *dst = Some(v);
                        *changed = true;
                    }
                    *moved = true;
                }
            }
            apply_f64(&mut row.mark_px, u.mark_px, &mut changed, &mut core_moved);
            apply_f64(&mut row.index_px, u.index_px, &mut changed, &mut core_moved);
            let next_funding_finite = u.next_funding_rate.filter(|v| v.is_finite());
            if let Some(v) = u.funding_rate_raw.filter(|v| v.is_finite()) {
                if row.funding_rate_raw != Some(v) {
                    row.funding_rate_raw = Some(v);
                    changed = true;
                }
                if row.next_funding_rate != next_funding_finite {
                    row.next_funding_rate = next_funding_finite;
                    changed = true;
                }
                core_moved = true;
            } else {
                apply_f64(&mut row.next_funding_rate, next_funding_finite, &mut changed, &mut core_moved);
            }
            apply_f64(&mut row.funding_1h, u.funding_1h, &mut changed, &mut core_moved);
            apply_f64(&mut row.funding_apr, u.funding_apr, &mut changed, &mut core_moved);
            if let Some(v) = u.next_funding_time {
                if row.next_funding_time != Some(v) {
                    row.next_funding_time = Some(v);
                    changed = true;
                }
                core_moved = true;
            }
            apply_f64(&mut row.volume_24h_usd, u.volume_24h_usd, &mut changed, &mut stats_moved);
            apply_f64(&mut row.open_interest_usd, u.open_interest_usd, &mut changed, &mut stats_moved);
            apply_f64(&mut row.change_24h, u.change_24h, &mut changed, &mut stats_moved);
            if core_moved {
                row.quote_at = Some(now_ms);
            }
            let _ = stats_moved;
            if changed {
                updated += 1;
            }
        }
        if updated > 0 {
            self.version
                .fetch_add(1, std::sync::atomic::Ordering::Release);
        }
        updated
    }

    /// Returns `true` when the exchange has a recorded refresh error or no
    /// row with a `quote_at` timestamp within `max_age_ms` of now.
    pub fn is_exchange_stale(&self, exchange_id: &str, max_age_ms: i64) -> bool {
        if self.last_refresh_error(exchange_id).is_some() {
            return true;
        }
        let now = crate::core::util::now_ms();
        let data = crate::core::util::read_recover(&self.data);
        let Some(bucket) = data.get(exchange_id) else {
            return true;
        };
        if bucket.is_empty() {
            return true;
        }
        const MAX_FUTURE_CLOCK_SKEW_MS: i64 = 60_000;
        match bucket.values().filter_map(|r| r.quote_at).max() {
            Some(ts) => ts.saturating_sub(now) > MAX_FUTURE_CLOCK_SKEW_MS || now.saturating_sub(ts) > max_age_ms,
            None => true,
        }
    }

    /// True when the exchange failed a quote refresh inside
    /// [`QUOTE_ERROR_BACKOFF`]: automatic quote refreshes skip it
    /// (manual refresh bypasses this).
    fn quote_in_backoff(&self, exchange_id: &str) -> bool {
        self.quote_error_at.is_active(exchange_id, QUOTE_ERROR_BACKOFF)
    }

    /// Log a quote-refresh failure as a console warning, but only when
    /// the message changed since the last failure for this exchange —
    /// a persistently failing exchange must not spam the console on
    /// every 5s tick. Separate from the bulk `last_errors`: a quote
    /// failure must not surface as a catalog error.
    fn log_quote_error(&self, exchange_id: &str, message: String) {
        self.log_dedup_error(&self.last_quote_errors, exchange_id, message);
    }

    fn log_quote_ok(&self, exchange_id: &str) {
        self.last_quote_errors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(exchange_id);
        self.quote_error_at.clear_key(exchange_id);
    }

    /// Record a quote-refresh failure: arm the 30s backoff and log one
    /// deduped warning line.
    fn record_quote_failure(&self, exchange_id: &str, e: String) -> QuoteVenueResult {
        self.quote_error_at.record_failure(exchange_id);
        self.log_quote_error(exchange_id, format!("[REST] {} 报价刷新失败：{e}", crate::core::util::exchange_label(exchange_id)));
        QuoteVenueResult {
            exchange_id: exchange_id.to_string(),
            ok: false,
            rows: 0,
            error: Some(e),
        }
    }

    /// One exchange's batch quote refresh (PR-B1): under the exchange's
    /// refresh lock (so a quote refresh serializes with a bulk refresh
    /// of the same venue), with a [`REFRESH_TIMEOUT`] timeout. No log
    /// line on success; a failure logs one deduped warning line and
    /// arms the 30s backoff.
    async fn refresh_quotes_one(&self, exchange_id: &str, force: bool) -> QuoteVenueResult {
        let lock = self.refresh_lock(exchange_id);
        let _guard = lock.lock().await;
        if !force && self.quote_in_backoff(exchange_id) {
            return QuoteVenueResult {
                exchange_id: exchange_id.to_string(),
                ok: false,
                rows: 0,
                error: Some("退避中：上次报价刷新失败未满 30 秒".to_string()),
            };
        }
        let Some(v) = crate::venues::all().iter().find(|v| v.id() == exchange_id) else {
            return QuoteVenueResult {
                exchange_id: exchange_id.to_string(),
                ok: false,
                rows: 0,
                error: Some("未知交易所".to_string()),
            };
        };
        let now = crate::core::util::now_ms();
        let http = shared_http_client();
        match tokio::time::timeout(REFRESH_TIMEOUT, v.fetch_quotes(&http)).await {
            Ok(Ok(updates)) => {
                if updates.is_empty() && self.venue_status(exchange_id).0 > 0 {
                    return self.record_quote_failure(
                        exchange_id,
                        "报价刷新返回空列表".to_string(),
                    );
                }
                self.log_quote_ok(exchange_id);
                let rows = self.apply_quotes(exchange_id, updates, now);
                QuoteVenueResult {
                    exchange_id: exchange_id.to_string(),
                    ok: true,
                    rows,
                    error: None,
                }
            }
            Ok(Err(e)) => self.record_quote_failure(exchange_id, e),
            Err(_) => self.record_quote_failure(
                exchange_id,
                format!("报价刷新超时（{}s）", REFRESH_TIMEOUT.as_secs()),
            ),
        }
    }

    /// Batch quote refresh for the requested exchanges (PR-B1): one
    /// batch endpoint per venue, fetched concurrently under each
    /// venue's own lock, merged memory-only (SQLite untouched,
    /// `updated_at` untouched). A venue failing leaves its rows in
    /// place (their `quote_at` ages out and the frontend shows
    /// 无实时数据）. Unknown ids are ignored. When at least one row
    /// moved, the page is told to re-search once via `CatalogUpdated`.
    pub async fn refresh_quotes(
        &self,
        exchange_ids: &[String],
        force: bool,
    ) -> Vec<QuoteVenueResult> {
        use futures_util::future::join_all;
        let wanted: Vec<&str> = crate::venues::all()
            .iter()
            .map(|v| v.id())
            .filter(|id| exchange_ids.iter().any(|x| x == id))
            .collect();
        if wanted.is_empty() {
            return Vec::new();
        }
        let results = join_all(wanted.iter().map(|id| self.refresh_quotes_one(id, force))).await;
        let moved: usize = results.iter().map(|r| r.rows).sum();
        if moved > 0 {
            self.bus.publish(crate::bus::AppEvent::CatalogUpdated);
        }
        results
    }

    /// Timestamp (unix ms) of the last refresh cycle in which at least one
    /// exchange actually succeeded, if any. Attempt time is never recorded.
    pub fn last_success_at(&self) -> Option<i64> {
        *self
            .last_success_at
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Search cached rows, restricted to the given exchanges:
    /// `base_symbol` matches exactly or by prefix, or the native `symbol`
    /// matches by substring (case insensitive). An empty query returns
    /// nothing — the Data page never dumps the whole market over IPC.
    pub fn search(&self, query: &str, exchange_ids: &[String]) -> Vec<MarketInfo> {
        let q = query.trim().to_lowercase();
        if q.is_empty() || exchange_ids.is_empty() {
            return Vec::new();
        }
        let data = self.data.read().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        for ex in exchange_ids {
            let Some(bucket) = data.get(ex.as_str()) else {
                continue;
            };
            for row in bucket.values() {
                let base = row.base_symbol.to_lowercase();
                if base == q || base.starts_with(&q) || row.symbol.to_lowercase().contains(&q) {
                    out.push(row.clone());
                }
            }
        }
        out.sort_by(|a, b| {
            a.exchange_id
                .cmp(&b.exchange_id)
                .then_with(|| a.symbol.cmp(&b.symbol))
        });
        out
    }

    /// Return all cached rows for a single exchange, sorted deterministically
    /// by native `symbol`. Unlike [`Self::search`], this does not require a
    /// non-empty query string and is intended for backend strategy scanners
    /// while preserving `search("", ...)` returning `Vec::new()` for the Data page.
    pub fn list_exchange(&self, exchange_id: &str) -> Vec<MarketInfo> {
        let data = self.data.read().unwrap_or_else(|e| e.into_inner());
        let Some(bucket) = data.get(exchange_id) else {
            return Vec::new();
        };
        let mut out: Vec<MarketInfo> = bucket.values().cloned().collect();
        out.sort_by(|a, b| a.symbol.cmp(&b.symbol));
        out
    }

    /// Deduplicate one exchange's rows directly under the read lock by uppercase
    /// `base_symbol`, keeping the entry with the highest `volume_24h_usd`.
    /// O(N) zero-map-allocation lookup of the highest-volume instrument matching `base_symbol`
    /// on `exchange_id` (used by single-symbol rotation Holding/Closing evaluation).
    pub fn best_instrument_for_base(
        &self,
        exchange_id: &str,
        base_symbol: &str,
    ) -> Option<MarketInfo> {
        let data = self.data.read().unwrap_or_else(|e| e.into_inner());
        let bucket = data.get(exchange_id)?;
        let mut best: Option<&MarketInfo> = None;
        for inst in bucket.values() {
            if !inst.base_symbol.eq_ignore_ascii_case(base_symbol) {
                continue;
            }
            let replace = match best {
                None => true,
                Some(existing) => {
                    inst.volume_24h_usd.unwrap_or(-1.0) > existing.volume_24h_usd.unwrap_or(-1.0)
                }
            };
            if replace {
                best = Some(inst);
            }
        }
        best.cloned()
    }

    pub fn dedup_exchange_by_highest_volume(&self, exchange_id: &str) -> HashMap<String, MarketInfo> {
        let data = self.data.read().unwrap_or_else(|e| e.into_inner());
        let Some(bucket) = data.get(exchange_id) else {
            return HashMap::new();
        };
        let mut map: HashMap<String, MarketInfo> = HashMap::with_capacity(bucket.len());
        for inst in bucket.values() {
            let key = inst.base_symbol.to_uppercase();
            let replace = match map.get(&key) {
                None => true,
                Some(existing) => {
                    inst.volume_24h_usd.unwrap_or(-1.0) > existing.volume_24h_usd.unwrap_or(-1.0)
                }
            };
            if replace {
                map.insert(key, inst.clone());
            }
        }
        map
    }

    /// Fill the per-symbol gaps the bulk endpoints cannot provide, for
    /// exactly the rows a search returned (never for the whole market):
    /// true BBO for Hyperliquid/Entropy (`l2Book`), Lighter/RH
    /// (`orderBookOrders`) and Arcus (`/v1/bbo/{market}`). The fills run
    /// concurrently with bounded simultaneous requests, so a wide search
    /// cannot trigger 429s. A failed fill leaves the row as it was (bulk
    /// values stay; a missing BBO stays `None`, never a proxy) and logs
    /// one deduped warning per exchange.
    pub async fn enrich_rows(&self, rows: Vec<MarketInfo>) -> Vec<MarketInfo> {
        use futures_util::future::join_all;
        let futs: Vec<_> = rows
            .into_iter()
            .map(|row| async move {
                // One permit per row task, held for the whole fill: at most
                // ENRICH_CONCURRENCY per-market requests run at once.
                let _permit = self
                    .enrich_sem
                    .acquire()
                    .await
                    .expect("enrich semaphore is never closed");
                let mut row = row;
                if let Some(v) = crate::venues::all()
                    .iter()
                    .find(|v| v.id() == row.exchange_id.as_str())
                {
                    let http = shared_http_client();
                    if let Err(e) = v.enrich(&http, &mut row).await {
                        self.log_refresh_error(
                            &format!("bbo-{}", row.exchange_id),
                            format!("{} 真实盘口补拉失败：{e}", row.exchange_id),
                        );
                    }
                }
                row
            })
            .collect();
        join_all(futs).await
    }

    /// The 5s-staleness fallback, for the search path. `stale_top5` is
    /// pure selection: the top rows (search order) whose WS book is
    /// stale. `merge_enriched` fills them once via REST and merges
    /// only the live fields back into the in-memory cache, so a
    /// re-search shows them. Returns true when any row actually
    /// changed — the page re-searches only then.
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

    pub async fn merge_enriched(&self, rows: Vec<MarketInfo>) -> bool {
        type EnrichSnapshot = (Option<f64>, Option<f64>, Option<f64>, Option<f64>);
        let before: HashMap<(String, String), EnrichSnapshot> = rows
            .iter()
            .map(|r| {
                (
                    (r.exchange_id.clone(), r.symbol.clone()),
                    (r.bid_px, r.ask_px, r.mid_px, r.open_interest_usd),
                )
            })
            .collect();
        let enriched = self.enrich_rows(rows).await;
        let mut changed = false;
        let now_enrich = Instant::now();
        let mut enriched_bbo_keys: Vec<(String, String)> = Vec::new();
        let mut data = self.data.write().unwrap_or_else(|e| e.into_inner());
        for row in enriched {
            let key = (row.exchange_id.clone(), row.symbol.clone());
            let Some(&(old_bid, old_ask, old_mid, old_oi)) = before.get(&key) else {
                continue;
            };
            if let Some(cur) = data
                .get_mut(&row.exchange_id)
                .and_then(|bucket| bucket.get_mut(&row.symbol))
            {
                let mut copy_if_changed = |dst: &mut Option<f64>, old: Option<f64>, new_val: Option<f64>| {
                    if new_val != old && *dst != new_val {
                        *dst = new_val;
                        changed = true;
                    }
                };
                let valid_bbo = matches!(
                    (row.bid_px, row.ask_px),
                    (Some(b), Some(a)) if b.is_finite() && a.is_finite() && b > 0.0 && a > 0.0 && b < a
                );
                if valid_bbo {
                    copy_if_changed(&mut cur.bid_px, old_bid, row.bid_px);
                    copy_if_changed(&mut cur.ask_px, old_ask, row.ask_px);
                    // Refresh `enriched_at` whenever live enrichment returns a valid non-crossed BBO,
                    // even if values are unchanged, so re-enriched rows never falsely expire.
                    enriched_bbo_keys.push(key);
                }
                let valid_mid = row.mid_px.filter(|v| v.is_finite() && *v > 0.0);
                if valid_mid.is_some() {
                    copy_if_changed(&mut cur.mid_px, old_mid, valid_mid);
                }
                let valid_oi = row.open_interest_usd.filter(|v| v.is_finite() && *v >= 0.0);
                if valid_oi.is_some() {
                    copy_if_changed(&mut cur.open_interest_usd, old_oi, valid_oi);
                }
            }
        }
        drop(data);
        let mut refreshed_expired = false;
        if !enriched_bbo_keys.is_empty() {
            const ENRICH_BBO_TTL: Duration = Duration::from_secs(60);
            let mut ts_map = self.enriched_at.write().unwrap_or_else(|e| e.into_inner());
            for k in enriched_bbo_keys {
                if ts_map
                    .get(&k)
                    .is_some_and(|prev| now_enrich.saturating_duration_since(*prev) > ENRICH_BBO_TTL)
                {
                    refreshed_expired = true;
                }
                ts_map.insert(k, now_enrich);
            }
        }
        if changed || refreshed_expired {
            self.version
                .fetch_add(1, std::sync::atomic::Ordering::Release);
        }
        changed
    }

    /// Claim the fallback slot: at most one fallback task per 10s, so
    /// the 2s search tick cannot spawn one per tick. The slot is
    /// claimed at search time; the task itself waits 5s for WS frames
    /// before checking staleness.
    pub fn claim_fallback_slot(&self) -> bool {
        let mut slot = self.last_fallback.lock().unwrap_or_else(|e| e.into_inner());
        let due = slot
            .map(|t| t.elapsed() > Duration::from_secs(10))
            .unwrap_or(true);
        if due {
            *slot = Some(Instant::now());
        }
        due
    }

    /// Lighter market id for a cached row, for the realtime stream: the
    /// WebSocket `order_book` channel is addressed by numeric market id,
    /// not by symbol. None when the row is not cached (yet) or the
    /// exchange has no numeric ids.
    pub fn market_id(&self, exchange_id: &str, symbol: &str) -> Option<u64> {
        let data = self.data.read().unwrap_or_else(|e| e.into_inner());
        data.get(exchange_id)
            .and_then(|bucket| bucket.get(symbol))
            .and_then(|row| row.market_id)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn len(&self) -> usize {
        self.data
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(HashMap::len)
            .sum()
    }

    #[doc(hidden)]
    #[doc(hidden)]
    pub fn apply_quotes_for_bench(
        &self,
        exchange_id: &str,
        updates: Vec<QuoteUpdate>,
        now_ms: i64,
    ) -> usize {
        self.apply_quotes(exchange_id, updates, now_ms)
    }

    pub fn replace_rows_for_bench(&self, exchange_id: &str, instruments: &[Instrument]) {
        let rows: Vec<MarketInfo> = instruments
            .iter()
            .map(|ins| MarketInfo::assemble(ins, &Quote::default()))
            .collect();
        self.store(exchange_id, rows);
    }

    /// B6: O(1) exact instrument spec lookup by `(exchange_id, symbol)`.
    pub fn get_exact(&self, exchange_id: &str, symbol: &str) -> Option<Instrument> {
        let data = self.data.read().unwrap_or_else(|e| e.into_inner());
        data.get(exchange_id)
            .and_then(|bucket| bucket.get(symbol))
            .map(|row| row.split().0)
    }

    /// C9: O(1) latest catalog quote reference price (`mark_px -> mid_px -> index_px`).
    pub fn get_quote_px(&self, exchange_id: &str, symbol: &str) -> Option<f64> {
        let data = self.data.read().unwrap_or_else(|e| e.into_inner());
        data.get(exchange_id)
            .and_then(|bucket| bucket.get(symbol))
            .and_then(|row| row.mark_px.or(row.mid_px).or(row.index_px))
            .filter(|px| px.is_finite() && *px > 0.0)
    }

    /// Resolve a numeric `market_id` back to its canonical symbol for `exchange_id`
    /// in O(1) via `market_id_index` (used by Lighter account adapters to avoid
    /// redundant `/api/v1/orderBooks` calls).
    pub fn symbol_for_market_id(&self, exchange_id: &str, market_id: u64) -> Option<String> {
        let idx = crate::core::util::read_recover(&self.market_id_index);
        idx.get(exchange_id)?.get(&market_id).cloned()
    }

    /// Update the cached `MarketInfo.tick_size` in place for `(exchange_id, market_id)`
    /// without replacing the full venue catalog snapshot (used by Arch `lot_update`).
    pub fn update_tick_size_by_market_id(
        &self,
        exchange_id: &str,
        market_id: u64,
        tick_size: f64,
    ) -> bool {
        self.update_tick_and_step_by_market_id(exchange_id, market_id, tick_size, None)
    }

    /// W3-3: Atomically update `tick_size` and optional `step_size` for `(exchange_id, market_id)`
    /// (preserves `tick_size * step_size == 1 / scale` across Arch `lot` updates).
    pub fn update_tick_and_step_by_market_id(
        &self,
        exchange_id: &str,
        market_id: u64,
        tick_size: f64,
        step_size: Option<f64>,
    ) -> bool {
        if !tick_size.is_finite() || tick_size <= 0.0 {
            return false;
        }
        let valid_step = step_size.filter(|s| s.is_finite() && *s > 0.0);
        let Some(sym) = self.symbol_for_market_id(exchange_id, market_id) else {
            return false;
        };
        let mut data = self.data.write().unwrap_or_else(|e| e.into_inner());
        let Some(row) = data.get_mut(exchange_id).and_then(|bucket| bucket.get_mut(&sym)) else {
            return false;
        };
        let step_changed = valid_step.is_some_and(|s| row.step_size != Some(s));
        if row.tick_size == Some(tick_size) && !step_changed {
            return false;
        }
        row.tick_size = Some(tick_size);
        if let Some(step) = valid_step {
            row.step_size = Some(step);
        }
        self.version
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        true
    }

    /// Match active instruments available on both `exchange_a` and `exchange_b`
    /// by normalized base symbol, compute cross-venue spread in bps, effective
    /// max leverage (`min(lev_a, lev_b)`), and min 24h volume, sorted
    /// descending by `|spread_bps|` then `volume_24h_usd`.
    /// Default maximum allowed cross-venue price deviation in bps (500 bps = 5%).
    pub const DEFAULT_MAX_PRICE_DIFF_BPS: f64 = 500.0;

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

    pub fn rank_common_symbols_arc(
        &self,
        exchange_a: &str,
        exchange_b: &str,
        _kind: &str,
        max_price_diff_bps: f64,
    ) -> Arc<Vec<CommonSymbolRank>> {
        // Check version-keyed O(1) cache BEFORE acquiring `self.data.read()`.
        let cache_key = (
            exchange_a.to_string(),
            exchange_b.to_string(),
            max_price_diff_bps.to_bits(),
        );
        let ver_pre = self.catalog_version();
        let now_rank = Instant::now();
        {
            let c = crate::core::util::lock_recover(&self.rank_cache);
            if let Some((cached_ver, earliest_exp, rows)) = c.get(&cache_key) {
                let not_expired = earliest_exp.is_none_or(|exp| now_rank < exp);
                if *cached_ver == ver_pre && not_expired {
                    return Arc::clone(rows);
                }
            }
        }
        let data = crate::core::util::read_recover(&self.data);
        let ver = self.catalog_version();
        {
            let c = crate::core::util::lock_recover(&self.rank_cache);
            if let Some((cached_ver, earliest_exp, rows)) = c.get(&cache_key) {
                let not_expired = earliest_exp.is_none_or(|exp| now_rank < exp);
                if *cached_ver == ver && not_expired {
                    return Arc::clone(rows);
                }
            }
        }
        let mut map_a: HashMap<String, &MarketInfo> = HashMap::new();
        let mut map_b: HashMap<String, &MarketInfo> = HashMap::new();
        fn fill_map<'a>(
            bucket: Option<&'a HashMap<String, MarketInfo>>,
            dst: &mut HashMap<String, &'a MarketInfo>,
        ) {
            let Some(bucket) = bucket else {
                return;
            };
            for row in bucket.values() {
                let base = if row.base_symbol.is_empty() {
                    crate::core::symbol::normalize_base_symbol(&row.symbol)
                } else {
                    row.base_symbol.clone()
                };
                if base.is_empty() {
                    continue;
                }
                let replace = dst
                    .get(&base)
                    .map(|cur| row.volume_24h_usd.unwrap_or(0.0) > cur.volume_24h_usd.unwrap_or(0.0))
                    .unwrap_or(true);
                if replace {
                    dst.insert(base, row);
                }
            }
        }
        fill_map(data.get(exchange_a), &mut map_a);
        fill_map(data.get(exchange_b), &mut map_b);

        const ENRICH_BBO_TTL: Duration = Duration::from_secs(60);
        let enriched_ts = self.enriched_at.read().unwrap_or_else(|e| e.into_inner());
        let earliest_expiry = std::cell::Cell::new(None::<Instant>);
        let best_price = |row: &MarketInfo| -> Option<f64> {
            let bbo_fresh = if let Some(&ts) = enriched_ts
                .get(&(row.exchange_id.clone(), row.symbol.clone()))
            {
                let fresh = now_rank.saturating_duration_since(ts) <= ENRICH_BBO_TTL;
                if fresh {
                    let exp = ts + ENRICH_BBO_TTL;
                    let cur = earliest_expiry.get();
                    if cur.is_none_or(|prev| exp < prev) {
                        earliest_expiry.set(Some(exp));
                    }
                }
                fresh
            } else {
                false
            };
            if bbo_fresh {
                if let (Some(b), Some(a)) = (row.bid_px, row.ask_px) {
                    if b.is_finite() && a.is_finite() && b > 0.0 && a > 0.0 && b < a {
                        return Some((b + a) * 0.5);
                    }
                }
            }
            row.mark_px
                .filter(|p| p.is_finite() && *p > 0.0)
                .or_else(|| row.mid_px.filter(|p| p.is_finite() && *p > 0.0))
        };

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
                    if let Some(dev) = Self::price_deviation_bps(pa, pb) {
                        if max_price_diff_bps > 0.0 && dev > max_price_diff_bps {
                            continue;
                        }
                    }
                    let mid = (pa + pb) * 0.5;
                    if mid > 0.0 {
                        ((pa - pb) / mid) * 10_000.0
                    } else {
                        continue;
                    }
                }
                (Some(_), None) | (None, Some(_)) => {
                    if max_price_diff_bps > 0.0 {
                        continue;
                    }
                    0.0
                }
                // Cold-start instruments loaded from SQLite before quotes arrive have
                // (None, None): keep them discoverable so auto-mode recovery and WS book
                // subscriptions can bind; once quotes/BBO land, catalog_version bumps and
                // max_price_diff_bps filters any mismatched pair.
                (None, None) => 0.0,
            };
            let max_leverage_a = lev_u32(row_a.max_leverage);
            let max_leverage_b = lev_u32(row_b.max_leverage);
            let max_leverage = match (max_leverage_a, max_leverage_b) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            let volume_24h_usd = match (row_a.volume_24h_usd, row_b.volume_24h_usd) {
                (Some(a), Some(b)) => Some(a.min(b)),
                _ => None,
            };
            out.push(CommonSymbolRank {
                base_symbol: base,
                symbol_a: row_a.symbol.clone(),
                symbol_b: row_b.symbol.clone(),
                spread_bps,
                max_leverage_a,
                max_leverage_b,
                max_leverage,
                price_a,
                price_b,
                volume_24h_usd,
            });
        }
        out.sort_by(|a, b| {
            b.spread_bps
                .abs()
                .partial_cmp(&a.spread_bps.abs())
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| match (a.volume_24h_usd, b.volume_24h_usd) {
                    (Some(va), Some(vb)) => vb
                        .partial_cmp(&va)
                        .unwrap_or(std::cmp::Ordering::Equal),
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (None, None) => std::cmp::Ordering::Equal,
                })
                .then_with(|| a.base_symbol.cmp(&b.base_symbol))
        });
        let mut rc = crate::core::util::lock_recover(&self.rank_cache);
        if rc.len() > 32 {
            rc.retain(|_, (cached_ver, exp, _)| {
                *cached_ver == ver && exp.is_none_or(|e| now_rank < e)
            });
        }
        let arc_out = Arc::new(out);
        rc.insert(cache_key, (ver, earliest_expiry.get(), Arc::clone(&arc_out)));
        arc_out
    }

    pub fn rank_common_symbols_with_max_diff(
        &self,
        exchange_a: &str,
        exchange_b: &str,
        kind: &str,
        max_price_diff_bps: f64,
    ) -> Vec<CommonSymbolRank> {
        (*self.rank_common_symbols_arc(exchange_a, exchange_b, kind, max_price_diff_bps)).clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_matches_base_and_symbol_and_empty() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        let all: Vec<String> = crate::venues::all()
            .iter()
            .map(|v| v.id().to_string())
            .collect();
        let all = &all;
        catalog.store(
            "hyperliquid",
            vec![MarketInfo {
                exchange_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                base_symbol: "BTC".into(),
                market_id: None,
                settlement_currency: "USDC".into(),
                max_leverage: Some(40.0),
                tick_size: Some(1.0),
                step_size: Some(0.00001),
                min_notional: Some(10.0),
                bid_px: None,
                ask_px: None,
                mid_px: None,
                mark_px: Some(58033.0),
                index_px: None,
                funding_rate_raw: None,
                funding_interval_hours: Some(1.0),
                funding_1h: None,
                funding_apr: None,
                next_funding_time: None,
                volume_24h_usd: None,
                open_interest_usd: None,
                change_24h: None,
                quote_at: None,
                updated_at: 0,
                maintenance_margin_fraction: None,
                next_funding_rate: None,
            }],
        );
        catalog.store(
            "entropy",
            vec![MarketInfo {
                exchange_id: "entropy".into(),
                symbol: "io:NVDA".into(),
                base_symbol: "NVDA".into(),
                market_id: None,
                settlement_currency: "USDC".into(),
                max_leverage: Some(10.0),
                tick_size: Some(0.01),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                bid_px: None,
                ask_px: None,
                mid_px: None,
                mark_px: Some(143.0),
                index_px: None,
                funding_rate_raw: None,
                funding_interval_hours: Some(1.0),
                funding_1h: None,
                funding_apr: None,
                next_funding_time: None,
                volume_24h_usd: None,
                open_interest_usd: None,
                change_24h: None,
                quote_at: None,
                updated_at: 0,
                maintenance_margin_fraction: None,
                next_funding_rate: None,
            }],
        );
        assert_eq!(catalog.search("", all), Vec::<MarketInfo>::new());
        assert_eq!(catalog.search("   ", all), Vec::<MarketInfo>::new());
        let btc = catalog.search("btc", all);
        assert_eq!(btc.len(), 1);
        assert_eq!(btc[0].exchange_id, "hyperliquid");
        // Prefix on base_symbol also matches.
        assert_eq!(catalog.search("BT", all).len(), 1);
        assert_eq!(catalog.search("NV", all).len(), 1);
        // Exchange filter: BTC lives only under hyperliquid, so searching
        // it with only entropy checked returns nothing.
        let only_entropy = vec!["entropy".to_string()];
        assert!(catalog.search("btc", &only_entropy).is_empty());
        assert_eq!(catalog.search("NVDA", &only_entropy).len(), 1);
        // Matches base_symbol even though the native symbol has the io: prefix.
        let nvda = catalog.search("NVDA", all);
        assert_eq!(nvda.len(), 1);
        assert_eq!(nvda[0].symbol, "io:NVDA");
        // Substring on the native symbol also matches.
        assert_eq!(catalog.search("io:", all).len(), 1);

        assert!(catalog.search("DOGE", all).is_empty());
    }

    /// Same exchange, same lock instance (so two refreshes serialize);
    /// different exchanges get different locks (so they run concurrently).
    /// A second acquirer for a held lock must wait, while another
    /// exchange's lock proceeds immediately.
    #[tokio::test]
    async fn refresh_locks_serialize_per_exchange() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        let lock_a1 = catalog.refresh_lock("hyperliquid");
        let lock_a2 = catalog.refresh_lock("hyperliquid");
        let lock_b = catalog.refresh_lock("arcus");
        assert!(Arc::ptr_eq(&lock_a1, &lock_a2));
        assert!(!Arc::ptr_eq(&lock_a1, &lock_b));
        let guard_a = lock_a1.lock().await;
        // Another exchange proceeds while hyperliquid is held.
        assert!(lock_b.try_lock().is_ok());
        // The same exchange must wait.
        assert!(lock_a2.try_lock().is_err());
        drop(guard_a);
        assert!(lock_a2.try_lock().is_ok());
    }

    /// The enrichment semaphore caps concurrent per-market requests at
    /// ENRICH_CONCURRENCY (10): the 11th acquire blocks while all permits
    /// are held, and proceeds once one is released.
    #[test]
    fn enrich_semaphore_caps_concurrency() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        let mut permits = Vec::new();
        for _ in 0..ENRICH_CONCURRENCY {
            permits.push(
                catalog
                    .enrich_sem
                    .try_acquire()
                    .expect("permit within the cap"),
            );
        }
        assert!(catalog.enrich_sem.try_acquire().is_err());
        drop(permits.pop());
        assert!(catalog.enrich_sem.try_acquire().is_ok());
    }

    /// Cold-start detection (incident 2026-11-26: ordering without
    /// visiting the Data page failed with "不在标的目录中" because the
    /// catalog was empty): `has_rows_for` reports a cold exchange, and
    /// `ensure_exchange_loaded` short-circuits without any fetch once
    /// rows are present. This test uses injected rows, so it never
    /// touches the network; the live-fetch half is covered by the
    /// execution test `place_order_loads_cold_catalog_for_its_exchange`.
    #[tokio::test]
    async fn ensure_exchange_loaded_skips_loaded_exchange() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        assert!(!catalog.has_rows_for("hyperliquid"));
        catalog.store(
            "hyperliquid",
            vec![MarketInfo {
                exchange_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                base_symbol: "BTC".into(),
                market_id: None,
                settlement_currency: "USDC".into(),
                max_leverage: Some(40.0),
                tick_size: Some(1.0),
                step_size: Some(0.00001),
                min_notional: Some(10.0),
                bid_px: None,
                ask_px: None,
                mid_px: None,
                mark_px: Some(58033.0),
                index_px: None,
                funding_rate_raw: None,
                funding_interval_hours: Some(1.0),
                funding_1h: None,
                funding_apr: None,
                next_funding_time: None,
                volume_24h_usd: None,
                open_interest_usd: None,
                change_24h: None,
                quote_at: None,
                updated_at: 0,
                maintenance_margin_fraction: None,
                next_funding_rate: None,
            }],
        );
        assert!(catalog.has_rows_for("hyperliquid"));
        assert!(catalog.ensure_exchange_loaded("hyperliquid").await);
        assert!(catalog.last_refresh_error("hyperliquid").is_none());
        // No other exchange was touched.
        assert!(!catalog.has_rows_for("entropy"));
        assert!(catalog.last_refresh_error("entropy").is_none());
    }

    /// The refresh gate is TTL + backoff, decided without
    /// network. Fresh (inside 30s) skips; a failed exchange backs off
    /// 60s; `force` (manual refresh) overrides both; a later success
    /// clears the backoff.
    #[test]
    fn refresh_gate_ttl_and_backoff() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        // Nothing cached, no error: due.
        assert!(catalog.should_refresh("hyperliquid", false));
        // Just fetched: inside TTL, skip — unless forced.
        catalog.mark_fetched("hyperliquid");
        assert!(!catalog.should_refresh("hyperliquid", false));
        assert!(catalog.should_refresh("hyperliquid", true));
        // A failed exchange backs off (no error text needed here).
        assert!(catalog.should_refresh("entropy", false));
        catalog.apply("entropy", Err("boom".to_string()));
        assert!(catalog.in_backoff("entropy"));
        assert!(!catalog.should_refresh("entropy", false));
        assert!(catalog.should_refresh("entropy", true));
        // A later success clears the backoff.
        catalog.apply("entropy", Ok(vec![]));
        assert!(!catalog.in_backoff("entropy"));
    }

    /// An unknown symbol misses locally but the exchange is
    /// due exactly one forced refresh; once that fails, the 60s
    /// backoff stops further retries (no retry on every keystroke).
    #[test]
    fn unknown_symbol_miss_then_backoff() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        catalog.store(
            "hyperliquid",
            vec![MarketInfo {
                exchange_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                base_symbol: "BTC".into(),
                market_id: None,
                settlement_currency: "USDC".into(),
                max_leverage: Some(40.0),
                tick_size: Some(1.0),
                step_size: Some(0.00001),
                min_notional: Some(10.0),
                bid_px: None,
                ask_px: None,
                mid_px: None,
                mark_px: Some(58033.0),
                index_px: None,
                funding_rate_raw: None,
                funding_interval_hours: Some(1.0),
                funding_1h: None,
                funding_apr: None,
                next_funding_time: None,
                volume_24h_usd: None,
                open_interest_usd: None,
                change_24h: None,
                quote_at: None,
                updated_at: 0,
                maintenance_margin_fraction: None,
                next_funding_rate: None,
            }],
        );
        let all: Vec<String> = crate::venues::all()
            .iter()
            .map(|v| v.id().to_string())
            .collect();
        assert!(catalog.search("ZZZZ", &all).is_empty());
        // The miss leaves the exchange due exactly one refresh...
        assert!(catalog.should_refresh("hyperliquid", false));
        // ...and a failed refresh backs it off instead of retrying.
        catalog.apply("hyperliquid", Err("boom".to_string()));
        assert!(!catalog.should_refresh("hyperliquid", false));
    }

    /// Cold start loads instruments from SQLite with no
    /// network — statics survive, quotes start empty (prices show
    /// "—" until a refresh or WS frame). Timings are asserted
    /// generously (temp dir, tiny DB) and printed for the record.
    #[test]
    fn cold_start_loads_instruments_from_sqlite() {
        use crate::data_engine::DataEngine;
        use crate::portable::PortablePaths;
        let dir = std::env::temp_dir().join(format!("deun-pr03-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let paths = PortablePaths {
            root: dir.clone(),
            data_dir: dir.clone(),
            db_path: dir.join("deun.db"),
            log_dir: dir.join("logs"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
        };
        let db = Arc::new(DataEngine::open(paths).unwrap());
        let row = MarketInfo {
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            base_symbol: "BTC".into(),
            market_id: None,
            settlement_currency: "USDC".into(),
            max_leverage: Some(40.0),
            tick_size: Some(1.0),
            step_size: Some(0.00001),
            min_notional: Some(10.0),
            bid_px: None,
            ask_px: None,
            mid_px: None,
            mark_px: Some(58033.0),
            index_px: None,
            funding_rate_raw: None,
            funding_interval_hours: Some(1.0),
            funding_1h: Some(0.0001),
            funding_apr: Some(87.6),
            next_funding_time: None,
            volume_24h_usd: Some(1_000_000.0),
            open_interest_usd: Some(2_000_000.0),
            change_24h: Some(0.0123),
            quote_at: Some(1_700_000_000_000),
            updated_at: 1_700_000_000_000,
            maintenance_margin_fraction: None,
            next_funding_rate: None,
        };
        // Seed via one catalog, then cold-load via a fresh one.
        {
            let catalog = MarketCatalog::with_db(EventBus::new(16), db.clone());
            catalog.store("hyperliquid", vec![row.clone()]);
            assert!(catalog.has_rows_for("hyperliquid"));
        }
        let t0 = std::time::Instant::now();
        let cold = MarketCatalog::with_db(EventBus::new(16), db.clone());
        let load_ms = t0.elapsed().as_millis();
        let all: Vec<String> = crate::venues::all()
            .iter()
            .map(|v| v.id().to_string())
            .collect();
        let t0 = std::time::Instant::now();
        let hits = cold.search("BTC", &all);
        let first_ms = t0.elapsed().as_millis();
        assert_eq!(hits.len(), 1);
        // Statics survived the round trip; quotes start empty.
        assert_eq!(hits[0].tick_size, Some(1.0));
        assert_eq!(hits[0].max_leverage, Some(40.0));
        assert_eq!(hits[0].mark_px, None);
        assert_eq!(hits[0].quote_at, None);
        let t0 = std::time::Instant::now();
        let hits2 = cold.search("BTC", &all);
        let hot_ms = t0.elapsed().as_millis();
        assert_eq!(hits2.len(), 1);
        eprintln!("cold-start: load={load_ms}ms first_search={first_ms}ms hot_search={hot_ms}ms");
        assert!(load_ms + first_ms < 200, "cold first search under 200ms");
        assert!(hot_ms < 100, "hot search under 100ms");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// One stored row for the PR-B1 quote tests: a stale quote
    /// (quote_at = `quote_at`) with a live mark, so a merge has
    /// something to move and something to leave alone.
    fn quote_row(symbol: &str, mark_px: f64, quote_at: i64) -> MarketInfo {
        MarketInfo {
            exchange_id: "hyperliquid".into(),
            symbol: symbol.into(),
            base_symbol: symbol.into(),
            market_id: None,
            settlement_currency: "USDC".into(),
            max_leverage: Some(40.0),
            tick_size: Some(1.0),
            step_size: Some(0.00001),
            min_notional: Some(10.0),
            bid_px: None,
            ask_px: None,
            mid_px: None,
            mark_px: Some(mark_px),
            index_px: Some(58056.0),
            funding_rate_raw: Some(0.0000069845),
            funding_interval_hours: Some(1.0),
            funding_1h: Some(0.0000069845),
            funding_apr: Some(6.11),
            next_funding_time: Some(1_795_626_000_000),
            volume_24h_usd: Some(3_411_439_784.874),
            open_interest_usd: Some(1_997_000_000.0),
            change_24h: None,
            quote_at: Some(quote_at),
            updated_at: 1_700_000_000_000,
            maintenance_margin_fraction: None,
            next_funding_rate: None,
        }
    }

    /// PR-B1: a batch quote merge writes the quote fields + quote_at,
    /// leaves definition fields, bid/ask and updated_at alone, and
    /// ignores unknown symbols and rows missing from the update.
    #[test]
    fn quotes_merge_writes_fields_and_quote_at() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        catalog.store(
            "hyperliquid",
            vec![
                quote_row("BTC", 58033.0, 1_700_000_000_000),
                quote_row("ETH", 2000.0, 1_700_000_000_000),
            ],
        );
        let now = 1_700_000_100_000;
        let moved = catalog.apply_quotes(
            "hyperliquid",
            vec![
                QuoteUpdate {
                    symbol: "BTC".into(),
                    mark_px: Some(59000.0),
                    index_px: None, // no index in this update: untouched
                    funding_rate_raw: Some(0.00001),
                    funding_1h: Some(0.00001),
                    funding_apr: Some(8.76),
                    next_funding_time: None,
                    volume_24h_usd: Some(3_500_000_000.0),
                    open_interest_usd: None, // untouched
                    change_24h: Some(0.02),
                    next_funding_rate: None,
                },
                QuoteUpdate {
                    symbol: "NOPE".into(), // no such row: ignored
                    mark_px: Some(1.0),
                    index_px: None,
                    funding_rate_raw: None,
                    funding_1h: None,
                    funding_apr: None,
                    next_funding_time: None,
                    volume_24h_usd: None,
                    open_interest_usd: None,
                    change_24h: None,
                    next_funding_rate: None,
                },
            ],
            now,
        );
        assert_eq!(moved, 1);
        let btc = catalog.search("BTC", &["hyperliquid".to_string()]);
        let btc = &btc[0];
        assert_eq!(btc.mark_px, Some(59000.0));
        assert_eq!(btc.index_px, Some(58056.0));
        assert_eq!(btc.funding_1h, Some(0.00001));
        assert_eq!(btc.open_interest_usd, Some(1_997_000_000.0));
        assert_eq!(btc.change_24h, Some(0.02));
        assert_eq!(btc.quote_at, Some(now));
        // Definition fields and updated_at never move on a quote merge.
        assert_eq!(btc.tick_size, Some(1.0));
        assert_eq!(btc.updated_at, 1_700_000_000_000);
        // ETH was not in the update: its quote stays exactly as stored.
        let eth = catalog.search("ETH", &["hyperliquid".to_string()]);
        assert_eq!(eth[0].mark_px, Some(2000.0));
        assert_eq!(eth[0].quote_at, Some(1_700_000_000_000));
    }

    /// PR-B1: a quote update whose every field is None moves nothing
    /// and does not refresh quote_at — a venue answering without any
    /// usable quote must not make the row look fresh.
    #[test]
    fn quotes_merge_all_none_moves_nothing() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        catalog.store(
            "hyperliquid",
            vec![quote_row("BTC", 58033.0, 1_700_000_000_000)],
        );
        let moved = catalog.apply_quotes(
            "hyperliquid",
            vec![QuoteUpdate {
                symbol: "BTC".into(),
                mark_px: None,
                index_px: None,
                funding_rate_raw: None,
                funding_1h: None,
                funding_apr: None,
                next_funding_time: None,
                volume_24h_usd: None,
                open_interest_usd: None,
                change_24h: None,
                next_funding_rate: None,
            }],
            1_700_000_100_000,
        );
        assert_eq!(moved, 0);
        let btc = catalog.search("BTC", &["hyperliquid".to_string()]);
        assert_eq!(btc[0].quote_at, Some(1_700_000_000_000));
    }

    /// PR-B1: a recorded quote failure arms the 30s backoff, and the
    /// per-venue quote refresh then skips without touching the network.
    #[tokio::test]
    async fn quotes_backoff_after_failure() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        assert!(!catalog.quote_in_backoff("hyperliquid"));
        let r = catalog.record_quote_failure("hyperliquid", "boom".to_string());
        assert!(!r.ok);
        assert_eq!(r.error.as_deref(), Some("boom"));
        assert!(catalog.quote_in_backoff("hyperliquid"));
        let skipped = catalog.refresh_quotes_one("hyperliquid", false).await;
        assert!(!skipped.ok);
        assert_eq!(skipped.rows, 0);
        assert!(skipped.error.as_deref().unwrap().contains("退避"));
    }

    #[test]
    fn rank_common_symbols_matches_base_and_sorts_by_spread() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        let mut hl_btc = quote_row("BTC", 100_100.0, 1);
        hl_btc.max_leverage = Some(40.0);
        hl_btc.volume_24h_usd = Some(5_000_000.0);
        let mut hl_eth = quote_row("ETH", 3_000.0, 1);
        hl_eth.max_leverage = Some(25.0);
        hl_eth.volume_24h_usd = Some(2_000_000.0);
        catalog.store("hyperliquid", vec![hl_btc, hl_eth]);

        let mut as_btc = quote_row("BTC-USD", 100_000.0, 1);
        as_btc.exchange_id = "arcus".into();
        as_btc.base_symbol = "BTC".into();
        as_btc.max_leverage = Some(20.0);
        as_btc.volume_24h_usd = Some(3_000_000.0);
        let mut as_eth = quote_row("ETH-USD", 2_985.0, 1);
        as_eth.exchange_id = "arcus".into();
        as_eth.base_symbol = "ETH".into();
        as_eth.max_leverage = None;
        as_eth.volume_24h_usd = Some(1_000_000.0);
        catalog.store("arcus", vec![as_btc, as_eth]);

        let ranked = catalog.rank_common_symbols("hyperliquid", "arcus", "spread");
        assert_eq!(ranked.len(), 2);
        // ETH has ~50 bps spread vs BTC ~10 bps -> ETH ranks first.
        assert_eq!(ranked[0].base_symbol, "ETH");
        assert_eq!(ranked[0].symbol_a, "ETH");
        assert_eq!(ranked[0].symbol_b, "ETH-USD");
        assert_eq!(ranked[0].max_leverage, Some(25));
        assert_eq!(ranked[1].base_symbol, "BTC");
        assert_eq!(ranked[1].max_leverage, Some(20));
        assert_eq!(ranked[1].volume_24h_usd, Some(3_000_000.0));
    }

    #[test]
    fn list_exchange_returns_sorted_rows_and_preserves_empty_search_contract() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        let hl_eth = quote_row("ETH", 3_000.0, 1);
        let hl_btc = quote_row("BTC", 100_000.0, 1);
        catalog.store("hyperliquid", vec![hl_eth, hl_btc]);

        let mut as_sol = quote_row("SOL-USD", 200.0, 1);
        as_sol.exchange_id = "arcus".into();
        as_sol.base_symbol = "SOL".into();
        catalog.store("arcus", vec![as_sol]);

        let hl_rows = catalog.list_exchange("hyperliquid");
        assert_eq!(hl_rows.len(), 2);
        assert_eq!(hl_rows[0].symbol, "BTC");
        assert_eq!(hl_rows[1].symbol, "ETH");

        let as_rows = catalog.list_exchange("arcus");
        assert_eq!(as_rows.len(), 1);
        assert_eq!(as_rows[0].symbol, "SOL-USD");

        assert!(catalog.list_exchange("unknown").is_empty());
        // Preserve Data page contract: empty search query still returns empty.
        assert!(catalog
            .search("", &["hyperliquid".to_string()])
            .is_empty());
    }

    #[test]
    fn apply_quotes_bumps_version_only_when_fields_change() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        catalog.store(
            "hyperliquid",
            vec![quote_row("BTC", 58033.0, 1_700_000_000_000)],
        );
        let v0 = catalog.catalog_version();

        // Empty update batch does not bump version.
        assert_eq!(catalog.apply_quotes("hyperliquid", vec![], 1_700_000_010_000), 0);
        assert_eq!(catalog.catalog_version(), v0);

        // Identical quote values refresh quote_at (liveness) but do not bump version.
        let unchanged = catalog.apply_quotes(
            "hyperliquid",
            vec![QuoteUpdate {
                symbol: "BTC".into(),
                mark_px: Some(58033.0),
                index_px: Some(58056.0),
                funding_rate_raw: Some(0.0000069845),
                funding_1h: Some(0.0000069845),
                funding_apr: Some(6.11),
                next_funding_time: Some(1_795_626_000_000),
                volume_24h_usd: Some(3_411_439_784.874),
                open_interest_usd: Some(1_997_000_000.0),
                change_24h: None,
                next_funding_rate: None,
            }],
            1_700_000_020_000,
        );
        assert_eq!(unchanged, 0);
        assert_eq!(catalog.catalog_version(), v0);
        let btc = catalog.search("BTC", &["hyperliquid".to_string()]);
        assert_eq!(btc[0].quote_at, Some(1_700_000_020_000));

        // Changing at least one quote field bumps version by 1.
        let changed = catalog.apply_quotes(
            "hyperliquid",
            vec![QuoteUpdate {
                symbol: "BTC".into(),
                mark_px: Some(58100.0),
                index_px: None,
                funding_rate_raw: None,
                funding_1h: None,
                funding_apr: None,
                next_funding_time: None,
                volume_24h_usd: None,
                open_interest_usd: None,
                change_24h: None,
                next_funding_rate: None,
            }],
            1_700_000_030_000,
        );
        assert_eq!(changed, 1);
        assert_eq!(catalog.catalog_version(), v0 + 1);

        // Re-polling the same updated value does not bump version again.
        let repeated = catalog.apply_quotes(
            "hyperliquid",
            vec![QuoteUpdate {
                symbol: "BTC".into(),
                mark_px: Some(58100.0),
                index_px: None,
                funding_rate_raw: None,
                funding_1h: None,
                funding_apr: None,
                next_funding_time: None,
                volume_24h_usd: None,
                open_interest_usd: None,
                change_24h: None,
                next_funding_rate: None,
            }],
            1_700_000_040_000,
        );
        assert_eq!(repeated, 0);
        assert_eq!(catalog.catalog_version(), v0 + 1);
    }

    #[test]
    fn apply_quotes_merges_next_funding_rate() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        catalog.store(
            "hyperliquid",
            vec![quote_row("BTC", 58033.0, 1_700_000_000_000)],
        );
        let v0 = catalog.catalog_version();

        let changed = catalog.apply_quotes(
            "hyperliquid",
            vec![QuoteUpdate {
                symbol: "BTC".into(),
                mark_px: None,
                index_px: None,
                funding_rate_raw: None,
                next_funding_rate: Some(0.000015),
                funding_1h: None,
                funding_apr: None,
                next_funding_time: None,
                volume_24h_usd: None,
                open_interest_usd: None,
                change_24h: None,
            }],
            1_700_000_050_000,
        );
        assert_eq!(changed, 1);
        assert_eq!(catalog.catalog_version(), v0 + 1);
        let btc = catalog.search("BTC", &["hyperliquid".to_string()]);
        assert_eq!(btc[0].next_funding_rate, Some(0.000015));
        assert_eq!(btc[0].quote_at, Some(1_700_000_050_000));

        // Identical next_funding_rate refreshes quote_at (moved = true) without bumping version.
        let repeated = catalog.apply_quotes(
            "hyperliquid",
            vec![QuoteUpdate {
                symbol: "BTC".into(),
                mark_px: None,
                index_px: None,
                funding_rate_raw: None,
                next_funding_rate: Some(0.000015),
                funding_1h: None,
                funding_apr: None,
                next_funding_time: None,
                volume_24h_usd: None,
                open_interest_usd: None,
                change_24h: None,
            }],
            1_700_000_060_000,
        );
        assert_eq!(repeated, 0);
        assert_eq!(catalog.catalog_version(), v0 + 1);
        let btc2 = catalog.search("BTC", &["hyperliquid".to_string()]);
        assert_eq!(btc2[0].next_funding_rate, Some(0.000015));
        assert_eq!(btc2[0].quote_at, Some(1_700_000_060_000));

        // None leaves stored next_funding_rate untouched.
        let cleared = catalog.apply_quotes(
            "hyperliquid",
            vec![QuoteUpdate {
                symbol: "BTC".into(),
                mark_px: None,
                index_px: None,
                funding_rate_raw: None,
                next_funding_rate: None,
                funding_1h: None,
                funding_apr: None,
                next_funding_time: None,
                volume_24h_usd: None,
                open_interest_usd: None,
                change_24h: None,
            }],
            1_700_000_070_000,
        );
        assert_eq!(cleared, 0);
        let btc3 = catalog.search("BTC", &["hyperliquid".to_string()]);
        assert_eq!(btc3[0].next_funding_rate, Some(0.000015));
        assert_eq!(btc3[0].quote_at, Some(1_700_000_060_000));
    }

    #[test]
    fn apply_quotes_clears_stale_next_funding_rate_on_fresh_funding_update() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        let mut row = quote_row("BTC", 58033.0, 1_700_000_000_000);
        row.next_funding_rate = Some(0.00002);
        catalog.store("hyperliquid", vec![row]);
        let v0 = catalog.catalog_version();

        let changed = catalog.apply_quotes(
            "hyperliquid",
            vec![QuoteUpdate {
                symbol: "BTC".into(),
                mark_px: None,
                index_px: None,
                funding_rate_raw: Some(0.0000069845),
                next_funding_rate: None,
                funding_1h: None,
                funding_apr: None,
                next_funding_time: None,
                volume_24h_usd: None,
                open_interest_usd: None,
                change_24h: None,
            }],
            1_700_000_080_000,
        );
        assert_eq!(changed, 1);
        assert_eq!(catalog.catalog_version(), v0 + 1);
        let btc = catalog.search("BTC", &["hyperliquid".to_string()]);
        assert_eq!(btc[0].next_funding_rate, None);
        assert_eq!(btc[0].quote_at, Some(1_700_000_080_000));
    }

    #[test]
    fn rank_skips_pairs_missing_price() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        let make = |ex: &str, sym: &str, mid: Option<f64>| MarketInfo {
            exchange_id: ex.into(),
            symbol: sym.into(),
            base_symbol: sym.into(),
            market_id: None,
            settlement_currency: "USDC".into(),
            max_leverage: Some(10.0),
            tick_size: Some(0.1),
            step_size: Some(0.01),
            min_notional: Some(10.0),
            bid_px: None,
            ask_px: None,
            mid_px: mid,
            mark_px: None,
            index_px: None,
            funding_rate_raw: None,
            funding_interval_hours: Some(1.0),
            funding_1h: None,
            funding_apr: None,
            next_funding_time: None,
            next_funding_rate: None,
            volume_24h_usd: Some(1000.0),
            open_interest_usd: None,
            change_24h: None,
            quote_at: None,
            maintenance_margin_fraction: None,
            updated_at: 0,
        };
        catalog.store(
            "hyperliquid",
            vec![
                make("hyperliquid", "BTC", Some(100.0)),
                make("hyperliquid", "NO_PX", None),
                make("hyperliquid", "BOTH_NONE", None),
            ],
        );
        catalog.store(
            "lighter",
            vec![
                make("lighter", "BTC", Some(101.0)),
                make("lighter", "NO_PX", Some(50.0)),
                make("lighter", "BOTH_NONE", None),
            ],
        );
        let ranked = catalog.rank_common_symbols_with_max_diff("hyperliquid", "lighter", "perp", 500.0);
        // One-sided missing price (NO_PX) is skipped; cold-start (None, None) (BOTH_NONE) stays discoverable.
        let syms: Vec<&str> = ranked.iter().map(|r| r.base_symbol.as_str()).collect();
        assert!(syms.contains(&"BTC"), "priced pair must be included");
        assert!(syms.contains(&"BOTH_NONE"), "cold-start (None, None) pair must remain discoverable");
        assert!(!syms.contains(&"NO_PX"), "one-sided missing price pair must be skipped");
    }

    #[test]
    fn empty_refresh_on_populated_venue_preserves_instruments() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        let row = MarketInfo {
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            base_symbol: "BTC".into(),
            market_id: None,
            settlement_currency: "USDC".into(),
            max_leverage: Some(40.0),
            tick_size: Some(1.0),
            step_size: Some(0.00001),
            min_notional: Some(10.0),
            bid_px: None,
            ask_px: None,
            mid_px: Some(60_000.0),
            mark_px: Some(60_000.0),
            index_px: None,
            funding_rate_raw: None,
            funding_interval_hours: Some(1.0),
            funding_1h: None,
            funding_apr: None,
            next_funding_time: None,
            next_funding_rate: None,
            volume_24h_usd: Some(1000.0),
            open_interest_usd: None,
            change_24h: None,
            quote_at: None,
            maintenance_margin_fraction: None,
            updated_at: 1_700_000_000_000,
        };
        assert!(catalog.apply("hyperliquid", Ok(vec![row])));
        assert_eq!(catalog.venue_status("hyperliquid").0, 1);

        // Empty refresh on an already-populated venue must NOT wipe rows or return true.
        assert!(!catalog.apply("hyperliquid", Ok(vec![])));
        let (rows, updated_at) = catalog.venue_status("hyperliquid");
        assert_eq!(rows, 1);
        assert_eq!(updated_at, Some(1_700_000_000_000));
    }

    #[test]
    fn rank_prefers_non_empty_base_symbol() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        let make = |ex: &str, sym: &str, base: &str, mid: f64| MarketInfo {
            exchange_id: ex.into(),
            symbol: sym.into(),
            base_symbol: base.into(),
            market_id: None,
            settlement_currency: "USDC".into(),
            max_leverage: Some(10.0),
            tick_size: Some(0.1),
            step_size: Some(0.01),
            min_notional: Some(10.0),
            bid_px: None,
            ask_px: None,
            mid_px: Some(mid),
            mark_px: None,
            index_px: None,
            funding_rate_raw: None,
            funding_interval_hours: Some(1.0),
            funding_1h: None,
            funding_apr: None,
            next_funding_time: None,
            next_funding_rate: None,
            volume_24h_usd: Some(1000.0),
            open_interest_usd: None,
            change_24h: None,
            quote_at: None,
            maintenance_margin_fraction: None,
            updated_at: 0,
        };
        catalog.store(
            "hyperliquid",
            vec![
                make("hyperliquid", "xyz:FOO", "CUSTOMBASE", 100.0),
                make("hyperliquid", "BAR-USD", "", 50.0),
            ],
        );
        catalog.store(
            "lighter",
            vec![
                make("lighter", "CUSTOMBASE", "CUSTOMBASE", 101.0),
                make("lighter", "BAR", "BAR", 50.5),
            ],
        );
        let ranked = catalog.rank_common_symbols_with_max_diff("hyperliquid", "lighter", "perp", 500.0);
        let syms: Vec<&str> = ranked.iter().map(|r| r.base_symbol.as_str()).collect();
        assert!(
            syms.contains(&"CUSTOMBASE"),
            "non-empty base_symbol must be used for matching"
        );
        assert!(
            syms.contains(&"BAR"),
            "empty base_symbol must fall back to normalize_base_symbol"
        );
    }

    mod catalog_2level_props {
        use std::collections::HashMap;

        use proptest::prelude::*;

        use super::*;

        fn mk_row(exchange_id: &str, symbol: &str, market_id: Option<u64>, vol: f64) -> MarketInfo {
            MarketInfo {
                exchange_id: exchange_id.to_string(),
                symbol: symbol.to_string(),
                base_symbol: crate::core::symbol::normalize_base_symbol(symbol),
                market_id,
                settlement_currency: "USDC".to_string(),
                max_leverage: Some(10.0),
                tick_size: Some(0.1),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                bid_px: None,
                ask_px: None,
                mid_px: Some(100.0),
                mark_px: None,
                index_px: None,
                funding_rate_raw: None,
                funding_interval_hours: Some(1.0),
                funding_1h: None,
                funding_apr: None,
                next_funding_time: None,
                next_funding_rate: None,
                volume_24h_usd: Some(vol),
                open_interest_usd: None,
                change_24h: None,
                quote_at: None,
                maintenance_margin_fraction: None,
                updated_at: 0,
            }
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(64))]

            #[test]
            fn prop_two_level_catalog_matches_flat_map_oracle(
                ops in prop::collection::vec((0usize..4, prop::collection::vec((0usize..8, any::<bool>(), 1.0f64..1000.0), 0..8)), 1..12)
            ) {
                let venues = ["hyperliquid", "entropy", "lighter", "arcus"];
                let catalog = MarketCatalog::new(EventBus::new(16));
                let mut oracle: HashMap<(String, String), MarketInfo> = HashMap::new();

                for (op_idx, (vi, batch)) in ops.into_iter().enumerate() {
                    let ex = venues[vi];
                    let rows: Vec<MarketInfo> = batch
                        .into_iter()
                        .enumerate()
                        .map(|(j, (si, has_mid, vol))| {
                            let sym = format!("S{si}-USD");
                            let mid = has_mid.then_some(((vi * 100 + op_idx * 10 + j) as u64) + 1);
                            mk_row(ex, &sym, mid, vol)
                        })
                        .collect();

                    oracle.retain(|(kex, _), _| kex != ex);
                    for r in &rows {
                        oracle.insert((r.exchange_id.clone(), r.symbol.clone()), r.clone());
                    }
                    catalog.store(ex, rows);

                    for v in venues {
                        let expected_has = oracle.keys().any(|(kex, _)| kex == v);
                        prop_assert_eq!(catalog.has_rows_for(v), expected_has);

                        let mut expected_list: Vec<MarketInfo> = oracle
                            .iter()
                            .filter(|((kex, _), _)| kex == v)
                            .map(|(_, row)| row.clone())
                            .collect();
                        expected_list.sort_by(|a, b| a.symbol.cmp(&b.symbol));
                        let got_list = catalog.list_exchange(v);
                        prop_assert_eq!(got_list.len(), expected_list.len());
                        for (g, e) in got_list.iter().zip(expected_list.iter()) {
                            prop_assert_eq!(&g.symbol, &e.symbol);
                            prop_assert_eq!(g.market_id, e.market_id);
                        }

                        for si in 0..8usize {
                            let sym = format!("S{si}-USD");
                            let expected_row = oracle.get(&(v.to_string(), sym.clone()));
                            let expected_mid = expected_row.and_then(|r| r.market_id);
                            let expected_spec = expected_row.map(|r| r.split().0);
                            prop_assert_eq!(catalog.market_id(v, &sym), expected_mid);
                            prop_assert_eq!(catalog.get_exact(v, &sym), expected_spec);
                            if let Some(mid) = expected_mid {
                                let matches_mid = oracle
                                    .get(&(v.to_string(), sym.clone()))
                                    .and_then(|r| r.market_id);
                                if matches_mid == Some(mid) {
                                    prop_assert!(catalog.symbol_for_market_id(v, mid).is_some());
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn symbol_for_market_id_o1_index_tracks_store_updates() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        assert_eq!(catalog.symbol_for_market_id("lighter", 7), None);

        let r1 = MarketInfo {
            exchange_id: "lighter".to_string(),
            symbol: "BTC-USDC".to_string(),
            base_symbol: "BTC".to_string(),
            market_id: Some(7),
            mark_px: Some(60_000.0),
            bid_px: None,
            ask_px: None,
            mid_px: None,
            index_px: None,
            funding_rate_raw: None,
            funding_1h: None,
            funding_apr: None,
            next_funding_rate: None,
            next_funding_time: None,
            funding_interval_hours: Some(1.0),
            tick_size: Some(0.1),
            step_size: Some(0.001),
            min_notional: Some(10.0),
            max_leverage: Some(20.0),
            maintenance_margin_fraction: None,
            settlement_currency: "USDC".to_string(),
            open_interest_usd: None,
            volume_24h_usd: Some(1_000_000.0),
            change_24h: None,
            updated_at: 1,
            quote_at: Some(1),
        };
        let mut r2 = r1.clone();
        r2.symbol = "ETH-USDC".to_string();
        r2.base_symbol = "ETH".to_string();
        r2.market_id = Some(42);
        r2.mark_px = Some(3_000.0);

        catalog.store("lighter", vec![r1.clone(), r2]);
        assert_eq!(
            catalog.symbol_for_market_id("lighter", 7).as_deref(),
            Some("BTC-USDC")
        );
        assert_eq!(
            catalog.symbol_for_market_id("lighter", 42).as_deref(),
            Some("ETH-USDC")
        );
        assert_eq!(catalog.symbol_for_market_id("lighter", 99), None);

        // Replacing the venue's catalog removes stale market_ids from the index.
        catalog.store("lighter", vec![r1]);
        assert_eq!(
            catalog.symbol_for_market_id("lighter", 7).as_deref(),
            Some("BTC-USDC")
        );
        assert_eq!(catalog.symbol_for_market_id("lighter", 42), None);

        // rank_common_symbols_arc returns identical Arc allocation on cache hit.
        let a1 = catalog.rank_common_symbols_arc("lighter", "lighter", "perp", 500.0);
        let a2 = catalog.rank_common_symbols_arc("lighter", "lighter", "perp", 500.0);
        assert!(Arc::ptr_eq(&a1, &a2));
    }

    #[test]
    fn store_preserves_funding_and_dynamic_fields_when_new_row_is_none() {
        let catalog = MarketCatalog::new(EventBus::new(16));
        let prev = MarketInfo {
            exchange_id: "popdex".to_string(),
            symbol: "BTCUSDT".to_string(),
            base_symbol: "BTC".to_string(),
            market_id: Some(1),
            mark_px: Some(60_000.0),
            bid_px: Some(59_990.0),
            ask_px: Some(60_010.0),
            mid_px: Some(60_000.0),
            index_px: Some(59_995.0),
            funding_rate_raw: Some(0.0008),
            funding_1h: Some(0.0001),
            funding_apr: Some(87.6),
            next_funding_rate: Some(0.0009),
            next_funding_time: Some(1_700_003_600_000),
            funding_interval_hours: Some(8.0),
            tick_size: Some(0.1),
            step_size: Some(0.001),
            min_notional: Some(5.0),
            max_leverage: Some(20.0),
            maintenance_margin_fraction: None,
            settlement_currency: "USDT".to_string(),
            open_interest_usd: Some(1_000_000.0),
            volume_24h_usd: Some(5_000_000.0),
            change_24h: Some(0.025),
            updated_at: 1,
            quote_at: Some(1),
        };
        catalog.store("popdex", vec![prev]);

        let refreshed = MarketInfo {
            exchange_id: "popdex".to_string(),
            symbol: "BTCUSDT".to_string(),
            base_symbol: "BTC".to_string(),
            market_id: Some(1),
            mark_px: None,
            bid_px: None,
            ask_px: None,
            mid_px: None,
            index_px: None,
            funding_rate_raw: None,
            funding_1h: None,
            funding_apr: None,
            next_funding_rate: None,
            next_funding_time: None,
            funding_interval_hours: Some(8.0),
            tick_size: Some(0.1),
            step_size: Some(0.001),
            min_notional: Some(5.0),
            max_leverage: Some(20.0),
            maintenance_margin_fraction: None,
            settlement_currency: "USDT".to_string(),
            open_interest_usd: None,
            volume_24h_usd: None,
            change_24h: None,
            updated_at: 2,
            quote_at: None,
        };
        catalog.store("popdex", vec![refreshed]);

        let stored = catalog.list_exchange("popdex");
        assert_eq!(stored.len(), 1);
        let row = &stored[0];
        assert_eq!(row.funding_rate_raw, Some(0.0008));
        assert_eq!(row.funding_1h, Some(0.0001));
        assert_eq!(row.index_px, Some(59_995.0));
        assert_eq!(row.change_24h, Some(0.025));
        assert_eq!(row.funding_apr, Some(87.6));
        assert_eq!(row.mark_px, Some(60_000.0));
        assert_eq!(row.quote_at, Some(1));
    }

    #[test]
    fn store_updates_quote_at_when_incoming_core_field_present() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus);

        let prev = MarketInfo {
            exchange_id: "popdex".to_string(),
            symbol: "ETHUSDT".to_string(),
            base_symbol: "ETH".to_string(),
            market_id: Some(2),
            mark_px: Some(3_000.0),
            bid_px: None,
            ask_px: None,
            mid_px: None,
            index_px: None,
            funding_rate_raw: Some(0.0001),
            funding_1h: None,
            funding_apr: None,
            next_funding_rate: None,
            next_funding_time: None,
            funding_interval_hours: Some(8.0),
            tick_size: Some(0.01),
            step_size: Some(0.001),
            min_notional: Some(5.0),
            max_leverage: Some(20.0),
            maintenance_margin_fraction: None,
            settlement_currency: "USDT".to_string(),
            open_interest_usd: None,
            volume_24h_usd: None,
            change_24h: None,
            updated_at: 1,
            quote_at: Some(1_000),
        };
        catalog.store("popdex", vec![prev]);

        let refreshed = MarketInfo {
            exchange_id: "popdex".to_string(),
            symbol: "ETHUSDT".to_string(),
            base_symbol: "ETH".to_string(),
            market_id: Some(2),
            mark_px: Some(3_050.0),
            bid_px: None,
            ask_px: None,
            mid_px: None,
            index_px: None,
            funding_rate_raw: None,
            funding_1h: None,
            funding_apr: None,
            next_funding_rate: None,
            next_funding_time: None,
            funding_interval_hours: Some(8.0),
            tick_size: Some(0.01),
            step_size: Some(0.001),
            min_notional: Some(5.0),
            max_leverage: Some(20.0),
            maintenance_margin_fraction: None,
            settlement_currency: "USDT".to_string(),
            open_interest_usd: None,
            volume_24h_usd: None,
            change_24h: None,
            updated_at: 2,
            quote_at: Some(9_000),
        };
        catalog.store("popdex", vec![refreshed]);

        let rows = catalog.list_exchange("popdex");
        let row = &rows[0];
        assert_eq!(row.mark_px, Some(3_050.0));
        assert_eq!(row.funding_rate_raw, Some(0.0001));
        assert_eq!(row.quote_at, Some(9_000));
    }

    #[test]
    fn apply_quotes_only_advances_quote_at_on_core_fields() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus);

        let initial = MarketInfo {
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            base_symbol: "BTC".to_string(),
            market_id: Some(1),
            mark_px: Some(90_000.0),
            bid_px: None,
            ask_px: None,
            mid_px: None,
            index_px: None,
            funding_rate_raw: None,
            funding_1h: None,
            funding_apr: None,
            next_funding_rate: None,
            next_funding_time: None,
            funding_interval_hours: Some(1.0),
            tick_size: Some(1.0),
            step_size: Some(0.001),
            min_notional: Some(10.0),
            max_leverage: Some(50.0),
            maintenance_margin_fraction: None,
            settlement_currency: "USDC".to_string(),
            open_interest_usd: Some(1_000_000.0),
            volume_24h_usd: Some(2_000_000.0),
            change_24h: Some(0.01),
            updated_at: 100,
            quote_at: Some(1_000),
        };
        catalog.store("hyperliquid", vec![initial]);

        // Only 24h stats update -> must NOT bump quote_at
        let stats_only = QuoteUpdate {
            symbol: "BTC".to_string(),
            mark_px: None,
            index_px: None,
            funding_rate_raw: None,
            funding_1h: None,
            funding_apr: None,
            next_funding_rate: None,
            next_funding_time: None,
            volume_24h_usd: Some(3_000_000.0),
            open_interest_usd: Some(1_500_000.0),
            change_24h: Some(0.02),
        };
        assert_eq!(catalog.apply_quotes("hyperliquid", vec![stats_only], 5_000), 1);
        let rows = catalog.list_exchange("hyperliquid");
        let row = &rows[0];
        assert_eq!(row.volume_24h_usd, Some(3_000_000.0));
        assert_eq!(row.quote_at, Some(1_000));

        // All None -> must NOT bump quote_at
        let empty = QuoteUpdate {
            symbol: "BTC".to_string(),
            mark_px: None,
            index_px: None,
            funding_rate_raw: None,
            funding_1h: None,
            funding_apr: None,
            next_funding_rate: None,
            next_funding_time: None,
            volume_24h_usd: None,
            open_interest_usd: None,
            change_24h: None,
        };
        assert_eq!(catalog.apply_quotes("hyperliquid", vec![empty], 6_000), 0);
        let rows = catalog.list_exchange("hyperliquid");
        let row = &rows[0];
        assert_eq!(row.quote_at, Some(1_000));

        // Core price field -> MUST bump quote_at
        let core = QuoteUpdate {
            symbol: "BTC".to_string(),
            mark_px: Some(90_500.0),
            index_px: None,
            funding_rate_raw: None,
            funding_1h: None,
            funding_apr: None,
            next_funding_rate: None,
            next_funding_time: None,
            volume_24h_usd: None,
            open_interest_usd: None,
            change_24h: None,
        };
        assert_eq!(catalog.apply_quotes("hyperliquid", vec![core], 7_000), 1);
        let rows = catalog.list_exchange("hyperliquid");
        let row = &rows[0];
        assert_eq!(row.mark_px, Some(90_500.0));
        assert_eq!(row.quote_at, Some(7_000));
    }

    #[test]
    fn is_exchange_stale_checks_errors_and_quote_at() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus);
        let now = crate::core::util::now_ms();

        // Unknown exchange is stale.
        assert!(catalog.is_exchange_stale("unknown", 60_000));

        let fresh = MarketInfo {
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            base_symbol: "BTC".to_string(),
            market_id: Some(1),
            mark_px: Some(90_000.0),
            bid_px: None,
            ask_px: None,
            mid_px: None,
            index_px: None,
            funding_rate_raw: None,
            funding_1h: None,
            funding_apr: None,
            next_funding_rate: None,
            next_funding_time: None,
            funding_interval_hours: Some(1.0),
            tick_size: Some(1.0),
            step_size: Some(0.001),
            min_notional: Some(10.0),
            max_leverage: Some(50.0),
            maintenance_margin_fraction: None,
            settlement_currency: "USDC".to_string(),
            open_interest_usd: None,
            volume_24h_usd: None,
            change_24h: None,
            updated_at: now,
            quote_at: Some(now),
        };
        catalog.store("hyperliquid", vec![fresh]);
        assert!(!catalog.is_exchange_stale("hyperliquid", 60_000));

        // Old quote_at is stale.
        let mut old = catalog.list_exchange("hyperliquid").into_iter().next().unwrap();
        old.quote_at = Some(now - 120_000);
        catalog.store("hyperliquid", vec![old]);
        assert!(catalog.is_exchange_stale("hyperliquid", 60_000));

        // Recorded refresh error makes even a fresh exchange stale.
        let mut fresh_again = catalog.list_exchange("hyperliquid").into_iter().next().unwrap();
        fresh_again.quote_at = Some(now);
        catalog.store("hyperliquid", vec![fresh_again]);
        catalog.log_refresh_error("hyperliquid", "boom".to_string());
        assert!(catalog.is_exchange_stale("hyperliquid", 60_000));
    }
}
