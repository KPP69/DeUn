use crate::AppState;
use std::sync::Arc;
use std::time::Instant;
use tauri::State;

/// Credential-form definitions straight from the venue registry.
/// The frontend renders the account form from this alone (no per-exchange
/// table on the frontend). Reads static data only.
#[tauri::command]
pub fn get_venue_schemas() -> Vec<crate::venues::VenueSchema> {
    crate::venues::venue_schemas()
}

/// Search the market catalog by base symbol (exact or prefix) or native
/// symbol (substring, case insensitive), restricted to the checked
/// exchanges. Zero-network: it reads only the in-memory
/// catalog (SQLite-backed at startup) and never awaits a fetch. An
/// empty catalog answers "目录未就绪，正在拉取" and triggers one
/// background refresh; a miss on a loaded catalog triggers one
/// background refresh of the checked exchanges (60s backoff inside),
/// and the page re-searches once when `CatalogUpdated` arrives.
/// Prices come from WS frames; rows with no frame after 5s get one
/// background REST fill for the top 5 rows. An empty query returns
/// nothing — the Data page never dumps the whole market over IPC.
#[tauri::command]
pub async fn search_market_info(
    state: State<'_, Arc<AppState>>,
    query: String,
    exchange_ids: Vec<String>,
) -> Result<Vec<crate::core::market::MarketInfo>, String> {
    use crate::market::catalog::MarketCatalog;
    let started = Instant::now();
    if query.trim().is_empty() {
        return Ok(vec![]);
    }
    let rows = state.catalog.search(&query, &exchange_ids);
    let venues = exchange_ids.len();
    if rows.is_empty() {
        // Miss: one background refresh of the checked exchanges (the
        // gate inside skips fresh/backed-off ones); the page
        // re-searches once when `CatalogUpdated` arrives.
        let catalog = state.catalog.clone();
        let ids = exchange_ids.clone();
        tauri::async_runtime::spawn(async move {
            catalog.refresh_exchanges(&ids, false).await;
        });
        let took = started.elapsed().as_millis();
        let log_q: String = query.chars().take(64).map(|c| if c.is_control() { ' ' } else { c }).collect();
        tracing::info!("search q={log_q:?} venues={venues} hits=0 took={took}ms network=0");
        if !exchange_ids.iter().any(|id| state.catalog.has_rows_for(id)) {
            return Err("目录未就绪，正在拉取".to_string());
        }
        return Ok(vec![]);
    }
    // Rows on screen: if any of the top 5 rows are missing BBO (and WS is not
    // fresh), enrich them immediately in the background (throttled by
    // `claim_fallback_slot()`). No artificial 5s delay.
    let stale: Vec<_> = MarketCatalog::stale_top5(&rows, |ex, sym| {
        state
            .streams
            .is_stale(&(ex.to_string(), sym.to_string()))
    })
    .into_iter()
    .filter(|r| r.bid_px.is_none() || r.ask_px.is_none())
    .collect();
    if !stale.is_empty() && state.catalog.claim_fallback_slot() {
        let catalog = state.catalog.clone();
        let bus = state.bus.clone();
        tauri::async_runtime::spawn(async move {
            if catalog.merge_enriched(stale).await {
                bus.publish(crate::bus::AppEvent::CatalogUpdated);
            }
        });
    }
    let took = started.elapsed().as_millis();
    let log_q: String = query.chars().take(64).map(|c| if c.is_control() { ' ' } else { c }).collect();
    tracing::info!(
        "search q={log_q:?} venues={venues} hits={} took={took}ms network=0",
        rows.len()
    );
    Ok(rows)
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct CatalogRefresh {
    pub count: usize,
    #[cfg_attr(test, ts(type = "number"))]
    pub updated_at: i64,
}

/// Manually refresh the checked exchanges (ignoring the 30s cache).
/// Fire-and-forget: the refresh runs in the background and
/// this returns immediately with the current snapshot; the page
/// re-searches when `CatalogUpdated` arrives. Async commands with a
/// `State` input must return a `Result` (Tauri requirement).
#[tauri::command]
pub async fn refresh_market_catalog(
    state: State<'_, Arc<AppState>>,
    exchange_ids: Vec<String>,
) -> Result<CatalogRefresh, String> {
    let catalog = state.catalog.clone();
    tauri::async_runtime::spawn(async move {
        catalog.refresh_exchanges(&exchange_ids, true).await;
    });
    Ok(CatalogRefresh {
        count: state.catalog.len(),
        updated_at: state.catalog.last_success_at().unwrap_or(0),
    })
}

/// Batch quote refresh for the checked exchanges: one batch
/// endpoint per venue, merged memory-only (SQLite instruments and the
/// "目录更新于" timestamp are untouched). Returns per-venue ok/rows/
/// error. `force` (the refresh button) bypasses the 30s failure
/// backoff. Unlike the catalog refresh this awaits the fetches (each capped at 10s, venues
/// concurrent), so the caller knows the outcome; the page re-searches
/// when `CatalogUpdated` arrives.
#[tauri::command]
pub async fn refresh_quotes(
    state: State<'_, Arc<AppState>>,
    exchange_ids: Vec<String>,
    force: bool,
) -> Result<Vec<crate::market::catalog::QuoteVenueResult>, String> {
    Ok(state.catalog.refresh_quotes(&exchange_ids, force).await)
}

/// Per-venue catalog status for the System page and the Data page
/// refresh button: row count, newest row time ("目录更新于"), and
/// the last refresh error, plus the log directory path. Sync
/// command — reads memory only.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct VenueCatalogStatus {
    pub exchange_id: String,
    #[cfg_attr(test, ts(type = "number | null"))]
    pub updated_at: Option<i64>,
    pub rows: usize,
    pub error: Option<String>,
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct CatalogStatus {
    pub venues: Vec<VenueCatalogStatus>,
    pub log_dir: String,
    pub data_dir: String,
}

#[tauri::command]
pub fn get_catalog_status(state: State<'_, Arc<AppState>>) -> CatalogStatus {
    let venues = crate::venues::all()
        .iter()
        .map(|v| v.id())
        .map(|id| {
            let (rows, updated_at) = state.catalog.venue_status(id);
            VenueCatalogStatus {
                exchange_id: id.to_string(),
                updated_at,
                rows,
                error: state.catalog.last_refresh_error(id),
            }
        })
        .collect();
    CatalogStatus {
        venues,
        log_dir: state.paths.log_dir.display().to_string(),
        data_dir: state.paths.data_dir.display().to_string(),
    }
}

const MAX_STREAM_SYMBOL_KEYS: usize = 512;

fn normalize_stream_symbol_keys(
    keys: Vec<crate::data_engine::realtime::StreamKeyInput>,
) -> Vec<(String, String)> {
    let mut seen = std::collections::HashSet::with_capacity(keys.len().min(MAX_STREAM_SYMBOL_KEYS));
    let mut out = Vec::with_capacity(keys.len().min(MAX_STREAM_SYMBOL_KEYS));
    for k in keys {
        let ex = k.exchange_id.trim();
        let sym = k.symbol.trim();
        if ex.is_empty() || sym.is_empty() {
            continue;
        }
        let pair = (ex.to_string(), sym.to_string());
        if seen.insert(pair.clone()) {
            out.push(pair);
            if out.len() >= MAX_STREAM_SYMBOL_KEYS {
                break;
            }
        }
    }
    out
}

/// Reconcile the on-demand realtime streams with the symbols on screen.
/// The Data page calls this whenever its search hits change (and with
/// an empty list when the query is cleared or the page is left): new
/// keys start streaming, removed keys are unsubscribed at once. Sync
/// command — the engine diffs the set itself, so repeat calls with the
/// same keys are no-ops.
#[tauri::command]
pub fn set_stream_symbols(
    state: State<'_, Arc<AppState>>,
    keys: Vec<crate::data_engine::realtime::StreamKeyInput>,
    owner: Option<String>,
) {
    let keys = normalize_stream_symbol_keys(keys);
    let owner = match owner.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) if s.starts_with("page:") => s.to_string(),
        Some(s) => format!("page:{s}"),
        None => "page:ui".to_string(),
    };
    if keys.is_empty() {
        state.streams.release_all_for(&owner, "行情页清空/离开");
    } else {
        state.streams.replace_wanted_for(&owner, keys);
    }
}

/// Rank symbols traded on both `exchange_a` and `exchange_b` by cross-venue
/// spread and liquidity, for Auto-mode strategy selection and UI display.
#[tauri::command]
pub fn rank_common_symbols(
    exchange_a: String,
    exchange_b: String,
    kind: String,
    state: State<'_, Arc<AppState>>,
) -> Result<Vec<crate::market::catalog::CommonSymbolRank>, String> {
    Ok(state
        .catalog
        .rank_common_symbols(&exchange_a, &exchange_b, &kind))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_stream_symbol_keys_filters_dedups_and_caps() {
        let mut input = vec![
            crate::data_engine::realtime::StreamKeyInput {
                exchange_id: "  ".into(),
                symbol: "BTC".into(),
            },
            crate::data_engine::realtime::StreamKeyInput {
                exchange_id: "hl".into(),
                symbol: "".into(),
            },
            crate::data_engine::realtime::StreamKeyInput {
                exchange_id: " hl ".into(),
                symbol: " BTC ".into(),
            },
            crate::data_engine::realtime::StreamKeyInput {
                exchange_id: "hl".into(),
                symbol: "BTC".into(),
            },
        ];
        for i in 0..600 {
            input.push(crate::data_engine::realtime::StreamKeyInput {
                exchange_id: "ex".into(),
                symbol: format!("SYM{i}"),
            });
        }
        let out = normalize_stream_symbol_keys(input);
        assert_eq!(out.len(), MAX_STREAM_SYMBOL_KEYS);
        assert_eq!(out[0], ("hl".into(), "BTC".into()));
        assert_eq!(out[1], ("ex".into(), "SYM0".into()));
    }
}
