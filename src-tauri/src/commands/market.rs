//! Market catalog, quote refresh, common-symbol ranking, and live stream commands.

use std::sync::Arc;

use deun_core::{AccountLive, MarketInfo, OrderBook};
use deun_market_data::CommonSymbolRank;
use deun_venues::common::now_ms;
use serde::{Deserialize, Serialize};
use tauri::State;

use crate::state::{AppState, LogEntry};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogRefresh {
    pub count: usize,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuoteVenueResultDto {
    pub exchange_id: String,
    pub ok: bool,
    pub rows: usize,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VenueCatalogStatus {
    pub exchange_id: String,
    pub updated_at: Option<i64>,
    pub rows: usize,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogStatus {
    pub venues: Vec<VenueCatalogStatus>,
    pub log_dir: String,
    pub data_dir: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamKeyInput {
    pub exchange_id: String,
    pub symbol: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeSnapshot {
    pub books: Vec<OrderBook>,
    pub live: Vec<AccountLive>,
    pub logs: Vec<LogEntry>,
}

#[tauri::command]
pub async fn search_market_info(
    state: State<'_, Arc<AppState>>,
    query: String,
    exchange_ids: Vec<String>,
) -> Result<Vec<MarketInfo>, String> {
    Ok(state.catalog.search(&query, &exchange_ids))
}

#[tauri::command]
pub async fn rank_common_symbols(
    state: State<'_, Arc<AppState>>,
    exchange_a: String,
    exchange_b: String,
    kind: String,
) -> Result<Vec<CommonSymbolRank>, String> {
    Ok(state
        .catalog
        .rank_common_symbols(&exchange_a, &exchange_b, &kind))
}

#[tauri::command]
pub async fn refresh_market_catalog(
    state: State<'_, Arc<AppState>>,
    exchange_ids: Vec<String>,
) -> Result<CatalogRefresh, String> {
    state.catalog.refresh_exchanges(&exchange_ids, true).await;
    let exported = state.catalog.export_instruments(None);
    let st = Arc::clone(&state);
    let _ = tokio::task::spawn_blocking(move || {
        st.storage.save_instruments(&exported);
    })
    .await;
    Ok(CatalogRefresh {
        count: state.catalog.len(),
        updated_at: state.catalog.last_success_at().unwrap_or_else(now_ms),
    })
}

#[tauri::command]
pub async fn refresh_quotes(
    state: State<'_, Arc<AppState>>,
    exchange_ids: Vec<String>,
    force: bool,
) -> Result<Vec<QuoteVenueResultDto>, String> {
    let raw = state.catalog.refresh_quotes(&exchange_ids, force).await;
    Ok(raw
        .into_iter()
        .map(|r| QuoteVenueResultDto {
            exchange_id: r.exchange_id,
            ok: r.ok,
            rows: r.updated,
            error: r.error,
        })
        .collect())
}

#[tauri::command]
pub async fn get_catalog_status(state: State<'_, Arc<AppState>>) -> Result<CatalogStatus, String> {
    let venues = deun_venues::all_public_venues()
        .iter()
        .map(|v| {
            let id = v.id();
            let (rows, updated_at) = state.catalog.venue_status(id);
            VenueCatalogStatus {
                exchange_id: id.to_string(),
                updated_at,
                rows,
                error: state.catalog.last_refresh_error(id),
            }
        })
        .collect();
    Ok(CatalogStatus {
        venues,
        log_dir: state.log_dir.display().to_string(),
        data_dir: state.data_dir.display().to_string(),
    })
}

#[tauri::command]
pub async fn set_stream_symbols(
    state: State<'_, Arc<AppState>>,
    keys: Vec<StreamKeyInput>,
    owner: Option<String>,
) -> Result<(), String> {
    let mapped: Vec<(String, String)> = keys
        .into_iter()
        .map(|k| (k.exchange_id, k.symbol))
        .collect();
    match owner.as_deref() {
        Some(o) if !o.trim().is_empty() => {
            state.realtime.replace_wanted_for(o.trim(), mapped);
        }
        _ => {
            state.realtime.set_wanted(mapped);
        }
    }
    Ok(())
}

#[tauri::command]
pub async fn get_runtime_snapshot(state: State<'_, Arc<AppState>>) -> Result<RuntimeSnapshot, String> {
    Ok(RuntimeSnapshot {
        books: state.realtime.all_books(),
        live: state.accounts.all_live(),
        logs: state.recent_logs(),
    })
}
