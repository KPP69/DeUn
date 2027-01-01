//! PopDEX market catalog & batch quote refresh.
//!
//! Official REST endpoints:
//! - `GET /api/v1/config/symbols?category=Futures`
//! - `GET /api/v1/market/tickers?category=Futures&limit=100`
//! - `GET /api/v1/market/funding-rate?limit=100`

use std::collections::HashMap;

use serde_json::Value;

use super::POPDEX_REST_URL;
use crate::core::market::{
    funding_1h_from, funding_apr_pct, get_json, next_hour_utc_ms, opt_f64, MarketInfo, QuoteUpdate,
};
use crate::core::symbol::normalize_base_symbol;
use crate::core::util::now_ms;
use crate::venues::common::to_ms;

/// Lightweight cached market spec for order execution & symbol_id lookup.
#[derive(Clone, Debug)]
pub(crate) struct PopdexMarketSpec {
    pub(crate) symbol_id: u16,
    pub(crate) symbol: String,
    pub(crate) tick_size: f64,
    pub(crate) step_size: f64,
    pub(crate) min_qty: f64,
    pub(crate) min_notional: f64,
}

#[derive(Clone, Debug, Default)]
struct TickerRow {
    last_price: Option<f64>,
    mark_price: Option<f64>,
    index_price: Option<f64>,
    funding_rate: Option<f64>,
    volume_24h_usd: Option<f64>,
    open_interest_qty: Option<f64>,
    change_24h: Option<f64>,
}

#[derive(Clone, Debug, Default)]
struct FundingRow {
    funding_rate: Option<f64>,
    interval_hours: Option<f64>,
    next_funding_time: Option<i64>,
}

fn parse_u16_any(v: &Value) -> Option<u16> {
    v.as_u64()
        .and_then(|u| u16::try_from(u).ok())
        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u16>().ok()))
}

fn parse_i64_any(v: &Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_u64().and_then(|u| i64::try_from(u).ok()))
        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
}

fn unwrap_popdex_data<'a>(v: &'a Value, context: &str) -> Result<&'a Value, String> {
    if let Some(code) = super::rest::extract_popdex_error_code(v) {
        let msg = crate::venues::common::sanitize_http_error_body(
            v["msg"].as_str().unwrap_or("unknown error"),
            200,
        );
        return Err(format!("PopDEX {context} 返回错误 code={code}: {msg}"));
    }
    Ok(&v["data"])
}

fn parse_tickers_map(rows: &[Value]) -> HashMap<String, TickerRow> {
    let mut map = HashMap::new();
    for item in rows {
        let sym = item["symbol"].as_str().unwrap_or("").trim();
        if sym.is_empty() {
            continue;
        }
        let cat = item["category"].as_str().unwrap_or("Futures");
        if !cat.eq_ignore_ascii_case("Futures") {
            continue;
        }
        map.insert(
            sym.to_string(),
            TickerRow {
                last_price: opt_f64(&item["lastPrice"]).filter(|x| *x > 0.0),
                mark_price: opt_f64(&item["markPrice"]).filter(|x| *x > 0.0),
                index_price: opt_f64(&item["indexPrice"]).filter(|x| *x > 0.0),
                funding_rate: opt_f64(&item["fundingRate"]),
                volume_24h_usd: opt_f64(&item["turnover24h"]).filter(|x| *x >= 0.0),
                open_interest_qty: opt_f64(&item["openInterest"]).filter(|x| *x >= 0.0),
                change_24h: opt_f64(&item["price24hPcnt"]),
            },
        );
    }
    map
}

fn parse_funding_map(rows: &[Value]) -> HashMap<String, FundingRow> {
    let mut map = HashMap::new();
    for item in rows {
        let sym = item["symbol"].as_str().unwrap_or("").trim();
        if sym.is_empty() {
            continue;
        }
        map.insert(
            sym.to_string(),
            FundingRow {
                funding_rate: opt_f64(&item["fundingRate"]),
                interval_hours: opt_f64(&item["fundingRateInterval"]).filter(|x| *x > 0.0),
                next_funding_time: parse_i64_any(&item["nextUpdate"])
                    .filter(|&t| t > 0)
                    .map(to_ms),
            },
        );
    }
    map
}

/// Parse `/api/v1/config/symbols?category=Futures` into lightweight specs for order routing.
pub(crate) fn parse_symbol_specs(v: &Value) -> Result<Vec<PopdexMarketSpec>, String> {
    let data = unwrap_popdex_data(v, "symbols")?;
    let arr = data
        .as_array()
        .ok_or_else(|| "PopDEX symbols data 不是数组".to_string())?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let cat = item["category"].as_str().unwrap_or("");
        if !cat.eq_ignore_ascii_case("Futures") {
            continue;
        }
        let status = item["status"].as_str().unwrap_or("Trading");
        if !status.eq_ignore_ascii_case("Trading") && !status.eq_ignore_ascii_case("Online") {
            continue;
        }
        let Some(symbol_id) = parse_u16_any(&item["symbolId"]) else {
            continue;
        };
        let symbol = item["symbol"].as_str().unwrap_or("").trim();
        if symbol.is_empty() {
            continue;
        }
        let Some(tick_size) = opt_f64(&item["tickSize"]).filter(|x| *x > 0.0) else {
            continue;
        };
        let Some(step_size) = opt_f64(&item["lotSize"]).filter(|x| *x > 0.0) else {
            continue;
        };
        out.push(PopdexMarketSpec {
            symbol_id,
            symbol: symbol.to_string(),
            tick_size,
            step_size,
            min_qty: opt_f64(&item["minQty"])
                .filter(|x| *x > 0.0)
                .unwrap_or(step_size),
            min_notional: opt_f64(&item["minNotional"])
                .filter(|x| *x > 0.0)
                .unwrap_or(0.0),
        });
    }
    Ok(out)
}

/// Assemble standardized `MarketInfo` rows from symbols, tickers, and funding-rate payloads.
pub(crate) fn assemble_popdex_markets(
    symbols_v: &Value,
    ticker_rows: &[Value],
    funding_rows: &[Value],
    now: i64,
) -> Result<Vec<MarketInfo>, String> {
    let data = unwrap_popdex_data(symbols_v, "symbols")?;
    let arr = data
        .as_array()
        .ok_or_else(|| "PopDEX symbols data 不是数组".to_string())?;
    let tickers = parse_tickers_map(ticker_rows);
    let fundings = parse_funding_map(funding_rows);

    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let cat = item["category"].as_str().unwrap_or("");
        if !cat.eq_ignore_ascii_case("Futures") {
            continue;
        }
        let status = item["status"].as_str().unwrap_or("Trading");
        if !status.eq_ignore_ascii_case("Trading") && !status.eq_ignore_ascii_case("Online") {
            continue;
        }
        let symbol = item["symbol"].as_str().unwrap_or("").trim();
        if symbol.is_empty() {
            continue;
        }
        let market_id = parse_u16_any(&item["symbolId"]).map(u64::from);
        let base_raw = item["baseToken"].as_str().unwrap_or(symbol);
        let base_symbol = normalize_base_symbol(base_raw);
        let settlement_currency = item["settlementToken"]
            .as_str()
            .or_else(|| item["quoteToken"].as_str())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("USDT")
            .trim()
            .to_string();

        let ticker = tickers.get(symbol);
        let funding = fundings.get(symbol);

        let mark_px = ticker.and_then(|t| t.mark_price.or(t.last_price));
        let index_px = ticker.and_then(|t| t.index_price);
        let open_interest_usd = ticker
            .and_then(|t| t.open_interest_qty)
            .and_then(|oi| mark_px.map(|px| oi * px));

        let interval_h = funding
            .and_then(|f| f.interval_hours)
            .or_else(|| opt_f64(&item["fundingInterval"]).filter(|x| *x > 0.0));
        let funding_raw = funding
            .and_then(|f| f.funding_rate)
            .or_else(|| ticker.and_then(|t| t.funding_rate));
        let funding_1h = match (funding_raw, interval_h) {
            (Some(r), Some(iv)) if iv > 0.0 => Some(funding_1h_from(r, iv)),
            _ => None,
        };
        let funding_apr = funding_1h.map(funding_apr_pct);
        let next_funding_time = funding.and_then(|f| f.next_funding_time).or_else(|| {
            interval_h
                .filter(|&iv| (iv - 1.0).abs() < 1e-9)
                .map(|_| next_hour_utc_ms(now))
        });

        let quote_at = if mark_px.is_some() || funding_raw.is_some() {
            Some(now)
        } else {
            None
        };

        out.push(MarketInfo {
            exchange_id: "popdex".to_string(),
            symbol: symbol.to_string(),
            base_symbol,
            market_id,
            settlement_currency,
            max_leverage: opt_f64(&item["defaultLeverage"]).filter(|x| *x > 0.0),
            maintenance_margin_fraction: None,
            tick_size: opt_f64(&item["tickSize"]).filter(|x| *x > 0.0),
            step_size: opt_f64(&item["lotSize"]).filter(|x| *x > 0.0),
            min_notional: opt_f64(&item["minNotional"]).filter(|x| *x > 0.0),
            bid_px: None,
            ask_px: None,
            mid_px: None,
            mark_px,
            index_px,
            funding_rate_raw: funding_raw,
            next_funding_rate: None,
            funding_interval_hours: interval_h,
            funding_1h,
            funding_apr,
            next_funding_time,
            volume_24h_usd: ticker.and_then(|t| t.volume_24h_usd),
            open_interest_usd,
            change_24h: ticker.and_then(|t| t.change_24h),
            quote_at,
            updated_at: now,
        });
    }
    Ok(out)
}

async fn fetch_paginated_list(
    http: &reqwest::Client,
    base_url: &str,
    context: &str,
) -> Result<Vec<Value>, String> {
    let mut all = Vec::new();
    let mut cursor = "0".to_string();
    let mut seen_cursors = std::collections::HashSet::new();
    seen_cursors.insert(cursor.clone());
    for _ in 0..20 {
        let sep = if base_url.contains('?') { '&' } else { '?' };
        let encoded_cursor = super::rest::percent_encode_query_component(&cursor);
        let url = format!("{base_url}{sep}cursor={encoded_cursor}&limit=100");
        let v = get_json(http, &url).await?;
        let data = unwrap_popdex_data(&v, context)?;
        let Some(arr) = data.as_array() else {
            break;
        };
        if arr.is_empty() {
            break;
        }
        let batch_len = arr.len();
        all.extend(arr.iter().cloned());
        let next_cursor = v["nextCursor"]
            .as_str()
            .or_else(|| v["cursor"].as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        if batch_len < 100 || next_cursor.is_empty() || !seen_cursors.insert(next_cursor.clone()) {
            break;
        }
        cursor = next_cursor;
    }
    Ok(all)
}

pub(crate) async fn fetch_popdex_symbol_specs(
    http: &reqwest::Client,
) -> Result<Vec<PopdexMarketSpec>, String> {
    let url = format!("{POPDEX_REST_URL}/api/v1/config/symbols?category=Futures");
    let v = get_json(http, &url).await?;
    parse_symbol_specs(&v)
}

pub(crate) async fn fetch_popdex_markets(
    http: &reqwest::Client,
) -> Result<Vec<MarketInfo>, String> {
    let symbols_url = format!("{POPDEX_REST_URL}/api/v1/config/symbols?category=Futures");
    let tickers_url = format!("{POPDEX_REST_URL}/api/v1/market/tickers?category=Futures");
    let funding_url = format!("{POPDEX_REST_URL}/api/v1/market/funding-rate");

    let (symbols_res, tickers_res, funding_res) = tokio::join!(
        get_json(http, &symbols_url),
        fetch_paginated_list(http, &tickers_url, "tickers"),
        fetch_paginated_list(http, &funding_url, "funding-rate"),
    );

    let symbols_v = symbols_res?;
    let ticker_rows = tickers_res?;
    let funding_rows = funding_res?;
    assemble_popdex_markets(&symbols_v, &ticker_rows, &funding_rows, now_ms())
}

pub(crate) async fn fetch_popdex_quotes(
    http: &reqwest::Client,
) -> Result<Vec<QuoteUpdate>, String> {
    let rows = fetch_popdex_markets(http).await?;
    Ok(rows.iter().map(MarketInfo::to_quote_update).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_popdex_catalog_fixture() {
        let symbols: Value = serde_json::json!({
            "code": "200",
            "msg": "success",
            "data": [
                {
                    "symbolId": "2",
                    "symbol": "ETHUSDT",
                    "baseToken": "ETH",
                    "quoteToken": "USDT",
                    "settlementToken": "USDT",
                    "category": "Futures",
                    "status": "Trading",
                    "tickSize": "0.1",
                    "lotSize": "0.01",
                    "minQty": "0.01",
                    "minNotional": "5",
                    "defaultLeverage": "20",
                    "fundingInterval": "8"
                },
                {
                    "symbolId": "99",
                    "symbol": "ETHUSDT",
                    "baseToken": "ETH",
                    "quoteToken": "USDT",
                    "category": "Spot",
                    "status": "Trading"
                }
            ]
        });
        let tickers = vec![serde_json::json!({
            "category": "Futures",
            "symbolId": "2",
            "symbol": "ETHUSDT",
            "lastPrice": "3000.5",
            "markPrice": "3001.0",
            "indexPrice": "3000.8",
            "turnover24h": "12500000",
            "openInterest": "1000",
            "price24hPcnt": "0.025",
            "fundingRate": "0.00008"
        })];
        let fundings = vec![serde_json::json!({
            "symbolId": "2",
            "symbol": "ETHUSDT",
            "fundingRate": "0.00008",
            "fundingRateInterval": "8",
            "nextUpdate": "1743062400000"
        })];

        let rows = assemble_popdex_markets(&symbols, &tickers, &fundings, 1_743_050_000_000)
            .expect("assemble ok");
        assert_eq!(rows.len(), 1);
        let eth = &rows[0];
        assert_eq!(eth.exchange_id, "popdex");
        assert_eq!(eth.symbol, "ETHUSDT");
        assert_eq!(eth.base_symbol, "ETH");
        assert_eq!(eth.market_id, Some(2));
        assert_eq!(eth.settlement_currency, "USDT");
        assert_eq!(eth.tick_size, Some(0.1));
        assert_eq!(eth.step_size, Some(0.01));
        assert_eq!(eth.min_notional, Some(5.0));
        assert_eq!(eth.mark_px, Some(3001.0));
        assert_eq!(eth.open_interest_usd, Some(3_001_000.0));
        assert_eq!(eth.funding_interval_hours, Some(8.0));
        assert!((eth.funding_1h.expect("1h") - 0.00001).abs() < 1e-12);
        assert_eq!(eth.next_funding_time, Some(1_743_062_400_000));
    }
}
