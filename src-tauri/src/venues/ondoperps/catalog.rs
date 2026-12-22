//! Ondo Perps market catalog: merges `GET /v1/markets` (specs, increments,
//! max leverage) with `GET /v1/perps/contracts` (live quotes, 1h funding rate,
//! 24h volume, open interest, 24h change).

use std::collections::HashMap;

use serde_json::Value;

use super::ONDOPERPS_REST_URL;
use crate::core::market::{funding_apr_pct, get_json, num_field, str_field, MarketInfo, QuoteUpdate};
use crate::core::symbol::normalize_base_symbol;

struct MarketSpec {
    base: String,
    quote: String,
    step_size: Option<f64>,
    tick_size: Option<f64>,
    max_leverage: Option<f64>,
    trading: bool,
}

fn parse_iso_ms(v: Option<&str>) -> Option<i64> {
    let s = v?.trim();
    if s.is_empty() {
        return None;
    }
    chrono::DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|dt| dt.timestamp_millis())
}

fn parse_market_specs(v: &Value) -> Result<HashMap<String, MarketSpec>, String> {
    let Some(list) = v
        .get("result")
        .and_then(|r| r.get("perps"))
        .and_then(|p| p.get("tradingPairs"))
        .and_then(|t| t.as_array())
    else {
        return Err("/v1/markets 缺少 result.perps.tradingPairs 数组".to_string());
    };
    let mut map = HashMap::with_capacity(list.len());
    for item in list {
        let Some(market) = str_field(item, "market") else {
            continue;
        };
        let pair = item.get("pair");
        let base = pair
            .and_then(|p| str_field(p, "base"))
            .map(normalize_base_symbol)
            .unwrap_or_else(|| normalize_base_symbol(market));
        let quote = pair
            .and_then(|p| str_field(p, "quote"))
            .unwrap_or("USD")
            .to_string();
        let max_leverage = item
            .get("marginInfo")
            .and_then(|m| m.as_array())
            .and_then(|arr| arr.first())
            .and_then(|b| num_field(b, "maxLeverage"))
            .or_else(|| num_field(item, "defaultLeverage"));
        let trading = str_field(item, "tradingState")
            .map(|s| s.eq_ignore_ascii_case("TRADING"))
            .unwrap_or(true);
        map.insert(
            market.to_string(),
            MarketSpec {
                base,
                quote,
                step_size: num_field(item, "baseIncrement").filter(|v| v.is_finite() && *v > 0.0),
                tick_size: num_field(item, "quoteIncrement").filter(|v| v.is_finite() && *v > 0.0),
                max_leverage,
                trading,
            },
        );
    }
    Ok(map)
}

/// Merge `GET /v1/markets` and `GET /v1/perps/contracts` into canonical `MarketInfo` rows.
pub(crate) fn parse_ondoperps(
    markets_val: &Value,
    contracts_val: &Value,
    now_ms: i64,
) -> Result<Vec<MarketInfo>, String> {
    let specs = parse_market_specs(markets_val)?;
    let Some(contracts) = contracts_val.get("result").and_then(|r| r.as_array()) else {
        return Err("/v1/perps/contracts 缺少 result 数组".to_string());
    };
    let mut out = Vec::with_capacity(contracts.len());
    for c in contracts {
        if c.get("disabled").and_then(|b| b.as_bool()).unwrap_or(false) {
            continue;
        }
        let Some(symbol) = str_field(c, "market") else {
            continue;
        };
        let spec = specs.get(symbol);
        if let Some(s) = spec {
            if !s.trading {
                continue;
            }
        }
        let bid_px = num_field(c, "bid").filter(|v| *v > 0.0);
        let ask_px = num_field(c, "ask").filter(|v| *v > 0.0);
        let mid_px = match (bid_px, ask_px) {
            (Some(b), Some(a)) => Some((b + a) / 2.0),
            _ => None,
        };
        let index_px = num_field(c, "indexPrice").filter(|v| *v > 0.0);
        let mark_px = mid_px
            .or(index_px)
            .or_else(|| num_field(c, "lastPrice").filter(|v| *v > 0.0));
        let funding_raw = num_field(c, "fundingRate");
        let next_funding_time = parse_iso_ms(str_field(c, "nextFundingRateTimestamp"));
        let change_24h = num_field(c, "priceChangePercent").map(|p| p / 100.0);

        out.push(MarketInfo {
            exchange_id: "ondoperps".to_string(),
            symbol: symbol.to_string(),
            base_symbol: spec
                .map(|s| s.base.clone())
                .unwrap_or_else(|| normalize_base_symbol(symbol)),
            market_id: None,
            settlement_currency: spec
                .map(|s| s.quote.clone())
                .unwrap_or_else(|| "USD".to_string()),
            max_leverage: spec.and_then(|s| s.max_leverage),
            maintenance_margin_fraction: num_field(c, "maintenanceMarginRate")
                .or_else(|| num_field(c, "maintenanceMarginFraction"))
                .filter(|f| *f > 0.0 && *f < 1.0)
                .or_else(|| {
                    spec.and_then(|s| s.max_leverage)
                        .filter(|l| *l > 0.0)
                        .map(|l| 1.0 / (2.0 * l))
                }),
            tick_size: spec.and_then(|s| s.tick_size),
            step_size: spec.and_then(|s| s.step_size),
            min_notional: None,
            bid_px,
            ask_px,
            mid_px,
            mark_px,
            index_px,
            funding_rate_raw: funding_raw,
            next_funding_rate: None,
            funding_interval_hours: Some(1.0),
            funding_1h: funding_raw,
            funding_apr: funding_raw.map(funding_apr_pct),
            next_funding_time,
            volume_24h_usd: num_field(c, "usdVolume"),
            open_interest_usd: num_field(c, "openInterestUsd"),
            change_24h,
            quote_at: Some(now_ms),
            updated_at: now_ms,
        });
    }
    Ok(out)
}

/// Parse `GET /v1/perps/contracts` into lightweight `QuoteUpdate` rows for fast batch refresh.
pub(crate) fn parse_ondoperps_quotes(contracts_val: &Value) -> Result<Vec<QuoteUpdate>, String> {
    let Some(contracts) = contracts_val.get("result").and_then(|r| r.as_array()) else {
        return Err("/v1/perps/contracts 缺少 result 数组".to_string());
    };
    let mut out = Vec::with_capacity(contracts.len());
    for c in contracts {
        if c.get("disabled").and_then(|b| b.as_bool()).unwrap_or(false) {
            continue;
        }
        let Some(symbol) = str_field(c, "market") else {
            continue;
        };
        let bid_px = num_field(c, "bid").filter(|v| *v > 0.0);
        let ask_px = num_field(c, "ask").filter(|v| *v > 0.0);
        let mid_px = match (bid_px, ask_px) {
            (Some(b), Some(a)) => Some((b + a) / 2.0),
            _ => None,
        };
        let index_px = num_field(c, "indexPrice").filter(|v| *v > 0.0);
        let mark_px = mid_px
            .or(index_px)
            .or_else(|| num_field(c, "lastPrice").filter(|v| *v > 0.0));
        let funding_raw = num_field(c, "fundingRate");
        out.push(QuoteUpdate {
            symbol: symbol.to_string(),
            mark_px,
            index_px,
            funding_rate_raw: funding_raw,
            next_funding_rate: None,
            funding_1h: funding_raw,
            funding_apr: funding_raw.map(funding_apr_pct),
            next_funding_time: parse_iso_ms(str_field(c, "nextFundingRateTimestamp")),
            volume_24h_usd: num_field(c, "usdVolume"),
            open_interest_usd: num_field(c, "openInterestUsd"),
            change_24h: num_field(c, "priceChangePercent").map(|p| p / 100.0),
        });
    }
    Ok(out)
}

/// Extract best bid/ask from `GET /v1/perps/depth?market={symbol}&depth=1`.
fn parse_depth_bbo(v: &Value) -> (Option<f64>, Option<f64>) {
    let r = match v.get("result") {
        Some(r) => r,
        None => return (None, None),
    };
    let first_px = |side: &str| -> Option<f64> {
        r.get(side)?
            .as_array()?
            .first()?
            .as_array()?
            .first()?
            .as_str()?
            .parse::<f64>()
            .ok()
            .filter(|p| p.is_finite() && *p > 0.0)
    };
    (first_px("bids"), first_px("asks"))
}

pub(crate) async fn fetch_ondoperps(http: &reqwest::Client) -> Result<Vec<MarketInfo>, String> {
    let markets_url = format!("{ONDOPERPS_REST_URL}/v1/markets");
    let contracts_url = format!("{ONDOPERPS_REST_URL}/v1/perps/contracts");
    let (markets_val, contracts_val) = tokio::try_join!(
        get_json(http, &markets_url),
        get_json(http, &contracts_url),
    )?;
    parse_ondoperps(&markets_val, &contracts_val, crate::core::util::now_ms())
}

pub(crate) async fn fetch_ondoperps_quotes(
    http: &reqwest::Client,
) -> Result<Vec<QuoteUpdate>, String> {
    let url = format!("{ONDOPERPS_REST_URL}/v1/perps/contracts");
    let v = get_json(http, &url).await?;
    parse_ondoperps_quotes(&v)
}

pub(crate) async fn fetch_ondoperps_bbo(
    http: &reqwest::Client,
    symbol: &str,
) -> Result<(Option<f64>, Option<f64>), String> {
    let url = format!("{ONDOPERPS_REST_URL}/v1/perps/depth");
    let resp = crate::net::send_read(|| http.get(&url).query(&[("market", symbol), ("depth", "1")]))
        .await
        .map_err(|e| format!("GET /v1/perps/depth 失败：{e}"))?;
    if !resp.status().is_success() {
        return Err(format!("GET /v1/perps/depth 返回 HTTP {}", resp.status()));
    }
    let v: Value = resp
        .json()
        .await
        .map_err(|e| format!("GET /v1/perps/depth JSON 解析失败：{e}"))?;
    Ok(parse_depth_bbo(&v))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json(s: &str) -> Value {
        serde_json::from_str(s).unwrap()
    }

    #[test]
    fn parse_ondoperps_merges_markets_and_contracts() {
        let markets = json(
            r#"{"success":true,"result":{"perps":{"tradingPairs":[
                {"market":"NVDA-USD.P","pair":{"base":"NVDA","quote":"USD"},
                 "baseIncrement":"0.01","quoteIncrement":"0.01",
                 "marginInfo":[{"maxLeverage":"20"}],"defaultLeverage":"10",
                 "tradingState":"TRADING"},
                {"market":"PAUSED-USD.P","pair":{"base":"PAUSED","quote":"USD"},
                 "baseIncrement":"0.1","quoteIncrement":"0.01",
                 "marginInfo":[{"maxLeverage":"5"}],
                 "tradingState":"HALTED"}
            ]}}}"#,
        );
        let contracts = json(
            r#"{"success":true,"result":[
                {"market":"NVDA-USD.P","disabled":false,"isClosed":false,
                 "lastPrice":"135.50","usdVolume":"12500000.5","bid":"135.48","ask":"135.52",
                 "openInterestUsd":"4200000.0","indexPrice":"135.49",
                 "fundingRate":"0.0000125","nextFundingRateTimestamp":"2026-12-10T13:00:00Z",
                 "priceChangePercent":"3.25"},
                {"market":"PAUSED-USD.P","disabled":false,"lastPrice":"10.0"},
                {"market":"DEAD-USD.P","disabled":true,"lastPrice":"1.0"}
            ]}"#,
        );
        let rows = parse_ondoperps(&markets, &contracts, 1_796_900_000_000).unwrap();
        assert_eq!(rows.len(), 1);
        let nvda = &rows[0];
        assert_eq!(nvda.exchange_id, "ondoperps");
        assert_eq!(nvda.symbol, "NVDA-USD.P");
        assert_eq!(nvda.base_symbol, "NVDA");
        assert_eq!(nvda.settlement_currency, "USD");
        assert_eq!(nvda.max_leverage, Some(20.0));
        assert_eq!(nvda.tick_size, Some(0.01));
        assert_eq!(nvda.step_size, Some(0.01));
        assert_eq!(nvda.bid_px, Some(135.48));
        assert_eq!(nvda.ask_px, Some(135.52));
        assert!((nvda.mid_px.unwrap() - 135.50).abs() < 1e-9);
        assert_eq!(nvda.mark_px, Some(135.50));
        assert_eq!(nvda.index_px, Some(135.49));
        assert_eq!(nvda.funding_interval_hours, Some(1.0));
        assert_eq!(nvda.funding_1h, Some(0.0000125));
        assert!((nvda.change_24h.unwrap() - 0.0325).abs() < 1e-12);
        assert!(nvda.next_funding_time.unwrap() > 0);
    }

    #[test]
    fn parse_depth_bbo_extracts_top_levels() {
        let v = json(
            r#"{"success":true,"result":{"market":"BTC-USD.P","bids":[["95000.5","1.2"]],"asks":[["95001.0","0.8"]]}}"#,
        );
        assert_eq!(parse_depth_bbo(&v), (Some(95000.5), Some(95001.0)));
    }

    #[test]
    fn mark_px_prefers_mid_over_index_over_stale_last_price() {
        let markets = json(
            r#"{"success":true,"result":{"perps":{"tradingPairs":[
                {"market":"A-USD.P","pair":{"base":"A","quote":"USD"},"tradingState":"TRADING"},
                {"market":"B-USD.P","pair":{"base":"B","quote":"USD"},"tradingState":"TRADING"},
                {"market":"C-USD.P","pair":{"base":"C","quote":"USD"},"tradingState":"TRADING"}
            ]}}}"#,
        );
        let contracts = json(
            r#"{"success":true,"result":[
                {"market":"A-USD.P","disabled":false,"bid":"199.0","ask":"201.0","indexPrice":"198.0","lastPrice":"150.0"},
                {"market":"B-USD.P","disabled":false,"indexPrice":"198.0","lastPrice":"150.0"},
                {"market":"C-USD.P","disabled":false,"lastPrice":"150.0"}
            ]}"#,
        );

        let rows = parse_ondoperps(&markets, &contracts, 1_796_900_000_000).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].mark_px, Some(200.0));
        assert_eq!(rows[1].mark_px, Some(198.0));
        assert_eq!(rows[2].mark_px, Some(150.0));

        let quotes = parse_ondoperps_quotes(&contracts).unwrap();
        assert_eq!(quotes.len(), 3);
        assert_eq!(quotes[0].mark_px, Some(200.0));
        assert_eq!(quotes[1].mark_px, Some(198.0));
        assert_eq!(quotes[2].mark_px, Some(150.0));
    }
}
