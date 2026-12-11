//! Arcus public market catalog (`/v1/markets`) and BBO enrichment (`/v1/bbo/{market}`).

use deun_core::{MarketInfo, VenueError, VenueResult, funding_apr_pct, normalize_base_symbol};
use serde_json::Value;

use super::ARCUS_REST_URL;
use crate::common::{now_ms, num_field, str_field};

fn parse_arcus(v: &Value, now: i64) -> VenueResult<Vec<MarketInfo>> {
    let Some(list) = v.get("markets").and_then(|m| m.as_array()) else {
        return Err(VenueError::transport("/v1/markets 缺少 markets 数组"));
    };
    let mut out = Vec::new();
    for m in list {
        if str_field(m, "status") != Some("ONLINE") {
            continue;
        }
        if let Some(t) = str_field(m, "type")
            && t != "PERPETUAL"
        {
            continue;
        }
        let Some(symbol) = str_field(m, "marketDisplayName") else {
            continue;
        };
        let outside_rth = m
            .get("isOutsideRth")
            .and_then(|b| b.as_bool())
            .unwrap_or(false);
        let imf = if outside_rth {
            num_field(m, "offHoursInitialMarginFraction")
                .or_else(|| num_field(m, "initialMarginFraction"))
        } else {
            num_field(m, "initialMarginFraction")
        };
        let max_leverage = imf.filter(|f| *f > 0.0).map(|f| 1.0 / f);
        let funding_raw = num_field(m, "fundingRate");
        let next_funding = m
            .get("nextFundingAt")
            .and_then(|n| n.as_i64())
            .map(|s| s * 1_000);
        let mark_px = num_field(m, "markPrice");
        let open_interest_usd = match (num_field(m, "openInterest"), mark_px) {
            (Some(oi), Some(px)) => Some(oi * px),
            _ => None,
        };
        out.push(MarketInfo {
            exchange_id: "arcus".to_string(),
            symbol: symbol.to_string(),
            base_symbol: str_field(m, "baseAsset")
                .map(normalize_base_symbol)
                .unwrap_or_else(|| normalize_base_symbol(symbol)),
            market_id: None,
            settlement_currency: "USDG".to_string(),
            max_leverage,
            tick_size: num_field(m, "tickSize"),
            step_size: num_field(m, "stepSize"),
            min_notional: num_field(m, "minOrderNotional"),
            bid_px: None,
            ask_px: None,
            mid_px: None,
            mark_px,
            index_px: num_field(m, "oraclePrice"),
            funding_rate_raw: funding_raw,
            funding_interval_hours: Some(1.0),
            funding_1h: funding_raw,
            funding_apr: funding_raw.map(funding_apr_pct),
            next_funding_time: next_funding,
            volume_24h_usd: num_field(m, "volume24hNotional"),
            open_interest_usd,
            change_24h: None,
            quote_at: Some(now),
            updated_at: now,
        });
    }
    Ok(out)
}

async fn get_json(http: &reqwest::Client, url: &str) -> VenueResult<Value> {
    let resp = crate::transport::send_read(|| http.get(url))
        .await
        .map_err(VenueError::transport)?;
    if !resp.status().is_success() {
        return Err(VenueError::transport(format!(
            "Arcus {url} 返回 HTTP {}",
            resp.status()
        )));
    }
    resp.json::<Value>()
        .await
        .map_err(|e| VenueError::transport(format!("Arcus 响应解析失败：{e}")))
}

fn parse_arcus_bbo(v: &Value) -> (Option<f64>, Option<f64>) {
    (
        v.get("bestBid").and_then(|b| num_field(b, "price")),
        v.get("bestAsk").and_then(|a| num_field(a, "price")),
    )
}

pub async fn fetch_arcus_bbo(
    http: &reqwest::Client,
    symbol: &str,
) -> VenueResult<(Option<f64>, Option<f64>)> {
    let v = get_json(http, &format!("{ARCUS_REST_URL}/v1/bbo/{symbol}")).await?;
    Ok(parse_arcus_bbo(&v))
}

pub async fn fetch_arcus(http: &reqwest::Client) -> VenueResult<Vec<MarketInfo>> {
    let v = get_json(http, &format!("{ARCUS_REST_URL}/v1/markets")).await?;
    parse_arcus(&v, now_ms())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_arcus_fixture_handles_rwa_off_hours_and_bbo() {
        let v = serde_json::json!({
            "markets": [
                {
                    "marketDisplayName": "BTC-USD",
                    "status": "ONLINE",
                    "type": "PERPETUAL",
                    "baseAsset": "BTC",
                    "tickSize": "0.1",
                    "stepSize": "0.0001",
                    "minOrderNotional": "5",
                    "oraclePrice": "58032.7",
                    "markPrice": "58004.7",
                    "fundingRate": "0.0000125",
                    "nextFundingAt": 1795622400,
                    "initialMarginFraction": "0.025",
                    "isOutsideRth": false,
                    "openInterest": "100"
                },
                {
                    "marketDisplayName": "AMD-USD",
                    "status": "ONLINE",
                    "type": "PERPETUAL",
                    "baseAsset": "AMD",
                    "initialMarginFraction": "0.1",
                    "offHoursInitialMarginFraction": "0.15",
                    "isOutsideRth": true
                }
            ]
        });
        let rows = parse_arcus(&v, 1_795_622_400_000).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].max_leverage, Some(40.0));
        assert_eq!(rows[0].next_funding_time, Some(1_795_622_400_000));
        assert!((rows[1].max_leverage.unwrap() - 1.0 / 0.15).abs() < 1e-9);

        let bbo = serde_json::json!({
            "bestBid": {"price": "59809"},
            "bestAsk": {"price": "59809.1"}
        });
        assert_eq!(parse_arcus_bbo(&bbo), (Some(59809.0), Some(59809.1)));
    }
}
