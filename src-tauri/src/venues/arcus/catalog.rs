//! Arcus catalog: /v1/markets + /v1/bbo.

use super::ARCUS_REST_URL;
use crate::core::market::{funding_apr_pct, get_json, num_field, str_field, MarketInfo};
use crate::core::symbol::normalize_base_symbol;

/// Parse Arcus `GET /v1/markets` (covers specs, prices and funding in one
/// call). `nextFundingAt` is in **seconds**, not ms. Max leverage is
/// 1 / initialMarginFraction; RWA markets use the off-hours fraction when
/// outside regular trading hours.
fn parse_arcus(v: &serde_json::Value, now_ms: i64) -> Result<Vec<MarketInfo>, String> {
    let Some(list) = v.get("markets").and_then(|m| m.as_array()) else {
        return Err("/v1/markets 缺少 markets 数组".into());
    };
    let mut out = Vec::new();
    for m in list {
        if str_field(m, "status") != Some("ONLINE") {
            continue;
        }
        if let Some(t) = str_field(m, "type") {
            if t != "PERPETUAL" {
                continue;
            }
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
        let maintenance_margin_fraction = num_field(m, "maintenanceMarginFraction")
            .filter(|f| *f > 0.0 && *f < 1.0)
            .or_else(|| max_leverage.filter(|l| *l > 0.0).map(|l| 1.0 / (2.0 * l)));
        let funding_raw = num_field(m, "fundingRate");
        let next_funding_rate = num_field(m, "nextFundingRate");
        let effective_funding = funding_raw.or(next_funding_rate);
        let next_funding = m
            .get("nextFundingAt")
            .and_then(|n| n.as_i64())
            .and_then(|s| s.checked_mul(1000))
            .or_else(|| Some(((now_ms / 3_600_000) + 1) * 3_600_000));
        let mark_px = num_field(m, "markPrice");
        // Open interest is quoted in base units; convert with the mark price.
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
            maintenance_margin_fraction,
            // Arcus ticks are tiered (`tickTiers`); only the base tier is used here.
            tick_size: num_field(m, "tickSize").filter(|v| v.is_finite() && *v > 0.0),
            step_size: num_field(m, "stepSize").filter(|v| v.is_finite() && *v > 0.0),
            min_notional: num_field(m, "minOrderNotional"),
            bid_px: None,
            ask_px: None,
            mid_px: None,
            mark_px: num_field(m, "markPrice"),
            index_px: num_field(m, "oraclePrice"),
            funding_rate_raw: effective_funding,
            next_funding_rate,
            funding_interval_hours: Some(1.0),
            funding_1h: effective_funding,
            funding_apr: effective_funding.map(funding_apr_pct),
            next_funding_time: next_funding,
            volume_24h_usd: num_field(m, "volume24hNotional"),
            open_interest_usd,
            change_24h: None,
            quote_at: Some(now_ms),
            updated_at: now_ms,
        });
    }
    Ok(out)
}

/// Best bid/ask from an Arcus `GET /v1/bbo/{market}` response.
fn parse_arcus_bbo(v: &serde_json::Value) -> (Option<f64>, Option<f64>) {
    (
        v.get("bestBid").and_then(|b| num_field(b, "price")),
        v.get("bestAsk").and_then(|a| num_field(a, "price")),
    )
}

pub(crate) async fn fetch_arcus_bbo(
    http: &reqwest::Client,
    symbol: &str,
) -> Result<(Option<f64>, Option<f64>), String> {
    let v = get_json(http, &format!("{ARCUS_REST_URL}/v1/bbo/{symbol}")).await?;
    Ok(parse_arcus_bbo(&v))
}

pub(crate) async fn fetch_arcus(http: &reqwest::Client) -> Result<Vec<MarketInfo>, String> {
    let v = get_json(http, &format!("{ARCUS_REST_URL}/v1/markets")).await?;
    parse_arcus(&v, crate::core::util::now_ms())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json(s: &str) -> serde_json::Value {
        serde_json::from_str(s).unwrap()
    }

    #[test]
    fn parse_arcus_bbo_cases() {
        let v = json(
            r#"{"bestBid":{"price":"59809","size":"0.05251135"},
                "bestAsk":{"price":"59809.1","size":"3.23288548"},
                "lastSequenceId":972906112}"#,
        );
        assert_eq!(parse_arcus_bbo(&v), (Some(59809.0), Some(59809.1)));
        assert_eq!(
            parse_arcus_bbo(&json(r#"{"bestBid":null,"bestAsk":null}"#)),
            (None, None)
        );
    }

    #[test]
    fn parse_arcus_fixture() {
        let v = json(
            r#"{"markets":[
                {"marketDisplayName":"BTC-USD","status":"ONLINE","type":"PERPETUAL","baseAsset":"BTC",
                 "tickSize":"0.1","stepSize":"0.00000001","minOrderNotional":"5",
                 "oraclePrice":"58032.7","markPrice":"58004.7","fundingRate":"0.0000125","nextFundingAt":1795622400,
                 "initialMarginFraction":"0.025","offHoursInitialMarginFraction":"0.025","isOutsideRth":false,
                 "volume24hNotional":"35622895.88","openInterest":"130.87365841"},
                {"marketDisplayName":"AMD-USD","status":"ONLINE","type":"PERPETUAL","baseAsset":"AMD",
                 "tickSize":"0.01","stepSize":"0.001","minOrderNotional":"5",
                 "oraclePrice":"100.0","markPrice":"100.0","fundingRate":"0.00001","nextFundingAt":1795622400,
                 "initialMarginFraction":"0.1","offHoursInitialMarginFraction":"0.15","isOutsideRth":true},
                {"marketDisplayName":"DEAD-USD","status":"OFFLINE","type":"PERPETUAL","baseAsset":"DEAD",
                 "tickSize":"0.1","stepSize":"0.001","minOrderNotional":"5",
                 "oraclePrice":"1.0","markPrice":"1.0","fundingRate":"0.0","nextFundingAt":1795622400,
                 "initialMarginFraction":"0.1","isOutsideRth":false}
            ]}"#,
        );
        let rows = parse_arcus(&v, 1_795_622_400_000).unwrap();
        assert_eq!(rows.len(), 2);
        let btc = &rows[0];
        assert_eq!(btc.base_symbol, "BTC");
        assert_eq!(btc.settlement_currency, "USDG");
        assert_eq!(btc.max_leverage, Some(40.0));
        assert_eq!(btc.tick_size, Some(0.1));
        assert_eq!(btc.funding_1h, Some(0.0000125));
        assert_eq!(btc.funding_interval_hours, Some(1.0));
        // nextFundingAt is seconds -> ms.
        assert_eq!(btc.next_funding_time, Some(1795622400000));
        assert_eq!(btc.bid_px, None);
        assert_eq!(btc.volume_24h_usd, Some(35622895.88));
        // OI is base units; OI USD = 130.87365841 * 58004.7.
        assert!((btc.open_interest_usd.unwrap() - 130.87365841 * 58004.7).abs() < 1.0);
        // Off-hours RWA uses offHoursInitialMarginFraction: 1/0.15.
        let amd = &rows[1];
        assert!((amd.max_leverage.unwrap() - 1.0 / 0.15).abs() < 1e-9);
    }

    #[test]
    fn parse_arcus_funding_rate_raw_matches_effective_funding() {
        let v = json(
            r#"{"markets":[
                {"marketDisplayName":"ETH-USD","status":"ONLINE","type":"PERPETUAL","baseAsset":"ETH",
                 "tickSize":"0.01","stepSize":"0.001","minOrderNotional":"5",
                 "oraclePrice":"3000.0","markPrice":"3000.0",
                 "fundingRate":"0.00001","nextFundingRate":"0.000025",
                 "nextFundingAt":1795622400,"initialMarginFraction":"0.05","isOutsideRth":false}
            ]}"#,
        );
        let rows = parse_arcus(&v, 1_795_622_400_000).unwrap();
        assert_eq!(rows.len(), 1);
        let eth = &rows[0];
        assert_eq!(eth.next_funding_rate, Some(0.000025));
        assert_eq!(eth.funding_1h, Some(0.00001));
        assert_eq!(eth.funding_rate_raw, Some(0.00001));
        assert_eq!(eth.funding_rate_raw, eth.funding_1h);
    }

    #[test]
    fn arcus_funding_falls_back_on_null_and_preserves_explicit_zero() {
        let v: serde_json::Value = serde_json::from_str(
            r#"{"markets":[
                {"marketDisplayName":"BTC-USD","status":"ONLINE","type":"PERPETUAL","baseAsset":"BTC",
                 "tickSize":"0.1","stepSize":"0.001","minOrderNotional":"5",
                 "oraclePrice":"60000.0","markPrice":"60000.0",
                 "fundingRate":null,"nextFundingRate":"0.00004",
                 "nextFundingAt":1795622400,"initialMarginFraction":"0.05","isOutsideRth":false},
                {"marketDisplayName":"SOL-USD","status":"ONLINE","type":"PERPETUAL","baseAsset":"SOL",
                 "tickSize":"0.01","stepSize":"0.1","minOrderNotional":"5",
                 "oraclePrice":"150.0","markPrice":"150.0",
                 "fundingRate":"0","nextFundingRate":"0.00004",
                 "nextFundingAt":1795622400,"initialMarginFraction":"0.05","isOutsideRth":false}
            ]}"#,
        )
        .unwrap();
        let rows = parse_arcus(&v, 1_795_622_400_000).unwrap();
        let btc = rows.iter().find(|r| r.base_symbol == "BTC").unwrap();
        let sol = rows.iter().find(|r| r.base_symbol == "SOL").unwrap();
        assert_eq!(btc.funding_1h, Some(0.00004));
        assert_eq!(sol.funding_1h, Some(0.0));
    }

}
