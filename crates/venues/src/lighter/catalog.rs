//! Lighter / RH Lighter public market catalog (`orderBookDetails` + `funding-rates`)
//! and per-symbol BBO fill (`orderBookOrders`).

use std::collections::HashMap;

use deun_core::{
    MarketInfo, VenueError, VenueResult, funding_1h_from, funding_apr_pct, next_hour_utc_ms,
    normalize_base_symbol,
};
use serde_json::Value;

use super::LighterNetwork;
use crate::common::{now_ms, num_field, opt_f64, str_field};

fn parse_lighter(
    details: &Value,
    funding: &Value,
    exchange_id: &str,
    settlement_currency: &str,
    now: i64,
) -> VenueResult<Vec<MarketInfo>> {
    let Some(rows) = details.get("order_book_details").and_then(|r| r.as_array()) else {
        return Err(VenueError::transport(
            "orderBookDetails 缺少 order_book_details",
        ));
    };
    let mut funding_by_id: HashMap<u64, f64> = HashMap::new();
    if let Some(frows) = funding.get("funding_rates").and_then(|r| r.as_array()) {
        for f in frows {
            if str_field(f, "exchange") != Some("lighter") {
                continue;
            }
            if let (Some(mid), Some(rate)) = (
                f.get("market_id").and_then(|n| n.as_u64()),
                num_field(f, "rate"),
            ) {
                funding_by_id.insert(mid, rate);
            }
        }
    }
    let next_funding = next_hour_utc_ms(now);
    let mut out = Vec::new();
    for r in rows {
        if let Some(t) = str_field(r, "market_type")
            && t != "perp"
        {
            continue;
        }
        if let Some(s) = str_field(r, "status")
            && s != "active"
        {
            continue;
        }
        let Some(symbol) = str_field(r, "symbol") else {
            continue;
        };
        let Some(mid) = r.get("market_id").and_then(|n| n.as_u64()) else {
            continue;
        };
        let price_decimals = r
            .get("price_decimals")
            .and_then(|n| n.as_i64())
            .unwrap_or(0);
        let size_decimals = r.get("size_decimals").and_then(|n| n.as_i64()).unwrap_or(0);
        let max_leverage = r
            .get("min_initial_margin_fraction")
            .and_then(opt_f64)
            .filter(|f| *f > 0.0)
            .map(|f| 10_000.0 / f);
        let mark_px = num_field(r, "mark_price");
        let funding_raw = funding_by_id.get(&mid).copied();
        let funding_1h = funding_raw.map(|x| funding_1h_from(x, 8.0));
        out.push(MarketInfo {
            exchange_id: exchange_id.to_string(),
            symbol: symbol.to_string(),
            base_symbol: normalize_base_symbol(symbol),
            market_id: Some(mid),
            settlement_currency: settlement_currency.to_string(),
            max_leverage,
            tick_size: Some(10f64.powi(-price_decimals as i32)),
            step_size: Some(10f64.powi(-size_decimals as i32)),
            min_notional: num_field(r, "min_quote_amount"),
            bid_px: None,
            ask_px: None,
            mid_px: None,
            mark_px,
            index_px: num_field(r, "index_price"),
            funding_rate_raw: funding_raw,
            funding_interval_hours: Some(1.0),
            funding_1h,
            funding_apr: funding_1h.map(funding_apr_pct),
            next_funding_time: Some(next_funding),
            volume_24h_usd: num_field(r, "daily_quote_token_volume"),
            open_interest_usd: num_field(r, "open_interest_usd"),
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
            "Lighter {url} 返回 HTTP {}",
            resp.status()
        )));
    }
    resp.json::<Value>()
        .await
        .map_err(|e| VenueError::transport(format!("Lighter 响应解析失败：{e}")))
}

pub async fn fetch_lighter(
    http: &reqwest::Client,
    network: LighterNetwork,
) -> VenueResult<Vec<MarketInfo>> {
    let base = network.rest_base();
    let (exchange_id, settlement) = match network {
        LighterNetwork::Mainnet => ("lighter", "USDC"),
        LighterNetwork::Robinhood => ("lighter_robinhood", "USDG"),
    };
    let details_url = format!("{base}/api/v1/orderBookDetails");
    let funding_url = format!("{base}/api/v1/funding-rates");
    let (details, funding) = tokio::join!(get_json(http, &details_url), get_json(http, &funding_url));
    parse_lighter(&details?, &funding?, exchange_id, settlement, now_ms())
}

fn parse_lighter_book_orders(v: &Value) -> (Option<f64>, Option<f64>) {
    let best = |key: &str, want_min: bool| -> Option<f64> {
        let list = v.get(key)?.as_array()?;
        list.iter()
            .filter_map(|o| num_field(o, "price"))
            .fold(None, |acc: Option<f64>, x| {
                Some(match acc {
                    None => x,
                    Some(a) => {
                        if want_min {
                            a.min(x)
                        } else {
                            a.max(x)
                        }
                    }
                })
            })
    };
    (best("bids", false), best("asks", true))
}

pub async fn fetch_lighter_book_orders(
    http: &reqwest::Client,
    network: LighterNetwork,
    market_id: u64,
) -> VenueResult<(Option<f64>, Option<f64>)> {
    let url = format!(
        "{}/api/v1/orderBookOrders?market_id={market_id}&limit=2",
        network.rest_base()
    );
    let v = get_json(http, &url).await?;
    Ok(parse_lighter_book_orders(&v))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_lighter_fixture_filters_exchange_and_divides_8h() {
        let details = serde_json::json!({
            "order_book_details": [
                {
                    "market_id": 1,
                    "symbol": "BTC",
                    "market_type": "perp",
                    "status": "active",
                    "price_decimals": 1,
                    "size_decimals": 4,
                    "min_initial_margin_fraction": 200,
                    "mark_price": 90000.0
                }
            ]
        });
        let funding = serde_json::json!({
            "funding_rates": [
                {"market_id": 1, "exchange": "binance", "rate": 0.999},
                {"market_id": 1, "exchange": "lighter", "rate": 0.000088}
            ]
        });
        let rows = parse_lighter(&details, &funding, "lighter", "USDC", 1_795_622_400_000).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].max_leverage, Some(50.0));
        assert!((rows[0].funding_1h.unwrap() - 0.000011).abs() < 1e-12);
    }

    #[test]
    fn parse_lighter_book_orders_picks_top_of_book() {
        let v = serde_json::json!({
            "bids": [{"price": "59875.9"}, {"price": "59874.0"}],
            "asks": [{"price": "59877.7"}, {"price": "59876.2"}]
        });
        assert_eq!(parse_lighter_book_orders(&v), (Some(59875.9), Some(59876.2)));
    }
}
