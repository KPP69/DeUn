//! Hyperliquid / Entropy catalog: bulk `metaAndAssetCtxs` fetch and per-symbol
//! `l2Book` BBO enrichment.

use deun_core::market::{num_field, str_field};
use deun_core::{
    MarketInfo, VenueError, VenueResult, funding_apr_pct, next_hour_utc_ms, normalize_base_symbol,
};

use super::HL_INFO_URL;
use crate::common::now_ms;

/// Fetch the full market catalog for Hyperliquid (`dex = None`) or Entropy (`dex = Some("io")`).
pub async fn fetch_hyperliquid(
    http: &reqwest::Client,
    dex: Option<&str>,
) -> VenueResult<Vec<MarketInfo>> {
    let mut body = serde_json::json!({ "type": "metaAndAssetCtxs" });
    let exchange_id = match dex {
        Some("io") => {
            body["dex"] = serde_json::json!("io");
            "entropy"
        }
        _ => "hyperliquid",
    };
    let v = crate::transport::read_json(|| http.post(HL_INFO_URL).json(&body))
        .await
        .map_err(VenueError::transport)?;
    parse_hyperliquid(&v, exchange_id, now_ms()).map_err(VenueError::transport)
}

fn parse_hyperliquid(
    v: &serde_json::Value,
    exchange_id: &str,
    now: i64,
) -> Result<Vec<MarketInfo>, String> {
    let (meta, ctxs) = match v.as_array() {
        Some(a) if a.len() == 2 => (&a[0], &a[1]),
        _ => return Err("metaAndAssetCtxs 返回结构异常（应为 [meta, assetCtxs]）".into()),
    };
    let Some(universe) = meta.get("universe").and_then(|u| u.as_array()) else {
        return Err("metaAndAssetCtxs 缺少 universe".into());
    };
    let Some(ctx_list) = ctxs.as_array() else {
        return Err("metaAndAssetCtxs 缺少 assetCtxs".into());
    };
    let next_funding = next_hour_utc_ms(now);
    let mut out = Vec::new();
    for (i, u) in universe.iter().enumerate() {
        if u.get("isDelisted")
            .and_then(|d| d.as_bool())
            .unwrap_or(false)
        {
            continue;
        }
        let Some(symbol) = str_field(u, "name") else {
            continue;
        };
        let Some(ctx) = ctx_list.get(i) else {
            continue;
        };
        let sz_decimals = u.get("szDecimals").and_then(|n| n.as_i64()).unwrap_or(0);
        let mark_px = num_field(ctx, "markPx");
        let funding = num_field(ctx, "funding");
        let change_24h = match (mark_px, num_field(ctx, "prevDayPx")) {
            (Some(m), Some(p)) if p != 0.0 => Some(m / p - 1.0),
            _ => None,
        };
        let tick = mark_px.map(|px| hyperliquid_tick_size(px, sz_decimals));
        let open_interest_usd = match (num_field(ctx, "openInterest"), mark_px) {
            (Some(oi), Some(px)) => Some(oi * px),
            _ => None,
        };
        out.push(MarketInfo {
            exchange_id: exchange_id.to_string(),
            symbol: symbol.to_string(),
            base_symbol: normalize_base_symbol(symbol),
            market_id: None,
            settlement_currency: "USDC".to_string(),
            max_leverage: num_field(u, "maxLeverage"),
            tick_size: tick,
            step_size: Some(10f64.powi(-sz_decimals as i32)),
            min_notional: Some(10.0),
            bid_px: None,
            ask_px: None,
            mid_px: None,
            mark_px,
            index_px: num_field(ctx, "oraclePx"),
            funding_rate_raw: funding,
            funding_interval_hours: Some(1.0),
            funding_1h: funding,
            funding_apr: funding.map(funding_apr_pct),
            next_funding_time: Some(next_funding),
            volume_24h_usd: num_field(ctx, "dayNtlVlm"),
            open_interest_usd,
            change_24h,
            quote_at: Some(now),
            updated_at: now,
        });
    }
    Ok(out)
}

/// Fetch true top-of-book `(bid, ask)` from `l2Book`.
pub async fn fetch_l2book(
    http: &reqwest::Client,
    coin: &str,
) -> VenueResult<(Option<f64>, Option<f64>)> {
    let v = crate::transport::read_json(|| {
        http.post(HL_INFO_URL)
            .json(&serde_json::json!({ "type": "l2Book", "coin": coin }))
    })
    .await
    .map_err(VenueError::transport)?;
    Ok(parse_l2book(&v))
}

fn parse_l2book(v: &serde_json::Value) -> (Option<f64>, Option<f64>) {
    let Some(levels) = v.get("levels").and_then(|l| l.as_array()) else {
        return (None, None);
    };
    let first_px = |side: Option<&serde_json::Value>| -> Option<f64> {
        side.and_then(|s| s.as_array())
            .and_then(|a| a.first())
            .and_then(|row| num_field(row, "px"))
    };
    (first_px(levels.first()), first_px(levels.get(1)))
}

/// Hyperliquid tick size: <= 5 significant figures AND <= (6 - szDecimals) decimals.
pub(crate) fn hyperliquid_tick_size(mark_px: f64, sz_decimals: i64) -> f64 {
    let decimals_tick = 10f64.powi(-(6 - sz_decimals) as i32);
    if mark_px <= 0.0 {
        return decimals_tick;
    }
    let sig_tick = 10f64.powi(mark_px.log10().floor() as i32 - 4);
    sig_tick.max(decimals_tick)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json(s: &str) -> serde_json::Value {
        serde_json::from_str(s).unwrap()
    }

    #[test]
    fn parse_l2book_and_tick_size() {
        let v = json(
            r#"{"coin":"BTC","time":1795633991698,"levels":[
                [{"px":"59957.0","sz":"6.77","n":26}],
                [{"px":"59958.0","sz":"1.5","n":3}]
            ]}"#,
        );
        assert_eq!(parse_l2book(&v), (Some(59957.0), Some(59958.0)));
        assert!((hyperliquid_tick_size(58_000.0, 5) - 1.0).abs() < 1e-12);
        assert!((hyperliquid_tick_size(1641.0, 3) - 0.1).abs() < 1e-12);
    }

    #[test]
    fn parse_hyperliquid_fixture_skips_delisted() {
        let v = json(
            r#"[{"universe":[
                {"name":"BTC","szDecimals":5,"maxLeverage":40},
                {"name":"io:NVDA","szDecimals":3,"maxLeverage":10},
                {"name":"DEAD","szDecimals":2,"maxLeverage":5,"isDelisted":true}
            ]},[
                {"markPx":"58033.0","oraclePx":"58056.0","funding":"0.0000069845","openInterest":"100.0","dayNtlVlm":"1000.0","prevDayPx":"57000.0"},
                {"markPx":"1206.8","oraclePx":"1206.7","funding":"0.0000015625"},
                {"markPx":"1.0","oraclePx":"1.0","funding":"0.0"}
            ]]"#,
        );
        let rows = parse_hyperliquid(&v, "hyperliquid", 1_795_622_400_000).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].symbol, "BTC");
        assert_eq!(rows[1].symbol, "io:NVDA");
        assert_eq!(rows[1].base_symbol, "NVDA");
        assert!((rows[0].change_24h.unwrap() - (58033.0 / 57000.0 - 1.0)).abs() < 1e-12);
    }
}
