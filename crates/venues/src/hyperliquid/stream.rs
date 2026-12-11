//! Hyperliquid / Entropy public `l2Book` stream dial plan and frame parser.

use deun_core::{StreamKind, StreamPlan};

/// Build the `l2Book` dial plan for one native symbol (`"BTC"` or `"io:NVDA"`).
pub fn stream_plan(symbol: &str) -> StreamPlan {
    StreamPlan {
        kind: StreamKind::Hyperliquid,
        url: "wss://api.hyperliquid.xyz/ws".to_string(),
        subscribe: Some(
            serde_json::json!({
                "method": "subscribe",
                "subscription": { "type": "l2Book", "coin": symbol, "fast": true }
            })
            .to_string(),
        ),
    }
}

pub type HlL2Sides = (Vec<(f64, f64)>, Vec<(f64, f64)>);

/// Parse a Hyperliquid `l2Book` WS frame (`data.levels = [bids, asks]`).
pub fn parse_hl_l2book(v: &serde_json::Value) -> Option<HlL2Sides> {
    let data = v.get("data")?;
    let levels = data.get("levels")?.as_array()?;
    if levels.len() < 2 {
        return None;
    }
    let parse_side = |side: &serde_json::Value| -> Option<Vec<(f64, f64)>> {
        side.as_array().map(|rows| {
            rows.iter()
                .filter_map(|r| {
                    let px = r.get("px").and_then(|p| p.as_str())?.parse::<f64>().ok()?;
                    let sz = r.get("sz").and_then(|s| s.as_str())?.parse::<f64>().ok()?;
                    Some((px, sz))
                })
                .collect()
        })
    };
    Some((parse_side(&levels[0])?, parse_side(&levels[1])?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hyperliquid::{ENTROPY, HYPERLIQUID};
    use deun_core::PublicVenue;

    #[test]
    fn stream_subscribes_catalog_symbol_verbatim() {
        for (venue, symbol, want) in [
            (&HYPERLIQUID, "BTC", "BTC"),
            (&ENTROPY, "io:NVDA", "io:NVDA"),
        ] {
            let plan = venue.stream_plan(symbol, None).expect("plan");
            assert_eq!(plan.kind, StreamKind::Hyperliquid);
            let sub: serde_json::Value =
                serde_json::from_str(plan.subscribe.as_ref().expect("subscribe")).expect("json");
            assert_eq!(sub["subscription"]["coin"].as_str().unwrap(), want);
        }
    }
}
