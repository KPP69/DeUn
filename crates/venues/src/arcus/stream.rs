//! Arcus public `l2Orderbook` WebSocket dial plan and snapshot parser.

use deun_core::{StreamKind, StreamPlan};

pub type L2Sides = (Vec<(f64, f64)>, Vec<(f64, f64)>);

/// Build the 20-level `l2Orderbook` subscription plan for one symbol.
pub fn stream_plan(symbol: &str) -> StreamPlan {
    StreamPlan {
        kind: StreamKind::Arcus,
        url: "wss://api.arcus.xyz/v1/ws".to_string(),
        subscribe: Some(
            serde_json::json!({
                "type": "subscribe",
                "channel": "l2Orderbook",
                "id": symbol,
                "nLevels": 20
            })
            .to_string(),
        ),
    }
}

/// Parse an Arcus `l2Orderbook` frame (`contents.bids/asks` string pairs).
pub fn parse_arcus_l2(v: &serde_json::Value) -> Option<L2Sides> {
    let contents = v.get("contents")?;
    let parse_side = |side: &serde_json::Value| -> Option<Vec<(f64, f64)>> {
        side.as_array().map(|rows| {
            rows.iter()
                .filter_map(|r| {
                    let pair = r.as_array()?;
                    let px = pair.first()?.as_str()?.parse::<f64>().ok()?;
                    let sz = pair.get(1)?.as_str()?.parse::<f64>().ok()?;
                    Some((px, sz))
                })
                .collect()
        })
    };
    Some((
        parse_side(contents.get("bids")?)?,
        parse_side(contents.get("asks")?)?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arcus_l2_snapshot_and_plan_parse() {
        let v = serde_json::json!({
            "type": "channel_data",
            "channel": "l2Orderbook",
            "contents": {
                "bids": [["64822.9", "0.85"]],
                "asks": [["64826.9", "0.85"]]
            }
        });
        let (bids, asks) = parse_arcus_l2(&v).unwrap();
        assert_eq!(bids, vec![(64822.9, 0.85)]);
        assert_eq!(asks, vec![(64826.9, 0.85)]);

        let plan = stream_plan("BTC-USD");
        assert_eq!(plan.url, "wss://api.arcus.xyz/v1/ws");
    }
}
