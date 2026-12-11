//! Lighter / RH Lighter public `order_book` WebSocket dial plan and frame parser.

use deun_core::{StreamKind, StreamPlan, VenueError, VenueResult};

use super::LighterNetwork;

/// Build the `order_book/{market_id}` WebSocket dial plan for one symbol.
pub fn stream_plan(
    symbol: &str,
    network: LighterNetwork,
    market_id: Option<u64>,
) -> VenueResult<StreamPlan> {
    let market_id = market_id
        .ok_or_else(|| VenueError::invalid_params(format!("目录中没有 {symbol} 的市场编号")))?;
    let base = network.ws_url();
    Ok(StreamPlan {
        kind: StreamKind::Lighter,
        url: format!("{base}?readonly=true"),
        subscribe: Some(
            serde_json::json!({
                "type": "subscribe",
                "channel": format!("order_book/{market_id}")
            })
            .to_string(),
        ),
    })
}

/// One parsed Lighter `order_book` frame.
#[derive(Debug, Clone, PartialEq)]
pub enum LighterFrame {
    Snapshot {
        nonce: u64,
        bids: Vec<(f64, f64)>,
        asks: Vec<(f64, f64)>,
    },
    Delta {
        begin_nonce: u64,
        nonce: u64,
        bids: Vec<(f64, f64)>,
        asks: Vec<(f64, f64)>,
    },
}

/// Parse a Lighter `subscribed/order_book` or `update/order_book` frame.
pub fn parse_lighter_book_frame(v: &serde_json::Value) -> Option<LighterFrame> {
    let t = v.get("type").and_then(|t| t.as_str())?;
    let ob = v.get("order_book")?;
    let parse_side = |side: &serde_json::Value| -> Option<Vec<(f64, f64)>> {
        side.as_array().map(|rows| {
            rows.iter()
                .filter_map(|r| {
                    let px = r.get("price")?.as_str()?.parse::<f64>().ok()?;
                    let sz = r.get("size")?.as_str()?.parse::<f64>().ok()?;
                    Some((px, sz))
                })
                .collect()
        })
    };
    let bids = parse_side(ob.get("bids")?)?;
    let asks = parse_side(ob.get("asks")?)?;
    let nonce = ob.get("nonce").and_then(|n| n.as_u64())?;
    match t {
        "subscribed/order_book" => Some(LighterFrame::Snapshot { nonce, bids, asks }),
        "update/order_book" => {
            let begin_nonce = ob.get("begin_nonce").and_then(|n| n.as_u64())?;
            Some(LighterFrame::Delta {
                begin_nonce,
                nonce,
                bids,
                asks,
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lighter_snapshot_and_delta_parse() {
        let snap = serde_json::json!({
            "type": "subscribed/order_book",
            "order_book": {
                "asks": [{"price": "100", "size": "1"}],
                "bids": [{"price": "99", "size": "2"}],
                "nonce": 10
            }
        });
        assert_eq!(
            parse_lighter_book_frame(&snap).unwrap(),
            LighterFrame::Snapshot {
                nonce: 10,
                bids: vec![(99.0, 2.0)],
                asks: vec![(100.0, 1.0)],
            }
        );
        let delta = serde_json::json!({
            "type": "update/order_book",
            "order_book": {
                "asks": [],
                "bids": [{"price": "99", "size": "0"}],
                "begin_nonce": 10,
                "nonce": 12
            }
        });
        assert_eq!(
            parse_lighter_book_frame(&delta).unwrap(),
            LighterFrame::Delta {
                begin_nonce: 10,
                nonce: 12,
                bids: vec![(99.0, 0.0)],
                asks: vec![],
            }
        );
    }

    #[test]
    fn stream_plan_requires_market_id() {
        let p = stream_plan("BTC", LighterNetwork::Mainnet, Some(1)).unwrap();
        assert_eq!(p.url, "wss://mainnet.zklighter.elliot.ai/stream?readonly=true");
        let rh = stream_plan("BTC", LighterNetwork::Robinhood, Some(2)).unwrap();
        assert_eq!(rh.url, "wss://api.rh.lighter.xyz/stream?readonly=true");
        assert!(stream_plan("BTC", LighterNetwork::Mainnet, None).is_err());
    }
}
