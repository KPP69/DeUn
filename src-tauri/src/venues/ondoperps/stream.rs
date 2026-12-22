//! Ondo Perps public orderbook frame parser (`depthBooksPerps`).

use serde_json::Value;

pub const ONDOPERPS_WS_URL: &str = "wss://api.ondoperps.xyz/ws";

pub(crate) type L2Sides = (Vec<(f64, f64)>, Vec<(f64, f64)>);

fn parse_levels(side: &Value) -> Vec<(f64, f64)> {
    side.as_array()
        .map(|rows| {
            rows.iter()
                .filter_map(|r| {
                    let pair = r.as_array()?;
                    let px = pair.first().and_then(|p| p.as_str())?.parse::<f64>().ok()?;
                    let sz = pair.get(1).and_then(|s| s.as_str())?.parse::<f64>().ok()?;
                    if px.is_finite() && sz.is_finite() && px > 0.0 && sz > 0.0 {
                        Some((px, sz))
                    } else {
                        None
                    }
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Parse an Ondo Perps `depthBooksPerps` frame into `(market, bids, asks)` snapshots.
/// The frame shape is:
/// `{"type":"update","channel":"depthBooksPerps","data":[{"market":"AAPL-USD.P","bids":[["227.4","100"]],"asks":[["227.6","80"]]}]}`
pub(crate) fn parse_ondoperps_depth_all(v: &Value) -> Vec<(String, L2Sides)> {
    if v.get("channel").and_then(|c| c.as_str()) != Some("depthBooksPerps") {
        return Vec::new();
    }
    let Some(items) = v.get("data").and_then(|d| d.as_array()) else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let Some(market) = item.get("market").and_then(|m| m.as_str()) else {
            continue;
        };
        let bids = item.get("bids").map(parse_levels).unwrap_or_default();
        let asks = item.get("asks").map(parse_levels).unwrap_or_default();
        out.push((market.to_string(), (bids, asks)));
    }
    out
}

/// Parse a single symbol's L2 book from a `depthBooksPerps` frame.
pub(crate) fn parse_ondoperps_depth_for(v: &Value, symbol: &str) -> Option<L2Sides> {
    parse_ondoperps_depth_all(v)
        .into_iter()
        .find(|(m, _)| m == symbol)
        .map(|(_, sides)| sides)
}


#[derive(serde::Deserialize)]
struct OndoDepthItemRef<'a> {
    market: &'a str,
    #[serde(default, borrow)]
    bids: Vec<[&'a str; 2]>,
    #[serde(default, borrow)]
    asks: Vec<[&'a str; 2]>,
}

#[derive(serde::Deserialize)]
struct OndoDepthFrameRef<'a> {
    #[serde(rename = "type")]
    frame_type: Option<&'a str>,
    channel: &'a str,
    #[serde(borrow)]
    data: Vec<OndoDepthItemRef<'a>>,
}

/// Zero-copy fast path for Ondo Perps `depthBooksPerps` WS frames.
pub(crate) fn try_parse_ondoperps_depth_str<'a>(
    text: &'a str,
    bids_out: &mut Vec<(f64, f64)>,
    asks_out: &mut Vec<(f64, f64)>,
    mut on_market: impl FnMut(&'a str, &[(f64, f64)], &[(f64, f64)]),
) -> bool {
    if !text.contains("\"depthBooksPerps\"") {
        return false;
    }
    let Ok(frame) = serde_json::from_str::<OndoDepthFrameRef<'a>>(text) else {
        return false;
    };
    if frame.channel != "depthBooksPerps" {
        return false;
    }
    if let Some(t) = frame.frame_type {
        if t != "update" && t != "snapshot" {
            return false;
        }
    }
    for item in &frame.data {
        bids_out.clear();
        asks_out.clear();
        for [px_s, sz_s] in &item.bids {
            if let (Ok(px), Ok(sz)) = (px_s.parse::<f64>(), sz_s.parse::<f64>()) {
                if px.is_finite() && sz.is_finite() && px > 0.0 && sz > 0.0 {
                    bids_out.push((px, sz));
                }
            }
        }
        for [px_s, sz_s] in &item.asks {
            if let (Ok(px), Ok(sz)) = (px_s.parse::<f64>(), sz_s.parse::<f64>()) {
                if px.is_finite() && sz.is_finite() && px > 0.0 && sz > 0.0 {
                    asks_out.push((px, sz));
                }
            }
        }
        on_market(item.market, bids_out, asks_out);
    }
    !frame.data.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_depth_books_perps_frame() {
        let v: Value = serde_json::from_str(
            r#"{"type":"update","channel":"depthBooksPerps","data":[
                {"market":"AAPL-USD.P","time":"2026-12-10T12:00:00Z",
                 "bids":[["227.40","100.0"],["227.30","250.0"]],
                 "asks":[["227.60","80.0"],["227.70","150.0"]]}
            ]}"#,
        )
        .unwrap();
        let all = parse_ondoperps_depth_all(&v);
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].0, "AAPL-USD.P");
        assert_eq!(all[0].1 .0, vec![(227.4, 100.0), (227.3, 250.0)]);
        assert_eq!(all[0].1 .1, vec![(227.6, 80.0), (227.7, 150.0)]);

        let single = parse_ondoperps_depth_for(&v, "AAPL-USD.P").unwrap();
        assert_eq!(single.0[0], (227.4, 100.0));
        assert!(parse_ondoperps_depth_for(&v, "BTC-USD.P").is_none());
    }

    #[test]
    fn empty_depth_frame_is_emitted_not_dropped() {
        let v: Value = serde_json::from_str(
            r#"{"type":"update","channel":"depthBooksPerps","data":[
                {"market":"AAPL-USD.P","time":"2026-12-10T12:00:00Z","bids":[],"asks":[]}
            ]}"#,
        )
        .unwrap();
        let all = parse_ondoperps_depth_all(&v);
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].0, "AAPL-USD.P");
        assert!(all[0].1 .0.is_empty());
        assert!(all[0].1 .1.is_empty());

        let single = parse_ondoperps_depth_for(&v, "AAPL-USD.P").unwrap();
        assert!(single.0.is_empty());
        assert!(single.1.is_empty());
    }

    #[test]
    fn try_parse_ondoperps_depth_str_multi_market_and_empty() {
        let raw = r#"{"type":"update","channel":"depthBooksPerps","data":[{"market":"AAPL-USD.P","bids":[["227.4","100"],["227.3","0"]],"asks":[["227.6","80"]]},{"market":"TSLA-USD.P","bids":[],"asks":[]}]}"#;
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        let mut seen = Vec::new();
        assert!(try_parse_ondoperps_depth_str(raw, &mut bids, &mut asks, |m, b, a| {
            seen.push((m.to_string(), b.to_vec(), a.to_vec()));
        }));
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0], ("AAPL-USD.P".to_string(), vec![(227.4, 100.0)], vec![(227.6, 80.0)]));
        assert_eq!(seen[1], ("TSLA-USD.P".to_string(), vec![], vec![]));
        assert!(!try_parse_ondoperps_depth_str(r#"{"type":"subscribed","channel":"depthBooksPerps","data":[]}"#, &mut bids, &mut asks, |_, _, _| {}));
    }
}
