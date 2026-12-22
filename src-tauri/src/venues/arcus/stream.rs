//! Arcus public orderbook frame parser (`l2Orderbook`).

/// Arcus `l2Orderbook` frame: `contents.bids/asks` are `[price, size]`
/// string pairs; every frame is a full snapshot.
pub(crate) type L2Sides = (Vec<(f64, f64)>, Vec<(f64, f64)>);

pub(crate) fn parse_arcus_l2(v: &serde_json::Value) -> Option<L2Sides> {
    let contents = v.get("contents")?;
    let parse_side = |side: &serde_json::Value| -> Option<Vec<(f64, f64)>> {
        side.as_array().map(|rows| {
            rows.iter()
                .filter_map(|r| {
                    let pair = r.as_array()?;
                    let px = pair.first().and_then(|p| p.as_str())?.parse::<f64>().ok()?;
                    let sz = pair.get(1).and_then(|s| s.as_str())?.parse::<f64>().ok()?;
                    (px.is_finite() && sz.is_finite() && px > 0.0 && sz >= 0.0).then_some((px, sz))
                })
                .collect()
        })
    };
    Some((
        parse_side(contents.get("bids")?)?,
        parse_side(contents.get("asks")?)?,
    ))
}


#[derive(serde::Deserialize)]
struct ArcusL2ContentsRef<'a> {
    #[serde(borrow)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow)]
    asks: Vec<[&'a str; 2]>,
}

#[derive(serde::Deserialize)]
struct ArcusL2FrameRef<'a> {
    #[serde(rename = "type")]
    frame_type: &'a str,
    channel: &'a str,
    id: &'a str,
    #[serde(borrow)]
    contents: ArcusL2ContentsRef<'a>,
}

/// Zero-copy fast path for Arcus `channel_data` / `l2Orderbook` WS frames.
pub(crate) fn try_parse_arcus_l2_str<'a>(
    text: &'a str,
    bids_out: &mut Vec<(f64, f64)>,
    asks_out: &mut Vec<(f64, f64)>,
) -> Option<&'a str> {
    if !text.contains("\"l2Orderbook\"") {
        return None;
    }
    let frame: ArcusL2FrameRef<'a> = serde_json::from_str(text).ok()?;
    if frame.frame_type != "channel_data" || frame.channel != "l2Orderbook" {
        return None;
    }
    bids_out.clear();
    asks_out.clear();
    for [px_s, sz_s] in &frame.contents.bids {
        if let (Ok(px), Ok(sz)) = (px_s.parse::<f64>(), sz_s.parse::<f64>()) {
            if px.is_finite() && sz.is_finite() && px > 0.0 && sz >= 0.0 {
                bids_out.push((px, sz));
            }
        }
    }
    for [px_s, sz_s] in &frame.contents.asks {
        if let (Ok(px), Ok(sz)) = (px_s.parse::<f64>(), sz_s.parse::<f64>()) {
            if px.is_finite() && sz.is_finite() && px > 0.0 && sz >= 0.0 {
                asks_out.push((px, sz));
            }
        }
    }
    Some(frame.id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn val(s: &str) -> serde_json::Value {
        serde_json::from_str(s).expect("fixture")
    }

    #[test]
    fn arcus_l2_snapshot_parses() {
        let v = val(
            r#"{"type":"channel_data","channel":"l2Orderbook","id":"BTC-USD","contents":{"bids":[["64822.9","0.85"]],"asks":[["64826.9","0.85"]],"lastSequenceId":1,"globalSequenceId":2,"timestamp":1783750906942677}}"#,
        );
        let (bids, asks) = parse_arcus_l2(&v).expect("book");
        assert_eq!(bids, vec![(64822.9, 0.85)]);
        assert_eq!(asks, vec![(64826.9, 0.85)]);
    }

    #[test]
    fn try_parse_arcus_l2_str_matches_value_parser_and_skips_control() {
        let raw = r#"{"type":"channel_data","channel":"l2Orderbook","id":"BTC-USD","contents":{"bids":[["64822.9","0.85"],["NaN","1"]],"asks":[["64826.9","0.85"],["0","1"]]}}"#;
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        let id = try_parse_arcus_l2_str(raw, &mut bids, &mut asks).unwrap();
        assert_eq!(id, "BTC-USD");
        let (vb, va) = parse_arcus_l2(&val(raw)).unwrap();
        assert_eq!(bids, vb);
        assert_eq!(asks, va);
        assert!(try_parse_arcus_l2_str(r#"{"type":"subscribed","channel":"l2Orderbook"}"#, &mut bids, &mut asks).is_none());
    }
}
