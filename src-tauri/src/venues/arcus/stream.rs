//! Arcus public orderbook frame parser (`l2Orderbook`).

/// Arcus `l2Orderbook` frame: `contents.bids/asks` are `[price, size]`
/// string pairs; every frame is a full snapshot.
#[derive(Debug, PartialEq)]
pub(crate) enum ArcusL2Event {
    Snapshot {
        symbol: String,
        seq: Option<u64>,
        bids: Vec<(f64, f64)>,
        asks: Vec<(f64, f64)>,
    },
    Degraded {
        symbol: String,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ArcusL2FastEvent<'a> {
    Snapshot { symbol: &'a str, seq: Option<u64> },
    Degraded { symbol: &'a str },
}

pub(crate) fn parse_arcus_l2(v: &serde_json::Value) -> Option<ArcusL2Event> {
    if v.get("type").and_then(|t| t.as_str()) != Some("channel_data")
        || v.get("channel").and_then(|c| c.as_str()) != Some("l2Orderbook")
    {
        return None;
    }
    let symbol = v.get("id")?.as_str()?;
    if v.get("status").and_then(|s| s.as_str()) == Some("degraded") {
        return Some(ArcusL2Event::Degraded {
            symbol: symbol.to_string(),
        });
    }
    let contents = v.get("contents")?;
    let seq = contents.get("lastSequenceId").and_then(|s| s.as_u64());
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
    Some(ArcusL2Event::Snapshot {
        symbol: symbol.to_string(),
        seq,
        bids: parse_side(contents.get("bids")?)?,
        asks: parse_side(contents.get("asks")?)?,
    })
}

#[derive(serde::Deserialize)]
struct ArcusL2ContentsRef<'a> {
    #[serde(borrow)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow)]
    asks: Vec<[&'a str; 2]>,
    #[serde(rename = "lastSequenceId", default)]
    last_seq_id: Option<u64>,
}

#[derive(serde::Deserialize)]
struct ArcusL2FrameRef<'a> {
    #[serde(rename = "type")]
    frame_type: &'a str,
    channel: &'a str,
    id: &'a str,
    #[serde(default)]
    status: Option<&'a str>,
    #[serde(borrow, default)]
    contents: Option<ArcusL2ContentsRef<'a>>,
}

/// Zero-copy fast path for Arcus `channel_data` / `l2Orderbook` WS frames.
pub(crate) fn try_parse_arcus_l2_str<'a>(
    text: &'a str,
    bids_out: &mut Vec<(f64, f64)>,
    asks_out: &mut Vec<(f64, f64)>,
) -> Option<ArcusL2FastEvent<'a>> {
    if !text.contains("\"l2Orderbook\"") {
        return None;
    }
    let frame: ArcusL2FrameRef<'a> = serde_json::from_str(text).ok()?;
    if frame.frame_type != "channel_data" || frame.channel != "l2Orderbook" {
        return None;
    }
    if frame.status == Some("degraded") {
        return Some(ArcusL2FastEvent::Degraded { symbol: frame.id });
    }
    let contents = frame.contents?;
    bids_out.clear();
    asks_out.clear();
    for [px_s, sz_s] in &contents.bids {
        if let (Ok(px), Ok(sz)) = (px_s.parse::<f64>(), sz_s.parse::<f64>()) {
            if px.is_finite() && sz.is_finite() && px > 0.0 && sz >= 0.0 {
                bids_out.push((px, sz));
            }
        }
    }
    for [px_s, sz_s] in &contents.asks {
        if let (Ok(px), Ok(sz)) = (px_s.parse::<f64>(), sz_s.parse::<f64>()) {
            if px.is_finite() && sz.is_finite() && px > 0.0 && sz >= 0.0 {
                asks_out.push((px, sz));
            }
        }
    }
    Some(ArcusL2FastEvent::Snapshot {
        symbol: frame.id,
        seq: contents.last_seq_id,
    })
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
        match parse_arcus_l2(&v).expect("book") {
            ArcusL2Event::Snapshot {
                symbol,
                seq,
                bids,
                asks,
            } => {
                assert_eq!(symbol, "BTC-USD");
                assert_eq!(seq, Some(1));
                assert_eq!(bids, vec![(64822.9, 0.85)]);
                assert_eq!(asks, vec![(64826.9, 0.85)]);
            }
            other => panic!("expected Snapshot, got {other:?}"),
        }
    }

    #[test]
    fn try_parse_arcus_l2_str_matches_value_parser_and_skips_control() {
        let raw = r#"{"type":"channel_data","channel":"l2Orderbook","id":"BTC-USD","contents":{"bids":[["64822.9","0.85"],["NaN","1"]],"asks":[["64826.9","0.85"],["0","1"]],"lastSequenceId":42}}"#;
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        assert_eq!(
            try_parse_arcus_l2_str(raw, &mut bids, &mut asks),
            Some(ArcusL2FastEvent::Snapshot {
                symbol: "BTC-USD",
                seq: Some(42),
            })
        );
        match parse_arcus_l2(&val(raw)).unwrap() {
            ArcusL2Event::Snapshot {
                seq,
                bids: vb,
                asks: va,
                ..
            } => {
                assert_eq!(seq, Some(42));
                assert_eq!(bids, vb);
                assert_eq!(asks, va);
            }
            other => panic!("expected Snapshot, got {other:?}"),
        }
        assert!(try_parse_arcus_l2_str(
            r#"{"type":"subscribed","channel":"l2Orderbook"}"#,
            &mut bids,
            &mut asks
        )
        .is_none());
    }

    #[test]
    fn arcus_degraded_with_and_without_contents() {
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        let without =
            r#"{"type":"channel_data","channel":"l2Orderbook","id":"BTC-USD","status":"degraded"}"#;
        assert_eq!(
            try_parse_arcus_l2_str(without, &mut bids, &mut asks),
            Some(ArcusL2FastEvent::Degraded { symbol: "BTC-USD" })
        );
        assert_eq!(
            parse_arcus_l2(&val(without)),
            Some(ArcusL2Event::Degraded {
                symbol: "BTC-USD".to_string()
            })
        );

        let with_contents = r#"{"type":"channel_data","channel":"l2Orderbook","id":"BTC-USD","status":"degraded","contents":{"bids":[["64822.9","0.85"]],"asks":[["64826.9","0.85"]],"lastSequenceId":9}}"#;
        assert_eq!(
            try_parse_arcus_l2_str(with_contents, &mut bids, &mut asks),
            Some(ArcusL2FastEvent::Degraded { symbol: "BTC-USD" })
        );
        assert_eq!(
            parse_arcus_l2(&val(with_contents)),
            Some(ArcusL2Event::Degraded {
                symbol: "BTC-USD".to_string()
            })
        );
    }
}
