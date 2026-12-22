//! Lighter / RH Lighter public orderbook frame parser (`order_book`).

/// One parsed Lighter `order_book` frame.
pub(crate) enum LighterFrame {
    /// `subscribed/order_book`: full snapshot + nonce baseline.
    Snapshot {
        nonce: u64,
        bids: Vec<(f64, f64)>,
        asks: Vec<(f64, f64)>,
    },
    /// `update/order_book`: incremental delta, checked against the
    /// previous frame's nonce.
    Delta {
        begin_nonce: u64,
        nonce: u64,
        bids: Vec<(f64, f64)>,
        asks: Vec<(f64, f64)>,
    },
}

/// Lighter order_book frame: `type` is `subscribed/order_book` or
/// `update/order_book`; the book lives in `order_book` with string
/// `price` / `size` levels and `nonce` / `begin_nonce`. `offset` is
/// server-scoped and deliberately ignored (see `book.rs`).
pub(crate) fn parse_lighter_book_frame(v: &serde_json::Value) -> Option<LighterFrame> {
    let t = v.get("type").and_then(|t| t.as_str())?;
    let ob = v.get("order_book")?;
    let parse_side = |side: &serde_json::Value| -> Option<Vec<(f64, f64)>> {
        side.as_array().map(|rows| {
            rows.iter()
                .filter_map(|r| {
                    let px = r
                        .get("price")
                        .and_then(|p| p.as_str())?
                        .parse::<f64>()
                        .ok()?;
                    let sz = r
                        .get("size")
                        .and_then(|s| s.as_str())?
                        .parse::<f64>()
                        .ok()?;
                    (px.is_finite() && sz.is_finite() && px > 0.0 && sz >= 0.0).then_some((px, sz))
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


pub(crate) enum LighterFastKind {
    Snapshot { nonce: u64 },
    Delta { begin_nonce: u64, nonce: u64 },
}

#[derive(serde::Deserialize)]
struct LighterLevelRef<'a> {
    price: &'a str,
    size: &'a str,
}

#[derive(serde::Deserialize)]
struct LighterBookRef<'a> {
    #[serde(borrow)]
    bids: Vec<LighterLevelRef<'a>>,
    #[serde(borrow)]
    asks: Vec<LighterLevelRef<'a>>,
    nonce: u64,
    begin_nonce: Option<u64>,
}

#[derive(serde::Deserialize)]
struct LighterFrameRef<'a> {
    #[serde(rename = "type")]
    frame_type: &'a str,
    channel: &'a str,
    #[serde(borrow)]
    order_book: LighterBookRef<'a>,
}

/// Zero-copy fast path for Lighter `subscribed/order_book` & `update/order_book` frames.
/// Writes valid levels into caller-owned scratch vectors and returns `(channel, kind)`.
pub(crate) fn try_parse_lighter_book_str<'a>(
    text: &'a str,
    bids_out: &mut Vec<(f64, f64)>,
    asks_out: &mut Vec<(f64, f64)>,
) -> Option<(&'a str, LighterFastKind)> {
    if !text.contains("\"order_book\"") {
        return None;
    }
    let frame: LighterFrameRef<'a> = serde_json::from_str(text).ok()?;
    let kind = match frame.frame_type {
        "subscribed/order_book" => LighterFastKind::Snapshot {
            nonce: frame.order_book.nonce,
        },
        "update/order_book" => LighterFastKind::Delta {
            begin_nonce: frame.order_book.begin_nonce?,
            nonce: frame.order_book.nonce,
        },
        _ => return None,
    };
    bids_out.clear();
    asks_out.clear();
    for r in &frame.order_book.bids {
        if let (Ok(px), Ok(sz)) = (r.price.parse::<f64>(), r.size.parse::<f64>()) {
            if px.is_finite() && sz.is_finite() && px > 0.0 && sz >= 0.0 {
                bids_out.push((px, sz));
            }
        }
    }
    for r in &frame.order_book.asks {
        if let (Ok(px), Ok(sz)) = (r.price.parse::<f64>(), r.size.parse::<f64>()) {
            if px.is_finite() && sz.is_finite() && px > 0.0 && sz >= 0.0 {
                asks_out.push((px, sz));
            }
        }
    }
    Some((frame.channel, kind))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn val(s: &str) -> serde_json::Value {
        serde_json::from_str(s).expect("fixture")
    }

    #[test]
    fn lighter_snapshot_and_delta() {
        let snap = val(
            r#"{"type":"subscribed/order_book","channel":"order_book:1","order_book":{"asks":[{"price":"100","size":"1"}],"bids":[{"price":"99","size":"2"}],"offset":5,"nonce":10,"begin_nonce":9}}"#,
        );
        match parse_lighter_book_frame(&snap).expect("snapshot") {
            LighterFrame::Snapshot { nonce, bids, asks } => {
                assert_eq!(nonce, 10);
                assert_eq!(bids, vec![(99.0, 2.0)]);
                assert_eq!(asks, vec![(100.0, 1.0)]);
            }
            _ => panic!("expected snapshot"),
        }
        let delta = val(
            r#"{"type":"update/order_book","channel":"order_book:1","order_book":{"asks":[],"bids":[{"price":"99","size":"0"}],"offset":6,"nonce":12,"begin_nonce":10}}"#,
        );
        match parse_lighter_book_frame(&delta).expect("delta") {
            LighterFrame::Delta {
                begin_nonce,
                nonce,
                bids,
                ..
            } => {
                assert_eq!(begin_nonce, 10);
                assert_eq!(nonce, 12);
                assert_eq!(bids, vec![(99.0, 0.0)]);
            }
            _ => panic!("expected delta"),
        }
    }

    #[test]
    fn try_parse_lighter_book_str_matches_value_parser() {
        let snap_raw = r#"{"type":"subscribed/order_book","channel":"order_book:1","order_book":{"asks":[{"price":"100","size":"1"}],"bids":[{"price":"99","size":"2"}],"offset":5,"nonce":10,"begin_nonce":9}}"#;
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        let (ch, kind) = try_parse_lighter_book_str(snap_raw, &mut bids, &mut asks).unwrap();
        assert_eq!(ch, "order_book:1");
        assert!(matches!(kind, LighterFastKind::Snapshot { nonce: 10 }));
        assert_eq!(bids, vec![(99.0, 2.0)]);
        assert_eq!(asks, vec![(100.0, 1.0)]);

        let delta_raw = r#"{"type":"update/order_book","channel":"order_book:1","order_book":{"asks":[],"bids":[{"price":"99","size":"0"}],"offset":6,"nonce":12,"begin_nonce":10}}"#;
        let (ch, kind) = try_parse_lighter_book_str(delta_raw, &mut bids, &mut asks).unwrap();
        assert_eq!(ch, "order_book:1");
        assert!(matches!(kind, LighterFastKind::Delta { begin_nonce: 10, nonce: 12 }));
        assert_eq!(bids, vec![(99.0, 0.0)]);
        assert!(asks.is_empty());

        assert!(try_parse_lighter_book_str(r#"{"type":"ping"}"#, &mut bids, &mut asks).is_none());
    }
}
