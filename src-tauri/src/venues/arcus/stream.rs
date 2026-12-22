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
}
