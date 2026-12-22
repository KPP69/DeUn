//! Hyperliquid / Entropy public orderbook frame parser (`l2Book`).

/// Hyperliquid `l2Book` frame: `data.levels` is `[bids, asks]`, each
/// level `{"px", "sz", "n"}`. Returns `(bids, asks)` as float pairs.
pub type HlL2Sides = (Vec<(f64, f64)>, Vec<(f64, f64)>);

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
                    if !px.is_finite() || !sz.is_finite() || px <= 0.0 || sz < 0.0 {
                        return None;
                    }
                    Some((px, sz))
                })
                .collect()
        })
    };
    Some((parse_side(&levels[0])?, parse_side(&levels[1])?))
}


#[derive(serde::Deserialize)]
struct HlL2LevelRef<'a> {
    px: &'a str,
    sz: &'a str,
}

#[derive(serde::Deserialize)]
struct HlL2DataRef<'a> {
    coin: &'a str,
    #[serde(borrow)]
    levels: [Vec<HlL2LevelRef<'a>>; 2],
}

#[derive(serde::Deserialize)]
struct HlL2FrameRef<'a> {
    channel: &'a str,
    #[serde(borrow)]
    data: HlL2DataRef<'a>,
}

/// Zero-copy fast path for Hyperliquid `l2Book` WS frames.
/// Parses directly into caller-owned scratch vectors and returns the borrowed `coin`,
/// avoiding `serde_json::Value` tree allocation on the hot market-data path.
/// Returns `None` for non-`l2Book` frames or unexpected shapes so callers can fall back.
pub fn try_parse_hl_l2book_str<'a>(
    text: &'a str,
    bids_out: &mut Vec<(f64, f64)>,
    asks_out: &mut Vec<(f64, f64)>,
) -> Option<&'a str> {
    if !text.contains("\"l2Book\"") {
        return None;
    }
    let frame: HlL2FrameRef<'a> = serde_json::from_str(text).ok()?;
    if frame.channel != "l2Book" {
        return None;
    }
    bids_out.clear();
    asks_out.clear();
    for r in &frame.data.levels[0] {
        if let (Ok(px), Ok(sz)) = (r.px.parse::<f64>(), r.sz.parse::<f64>()) {
            if px.is_finite() && sz.is_finite() && px > 0.0 && sz >= 0.0 {
                bids_out.push((px, sz));
            }
        }
    }
    for r in &frame.data.levels[1] {
        if let (Ok(px), Ok(sz)) = (r.px.parse::<f64>(), r.sz.parse::<f64>()) {
            if px.is_finite() && sz.is_finite() && px > 0.0 && sz >= 0.0 {
                asks_out.push((px, sz));
            }
        }
    }
    Some(frame.data.coin)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_hl_l2book_filters_non_finite_and_invalid_levels() {
        let v = serde_json::json!({
            "data": {
                "levels": [
                    [
                        {"px": "100.5", "sz": "1.2", "n": 1},
                        {"px": "NaN", "sz": "1.0", "n": 1},
                        {"px": "Infinity", "sz": "1.0", "n": 1},
                        {"px": "0", "sz": "1.0", "n": 1},
                        {"px": "-5.0", "sz": "1.0", "n": 1},
                        {"px": "99.0", "sz": "-0.1", "n": 1},
                        {"px": "98.0", "sz": "NaN", "n": 1},
                        {"px": "97.0", "sz": "0", "n": 1}
                    ],
                    [
                        {"px": "101.0", "sz": "2.0", "n": 1},
                        {"px": "inf", "sz": "1.0", "n": 1}
                    ]
                ]
            }
        });
        let (bids, asks) = parse_hl_l2book(&v).unwrap();
        assert_eq!(bids, vec![(100.5, 1.2), (97.0, 0.0)]);
        assert_eq!(asks, vec![(101.0, 2.0)]);
    }

    #[test]
    fn try_parse_hl_l2book_str_matches_value_parser_and_skips_control() {
        let raw = r#"{"channel":"l2Book","data":{"coin":"BTC","time":1700000000,"levels":[[{"px":"100.5","sz":"1.2","n":1},{"px":"NaN","sz":"1.0","n":1},{"px":"97.0","sz":"0","n":1}],[{"px":"101.0","sz":"2.0","n":1},{"px":"inf","sz":"1.0","n":1}]]}}"#;
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        let coin = try_parse_hl_l2book_str(raw, &mut bids, &mut asks).unwrap();
        assert_eq!(coin, "BTC");
        let v: serde_json::Value = serde_json::from_str(raw).unwrap();
        let (vb, va) = parse_hl_l2book(&v).unwrap();
        assert_eq!(bids, vb);
        assert_eq!(asks, va);

        assert!(try_parse_hl_l2book_str(r#"{"channel":"pong"}"#, &mut bids, &mut asks).is_none());
    }
}
