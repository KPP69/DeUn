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
}
