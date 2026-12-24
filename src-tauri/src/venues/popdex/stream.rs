//! PopDEX public order-book WebSocket frame parser (`wss://ws.popdex.xyz/v1/ws/public`).
//!
//! Subscribes to `books50` (full 50-level snapshots on every push):
//! `{ "arg": { "category": "Futures", "topic": "books50", "symbol": "BTCUSDT" }, "action": "snapshot", "data": { "a": [[px, sz], ...], "b": [[px, sz], ...], "ts": ... } }`

use serde_json::Value;

use crate::core::util::parse_finite_f64;

fn parse_levels(arr: Option<&Vec<Value>>) -> Vec<(f64, f64)> {
    let Some(levels) = arr else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(levels.len());
    for row in levels {
        let Some(pair) = row.as_array() else {
            continue;
        };
        if pair.len() < 2 {
            continue;
        }
        let Some(px) = parse_finite_f64(&pair[0]).filter(|p| *p > 0.0) else {
            continue;
        };
        let Some(sz) = parse_finite_f64(&pair[1]).filter(|q| *q > 0.0) else {
            continue;
        };
        out.push((px, sz));
    }
    out
}

/// Parse a PopDEX public orderbook WS frame into `(symbol, bids, asks)`.
///
/// Returns `None` for non-orderbook frames (e.g. subscribe acks, account/order topics).
pub(crate) type ParsedPopdexBook = (String, Vec<(f64, f64)>, Vec<(f64, f64)>);

pub(crate) fn parse_popdex_book(v: &Value) -> Option<ParsedPopdexBook> {
    if v.get("action").and_then(|a| a.as_str()) != Some("snapshot") {
        return None;
    }
    let arg = v.get("arg")?;
    let topic = arg.get("topic")?.as_str()?;
    if !topic.starts_with("books") {
        return None;
    }
    let symbol = arg.get("symbol")?.as_str()?.trim();
    if symbol.is_empty() {
        return None;
    }
    let data = v.get("data")?;
    let book_obj = if data.is_object() {
        data
    } else {
        data.as_array().and_then(|a| a.first())?
    };
    let bids_arr = book_obj.get("b").and_then(|x| x.as_array());
    let asks_arr = book_obj.get("a").and_then(|x| x.as_array());
    if bids_arr.is_none() && asks_arr.is_none() {
        return None;
    }
    let bids = parse_levels(bids_arr);
    let asks = parse_levels(asks_arr);
    Some((symbol.to_string(), bids, asks))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_popdex_books50_snapshot() {
        let frame: Value = serde_json::json!({
            "arg": {
                "category": "Futures",
                "topic": "books50",
                "symbol": "BTCUSDT"
            },
            "action": "snapshot",
            "data": {
                "b": [["95000.5", "1.2"], ["95000.0", "0"], ["bad", "1"]],
                "a": [["95001.0", "0.8"], ["95002.0", "2.5"]],
                "ts": "1773228715000"
            }
        });
        let (sym, bids, asks) = parse_popdex_book(&frame).expect("parsed");
        assert_eq!(sym, "BTCUSDT");
        assert_eq!(bids, vec![(95000.5, 1.2)]);
        assert_eq!(asks, vec![(95001.0, 0.8), (95002.0, 2.5)]);
    }

    #[test]
    fn empty_snapshot_returns_empty_sides() {
        let frame: Value = serde_json::json!({
            "arg": {
                "category": "Futures",
                "topic": "books50",
                "symbol": "BTCUSDT"
            },
            "action": "snapshot",
            "data": {
                "b": [],
                "a": [],
                "ts": "1773228715000"
            }
        });
        let (sym, bids, asks) = parse_popdex_book(&frame).expect("empty snapshot should parse");
        assert_eq!(sym, "BTCUSDT");
        assert!(bids.is_empty());
        assert!(asks.is_empty());
    }

    #[test]
    fn rejects_delta_and_missing_action() {
        let delta: Value = serde_json::json!({
            "arg": {
                "category": "Futures",
                "topic": "books50",
                "symbol": "BTCUSDT"
            },
            "action": "delta",
            "data": {
                "b": [["95000.5", "1.2"]],
                "a": [["95001.0", "0.8"]]
            }
        });
        assert!(parse_popdex_book(&delta).is_none());

        let no_action: Value = serde_json::json!({
            "arg": {
                "category": "Futures",
                "topic": "books50",
                "symbol": "BTCUSDT"
            },
            "data": {
                "b": [["95000.5", "1.2"]],
                "a": [["95001.0", "0.8"]]
            }
        });
        assert!(parse_popdex_book(&no_action).is_none());
    }

    #[test]
    fn ignores_non_book_frames() {
        let ack: Value = serde_json::json!({
            "event": "subscribe",
            "arg": { "category": "Futures", "topic": "books50", "symbol": "BTCUSDT" }
        });
        assert!(parse_popdex_book(&ack).is_none());

        let order_push: Value = serde_json::json!({
            "arg": { "walletId": "0x123", "topic": "order" },
            "data": []
        });
        assert!(parse_popdex_book(&order_push).is_none());
    }
}
