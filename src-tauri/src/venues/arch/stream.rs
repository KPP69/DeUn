//! Arch Perps public WebSocket frame parsers (`quote`, `lot`).

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ArchQuoteFrame {
    pub(crate) market: u16,
    pub(crate) bid_atoms: u64,
    pub(crate) ask_atoms: u64,
}

#[derive(serde::Deserialize)]
struct ArchQuoteFrameRef<'a> {
    #[serde(rename = "type")]
    frame_type: &'a str,
    market: u16,
    bid: u64,
    ask: u64,
}

/// Fast-path string parser for Arch `quote` WS frames:
/// `{"type":"quote","market":0,"bid":48550,"ask":48555}`.
pub(crate) fn try_parse_arch_quote_str(text: &str) -> Option<ArchQuoteFrame> {
    if !text.contains("\"quote\"") {
        return None;
    }
    let frame: ArchQuoteFrameRef<'_> = serde_json::from_str(text).ok()?;
    if frame.frame_type != "quote" {
        return None;
    }
    Some(ArchQuoteFrame {
        market: frame.market,
        bid_atoms: frame.bid,
        ask_atoms: frame.ask,
    })
}

/// Parse an Arch `quote` JSON value.
pub(crate) fn parse_arch_quote(v: &serde_json::Value) -> Option<ArchQuoteFrame> {
    if v.get("type")?.as_str()? != "quote" {
        return None;
    }
    let market = u16::try_from(v.get("market")?.as_u64()?).ok()?;
    let bid_atoms = v.get("bid")?.as_u64()?;
    let ask_atoms = v.get("ask")?.as_u64()?;
    Some(ArchQuoteFrame {
        market,
        bid_atoms,
        ask_atoms,
    })
}

/// Parse an Arch `lot` update JSON value:
/// `{"type":"lot","market":0,"lots_per_unit":1000000,"factor":1}`.
/// Returns `(market_id, lots_per_unit)`.
pub(crate) fn parse_arch_lot_update(v: &serde_json::Value) -> Option<(u16, u64)> {
    if v.get("type")?.as_str()? != "lot" {
        return None;
    }
    let market = u16::try_from(v.get("market")?.as_u64()?).ok()?;
    let lots_per_unit = v.get("lots_per_unit")?.as_u64()?;
    if lots_per_unit == 0 {
        return None;
    }
    Some((market, lots_per_unit))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn val(s: &str) -> serde_json::Value {
        serde_json::from_str(s).expect("valid json fixture")
    }

    #[test]
    fn quote_parsers_match_and_reject_invalid() {
        let raw = r#"{"type":"quote","market":0,"bid":48550,"ask":48555}"#;
        let expected = ArchQuoteFrame {
            market: 0,
            bid_atoms: 48550,
            ask_atoms: 48555,
        };
        assert_eq!(try_parse_arch_quote_str(raw), Some(expected));
        assert_eq!(parse_arch_quote(&val(raw)), Some(expected));

        // Non-quote frame skipped
        let other = r#"{"type":"lot","market":0,"lots_per_unit":1000000,"factor":1}"#;
        assert_eq!(try_parse_arch_quote_str(other), None);
        assert_eq!(parse_arch_quote(&val(other)), None);

        // Wrong type even when substring "quote" appears elsewhere
        let decoy = r#"{"type":"info","note":"quote","market":0,"bid":1,"ask":2}"#;
        assert_eq!(try_parse_arch_quote_str(decoy), None);

        // Out-of-range market id or negative price rejected
        let bad_mkt = r#"{"type":"quote","market":70000,"bid":1,"ask":2}"#;
        assert_eq!(try_parse_arch_quote_str(bad_mkt), None);
        assert_eq!(parse_arch_quote(&val(bad_mkt)), None);

        let neg_bid = r#"{"type":"quote","market":0,"bid":-1,"ask":2}"#;
        assert_eq!(try_parse_arch_quote_str(neg_bid), None);
        assert_eq!(parse_arch_quote(&val(neg_bid)), None);
    }

    #[test]
    fn lot_update_parser_handles_valid_and_invalid() {
        let raw = r#"{"type":"lot","market":2,"lots_per_unit":1000000,"factor":1}"#;
        assert_eq!(parse_arch_lot_update(&val(raw)), Some((2, 1_000_000)));

        let zero_lpu = r#"{"type":"lot","market":2,"lots_per_unit":0,"factor":1}"#;
        assert_eq!(parse_arch_lot_update(&val(zero_lpu)), None);

        let wrong_type = r#"{"type":"quote","market":2,"bid":1,"ask":2}"#;
        assert_eq!(parse_arch_lot_update(&val(wrong_type)), None);
    }
}
