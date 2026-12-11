//! Cross-exchange base-symbol normalization.
//!
//! Native exchange symbols pass through the entire order/market chain
//! unchanged. This helper derives only the cross-exchange *search key*
//! (e.g. `io:NVDA` -> `NVDA`, `rhSPY/USDC` -> `SPY`, `BTC-USD` -> `BTC`).

/// Normalize an exchange-native symbol to a cross-exchange base name.
///
/// Only for catalog matching (search keys, base-symbol grouping):
/// NEVER send the normalized result to an exchange — always send the
/// native catalog `symbol` verbatim.
pub fn normalize_base_symbol(symbol: &str) -> String {
    let trimmed = symbol.trim();
    // Strip Lighter's lowercase `rh` prefix before uppercasing so real tickers
    // like `RHM/USDC` are not truncated to `M`.
    let mut s = if let Some((head, tail)) = trimmed.split_once('/') {
        if head.len() > 2 && head.starts_with("rh") {
            format!("{}/{}", &head[2..], tail).to_uppercase()
        } else {
            trimmed.to_uppercase()
        }
    } else {
        trimmed.to_uppercase()
    };
    if let Some(rest) = s.strip_prefix("IO:") {
        s = rest.to_string();
    }
    let mut base = if let Some((head, _)) = s.split_once('/') {
        head.to_string()
    } else {
        s
    };
    if let Some((head, _)) = base.split_once('-') {
        base = head.to_string();
    }
    for suffix in ["USDT", "USDC", "USDG", "USD"] {
        if base.len() > suffix.len() && base.ends_with(suffix) {
            base.truncate(base.len() - suffix.len());
            break;
        }
    }
    base
}


/// Canonical human-readable display name for a supported exchange ID.
///
/// Shared across backend logs, strategy guards, and cooldown status messages
/// to avoid duplicated match tables.
pub fn venue_display_name(exchange_id: &str) -> &str {
    match exchange_id {
        "hyperliquid" => "Hyperliquid",
        "entropy" => "Entropy",
        "lighter" => "Lighter",
        "lighter_robinhood" => "RH Lighter",
        "arcus" => "Arcus",
        "ondoperps" => "Ondo Perps",
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_base_symbol_cases() {
        assert_eq!(normalize_base_symbol("BTC"), "BTC");
        assert_eq!(normalize_base_symbol("io:NVDA"), "NVDA");
        assert_eq!(normalize_base_symbol("BTCUSDT"), "BTC");
        assert_eq!(normalize_base_symbol("ETHUSDC"), "ETH");
        assert_eq!(normalize_base_symbol("BTC-USD"), "BTC");
        assert_eq!(normalize_base_symbol("NVDA/USDG"), "NVDA");
        assert_eq!(normalize_base_symbol("rhSPY/USDC"), "SPY");
        assert_eq!(normalize_base_symbol("RHM/USDC"), "RHM");
        assert_eq!(normalize_base_symbol("1000BONK"), "1000BONK");
        assert_eq!(normalize_base_symbol("USDCAD"), "USDCAD");
        assert_eq!(normalize_base_symbol("kPEPEUSDT"), "KPEPE");
        assert_eq!(normalize_base_symbol("SPY"), "SPY");
        assert_eq!(normalize_base_symbol("BTC/USD"), "BTC");
        assert_eq!(normalize_base_symbol("NVDA-USD.P"), "NVDA");
    }
}
