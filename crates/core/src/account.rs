//! Account snapshots, open positions, and cross-venue pair leg references.

use serde::{Deserialize, Serialize};

/// One open position in a live account snapshot.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LivePosition {
    pub symbol: String,
    pub side: String,
    pub qty: f64,
    pub entry_price: f64,
    pub mark_price: f64,
    pub unrealized_pnl: f64,
}

/// Live state of one connected account pushed on WS updates or REST polls.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountLive {
    pub account_id: String,
    pub adapter_id: String,
    /// Underlying shared wallet key (e.g. Hyperliquid master wallet shared
    /// between `hyperliquid` and `entropy`) so total equity is not double-counted.
    pub wallet_key: Option<String>,
    /// `"connecting"` | `"connected"` | `"error"` | `"disconnected"`.
    pub status: String,
    /// Last measured REST round-trip latency in ms.
    pub latency_ms: Option<u64>,
    pub equity_usd: f64,
    /// Free margin reported by the venue (`None` = unknown, never a fake 0).
    pub available_usd: Option<f64>,
    /// Unrealized PnL reported by the venue (`None` = unknown).
    pub pnl_usd: Option<f64>,
    pub currency: String,
    pub positions: Vec<LivePosition>,
    pub error: Option<String>,
    /// Data source: `"ws"` or `"rest"`.
    #[serde(default = "default_source_rest")]
    pub source: String,
    /// True while account WS is down or silent (REST fallback mode).
    #[serde(default)]
    pub degraded: bool,
    pub ts: i64,
}

/// One leg of a cross-venue pair: account, exchange, and native symbol.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LegRef {
    pub account_id: String,
    pub exchange_id: String,
    pub symbol: String,
}

fn default_source_rest() -> String {
    "rest".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_live_serializes_camel_case_with_defaults() {
        let json = serde_json::json!({
            "accountId": "acc-1",
            "adapterId": "hyperliquid",
            "walletKey": "0xabc",
            "status": "connected",
            "latencyMs": 42,
            "equityUsd": 1000.0,
            "availableUsd": 800.0,
            "pnlUsd": 12.5,
            "currency": "USDC",
            "positions": [],
            "error": null,
            "ts": 1700000000000i64
        });
        let live: AccountLive = serde_json::from_value(json).expect("deserialize");
        assert_eq!(live.source, "rest");
        assert!(!live.degraded);
        assert_eq!(live.wallet_key.as_deref(), Some("0xabc"));
    }
}
