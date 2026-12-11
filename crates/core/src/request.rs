//! Standard order placement requests (internal + frontend IPC input).
//!
//! All fields use `#[serde(rename_all = "camelCase")]` to stay 100% compatible
//! with the untouched DeSSS v1 frontend (`src/lib/tauri.ts`).

use serde::{Deserialize, Serialize};

/// Canonical order request passed from strategy or execution to a [`crate::PrivateVenue`].
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderRequest {
    pub exchange_id: String,
    pub account_id: String,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    pub quantity: f64,
    pub price: Option<f64>,
    pub client_order_id: Option<String>,
    /// Reduce-only: may only shrink an open position, never grow or flip it.
    #[serde(default)]
    pub reduce_only: bool,
    /// Trigger (TP/SL) price; when set, this is a trigger order.
    #[serde(default)]
    pub trigger_px: Option<f64>,
    /// Trigger purpose: `"tp"` or `"sl"`.
    #[serde(default)]
    pub tpsl: Option<String>,
    /// Execute at market after trigger fires (defaults to true in venue driver).
    #[serde(default)]
    pub is_market: Option<bool>,
    /// Explicit trigger execution mode (`Some(true)` = market, `Some(false)` = limit).
    #[serde(default)]
    pub trigger_is_market: Option<bool>,
}

/// Wire input sent by the v1 Trading page `place_order` Tauri command.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaceOrderInput {
    pub account_id: String,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    pub quantity: f64,
    pub price: f64,
    #[serde(default)]
    pub reduce_only: Option<bool>,
    #[serde(default)]
    pub trigger_px: Option<f64>,
    #[serde(default)]
    pub tpsl: Option<String>,
    #[serde(default)]
    pub is_market: Option<bool>,
    #[serde(default)]
    pub trigger_is_market: Option<bool>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn place_order_input_matches_v1_frontend_camel_case() {
        let input: PlaceOrderInput = serde_json::from_str(
            r#"{"accountId":"acc-1","symbol":"BTC","side":"buy","orderType":"limit","quantity":0.01,"price":90000.0}"#,
        )
        .expect("frontend camelCase payload must deserialize");
        assert_eq!(input.account_id, "acc-1");
        assert_eq!(input.order_type, "limit");
        assert_eq!(input.reduce_only, None);
    }

    #[test]
    fn place_order_input_rejects_snake_case() {
        let err = serde_json::from_str::<PlaceOrderInput>(
            r#"{"account_id":"acc-1","symbol":"BTC","side":"buy","order_type":"limit","quantity":0.01,"price":90000.0}"#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("missing field `accountId`"));
    }

    #[test]
    fn place_order_input_supports_trigger_fields() {
        let v: PlaceOrderInput = serde_json::from_value(serde_json::json!({
            "accountId": "acc-1",
            "symbol": "BTC",
            "side": "sell",
            "orderType": "trigger",
            "quantity": 0.01,
            "price": 91000.0,
            "reduceOnly": true,
            "triggerPx": 91000.0,
            "tpsl": "tp",
            "isMarket": true
        }))
        .expect("trigger payload");
        assert_eq!(v.reduce_only, Some(true));
        assert_eq!(v.trigger_px, Some(91000.0));
        assert_eq!(v.tpsl.as_deref(), Some("tp"));
        assert_eq!(v.is_market, Some(true));
    }
}
