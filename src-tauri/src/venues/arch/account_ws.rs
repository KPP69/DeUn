//! Arch private account WebSocket (`wss://perps.arch.network/v2/ws`).
//!
//! Authenticates with a signed `arch-perps/auth/v1` payload (5 min expiry),
//! listens for `fill`, `order_placed`, `order_reduced`, `order_grown`,
//! `order_closed`, `margin_adjusted`, `leverage_set`, `lagged`, `halted`,
//! and inherits the platform standard 20s WS protocol Ping (Arch idle close is 120s).

use std::time::Instant;

use serde_json::Value;

use super::rest::{parse_fill_item, parse_order_history_item};
use super::sign::{digest_tagged, encode_auth_v1};
use super::{ArchAdapter, ARCH_WS_URL};
use crate::core::types::OrderStatus;
use crate::core::util::now_ms;
use crate::venues::common::{
    run_private_ws_loop, AccountWsLifecycle, PrivateWsHandler, PrivateWsPing,
};
use crate::venues::ExchangeAdapter;

const AUTH_EXPIRY_MS: i64 = 300_000;

/// Build the signed `subscribe: "account"` frame for Arch WS v2.
pub(crate) fn build_account_subscribe_frame(
    account_hex: &str,
    account_bytes: &[u8; 32],
    exchange_bytes: &[u8; 32],
    signer: &super::sign::ArchSigner,
    now_epoch_ms: i64,
) -> Result<String, String> {
    let expires_at_ms = (now_epoch_ms.max(0) as u64).saturating_add(AUTH_EXPIRY_MS as u64);
    let (tag, borsh) = encode_auth_v1(account_bytes, expires_at_ms);
    let digest = digest_tagged(exchange_bytes, tag, &borsh);
    let sig = signer
        .try_sign_digest(&digest)
        .map_err(|e| format!("Arch 账户订阅签名失败：{e}"))?;
    Ok(serde_json::json!({
        "subscribe": "account",
        "auth": {
            "account": account_hex,
            "expires_at_ms": expires_at_ms,
            "signer": signer.public_key_hex(),
            "signature": sig,
        }
    })
    .to_string())
}

/// Parsed Arch private account WS event classification.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ArchWsEvent {
    Subscribed,
    Fill,
    OrderChanged,
    OrderClosed(OrderStatus, Option<String>),
    AccountMutated,
    Reconnect(String),
    Ignore,
}

pub(crate) fn classify_ws_event(v: &Value) -> ArchWsEvent {
    let event_type = v["type"]
        .as_str()
        .or_else(|| v["event"].as_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    match event_type.as_str() {
        "subscribed" => ArchWsEvent::Subscribed,
        "fill" => ArchWsEvent::Fill,
        "order_placed" | "order_reduced" | "order_grown" => ArchWsEvent::OrderChanged,
        "order_closed" => {
            let reason = v["reason"]
                .as_str()
                .or_else(|| v["state"].as_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            let status = match reason.as_str() {
                "filled" => OrderStatus::Filled,
                "cancelled" | "canceled" => OrderStatus::Canceled,
                "expired" => OrderStatus::Expired,
                "rejected" | "insufficient_margin" | "reduce_only" | "liquidated" => {
                    OrderStatus::Rejected
                }
                _ => OrderStatus::Unresolved,
            };
            let err_reason = if status == OrderStatus::Rejected && !reason.is_empty() {
                Some(reason)
            } else {
                None
            };
            ArchWsEvent::OrderClosed(status, err_reason)
        }
        "margin_adjusted" | "leverage_set" => ArchWsEvent::AccountMutated,
        "lagged" | "halted" | "error" => {
            let detail = v["message"]
                .as_str()
                .or_else(|| v["error"].as_str())
                .unwrap_or(&event_type)
                .to_string();
            ArchWsEvent::Reconnect(format!("Arch WS {event_type}: {detail}"))
        }
        _ => ArchWsEvent::Ignore,
    }
}

impl ArchAdapter {
    pub(crate) async fn ws_loop(&self) {
        run_private_ws_loop(self).await;
    }

    fn on_ws_text(&self, text: &str) -> Result<Option<String>, (String, bool)> {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return Ok(None);
        };
        let recv = Instant::now();
        match classify_ws_event(&v) {
            ArchWsEvent::Subscribed => {
                let rest_ok = self.rest_ok.load(std::sync::atomic::Ordering::SeqCst);
                self.mark_ws_subscribed_if_rest_ok(rest_ok);
                self.wake_sync();
                Ok(None)
            }
            ArchWsEvent::Fill => {
                self.note_ws_heartbeat();
                let by_id = self
                    .markets_by_id
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let by_sym = self
                    .markets
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let decimals = self.collateral_decimals();
                if let Some(mut fill) =
                    parse_fill_item(&v, &self.account_id, &self.id, decimals, &by_id, &by_sym)
                {
                    if !fill.order_id.is_empty() {
                        if let Some(stored) = self
                            .orders
                            .get_by_account_oid(&self.account_id, &fill.order_id)
                        {
                            fill.client_order_id = stored.client_order_id;
                        }
                    }
                    let latest_live = self.base.apply_ws_trade_fills(
                        std::slice::from_ref(&fill),
                        self.sync.as_deref(),
                        false,
                        true,
                        recv,
                        |_, _| {},
                    );
                    self.base.group_and_append_fills(vec![fill]);
                    if let Some(live) = latest_live {
                        self.publish_ws_estimated_live(live);
                    }
                }
                self.wake_sync();
                Ok(None)
            }
            ev @ (ArchWsEvent::OrderChanged | ArchWsEvent::OrderClosed(_, _)) => {
                let (closed_override, closed_reason) = match ev {
                    ArchWsEvent::OrderClosed(status, reason) => (Some(status), reason),
                    _ => (None, None),
                };
                self.note_ws_heartbeat();
                let by_id = self
                    .markets_by_id
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let by_sym = self
                    .markets
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let decimals = self.collateral_decimals();
                if let Some(mut info) = parse_order_history_item(
                    &v,
                    &self.account_id,
                    &self.id,
                    None,
                    decimals,
                    &by_id,
                    &by_sym,
                ) {
                    if let Some(closed_status) = closed_override {
                        if closed_status != OrderStatus::Unresolved
                            && info.status == OrderStatus::Unresolved
                        {
                            info.status = closed_status;
                        }
                    }
                    if info.error.is_none() && closed_reason.is_some() {
                        info.error = closed_reason;
                    }
                    self.orders.apply_query(&info);
                }
                self.wake_sync();
                Ok(None)
            }
            ArchWsEvent::AccountMutated => {
                self.note_ws_heartbeat();
                self.wake_sync();
                Ok(None)
            }
            ArchWsEvent::Reconnect(reason) => {
                self.log("warn", format!("[私有 WS] {} {reason}", self.account_tag()));
                Err((reason, true))
            }
            ArchWsEvent::Ignore => Ok(None),
        }
    }
}

crate::venues::common::impl_account_ws_lifecycle!(ArchAdapter);

#[async_trait::async_trait]
impl PrivateWsHandler for ArchAdapter {
    fn ws_url(&self) -> &str {
        ARCH_WS_URL
    }

    fn ws_venue_label(&self) -> &'static str {
        "Arch"
    }

    fn ping_mode(&self) -> PrivateWsPing {
        PrivateWsPing::Protocol
    }

    fn ws_sync_manager(&self) -> Option<&crate::market::sync::SyncManager> {
        self.sync.as_deref()
    }

    async fn ws_poll_account_force(&self) {
        self.poll_account_force().await;
    }

    async fn build_subscriptions(&self) -> Result<Vec<String>, String> {
        let info = self
            .ensure_info()
            .await
            .map_err(|e| format!("Arch 获取 info 失败：{e}"))?;
        Ok(vec![build_account_subscribe_frame(
            &self.account_hex,
            &self.account_bytes,
            &info.exchange_bytes,
            &self.signer,
            now_ms(),
        )?])
    }

    fn on_ws_text_frame(&self, text: &str) -> Result<Option<String>, (String, bool)> {
        self.on_ws_text(text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_account_subscribe_frame_contains_signed_auth() {
        let acct = [0xaa; 32];
        let acct_hex = "aa".repeat(32);
        let exchange = [0x22; 32];
        let signer = super::super::sign::ArchSigner::from_secret_hex(&"01".repeat(32))
            .expect("valid signer");
        let raw =
            build_account_subscribe_frame(&acct_hex, &acct, &exchange, &signer, 1_700_000_000_000)
                .expect("signed frame");
        let v: Value = serde_json::from_str(&raw).expect("json");
        assert_eq!(v["subscribe"], "account");
        assert_eq!(v["auth"]["account"], acct_hex);
        assert_eq!(v["auth"]["expires_at_ms"], 1_700_000_300_000u64);
        assert_eq!(v["auth"]["signer"], signer.public_key_hex());
        assert_eq!(v["auth"]["signature"].as_str().unwrap().len(), 128);
    }

    #[test]
    fn classify_ws_event_parses_fill_and_order_closed() {
        let fill = serde_json::json!({ "type": "fill", "order_id": 1 });
        assert_eq!(classify_ws_event(&fill), ArchWsEvent::Fill);

        let closed = serde_json::json!({ "type": "order_closed", "reason": "filled" });
        assert_eq!(
            classify_ws_event(&closed),
            ArchWsEvent::OrderClosed(OrderStatus::Filled, None)
        );

        let rej = serde_json::json!({ "type": "order_closed", "reason": "liquidated" });
        assert_eq!(
            classify_ws_event(&rej),
            ArchWsEvent::OrderClosed(OrderStatus::Rejected, Some("liquidated".to_string()))
        );

        let lagged = serde_json::json!({ "type": "lagged", "message": "slow consumer" });
        assert!(matches!(
            classify_ws_event(&lagged),
            ArchWsEvent::Reconnect(_)
        ));
    }
}
