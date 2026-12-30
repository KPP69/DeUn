//! Hyperliquid / Entropy signing: the agent key and the one-shot
//! `/exchange` write, plus the cancel action builders (pinned to the
//! official SDK's vectors).

use serde_json::Value;

use super::{HyperliquidAdapter, HL_EXCHANGE_URL};
use crate::core::error::VenueError;
use crate::venues::hyperliquid::signing::{self, Mp};

/// Boundary-aware numeric token match (matching `crate::core::error::contains_code_token`),
/// so `"418"` / `"429"` do not falsely match longer numeric literals.
fn contains_code_token(haystack: &str, code: &str) -> bool {
    let bytes = haystack.as_bytes();
    let code_bytes = code.as_bytes();
    if code_bytes.is_empty() || code_bytes.len() > bytes.len() {
        return false;
    }
    let starts_with_digit = code_bytes[0].is_ascii_digit();
    let mut i = 0usize;
    while let Some(rel) = haystack[i..].find(code) {
        let start = i + rel;
        let end = start + code_bytes.len();
        let left_ok = if start == 0 {
            true
        } else {
            let prev = bytes[start - 1];
            if starts_with_digit {
                !prev.is_ascii_alphanumeric() && prev != b'.' && prev != b'-'
            } else {
                !prev.is_ascii_alphanumeric()
            }
        };
        let right_ok = if end >= bytes.len() {
            true
        } else {
            let next = bytes[end];
            !next.is_ascii_alphanumeric()
                && !(next == b'.' && bytes.get(end + 1).is_some_and(|b| b.is_ascii_digit()))
        };
        if left_ok && right_ok {
            return true;
        }
        i = start + 1;
    }
    false
}

/// Returns `Some(418)` or `Some(429)` when a Hyperliquid WS RPC error payload indicates rate limiting.
pub(crate) fn rate_limit_code(msg: &str) -> Option<i64> {
    let lower = msg.to_ascii_lowercase();
    if contains_code_token(&lower, "418") {
        Some(418)
    } else if contains_code_token(&lower, "429")
        || lower.contains("rate limit")
        || lower.contains("too many")
    {
        Some(429)
    } else {
        None
    }
}

/// True when a Hyperliquid WS RPC error payload indicates rate limiting.
#[cfg(test)]
pub(crate) fn is_rate_limit_msg(msg: &str) -> bool {
    rate_limit_code(msg).is_some()
}

impl HyperliquidAdapter {
    /// The agent key, or a clear error when the account never saved
    /// one (read-only account).
    pub(crate) fn signing_key(&self) -> Result<(zeroize::Zeroizing<[u8; 32]>, String), VenueError> {
        match (&self.agent_secret, &self.agent_address) {
            (Some(secret), Some(addr)) => Ok((zeroize::Zeroizing::new(*secret), addr.clone())),
            _ => Err(VenueError::rejected(
                "该账户未保存 Agent 钱包私钥，无法下单".to_string(),
            )),
        }
    }

    /// One `/exchange` write. One-shot, no retry, 30s timeout.
    /// A transport failure, a non-2xx status, or an unreadable body
    /// is `UnknownOutcome` — the order may have landed, so the
    /// caller must reconcile by cloid.
    pub(crate) async fn post_exchange(
        &self,
        action_json: Value,
        action_mp: &Mp<'_>,
        nonce: u64,
        risk_reducing: bool,
    ) -> Result<Value, VenueError> {
        self.post_exchange_with_expiry(action_json, action_mp, nonce, risk_reducing, None)
            .await
    }

    pub(crate) async fn post_exchange_with_expiry(
        &self,
        action_json: Value,
        action_mp: &Mp<'_>,
        nonce: u64,
        risk_reducing: bool,
        expires_after: Option<u64>,
    ) -> Result<Value, VenueError> {
        if risk_reducing {
            self.check_cool_risk_reducing()?;
        } else {
            self.check_cool()?;
        }
        let (secret, _) = self.signing_key()?;
        let sig = signing::sign_l1_action_with_expiry(&secret, action_mp, nonce, expires_after)
            .map_err(VenueError::rejected)?;
        let body = serde_json::json!({
            "action": action_json,
            "nonce": nonce,
            "signature": {"r": sig.r, "s": sig.s, "v": sig.v},
            "vaultAddress": null,
            "expiresAfter": expires_after,
        });
        // Primary path: send signed action over the live private WS (`method: "post"`)
        // with a 3s timeout; seamlessly fall back to REST when WS is not connected.
        if self.ws_healthy() && self.ws_rpc.is_connected() {
            let req_id = self
                .ws_rpc_seq
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let frame = serde_json::json!({
                "method": "post",
                "id": req_id,
                "request": {
                    "type": "action",
                    "payload": body,
                },
            })
            .to_string();
            let rpc_res = if risk_reducing {
                self.ws_rpc
                    .call_urgent(req_id.to_string(), frame, std::time::Duration::from_secs(3))
                    .await
            } else {
                self.ws_rpc
                    .call(req_id.to_string(), frame, std::time::Duration::from_secs(3))
                    .await
            };
            match rpc_res
            {
                Ok(data) => {
                    let resp = &data["response"];
                    if resp["type"].as_str() == Some("error") {
                        let msg = resp["payload"]
                            .as_str()
                            .unwrap_or("Hyperliquid WS 请求被拒")
                            .to_string();
                        if let Some(code) = rate_limit_code(&msg) {
                            let secs = if code == 418 { 120 } else { 30 };
                            self.cool_down.note(Some(code), secs);
                            return Err(VenueError::RateLimited {
                                code: Some(code),
                                msg,
                            });
                        }
                        return Err(VenueError::rejected(msg));
                    }
                    if let Some(payload) = resp.get("payload").filter(|p| !p.is_null()) {
                        return Ok(payload.clone());
                    }
                    return Err(VenueError::UnknownOutcome(
                        "Hyperliquid WS 响应缺少 payload，订单状态未知".to_string(),
                    ));
                }
                Err(crate::venues::common::WsRpcErr::NotConnected) => {
                    // Socket closed before send; fall through to REST below.
                }
                Err(crate::venues::common::WsRpcErr::Timeout) => {
                    return Err(VenueError::UnknownOutcome(
                        "私有 WS 下单请求 3s 超时，订单状态未知".to_string(),
                    ));
                }
                Err(crate::venues::common::WsRpcErr::Disconnected(reason)) => {
                    return Err(VenueError::UnknownOutcome(format!(
                        "私有 WS 下单期间断开（{reason}），订单状态未知"
                    )));
                }
            }
        }
        let req = self.http().post(HL_EXCHANGE_URL).json(&body);
        let resp = crate::net::send_write(req).await.map_err(|e| {
            VenueError::UnknownOutcome(format!(
                "下单请求未收到交易所响应：{}",
                crate::net::http_error(&e)
            ))
        })?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.map_err(|e| {
                VenueError::UnknownOutcome(format!(
                    "读取交易所错误响应失败：{}",
                    crate::net::http_error(&e)
                ))
            })?;
            let snippet = crate::venues::common::sanitize_http_error_body(&text, 200);
            self.cool_down.note_http_status(status, true);
            return Err(match status.as_u16() {
                code @ (418 | 429) => VenueError::RateLimited {
                    code: Some(code as i64),
                    msg: if snippet.is_empty() {
                        "Hyperliquid 请求过于频繁".to_string()
                    } else {
                        snippet
                    },
                },
                400 | 422 => VenueError::Rejected {
                    code: Some(i64::from(status.as_u16())),
                    msg: if snippet.is_empty() {
                        format!("Hyperliquid 请求参数无效（HTTP {status}）")
                    } else {
                        snippet
                    },
                },
                _ => VenueError::UnknownOutcome(format!(
                    "交易所返回 HTTP {status}，订单状态未知"
                )),
            });
        }
        resp.json().await.map_err(|e| {
            VenueError::UnknownOutcome(format!("交易所响应无法解析，订单状态未知：{e}"))
        })
    }
}

/// The `cancel` action, exactly as the official Python SDK builds it
/// (`Exchange.bulk_cancel`): short keys `a` (asset) / `o` (oid) — the
/// same wire shorthand as the `order` action. NOTE the asymmetry:
/// `cancelByCloid` uses the full names `asset` / `cloid` instead.
/// Both forms were re-verified against the freshly installed official
/// SDK on 2026-11-26 (msgpack bytes, action hash and r/s/v
/// byte-identical for the test key 0x11…11, nonce 1700000000000);
/// the tests below pin the adapter's construction to those vectors,
/// so a future key-name drift fails loudly instead of silently
/// leaving the order on the book.
#[cfg(test)]
pub(crate) fn cancel_action_mp(asset: u32, oid: u64) -> Mp<'static> {
    cancel_action_mp_with_fast(asset, oid, false)
}

pub(crate) fn cancel_action_mp_with_fast(asset: u32, oid: u64, fast: bool) -> Mp<'static> {
    let mut fields = vec![
        ("type", Mp::Str("cancel")),
        (
            "cancels",
            Mp::Array(vec![Mp::Map(vec![
                ("a", Mp::UInt(asset as u64)),
                ("o", Mp::UInt(oid)),
            ])]),
        ),
    ];
    if fast {
        fields.push(("f", Mp::Bool(true)));
    }
    Mp::Map(fields)
}

#[cfg(test)]
pub(crate) fn cancel_action_json(asset: u32, oid: u64) -> Value {
    cancel_action_json_with_fast(asset, oid, false)
}

pub(crate) fn cancel_action_json_with_fast(asset: u32, oid: u64, fast: bool) -> Value {
    if fast {
        serde_json::json!({
            "type": "cancel",
            "cancels": [{"a": asset, "o": oid}],
            "f": true,
        })
    } else {
        serde_json::json!({
            "type": "cancel",
            "cancels": [{"a": asset, "o": oid}],
        })
    }
}

#[cfg(test)]
pub(crate) fn cancel_by_cloid_action_mp<'a>(asset: u32, cloid: &'a str) -> Mp<'a> {
    cancel_by_cloid_action_mp_with_fast(asset, cloid, false)
}

pub(crate) fn cancel_by_cloid_action_mp_with_fast<'a>(
    asset: u32,
    cloid: &'a str,
    fast: bool,
) -> Mp<'a> {
    let mut fields = vec![
        ("type", Mp::Str("cancelByCloid")),
        (
            "cancels",
            Mp::Array(vec![Mp::Map(vec![
                ("asset", Mp::UInt(asset as u64)),
                ("cloid", Mp::Str(cloid)),
            ])]),
        ),
    ];
    if fast {
        fields.push(("f", Mp::Bool(true)));
    }
    Mp::Map(fields)
}

#[cfg(test)]
pub(crate) fn cancel_by_cloid_action_json(asset: u32, cloid: &str) -> Value {
    cancel_by_cloid_action_json_with_fast(asset, cloid, false)
}

pub(crate) fn cancel_by_cloid_action_json_with_fast(
    asset: u32,
    cloid: &str,
    fast: bool,
) -> Value {
    if fast {
        serde_json::json!({
            "type": "cancelByCloid",
            "cancels": [{"asset": asset, "cloid": cloid}],
            "f": true,
        })
    } else {
        serde_json::json!({
            "type": "cancelByCloid",
            "cancels": [{"asset": asset, "cloid": cloid}],
        })
    }
}

/// The `updateLeverage` L1 action (`Exchange.update_leverage` in the
/// official Python SDK): key order `type`, `asset`, `isCross`, `leverage`.
pub(crate) fn update_leverage_action_mp(asset: u32, is_cross: bool, leverage: u32) -> Mp<'static> {
    Mp::Map(vec![
        ("type", Mp::Str("updateLeverage")),
        ("asset", Mp::UInt(asset as u64)),
        ("isCross", Mp::Bool(is_cross)),
        ("leverage", Mp::UInt(leverage as u64)),
    ])
}

pub(crate) fn update_leverage_action_json(asset: u32, is_cross: bool, leverage: u32) -> Value {
    serde_json::json!({
        "type": "updateLeverage",
        "asset": asset,
        "isCross": is_cross,
        "leverage": leverage,
    })
}

/// The `updateIsolatedMargin` L1 action (`Exchange.update_isolated_margin` in the
/// official Python SDK): key order `type`, `asset`, `isBuy`, `ntli` (N37).
/// `ntli` is signed micro-USD (1 USD = 1_000_000).
pub(crate) fn update_isolated_margin_action_mp(asset: u32, is_buy: bool, ntli: i64) -> Mp<'static> {
    Mp::Map(vec![
        ("type", Mp::Str("updateIsolatedMargin")),
        ("asset", Mp::UInt(asset as u64)),
        ("isBuy", Mp::Bool(is_buy)),
        ("ntli", Mp::Int(ntli)),
    ])
}

pub(crate) fn update_isolated_margin_action_json(asset: u32, is_buy: bool, ntli: i64) -> Value {
    serde_json::json!({
        "type": "updateIsolatedMargin",
        "asset": asset,
        "isBuy": is_buy,
        "ntli": ntli,
    })
}

/// Convert a USD delta to Hyperliquid `ntli` (6-decimal integer micro-USD).
pub(crate) fn usd_to_ntli(delta_usd: f64) -> Result<i64, String> {
    if !delta_usd.is_finite() {
        return Err("逐仓保证金划转金额无效".to_string());
    }
    let scaled = (delta_usd * 1_000_000.0).round();
    if scaled.abs() > (i64::MAX as f64) * 0.5 {
        return Err("逐仓保证金划转金额超出范围".to_string());
    }
    Ok(scaled as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The adapter's cancel actions, pinned to the official SDK's
    /// vectors (re-generated from the freshly installed SDK on
    /// 2026-11-26, test key 0x11…11, nonce 1700000000000 — same
    /// fixtures as `signing`'s golden-vector tests). This is the
    /// link the old tests missed: the signing was verified, but
    /// nothing checked that the adapter builds the same action the
    /// signer was tested with.
    #[test]
    fn cancel_actions_match_the_official_sdk() {
        let mut out = Vec::new();
        signing::encode_msgpack(&cancel_action_mp(0, 77_738_308), &mut out);
        assert_eq!(
            hex::encode(&out),
            "82a474797065a663616e63656ca763616e63656c739182a16100a16fce04a23144"
        );
        let mut out = Vec::new();
        signing::encode_msgpack(
            &cancel_by_cloid_action_mp(0, "0x1234567890abcdef1234567890abcdef"),
            &mut out,
        );
        assert_eq!(
            hex::encode(&out),
            "82a474797065ad63616e63656c4279436c6f6964a763616e63656c739182a5617373657400a5636c6f6964d92230783132333435363738393061626364656631323334353637383930616263646566"
        );
        // The JSON action posted to /exchange must use the same keys.
        assert_eq!(
            cancel_action_json(0, 77_738_308),
            serde_json::json!({"type": "cancel", "cancels": [{"a": 0, "o": 77738308}]})
        );
        assert_eq!(
            cancel_by_cloid_action_json(0, "0x1234567890abcdef1234567890abcdef"),
            serde_json::json!({"type": "cancelByCloid", "cancels": [{"asset": 0, "cloid": "0x1234567890abcdef1234567890abcdef"}]})
        );
    }

    #[test]
    fn update_leverage_action_msgpack_and_json_shape() {
        // Main dex (cross = true, asset 0, leverage 10)
        let mut out = Vec::new();
        signing::encode_msgpack(&update_leverage_action_mp(0, true, 10), &mut out);
        assert_eq!(
            hex::encode(&out),
            "84a474797065ae7570646174654c65766572616765a5617373657400a7697343726f7373c3a86c657665726167650a"
        );
        assert_eq!(
            update_leverage_action_json(0, true, 10),
            serde_json::json!({
                "type": "updateLeverage",
                "asset": 0,
                "isCross": true,
                "leverage": 10,
            })
        );
        // Entropy / HIP-3 builder dex (isCross = false)
        let mut iso = Vec::new();
        signing::encode_msgpack(&update_leverage_action_mp(200_000, false, 5), &mut iso);
        // Verify signing succeeds and JSON carries isCross: false
        let secret = [0x11u8; 32];
        let sig = signing::sign_l1_action(
            &secret,
            &update_leverage_action_mp(200_000, false, 5),
            1_700_000_000_000,
        )
        .expect("sign updateLeverage");
        assert!(sig.r.starts_with("0x"));
        assert!(sig.s.starts_with("0x"));
        assert_eq!(
            update_leverage_action_json(200_000, false, 5),
            serde_json::json!({
                "type": "updateLeverage",
                "asset": 200_000,
                "isCross": false,
                "leverage": 5,
            })
        );
    }

    #[test]
    fn detects_ws_rate_limit_messages_case_insensitively() {
        assert!(is_rate_limit_msg("HTTP 429 error"));
        assert_eq!(rate_limit_code("HTTP 429 error"), Some(429));
        assert!(is_rate_limit_msg("HTTP 418 I'm a teapot"));
        assert_eq!(rate_limit_code("HTTP 418 I'm a teapot"), Some(418));
        assert!(is_rate_limit_msg("Rate Limit Exceeded"));
        assert!(is_rate_limit_msg("Too Many Requests"));
        assert!(!is_rate_limit_msg("Order must have a valid price"));
        assert!(!is_rate_limit_msg("Price 418.50 is invalid"));
        assert!(!is_rate_limit_msg("Order id 184290123 rejected"));
        assert_eq!(rate_limit_code("Price 418.50 is invalid"), None);
    }

    #[tokio::test]
    async fn post_exchange_exempts_risk_reducing_on_read_429_and_write_5xx() {
        use crate::bus::EventBus;
        use crate::market::sync::SyncManager;
        use crate::store::orders::OrderStore;
        use crate::venues::hyperliquid::HyperliquidAdapter;
        use std::sync::Arc;

        let bus = EventBus::new(16);
        let sync = Arc::new(SyncManager::new());
        let adapter = HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new(
                "hyperliquid",
                "acc-hl-cd".to_string(),
                bus,
                sync.live_map(),
                Arc::new(OrderStore::new()),
                sync.reconcile_state(),
            ),
            None,
            "0x1111111111111111111111111111111111111111".to_string(),
            None,
            sync,
        );
        adapter
            .cool_down
            .note_read_http_status(reqwest::StatusCode::TOO_MANY_REQUESTS);
        let mp = update_leverage_action_mp(0, true, 5);
        let open_err = adapter
            .post_exchange(serde_json::json!({}), &mp, 1, false)
            .await
            .unwrap_err();
        assert!(matches!(open_err, VenueError::RateLimited { code: Some(429), .. }));

        let rr_err = adapter
            .post_exchange(serde_json::json!({}), &mp, 2, true)
            .await
            .unwrap_err();
        assert!(
            !matches!(rr_err, VenueError::RateLimited { .. }),
            "risk-reducing write must bypass read-429 cooldown, got {rr_err:?}"
        );

        adapter
            .cool_down
            .note_http_status(reqwest::StatusCode::SERVICE_UNAVAILABLE, true);
        let rr_err_5xx = adapter
            .post_exchange(serde_json::json!({}), &mp, 3, true)
            .await
            .unwrap_err();
        assert!(
            !rr_err_5xx.to_string().contains("冷却"),
            "risk-reducing write must bypass 5xx cooldown, got {rr_err_5xx:?}"
        );

        adapter
            .cool_down
            .note_http_status(reqwest::StatusCode::IM_A_TEAPOT, true);
        let rr_err_418 = adapter
            .post_exchange(serde_json::json!({}), &mp, 4, true)
            .await
            .unwrap_err();
        assert!(matches!(rr_err_418, VenueError::RateLimited { code: Some(418), .. }));
    }
}
