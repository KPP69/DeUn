//! Hyperliquid / Entropy signing, one-shot `/exchange` writes (WS-RPC primary
//! with REST fallback), and SDK-pinned action builders.

use std::sync::atomic::Ordering;
use std::time::Duration;

use deun_core::{RejectReason, VenueError};
use serde_json::Value;

use super::eip712::{self, Mp};
use super::{HL_EXCHANGE_URL, HyperliquidAdapter, WRITE_TIMEOUT};
use crate::common::WsRpcErr;

impl HyperliquidAdapter {
    pub(crate) fn signing_key(&self) -> Result<([u8; 32], String), VenueError> {
        match (&self.agent_secret, &self.agent_address) {
            (Some(secret), Some(addr)) => Ok((*secret, addr.clone())),
            _ => Err(VenueError::invalid_params(
                "该账户未保存 Agent 钱包私钥，无法下单",
            )),
        }
    }

    /// One-shot `/exchange` write: tries private WS-RPC (`method: "post"`)
    /// first when connected, falling back to REST only if WS was not connected
    /// before send. Never retries an in-flight write.
    pub(crate) async fn post_exchange(
        &self,
        action_json: Value,
        action_mp: &Mp<'_>,
        nonce: u64,
    ) -> Result<Value, VenueError> {
        let (secret, _) = self.signing_key()?;
        let sig =
            eip712::sign_l1_action(&secret, action_mp, nonce).map_err(VenueError::invalid_params)?;
        let body = serde_json::json!({
            "action": action_json,
            "nonce": nonce,
            "signature": {"r": sig.r, "s": sig.s, "v": sig.v},
            "vaultAddress": null,
            "expiresAfter": null,
        });

        if self.ws_rpc.is_connected() {
            let req_id = self.ws_rpc_seq.fetch_add(1, Ordering::Relaxed);
            let frame = serde_json::json!({
                "method": "post",
                "id": req_id,
                "request": {
                    "type": "action",
                    "payload": body,
                },
            })
            .to_string();
            match self
                .ws_rpc
                .call(req_id.to_string(), frame, Duration::from_secs(3))
                .await
            {
                Ok(data) => {
                    let resp = &data["response"];
                    if resp["type"].as_str() == Some("error") {
                        let msg = resp["payload"]
                            .as_str()
                            .unwrap_or("Hyperliquid WS 请求被拒")
                            .to_string();
                        return Err(classify_ws_post_error(msg));
                    }
                    if let Some(payload) = resp.get("payload").filter(|p| !p.is_null()) {
                        return Ok(payload.clone());
                    }
                    return Err(VenueError::UnknownOutcome(
                        "Hyperliquid WS 响应缺少 payload，订单状态未知".to_string(),
                    ));
                }
                Err(WsRpcErr::NotConnected) => {}
                Err(WsRpcErr::Timeout) => {
                    return Err(VenueError::UnknownOutcome(
                        "账户 WS 下单请求 3s 超时，订单状态未知".to_string(),
                    ));
                }
                Err(WsRpcErr::Disconnected(reason)) => {
                    return Err(VenueError::UnknownOutcome(format!(
                        "账户 WS 下单期间断开（{reason}），订单状态未知"
                    )));
                }
            }
        }

        let resp = self
            .http
            .post(HL_EXCHANGE_URL)
            .json(&body)
            .timeout(WRITE_TIMEOUT)
            .send()
            .await
            .map_err(|e| {
                VenueError::UnknownOutcome(format!(
                    "下单请求未收到交易所响应：{}",
                    crate::transport::http_error(&e)
                ))
            })?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            let snippet: String = text.chars().take(200).collect();
            return Err(match status.as_u16() {
                429 => VenueError::RateLimited {
                    code: Some(429),
                    msg: if snippet.is_empty() {
                        "Hyperliquid 请求过于频繁".to_string()
                    } else {
                        snippet
                    },
                },
                400 => {
                    let msg = if snippet.is_empty() {
                        "Hyperliquid 请求参数无效（HTTP 400）".to_string()
                    } else {
                        snippet
                    };
                    let reason = super::order::classify_hl_error(&msg);
                    if reason == RejectReason::RateLimited {
                        VenueError::RateLimited {
                            code: Some(429),
                            msg,
                        }
                    } else {
                        VenueError::rejected_with(Some(400), reason, msg)
                    }
                }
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


pub(crate) fn classify_ws_post_error(msg: String) -> VenueError {
    let reason = super::order::classify_hl_error(&msg);
    if reason == RejectReason::RateLimited {
        VenueError::RateLimited {
            code: Some(429),
            msg,
        }
    } else {
        VenueError::rejected_with(None, reason, msg)
    }
}

pub(crate) fn cancel_action_mp(asset: u32, oid: u64) -> Mp<'static> {
    Mp::Map(vec![
        ("type", Mp::Str("cancel")),
        (
            "cancels",
            Mp::Array(vec![Mp::Map(vec![
                ("a", Mp::UInt(asset as u64)),
                ("o", Mp::UInt(oid)),
            ])]),
        ),
    ])
}

pub(crate) fn cancel_action_json(asset: u32, oid: u64) -> Value {
    serde_json::json!({
        "type": "cancel",
        "cancels": [{"a": asset, "o": oid}],
    })
}

pub(crate) fn cancel_by_cloid_action_mp<'a>(asset: u32, cloid: &'a str) -> Mp<'a> {
    Mp::Map(vec![
        ("type", Mp::Str("cancelByCloid")),
        (
            "cancels",
            Mp::Array(vec![Mp::Map(vec![
                ("asset", Mp::UInt(asset as u64)),
                ("cloid", Mp::Str(cloid)),
            ])]),
        ),
    ])
}

pub(crate) fn cancel_by_cloid_action_json(asset: u32, cloid: &str) -> Value {
    serde_json::json!({
        "type": "cancelByCloid",
        "cancels": [{"asset": asset, "cloid": cloid}],
    })
}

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

    #[test]
    fn cancel_and_leverage_actions_match_official_sdk() {
        let mut out = Vec::new();
        eip712::encode_msgpack(&cancel_action_mp(0, 77_738_308), &mut out);
        assert_eq!(
            hex::encode(&out),
            "82a474797065a663616e63656ca763616e63656c739182a16100a16fce04a23144"
        );
        let mut out2 = Vec::new();
        eip712::encode_msgpack(&update_leverage_action_mp(0, true, 10), &mut out2);
        assert_eq!(
            hex::encode(&out2),
            "84a474797065ae7570646174654c65766572616765a5617373657400a7697343726f7373c3a86c657665726167650a"
        );
    }
}
