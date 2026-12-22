//! Lighter L2 transaction hashing (Goldilocks Poseidon2) and `tx_info` JSON
//! serialization, matching `elliottech/lighter-go` v1.0.12 byte-for-byte.
//!
//! Reference: `monad-xyz/monte` (`crates/venues/src/lighter/tx.rs`) and
//! `elliottech/lighter-go` v1.0.12 (`types/txtypes/{create_order,cancel_order,update_leverage}.go`).

use std::fmt::Write as _;

use base64::Engine as _;
use poseidon_hash::{hash_to_quintic_extension, Goldilocks};

use super::sign::ELEMENT_BYTES;

pub const TX_TYPE_CREATE_ORDER: u8 = 14;
pub const TX_TYPE_CANCEL_ORDER: u8 = 15;
pub const TX_TYPE_UPDATE_LEVERAGE: u8 = 20;

/// Default transaction expiry: 9 minutes (`540_000` ms) so local Windows clock
/// skew (e.g. +4.5s) never exceeds Lighter's 600s max expiry.
pub const DEFAULT_TX_EXPIRE_MS: i64 = 9 * 60 * 1000;

/// Default 28-day order expiry offset (`lighter-go` `Default28DayOrderExpiry`).
pub const DEFAULT_28_DAY_ORDER_EXPIRY_MS: i64 = 28 * 24 * 3600 * 1000 - 60_000;

/// Default auth token validity window: 7 hours (matches `account_ws.rs` 6h proactive rotation).
pub const DEFAULT_AUTH_TOKEN_TTL_SECS: i64 = 7 * 3600;

/// Signing context: chain ID (304 mainnet / 466324 RH Lighter), account index, and API key index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxContext {
    pub chain_id: u32,
    pub account_index: i64,
    pub api_key_index: u8,
}

/// Lighter L2 transactions signed by DeUn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Tx {
    CreateOrder {
        market_index: i64,
        client_order_index: i64,
        base_amount: i64,
        price: u32,
        is_ask: bool,
        order_type: u8,
        time_in_force: u8,
        reduce_only: bool,
        trigger_price: u32,
        /// Already resolved: Unix ms for GTT/PostOnly/Trigger, 0 for IOC/Market.
        order_expiry: i64,
    },
    CancelOrder {
        market_index: i64,
        /// Client Order Index or Exchange Order Index.
        index: i64,
    },
    UpdateLeverage {
        market_index: i64,
        /// `round(10_000 / leverage)`, in `1..=10_000`.
        initial_margin_fraction: u16,
        /// `0` = cross, `1` = isolated.
        margin_mode: u8,
    },
}

/// Expand sentinel `-1` (`ORDER_EXPIRY_GTT` / `DEFAULT_28_DAY_ORDER_EXPIRY`) to
/// `now_ms + 28d - 60s`. `0` (IOC / Market) stays `0`; explicit positive timestamps
/// pass through unchanged; other negative values are rejected.
pub fn resolve_order_expiry(order_expiry: i64, now_ms: i64) -> Result<i64, String> {
    if order_expiry == -1 {
        now_ms
            .checked_add(DEFAULT_28_DAY_ORDER_EXPIRY_MS)
            .ok_or_else(|| "计算订单过期时间溢出".to_string())
    } else if order_expiry < 0 {
        Err(format!("订单过期时间无效：{order_expiry}"))
    } else {
        Ok(order_expiry)
    }
}

impl Tx {
    pub fn tx_type(&self) -> u8 {
        match self {
            Self::CreateOrder { .. } => TX_TYPE_CREATE_ORDER,
            Self::CancelOrder { .. } => TX_TYPE_CANCEL_ORDER,
            Self::UpdateLeverage { .. } => TX_TYPE_UPDATE_LEVERAGE,
        }
    }

    /// Poseidon2 hash over the Goldilocks field elements matching `lighter-go` v1.0.12.
    pub fn message_hash(
        &self,
        context: &TxContext,
        nonce: i64,
        expired_at_ms: i64,
    ) -> [u8; ELEMENT_BYTES] {
        let mut elements = [Goldilocks::zero(); 16];
        elements[0] = Goldilocks::from_noncanonical_u64(u64::from(context.chain_id));
        elements[1] = Goldilocks::from_noncanonical_u64(u64::from(self.tx_type()));
        elements[2] = Goldilocks::from_noncanonical_u64(nonce as u64);
        elements[3] = Goldilocks::from_noncanonical_u64(expired_at_ms as u64);
        elements[4] = Goldilocks::from_noncanonical_u64(context.account_index as u64);
        elements[5] = Goldilocks::from_noncanonical_u64(u64::from(context.api_key_index));
        let len = match *self {
            Self::CreateOrder {
                market_index,
                client_order_index,
                base_amount,
                price,
                is_ask,
                order_type,
                time_in_force,
                reduce_only,
                trigger_price,
                order_expiry,
            } => {
                elements[6] = Goldilocks::from_noncanonical_u64(market_index as u64);
                elements[7] = Goldilocks::from_noncanonical_u64(client_order_index as u64);
                elements[8] = Goldilocks::from_noncanonical_u64(base_amount as u64);
                elements[9] = Goldilocks::from_noncanonical_u64(u64::from(price));
                elements[10] = Goldilocks::from_noncanonical_u64(u64::from(is_ask));
                elements[11] = Goldilocks::from_noncanonical_u64(u64::from(order_type));
                elements[12] = Goldilocks::from_noncanonical_u64(u64::from(time_in_force));
                elements[13] = Goldilocks::from_noncanonical_u64(u64::from(reduce_only));
                elements[14] = Goldilocks::from_noncanonical_u64(u64::from(trigger_price));
                elements[15] = Goldilocks::from_noncanonical_u64(order_expiry as u64);
                16
            }
            Self::CancelOrder {
                market_index,
                index,
            } => {
                elements[6] = Goldilocks::from_noncanonical_u64(market_index as u64);
                elements[7] = Goldilocks::from_noncanonical_u64(index as u64);
                8
            }
            Self::UpdateLeverage {
                market_index,
                initial_margin_fraction,
                margin_mode,
            } => {
                elements[6] = Goldilocks::from_noncanonical_u64(market_index as u64);
                elements[7] = Goldilocks::from_noncanonical_u64(u64::from(initial_margin_fraction));
                elements[8] = Goldilocks::from_noncanonical_u64(u64::from(margin_mode));
                9
            }
        };
        hash_to_quintic_extension(&elements[..len]).to_bytes_le()
    }

    /// Serialize `tx_info` JSON matching `lighter-go` v1.0.12 field names and order.
    pub fn tx_info(
        &self,
        context: &TxContext,
        nonce: i64,
        expired_at_ms: i64,
        signature: &[u8],
    ) -> String {
        let mut out = String::with_capacity(384);
        let _ = write!(
            out,
            "{{\"AccountIndex\":{},\"ApiKeyIndex\":{}",
            context.account_index, context.api_key_index
        );
        match *self {
            Self::CreateOrder {
                market_index,
                client_order_index,
                base_amount,
                price,
                is_ask,
                order_type,
                time_in_force,
                reduce_only,
                trigger_price,
                order_expiry,
            } => {
                let _ = write!(
                    out,
                    ",\"MarketIndex\":{market_index},\"ClientOrderIndex\":{client_order_index},\
                     \"BaseAmount\":{base_amount},\"Price\":{price},\"IsAsk\":{},\"Type\":{order_type},\
                     \"TimeInForce\":{time_in_force},\"ReduceOnly\":{},\"TriggerPrice\":{trigger_price},\
                     \"OrderExpiry\":{order_expiry}",
                    u8::from(is_ask),
                    u8::from(reduce_only),
                );
            }
            Self::CancelOrder {
                market_index,
                index,
            } => {
                let _ = write!(out, ",\"MarketIndex\":{market_index},\"Index\":{index}");
            }
            Self::UpdateLeverage {
                market_index,
                initial_margin_fraction,
                margin_mode,
            } => {
                let _ = write!(
                    out,
                    ",\"MarketIndex\":{market_index},\"InitialMarginFraction\":{initial_margin_fraction},\
                     \"MarginMode\":{margin_mode}"
                );
            }
        }
        let _ = write!(out, ",\"ExpiredAt\":{expired_at_ms},\"Nonce\":{nonce},\"Sig\":\"");
        base64::engine::general_purpose::STANDARD.encode_string(signature, &mut out);
        out.push_str("\",\"L2TxAttributes\":null}");
        out
    }
}

/// Poseidon2 hash of `"{deadline}:{account_index}:{api_key_index}"` split into
/// 8-byte little-endian Goldilocks chunks (zero-padded on the last chunk),
/// matching `lighter-go` `ConstructAuthToken`.
pub fn auth_message_hash(message: &str) -> [u8; ELEMENT_BYTES] {
    let elements: Vec<Goldilocks> = message
        .as_bytes()
        .chunks(8)
        .map(|chunk| {
            let mut bytes = [0u8; 8];
            bytes[..chunk.len()].copy_from_slice(chunk);
            Goldilocks::from_canonical_u64(u64::from_le_bytes(bytes))
        })
        .collect();
    hash_to_quintic_extension(&elements).to_bytes_le()
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde_json::Value;

    use super::*;

    #[test]
    fn default_tx_expire_ms_leaves_clock_skew_margin() {
        assert_eq!(DEFAULT_TX_EXPIRE_MS, 540_000);
        const { assert!(DEFAULT_TX_EXPIRE_MS + 10_000 < 600_000) };
    }

    fn boundary_u32() -> impl Strategy<Value = u32> {
        prop_oneof![
            Just(0u32),
            Just(1u32),
            Just(u32::MAX - 1),
            Just(u32::MAX),
            any::<u32>(),
        ]
    }

    fn boundary_nonneg_i64() -> impl Strategy<Value = i64> {
        prop_oneof![
            Just(0i64),
            Just(1i64),
            Just(i64::MAX - 1),
            Just(i64::MAX),
            0i64..=i64::MAX,
        ]
    }

    fn tx_context_strategy() -> impl Strategy<Value = TxContext> {
        (
            prop_oneof![Just(304u32), Just(466_324u32), any::<u32>()],
            boundary_nonneg_i64(),
            any::<u8>(),
        )
            .prop_map(|(chain_id, account_index, api_key_index)| TxContext {
                chain_id,
                account_index,
                api_key_index,
            })
    }

    proptest! {
        #[test]
        fn prop_create_order_encoding_deterministic_and_roundtrips_json(
            ctx in tx_context_strategy(),
            market_index in 0i64..=10_000,
            client_order_index in boundary_nonneg_i64(),
            base_amount in boundary_nonneg_i64(),
            price in boundary_u32(),
            is_ask in any::<bool>(),
            order_type in any::<u8>(),
            time_in_force in any::<u8>(),
            reduce_only in any::<bool>(),
            trigger_price in boundary_u32(),
            order_expiry in boundary_nonneg_i64(),
            nonce in boundary_nonneg_i64(),
            expired_at_ms in boundary_nonneg_i64(),
            sig in proptest::collection::vec(any::<u8>(), 0..=80),
        ) {
            let tx = Tx::CreateOrder {
                market_index,
                client_order_index,
                base_amount,
                price,
                is_ask,
                order_type,
                time_in_force,
                reduce_only,
                trigger_price,
                order_expiry,
            };
            prop_assert_eq!(tx.tx_type(), TX_TYPE_CREATE_ORDER);

            let h1 = tx.message_hash(&ctx, nonce, expired_at_ms);
            let h2 = tx.message_hash(&ctx, nonce, expired_at_ms);
            prop_assert_eq!(h1, h2);
            prop_assert_eq!(h1.len(), ELEMENT_BYTES);

            // Sensitivity to nonce and price mutations.
            let alt_nonce = nonce.wrapping_add(1) & i64::MAX;
            if alt_nonce != nonce {
                prop_assert_ne!(h1, tx.message_hash(&ctx, alt_nonce, expired_at_ms));
            }
            let alt_tx = Tx::CreateOrder {
                market_index,
                client_order_index,
                base_amount,
                price: price.wrapping_add(1),
                is_ask,
                order_type,
                time_in_force,
                reduce_only,
                trigger_price,
                order_expiry,
            };
            prop_assert_ne!(h1, alt_tx.message_hash(&ctx, nonce, expired_at_ms));

            // Deterministic tx_info JSON with exact fields and lossless base64 signature.
            let info1 = tx.tx_info(&ctx, nonce, expired_at_ms, &sig);
            let info2 = tx.tx_info(&ctx, nonce, expired_at_ms, &sig);
            prop_assert_eq!(&info1, &info2);

            let parsed: Value = serde_json::from_str(&info1).expect("valid tx_info JSON");
            prop_assert_eq!(parsed["AccountIndex"].as_i64(), Some(ctx.account_index));
            prop_assert_eq!(parsed["ApiKeyIndex"].as_u64(), Some(u64::from(ctx.api_key_index)));
            prop_assert_eq!(parsed["MarketIndex"].as_i64(), Some(market_index));
            prop_assert_eq!(parsed["ClientOrderIndex"].as_i64(), Some(client_order_index));
            prop_assert_eq!(parsed["BaseAmount"].as_i64(), Some(base_amount));
            prop_assert_eq!(parsed["Price"].as_u64(), Some(u64::from(price)));
            prop_assert_eq!(parsed["IsAsk"].as_u64(), Some(u64::from(is_ask)));
            prop_assert_eq!(parsed["Type"].as_u64(), Some(u64::from(order_type)));
            prop_assert_eq!(parsed["TimeInForce"].as_u64(), Some(u64::from(time_in_force)));
            prop_assert_eq!(parsed["ReduceOnly"].as_u64(), Some(u64::from(reduce_only)));
            prop_assert_eq!(parsed["TriggerPrice"].as_u64(), Some(u64::from(trigger_price)));
            prop_assert_eq!(parsed["OrderExpiry"].as_i64(), Some(order_expiry));
            prop_assert_eq!(parsed["ExpiredAt"].as_i64(), Some(expired_at_ms));
            prop_assert_eq!(parsed["Nonce"].as_i64(), Some(nonce));
            prop_assert!(parsed["L2TxAttributes"].is_null());

            let decoded_sig = base64::engine::general_purpose::STANDARD
                .decode(parsed["Sig"].as_str().expect("Sig string"))
                .expect("valid base64 Sig");
            prop_assert_eq!(decoded_sig, sig);
        }

        #[test]
        fn prop_cancel_and_leverage_encoding_deterministic_and_distinct(
            ctx in tx_context_strategy(),
            market_index in 0i64..=10_000,
            index in boundary_nonneg_i64(),
            initial_margin_fraction in 1u16..=10_000,
            margin_mode in 0u8..=1,
            nonce in boundary_nonneg_i64(),
            expired_at_ms in boundary_nonneg_i64(),
            sig in proptest::collection::vec(any::<u8>(), 0..=80),
        ) {
            let cancel = Tx::CancelOrder { market_index, index };
            let leverage = Tx::UpdateLeverage {
                market_index,
                initial_margin_fraction,
                margin_mode,
            };
            prop_assert_eq!(cancel.tx_type(), TX_TYPE_CANCEL_ORDER);
            prop_assert_eq!(leverage.tx_type(), TX_TYPE_UPDATE_LEVERAGE);

            let hc = cancel.message_hash(&ctx, nonce, expired_at_ms);
            let hl = leverage.message_hash(&ctx, nonce, expired_at_ms);
            prop_assert_eq!(hc, cancel.message_hash(&ctx, nonce, expired_at_ms));
            prop_assert_eq!(hl, leverage.message_hash(&ctx, nonce, expired_at_ms));
            prop_assert_ne!(hc, hl);

            let pc: Value = serde_json::from_str(&cancel.tx_info(&ctx, nonce, expired_at_ms, &sig))
                .expect("valid cancel JSON");
            prop_assert_eq!(pc["MarketIndex"].as_i64(), Some(market_index));
            prop_assert_eq!(pc["Index"].as_i64(), Some(index));
            prop_assert!(pc["L2TxAttributes"].is_null());

            let pl: Value = serde_json::from_str(&leverage.tx_info(&ctx, nonce, expired_at_ms, &sig))
                .expect("valid leverage JSON");
            prop_assert_eq!(pl["MarketIndex"].as_i64(), Some(market_index));
            prop_assert_eq!(
                pl["InitialMarginFraction"].as_u64(),
                Some(u64::from(initial_margin_fraction))
            );
            prop_assert_eq!(pl["MarginMode"].as_u64(), Some(u64::from(margin_mode)));
            prop_assert!(pl["L2TxAttributes"].is_null());
        }

        #[test]
        fn prop_resolve_order_expiry_handles_boundaries_and_rejects_invalid_or_overflow(
            now_valid in i64::MIN..=(i64::MAX - DEFAULT_28_DAY_ORDER_EXPIRY_MS),
            now_overflow in (i64::MAX - DEFAULT_28_DAY_ORDER_EXPIRY_MS + 1)..=i64::MAX,
            explicit_nonneg in boundary_nonneg_i64(),
            invalid_neg in prop_oneof![Just(i64::MIN), Just(-2i64), i64::MIN..=-2i64],
        ) {
            // Sentinel -1 expands cleanly within bounds and rejects on i64 overflow.
            prop_assert_eq!(
                resolve_order_expiry(-1, now_valid),
                Ok(now_valid + DEFAULT_28_DAY_ORDER_EXPIRY_MS)
            );
            prop_assert!(resolve_order_expiry(-1, now_overflow).is_err());

            // Non-negative values (including 0 and i64::MAX) pass through verbatim.
            prop_assert_eq!(resolve_order_expiry(0, now_valid), Ok(0));
            prop_assert_eq!(resolve_order_expiry(explicit_nonneg, now_valid), Ok(explicit_nonneg));

            // Any negative value other than -1 is rejected.
            prop_assert!(resolve_order_expiry(invalid_neg, now_valid).is_err());
        }

        #[test]
        fn prop_auth_message_hash_deterministic_across_chunk_boundaries(
            deadline in boundary_nonneg_i64(),
            account_index in boundary_nonneg_i64(),
            api_key_index in any::<u8>(),
        ) {
            let msg = format!("{deadline}:{account_index}:{api_key_index}");
            let h1 = auth_message_hash(&msg);
            let h2 = auth_message_hash(&msg);
            prop_assert_eq!(h1, h2);
            prop_assert_eq!(h1.len(), ELEMENT_BYTES);

            let alt = format!("{deadline}:{account_index}:{}", api_key_index.wrapping_add(1));
            prop_assert_ne!(h1, auth_message_hash(&alt));
        }
    }
}
