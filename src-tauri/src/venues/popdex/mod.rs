//! PopDEX perpetuals adapter (Morph Tachyon chainId=2184, EVM Agent Key EIP-155 legacy tx).
//!
//! Official endpoints:
//! - REST base: `https://api.popdex.xyz`
//! - Web3 RPC: `https://api.popdex.xyz/api/v1/web3/rpc`
//! - WebSocket (public + private account channels): `wss://ws.popdex.xyz/v1/ws/public`
//! - Order precompile: `0x0000000000000000000000000000000000001000`
//! - UserConfig precompile: `0x0000000000000000000000000000000000001009`

pub mod account_ws;
pub mod catalog;
pub mod order;
pub mod rest;
pub mod sign;
pub mod stream;

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use async_trait::async_trait;

use crate::core::market::MarketInfo;
use crate::core::types::LivePosition;
use crate::core::util::now_ms;
use crate::venues::common::VenueBase;
use crate::venues::{
    CredentialField, CredentialKind, ExchangeAdapter, Venue, VenueCapabilities, VenueCtx,
};

use self::catalog::PopdexMarketSpec;
use self::sign::{parse_evm_address, PopdexSigner};

pub const POPDEX_REST_URL: &str = "https://api.popdex.xyz";
pub const POPDEX_RPC_URL: &str = "https://api.popdex.xyz/api/v1/web3/rpc";
pub const POPDEX_WS_URL: &str = "wss://ws.popdex.xyz/v1/ws/public";

/// Last REST/WS account snapshot, published as `AccountLive`.
#[derive(Clone, Default)]
pub(crate) struct Snapshot {
    pub(crate) equity_usd: f64,
    pub(crate) available_usd: Option<f64>,
    pub(crate) pnl_usd: f64,
    pub(crate) positions: Vec<LivePosition>,
}

pub struct PopdexAdapter {
    pub(crate) base: VenueBase,
    /// Lowercase `0x`-prefixed 40-hex EVM address of the main funding account.
    pub(crate) wallet_hex: String,
    pub(crate) wallet_bytes: [u8; 20],
    /// Authorized secp256k1 Agent Key signer.
    pub(crate) signer: Arc<PopdexSigner>,
    pub(crate) snapshot: Mutex<Snapshot>,
    /// Shared sync manager for unified open-order/fill reconciliation.
    pub(crate) sync: Option<Arc<crate::market::sync::SyncManager>>,
    /// Cached market specs keyed by symbol (e.g. `BTCUSDT`).
    pub(crate) markets: Arc<Mutex<HashMap<String, PopdexMarketSpec>>>,
    /// Cached market specs keyed by numeric symbolId.
    pub(crate) markets_by_id: Arc<Mutex<HashMap<u16, PopdexMarketSpec>>>,
    /// Timestamp when markets cache was last refreshed.
    pub(crate) markets_fetched_at: Mutex<Option<Instant>>,
    /// Cached account position mode (`true` = Hedge, `false` = Oneway).
    pub(crate) is_hedge_mode: AtomicBool,
    /// Timestamp when account position mode settings were last fetched.
    pub(crate) settings_loaded_at: Mutex<Option<Instant>>,
    /// Monotonic millisecond timestamp nonce for Agent Key transactions.
    pub(crate) tx_nonce: AtomicU64,
    /// Serializes nonce allocation + signing + RPC submission.
    pub(crate) write_lock: tokio::sync::Mutex<()>,
    /// Short-TTL cache of open + recent history orders for `query_order_by_oid_rest`.
    pub(crate) oid_scan_cache: Mutex<Option<(Instant, Vec<crate::core::types::OrderInfo>)>>,
    /// Short-TTL cache of active `/plan-orders?category=Futures` to avoid N× full-list scans.
    pub(crate) plan_orders_cache: Mutex<Option<(Instant, Vec<crate::core::types::Order>)>>,
}

impl Deref for PopdexAdapter {
    type Target = VenueBase;

    fn deref(&self) -> &Self::Target {
        &self.base
    }
}

impl PopdexAdapter {
    pub(crate) fn new(
        base: VenueBase,
        wallet_hex: String,
        wallet_bytes: [u8; 20],
        signer: Arc<PopdexSigner>,
    ) -> Self {
        let initial_nonce = now_ms().max(1) as u64;
        Self {
            base,
            wallet_hex: wallet_hex.to_ascii_lowercase(),
            wallet_bytes,
            signer,
            snapshot: Mutex::new(Snapshot::default()),
            sync: None,
            markets: Arc::new(Mutex::new(HashMap::new())),
            markets_by_id: Arc::new(Mutex::new(HashMap::new())),
            markets_fetched_at: Mutex::new(None),
            is_hedge_mode: AtomicBool::new(false),
            settings_loaded_at: Mutex::new(None),
            tx_nonce: AtomicU64::new(initial_nonce),
            write_lock: tokio::sync::Mutex::new(()),
            oid_scan_cache: Mutex::new(None),
            plan_orders_cache: Mutex::new(None),
        }
    }

    pub fn with_sync(mut self, sync: Arc<crate::market::sync::SyncManager>) -> Self {
        self.sync = Some(sync);
        self
    }

    /// PopDEX Agent Key nonces are strictly increasing millisecond timestamps.
    pub(crate) fn next_tx_nonce(&self) -> u64 {
        let floor = now_ms().max(1) as u64;
        self.tx_nonce
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
                Some(cur.max(floor).saturating_add(1))
            })
            .map(|prev| prev.max(floor).saturating_add(1))
            .unwrap_or_else(|prev| prev.max(floor).saturating_add(1))
    }
}

pub struct PopdexVenue;

pub static POPDEX: PopdexVenue = PopdexVenue;

const POPDEX_FIELDS: &[CredentialField] = &[
    CredentialField {
        key: "wallet_address",
        label: "主钱包地址",
        secret: false,
        required: true,
        kind: CredentialKind::Text,
        min: None,
        max: None,
        forbidden: &[],
        hint: Some("PopDEX 资金账户的 0x EVM 主钱包地址"),
    },
    CredentialField {
        key: "agent_private_key",
        label: "Agent 私钥",
        secret: true,
        required: true,
        kind: CredentialKind::Text,
        min: None,
        max: None,
        forbidden: &[],
        hint: Some("已通过 approveAgent 授权的 secp256k1 Agent 私钥（仅限交易，不可提现）"),
    },
];

fn mask_evm_address(addr: &str) -> String {
    if addr.len() > 14 {
        format!("{}...{}", &addr[..8], &addr[addr.len() - 6..])
    } else {
        addr.to_string()
    }
}

#[async_trait]
impl Venue for PopdexVenue {
    fn id(&self) -> &'static str {
        "popdex"
    }

    fn display_name(&self) -> &'static str {
        "PopDEX"
    }

    fn note(&self) -> Option<&'static str> {
        Some("基于 Morph Tachyon 链上预编译合约（0 Gas），需使用已授权的 Agent Key 私钥")
    }

    fn generate_cloid(&self) -> String {
        sign::generate_popdex_cloid()
    }

    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            trading: true,
            trigger_orders: true,
            trigger_limit_orders: true,
            account_ws: true,
            set_leverage: true,
            ws_trading: false,
            isolated_margin_only: false,
            post_only_orders: true,
            fast_cancel: false,
            native_modify: false,
            order_ttl: false,
            atomic_tpsl_pair: false,
            native_liquidation_price: true,
            server_time_endpoint: false,
            market_trigger_slippage_bps: 0,
            max_position_tpsl_groups: 0,
        }
    }

    fn order_rate_limit_per_min(&self) -> usize {
        60
    }
    fn transport_profile(&self) -> crate::venues::common::WsTransportProfile {
        crate::venues::common::WsTransportProfile {
            ping_interval: std::time::Duration::from_secs(18),
            degraded_poll_interval: std::time::Duration::from_secs(2),
            degraded_poll_label: "2s",
            ..crate::venues::common::WsTransportProfile::STANDARD
        }
    }

    fn mux_endpoint(&self) -> Option<(crate::core::stream_kind::StreamKind, &'static str)> {
        Some((crate::core::stream_kind::StreamKind::Popdex, POPDEX_WS_URL))
    }

    fn credentials(&self) -> &'static [CredentialField] {
        POPDEX_FIELDS
    }

    fn validate_credentials(
        &self,
        creds: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<String, String> {
        let wallet_raw = creds
            .get("wallet_address")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("");
        if wallet_raw.is_empty() {
            return Err("缺少主钱包地址（wallet_address）".to_string());
        }
        let (_, wallet_hex) = parse_evm_address(wallet_raw)?;

        let key_raw = creds
            .get("agent_private_key")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("");
        if key_raw.is_empty() {
            return Err("缺少 Agent 私钥（agent_private_key）".to_string());
        }
        let _signer = PopdexSigner::from_secret_hex(key_raw)?;

        Ok(mask_evm_address(&wallet_hex))
    }

    fn build(
        &self,
        creds: &serde_json::Value,
        ctx: &VenueCtx,
    ) -> Result<Arc<dyn ExchangeAdapter>, String> {
        let map = creds
            .as_object()
            .ok_or_else(|| "PopDEX 凭证必须是 JSON 对象".to_string())?;
        let wallet_raw = map
            .get("wallet_address")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "缺少主钱包地址（wallet_address）".to_string())?;
        let (wallet_bytes, wallet_hex) = parse_evm_address(wallet_raw)?;

        let key_raw = map
            .get("agent_private_key")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "缺少 Agent 私钥（agent_private_key）".to_string())?;
        let signer = Arc::new(PopdexSigner::from_secret_hex(key_raw)?);

        let base = VenueBase::from_venue(self, ctx);
        let adapter =
            PopdexAdapter::new(base, wallet_hex, wallet_bytes, signer).with_sync(ctx.sync.clone());
        Ok(Arc::new(adapter))
    }

    async fn catalog(&self, http: &reqwest::Client) -> Result<Vec<MarketInfo>, String> {
        catalog::fetch_popdex_markets(http).await
    }

    async fn fetch_quotes(
        &self,
        http: &reqwest::Client,
    ) -> Result<Vec<crate::core::market::QuoteUpdate>, String> {
        catalog::fetch_popdex_quotes(http).await
    }

    async fn fetch_server_time_ms(&self, http: &reqwest::Client) -> Result<i64, String> {
        crate::venues::common::fetch_http_date_ms(
            http,
            &format!("{POPDEX_REST_URL}/api/v1/config/symbols?category=Futures"),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obj(v: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
        v.as_object().expect("object").clone()
    }

    #[test]
    fn validate_credentials_checks_evm_wallet_and_agent_key() {
        let ok = obj(serde_json::json!({
            "wallet_address": "0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266",
            "agent_private_key": "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
        }));
        let masked = POPDEX.validate_credentials(&ok).expect("valid creds");
        assert!(masked.starts_with("0xf39fd6"));
        assert!(masked.contains("..."));

        let bad_wallet = obj(serde_json::json!({
            "wallet_address": "0x1234",
            "agent_private_key": "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
        }));
        assert!(POPDEX.validate_credentials(&bad_wallet).is_err());

        let missing_key = obj(serde_json::json!({
            "wallet_address": "0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266"
        }));
        assert!(POPDEX.validate_credentials(&missing_key).is_err());
    }
}
