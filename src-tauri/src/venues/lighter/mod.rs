//! Lighter / RH Lighter venue: one implementation,
//! two registry entries — mainnet (chain 304, USDC) and Robinhood
//! Chain (chain 466324, USDG) differ only by the `LighterNetwork`
//! parameter, never by a branch on the exchange id.
//!
//! - Market data: none. The adapter opens no WS connection at all —
//!   public market data comes from the on-demand catalog.
//! - Account (read-only): `GET /api/v1/account?by=index&value={index}` —
//!   real collateral, available balance and positions. Unrealised PnL
//!   is summed from the positions: the account object carries no
//!   `unrealized_pnl` field (verified live 2026-11-27 against mainnet
//!   accounts 0-13), so the old account-level read was a constant 0.
//!   When a position lacks the field the sum cannot be trusted and
//!   PnL is `None` (the frontend shows —).
//! - Orders (Lighter trading integration): pure Rust ECgFp5 Schnorr +
//!   Goldilocks Poseidon2 signing + REST `sendTx` submit, order reads
//!   (`accountActiveOrders` / `accountOrders` /
//!   `accountInactiveOrders`, auth-token required) and fills
//!   (`/api/v1/trades`). `capabilities().trading` is true (enabled by
//!   user order 2026-11-28); no real-machine minimal order has
//!   passed yet.

pub mod account_ws;
pub mod catalog;
pub mod order;
pub mod rest;
pub mod sign;
pub mod stream;
pub mod tx;

use std::collections::{HashMap, VecDeque};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use self::order::MarketPrecision;
use self::sign::LighterSigner;
use crate::core::market::MarketInfo;
use crate::core::types::LivePosition;
use crate::venues::common::VenueBase;
use crate::venues::ExchangeAdapter;
use crate::venues::{
    CredentialField, CredentialKind, Venue, VenueCapabilities, VenueCtx,
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum LighterNetwork {
    Mainnet,
    Robinhood,
}

impl LighterNetwork {
    pub fn rest_base(&self) -> &'static str {
        match self {
            LighterNetwork::Mainnet => "https://mainnet.zklighter.elliot.ai",
            LighterNetwork::Robinhood => "https://api.rh.lighter.xyz",
        }
    }

    pub fn ws_url(&self) -> &'static str {
        match self {
            LighterNetwork::Mainnet => "wss://mainnet.zklighter.elliot.ai/stream",
            LighterNetwork::Robinhood => "wss://api.rh.lighter.xyz/stream",
        }
    }

    /// Signing chain id (recorded for completeness; the read-only phase
    /// never signs anything).
    pub fn chain_id(&self) -> u64 {
        match self {
            LighterNetwork::Mainnet => 304,
            LighterNetwork::Robinhood => 466324,
        }
    }

    pub fn currency(&self) -> &'static str {
        match self {
            LighterNetwork::Mainnet => "USDC",
            LighterNetwork::Robinhood => "USDG",
        }
    }

    /// Explicit ECDSA address derivation domain prefix (isolated by network enum,
    /// never inferred from `chain_id`, because both testnets share `chain_id = 300`).
    pub fn ecdsa_domain_prefix(&self) -> &'static [u8] {
        match self {
            LighterNetwork::Mainnet => b"LIGHTER_L2_ECDSA_V1",
            LighterNetwork::Robinhood => b"LIGHTER_RH_ECDSA_V1",
        }
    }
}

pub(crate) const CLIENT_INDEX_MAP_CAP: usize = 512;

/// Bounded FIFO map of Lighter 48-bit `client_order_index -> DeUn cloid`
/// so oldest entries evict deterministically once the cap (512) is reached.
#[derive(Default)]
pub(crate) struct ClientIndexMap {
    map: HashMap<i64, String>,
    order: VecDeque<i64>,
}

impl ClientIndexMap {
    pub(crate) fn insert(&mut self, key: i64, value: String) {
        if let Some(existing) = self.map.get_mut(&key) {
            *existing = value;
            return;
        }
        while self.map.len() >= CLIENT_INDEX_MAP_CAP {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.map.remove(&oldest);
        }
        self.map.insert(key, value);
        self.order.push_back(key);
    }

    pub(crate) fn get(&self, key: &i64) -> Option<&String> {
        self.map.get(key)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }
}

/// Last REST snapshot, published as `AccountLive`.
#[derive(Clone, Default)]
struct Snapshot {
    equity: f64,
    available: f64,
    /// Unrealised PnL summed from the kept positions; `None` when
    /// a kept position lacks the field (never a fake 0).
    pnl: Option<f64>,
    positions: Vec<LivePosition>,
}

pub struct LighterAdapter {
    pub(crate) base: VenueBase,
    network: LighterNetwork,
    account_index: u64,
    /// The API key index, for the nonce URL and the signer.
    api_key_index: i32,
    /// Pure Rust ECgFp5 Schnorr + Goldilocks Poseidon2 signer.
    signer: Arc<LighterSigner>,
    /// market_id -> symbol fallback cache (used only if global catalog has not loaded yet).
    symbols: Mutex<HashMap<u64, String>>,
    /// Global market catalog (primary `market_id -> symbol` lookup to avoid redundant `/orderBooks`).
    catalog: Option<Arc<crate::market::catalog::MarketCatalog>>,
    /// Shared sync manager for unified open-order/unresolved fill reconciliation.
    sync: Option<Arc<crate::market::sync::SyncManager>>,
    snapshot: Mutex<Snapshot>,
    /// Per-symbol order precision, from /api/v1/orderBookDetails
    /// (session cache; decimals are static; prewarmed asynchronously on connect).
    pub(crate) precision: Arc<Mutex<HashMap<String, Arc<MarketPrecision>>>>,
    /// Bounded cache of `cloid -> tx_hash` returned by `sendTx` so
    /// `/api/v1/tx` can confirm sequencer execution or rejection.
    pub(crate) tx_hashes: Mutex<std::collections::VecDeque<(String, String)>>,
    /// Bounded map of Lighter 48-bit `client_order_index -> DeUn cloid` (capped at 512)
    /// so private WS `account_all_orders` frames correlate back to tracked orders at 0ms.
    pub(crate) client_index_to_cloid: Mutex<ClientIndexMap>,
    /// Outbound WS RPC hub for `jsonapi/sendtx`.
    pub(crate) ws_rpc: crate::venues::common::WsRpcHub,
    /// Monotonic RPC request id counter.
    pub(crate) ws_rpc_seq: std::sync::atomic::AtomicU64,
    /// Read-only account/position connectivity (independent of trading key validity).
    pub(crate) readonly_connected: Arc<AtomicBool>,
    /// Fail-closed trading readiness: true only after `/api/v1/apikeys` confirms
    /// an active, non-revoked key matching the local signer.
    pub(crate) trading_ready: Arc<AtomicBool>,
    /// Human-readable reason when `trading_ready` is false.
    pub(crate) trading_block_reason: Arc<Mutex<Option<String>>>,
}

impl Deref for LighterAdapter {
    type Target = VenueBase;

    fn deref(&self) -> &Self::Target {
        &self.base
    }
}

impl LighterAdapter {
    pub fn new(
        base: VenueBase,
        network: LighterNetwork,
        account_index: u64,
        api_key_index: i32,
        signer: Arc<LighterSigner>,
    ) -> Self {
        Self {
            base,
            network,
            account_index,
            api_key_index,
            signer,
            symbols: Mutex::new(HashMap::new()),
            catalog: None,
            sync: None,
            snapshot: Mutex::new(Snapshot::default()),
            precision: Arc::new(Mutex::new(HashMap::new())),
            tx_hashes: Mutex::new(std::collections::VecDeque::new()),
            client_index_to_cloid: Mutex::new(ClientIndexMap::default()),
            ws_rpc: crate::venues::common::WsRpcHub::new(),
            ws_rpc_seq: std::sync::atomic::AtomicU64::new(1),
            readonly_connected: Arc::new(AtomicBool::new(false)),
            trading_ready: Arc::new(AtomicBool::new(false)),
            trading_block_reason: Arc::new(Mutex::new(Some(
                "Lighter API Key 尚未完成启动校验，已阻断下单".to_string(),
            ))),
        }
    }

    pub fn is_readonly_connected(&self) -> bool {
        self.readonly_connected.load(Ordering::SeqCst)
    }

    pub fn is_trading_ready(&self) -> bool {
        self.trading_ready.load(Ordering::SeqCst)
    }

    pub fn trading_block_reason(&self) -> Option<String> {
        self.trading_block_reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(crate) fn set_trading_ready(&self, ready: bool, reason: Option<String>) {
        self.trading_ready.store(ready, Ordering::SeqCst);
        *self
            .trading_block_reason
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = if ready { None } else { reason };
    }

    pub(crate) fn ensure_trading_ready(&self) -> crate::core::error::VenueResult<()> {
        if self.trading_ready.load(Ordering::SeqCst) {
            return Ok(());
        }
        let reason = self.trading_block_reason().unwrap_or_else(|| {
            "Lighter API Key 未通过启动校验或已被吊销，已阻断下单".to_string()
        });
        Err(crate::core::error::VenueError::rejected(reason))
    }

    /// Key rotation helper: resets ONLY the local nonce cache for this key slot,
    /// preserving all tracked orders in `OrderStore`.
    pub fn reset_local_nonce_cache(&self) {
        order::reset_nonce_for_key(self.nonce_key());
    }

    pub fn with_catalog(mut self, catalog: Arc<crate::market::catalog::MarketCatalog>) -> Self {
        self.catalog = Some(catalog);
        self
    }

    pub fn with_sync(mut self, sync: Arc<crate::market::sync::SyncManager>) -> Self {
        self.sync = Some(sync);
        self
    }
}

/// One Lighter chain behind one implementation: the two registry
/// entries differ only by the `network` parameter, never by a branch
/// on the exchange id.
pub struct LighterVenue {
    id: &'static str,
    network: LighterNetwork,
}

pub static LIGHTER: LighterVenue = LighterVenue {
    id: "lighter",
    network: LighterNetwork::Mainnet,
};
pub static LIGHTER_ROBINHOOD: LighterVenue = LighterVenue {
    id: "lighter_robinhood",
    network: LighterNetwork::Robinhood,
};

const LIGHTER_FIELDS: &[CredentialField] = &[
    CredentialField {
        key: "account_index",
        label: "Account Index",
        secret: false,
        required: true,
        kind: CredentialKind::Number,
        min: Some(1),
        max: None,
        forbidden: &[],
        hint: None,
    },
    CredentialField {
        key: "api_key_index",
        label: "API Key Index",
        secret: false,
        required: true,
        kind: CredentialKind::Number,
        min: Some(4),
        max: Some(254),
        forbidden: &[],
        hint: Some("允许范围 4–254"),
    },
    CredentialField {
        key: "api_key_private_key",
        label: "API Key 私钥",
        secret: true,
        required: true,
        kind: CredentialKind::Text,
        min: None,
        max: None,
        forbidden: &[],
        hint: None,
    },
];

const RH_FIELDS: &[CredentialField] = &[
    CredentialField {
        key: "account_index",
        label: "Account Index",
        secret: false,
        required: true,
        kind: CredentialKind::Number,
        min: Some(1),
        max: None,
        forbidden: &[],
        hint: None,
    },
    CredentialField {
        key: "api_key_index",
        label: "API Key Index",
        secret: false,
        required: true,
        kind: CredentialKind::Number,
        min: Some(4),
        max: Some(254),
        forbidden: &[157],
        hint: Some("允许范围 4–156 或 158–254，请避开保留位 157"),
    },
    CredentialField {
        key: "api_key_private_key",
        label: "API Key 私钥",
        secret: true,
        required: true,
        kind: CredentialKind::Text,
        min: None,
        max: None,
        forbidden: &[],
        hint: None,
    },
];

impl LighterVenue {
    fn check_index_bounds(&self, account_index: i64, api_key_index: i64) -> Result<(), String> {
        use crate::venues::NumberViolation;
        let fields = self.credentials();
        if let Some(v) = crate::venues::check_number_bounds(account_index, &fields[0]) {
            return Err(match v {
                NumberViolation::BelowMin => "Account Index 须大于等于 1".to_string(),
                _ => "Account Index 无效".to_string(),
            });
        }
        if let Some(v) = crate::venues::check_number_bounds(api_key_index, &fields[1]) {
            return Err(match v {
                NumberViolation::BelowMin | NumberViolation::AboveMax => {
                    if self.network == LighterNetwork::Robinhood {
                        "RH Lighter API Key Index 须为 4–156 或 158–254".to_string()
                    } else {
                        "Lighter API Key Index 须在 4–254 之间".to_string()
                    }
                }
                NumberViolation::Forbidden => {
                    "RH Lighter 的 API Key Index 157 已保留，不可用".to_string()
                }
            });
        }
        Ok(())
    }
}

#[async_trait]
impl Venue for LighterVenue {
    fn default_fees(&self) -> (f64, f64) {
        (0.0, 0.0)
    }
    fn id(&self) -> &'static str {
        self.id
    }

    fn display_name(&self) -> &'static str {
        match self.network {
            LighterNetwork::Mainnet => "Lighter",
            LighterNetwork::Robinhood => "RH Lighter",
        }
    }

    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            trading: true,
            trigger_orders: true,
            trigger_limit_orders: true,
            account_ws: true,
            set_leverage: true,
            ws_trading: true,
            isolated_margin_only: false,
            post_only_orders: true,
            fast_cancel: false,
            native_modify: false,
            order_ttl: false,
            atomic_tpsl_pair: false,
            native_liquidation_price: true,
            server_time_endpoint: false,
            market_trigger_slippage_bps: 500,
            max_position_tpsl_groups: 0,
        }
    }

    fn order_rate_limit_per_min(&self) -> usize {
        30
    }
    fn transport_profile(&self) -> crate::venues::common::WsTransportProfile {
        crate::venues::common::WsTransportProfile {
            degraded_poll_interval: std::time::Duration::from_secs(5),
            degraded_poll_label: "5s",
            ..crate::venues::common::WsTransportProfile::STANDARD
        }
    }

    fn mux_endpoint(&self) -> Option<(crate::core::stream_kind::StreamKind, &'static str)> {
        let url = match self.network {
            LighterNetwork::Mainnet => "wss://mainnet.zklighter.elliot.ai/stream?readonly=true",
            LighterNetwork::Robinhood => "wss://api.rh.lighter.xyz/stream?readonly=true",
        };
        Some((crate::core::stream_kind::StreamKind::Lighter, url))
    }

    fn credentials(&self) -> &'static [CredentialField] {
        match self.network {
            LighterNetwork::Mainnet => LIGHTER_FIELDS,
            LighterNetwork::Robinhood => RH_FIELDS,
        }
    }

    fn validate_credentials(
        &self,
        creds: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<String, String> {
        let account_index =
            crate::accounts::require_index(creds, "account_index", "Account Index")?;
        let api_key_index =
            crate::accounts::require_index(creds, "api_key_index", "API Key Index")?;
        self.check_index_bounds(account_index, api_key_index)?;
        crate::accounts::require_str(creds, "api_key_private_key", "API Key 私钥")?;
        Ok(format!(
            "Account #{account_index} · API key #{api_key_index}"
        ))
    }

    fn build(
        &self,
        creds: &serde_json::Value,
        ctx: &VenueCtx,
    ) -> Result<Arc<dyn ExchangeAdapter>, String> {
        let index = creds
            .get("account_index")
            .and_then(|v| v.as_u64())
            .ok_or_else(|| "保存的凭证缺少 Account Index".to_string())?;
        let account_index_i64 =
            i64::try_from(index).map_err(|_| "Account Index 超出有效范围".to_string())?;
        let api_key_index_i64 = creds
            .get("api_key_index")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| "保存的凭证缺少 API Key Index".to_string())?;
        self.check_index_bounds(account_index_i64, api_key_index_i64)?;
        let api_key_index = api_key_index_i64 as i32;
        let api_key = creds
            .get("api_key_private_key")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "保存的凭证缺少 API Key 私钥".to_string())?;
        // Normalize and validate key here so a bad key fails at build time.
        let api_key = sign::normalize_api_key(api_key)?;
        let signer = Arc::new(LighterSigner::new(
            self.network,
            api_key_index,
            account_index_i64,
            api_key,
        )?);
        // Key rotation / rebuild resets only the local nonce cache for this slot,
        // never clearing `OrderStore`.
        order::reset_nonce_for_key((self.network.chain_id(), index, api_key_index));
        Ok(Arc::new(
            LighterAdapter::new(
                VenueBase::from_venue(self, ctx),
                self.network,
                index,
                api_key_index,
                signer,
            )
            .with_catalog(ctx.catalog.clone())
            .with_sync(ctx.sync.clone()),
        ))
    }

    async fn fetch_server_time_ms(&self, http: &reqwest::Client) -> Result<i64, String> {
        crate::venues::common::fetch_http_date_ms(http, self.network.rest_base()).await
    }

    async fn catalog(&self, http: &reqwest::Client) -> Result<Vec<MarketInfo>, String> {
        catalog::fetch_lighter(http, self.network).await
    }

    async fn fetch_quotes(
        &self,
        http: &reqwest::Client,
    ) -> Result<Vec<crate::core::market::QuoteUpdate>, String> {
        // The batch quote endpoints are the same orderBookDetails +
        // funding-rates responses as the bulk fetch (mark_price IS in
        // orderBookDetails — not last_trade_price). Map the rows.
        let rows = catalog::fetch_lighter(http, self.network).await?;
        Ok(rows.iter().map(|r| r.to_quote_update()).collect())
    }

    async fn enrich(&self, http: &reqwest::Client, row: &mut MarketInfo) -> Result<(), String> {
        let Some(mid) = row.market_id else {
            return Ok(());
        };
        let (bid, ask) = catalog::fetch_lighter_book_orders(http, self.network, mid).await?;
        if bid.is_some() {
            row.bid_px = bid;
        }
        if ask.is_some() {
            row.ask_px = ask;
        }
        // Bulk mid was last-trade price; the true mid from the filled
        // BBO is better.
        if let (Some(b), Some(a)) = (row.bid_px, row.ask_px) {
            row.mid_px = Some((b + a) / 2.0);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venues::Venue;

    fn creds(v: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
        v.as_object().expect("object").clone()
    }

    #[test]
    fn validate_enforces_numeric_bounds() {
        let base = |idx: i64| {
            creds(serde_json::json!({
                "account_index": 1,
                "api_key_index": idx,
                "api_key_private_key": "0xkey"
            }))
        };
        // Mainnet: 4-254.
        assert!(LIGHTER.validate_credentials(&base(3)).is_err());
        assert!(LIGHTER.validate_credentials(&base(255)).is_err());
        assert!(LIGHTER.validate_credentials(&base(4)).is_ok());
        assert!(LIGHTER.validate_credentials(&base(254)).is_ok());
        // Robinhood: 157 is reserved inside the range; 156/158 pass.
        let err = LIGHTER_ROBINHOOD
            .validate_credentials(&base(157))
            .expect_err("157 reserved");
        assert!(err.contains("157"), "{err}");
        assert!(LIGHTER_ROBINHOOD.validate_credentials(&base(156)).is_ok());
        assert!(LIGHTER_ROBINHOOD.validate_credentials(&base(158)).is_ok());
        // Zero and negative account index both fail early.
        let zero = creds(serde_json::json!({
            "account_index": 0,
            "api_key_index": 4,
            "api_key_private_key": "0xkey"
        }));
        assert!(LIGHTER.validate_credentials(&zero).is_err());
        let neg = creds(serde_json::json!({
            "account_index": -1,
            "api_key_index": 4,
            "api_key_private_key": "0xkey"
        }));
        assert!(LIGHTER.validate_credentials(&neg).is_err());
    }

    #[test]
    fn check_index_bounds_enforces_mainnet_and_robinhood_rules() {
        // Account index bounds
        assert!(LIGHTER.check_index_bounds(0, 4).is_err());
        assert!(LIGHTER.check_index_bounds(-1, 4).is_err());
        assert!(LIGHTER.check_index_bounds(1, 4).is_ok());
        // Mainnet api_key_index bounds (4-254)
        assert!(LIGHTER.check_index_bounds(1, 3).is_err());
        assert!(LIGHTER.check_index_bounds(1, 255).is_err());
        assert!(LIGHTER.check_index_bounds(1, 157).is_ok());
        // Robinhood api_key_index forbids 157
        let err = LIGHTER_ROBINHOOD
            .check_index_bounds(1, 157)
            .expect_err("157 reserved on Robinhood");
        assert!(err.contains("157"), "{err}");
        assert!(LIGHTER_ROBINHOOD.check_index_bounds(1, 156).is_ok());
        assert!(LIGHTER_ROBINHOOD.check_index_bounds(1, 158).is_ok());
    }
}
