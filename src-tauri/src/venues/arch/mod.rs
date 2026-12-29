//! Arch Network perpetuals adapter (secp256k1 / BIP-340 Schnorr signed orders).
//!
//! Official endpoints:
//! - REST base: `https://perps.arch.network`
//! - WebSocket: `wss://perps.arch.network/v2/ws`
//! - Health / server time fallback: `GET /health`
//! - Info & Markets: `GET /v2/info`, `GET /v2/markets`
//! - Account & history: `GET /v2/account`, `GET /v2/fills`,
//!   `GET /v2/orders/history`, `GET /v2/orders/by-nonce`, `GET /v2/funding/payments`
//! - Writes (signed binary payloads): `POST /v2/orders`, `POST /v2/orders/cancel`,
//!   `POST /v2/leverage`, `POST /v2/margin`

pub mod account_ws;
pub mod catalog;
pub mod order;
pub mod rest;
pub mod sign;
pub mod stream;

use std::collections::{HashMap, VecDeque};
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, Ordering};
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

use self::catalog::{ArchInfo, ArchMarketSpec};
use self::sign::ArchSigner;

pub const ARCH_REST_URL: &str = "https://perps.arch.network";
pub const ARCH_WS_URL: &str = "wss://perps.arch.network/v2/ws";

/// Strict upper bound for JS-safe / Arch nonces (< 2^53).
const MAX_SAFE_NONCE: u64 = 1u64 << 53;

/// Maximum entries retained in the `client_order_id -> nonce` FIFO cache.
pub(crate) const CLOID_NONCE_CACHE_CAP: usize = 4_096;

/// Bounded FIFO cache mapping `client_order_id` -> Arch order `nonce`.
#[derive(Default)]
pub(crate) struct CloidNonceCache {
    map: HashMap<String, u64>,
    order: VecDeque<String>,
    cap: usize,
}

impl CloidNonceCache {
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            cap: cap.max(1),
        }
    }

    pub(crate) fn insert(&mut self, cloid: String, nonce: u64) {
        if let Some(existing) = self.map.get_mut(&cloid) {
            *existing = nonce;
            return;
        }
        while self.order.len() >= self.cap {
            if let Some(evicted) = self.order.pop_front() {
                self.map.remove(&evicted);
            }
        }
        self.order.push_back(cloid.clone());
        self.map.insert(cloid, nonce);
    }

    pub(crate) fn get(&self, cloid: &str) -> Option<&u64> {
        self.map.get(cloid)
    }

    #[allow(dead_code)]
    pub(crate) fn remove(&mut self, cloid: &str) -> Option<u64> {
        let removed = self.map.remove(cloid)?;
        if let Some(pos) = self.order.iter().position(|k| k == cloid) {
            self.order.remove(pos);
        }
        Some(removed)
    }
}

/// Last REST account snapshot, published as `AccountLive`.
#[derive(Clone, Default)]
pub(crate) struct Snapshot {
    pub(crate) equity_usd: f64,
    pub(crate) available_usd: Option<f64>,
    pub(crate) pnl_usd: f64,
    pub(crate) realized_pnl_usd: f64,
    pub(crate) positions: Vec<LivePosition>,
}

pub struct ArchAdapter {
    pub(crate) base: VenueBase,
    /// 64 lowercase hex characters (x-only secp256k1 account pubkey).
    pub(crate) account_hex: String,
    pub(crate) account_bytes: [u8; 32],
    /// Authorized API signing key (secp256k1).
    pub(crate) signer: Arc<ArchSigner>,
    pub(crate) snapshot: Mutex<Snapshot>,
    /// Shared sync manager for unified open-order/fill reconciliation.
    pub(crate) sync: Option<Arc<crate::market::sync::SyncManager>>,
    /// Cached `/v2/info` metadata (collateral decimals, chain/domain info).
    pub(crate) info: tokio::sync::RwLock<Option<ArchInfo>>,
    /// Cached market specs keyed by normalized symbol.
    pub(crate) markets: Arc<Mutex<HashMap<String, ArchMarketSpec>>>,
    /// Cached market specs keyed by numeric market id.
    pub(crate) markets_by_id: Arc<Mutex<HashMap<u16, ArchMarketSpec>>>,
    /// Timestamp when markets cache was last refreshed.
    pub(crate) markets_fetched_at: Mutex<Option<Instant>>,
    /// Monotonic order nonce counter (seeded from `now_ms * 1000`).
    pub(crate) order_nonce: AtomicU64,
    /// Monotonic management nonce counter (cancel / leverage / margin).
    pub(crate) mgmt_nonce: AtomicU64,
    /// Bounded FIFO mapping from client_order_id -> order nonce for `by-nonce` lookup & cancel fallback.
    pub(crate) cloid_to_nonce: Mutex<CloidNonceCache>,
    /// Serializes nonce allocation + signing + HTTP write ordering.
    pub(crate) write_lock: tokio::sync::Mutex<()>,
}

impl Deref for ArchAdapter {
    type Target = VenueBase;

    fn deref(&self) -> &Self::Target {
        &self.base
    }
}

impl ArchAdapter {
    pub(crate) fn new(
        base: VenueBase,
        account_hex: String,
        account_bytes: [u8; 32],
        signer: Arc<ArchSigner>,
    ) -> Self {
        let seed = (now_ms().max(0) as u64).saturating_mul(1000);
        let initial = if seed >= MAX_SAFE_NONCE {
            seed % MAX_SAFE_NONCE
        } else {
            seed
        };
        Self {
            base,
            account_hex: account_hex.to_ascii_lowercase(),
            account_bytes,
            signer,
            snapshot: Mutex::new(Snapshot::default()),
            sync: None,
            info: tokio::sync::RwLock::new(None),
            markets: Arc::new(Mutex::new(HashMap::new())),
            markets_by_id: Arc::new(Mutex::new(HashMap::new())),
            markets_fetched_at: Mutex::new(None),
            order_nonce: AtomicU64::new(initial),
            mgmt_nonce: AtomicU64::new(initial),
            cloid_to_nonce: Mutex::new(CloidNonceCache::new(CLOID_NONCE_CACHE_CAP)),
            write_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub fn with_sync(mut self, sync: Arc<crate::market::sync::SyncManager>) -> Self {
        self.sync = Some(sync);
        self
    }

    fn next_monotonic_nonce(counter: &AtomicU64) -> u64 {
        let floor = (now_ms().max(0) as u64).saturating_mul(1000);
        counter
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
                let candidate = cur.max(floor).saturating_add(1);
                if candidate >= MAX_SAFE_NONCE {
                    Some(1)
                } else {
                    Some(candidate)
                }
            })
            .map(|prev| {
                let candidate = prev.max(floor).saturating_add(1);
                if candidate >= MAX_SAFE_NONCE {
                    1
                } else {
                    candidate
                }
            })
            .unwrap_or_else(|prev| prev.saturating_add(1))
    }

    pub(crate) fn next_order_nonce(&self) -> u64 {
        Self::next_monotonic_nonce(&self.order_nonce)
    }

    pub(crate) fn next_mgmt_nonce(&self) -> u64 {
        Self::next_monotonic_nonce(&self.mgmt_nonce)
    }

    pub(crate) fn collateral_decimals(&self) -> u32 {
        self.info
            .try_read()
            .ok()
            .and_then(|g| g.as_ref().map(|i| i.collateral_decimals))
            .unwrap_or(catalog::DEFAULT_COLLATERAL_DECIMALS)
    }

    /// Resolve an Arch order nonce strictly from the in-memory `cloid_to_nonce` FIFO cache.
    /// Never parses `OrderStore::order_id` as a nonce (that field stores the exchange `order_id`).
    pub(crate) fn resolve_nonce(&self, cloid: &str) -> Option<u64> {
        self.cloid_to_nonce
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(cloid)
            .copied()
    }

    /// Resolve a persisted exchange `order_id` (`u64`) from `OrderStore` for this account.
    /// Strictly read-only: never mutates `cloid_to_nonce`.
    pub(crate) fn resolve_stored_oid(&self, cloid: &str) -> Option<u64> {
        let stored = self
            .orders
            .get(cloid)
            .filter(|o| o.account_id == self.account_id)?;
        stored.order_id.trim().parse::<u64>().ok()
    }
}

pub struct ArchVenue;

pub static ARCH: ArchVenue = ArchVenue;

const ARCH_FIELDS: &[CredentialField] = &[
    CredentialField {
        key: "wallet_address",
        label: "账户公钥",
        secret: false,
        required: true,
        kind: CredentialKind::Text,
        min: None,
        max: None,
        forbidden: &[],
        hint: Some("64 位十六进制 x-only 账户公钥（account）"),
    },
    CredentialField {
        key: "api_key_private_key",
        label: "API 签名私钥",
        secret: true,
        required: true,
        kind: CredentialKind::Text,
        min: None,
        max: None,
        forbidden: &[],
        hint: Some("在 Arch App 授权的 API Key 私钥（64 位十六进制 secp256k1）"),
    },
];

fn normalize_hex_32_lower(bytes: &[u8; 32]) -> String {
    const LUT: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for &b in bytes {
        out.push(LUT[(b >> 4) as usize] as char);
        out.push(LUT[(b & 0x0f) as usize] as char);
    }
    out
}

#[async_trait]
impl Venue for ArchVenue {
    fn default_fees(&self) -> (f64, f64) {
        (0.00050, 0.00050)
    }
    fn id(&self) -> &'static str {
        "arch"
    }

    fn display_name(&self) -> &'static str {
        "Arch"
    }

    fn bbo_only_book(&self) -> bool {
        true
    }

    fn note(&self) -> Option<&'static str> {
        Some("使用钱包公钥（account）与在 Arch App 中授权的 API 签名私钥")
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
            post_only_orders: false,
            fast_cancel: true,
            native_modify: false,
            order_ttl: false,
            atomic_tpsl_pair: false,
            native_liquidation_price: true,
            server_time_endpoint: false,
            market_trigger_slippage_bps: 0,
            max_position_tpsl_groups: 0,
        }
    }

    fn mux_endpoint(&self) -> Option<(crate::core::stream_kind::StreamKind, &'static str)> {
        Some((crate::core::stream_kind::StreamKind::Arch, ARCH_WS_URL))
    }

    fn order_rate_limit_per_min(&self) -> usize {
        60
    }
    fn transport_profile(&self) -> crate::venues::common::WsTransportProfile {
        crate::venues::common::WsTransportProfile {
            degraded_poll_interval: std::time::Duration::from_secs(2),
            degraded_poll_label: "2s",
            ..crate::venues::common::WsTransportProfile::STANDARD
        }
    }

    fn credentials(&self) -> &'static [CredentialField] {
        ARCH_FIELDS
    }

    fn validate_credentials(
        &self,
        creds: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<String, String> {
        let account_raw = crate::accounts::require_str(creds, "wallet_address", "账户公钥")?;
        let key_raw = crate::accounts::require_str(creds, "api_key_private_key", "API 签名私钥")?;
        let account_bytes = sign::decode_hex_32(&account_raw, "账户公钥")?;
        let _signer = ArchSigner::from_secret_hex(&key_raw)?;
        let account_hex = normalize_hex_32_lower(&account_bytes);
        Ok(crate::accounts::mask_address(&account_hex))
    }

    fn build(
        &self,
        creds: &serde_json::Value,
        ctx: &VenueCtx,
    ) -> Result<Arc<dyn ExchangeAdapter>, String> {
        let account_raw = creds
            .get("wallet_address")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "保存的凭证缺少账户公钥".to_string())?;
        let key_raw = creds
            .get("api_key_private_key")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "保存的凭证缺少 API 签名私钥".to_string())?;
        let account_bytes = sign::decode_hex_32(account_raw, "账户公钥")?;
        let account_hex = normalize_hex_32_lower(&account_bytes);
        let signer = Arc::new(ArchSigner::from_secret_hex(key_raw)?);
        Ok(Arc::new(
            ArchAdapter::new(
                VenueBase::from_venue(self, ctx),
                account_hex,
                account_bytes,
                signer,
            )
            .with_sync(ctx.sync.clone()),
        ))
    }

    async fn fetch_server_time_ms(&self, http: &reqwest::Client) -> Result<i64, String> {
        crate::venues::common::fetch_http_date_ms(http, &format!("{ARCH_REST_URL}/health")).await
    }

    async fn catalog(&self, http: &reqwest::Client) -> Result<Vec<MarketInfo>, String> {
        catalog::fetch_arch(http).await
    }

    async fn fetch_quotes(
        &self,
        http: &reqwest::Client,
    ) -> Result<Vec<crate::core::market::QuoteUpdate>, String> {
        let rows = catalog::fetch_arch(http).await?;
        Ok(rows.iter().map(|r| r.to_quote_update()).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn creds(v: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
        v.as_object().expect("object").clone()
    }

    #[test]
    fn validate_credentials_checks_both_32byte_hex_keys() {
        let ok = creds(serde_json::json!({
            "wallet_address": "aa".repeat(32),
            "api_key_private_key": "01".repeat(32)
        }));
        let masked = ARCH.validate_credentials(&ok).expect("valid creds");
        assert!(!masked.is_empty());

        let missing_key = creds(serde_json::json!({
            "wallet_address": "aa".repeat(32)
        }));
        assert!(ARCH.validate_credentials(&missing_key).is_err());

        let bad_account = creds(serde_json::json!({
            "wallet_address": "1234",
            "api_key_private_key": "01".repeat(32)
        }));
        assert!(ARCH.validate_credentials(&bad_account).is_err());

        let bad_key = creds(serde_json::json!({
            "wallet_address": "aa".repeat(32),
            "api_key_private_key": "not-a-key"
        }));
        assert!(ARCH.validate_credentials(&bad_key).is_err());
    }

    #[test]
    fn monotonic_nonce_strictly_increases_and_stays_safe() {
        let c = AtomicU64::new(100);
        let a = ArchAdapter::next_monotonic_nonce(&c);
        let b = ArchAdapter::next_monotonic_nonce(&c);
        assert!(b > a);
        assert!(b < MAX_SAFE_NONCE);
    }
}
