//! Arcus adapter (Scheme 1 / Ed25519 orders).
//!
//! Official endpoints (docs.arcus.xyz/api-reference, updated 2026-11-12):
//! - Market list: `GET https://api.arcus.xyz/v1/markets` — used by the
//!   on-demand catalog (bulk specs + prices + funding).
//! - Market data: none. The adapter opens no WS connection at all —
//!   public market data comes from the on-demand catalog.
//! - Account (read-only, no auth): `GET /v1/account?address=0x…`
//!   `&accountIndex=0` — real equity, free collateral and positions.
//!   There is no total-PnL field: PnL is derived as
//!   `equity - netDeposits` (all-time PnL, same basis as /portfolio).
//!   Settlement asset is USDG. The account form has no subaccount field,
//!   so only index 0 is reachable.
//! - Orders (Ed25519, Scheme 1): POST /v1/placeOrder, POST
//!   /v1/cancelOrder (signed canonical JSON + X-API-Key /
//!   X-Timestamp / X-Signature); GET /v1/openOrders, /v1/order/{id},
//!   /v1/fills (address only, no signature).

pub mod account_ws;
pub mod catalog;
pub mod order;
pub mod rest;
pub mod sign;
pub mod stream;

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use async_trait::async_trait;

use crate::core::market::MarketInfo;
use crate::core::types::LivePosition;
use crate::venues::common::VenueBase;
use crate::venues::ExchangeAdapter;
use crate::venues::{
    CredentialField, CredentialKind, Venue, VenueCapabilities, VenueCtx,
};

use self::order::MarketRow;
use self::sign::ArcusSigner;

/// V3 REST base (v1). Also used by the catalog (/v1/markets, /v1/bbo).
pub const ARCUS_REST_URL: &str = "https://api.arcus.xyz";

pub(crate) type MarketCache = Arc<Mutex<HashMap<String, (Arc<MarketRow>, Instant)>>>;

/// Last REST snapshot, published as `AccountLive`.
#[derive(Clone, Default)]
pub(crate) struct Snapshot {
    equity_usd: f64,
    available_usd: Option<f64>,
    pnl_usd: f64,
    positions: Vec<LivePosition>,
}

pub struct ArcusAdapter {
    pub(crate) base: VenueBase,
    address: String,
    /// Ed25519 order signer (public key hex = X-API-Key).
    signer: Arc<ArcusSigner>,
    snapshot: Mutex<Snapshot>,
    /// Shared sync manager for unified open-order/unresolved fill reconciliation.
    sync: Option<Arc<crate::market::sync::SyncManager>>,
    /// Market precision cache (Stale-While-Revalidate, 60s TTL):
    /// tick tiers and mark price for the place/cancel hot path.
    markets: MarketCache,
    /// Per-symbol single-flight guard for background market-row refreshes.
    markets_refreshing: Arc<Mutex<std::collections::HashSet<String>>>,
    /// Serializes `now_ns()` + Ed25519 sign + `send_write` so concurrent
    /// writes never arrive out of order at Arcus.
    pub(crate) write_lock: tokio::sync::Mutex<()>,
    /// Outbound WS RPC hub for placeOrder / cancelOrder / setLeverage.
    pub(crate) ws_rpc: crate::venues::common::WsRpcHub,
    /// Monotonic RPC request id counter.
    pub(crate) ws_rpc_seq: std::sync::atomic::AtomicU64,
}

impl Deref for ArcusAdapter {
    type Target = VenueBase;

    fn deref(&self) -> &Self::Target {
        &self.base
    }
}

impl ArcusAdapter {
    pub fn new(base: VenueBase, address: String, signer: Arc<ArcusSigner>) -> Self {
        Self {
            base,
            // M13: normalize address to lowercase so signed `ad` and HTTP body/query always match.
            address: address.to_lowercase(),
            signer,
            snapshot: Mutex::new(Snapshot::default()),
            sync: None,
            markets: Arc::new(Mutex::new(HashMap::new())),
            markets_refreshing: Arc::new(Mutex::new(std::collections::HashSet::new())),
            write_lock: tokio::sync::Mutex::new(()),
            ws_rpc: crate::venues::common::WsRpcHub::new(),
            ws_rpc_seq: std::sync::atomic::AtomicU64::new(1),
        }
    }

    pub fn with_sync(mut self, sync: Arc<crate::market::sync::SyncManager>) -> Self {
        self.sync = Some(sync);
        self
    }
}

/// Arcus venue: one registry entry. Orders are implemented;
/// `capabilities().trading` is true (enabled by user order
/// 2026-11-28); no real-machine minimal order has passed yet.
pub struct ArcusVenue;

pub static ARCUS: ArcusVenue = ArcusVenue;

const ARCUS_FIELDS: &[CredentialField] = &[
    CredentialField {
        key: "wallet_address",
        label: "钱包地址",
        secret: false,
        required: true,
        kind: CredentialKind::Text,
        min: None,
        max: None,
        forbidden: &[],
        hint: None,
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
        hint: Some("创建 API Key 时显示一次的 Ed25519 签名私钥（64 位十六进制）"),
    },
];

#[async_trait]
impl Venue for ArcusVenue {
    fn id(&self) -> &'static str {
        "arcus"
    }

    fn display_name(&self) -> &'static str {
        "Arcus"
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
            fast_cancel: true,
            native_modify: false,
            order_ttl: true,
            atomic_tpsl_pair: true,
            native_liquidation_price: true,
            server_time_endpoint: true,
            market_trigger_slippage_bps: 500,
            max_position_tpsl_groups: 1,
        }
    }

    fn order_rate_limit_per_min(&self) -> usize {
        60
    }

    fn mux_endpoint(&self) -> Option<(crate::core::stream_kind::StreamKind, &'static str)> {
        Some((
            crate::core::stream_kind::StreamKind::Arcus,
            "wss://api.arcus.xyz/v1/ws",
        ))
    }

    fn credentials(&self) -> &'static [CredentialField] {
        ARCUS_FIELDS
    }

    fn validate_credentials(
        &self,
        creds: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<String, String> {
        let wallet = crate::accounts::require_str(creds, "wallet_address", "钱包地址")?;
        let key = crate::accounts::require_str(creds, "api_key_private_key", "API 签名私钥")?;
        sign::decode_seed(&key)?;
        Ok(crate::accounts::mask_address(&wallet))
    }

    fn build(
        &self,
        creds: &serde_json::Value,
        ctx: &VenueCtx,
    ) -> Result<Arc<dyn ExchangeAdapter>, String> {
        let address = crate::market::sync::valid_address(creds, "wallet_address", "钱包地址")?;
        let key_hex = creds
            .get("api_key_private_key")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "保存的凭证缺少 API 签名私钥".to_string())?;
        let seed = sign::decode_seed(key_hex)?;
        let signer = Arc::new(ArcusSigner::from_seed(&seed)?);
        Ok(Arc::new(
            ArcusAdapter::new(VenueBase::from_venue(self, ctx), address, signer)
                .with_sync(ctx.sync.clone()),
        ))
    }

    async fn fetch_server_time_ms(&self, http: &reqwest::Client) -> Result<i64, String> {
        let v = crate::core::market::get_json(http, &format!("{ARCUS_REST_URL}/v1/time")).await?;
        if let Some(ms) = v.get("timestampMs").and_then(|x| x.as_i64()) {
            return Ok(ms);
        }
        if let Some(ts) = v
            .get("timestamp")
            .or_else(|| v.get("serverTime"))
            .and_then(|x| x.as_i64())
        {
            return Ok(crate::venues::common::to_ms(ts));
        }
        crate::venues::common::fetch_http_date_ms(http, &format!("{ARCUS_REST_URL}/v1/time")).await
    }

    async fn catalog(&self, http: &reqwest::Client) -> Result<Vec<MarketInfo>, String> {
        catalog::fetch_arcus(http).await
    }

    async fn fetch_quotes(
        &self,
        http: &reqwest::Client,
    ) -> Result<Vec<crate::core::market::QuoteUpdate>, String> {
        // The batch quote endpoint is the same /v1/markets response
        // as the bulk fetch: map its rows to quote updates.
        let rows = catalog::fetch_arcus(http).await?;
        Ok(rows.iter().map(|r| r.to_quote_update()).collect())
    }

    async fn enrich(&self, http: &reqwest::Client, row: &mut MarketInfo) -> Result<(), String> {
        let (bid, ask) = catalog::fetch_arcus_bbo(http, &row.symbol).await?;
        if bid.is_some() {
            row.bid_px = bid;
        }
        if ask.is_some() {
            row.ask_px = ask;
        }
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
    fn validate_needs_wallet_address_and_signing_key() {
        let ok = creds(serde_json::json!({
            "wallet_address": "0x1111111111111111111111111111111111111111",
            "api_key_private_key": "11".repeat(32)
        }));
        assert!(ARCUS.validate_credentials(&ok).is_ok());
        let missing_key = creds(serde_json::json!({
            "wallet_address": "0x1111111111111111111111111111111111111111"
        }));
        assert!(ARCUS.validate_credentials(&missing_key).is_err());
        let bad_key = creds(serde_json::json!({
            "wallet_address": "0x1111111111111111111111111111111111111111",
            "api_key_private_key": "not-a-key"
        }));
        assert!(ARCUS.validate_credentials(&bad_key).is_err());
        let missing = creds(serde_json::json!({}));
        assert!(ARCUS.validate_credentials(&missing).is_err());
    }
}
