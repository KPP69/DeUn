//! Hyperliquid / Entropy venue: one implementation, two
//! registry entries — the mainnet perp dex and the HIP-3 `io` dex
//! differ only by the dex parameter, never by a branch on the
//! exchange id.
//!
//! - Market data: none. The adapter opens no WS connection at all —
//!   public market data comes from the on-demand catalog.
//! - Account (read-only): `POST https://api.hyperliquid.xyz/info`
//!   `clearinghouseState` — real equity, withdrawable margin, open
//!   positions and unrealised PnL.
//! - Orders (phase 5A §4): real limit / post-only / IOC orders via
//!   `POST /exchange` with pure-Rust EIP-712 L1 signing
//!   (`core/signing.rs`, golden-vector tested against the
//!   official Python SDK). The signing key is the account's
//!   Agent/API wallet private key, decoded at connect time; accounts
//!   without one stay read-only. Orders are one-shot sends — a
//!   write is NEVER retried, and a send with no usable answer
//!   returns `UnknownOutcome`, never a guessed fill.
//! - Unified account: one master wallet shares a single pool across
//!   mainnet perp (`dex = ""`), Entropy (`dex = "io"`) and spot. The
//!   account read always aggregates all three, so the Hyperliquid and
//!   Entropy adapters publish identical numbers for the same wallet.

pub mod account_ws;
pub mod catalog;
pub mod order;
pub mod rest;
pub mod sign;
pub mod signing;
pub mod stream;

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::core::market::MarketInfo;
use crate::core::types::LivePosition;
use crate::venues::common::VenueBase;
use crate::venues::ExchangeAdapter;
use crate::venues::{
    CredentialField, CredentialKind, Venue, VenueCapabilities, VenueCtx,
};

use account_ws::WsLegs;

pub const HL_INFO_URL: &str = "https://api.hyperliquid.xyz/info";
pub const HL_EXCHANGE_URL: &str = "https://api.hyperliquid.xyz/exchange";

/// Asset-index cache TTL: the meta universe changes only when the
/// exchange lists/delists a market.
const ASSET_META_TTL: Duration = Duration::from_secs(300);

/// Last REST snapshot, published as `AccountLive`.
#[derive(Clone, Default)]
pub(crate) struct Snapshot {
    pub(crate) equity_usd: f64,
    pub(crate) available_usd: f64,
    pub(crate) margin_used_usd: f64,
    pub(crate) pnl_usd: f64,
    pub(crate) positions: Vec<LivePosition>,
}

pub struct HyperliquidAdapter {
    pub(crate) base: VenueBase,
    instance_id: u64,
    dex: Option<String>,
    address: String,
    snapshot: Mutex<Snapshot>,
    /// Agent/API wallet private key for order signing, when the
    /// account saved one. Never logged, never returned, never sent
    /// anywhere except into the EIP-712 signature. `None` means the
    /// account is read-only: reads work, orders fail with a clear
    /// message.
    /// Pre-parsed secp256k1 signing key owned directly by this adapter (zero
    /// global cache mutex, zero key re-parsing per sign). `None` = read-only.
    signing_key: Option<k256::ecdsa::SigningKey>,
    /// Address the agent key signs as (derived from the key).
    agent_address: Option<String>,
    /// Cached asset-index universe for order placement (meta +
    /// perpDexs offset for HIP-3). Stale-While-Revalidate (5 min TTL).
    asset_meta: Arc<Mutex<Option<AssetMeta>>>,
    /// Single-flight guard preventing concurrent background refreshes of `asset_meta`.
    asset_meta_refreshing: Arc<AtomicBool>,
    /// Secondary main-dex asset-index cache used by HIP-3 adapters (Entropy)
    /// when canceling/managing main-dex symbols (e.g. `BTC`) alongside `io:*`.
    main_asset_meta: Arc<Mutex<Option<AssetMeta>>>,
    /// Single-flight guard for `main_asset_meta` background refresh.
    main_asset_meta_refreshing: Arc<AtomicBool>,
    /// Sync manager (D10): the account WS applies fills through it —
    /// one position writer, shared with the execution layer.
    sync: Arc<crate::market::sync::SyncManager>,
    /// Per-dex account snapshots for the WS merge: the
    /// clearinghouseState channel pushes one dex at a time, and the
    /// published snapshot is main + io + spot, exactly like the REST
    /// aggregation in `fetch_account_state`.
    ws_legs: Mutex<WsLegs>,
    /// Outbound WS RPC hub for `method: "post"` writes (order / cancel / leverage).
    pub(crate) ws_rpc: crate::venues::common::WsRpcHub,
    /// Monotonic WS RPC request id counter.
    pub(crate) ws_rpc_seq: std::sync::atomic::AtomicU64,
}

impl Deref for HyperliquidAdapter {
    type Target = VenueBase;

    fn deref(&self) -> &Self::Target {
        &self.base
    }
}

/// Cached `meta` universe for one dex: symbol order IS the asset
/// index (main dex offset 0; HIP-3 dexes start at 110000, +10000 per
/// further dex — the SDK's `perp_dex_to_offset` rule).
#[derive(Clone)]
struct AssetMeta {
    fetched_at: Instant,
    universe: Vec<String>,
    /// `szDecimals` parallel to `universe` (D10 §6: one quantity step
    /// per symbol, for the reconcile-mismatch check).
    sz_decimals: Vec<u8>,
    /// `onlyIsolated` parallel to `universe` (N36: main-dex isolated-only coins
    /// and all HIP-3 builder dex markets must send `isCross: false`).
    only_isolated: Vec<bool>,
    dex_offset: u32,
}

impl HyperliquidAdapter {
    pub fn new(
        base: VenueBase,
        dex: Option<&str>,
        address: String,
        agent_secret: Option<zeroize::Zeroizing<[u8; 32]>>,
        sync: Arc<crate::market::sync::SyncManager>,
    ) -> Self {
        let signing_key = agent_secret
            .as_deref()
            .and_then(|s| crate::venues::hyperliquid::signing::signing_key_from_secret(s).ok());
        let agent_address = agent_secret
            .as_deref()
            .and_then(|s| crate::venues::hyperliquid::signing::try_address_from_secret(s).ok());
        Self {
            base,
            instance_id: NEXT_HL_INSTANCE_ID.fetch_add(1, Ordering::Relaxed),
            dex: dex.map(|d| d.to_string()),
            address: address.to_lowercase(),
            snapshot: Mutex::new(Snapshot::default()),
            signing_key,
            agent_address,
            asset_meta: Arc::new(Mutex::new(None)),
            asset_meta_refreshing: Arc::new(AtomicBool::new(false)),
            main_asset_meta: Arc::new(Mutex::new(None)),
            main_asset_meta_refreshing: Arc::new(AtomicBool::new(false)),
            sync,
            ws_legs: Mutex::new(WsLegs::default()),
            ws_rpc: crate::venues::common::WsRpcHub::new(),
            ws_rpc_seq: std::sync::atomic::AtomicU64::new(1),
        }
    }

    /// The dex this adapter trades on: `""` for mainnet perp,
    /// `"io"` for Entropy.
    pub(crate) fn dex_name(&self) -> &str {
        self.dex.as_deref().unwrap_or("")
    }
}

/// One venue entry: the id and the dex parameter are data, not
/// branches — Hyperliquid and Entropy share this implementation
/// exactly, and no code here tests which entry it is.
pub struct HyperliquidVenue {
    id: &'static str,
    dex: Option<&'static str>,
}

static NEXT_HL_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);

pub(super) type ActiveHlAdapterEntry = (u64, String, String);
static ACTIVE_HL_ADAPTERS: std::sync::OnceLock<Mutex<HashMap<String, ActiveHlAdapterEntry>>> =
    std::sync::OnceLock::new();

pub(super) fn active_hl_adapters() -> &'static Mutex<HashMap<String, ActiveHlAdapterEntry>> {
    ACTIVE_HL_ADAPTERS.get_or_init(|| Mutex::new(HashMap::new()))
}

impl HyperliquidAdapter {
    pub(super) fn unregister_active_adapter(&self) {
        let mut reg = crate::core::util::lock_recover(active_hl_adapters());
        if reg
            .get(&self.account_id)
            .is_some_and(|(id, _, _)| *id == self.instance_id)
        {
            reg.remove(&self.account_id);
        }
    }
}

impl Drop for HyperliquidAdapter {
    fn drop(&mut self) {
        self.unregister_active_adapter();
    }
}

pub static HYPERLIQUID: HyperliquidVenue = HyperliquidVenue {
    id: "hyperliquid",
    dex: None,
};
pub static ENTROPY: HyperliquidVenue = HyperliquidVenue {
    id: "entropy",
    dex: Some("io"),
};

#[async_trait]
impl Venue for HyperliquidVenue {
    fn default_fees(&self) -> (f64, f64) {
        if self.dex.is_some() {
            (0.00090, 0.00030)
        } else {
            (0.00045, 0.00015)
        }
    }
    fn id(&self) -> &'static str {
        self.id
    }
    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            trading: true,
            trigger_orders: true,
            trigger_limit_orders: true,
            account_ws: true,
            set_leverage: true,
            ws_trading: true,
            isolated_margin_only: self.dex.is_some(),
            post_only_orders: true,
            fast_cancel: true,
            native_modify: false,
            order_ttl: true,
            atomic_tpsl_pair: false,
            native_liquidation_price: true,
            server_time_endpoint: false,
            market_trigger_slippage_bps: 500,
            max_position_tpsl_groups: 0,
        }
    }

    fn order_rate_limit_per_min(&self) -> usize {
        120
    }

    fn mux_endpoint(&self) -> Option<(crate::core::stream_kind::StreamKind, &'static str)> {
        Some((
            crate::core::stream_kind::StreamKind::Hyperliquid,
            "wss://api.hyperliquid.xyz/ws",
        ))
    }

    fn symbol_prefix(&self) -> Option<&'static str> {
        match self.dex {
            Some("io") => Some("io:"),
            _ => None,
        }
    }

    fn display_name(&self) -> &'static str {
        match self.id {
            "entropy" => "Entropy",
            _ => "Hyperliquid",
        }
    }

    fn note(&self) -> Option<&'static str> {
        match self.id {
            "entropy" => Some("复用 Hyperliquid HIP-3 接入模式"),
            _ => None,
        }
    }

    fn credentials(&self) -> &'static [CredentialField] {
        &[
            CredentialField {
                key: "wallet_address",
                label: "主钱包地址",
                secret: false,
                required: true,
                kind: CredentialKind::Text,
                min: None,
                max: None,
                forbidden: &[],
                hint: None,
            },
            CredentialField {
                key: "agent_private_key",
                label: "Agent/API 钱包私钥",
                secret: true,
                required: true,
                kind: CredentialKind::Text,
                min: None,
                max: None,
                forbidden: &[],
                hint: None,
            },
        ]
    }

    fn validate_credentials(
        &self,
        creds: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<String, String> {
        // Entropy reuses the Hyperliquid HIP-3 access pattern: same fields.
        let wallet = crate::accounts::require_str(creds, "wallet_address", "主钱包地址")?;
        let key = crate::accounts::require_str(creds, "agent_private_key", "Agent/API 钱包私钥")?;
        crate::venues::hyperliquid::signing::decode_agent_secret(&key)?;
        Ok(crate::accounts::mask_address(&wallet))
    }

    fn build(
        &self,
        creds: &serde_json::Value,
        ctx: &VenueCtx,
    ) -> Result<Arc<dyn ExchangeAdapter>, String> {
        let address = crate::market::sync::valid_address(creds, "wallet_address", "主钱包地址")?;
        // The Agent/API wallet private key is optional at connect
        // time: accounts saved before it was required (or saved
        // without one) stay read-only; place_order fails with a
        // clear message instead of a signing error. A present but
        // malformed key fails fast here.
        let agent_secret = match creds.get("agent_private_key").and_then(|v| v.as_str()) {
            Some(k) if !k.trim().is_empty() => Some(
                crate::venues::hyperliquid::signing::decode_agent_secret(k)
                    .map_err(|e| format!("Agent 钱包私钥不正确：{e}"))?,
            ),
            _ => None,
        };
        Ok(Arc::new(HyperliquidAdapter::new(
            VenueBase::from_venue(self, ctx),
            self.dex,
            address,
            agent_secret,
            ctx.sync.clone(),
        )))
    }

    async fn fetch_server_time_ms(&self, http: &reqwest::Client) -> Result<i64, String> {
        crate::venues::common::fetch_http_date_ms(http, HL_INFO_URL).await
    }

    async fn catalog(&self, http: &reqwest::Client) -> Result<Vec<MarketInfo>, String> {
        catalog::fetch_hyperliquid(http, self.dex).await
    }

    async fn fetch_quotes(
        &self,
        http: &reqwest::Client,
    ) -> Result<Vec<crate::core::market::QuoteUpdate>, String> {
        // The batch quote endpoint is the same metaAndAssetCtxs
        // response as the bulk fetch: map its rows to quote updates.
        let rows = catalog::fetch_hyperliquid(http, self.dex).await?;
        Ok(rows.iter().map(|r| r.to_quote_update()).collect())
    }

    async fn enrich(&self, http: &reqwest::Client, row: &mut MarketInfo) -> Result<(), String> {
        let (bid, ask) = catalog::fetch_l2book(http, &row.symbol).await?;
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

    fn mk_adapter(account_id: &str) -> HyperliquidAdapter {
        HyperliquidAdapter::new(
            VenueBase::new(
                "hyperliquid",
                account_id.to_string(),
                crate::bus::EventBus::new(16),
                Arc::new(std::sync::RwLock::new(HashMap::new())),
                Arc::new(crate::store::orders::OrderStore::new()),
                Arc::new(crate::reconcile::ReconcileState::new()),
            ),
            None,
            "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a".to_string(),
            None,
            Arc::new(crate::market::sync::SyncManager::new()),
        )
    }

    #[test]
    fn dropping_old_adapter_does_not_evict_newer_instance() {
        let acc = "acc-hl-instance-evict-test";
        let old = mk_adapter(acc);
        let new = mk_adapter(acc);
        assert_ne!(old.instance_id, new.instance_id);

        {
            let mut reg = crate::core::util::lock_recover(active_hl_adapters());
            reg.insert(
                acc.to_string(),
                (old.instance_id, old.address.clone(), old.id.clone()),
            );
            reg.insert(
                acc.to_string(),
                (new.instance_id, new.address.clone(), new.id.clone()),
            );
        }

        drop(old);
        {
            let reg = crate::core::util::lock_recover(active_hl_adapters());
            let entry = reg.get(acc).expect("newer instance must remain registered");
            assert_eq!(entry.0, new.instance_id);
        }

        drop(new);
        let reg = crate::core::util::lock_recover(active_hl_adapters());
        assert!(!reg.contains_key(acc));
    }
}
