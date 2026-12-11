//! Hyperliquid & Entropy (HIP-3 `io:` dex) venue driver.
//!
//! One implementation, two registry entries (`HYPERLIQUID` and `ENTROPY`),
//! differing purely by the `dex` parameter. Emits standard [`PrivateEvent`]s
//! via [`PrivateEventTx`] with zero upward coupling to execution or UI stores.

pub mod account_ws;
pub mod catalog;
pub mod eip712;
pub mod order;
pub mod rest;
pub mod sign;
pub mod stream;

use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use deun_core::{
    CredentialField, CredentialKind, LivePosition, MarketInfo, PrivateVenue, PublicVenue,
    QuoteUpdate, StreamPlan, VenueCapabilities, VenueMeta, VenueResult,
};

use crate::common::{AccountWsState, WsRpcHub, mask_address, require_str, valid_evm_address};
use crate::{PrivateEventTx, PrivateVenueConfig};
use account_ws::WsLegs;

pub const HL_INFO_URL: &str = "https://api.hyperliquid.xyz/info";
pub const HL_EXCHANGE_URL: &str = "https://api.hyperliquid.xyz/exchange";

pub(crate) const ASSET_META_TTL: Duration = Duration::from_secs(300);
pub(crate) const WRITE_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Last aggregated account snapshot (main + io + spot).
#[derive(Clone, Default)]
pub(crate) struct Snapshot {
    pub(crate) equity_usd: f64,
    pub(crate) available_usd: f64,
    pub(crate) margin_used_usd: f64,
    pub(crate) pnl_usd: f64,
    pub(crate) positions: Vec<LivePosition>,
}

#[derive(Clone)]
pub(crate) struct AssetMeta {
    pub(crate) fetched_at: Instant,
    pub(crate) universe: Vec<String>,
    pub(crate) sz_decimals: Vec<u8>,
    pub(crate) only_isolated: Vec<bool>,
    pub(crate) dex_offset: u32,
}

pub struct HyperliquidAdapter {
    pub(crate) id: String,
    pub(crate) dex: Option<String>,
    pub(crate) address: String,
    pub(crate) account_id: String,
    pub(crate) http: reqwest::Client,
    pub(crate) events_tx: PrivateEventTx,
    pub(crate) running: Arc<AtomicBool>,
    pub(crate) snapshot: Mutex<Snapshot>,
    pub(crate) rest_ok: AtomicBool,
    pub(crate) last_error: Mutex<Option<String>>,
    pub(crate) last_rest_rtt: Mutex<Option<Duration>>,
    pub(crate) wake: Arc<tokio::sync::Notify>,
    pub(crate) stop: Arc<tokio::sync::Notify>,
    pub(crate) agent_secret: Option<[u8; 32]>,
    pub(crate) agent_address: Option<String>,
    pub(crate) asset_meta: Mutex<Option<AssetMeta>>,
    pub(crate) main_asset_meta: Mutex<Option<AssetMeta>>,
    pub(crate) ws_legs: Mutex<WsLegs>,
    pub(crate) ws_state: Mutex<AccountWsState>,
    pub(crate) last_poll: Mutex<Option<Instant>>,
    pub(crate) empty_pos_streak: Mutex<u8>,
    pub(crate) ws_rpc: WsRpcHub,
    pub(crate) ws_rpc_seq: AtomicU64,
}

impl HyperliquidAdapter {
    pub fn new(
        id: &str,
        dex: Option<&str>,
        address: String,
        account_id: String,
        events_tx: PrivateEventTx,
        agent_secret: Option<[u8; 32]>,
    ) -> Self {
        let agent_address = agent_secret
            .as_ref()
            .and_then(|s| eip712::try_address_from_secret(s).ok());
        Self {
            id: id.to_string(),
            dex: dex.map(str::to_string),
            address: address.to_lowercase(),
            account_id,
            http: crate::transport::shared_http_client(),
            events_tx,
            running: Arc::new(AtomicBool::new(false)),
            snapshot: Mutex::new(Snapshot::default()),
            rest_ok: AtomicBool::new(false),
            last_error: Mutex::new(None),
            last_rest_rtt: Mutex::new(None),
            wake: Arc::new(tokio::sync::Notify::new()),
            stop: Arc::new(tokio::sync::Notify::new()),
            agent_secret,
            agent_address,
            asset_meta: Mutex::new(None),
            main_asset_meta: Mutex::new(None),
            ws_legs: Mutex::new(WsLegs::default()),
            ws_state: Mutex::new(AccountWsState::default()),
            last_poll: Mutex::new(None),
            empty_pos_streak: Mutex::new(0),
            ws_rpc: WsRpcHub::new(),
            ws_rpc_seq: AtomicU64::new(1),
        }
    }

    pub(crate) fn dex_name(&self) -> &str {
        self.dex.as_deref().unwrap_or("")
    }
}

pub struct HyperliquidVenue {
    id: &'static str,
    dex: Option<&'static str>,
}

pub static HYPERLIQUID: HyperliquidVenue = HyperliquidVenue {
    id: "hyperliquid",
    dex: None,
};

pub static ENTROPY: HyperliquidVenue = HyperliquidVenue {
    id: "entropy",
    dex: Some("io"),
};

impl HyperliquidVenue {
    pub fn build_private(
        &self,
        creds: &serde_json::Value,
        cfg: PrivateVenueConfig,
    ) -> Result<Arc<dyn PrivateVenue>, String> {
        let address = valid_evm_address(creds, "wallet_address", "主钱包地址")?;
        let agent_secret = match creds.get("agent_private_key").and_then(|v| v.as_str()) {
            Some(k) if !k.trim().is_empty() => Some(
                eip712::decode_agent_secret(k)
                    .map_err(|e| format!("Agent 钱包私钥不正确：{e}"))?,
            ),
            _ => None,
        };
        Ok(Arc::new(HyperliquidAdapter::new(
            self.id,
            self.dex,
            address,
            cfg.account_id,
            cfg.events_tx,
            agent_secret,
        )))
    }
}

impl VenueMeta for HyperliquidVenue {
    fn id(&self) -> &'static str {
        self.id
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

    fn symbol_prefix(&self) -> Option<&'static str> {
        match self.dex {
            Some("io") => Some("io:"),
            _ => None,
        }
    }

    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            trading: true,
            trigger_orders: true,
            account_ws: true,
            set_leverage: true,
            ws_trading: true,
            isolated_margin_only: self.dex.is_some(),
            max_orders_per_min: Some(120),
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
        let wallet = require_str(creds, "wallet_address", "主钱包地址")?;
        require_str(creds, "agent_private_key", "Agent/API 钱包私钥")?;
        Ok(mask_address(&wallet))
    }
}

#[async_trait]
impl PublicVenue for HyperliquidVenue {
    async fn fetch_catalog(&self) -> VenueResult<Vec<MarketInfo>> {
        let http = crate::transport::shared_http_client();
        catalog::fetch_hyperliquid(&http, self.dex).await
    }

    async fn fetch_quotes(&self) -> VenueResult<Vec<QuoteUpdate>> {
        let rows = self.fetch_catalog().await?;
        Ok(rows.iter().map(MarketInfo::to_quote_update).collect())
    }

    fn stream_plan(&self, symbol: &str, _market_id: Option<u64>) -> VenueResult<StreamPlan> {
        Ok(stream::stream_plan(symbol))
    }

    async fn enrich_market(&self, row: &mut MarketInfo) -> VenueResult<()> {
        let http = crate::transport::shared_http_client();
        let (bid, ask) = catalog::fetch_l2book(&http, &row.symbol).await?;
        if bid.is_some() {
            row.bid_px = bid;
        }
        if ask.is_some() {
            row.ask_px = ask;
        }
        Ok(())
    }
}
