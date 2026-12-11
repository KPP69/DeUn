//! Arcus venue driver (Scheme 1 / Ed25519 orders, USDG settlement).

pub mod account_ws;
pub mod catalog;
pub mod order;
pub mod rest;
pub mod sign;
pub mod stream;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use deun_core::{
    CredentialField, CredentialKind, LivePosition, MarketInfo, PrivateVenue, PublicVenue,
    QuoteUpdate, StreamPlan, VenueCapabilities, VenueMeta, VenueResult,
};

use self::order::MarketRow;
use self::sign::ArcusSigner;
use crate::common::{AccountWsState, CoolDown, WsRpcHub, mask_address, require_str, valid_evm_address};
use crate::{PrivateEventTx, PrivateVenueConfig};

pub const ARCUS_REST_URL: &str = "https://api.arcus.xyz";

#[derive(Clone, Default)]
pub(crate) struct Snapshot {
    pub(crate) equity_usd: f64,
    pub(crate) available_usd: f64,
    pub(crate) pnl_usd: f64,
    pub(crate) positions: Vec<LivePosition>,
}

pub struct ArcusAdapter {
    pub(crate) id: String,
    pub(crate) address: String,
    pub(crate) account_id: String,
    pub(crate) signer: Arc<ArcusSigner>,
    pub(crate) http: reqwest::Client,
    pub(crate) events_tx: PrivateEventTx,
    pub(crate) running: Arc<AtomicBool>,
    pub(crate) snapshot: Mutex<Snapshot>,
    pub(crate) rest_ok: AtomicBool,
    pub(crate) last_error: Mutex<Option<String>>,
    pub(crate) last_rest_rtt: Mutex<Option<Duration>>,
    pub(crate) cool_down: CoolDown,
    pub(crate) markets: Mutex<HashMap<String, (Arc<MarketRow>, Instant)>>,
    pub(crate) cloid_to_oid: Mutex<HashMap<String, String>>,
    pub(crate) oid_to_cloid: Mutex<HashMap<String, String>>,
    pub(crate) cloid_to_symbol: Mutex<HashMap<String, String>>,
    pub(crate) wake: Arc<tokio::sync::Notify>,
    pub(crate) stop: Arc<tokio::sync::Notify>,
    pub(crate) write_lock: tokio::sync::Mutex<()>,
    pub(crate) ws_state: Mutex<AccountWsState>,
    pub(crate) ws_rpc: WsRpcHub,
    pub(crate) ws_rpc_seq: AtomicU64,
    pub(crate) last_poll: Mutex<Option<Instant>>,
}

impl ArcusAdapter {
    pub fn new(
        id: &str,
        address: String,
        account_id: String,
        signer: Arc<ArcusSigner>,
        events_tx: PrivateEventTx,
    ) -> Self {
        Self {
            id: id.to_string(),
            address: address.to_lowercase(),
            account_id,
            signer,
            http: crate::transport::shared_http_client(),
            events_tx,
            running: Arc::new(AtomicBool::new(false)),
            snapshot: Mutex::new(Snapshot::default()),
            rest_ok: AtomicBool::new(false),
            last_error: Mutex::new(None),
            last_rest_rtt: Mutex::new(None),
            cool_down: CoolDown::new(),
            markets: Mutex::new(HashMap::new()),
            cloid_to_oid: Mutex::new(HashMap::new()),
            oid_to_cloid: Mutex::new(HashMap::new()),
            cloid_to_symbol: Mutex::new(HashMap::new()),
            wake: Arc::new(tokio::sync::Notify::new()),
            stop: Arc::new(tokio::sync::Notify::new()),
            write_lock: tokio::sync::Mutex::new(()),
            ws_state: Mutex::new(AccountWsState::new(
                Duration::from_secs(30),
                Duration::from_secs(50),
            )),
            ws_rpc: WsRpcHub::new(),
            ws_rpc_seq: AtomicU64::new(1),
            last_poll: Mutex::new(None),
        }
    }

    pub(crate) fn remember_order_meta(&self, cloid: &str, oid: &str, symbol: &str) {
        if !cloid.is_empty() && !oid.is_empty() {
            let mut c2o = self.cloid_to_oid.lock().unwrap_or_else(|e| e.into_inner());
            if c2o.len() > 2048 {
                c2o.clear();
            }
            c2o.insert(cloid.to_string(), oid.to_string());
            drop(c2o);
            let mut o2c = self.oid_to_cloid.lock().unwrap_or_else(|e| e.into_inner());
            if o2c.len() > 2048 {
                o2c.clear();
            }
            o2c.insert(oid.to_string(), cloid.to_string());
        }
        if !cloid.is_empty() && !symbol.is_empty() {
            let mut c2s = self
                .cloid_to_symbol
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if c2s.len() > 2048 {
                c2s.clear();
            }
            c2s.insert(cloid.to_string(), symbol.to_string());
        }
    }

    pub(crate) fn oid_for_cloid(&self, cloid: &str) -> Option<String> {
        self.cloid_to_oid
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(cloid)
            .cloned()
    }

    pub(crate) fn cloid_for_oid(&self, oid: &str) -> Option<String> {
        self.oid_to_cloid
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(oid)
            .cloned()
    }

    pub(crate) fn symbol_for_cloid(&self, cloid: &str) -> Option<String> {
        self.cloid_to_symbol
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(cloid)
            .cloned()
    }
}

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

impl ArcusVenue {
    pub fn build_private(
        &self,
        creds: &serde_json::Value,
        cfg: PrivateVenueConfig,
    ) -> Result<Arc<dyn PrivateVenue>, String> {
        let address = valid_evm_address(creds, "wallet_address", "钱包地址")?;
        let key_hex = creds
            .get("api_key_private_key")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "保存的凭证缺少 API 签名私钥".to_string())?;
        let seed = sign::decode_seed(key_hex)?;
        let signer = Arc::new(ArcusSigner::from_seed(&seed)?);
        Ok(Arc::new(ArcusAdapter::new(
            self.id(),
            address,
            cfg.account_id,
            signer,
            cfg.events_tx,
        )))
    }
}

impl VenueMeta for ArcusVenue {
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
            account_ws: true,
            set_leverage: true,
            ws_trading: true,
            isolated_margin_only: false,
            max_orders_per_min: None,
        }
    }

    fn credentials(&self) -> &'static [CredentialField] {
        ARCUS_FIELDS
    }

    fn validate_credentials(
        &self,
        creds: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<String, String> {
        let wallet = require_str(creds, "wallet_address", "钱包地址")?;
        let key = require_str(creds, "api_key_private_key", "API 签名私钥")?;
        sign::decode_seed(&key)?;
        Ok(mask_address(&wallet))
    }
}

#[async_trait]
impl PublicVenue for ArcusVenue {
    async fn fetch_catalog(&self) -> VenueResult<Vec<MarketInfo>> {
        let http = crate::transport::shared_http_client();
        catalog::fetch_arcus(&http).await
    }

    async fn fetch_quotes(&self) -> VenueResult<Vec<QuoteUpdate>> {
        let http = crate::transport::shared_http_client();
        let rows = catalog::fetch_arcus(&http).await?;
        Ok(rows.iter().map(MarketInfo::to_quote_update).collect())
    }

    fn stream_plan(&self, symbol: &str, _market_id: Option<u64>) -> VenueResult<StreamPlan> {
        Ok(stream::stream_plan(symbol))
    }

    async fn enrich_market(&self, row: &mut MarketInfo) -> VenueResult<()> {
        let http = crate::transport::shared_http_client();
        let (bid, ask) = catalog::fetch_arcus_bbo(&http, &row.symbol).await?;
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

    fn map(v: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn validate_needs_wallet_and_ed25519_key() {
        let ok = map(serde_json::json!({
            "wallet_address": "0x1111111111111111111111111111111111111111",
            "api_key_private_key": "11".repeat(32)
        }));
        assert!(ARCUS.validate_credentials(&ok).is_ok());
        let bad = map(serde_json::json!({
            "wallet_address": "0x1111111111111111111111111111111111111111",
            "api_key_private_key": "short"
        }));
        assert!(ARCUS.validate_credentials(&bad).is_err());
    }
}
