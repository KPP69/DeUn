//! Ondo Perps mainnet venue driver (`https://api.ondoperps.xyz`, `wss://api.ondoperps.xyz/ws`).

pub mod account_ws;
pub mod catalog;
pub mod order;
pub mod rest;
pub mod sign;
pub mod stream;

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use deun_core::{
    CredentialField, CredentialKind, LivePosition, MarketInfo, PrivateVenue, PublicVenue,
    QuoteUpdate, StreamPlan, VenueCapabilities, VenueMeta, VenueResult,
};

use self::sign::OndoPerpsSigner;
use crate::common::{AccountWsState, CoolDown, require_str};
use crate::{PrivateEventTx, PrivateVenueConfig};

/// Ondo Perps mainnet REST base URL.
pub const ONDOPERPS_REST_URL: &str = "https://api.ondoperps.xyz";

/// Last known account snapshot published via `PrivateEvent::AccountLive`.
#[derive(Clone, Default)]
pub(crate) struct Snapshot {
    pub(crate) equity_usd: f64,
    pub(crate) available_usd: f64,
    pub(crate) pnl_usd: f64,
    pub(crate) positions: Vec<LivePosition>,
}

/// Cached per-market precision increments (`quoteIncrement`, `baseIncrement`).
#[derive(Clone, Copy, Debug)]
pub(crate) struct MarketPrecision {
    pub(crate) tick_size: f64,
    pub(crate) step_size: f64,
}

pub struct OndoPerpsAdapter {
    pub(crate) id: String,
    pub(crate) account_id: String,
    pub(crate) signer: Arc<OndoPerpsSigner>,
    pub(crate) http: reqwest::Client,
    pub(crate) events_tx: PrivateEventTx,
    pub(crate) running: Arc<AtomicBool>,
    pub(crate) snapshot: Mutex<Snapshot>,
    pub(crate) rest_ok: AtomicBool,
    pub(crate) last_error: Mutex<Option<String>>,
    pub(crate) last_rest_rtt: Mutex<Option<Duration>>,
    pub(crate) cool_down: CoolDown,
    pub(crate) precision_cache: Mutex<HashMap<String, (MarketPrecision, Instant)>>,
    pub(crate) cloid_to_oid: Mutex<HashMap<String, String>>,
    pub(crate) oid_to_cloid: Mutex<HashMap<String, String>>,
    pub(crate) wake: Arc<tokio::sync::Notify>,
    pub(crate) stop: Arc<tokio::sync::Notify>,
    pub(crate) ws_state: Mutex<AccountWsState>,
    pub(crate) last_poll: Mutex<Option<Instant>>,
}

impl OndoPerpsAdapter {
    pub fn new(
        id: &str,
        account_id: String,
        signer: Arc<OndoPerpsSigner>,
        events_tx: PrivateEventTx,
    ) -> Self {
        Self {
            id: id.to_string(),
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
            precision_cache: Mutex::new(HashMap::new()),
            cloid_to_oid: Mutex::new(HashMap::new()),
            oid_to_cloid: Mutex::new(HashMap::new()),
            wake: Arc::new(tokio::sync::Notify::new()),
            stop: Arc::new(tokio::sync::Notify::new()),
            ws_state: Mutex::new(AccountWsState::new(
                Duration::from_secs(30),
                Duration::from_secs(50),
            )),
            last_poll: Mutex::new(None),
        }
    }

    pub(crate) fn remember_order_ids(&self, cloid: &str, oid: &str) {
        if cloid.is_empty() || oid.is_empty() {
            return;
        }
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
}

pub struct OndoPerpsVenue;
pub static ONDOPERPS: OndoPerpsVenue = OndoPerpsVenue;

const ONDOPERPS_FIELDS: &[CredentialField] = &[
    CredentialField {
        key: "api_key_id",
        label: "API Key ID",
        secret: false,
        required: true,
        kind: CredentialKind::Text,
        min: None,
        max: None,
        forbidden: &[],
        hint: Some("含 ondoKeyId_ 前缀的 API Key ID"),
    },
    CredentialField {
        key: "api_secret",
        label: "API Secret",
        secret: true,
        required: true,
        kind: CredentialKind::Text,
        min: None,
        max: None,
        forbidden: &[],
        hint: Some("创建 API Key 时显示一次的密钥（含 ondoApiSecret_ 前缀）"),
    },
];

impl OndoPerpsVenue {
    pub fn build_private(
        &self,
        creds: &serde_json::Value,
        cfg: PrivateVenueConfig,
    ) -> Result<Arc<dyn PrivateVenue>, String> {
        let key_id = creds
            .get("api_key_id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "保存的凭证缺少 API Key ID".to_string())?;
        let secret = creds
            .get("api_secret")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "保存的凭证缺少 API Secret".to_string())?;
        let signer = Arc::new(OndoPerpsSigner::new(key_id, secret)?);
        Ok(Arc::new(OndoPerpsAdapter::new(
            self.id(),
            cfg.account_id,
            signer,
            cfg.events_tx,
        )))
    }
}

impl VenueMeta for OndoPerpsVenue {
    fn id(&self) -> &'static str {
        "ondoperps"
    }

    fn display_name(&self) -> &'static str {
        "Ondo Perps"
    }

    fn credentials(&self) -> &'static [CredentialField] {
        ONDOPERPS_FIELDS
    }

    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            trading: true,
            trigger_orders: true,
            account_ws: true,
            set_leverage: true,
            ws_trading: false,
            isolated_margin_only: false,
            max_orders_per_min: None,
        }
    }

    fn validate_credentials(
        &self,
        creds: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<String, String> {
        let key_id = require_str(creds, "api_key_id", "API Key ID")?;
        let secret = require_str(creds, "api_secret", "API Secret")?;
        OndoPerpsSigner::new(&key_id, &secret)?;
        Ok(sign::mask_key_id(&key_id))
    }
}

#[async_trait]
impl PublicVenue for OndoPerpsVenue {
    async fn fetch_catalog(&self) -> VenueResult<Vec<MarketInfo>> {
        let http = crate::transport::shared_http_client();
        catalog::fetch_ondoperps(&http).await
    }

    async fn fetch_quotes(&self) -> VenueResult<Vec<QuoteUpdate>> {
        let http = crate::transport::shared_http_client();
        catalog::fetch_ondoperps_quotes(&http).await
    }

    fn stream_plan(&self, symbol: &str, _market_id: Option<u64>) -> VenueResult<StreamPlan> {
        Ok(stream::stream_plan(symbol))
    }

    async fn enrich_market(&self, row: &mut MarketInfo) -> VenueResult<()> {
        if row.bid_px.is_some() && row.ask_px.is_some() {
            return Ok(());
        }
        let http = crate::transport::shared_http_client();
        let (bid, ask) = catalog::fetch_ondoperps_bbo(&http, &row.symbol).await?;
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

    fn creds(v: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
        v.as_object().expect("object").clone()
    }

    #[test]
    fn validate_credentials_requires_key_id_and_secret() {
        let ok = creds(serde_json::json!({
            "api_key_id": "ondoKeyId_1234567890abcd",
            "api_secret": "ondoApiSecret_supersecret"
        }));
        let masked = ONDOPERPS.validate_credentials(&ok).unwrap();
        assert_eq!(masked, "ondoKeyId_12…abcd");

        let missing_secret = creds(serde_json::json!({
            "api_key_id": "ondoKeyId_1234567890abcd"
        }));
        assert!(ONDOPERPS.validate_credentials(&missing_secret).is_err());

        let empty = creds(serde_json::json!({}));
        assert!(ONDOPERPS.validate_credentials(&empty).is_err());
    }
}
