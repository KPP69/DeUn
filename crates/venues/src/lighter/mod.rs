//! Lighter & RH Lighter venue driver.
//!
//! One implementation, two registry entries (`LIGHTER` mainnet chain 304 / USDC
//! and `LIGHTER_ROBINHOOD` chain 466324 / USDG), differing purely by
//! [`LighterNetwork`]. Signs all L2 transactions and private auth tokens
//! natively in pure Rust (zero external DLL).

pub mod account_ws;
pub mod catalog;
pub mod order;
pub mod rest;
pub mod sign;
pub mod stream;

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use deun_core::{
    CredentialField, CredentialKind, LivePosition, MarketInfo, NumberViolation, PrivateVenue,
    PublicVenue, QuoteUpdate, StreamPlan, VenueCapabilities, VenueMeta, VenueResult,
    check_number_bounds,
};

use self::order::MarketPrecision;
use self::sign::LighterSigner;
use crate::common::{AccountWsState, CoolDown, WsRpcHub, require_str};
use crate::{PrivateEventTx, PrivateVenueConfig};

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

    pub fn chain_id(&self) -> u32 {
        match self {
            LighterNetwork::Mainnet => 304,
            LighterNetwork::Robinhood => 466_324,
        }
    }

    pub fn currency(&self) -> &'static str {
        match self {
            LighterNetwork::Mainnet => "USDC",
            LighterNetwork::Robinhood => "USDG",
        }
    }
}

/// Last account snapshot published as `AccountLive`.
#[derive(Clone, Default)]
pub(crate) struct Snapshot {
    pub(crate) equity: f64,
    pub(crate) available: f64,
    pub(crate) pnl: Option<f64>,
    pub(crate) positions: Vec<LivePosition>,
}

pub struct LighterAdapter {
    pub(crate) id: String,
    pub(crate) network: LighterNetwork,
    pub(crate) account_index: u64,
    pub(crate) api_key_index: u8,
    pub(crate) signer: Arc<LighterSigner>,
    pub(crate) account_id: String,
    pub(crate) http: reqwest::Client,
    pub(crate) events_tx: PrivateEventTx,
    pub(crate) running: Arc<AtomicBool>,
    pub(crate) symbols: Mutex<HashMap<u64, String>>,
    pub(crate) snapshot: Mutex<Snapshot>,
    pub(crate) empty_pos_streak: Mutex<u8>,
    pub(crate) rest_ok: AtomicBool,
    pub(crate) last_error: Mutex<Option<String>>,
    pub(crate) last_rest_rtt: Mutex<Option<Duration>>,
    pub(crate) wake: Arc<tokio::sync::Notify>,
    pub(crate) stop: Arc<tokio::sync::Notify>,
    pub(crate) cool_down: CoolDown,
    pub(crate) precision: Mutex<HashMap<String, Arc<MarketPrecision>>>,
    pub(crate) write_lock: tokio::sync::Mutex<()>,
    pub(crate) tx_hashes: Mutex<VecDeque<(String, String)>>,
    /// Session correlation between DeUn `cloid` and Lighter `order_index`.
    pub(crate) cloid_to_oid: Mutex<HashMap<String, String>>,
    pub(crate) oid_to_cloid: Mutex<HashMap<String, String>>,
    pub(crate) ws_state: Mutex<AccountWsState>,
    pub(crate) ws_rpc: WsRpcHub,
    pub(crate) ws_rpc_seq: AtomicU64,
    pub(crate) last_poll: Mutex<Option<Instant>>,
}

impl LighterAdapter {
    pub fn new(
        id: &str,
        network: LighterNetwork,
        account_index: u64,
        api_key_index: u8,
        signer: Arc<LighterSigner>,
        account_id: String,
        events_tx: PrivateEventTx,
    ) -> Self {
        Self {
            id: id.to_string(),
            network,
            account_index,
            api_key_index,
            signer,
            account_id,
            http: crate::transport::shared_http_client(),
            events_tx,
            running: Arc::new(AtomicBool::new(false)),
            symbols: Mutex::new(HashMap::new()),
            snapshot: Mutex::new(Snapshot::default()),
            empty_pos_streak: Mutex::new(0),
            rest_ok: AtomicBool::new(false),
            last_error: Mutex::new(None),
            last_rest_rtt: Mutex::new(None),
            wake: Arc::new(tokio::sync::Notify::new()),
            stop: Arc::new(tokio::sync::Notify::new()),
            cool_down: CoolDown::new(),
            precision: Mutex::new(HashMap::new()),
            write_lock: tokio::sync::Mutex::new(()),
            tx_hashes: Mutex::new(VecDeque::new()),
            cloid_to_oid: Mutex::new(HashMap::new()),
            oid_to_cloid: Mutex::new(HashMap::new()),
            ws_state: Mutex::new(AccountWsState::new(
                account_ws::LIGHTER_DEGRADED_AFTER,
                account_ws::LIGHTER_SILENCE_DISCONNECT,
            )),
            ws_rpc: WsRpcHub::new(),
            ws_rpc_seq: AtomicU64::new(1),
            last_poll: Mutex::new(None),
        }
    }

    pub(crate) fn remember_oid(&self, cloid: &str, oid: &str) {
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

fn require_index(
    creds: &serde_json::Map<String, serde_json::Value>,
    key: &str,
    label: &str,
) -> Result<i64, String> {
    let Some(v) = creds.get(key) else {
        return Err(format!("缺少必填项：{label}"));
    };
    if let Some(n) = v.as_i64() {
        return Ok(n);
    }
    if let Some(s) = v.as_str()
        && let Ok(n) = s.trim().parse::<i64>()
    {
        return Ok(n);
    }
    Err(format!("{label} 须为整数"))
}

impl LighterVenue {
    pub fn build_private(
        &self,
        creds: &serde_json::Value,
        cfg: PrivateVenueConfig,
    ) -> Result<Arc<dyn PrivateVenue>, String> {
        let map = creds
            .as_object()
            .ok_or_else(|| "保存的凭证格式无效".to_string())?;
        let index = require_index(map, "account_index", "Account Index")?;
        if index < 1 {
            return Err("Account Index 须大于等于 1".to_string());
        }
        let api_key_index = require_index(map, "api_key_index", "API Key Index")?;
        if !(4..=254).contains(&api_key_index) {
            return Err("API Key Index 须在 4–254 之间".to_string());
        }
        let api_key = require_str(map, "api_key_private_key", "API Key 私钥")?;
        let signer = Arc::new(LighterSigner::new(
            self.network.chain_id(),
            api_key_index as u8,
            index,
            &api_key,
        )?);
        Ok(Arc::new(LighterAdapter::new(
            self.id,
            self.network,
            index as u64,
            api_key_index as u8,
            signer,
            cfg.account_id,
            cfg.events_tx,
        )))
    }
}

impl VenueMeta for LighterVenue {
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
            account_ws: true,
            set_leverage: true,
            ws_trading: true,
            isolated_margin_only: false,
            max_orders_per_min: None,
        }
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
        let fields = self.credentials();
        let account_index = require_index(creds, "account_index", "Account Index")?;
        if let Some(v) = check_number_bounds(account_index, &fields[0]) {
            return Err(match v {
                NumberViolation::BelowMin => "Account Index 须大于等于 1".to_string(),
                _ => "Account Index 无效".to_string(),
            });
        }
        let api_key_index = require_index(creds, "api_key_index", "API Key Index")?;
        if let Some(v) = check_number_bounds(api_key_index, &fields[1]) {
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
        require_str(creds, "api_key_private_key", "API Key 私钥")?;
        Ok(format!(
            "Account #{account_index} · API key #{api_key_index}"
        ))
    }
}

#[async_trait]
impl PublicVenue for LighterVenue {
    async fn fetch_catalog(&self) -> VenueResult<Vec<MarketInfo>> {
        let http = crate::transport::shared_http_client();
        catalog::fetch_lighter(&http, self.network).await
    }

    async fn fetch_quotes(&self) -> VenueResult<Vec<QuoteUpdate>> {
        let http = crate::transport::shared_http_client();
        let rows = catalog::fetch_lighter(&http, self.network).await?;
        Ok(rows.iter().map(MarketInfo::to_quote_update).collect())
    }

    fn stream_plan(&self, symbol: &str, market_id: Option<u64>) -> VenueResult<StreamPlan> {
        stream::stream_plan(symbol, self.network, market_id)
    }

    async fn enrich_market(&self, row: &mut MarketInfo) -> VenueResult<()> {
        let Some(mid) = row.market_id else {
            return Ok(());
        };
        let http = crate::transport::shared_http_client();
        let (bid, ask) = catalog::fetch_lighter_book_orders(&http, self.network, mid).await?;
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
    fn validate_enforces_numeric_bounds_and_rh_157() {
        let base = |idx: i64| {
            map(serde_json::json!({
                "account_index": 1,
                "api_key_index": idx,
                "api_key_private_key": "0xkey"
            }))
        };
        assert!(LIGHTER.validate_credentials(&base(3)).is_err());
        assert!(LIGHTER.validate_credentials(&base(255)).is_err());
        assert!(LIGHTER.validate_credentials(&base(4)).is_ok());
        assert!(LIGHTER.validate_credentials(&base(254)).is_ok());

        let err = LIGHTER_ROBINHOOD.validate_credentials(&base(157)).unwrap_err();
        assert!(err.contains("157"), "{err}");
        assert!(LIGHTER_ROBINHOOD.validate_credentials(&base(156)).is_ok());
        assert!(LIGHTER_ROBINHOOD.validate_credentials(&base(158)).is_ok());
    }
}
