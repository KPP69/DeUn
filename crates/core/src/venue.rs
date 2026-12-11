//! Standard exchange traits decoupled into static metadata ([`VenueMeta`]),
//! public market data ([`PublicVenue`]), and private trading ([`PrivateVenue`]).
//!
//! Zero network or runtime dependencies live here: concrete drivers in
//! `deun-venues` own their HTTP/WS clients internally, so upper layers and
//! unit tests can program purely against these traits.

use async_trait::async_trait;

use crate::account::LivePosition;
use crate::error::{VenueError, VenueResult};
use crate::market::{MarketInfo, QuoteUpdate, StreamKind};
use crate::order::{Order, OrderInfo, TradeInfo};
use crate::request::OrderRequest;
use crate::venue_capabilities::{
    CredentialField, VenueCapabilities, VenueSchema, VenueSchemaField,
};

/// Dial plan for subscribing to one market's public WebSocket stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamPlan {
    pub kind: StreamKind,
    pub url: String,
    /// Optional subscribe payload sent immediately after WebSocket handshake.
    pub subscribe: Option<String>,
}

/// Static descriptor for a venue: identity, capabilities, and credential rules.
pub trait VenueMeta: Send + Sync {
    /// Stable venue id (`"hyperliquid"`, `"entropy"`, `"lighter"`,
    /// `"lighter_robinhood"`, `"arcus"`, `"ondoperps"`).
    fn id(&self) -> &'static str;

    /// Display name for UI forms and tables.
    fn display_name(&self) -> &'static str {
        self.id()
    }

    /// Optional one-line note shown under the exchange selector.
    fn note(&self) -> Option<&'static str> {
        None
    }

    /// Optional wire symbol prefix (e.g. `"io:"` for Entropy).
    fn symbol_prefix(&self) -> Option<&'static str> {
        None
    }

    /// Declared capabilities and rate-limit metadata.
    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities::default()
    }

    /// Convenience helper derived from [`Self::capabilities`].
    fn supports_trading(&self) -> bool {
        self.capabilities().trading
    }

    /// Credential fields required to connect an account on this venue.
    fn credentials(&self) -> &'static [CredentialField];

    /// Validate credentials and return a masked display identifier.
    /// Error messages must name fields, never secret values.
    fn validate_credentials(
        &self,
        creds: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<String, String>;

    /// Build the frontend account-form schema directly from this descriptor.
    fn schema(&self) -> VenueSchema {
        VenueSchema {
            id: self.id(),
            name: self.display_name(),
            note: self.note(),
            symbol_prefix: self.symbol_prefix(),
            supports_trading: self.supports_trading(),
            capabilities: self.capabilities(),
            fields: self
                .credentials()
                .iter()
                .map(VenueSchemaField::from)
                .collect(),
        }
    }
}

/// Public market-data contract (no account credentials required).
///
/// Consumed by `deun-market-data` for catalog sync, batch quote refreshes,
/// per-symbol BBO enrichment, and WebSocket stream planning.
#[async_trait]
pub trait PublicVenue: VenueMeta {
    /// Fetch all tradeable markets and initial contract metadata.
    async fn fetch_catalog(&self) -> VenueResult<Vec<MarketInfo>>;

    /// Batch live quote refresh (mark, index, funding, OI, 24h change).
    async fn fetch_quotes(&self) -> VenueResult<Vec<QuoteUpdate>> {
        Err(VenueError::unsupported("批量报价刷新"))
    }

    /// Build the WebSocket dial plan for one native symbol.
    fn stream_plan(&self, symbol: &str, market_id: Option<u64>) -> VenueResult<StreamPlan>;

    /// Fill per-symbol fields that bulk catalog endpoints omit (e.g. true BBO).
    async fn enrich_market(&self, _row: &mut MarketInfo) -> VenueResult<()> {
        Ok(())
    }
}

/// Private account & order execution contract (one instance per connected account).
///
/// Consumed by `deun-execution` for placing/canceling orders, reconciliation,
/// leverage/margin management, and running the private account stream.
#[async_trait]
pub trait PrivateVenue: Send + Sync {
    fn id(&self) -> &str;
    fn name(&self) -> &str;

    async fn connect(&self) -> VenueResult<()>;
    async fn disconnect(&self) -> VenueResult<()>;

    async fn get_open_orders(&self, account_id: &str) -> VenueResult<Vec<Order>>;
    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order>;
    async fn cancel_order(
        &self,
        account_id: &str,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<()>;

    /// Query authoritative order state by `client_order_id`.
    async fn query_order_by_cloid(
        &self,
        _account_id: &str,
        _cloid: &str,
    ) -> VenueResult<OrderInfo> {
        Err(VenueError::unsupported("查询订单"))
    }

    /// Query authoritative order state by numeric exchange `oid`.
    async fn query_order_by_oid(&self, _account_id: &str, _oid: u64) -> VenueResult<OrderInfo> {
        Err(VenueError::unsupported("查询订单"))
    }

    /// Query fills associated with one order by `client_order_id`.
    async fn query_fills(&self, _account_id: &str, _cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        Err(VenueError::unsupported("查询成交"))
    }

    /// Set leverage for one symbol.
    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> VenueResult<()> {
        Err(VenueError::unsupported("set_leverage"))
    }

    /// True when `symbol` on this venue is isolated-margin-only.
    async fn is_isolated_symbol(&self, _symbol: &str) -> bool {
        false
    }

    /// Add (`delta_usd > 0`) or remove (`delta_usd < 0`) isolated margin.
    async fn update_isolated_margin(
        &self,
        _symbol: &str,
        _is_buy: bool,
        _delta_usd: f64,
    ) -> VenueResult<()> {
        Ok(())
    }

    /// Query authoritative positions directly from REST (bypassing WS cache).
    async fn fetch_positions_rest(&self) -> VenueResult<Option<Vec<LivePosition>>> {
        Ok(None)
    }

    /// True when order/cancel writes can be sent over private WS RPC.
    fn supports_ws_trading(&self) -> bool {
        false
    }

    /// True while private account WS is live and receiving frames.
    fn ws_healthy(&self) -> bool {
        false
    }

    /// True while private account WS is degraded and falling back to REST.
    fn ws_degraded(&self) -> bool {
        false
    }

    /// Wake the background sync loop for immediate account reconciliation.
    fn wake_sync(&self) {}

    /// Long-running private account sync loop (WS + REST fallback).
    async fn run(&self) {}
}
