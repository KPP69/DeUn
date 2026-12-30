//! One venue, one directory: the registry every exchange plugs into.
//! Adding an exchange is one new directory + one line in [`all()`].
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;

use crate::bus::EventBus;
use crate::core::error::{VenueError, VenueResult};
use crate::core::market::MarketInfo;
use crate::core::types::{
    AccountLive, FundingPayment, Order, OrderInfo, OrderRequest, TradeInfo,
};
use crate::reconcile::ReconcileState;

pub mod arch;
pub mod arcus;
pub mod common;
pub mod hyperliquid;
pub mod lighter;
pub mod popdex;

/// Capabilities a venue supports, exposed to both backend routing and
/// the frontend schema.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct VenueCapabilities {
    pub trading: bool,
    pub trigger_orders: bool,
    /// True when native TP/SL trigger orders support limit execution (`trigger_is_market == false`).
    pub trigger_limit_orders: bool,
    pub account_ws: bool,
    pub set_leverage: bool,
    /// True when the venue supports submitting orders/cancels over private WS RPC.
    pub ws_trading: bool,
    /// True when the venue only operates in isolated margin mode (e.g. Entropy HIP-3).
    pub isolated_margin_only: bool,
    /// True when the venue supports ALO / Post-Only passive limit orders.
    pub post_only_orders: bool,
    /// True when the venue supports fast low-latency cancel/replace (false for ~300ms batch venues like Lighter).
    #[serde(default)]
    pub fast_cancel: bool,
    /// True when the venue supports native atomic order modification (cancel+replace in one call).
    #[serde(default)]
    pub native_modify: bool,
    /// True when the venue supports native order TTL / `expiresAfter` on entry orders.
    #[serde(default)]
    pub order_ttl: bool,
    /// True when position TP/SL must be submitted atomically as a 2-order pair (Arcus).
    pub atomic_tpsl_pair: bool,
    /// True when the venue reports native `liquidation_price` on positions.
    pub native_liquidation_price: bool,
    /// True when the venue exposes a dedicated server-time REST endpoint.
    pub server_time_endpoint: bool,
    /// Worst-price slippage buffer (bps) applied to market trigger (TP/SL) orders.
    pub market_trigger_slippage_bps: i32,
    /// Max concurrent positionTpsl groups per market (0 = unlimited / independent triggers).
    pub max_position_tpsl_groups: i32,
}

/// One credential field, shared by the frontend form and the backend
/// check (v3 §1.1): a venue declares its fields once, both sides read
/// the same definition.
#[derive(Clone, Copy, Debug)]
pub struct CredentialField {
    /// Key in the credential JSON object (e.g. "wallet_address").
    pub key: &'static str,
    /// Label the frontend form shows for the field.
    pub label: &'static str,
    /// Secret input: masked in the form, never echoed or logged.
    pub secret: bool,
    /// Must be present to connect.
    pub required: bool,
    /// Numeric input (account / API key index): bounds the frontend
    /// form and the backend check share. `None` bounds are open.
    pub kind: CredentialKind,
    pub min: Option<i64>,
    pub max: Option<i64>,
    /// Reserved values inside the range (RH Lighter: 157).
    pub forbidden: &'static [i64],
    /// Short help the form shows under the field, if any.
    pub hint: Option<&'static str>,
}

/// A credential field's input kind: free text or a bounded integer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CredentialKind {
    Text,
    Number,
}

/// Which numeric bound a value broke: range first, then reserved
/// (RH 157 is in range, so it reports `Forbidden`, not a range error).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumberViolation {
    BelowMin,
    AboveMax,
    Forbidden,
}

/// Check one numeric field value against its declared bounds.
/// Returns the first violation, or `None` when the value is valid.
/// Venues that share an underlying order-id space (e.g. Hyperliquid + Entropy HIP-3,
/// Lighter + RH Lighter) map to the same namespace; unrelated venues stay isolated.
#[inline]
pub fn oid_namespace(exchange_id: &str) -> &str {
    if exchange_id.eq_ignore_ascii_case("entropy") {
        "hyperliquid"
    } else if exchange_id.eq_ignore_ascii_case("rh_lighter") {
        "lighter"
    } else {
        exchange_id
    }
}

pub fn check_number_bounds(value: i64, field: &CredentialField) -> Option<NumberViolation> {
    if field.kind != CredentialKind::Number {
        return None;
    }
    if let Some(min) = field.min {
        if value < min {
            return Some(NumberViolation::BelowMin);
        }
    }
    if let Some(max) = field.max {
        if value > max {
            return Some(NumberViolation::AboveMax);
        }
    }
    if field.forbidden.contains(&value) {
        return Some(NumberViolation::Forbidden);
    }
    None
}

/// Shared runtime handles passed to `Venue::build` when constructing an adapter.
#[derive(Clone)]
pub struct VenueCtx {
    pub account_id: String,
    pub bus: EventBus,
    pub live: Arc<RwLock<HashMap<String, AccountLive>>>,
    pub reconcile: Arc<ReconcileState>,
    pub orders: Arc<crate::store::orders::OrderStore>,
    /// D10: the account WS applies fills through the sync manager
    /// (one position writer — the adapter never mutates positions
    /// itself).
    pub sync: Arc<crate::market::sync::SyncManager>,
    /// Shared market catalog (avoids redundant per-adapter `/orderBooks` fetches).
    pub catalog: Arc<crate::market::catalog::MarketCatalog>,
}

/// One exchange, behind one interface (v3 §1.1).
#[async_trait]
pub trait Venue: Send + Sync {
    /// Stable id: hyperliquid / lighter / lighter_robinhood / entropy / arcus / arch / popdex.
    fn id(&self) -> &'static str;
    /// Display name for the account form and the tables; defaults
    /// to the id, a venue overrides it when the two differ.
    fn display_name(&self) -> &'static str {
        self.id()
    }
    /// One-line note shown under the exchange selector, if any.
    fn note(&self) -> Option<&'static str> {
        None
    }
    /// Optional wire symbol prefix for native symbol resolution (e.g. `"io:"` for Entropy).
    fn symbol_prefix(&self) -> Option<&'static str> {
        None
    }
    /// Credential fields (frontend form and backend check share them).
    fn credentials(&self) -> &'static [CredentialField];
    /// Validate a credential set and derive the masked identifier
    /// stored in SQLite. Error messages name fields, never values.
    fn validate_credentials(
        &self,
        creds: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<String, String>;
    /// Capabilities this venue exposes (trading, trigger orders,
    /// account WS, set_leverage). Defaults to all false.
    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities::default()
    }
    /// Generate a fresh client order ID compatible with this venue's length/charset rules.
    fn generate_cloid(&self) -> String {
        crate::venues::hyperliquid::signing::generate_cloid()
    }
    /// True when the venue only publishes top-of-book BBO quotes with a
    /// placeholder size (no real L2 depth ladder).
    fn bbo_only_book(&self) -> bool {
        false
    }
    /// Per-exchange sliding 60-second active order budget (opening/adding only).
    fn order_rate_limit_per_min(&self) -> usize {
        60
    }
    /// Declared private WS + REST takeover transport profile; defaults to [`common::WsTransportProfile::STANDARD`].
    fn transport_profile(&self) -> common::WsTransportProfile {
        common::WsTransportProfile::STANDARD
    }
    /// Shared multiplexed public order-book WS `(StreamKind, url)` for this venue.
    fn mux_endpoint(&self) -> Option<(crate::core::stream_kind::StreamKind, &'static str)> {
        None
    }
    /// Validate the credentials and build a connected account's
    /// runtime handle.
    fn build(
        &self,
        creds: &serde_json::Value,
        ctx: &VenueCtx,
    ) -> Result<Arc<dyn ExchangeAdapter>, String>;
    /// Fetch this venue's market catalog.
    async fn catalog(&self, http: &reqwest::Client) -> Result<Vec<MarketInfo>, String>;
    /// Batch quote refresh (PR-B1): one call returning the live quote
    /// fields for the venue's symbols (mark, funding, OI, 24h change —
    /// never bid/ask, which come only from WS). Default: unsupported —
    /// the venue's rows keep their catalog-time quotes until the next
    /// bulk refresh. A venue whose batch quote endpoint is the same
    /// response as its bulk fetch maps its rows through
    /// [`MarketInfo::to_quote_update`].
    async fn fetch_quotes(
        &self,
        http: &reqwest::Client,
    ) -> Result<Vec<crate::core::market::QuoteUpdate>, String> {
        let _ = http;
        Err("该所不支持批量报价刷新".to_string())
    }
    /// Fill the per-symbol gaps the bulk catalog cannot provide
    /// (e.g. true BBO for HL/Entropy).
    /// Default: no-op — a venue whose bulk rows are already
    /// complete does nothing.
    async fn enrich(&self, http: &reqwest::Client, row: &mut MarketInfo) -> Result<(), String> {
        let _ = (http, row);
        Ok(())
    }
    /// Conservative default `(taker, maker)` fee fractions used when an account has no custom
    /// fee tier configured, preventing silent zero-fee distortion in strategy EV calculations.
    fn default_fees(&self) -> (f64, f64) {
        (0.00050, 0.00020)
    }
    /// Fetch exchange server epoch milliseconds (dedicated time endpoint or HTTP `Date` header).
    async fn fetch_server_time_ms(&self, http: &reqwest::Client) -> Result<i64, String> {
        let _ = http;
        Err("fetch_server_time_ms unsupported".to_string())
    }
}

/// Unified exchange contract, implemented by the 7 canonical venue adapters
/// (Hyperliquid / Lighter / RH Lighter / Entropy / Arcus / Arch / PopDEX).
/// No mock adapter remains: every number the app shows comes from a real exchange read.
#[async_trait]
pub trait ExchangeAdapter: Send + Sync {
    fn id(&self) -> &str;
    fn name(&self) -> &str;
    async fn connect(&self) -> VenueResult<()>;
    async fn disconnect(&self) -> VenueResult<()>;
    async fn get_open_orders(&self, account_id: &str) -> VenueResult<Vec<Order>>;
    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order>;
    /// Atomically place a paired `(SL, TP)` position protection group on venues
    /// where `capabilities().atomic_tpsl_pair == true`.
    async fn place_tpsl_pair(
        &self,
        sl: OrderRequest,
        tp: OrderRequest,
    ) -> VenueResult<(Order, Order)> {
        let _ = (sl, tp);
        Err(VenueError::Unsupported("place_tpsl_pair"))
    }
    /// Cancel one order. `order_id` is the exchange oid, or a cloid
    /// (`0x…`); `symbol` is needed to resolve the asset index.
    /// `Ok(())` means the exchange confirmed the cancel. A definite
    /// rejection (already filled / already canceled / never placed)
    /// is `Err(Rejected { .. })`: it proves the cancel was not sent
    /// (v3 §2.1 `pre_send`), so the caller reports it instead of
    /// querying — the record refreshes on the next open-orders poll.
    /// A send whose outcome is unknown is `Err(UnknownOutcome(..))`
    /// — the caller must query as well.
    async fn cancel_order(&self, account_id: &str, order_id: &str, symbol: &str)
        -> VenueResult<()>;
    /// Atomically modify an existing resting order (price/quantity) when
    /// `capabilities().native_modify == true`. Default: unsupported.
    async fn modify_order(
        &self,
        _account_id: &str,
        _order_id: &str,
        _req: OrderRequest,
    ) -> VenueResult<Order> {
        Err(VenueError::Unsupported("modify_order"))
    }
    /// Authoritative order state by cloid (orderStatus + fills).
    /// `Err(Rejected { msg, .. })` with `msg == UNKNOWN_OID` means
    /// the exchange has no such order — the caller keeps the order
    /// Unresolved, it does NOT mean the order was never placed.
    /// Default: the exchange does not support ordering yet.
    async fn query_order_by_cloid(
        &self,
        _account_id: &str,
        _cloid: &str,
    ) -> VenueResult<OrderInfo> {
        Err(VenueError::unsupported("查询订单"))
    }
    /// Authoritative order state by numeric exchange oid
    /// (orderStatus). Same `unknownOid` contract as
    /// `query_order_by_cloid` (a `Rejected` whose `msg` is the
    /// `UNKNOWN_OID` constant). This is a separate method on purpose:
    /// the `oid` field must be posted as a JSON **number** — a
    /// decimal oid sent as a string is rejected by the exchange with
    /// "Failed to deserialize the JSON body into the target type"
    /// (verified live 2026-11-26), so the two id forms must never
    /// share one code path. Default: the exchange does not support
    /// ordering yet.
    async fn query_order_by_oid(&self, _account_id: &str, _oid: u64) -> VenueResult<OrderInfo> {
        Err(VenueError::unsupported("查询订单"))
    }
    /// Fills of one order, by cloid (userFillsByTime matched by oid).
    /// Default: the exchange does not support ordering yet.
    async fn query_fills(&self, _account_id: &str, _cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        Err(VenueError::unsupported("查询成交"))
    }
    /// Realized funding payments for `symbol` with `ts_ms >= since_ms`.
    /// Default: unsupported (callers fall back safely to local accrual).
    async fn query_funding_payments(
        &self,
        _account_id: &str,
        _symbol: &str,
        _since_ms: i64,
    ) -> VenueResult<Vec<FundingPayment>> {
        Err(VenueError::Unsupported("query_funding_payments"))
    }
    /// Set leverage for one symbol. Default: unsupported.
    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> VenueResult<()> {
        Err(VenueError::Unsupported("set_leverage"))
    }
    /// True when `symbol` on this venue is isolated-only (Entropy HIP-3 or
    /// Hyperliquid main-dex `onlyIsolated` coins) (N36/N37).
    async fn is_isolated_symbol(&self, _symbol: &str) -> bool {
        false
    }
    /// Add (`delta_usd > 0`) or remove (`delta_usd < 0`) isolated margin on an
    /// open isolated position (Hyperliquid/Entropy `updateIsolatedMargin`) (N37).
    async fn update_isolated_margin(
        &self,
        _symbol: &str,
        _is_buy: bool,
        _delta_usd: f64,
    ) -> VenueResult<()> {
        Ok(())
    }
    /// Long-running read loop (WS + REST polling). Default is a no-op; real
    /// adapters override it. The caller spawns it once after connect().
    async fn run(&self) {}

    /// True when this adapter supports sending order/cancel writes over its
    /// private WebSocket RPC channel (driven by `VenueCapabilities::ws_trading`).
    fn supports_ws_trading(&self) -> bool {
        false
    }

    /// True while this adapter's account WS is live (socket up and
    /// frames flowing): the execution layer must NOT apply local fill
    /// estimates to positions then — the WS full snapshot carries
    /// every fill, and applying both would double-count. Default
    /// false: venues without an account WS keep the
    /// local estimate.
    fn ws_healthy(&self) -> bool {
        false
    }
    /// Whether this venue's private WS pushes authoritative position snapshots.
    /// Venues whose private WS only streams order/fill events (e.g. Arch) return
    /// `false` so fills still update local positions and bypass the 5s REST grace hold.
    fn ws_pushes_position_snapshots(&self) -> bool {
        true
    }

    /// True while this adapter's account data is degraded (WS down or
    /// silent): REST is the fallback. Default false: venues without
    /// an account WS are never "WS-degraded".
    fn ws_degraded(&self) -> bool {
        false
    }

    /// Wake the poll loop for an immediate account sync (position
    /// reconciliation). Default is a no-op; adapters with a REST loop
    /// override it to notify their loop.
    fn wake_sync(&self) {}

    /// Signal the private account WebSocket loop to close its current socket
    /// and reconnect immediately (e.g. after a proxy configuration change).
    /// Default is a no-op; adapters with a private WS override it.
    fn trigger_ws_reconnect(&self) {}

    /// Query authoritative positions directly from the exchange REST API
    /// (bypassing local WS cache). Returns `Ok(None)` only for unit-test
    /// stubs without a REST endpoint; real venue adapters MUST override this.
    async fn fetch_positions_rest(&self) -> Result<Option<Vec<crate::core::types::LivePosition>>, String> {
        Ok(None)
    }
}

/// The registry: adding a venue is one directory + one line here.
/// Registered venues: Hyperliquid, Lighter, RH Lighter, Entropy, Arcus, Arch, PopDEX.
pub fn all() -> &'static [&'static dyn Venue] {
    static ALL: [&'static dyn Venue; 7] = [
        &hyperliquid::HYPERLIQUID,
        &lighter::LIGHTER,
        &lighter::LIGHTER_ROBINHOOD,
        &hyperliquid::ENTROPY,
        &arcus::ARCUS,
        &arch::ARCH,
        &popdex::POPDEX,
    ];
    &ALL
}

/// Lookup a registered venue by its exact `exchange_id`.
pub fn by_id(id: &str) -> Option<&'static dyn Venue> {
    all().iter().copied().find(|v| v.id() == id)
}

/// One credential field as the frontend form sees it:
/// the wire shape of [`CredentialField`]. The form renders exactly
/// this — field order, required flag, number bounds, forbidden
/// values and hints all come from the registry, never from a
/// frontend table.
#[derive(serde::Serialize, Debug)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct VenueSchemaField {
    pub key: &'static str,
    pub label: &'static str,
    /// "text" | "password" | "number": secret fields are passwords,
    /// numeric fields are numbers, everything else is text.
    pub kind: &'static str,
    pub required: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(test, ts(type = "number | null"))]
    pub min: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(test, ts(type = "number | null"))]
    pub max: Option<i64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[cfg_attr(test, ts(type = "Array<number>"))]
    pub forbidden: Vec<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<&'static str>,
}

/// One venue as the account form sees it.
#[derive(serde::Serialize, Debug)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct VenueSchema {
    pub id: &'static str,
    pub name: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol_prefix: Option<&'static str>,
    pub capabilities: VenueCapabilities,
    pub fields: Vec<VenueSchemaField>,
}

/// The whole form definition, straight from the registry: adding a
/// field to a venue's `credentials()` (or removing one) changes
/// what the frontend renders with zero frontend edits — the mapping
/// below is 1:1, there is no other source.
/// Returns true when `exchange_id` only publishes top-of-book BBO quotes (no L2 depth).
pub fn is_bbo_only_book(exchange_id: &str) -> bool {
    all().iter().any(|v| v.id().eq_ignore_ascii_case(exchange_id) && v.bbo_only_book())
}

pub fn venue_schemas() -> Vec<VenueSchema> {
    all()
        .iter()
        .map(|v| VenueSchema {
            id: v.id(),
            name: v.display_name(),
            note: v.note(),
            symbol_prefix: v.symbol_prefix(),
            capabilities: v.capabilities(),
            fields: v
                .credentials()
                .iter()
                .map(|f| VenueSchemaField {
                    key: f.key,
                    label: f.label,
                    kind: if f.secret {
                        "password"
                    } else if f.kind == CredentialKind::Number {
                        "number"
                    } else {
                        "text"
                    },
                    required: f.required,
                    min: f.min,
                    max: f.max,
                    forbidden: f.forbidden.to_vec(),
                    hint: f.hint,
                })
                .collect(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_lists_the_moved_venues() {
        // All seven venues are registered in canonical display order.
        let ids: Vec<&str> = all().iter().map(|v| v.id()).collect();
        assert_eq!(
            ids,
            [
                "hyperliquid",
                "lighter",
                "lighter_robinhood",
                "entropy",
                "arcus",
                "arch",
                "popdex",
            ]
        );
        let mut visited = 0;
        for venue in all() {
            let _ = venue.credentials();
            visited += 1;
        }
        assert_eq!(visited, 7);
    }

    #[test]
    fn venue_schemas_mirror_the_registry() {
        // The schema is a 1:1 projection of the
        // registry — ids in registry order, every field key present
        // in the same order, nothing invented, nothing dropped. A
        // field added to (or removed from) a venue's credentials()
        // flows to the frontend with no other change.
        let schemas = venue_schemas();
        assert_eq!(schemas.len(), 7);
        for (schema, venue) in schemas.iter().zip(all().iter()) {
            assert_eq!(schema.id, venue.id());
            assert_eq!(schema.name, venue.display_name());
            assert_eq!(schema.note, venue.note());
            let keys: Vec<&str> = schema.fields.iter().map(|f| f.key).collect();
            let want: Vec<&str> = venue.credentials().iter().map(|f| f.key).collect();
            assert_eq!(
                keys, want,
                "schema fields must equal credentials() for {}",
                schema.id
            );
        }
        // Spot checks on the values the form depends on.
        let rh = &schemas[2];
        assert_eq!(rh.id, "lighter_robinhood");
        assert_eq!(rh.name, "RH Lighter");
        let idx = rh.fields.iter().find(|f| f.key == "api_key_index").unwrap();
        assert_eq!(idx.kind, "number");
        assert_eq!(idx.min, Some(4));
        assert_eq!(idx.max, Some(254));
        assert_eq!(idx.forbidden, vec![157]);
        assert!(idx.hint.unwrap().contains("157"));
        let entropy = &schemas[3];
        assert_eq!(entropy.id, "entropy");
        assert_eq!(entropy.note, Some("复用 Hyperliquid HIP-3 接入模式"));
        // The wire shape is exactly what the frontend types expect.
        let v = serde_json::to_value(&schemas).unwrap();
        let first = &v[0];
        assert_eq!(first["id"], "hyperliquid");
        assert_eq!(first["name"], "Hyperliquid");
        assert_eq!(first["fields"][1]["kind"], "password");
        assert!(first.get("note").is_none() || first["note"].is_null());
        // All seven venues support trading; the Strategy page filters its
        // exchange dropdown on `capabilities.trading`.
        assert!(schemas.iter().all(|s| s.capabilities.trading));
        assert_eq!(v[1]["capabilities"]["trading"], true);
        assert_eq!(v[2]["capabilities"]["trading"], true);
        assert_eq!(v[0]["capabilities"]["trading"], true);
        assert_eq!(v[0]["capabilities"]["triggerOrders"], true);
        assert_eq!(v[0]["capabilities"]["accountWs"], true);
        assert_eq!(v[0]["capabilities"]["setLeverage"], true);
        assert_eq!(v[2]["capabilities"]["trading"], true);
        assert_eq!(v[2]["capabilities"]["triggerOrders"], true);
        assert_eq!(v[2]["capabilities"]["accountWs"], true);
        assert_eq!(v[2]["capabilities"]["setLeverage"], true);
        assert!(schemas.iter().all(|s| s.capabilities.trading
            && s.capabilities.trigger_orders
            && s.capabilities.account_ws
            && s.capabilities.set_leverage));
    }

    #[test]
    fn all_venues_satisfy_ws_transport_invariants() {
        let bus = EventBus::new(16);
        let ctx = VenueCtx {
            account_id: "test-acct".to_string(),
            bus: bus.clone(),
            live: Arc::new(RwLock::new(HashMap::new())),
            reconcile: Arc::new(ReconcileState::new()),
            orders: Arc::new(crate::store::orders::OrderStore::new()),
            sync: Arc::new(crate::market::sync::SyncManager::new()),
            catalog: Arc::new(crate::market::catalog::MarketCatalog::new(bus)),
        };
        for venue in all() {
            let profile = venue.transport_profile();
            assert!(
                profile.validate().is_ok(),
                "venue `{}` violates WsTransportProfile invariants: {:?}",
                venue.id(),
                profile.validate()
            );
            let base = common::VenueBase::from_venue(*venue, &ctx);
            assert_eq!(base.transport, profile, "venue `{}` transport mismatch", venue.id());
            {
                let ws_state = base.ws_state.lock().unwrap();
                assert_eq!(
                    ws_state.degraded_after, profile.degraded_after,
                    "venue `{}` ws_state.degraded_after mismatch",
                    venue.id()
                );
                assert_eq!(
                    ws_state.silence_disconnect, profile.silence_disconnect,
                    "venue `{}` ws_state.silence_disconnect mismatch",
                    venue.id()
                );
            }
            let loop_ctx = crate::reconcile::AccountReconcileLoop::from_base(&base);
            assert_eq!(
                loop_ctx.poll_interval, profile.degraded_poll_interval,
                "venue `{}` poll_interval mismatch",
                venue.id()
            );
            assert_eq!(
                loop_ctx.healthy_active_poll, profile.healthy_active_poll,
                "venue `{}` healthy_active_poll mismatch",
                venue.id()
            );
            assert_eq!(
                loop_ctx.healthy_idle_poll, profile.healthy_idle_poll,
                "venue `{}` healthy_idle_poll mismatch",
                venue.id()
            );
        }
    }
}
