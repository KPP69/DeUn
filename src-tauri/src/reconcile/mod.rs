//! Unified Reconciliation Center (`reconcile/`).
//!
//! Consolidates all 4 reconciliation tiers under a single module with strictly
//! unidirectional dependencies (`reconcile` -> `core` / `bus` / `store` / `market::sync` / `venues`):
//! 1. **Post-action immediate reconcile**: WS-notified short poll (`0.3s → 0.5s → 0.8s → 1.2s`)
//!    for single-order settlement + dual-leg authoritative REST position check (`NaN`-safe).
//! 2. **WS push reconcile**: post-fill 5s grace tracking & deduped fill accounting.
//! 3. **Healthy private-WS unified fallback (30s active / 120s idle)**: reconciles balances + positions +
//!    open orders + unresolved orders (`> 3s`) in one cycle per connected account.
//! 4. **Degraded/disconnected private-WS takeover (1s; Lighter 1.05s)**: polls balances +
//!    positions every tick and reconciles open orders + unresolved orders every 5 ticks (~5s).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::bus::{AppEvent, EventBus};
use crate::core::error::{VenueError, UNKNOWN_OID};
use crate::core::types::{LivePosition, OrderInfo, OrderStatus, TradeInfo};
use crate::market::sync::SyncManager;
use crate::store::orders::OrderStore;
use crate::venues::ExchangeAdapter;

/// Post-fill reconciliation grace window, in milliseconds (5s).
pub const RECONCILE_GRACE_MS: i64 = 5_000;

/// Healthy private-WS periodic unified reconciliation cadence (30s active / 120s idle):
/// reconciles balance + positions + open orders + unresolved orders together.
/// Active healthy-WS reconcile cadence when holding positions or open/unresolved orders (30s).
pub const HEALTHY_RECONCILE_ACTIVE_INTERVAL: Duration = Duration::from_secs(30);
/// Idle healthy-WS reconcile cadence when completely flat with no open/unresolved orders (120s).
pub const HEALTHY_RECONCILE_IDLE_INTERVAL: Duration = Duration::from_secs(120);

/// Independent wall-clock interval for open/unresolved order sync while private WS is degraded (8s).
/// Decoupled from `degraded_poll_interval` so slower account polls (e.g. Lighter 5s) never stretch order sync.
pub const DEGRADED_ORDERS_INTERVAL: Duration = Duration::from_secs(8);

/// Short coalesce window for `wake_sync` triggers so burst fills merge into a
/// single authoritative REST poll without waiting out the 5s periodic grace.
pub const WAKE_COALESCE: Duration = Duration::from_millis(350);

/// Per-account monotonic `Instant` watermark for snapshot/fill ordering.
///
/// Tracks the highest monotonic timestamp observed from WS position snapshots,
/// fills, or accepted REST snapshots so an in-flight REST poll started *before*
/// a newer WS event (`started < high_water`) cannot overwrite fresher state.
#[derive(Debug, Clone, Default)]
pub struct SyncWatermark {
    high_water: Option<Instant>,
}

impl SyncWatermark {
    pub fn new() -> Self {
        Self { high_water: None }
    }

    /// Advance the watermark when a fill is observed at `at`.
    pub fn note_fill(&mut self, at: Instant) {
        self.advance(at);
    }

    /// Advance the watermark when an authoritative WS position snapshot arrives at `recv`.
    pub fn note_ws_position_snapshot(&mut self, recv: Instant) {
        self.advance(recv);
    }

    /// Accept a snapshot started at `started` iff `started >= high_water`
    /// (or no watermark has been recorded yet). Advances the watermark when accepted.
    pub fn accept_snapshot(&mut self, started: Instant) -> bool {
        if let Some(hw) = self.high_water {
            if started < hw {
                return false;
            }
        }
        self.high_water = Some(started);
        true
    }

    /// Return the highest recorded watermark instant, if any.
    pub fn high_water(&self) -> Option<Instant> {
        self.high_water
    }

    fn advance(&mut self, at: Instant) {
        self.high_water = Some(match self.high_water {
            Some(prev) if prev > at => prev,
            _ => at,
        });
    }
}

/// Tracks per-account monotonic post-fill grace windows and snapshot watermarks
/// so stale REST/WS snapshots never overwrite newer account state.
pub struct ReconcileState {
    last_fill_at: Mutex<HashMap<String, Instant>>,
    last_ws_pos_at: Mutex<HashMap<String, Instant>>,
    position_notify: Mutex<HashMap<String, Arc<tokio::sync::Notify>>>,
    watermarks: Mutex<HashMap<String, SyncWatermark>>,
}

impl ReconcileState {
    pub fn new() -> Self {
        Self {
            last_fill_at: Mutex::new(HashMap::new()),
            last_ws_pos_at: Mutex::new(HashMap::new()),
            position_notify: Mutex::new(HashMap::new()),
            watermarks: Mutex::new(HashMap::new()),
        }
    }

    /// Return (or create) a per-account `Notify` woken whenever a WS position
    /// snapshot or live fill is recorded, enabling zero-sleep event-driven sync.
    pub fn position_notifier(&self, account_id: &str) -> Arc<tokio::sync::Notify> {
        crate::core::util::lock_recover(&self.position_notify)
            .entry(account_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Notify::new()))
            .clone()
    }

    fn wake_position_notifier(&self, account_id: &str) {
        if let Some(n) = crate::core::util::lock_recover(&self.position_notify)
            .get(account_id)
            .cloned()
        {
            n.notify_waiters();
        }
    }

    /// Record receipt of an authoritative WS position snapshot for `account_id`.
    pub fn note_ws_position_snapshot(&self, account_id: &str, recv: Instant) {
        {
            let mut map = crate::core::util::lock_recover(&self.last_ws_pos_at);
            map.entry(account_id.to_string())
                .and_modify(|prev| {
                    if recv > *prev {
                        *prev = recv;
                    }
                })
                .or_insert(recv);
        }
        crate::core::util::lock_recover(&self.watermarks)
            .entry(account_id.to_string())
            .or_default()
            .note_ws_position_snapshot(recv);
        self.wake_position_notifier(account_id);
    }

    /// True if a WS position snapshot arrived strictly after the latest recorded fill
    /// (or if no fill is currently recorded), meaning WS already reflects post-fill state.
    pub fn has_ws_position_after_last_fill(&self, account_id: &str) -> bool {
        let last_fill = crate::core::util::lock_recover(&self.last_fill_at)
            .get(account_id)
            .copied();
        let Some(fill_at) = last_fill else {
            return true;
        };
        crate::core::util::lock_recover(&self.last_ws_pos_at)
            .get(account_id)
            .copied()
            .is_some_and(|ws_at| ws_at > fill_at)
    }

    /// Return the latest fill timestamp recorded for `account_id`, if any.
    pub fn last_fill_at(&self, account_id: &str) -> Option<Instant> {
        crate::core::util::lock_recover(&self.last_fill_at)
            .get(account_id)
            .copied()
    }

    /// Accept a snapshot started at `started` for `account_id` iff
    /// `started >= high_water` (i.e. no newer fill or WS snapshot landed after
    /// the request began).
    pub fn accept_snapshot(&self, account_id: &str, started: Instant) -> bool {
        crate::core::util::lock_recover(&self.watermarks)
            .entry(account_id.to_string())
            .or_default()
            .accept_snapshot(started)
    }

    /// Return the current highest watermark instant for `account_id`, if any.
    pub fn last_watermark(&self, account_id: &str) -> Option<Instant> {
        crate::core::util::lock_recover(&self.watermarks)
            .get(account_id)
            .and_then(SyncWatermark::high_water)
    }

    /// Remove all reconciliation tracking (grace window + snapshot watermark)
    /// for `account_id` so re-connecting starts from a clean slate.
    pub fn remove_account(&self, account_id: &str) {
        crate::core::util::lock_recover(&self.last_fill_at).remove(account_id);
        crate::core::util::lock_recover(&self.last_ws_pos_at).remove(account_id);
        crate::core::util::lock_recover(&self.position_notify).remove(account_id);
        crate::core::util::lock_recover(&self.watermarks).remove(account_id);
    }

    pub fn note_fill(&self, account_id: &str) {
        self.note_fill_at(account_id, Instant::now());
    }

    pub fn note_fill_at(&self, account_id: &str, now: Instant) {
        {
            let mut map = crate::core::util::lock_recover(&self.last_fill_at);
            map.entry(account_id.to_string())
                .and_modify(|prev| *prev = (*prev).max(now))
                .or_insert(now);
        }
        crate::core::util::lock_recover(&self.watermarks)
            .entry(account_id.to_string())
            .or_default()
            .note_fill(now);
    }

    pub fn in_grace(&self, account_id: &str) -> bool {
        self.in_grace_at(account_id, Instant::now())
    }

    pub fn in_grace_at(&self, account_id: &str, now: Instant) -> bool {
        self.grace_remaining_ms_at(account_id, now) > 0
    }

    pub fn grace_remaining_ms(&self, account_id: &str) -> i64 {
        self.grace_remaining_ms_at(account_id, Instant::now())
    }

    pub fn grace_remaining_ms_at(&self, account_id: &str, now: Instant) -> i64 {
        let last = crate::core::util::lock_recover(&self.last_fill_at)
            .get(account_id)
            .copied();
        let grace = Duration::from_millis(RECONCILE_GRACE_MS as u64);
        match last {
            Some(t) => {
                let elapsed = now.saturating_duration_since(t);
                grace.saturating_sub(elapsed).as_millis() as i64
            }
            None => 0,
        }
    }
}

impl Default for ReconcileState {
    fn default() -> Self {
        Self::new()
    }
}

fn log_reconcile(bus: &EventBus, level: &str, message: String) {
    bus.log(level, "委托", message);
}

/// Pure settlement predicate for post-submit confirmation:
/// - `ioc` / `market` orders settle only on a terminal status.
/// - `post_only` / `limit` orders settle on `Open` OR any terminal status.
pub fn order_is_settled(status: &OrderStatus, is_resting_order: bool) -> bool {
    status.is_terminal() || (is_resting_order && *status == OrderStatus::Open)
}

/// Authoritative order state query by `0x…` cloid, numeric oid, or string id.
pub async fn query_order_latest(
    adapter: &dyn ExchangeAdapter,
    info: &OrderInfo,
) -> Result<OrderInfo, VenueError> {
    let synthetic_cloid = format!("{}:oid:{}", info.account_id, info.order_id);
    let has_real_cloid = !info.client_order_id.is_empty() && info.client_order_id != synthetic_cloid;
    if has_real_cloid && info.client_order_id.starts_with("0x") {
        adapter
            .query_order_by_cloid(&info.account_id, &info.client_order_id)
            .await
    } else if let Ok(oid) = info.order_id.parse::<u64>() {
        adapter.query_order_by_oid(&info.account_id, oid).await
    } else if let (true, Ok(oid)) = (has_real_cloid, info.client_order_id.parse::<u64>()) {
        adapter.query_order_by_oid(&info.account_id, oid).await
    } else if has_real_cloid {
        adapter
            .query_order_by_cloid(&info.account_id, &info.client_order_id)
            .await
    } else if !info.order_id.is_empty() {
        adapter
            .query_order_by_cloid(&info.account_id, &info.order_id)
            .await
    } else {
        Err(VenueError::rejected(
            "该订单没有可用的订单号，无法查询最新状态".to_string(),
        ))
    }
}

/// Cumulative fill delta payload for [`apply_cum_fill_deduped`].
pub struct CumFillApply<'a> {
    pub account_id: &'a str,
    pub order_key: &'a str,
    pub symbol: &'a str,
    pub side: &'a str,
    pub cum_qty: f64,
    pub fill_price: f64,
    pub fill_ts: Instant,
}

/// Single deduped fill-accounting entry point: applies only positive fill deltas
/// to `SyncManager` and publishes the updated `AccountLive`.
pub fn apply_cum_fill_deduped(
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    fill: &CumFillApply<'_>,
) {
    apply_cum_fill_deduped_with_alias(orders, sync, bus, fill, None);
}

/// Alias-aware variant of [`apply_cum_fill_deduped`] that unifies watermarks across
/// `order_key` and an optional `alias_key` (e.g. `order_id` ↔ `client_order_id`).
pub fn apply_cum_fill_deduped_with_alias(
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    fill: &CumFillApply<'_>,
    alias_key: Option<&str>,
) {
    let side_lower = fill.side.to_ascii_lowercase();
    if !fill.cum_qty.is_finite()
        || fill.cum_qty <= 0.0
        || !fill.fill_price.is_finite()
        || fill.fill_price <= 0.0
        || !matches!(side_lower.as_str(), "buy" | "sell")
    {
        return;
    }
    let delta = orders.note_applied_cum_fill_with_alias(
        fill.account_id,
        fill.order_key,
        alias_key,
        fill.cum_qty,
    );
    if delta > 0.0 && orders.fill_fresh(fill.account_id, fill.fill_ts) {
        if let Some(sync_mgr) = sync {
            let adapter = sync_mgr.adapter(fill.account_id);
            let ws_healthy = adapter.as_ref().is_some_and(|a| a.ws_healthy());
            let ws_pushes_positions = adapter
                .as_ref()
                .is_none_or(|a| a.ws_pushes_position_snapshots());
            if !ws_healthy || !ws_pushes_positions {
                if let Some(live) = sync_mgr.apply_fill(
                    fill.account_id,
                    fill.symbol,
                    &side_lower,
                    delta,
                    fill.fill_price,
                ) {
                    bus.publish(AppEvent::AccountLive(live));
                }
            } else {
                sync_mgr.note_fill(fill.account_id);
            }
        }
    }
}

/// Persist a deterministic synthetic fill (`local:{order_key}`) when an exchange
/// confirms a fill synchronously or without returning real trade fills.
pub(crate) fn record_synthetic_fill_for(
    orders: &OrderStore,
    info: &OrderInfo,
    order_key: &str,
    side: &str,
    filled_qty: f64,
    fill_px: f64,
    ts: i64,
) {
    if !filled_qty.is_finite() || filled_qty <= 0.0 || !fill_px.is_finite() || fill_px <= 0.0 {
        return;
    }
    orders.record_synthetic_fill(
        &info.client_order_id,
        TradeInfo {
            trade_id: format!("local:{order_key}"),
            exchange_id: info.exchange_id.clone(),
            order_id: info.order_id.clone(),
            client_order_id: info.client_order_id.clone(),
            account_id: info.account_id.clone(),
            symbol: info.symbol.clone(),
            side: side.to_string(),
            price: fill_px,
            quantity: filled_qty,
            fee: None,
            fee_currency: None,
            timestamp: ts,
        },
    );
}

/// Record a newly discovered positive fill delta (`delta > 0.0`) once:
/// tries authoritative `query_fills`, falls back to a deterministic synthetic
/// fill (`local:{order_key}`), applies deduped position delta, and wakes
/// post-grace REST sync once.
struct FillDeltaDeps<'a> {
    adapter: &'a dyn ExchangeAdapter,
    orders: &'a OrderStore,
    sync: Option<&'a SyncManager>,
    bus: &'a EventBus,
}

async fn record_fill_delta_and_wake(
    deps: &FillDeltaDeps<'_>,
    info: &OrderInfo,
    merged: &OrderInfo,
    query_at: Instant,
) -> OrderInfo {
    let FillDeltaDeps {
        adapter,
        orders,
        sync,
        bus,
    } = *deps;
    let mut recorded_real = false;
    let query_key = query_fills_key(info);
    if let Ok(fills) = adapter.query_fills(&info.account_id, query_key).await {
        if !fills.is_empty() {
            orders.record_fills(&info.client_order_id, fills);
            recorded_real = true;
        }
    }
    // Re-read after `record_fills` so the real-fill VWAP backfilled onto the
    // order record propagates to position accounting, logs, and callers.
    let latest = if recorded_real {
        orders
            .get_for_account(&info.account_id, &info.client_order_id)
            .unwrap_or_else(|| merged.clone())
    } else {
        merged.clone()
    };
    let fill_side = if !latest.side.is_empty() {
        latest.side.as_str()
    } else {
        info.side.as_str()
    };
    let order_key = if !latest.order_id.is_empty() {
        latest.order_id.as_str()
    } else {
        info.client_order_id.as_str()
    };
    let fill_px = latest
        .average_fill_price
        .filter(|p| p.is_finite() && *p > 0.0)
        .or_else(|| latest.price.filter(|p| p.is_finite() && *p > 0.0))
        .unwrap_or(0.0);
    if !recorded_real {
        if let Some(avg_px) = latest
            .average_fill_price
            .filter(|p| p.is_finite() && *p > 0.0)
        {
            record_synthetic_fill_for(
                orders,
                &latest,
                order_key,
                fill_side,
                latest.filled_quantity,
                avg_px,
                crate::core::util::now_ms(),
            );
        }
    }
    apply_cum_fill_deduped_with_alias(
        orders,
        sync,
        bus,
        &CumFillApply {
            account_id: &info.account_id,
            order_key,
            symbol: &info.symbol,
            side: fill_side,
            cum_qty: latest.filled_quantity,
            fill_price: fill_px,
            fill_ts: query_at,
        },
        Some(&info.client_order_id),
    );
    adapter.wake_sync();
    latest
}

/// Reconcile a single order against the exchange, recording real or synthetic
/// fills, applying deduped position delta, and waking post-grace REST sync.
/// Unified closed-loop order outcome log for all 6 venues (sync, WS-confirmed,
/// short-poll-confirmed, or background-reconciled). Uses `Decimal` normalization
/// so fill quantities and prices never show IEEE 754 float tails.
/// Format log tag and price segment for resting/trigger orders so TP/SL orders
/// display `[止盈]` / `[止损]` / `[条件单]` and `触发 {trigger_px} / 限价 {price}`
/// instead of only the ±5% slippage limit price.
pub(crate) fn format_order_log_label_and_price(
    info: &OrderInfo,
    default_label: &'static str,
) -> (&'static str, String) {
    let fmt_num = crate::core::util::fmt_price_or_qty;
    if info.trigger_px.is_some() || info.tpsl.is_some() {
        let label = match info.tpsl.as_deref() {
            Some("tp") => "[止盈]",
            Some("sl") => "[止损]",
            _ => "[条件单]",
        };
        let trig = info
            .trigger_px
            .map(fmt_num)
            .unwrap_or_else(|| "—".to_string());
        let lim = info.price.map(fmt_num).unwrap_or_else(|| "—".to_string());
        (label, format!("触发 {trig} / 限价 {lim}"))
    } else {
        (
            default_label,
            format!("@ {}", fmt_num(info.price.unwrap_or(0.0))),
        )
    }
}

pub(crate) fn log_order_outcome(bus: &EventBus, transport: &str, info: &OrderInfo) {
    let tag = bus.account_tag_with_exchange(&info.account_id, &info.exchange_id);
    let side = if info.side == "buy" { "买入" } else { "卖出" };
    let order_key = if !info.order_id.is_empty() {
        info.order_id.as_str()
    } else {
        info.client_order_id.as_str()
    };
    let sid = crate::core::util::short_id(order_key);
    let fmt_num = crate::core::util::fmt_price_or_qty;
    let fill_px_str = match info.average_fill_price.filter(|p| p.is_finite() && *p > 0.0) {
        Some(avg) => format!("@ {}", fmt_num(avg)),
        None => "均价 待回填".to_string(),
    };
    let qty = fmt_num(info.quantity);
    let (level, body) = match info.status {
        OrderStatus::Filled => {
            let filled = if info.filled_quantity > 0.0 {
                info.filled_quantity
            } else {
                info.quantity
            };
            (
                "info",
                format!("[已成交] {side} {} {fill_px_str}（{sid}）", fmt_num(filled)),
            )
        }
        OrderStatus::Canceled | OrderStatus::Expired if info.filled_quantity > 0.0 => (
            "info",
            format!(
                "[部分成交已撤余量] {side} {}/{qty} {fill_px_str}（{sid}）",
                fmt_num(info.filled_quantity)
            ),
        ),
        OrderStatus::Canceled | OrderStatus::Expired => {
            ("info", format!("[未成交已撤] {side} {qty}（{sid}）"))
        }
        OrderStatus::PartiallyFilled => (
            "info",
            format!(
                "[部分成交] {side} {}/{qty} {fill_px_str}（{sid}）",
                fmt_num(info.filled_quantity)
            ),
        ),
        OrderStatus::Open => {
            let (status_label, px_str) = format_order_log_label_and_price(info, "[已挂单]");
            ("info", format!("{status_label} {side} {qty} {px_str}（{sid}）"))
        }
        OrderStatus::Rejected => (
            "warn",
            format!("[被拒] {side} {qty}：{}（{sid}）", info.error.as_deref().unwrap_or("交易所拒单")),
        ),
        OrderStatus::Failed => (
            "warn",
            format!("[失败] {side} {qty}：{}（{sid}）", info.error.as_deref().unwrap_or("委托失败")),
        ),
        OrderStatus::Submitted | OrderStatus::Unresolved | OrderStatus::Pending => (
            "warn",
            format!("[待对账] {side} {qty}（{sid}，已交后台持续核对）"),
        ),
    };
    log_reconcile(bus, level, format!("{transport} {tag} {} {body}", info.symbol));
}

pub async fn reconcile_order(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    info: &OrderInfo,
) -> OrderInfo {
    reconcile_order_with_unknown_oid(adapter, orders, sync, bus, info)
        .await
        .0
}

pub async fn reconcile_order_with_unknown_oid(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    info: &OrderInfo,
) -> (OrderInfo, bool) {
    reconcile_order_inner_with_unknown_oid(adapter, orders, sync, bus, info, true, None).await
}

/// Resolve the key to pass to `adapter.query_fills`: strips synthetic
/// `{account_id}:oid:{order_id}` placeholders back to the bare exchange
/// `order_id` so imported/external orders resolve across all venues.
pub(crate) fn query_fills_key(info: &OrderInfo) -> &str {
    if !info.order_id.is_empty()
        && info
            .client_order_id
            .strip_prefix(&info.account_id)
            .and_then(|rest| rest.strip_prefix(":oid:"))
            .is_some_and(|oid| oid == info.order_id)
    {
        info.order_id.as_str()
    } else {
        info.client_order_id.as_str()
    }
}

pub async fn reconcile_order_with_unknown_oid_quiet(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    info: &OrderInfo,
) -> (OrderInfo, bool) {
    reconcile_order_inner_with_unknown_oid(adapter, orders, sync, bus, info, false, None).await
}

pub fn conservative_fill_ts(
    info: &OrderInfo,
    query_at: Instant,
    fill_ts_override: Option<Instant>,
) -> Instant {
    if let Some(sent_at) = fill_ts_override {
        return sent_at;
    }
    if info.created_at > 0 {
        let age_ms = crate::core::util::now_ms()
            .saturating_sub(info.created_at)
            .max(0) as u64;
        if let Some(ts) = query_at.checked_sub(Duration::from_millis(age_ms)) {
            return ts;
        }
    }
    for secs in [86_400_u64 * 365, 86_400, 3_600, 60, 1] {
        if let Some(ts) = query_at.checked_sub(Duration::from_secs(secs)) {
            return ts;
        }
    }
    query_at
}

const FILL_DELTA_EPS: f64 = 1e-12;

struct ApplyQueryOutcome {
    order: OrderInfo,
    did_advance_fill: bool,
    did_transition_terminal: bool,
    did_transition_status: bool,
}

async fn apply_queried_and_record_delta(
    deps: &FillDeltaDeps<'_>,
    info: &OrderInfo,
    queried: &OrderInfo,
    fill_ts: Instant,
) -> ApplyQueryOutcome {
    let (merged, pre) = deps.orders.apply_query_with_prev(queried);
    let prev_filled = pre.as_ref().map(|o| o.filled_quantity).unwrap_or(0.0);
    let prev_status = pre.as_ref().map(|o| o.status).unwrap_or(info.status);
    let delta = (merged.filled_quantity - prev_filled).max(0.0);
    let did_advance_fill = delta > FILL_DELTA_EPS;
    let did_transition_status = merged.status != prev_status;
    let did_transition_terminal = merged.status.is_terminal() && did_transition_status;
    let order = if did_advance_fill {
        record_fill_delta_and_wake(deps, info, &merged, fill_ts).await
    } else {
        merged
    };
    ApplyQueryOutcome {
        order,
        did_advance_fill,
        did_transition_terminal,
        did_transition_status,
    }
}

struct ReconcileSingleOutcome {
    order: OrderInfo,
    unknown_oid: bool,
    rate_limited: bool,
    queried_ok: bool,
}

async fn reconcile_order_inner_with_unknown_oid(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    info: &OrderInfo,
    emit_log: bool,
    fill_ts_override: Option<Instant>,
) -> (OrderInfo, bool) {
    let out = reconcile_order_single(adapter, orders, sync, bus, info, emit_log, fill_ts_override).await;
    (out.order, out.unknown_oid)
}

async fn reconcile_order_single(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    info: &OrderInfo,
    emit_log: bool,
    fill_ts_override: Option<Instant>,
) -> ReconcileSingleOutcome {
    let fill_ts = conservative_fill_ts(info, Instant::now(), fill_ts_override);
    let deps = FillDeltaDeps {
        adapter,
        orders,
        sync,
        bus,
    };
    match query_order_latest(adapter, info).await {
        Ok(queried) => {
            let outcome = apply_queried_and_record_delta(&deps, info, &queried, fill_ts).await;
            let merged = outcome.order;
            if outcome.did_advance_fill {
                if emit_log {
                    log_order_outcome(bus, "[REST]", &merged);
                }
                return ReconcileSingleOutcome {
                    order: merged,
                    unknown_oid: false,
                    rate_limited: false,
                    queried_ok: true,
                };
            }
            let latest = if merged.filled_quantity > 0.0 && merged.average_fill_price.is_none() {
                const MAX_VWAP_BACKFILL_ATTEMPTS: u32 = 3;
                const MAX_VWAP_BACKFILL_KEYS: usize = 1024;
                if orders.try_claim_vwap_backfill(
                    &info.client_order_id,
                    MAX_VWAP_BACKFILL_ATTEMPTS,
                    MAX_VWAP_BACKFILL_KEYS,
                ) {
                    let query_key = query_fills_key(info);
                    if let Ok(fills) = adapter.query_fills(&info.account_id, query_key).await {
                        if !fills.is_empty() {
                            orders.record_fills(&info.client_order_id, fills);
                            let refreshed =
                                orders.get_for_account(&info.account_id, &info.client_order_id);
                            if refreshed
                                .as_ref()
                                .and_then(|o| o.average_fill_price)
                                .is_some()
                            {
                                orders.clear_vwap_backfill_attempt(&info.client_order_id);
                            }
                            refreshed.unwrap_or_else(|| merged.clone())
                        } else {
                            merged
                        }
                    } else {
                        merged
                    }
                } else {
                    merged
                }
            } else {
                merged
            };
            if emit_log && outcome.did_transition_terminal {
                log_order_outcome(bus, "[REST]", &latest);
            }
            ReconcileSingleOutcome {
                order: latest,
                unknown_oid: false,
                rate_limited: false,
                queried_ok: true,
            }
        }
        Err(err) => {
            let (unknown_oid, rate_limited, detail) = match err {
                VenueError::Rejected { msg, .. } if msg == UNKNOWN_OID => {
                    (true, false, "在交易所暂无记录".to_string())
                }
                VenueError::RateLimited { msg, .. } => {
                    (false, true, format!("对账查询失败（{msg}）"))
                }
                e => (false, false, format!("对账查询失败（{e}）")),
            };
            if emit_log {
                log_reconcile(
                    bus,
                    "warn",
                    format!(
                        "[REST] {} {} 订单 {} {detail}，保持{}",
                        bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                        info.symbol,
                        crate::core::util::short_id(&info.client_order_id),
                        info.status.label_zh()
                    ),
                );
            }
            ReconcileSingleOutcome {
                order: orders
                    .get_for_account(&info.account_id, &info.client_order_id)
                    .unwrap_or_else(|| info.clone()),
                unknown_oid,
                rate_limited,
                queried_ok: false,
            }
        }
    }
}

/// Immediate post-submit active confirmation (`0.3s → 0.5s → 0.8s → 1.2s`),
/// woken instantly on private-WS order updates via `OrderStore::notifier_for`.
pub async fn confirm_order_after_submit(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    initial: OrderInfo,
    is_resting_order: bool,
) -> OrderInfo {
    confirm_order_after_submit_at(
        adapter,
        orders,
        sync,
        bus,
        initial,
        is_resting_order,
        Instant::now(),
    )
    .await
}

/// Same as [`confirm_order_after_submit`], anchored to the caller's pre-send
/// `sent_at` monotonic timestamp so any WS position snapshot that arrived while
/// the order RPC was in flight prevents double-counting local fill estimates.
pub async fn confirm_order_after_submit_at(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    initial: OrderInfo,
    is_resting_order: bool,
    sent_at: Instant,
) -> OrderInfo {
    let cloid = initial.client_order_id.clone();
    let is_settled = |st: &OrderStatus| order_is_settled(st, is_resting_order);
    let notifier = orders.notifier_for(&cloid);

    #[cfg(test)]
    const FILL_PX_WAIT_MS: u64 = 15;
    #[cfg(not(test))]
    const FILL_PX_WAIT_MS: u64 = 150;

    async fn finish_ws_settled_async(
        adapter: &dyn ExchangeAdapter,
        orders: &OrderStore,
        sync: Option<&SyncManager>,
        bus: &EventBus,
        mut settled: OrderInfo,
        sent_at: Instant,
    ) -> OrderInfo {
        if settled.filled_quantity.is_finite() && settled.filled_quantity > 0.0 {
            if settled.average_fill_price.is_none() {
                if let Some(vwap) = orders.real_fill_vwap_if_covered_for_account(
                    &settled.account_id,
                    &settled.client_order_id,
                    settled.filled_quantity,
                ) {
                    settled.average_fill_price = Some(vwap);
                    orders.apply_query(&settled);
                } else {
                    tokio::time::sleep(Duration::from_millis(FILL_PX_WAIT_MS)).await;
                    if let Some(vwap) = orders.real_fill_vwap_if_covered_for_account(
                        &settled.account_id,
                        &settled.client_order_id,
                        settled.filled_quantity,
                    ) {
                        settled.average_fill_price = Some(vwap);
                        orders.apply_query(&settled);
                    } else if let Ok(fills) = tokio::time::timeout(
                        Duration::from_millis(600),
                        adapter.query_fills(&settled.account_id, query_fills_key(&settled)),
                    )
                    .await
                    .unwrap_or(Err(crate::core::error::VenueError::Transport("timeout".into())))
                    {
                        if !fills.is_empty() {
                            orders.record_fills(&settled.client_order_id, fills);
                            if let Some(vwap) = orders
                                .real_fill_vwap_if_covered_for_account(
                                    &settled.account_id,
                                    &settled.client_order_id,
                                    settled.filled_quantity,
                                )
                                .or_else(|| {
                                    orders.real_fill_vwap_for_account(
                                        &settled.account_id,
                                        &settled.client_order_id,
                                    )
                                })
                            {
                                settled.average_fill_price = Some(vwap);
                                orders.apply_query(&settled);
                            }
                        }
                    }
                }
            }
            let order_key = if !settled.order_id.is_empty() {
                settled.order_id.as_str()
            } else {
                settled.client_order_id.as_str()
            };
            let fill_px = settled
                .average_fill_price
                .filter(|p| p.is_finite() && *p > 0.0)
                .or_else(|| settled.price.filter(|p| p.is_finite() && *p > 0.0))
                .unwrap_or(0.0);
            apply_cum_fill_deduped_with_alias(
                orders,
                sync,
                bus,
                &CumFillApply {
                    account_id: &settled.account_id,
                    order_key,
                    symbol: &settled.symbol,
                    side: &settled.side,
                    cum_qty: settled.filled_quantity,
                    fill_price: fill_px,
                    fill_ts: sent_at,
                },
                Some(&settled.client_order_id),
            );
        }
        adapter.wake_sync();
        log_order_outcome(bus, "[私有 WS]", &settled);
        settled
    }

    if is_settled(&initial.status) {
        return finish_ws_settled_async(adapter, orders, sync, bus, initial, sent_at).await;
    }

    #[cfg(test)]
    const DELAYS_MS: [u64; 4] = [20, 30, 40, 50];
    #[cfg(not(test))]
    const DELAYS_MS: [u64; 4] = [300, 500, 800, 1200];

    let mut latest = initial;

    for delay_ms in DELAYS_MS {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(delay_ms);
        loop {
            let notified = notifier.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if let Some(cur) = orders.get_for_account(&latest.account_id, &cloid) {
                latest = cur;
                if is_settled(&latest.status) {
                    return finish_ws_settled_async(adapter, orders, sync, bus, latest, sent_at).await;
                }
            }

            let woke_by_ws = tokio::select! {
                _ = notified => true,
                _ = tokio::time::sleep_until(deadline) => false,
            };
            if let Some(cur) = orders.get_for_account(&latest.account_id, &cloid) {
                latest = cur;
                if is_settled(&latest.status) {
                    return finish_ws_settled_async(adapter, orders, sync, bus, latest, sent_at).await;
                }
            }
            if !woke_by_ws {
                break;
            }
        }

        latest = reconcile_order_inner_with_unknown_oid(
            adapter,
            orders,
            sync,
            bus,
            &latest,
            false,
            Some(sent_at),
        )
        .await
        .0;
        if is_settled(&latest.status) {
            adapter.wake_sync();
            log_order_outcome(bus, "[REST]", &latest);
            return latest;
        }
    }
    if latest.status == OrderStatus::Submitted {
        let now = crate::core::util::now_ms();
        let mut cur = orders
            .get_for_account(&latest.account_id, &cloid)
            .unwrap_or_else(|| latest.clone());
        if cur.status == OrderStatus::Submitted {
            cur.transition(OrderStatus::Unresolved, now).ok();
            orders.insert(cur.clone());
        }
        latest = cur;
    }
    adapter.wake_sync();
    log_order_outcome(bus, "[REST]", &latest);
    latest
}

/// Dual-leg authoritative REST position fetch (`0ms` + `250ms` + `500ms` retry, 3s timeout per leg).
/// Returns `None` (`NaN` sentinel) whenever either leg fails or times out — NEVER treats
/// a failed query as a zero position.
pub async fn fetch_pair_positions_authoritative(
    adapter_a: &Arc<dyn ExchangeAdapter>,
    adapter_b: &Arc<dyn ExchangeAdapter>,
) -> Option<(Vec<LivePosition>, Vec<LivePosition>, Instant)> {
    match fetch_pair_positions_authoritative_opt(adapter_a, adapter_b).await {
        Ok((Some(va), Some(vb), started_at)) => Some((va, vb, started_at)),
        _ => None,
    }
}

/// Dual-leg authoritative REST position fetch preserving `Ok(None)` for unit-test
/// stubs while still returning `Err(reason)` (`NaN` sentinel) on any REST error
/// or timeout (`0ms` + `250ms` + `500ms` retry, 3s timeout per leg).
/// Returns `attempt_started` sampled immediately before the winning HTTP attempt.
pub async fn fetch_pair_positions_authoritative_opt(
    adapter_a: &Arc<dyn ExchangeAdapter>,
    adapter_b: &Arc<dyn ExchangeAdapter>,
) -> Result<(Option<Vec<LivePosition>>, Option<Vec<LivePosition>>, Instant), String> {
    let mut last_err = String::new();
    for delay in [0u64, 250, 500] {
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        let attempt_started = Instant::now();
        let (pa, pb) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(3), adapter_a.fetch_positions_rest()),
            tokio::time::timeout(Duration::from_secs(3), adapter_b.fetch_positions_rest()),
        );
        match (pa, pb) {
            (Ok(Ok(va)), Ok(Ok(vb))) => return Ok((va, vb, attempt_started)),
            (Ok(Err(e)), _) => last_err = format!("A 腿 REST 查仓失败：{e}"),
            (Err(_), _) => last_err = "A 腿 REST 查仓超时".to_string(),
            (_, Ok(Err(e))) => last_err = format!("B 腿 REST 查仓失败：{e}"),
            (_, Err(_)) => last_err = "B 腿 REST 查仓超时".to_string(),
        }
    }
    Err(last_err)
}

fn promote_stale_submitted_to_unresolved(orders: &OrderStore, record: &OrderInfo, now: i64) {
    if record.status == OrderStatus::Submitted
        && !orders.is_in_flight(&record.client_order_id)
        && now.saturating_sub(record.updated_at) >= 15_000
    {
        if let Some(mut cur) = orders.get_for_account(&record.account_id, &record.client_order_id) {
            if cur.status == OrderStatus::Submitted {
                cur.transition(OrderStatus::Unresolved, now).ok();
                orders.insert(cur);
            }
        }
    }
}

/// Re-query `Unresolved` / `Submitted` orders older than 3s for `account_id`.
/// 5 consecutive `UNKNOWN_OID` responses mark the record `Failed` so the
/// duplicate guard releases cleanly.
pub async fn reconcile_unresolved_for_adapter(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    account_id: &str,
) {
    reconcile_unresolved_for_adapter_skipping(adapter, orders, sync, bus, account_id, None).await;
}

async fn reconcile_unresolved_for_adapter_skipping(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    account_id: &str,
    skip_cloids: Option<&std::collections::HashSet<String>>,
) {
    let now = crate::core::util::now_ms();
    orders.prune_unknown_oid_strikes(now);
    let deps = FillDeltaDeps {
        adapter,
        orders,
        sync,
        bus,
    };
    let stale = orders.list_stale_unresolved_or_submitted(account_id, now, 3_000, 35_000);
    for record in stale {
        if skip_cloids.is_some_and(|s| s.contains(&record.client_order_id)) {
            continue;
        }
        let fill_ts = conservative_fill_ts(&record, Instant::now(), None);
        match query_order_latest(adapter, &record).await {
            Ok(queried)
                if queried.status.is_terminal()
                    || matches!(
                        queried.status,
                        OrderStatus::Open | OrderStatus::PartiallyFilled
                    ) =>
            {
                orders.clear_unknown_oid(&record.client_order_id);
                let outcome =
                    apply_queried_and_record_delta(&deps, &record, &queried, fill_ts).await;
                if outcome.did_advance_fill || outcome.did_transition_status {
                    log_order_outcome(bus, "[REST]", &outcome.order);
                }
            }
            Ok(_) => promote_stale_submitted_to_unresolved(orders, &record, crate::core::util::now_ms()),
            Err(VenueError::Rejected { msg, .. }) if msg == UNKNOWN_OID => {
                if orders.unknown_oid_strike(&record.client_order_id, crate::core::util::now_ms()) >= 5 {
                    let transitioned = orders
                        .fail_if_still_in(
                            &record.client_order_id,
                            &[OrderStatus::Submitted, OrderStatus::Unresolved],
                            0,
                            "多次查询仍无此单，请人工核对".to_string(),
                        )
                        .is_some();
                    let still_unresolved = orders
                        .get_for_account(&record.account_id, &record.client_order_id)
                        .is_some_and(|cur| {
                            matches!(cur.status, OrderStatus::Submitted | OrderStatus::Unresolved)
                        });
                    if transitioned || !still_unresolved {
                        orders.clear_unknown_oid(&record.client_order_id);
                    }
                    if transitioned {
                        log_reconcile(
                            bus,
                            "warn",
                            format!(
                                "[REST] {} {} [对账失败] 多次查询仍无记录，已标失败（{}）",
                                bus.account_tag_with_exchange(
                                    &record.account_id,
                                    &record.exchange_id
                                ),
                                record.symbol,
                                crate::core::util::short_id(&record.client_order_id),
                            ),
                        );
                    }
                }
            }
            Err(VenueError::RateLimited { .. }) => break,
            Err(_) => promote_stale_submitted_to_unresolved(orders, &record, crate::core::util::now_ms()),
        }
    }
}

/// Sync one account's live open orders + unresolved orders against the exchange.
pub async fn sync_open_orders_for_adapter(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    account_id: &str,
) -> Result<Vec<OrderInfo>, String> {
    let exchange = adapter
        .get_open_orders(account_id)
        .await
        .map_err(|e| e.to_string())?;
    let now = crate::core::util::now_ms();
    orders.prune_unknown_oid_strikes(now);
    let (live, missing) = orders.merge_open_orders(account_id, &exchange);
    let mut hit_rate_limit = false;
    let mut reconciled_cloids = std::collections::HashSet::with_capacity(missing.len());
    for record in missing {
        reconciled_cloids.insert(record.client_order_id.clone());
        let res =
            reconcile_order_single(adapter, orders, sync, bus, &record, true, None).await;
        if res.rate_limited {
            hit_rate_limit = true;
            break;
        }
        if res.unknown_oid {
            let step_now = crate::core::util::now_ms();
            if orders.unknown_oid_strike(&record.client_order_id, step_now) >= 5 {
                if let Some(converged) = orders.converge_zombie_order(
                    &record.client_order_id,
                    step_now,
                    15_000,
                    "多次对账均无此单记录，已自动收敛移出挂单".to_string(),
                ) {
                    orders.clear_unknown_oid(&converged.client_order_id);
                    log_reconcile(
                        bus,
                        "warn",
                        format!(
                            "[REST] {} {} [僵尸单收敛] 多次对账无记录，已自动标记{}（{}）",
                            bus.account_tag_with_exchange(
                                &converged.account_id,
                                &converged.exchange_id
                            ),
                            converged.symbol,
                            converged.status.label_zh(),
                            crate::core::util::short_id(&converged.client_order_id),
                        ),
                    );
                }
            }
        } else if res.queried_ok {
            orders.clear_unknown_oid(&record.client_order_id);
        }
    }
    if !hit_rate_limit {
        reconcile_unresolved_for_adapter_skipping(
            adapter,
            orders,
            sync,
            bus,
            account_id,
            Some(&reconciled_cloids),
        )
        .await;
    }
    Ok(live)
}

/// Unified per-account REST reconciliation loop (replaces separate 30s/1s account
/// polling + 60s/10s `lib.rs` open-orders loop):
/// - Startup: runs initial `poll_account(false)` + `sync_orders()`.
/// - Healthy private WS: every `HEALTHY_RECONCILE_ACTIVE_INTERVAL` / `HEALTHY_RECONCILE_IDLE_INTERVAL` (30s active / 120s idle), reconciles
///   balance + positions + open orders + unresolved orders in one cycle.
///   Tracks `last_orders_sync` independently so frequent `wake_sync` fills never
///   starve periodic open-order/unresolved reconciliation.
/// - Degraded / disconnected private WS: polls balance + positions every `poll_interval`
///   (`1s`; Lighter `5s`), and reconciles open orders + unresolved orders every
///   `DEGRADED_ORDERS_INTERVAL` (`8s` wall-clock).
/// - `wake_sync` during 5s post-fill grace: coalesces N fills into 1 post-grace
///   authoritative sync with `force = true` (bypasses short shared wallet caches).
///
/// Shared runtime handles for [`run_account_reconcile_loop`].
pub struct AccountReconcileLoop<'a> {
    pub account_id: &'a str,
    pub poll_interval: Duration,
    pub healthy_active_poll: Duration,
    pub healthy_idle_poll: Duration,
    pub running: &'a AtomicBool,
    pub wake: &'a tokio::sync::Notify,
    pub stop: &'a tokio::sync::Notify,
    pub last_poll: &'a Mutex<Option<Instant>>,
    pub reconcile: &'a ReconcileState,
    pub live: Option<&'a std::sync::RwLock<std::collections::HashMap<String, crate::core::types::AccountLive>>>,
    pub orders: Option<&'a OrderStore>,
    pub rest_ok: Option<&'a AtomicBool>,
    pub ws_pushes_positions: bool,
}

impl<'a> AccountReconcileLoop<'a> {
    pub fn from_base(base: &'a crate::venues::common::VenueBase) -> Self {
        Self {
            account_id: &base.account_id,
            poll_interval: base.transport.degraded_poll_interval,
            healthy_active_poll: base.transport.healthy_active_poll,
            healthy_idle_poll: base.transport.healthy_idle_poll,
            running: &base.running,
            wake: &base.wake,
            stop: &base.stop,
            last_poll: &base.last_poll,
            reconcile: &base.reconcile,
            live: Some(&base.live),
            orders: Some(&base.orders),
            rest_ok: Some(&base.rest_ok),
            ws_pushes_positions: true,
        }
    }

    pub fn without_ws_position_snapshots(mut self) -> Self {
        self.ws_pushes_positions = false;
        self
    }
}

pub async fn run_account_reconcile_loop<FA, FutA, FO, FutO, H>(
    ctx: AccountReconcileLoop<'_>,
    ws_healthy: H,
    mut poll_account: FA,
    mut sync_orders: FO,
) where
    H: Fn() -> bool,
    FA: FnMut(bool) -> FutA,
    FutA: std::future::Future<Output = ()>,
    FO: FnMut() -> FutO,
    FutO: std::future::Future<Output = ()>,
{
    let AccountReconcileLoop {
        account_id,
        poll_interval,
        healthy_active_poll,
        healthy_idle_poll,
        running,
        wake,
        stop,
        last_poll,
        reconcile,
        live,
        orders,
        rest_ok,
        ws_pushes_positions,
    } = ctx;
    poll_account(false).await;
    sync_orders().await;
    let mut last_orders_sync = tokio::time::Instant::now();
    let mut tick = tokio::time::interval(poll_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.tick().await;
    // Degraded open-order reconciliation is driven by wall-clock `DEGRADED_ORDERS_INTERVAL`.
    let mut pending_post_grace_wake = false;

    while running.load(Ordering::SeqCst) {
        let grace_wait_ms = if pending_post_grace_wake {
            reconcile.grace_remaining_ms(account_id).max(0) as u64
        } else {
            0
        };
        let woken = if pending_post_grace_wake && grace_wait_ms > 0 {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(grace_wait_ms)) => false,
                _ = tick.tick() => false,
                _ = wake.notified() => true,
                _ = stop.notified() => break,
            }
        } else if pending_post_grace_wake {
            false
        } else {
            tokio::select! {
                _ = tick.tick() => false,
                _ = wake.notified() => true,
                _ = stop.notified() => break,
            }
        };
        if !running.load(Ordering::SeqCst) {
            break;
        }
        let healthy = ws_healthy();
        let in_grace = reconcile.in_grace(account_id);
        let is_active = live.is_none_or(|m| {
            crate::core::util::read_recover(m)
                .get(account_id)
                .is_some_and(|a| !a.positions.is_empty())
        }) || orders.is_some_and(|o| o.has_active_for_account(account_id));
        let healthy_interval = if is_active {
            healthy_active_poll
        } else {
            healthy_idle_poll
        };
        let before_poll = *crate::core::util::lock_recover(last_poll);
        let acct_due = before_poll
            .map(|t| t.elapsed() >= healthy_interval)
            .unwrap_or(true);
        let orders_due = last_orders_sync.elapsed() >= healthy_interval;
        let run_deferred_wake = pending_post_grace_wake && !in_grace;
        if !woken && !run_deferred_wake && healthy && !orders_due && (!acct_due || in_grace) {
            continue;
        }
        if woken {
            tokio::select! {
                _ = tokio::time::sleep(WAKE_COALESCE) => {}
                _ = stop.notified() => return,
            }
            if !running.load(Ordering::SeqCst) {
                return;
            }
            tokio::select! {
                biased;
                _ = wake.notified() => {}
                _ = std::future::ready(()) => {}
            }
        }
        if !running.load(Ordering::SeqCst) {
            break;
        }
        let now_in_grace = reconcile.in_grace(account_id);
        let force_poll = if woken {
            if !healthy || !now_in_grace || !ws_pushes_positions {
                Some(true)
            } else {
                // Re-arm so an authoritative poll fires as soon as grace expires.
                pending_post_grace_wake = true;
                None
            }
        } else if run_deferred_wake {
            Some(true)
        } else if (!healthy || acct_due) && !now_in_grace {
            Some(false)
        } else {
            None
        };
        let polled_account = if let Some(force) = force_poll {
            pending_post_grace_wake = false;
            poll_account(force).await;
            true
        } else {
            false
        };
        let rest_is_ok = rest_ok.is_none_or(|f| f.load(Ordering::Acquire));
        let poll_succeeded = polled_account
            && rest_is_ok
            && *crate::core::util::lock_recover(last_poll) != before_poll;
        let degraded_orders_due = last_orders_sync.elapsed() >= DEGRADED_ORDERS_INTERVAL;
        let should_sync_orders = if healthy {
            orders_due || (!woken && poll_succeeded)
        } else if !woken {
            degraded_orders_due
        } else {
            false
        };
        if should_sync_orders {
            sync_orders().await;
            last_orders_sync = tokio::time::Instant::now();
        }
    }
}

#[cfg(test)]
mod tests {

    fn mk_order() -> OrderInfo {
        OrderInfo {
            order_id: String::new(),
            client_order_id: String::new(),
            exchange_id: "mock".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            status: OrderStatus::Submitted,
            price: Some(100.0),
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            error: None,
            trigger_px: None,
            tpsl: None,
            origin: "test".into(),
            created_at: 1000,
            updated_at: 1000,
            reduce_only: false,
            is_position_tpsl: false,
        }
    }
    use super::*;
    use crate::core::error::VenueResult;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn grace_window_opens_and_closes() {
        let s = ReconcileState::new();
        let t0 = Instant::now();
        let at = |ms: u64| t0 + Duration::from_millis(ms);
        assert!(!s.in_grace_at("a", at(1000)));
        assert_eq!(s.grace_remaining_ms_at("a", at(1000)), 0);
        s.note_fill_at("a", at(1000));
        assert!(s.in_grace_at("a", at(1000)));
        assert!(s.in_grace_at("a", at(5999)));
        assert_eq!(s.grace_remaining_ms_at("a", at(3000)), 3000);
        assert!(!s.in_grace_at("a", at(6000)));
        assert_eq!(s.grace_remaining_ms_at("a", at(6000)), 0);
        s.note_fill_at("a", at(7000));
        assert!(s.in_grace_at("a", at(11000)));
        assert!(!s.in_grace_at("b", at(8000)));
    }

    #[tokio::test(start_paused = true)]
    async fn degraded_loop_polls_account_every_tick_and_orders_every_5_ticks() {
        let running = Arc::new(AtomicBool::new(true));
        let wake = Arc::new(tokio::sync::Notify::new());
        let stop = Arc::new(tokio::sync::Notify::new());
        let last_poll = Arc::new(Mutex::new(None));
        let reconcile = Arc::new(ReconcileState::new());
        let acct_polls = Arc::new(AtomicUsize::new(0));
        let order_syncs = Arc::new(AtomicUsize::new(0));

        let r2 = Arc::clone(&running);
        let w2 = Arc::clone(&wake);
        let s2 = Arc::clone(&stop);
        let lp2 = Arc::clone(&last_poll);
        let rec2 = Arc::clone(&reconcile);
        let ap2 = Arc::clone(&acct_polls);
        let os2 = Arc::clone(&order_syncs);
        let handle = tokio::spawn(async move {
            run_account_reconcile_loop(
                AccountReconcileLoop {
                    account_id: "acc-1",
                    poll_interval: Duration::from_millis(12),
                    healthy_active_poll: HEALTHY_RECONCILE_ACTIVE_INTERVAL,
                    healthy_idle_poll: HEALTHY_RECONCILE_IDLE_INTERVAL,
                    running: &r2,
                    wake: &w2,
                    stop: &s2,
                    last_poll: &lp2,
                    reconcile: &rec2,
                    live: None,
                    orders: None,
                    rest_ok: None,
                    ws_pushes_positions: true,
                },
                || false, // degraded WS
                |force| {
                    let lp = Arc::clone(&lp2);
                    let p = Arc::clone(&ap2);
                    async move {
                        assert!(!force, "periodic degraded tick must pass force=false");
                        *lp.lock().unwrap() = Some(Instant::now());
                        p.fetch_add(1, Ordering::SeqCst);
                    }
                },
                || {
                    let o = Arc::clone(&os2);
                    async move {
                        o.fetch_add(1, Ordering::SeqCst);
                    }
                },
            )
            .await;
        });

        // Advance past wall-clock DEGRADED_ORDERS_INTERVAL (8s) while degraded ticks run:
        // verifies sync_orders fires on wall-clock timer rather than tick-count multiplication.
        tokio::task::yield_now().await;
        for _ in 0..5 {
            tokio::time::advance(Duration::from_millis(2_000)).await;
            tokio::task::yield_now().await;
        }
        running.store(false, Ordering::SeqCst);
        stop.notify_waiters();
        let _ = tokio::time::timeout(Duration::from_millis(200), handle).await;
        let a = acct_polls.load(Ordering::SeqCst);
        let o = order_syncs.load(Ordering::SeqCst);
        assert!(a >= 5, "expected >=5 degraded account polls, got {a}");
        assert!(
            o >= 2 && o < a,
            "expected orders synced on startup + wall-clock DEGRADED_ORDERS_INTERVAL (got orders={o}, acct={a})"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn wake_sync_passes_force_true_while_regular_ticks_pass_false() {
        let running = Arc::new(AtomicBool::new(true));
        let wake = Arc::new(tokio::sync::Notify::new());
        let stop = Arc::new(tokio::sync::Notify::new());
        let last_poll = Arc::new(Mutex::new(None));
        let reconcile = Arc::new(ReconcileState::new());
        let flags = Arc::new(Mutex::new(Vec::<bool>::new()));

        let r2 = Arc::clone(&running);
        let w2 = Arc::clone(&wake);
        let s2 = Arc::clone(&stop);
        let lp2 = Arc::clone(&last_poll);
        let rec2 = Arc::clone(&reconcile);
        let f2 = Arc::clone(&flags);
        let handle = tokio::spawn(async move {
            run_account_reconcile_loop(
                AccountReconcileLoop {
                    account_id: "acc-force",
                    poll_interval: Duration::from_millis(15),
                    healthy_active_poll: HEALTHY_RECONCILE_ACTIVE_INTERVAL,
                    healthy_idle_poll: HEALTHY_RECONCILE_IDLE_INTERVAL,
                    running: &r2,
                    wake: &w2,
                    stop: &s2,
                    last_poll: &lp2,
                    reconcile: &rec2,
                    live: None,
                    orders: None,
                    rest_ok: None,
                    ws_pushes_positions: true,
                },
                || true, // healthy WS
                |force| {
                    let lp = Arc::clone(&lp2);
                    let fl = Arc::clone(&f2);
                    async move {
                        *lp.lock().unwrap() = Some(Instant::now());
                        fl.lock().unwrap().push(force);
                    }
                },
                || async {},
            )
            .await;
        });

        tokio::task::yield_now().await;
        wake.notify_one();
        tokio::task::yield_now().await;
        tokio::time::advance(WAKE_COALESCE + Duration::from_millis(10)).await;
        tokio::task::yield_now().await;
        running.store(false, Ordering::SeqCst);
        stop.notify_waiters();
        let _ = tokio::time::timeout(Duration::from_millis(200), handle).await;
        let seen = flags.lock().unwrap().clone();
        assert_eq!(seen.first().copied(), Some(false), "initial poll must pass force=false");
        assert!(seen.contains(&true), "woken poll must pass force=true, got {seen:?}");
    }

    /// P1-B regression: 6 rapid non-terminal WS frames must NOT burn through
    /// `confirm_order_after_submit`'s 4 delay slots — the REST fallback poll
    /// must still run and observe the terminal `Filled` state.
    #[tokio::test(start_paused = true)]
    async fn confirm_order_survives_rapid_non_terminal_ws_frames() {
        use crate::core::error::{VenueError, VenueResult};
        use crate::venues::ExchangeAdapter;
        use async_trait::async_trait;
        use std::sync::atomic::AtomicUsize;

        struct PollOnceFilled {
            queries: AtomicUsize,
        }
        #[async_trait]
        impl ExchangeAdapter for PollOnceFilled {
            fn id(&self) -> &str { "mock" }
            fn name(&self) -> &str { "Mock" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<crate::core::types::Order>> { Ok(vec![]) }
            async fn place_order(&self, _req: crate::core::types::OrderRequest) -> VenueResult<crate::core::types::Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
                self.queries.fetch_add(1, Ordering::SeqCst);
                let mut o = OrderInfo {
                    order_id: "oid-1".into(),
                    client_order_id: cloid.into(),
                    status: OrderStatus::Filled,
                    filled_quantity: 1.0,
                    remaining_quantity: 0.0,
                    average_fill_price: Some(100.0),
                    updated_at: 1001,
                    ..mk_order()
                };
                o.status = OrderStatus::Filled;
                Ok(o)
            }
        }

        let orders = Arc::new(OrderStore::new());
        let sync = Arc::new(SyncManager::new());
        let bus = EventBus::new(16);
        let adapter = Arc::new(PollOnceFilled { queries: AtomicUsize::new(0) });
        let initial = OrderInfo {
            order_id: "".into(),
            client_order_id: "cloid-ws-burst".into(),
            ..mk_order()
        };
        orders.insert(initial.clone());

        // Fire 6 rapid non-terminal updates via OrderStore notifier while confirm_order_after_submit runs.
        let orders_bg = Arc::clone(&orders);
        let init_bg = initial.clone();
        let bg = tokio::spawn(async move {
            for i in 1..=6 {
                tokio::time::sleep(Duration::from_millis(2)).await;
                let mut u = init_bg.clone();
                u.status = OrderStatus::Open;
                u.updated_at = 1000 + i;
                orders_bg.apply_query(&u);
            }
        });

        let final_order = confirm_order_after_submit(
            adapter.as_ref(),
            &orders,
            Some(sync.as_ref()),
            &bus,
            initial,
            false,
        )
        .await;
        let _ = bg.await;
        assert_eq!(final_order.status, OrderStatus::Filled);
        assert!(adapter.queries.load(Ordering::SeqCst) >= 1);
    }

    #[tokio::test]
    async fn confirm_order_after_submit_skips_fill_when_ws_snapshot_arrives_during_wait() {
        use crate::core::error::{VenueError, VenueResult};
        use crate::core::types::AccountLive;
        use crate::venues::ExchangeAdapter;
        use async_trait::async_trait;

        struct NoopAdapter;
        #[async_trait]
        impl ExchangeAdapter for NoopAdapter {
            fn id(&self) -> &str { "mock" }
            fn name(&self) -> &str { "Mock" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<crate::core::types::Order>> { Ok(vec![]) }
            async fn place_order(&self, _req: crate::core::types::OrderRequest) -> VenueResult<crate::core::types::Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
        }

        let orders = Arc::new(OrderStore::new());
        let sync = Arc::new(SyncManager::new());
        // Seed live position with the 1.0 BTC already reflected by the WS snapshot.
        {
            let map = sync.live_map();
            let mut m = map.write().expect("lock");
            m.insert(
                "acc-1".to_string(),
                AccountLive {
                    account_id: "acc-1".to_string(),
                    adapter_id: "mock".to_string(),
                    wallet_key: None,
                    status: "connected".to_string(),
                    latency_ms: Some(10),
                    equity_usd: 10_000.0,
                    available_usd: Some(9_000.0),
                    pnl_usd: Some(0.0),
                    currency: "USDC".to_string(),
                    positions: vec![LivePosition {
                        symbol: "BTC".to_string(),
                        side: "long".to_string(),
                        qty: 1.0,
                        entry_price: 100.0,
                        mark_price: 100.0,
                        unrealized_pnl: 0.0,
                        liquidation_price: None,
                        margin_used: None,
                        is_isolated: None,
                        leverage: None,
                        cum_funding_usd: None,
                    }],
                    source: "ws".to_string(),
                    degraded: false,
                    error: None,
                    ts: 1_000,
                },
            );
        }
        let bus = EventBus::new(16);
        let adapter = Arc::new(NoopAdapter);
        let initial = OrderInfo {
            order_id: String::new(),
            client_order_id: "cloid-ws-snap-race".into(),
            ..mk_order()
        };
        orders.insert(initial.clone());

        let orders_bg = Arc::clone(&orders);
        let init_bg = initial.clone();
        let bg = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            // Fresher WS position snapshot lands after confirm_order_after_submit started waiting.
            orders_bg.note_snapshot("acc-1", Instant::now());
            let mut settled = init_bg;
            settled.order_id = "oid-ws-snap-1".into();
            settled.status = OrderStatus::Filled;
            settled.filled_quantity = 1.0;
            settled.remaining_quantity = 0.0;
            settled.average_fill_price = Some(100.0);
            settled.updated_at = 1005;
            orders_bg.apply_query(&settled);
        });

        let final_order = confirm_order_after_submit(
            adapter.as_ref(),
            &orders,
            Some(sync.as_ref()),
            &bus,
            initial,
            false,
        )
        .await;
        let _ = bg.await;

        assert_eq!(final_order.status, OrderStatus::Filled);
        let live = sync.get_live("acc-1").expect("live present");
        assert_eq!(live.positions.len(), 1);
        assert!(
            (live.positions[0].qty - 1.0).abs() < 1e-12,
            "fill must not double-count on top of WS snapshot; got qty={}",
            live.positions[0].qty
        );
    }

    #[test]
    fn sync_watermark_integration_ws_fill_rest_and_reset() {
        let state = ReconcileState::new();
        let t0 = Instant::now();
        let at = |ms: u64| t0 + Duration::from_millis(ms);

        assert_eq!(state.last_watermark("acc-a"), None);

        // First REST snapshot accepted
        assert!(state.accept_snapshot("acc-a", at(1_000)));
        assert_eq!(state.last_watermark("acc-a"), Some(at(1_000)));

        // Equal timestamp accepted
        assert!(state.accept_snapshot("acc-a", at(1_000)));

        // WS position snapshot advances watermark -> older in-flight REST rejected
        state.note_ws_position_snapshot("acc-a", at(1_500));
        assert_eq!(state.last_watermark("acc-a"), Some(at(1_500)));
        assert!(!state.accept_snapshot("acc-a", at(1_499)));
        assert!(state.accept_snapshot("acc-a", at(1_600)));

        // Fill advances watermark as well -> older in-flight REST rejected
        state.note_fill_at("acc-a", at(2_000));
        assert_eq!(state.last_watermark("acc-a"), Some(at(2_000)));
        assert!(!state.accept_snapshot("acc-a", at(1_999)));
        assert!(state.accept_snapshot("acc-a", at(2_000)));

        // Account isolation: acc-b unaffected by acc-a
        assert!(state.accept_snapshot("acc-b", at(500)));
        assert_eq!(state.last_watermark("acc-b"), Some(at(500)));

        // remove_account cleans watermarks cleanly without affecting acc-b
        state.remove_account("acc-a");
        assert_eq!(state.last_watermark("acc-a"), None);
        assert!(state.accept_snapshot("acc-a", at(200)));
        assert_eq!(state.last_watermark("acc-a"), Some(at(200)));
        assert!(!state.accept_snapshot("acc-b", at(499)));
    }

    #[tokio::test]
    async fn reconcile_unresolved_skips_in_flight_submitted_under_35s() {
        use crate::core::error::{VenueError, VenueResult};
        use crate::venues::ExchangeAdapter;
        use async_trait::async_trait;

        struct CountingAdapter {
            queries: AtomicUsize,
        }
        #[async_trait]
        impl ExchangeAdapter for CountingAdapter {
            fn id(&self) -> &str { "mock" }
            fn name(&self) -> &str { "Mock" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<crate::core::types::Order>> { Ok(vec![]) }
            async fn place_order(&self, _req: crate::core::types::OrderRequest) -> VenueResult<crate::core::types::Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_order_by_cloid(&self, _account_id: &str, _cloid: &str) -> VenueResult<OrderInfo> {
                self.queries.fetch_add(1, Ordering::SeqCst);
                Err(VenueError::rejected(UNKNOWN_OID.to_string()))
            }
        }

        let now = crate::core::util::now_ms();
        let orders = Arc::new(OrderStore::new());
        let bus = EventBus::new(16);
        let adapter = CountingAdapter { queries: AtomicUsize::new(0) };

        let mk_sub = |cloid: &str, age_ms: i64| OrderInfo {
            order_id: String::new(),
            client_order_id: cloid.to_string(),
            created_at: now - age_ms,
            updated_at: now - age_ms,
            ..mk_order()
        };

        // Submitted 10s ago while in-flight -> must be skipped.
        orders.insert(mk_sub("cloid-in-flight", 10_000));
        let guard = orders.mark_in_flight("cloid-in-flight".to_string());
        reconcile_unresolved_for_adapter(&adapter, &orders, None, &bus, "acc-1").await;
        assert_eq!(adapter.queries.load(Ordering::SeqCst), 0);

        // Once guard drops, the same order is queried.
        drop(guard);
        reconcile_unresolved_for_adapter(&adapter, &orders, None, &bus, "acc-1").await;
        assert_eq!(adapter.queries.load(Ordering::SeqCst), 1);

        // Submitted 40s ago (>= 35s safety ceiling) even while in-flight -> queried.
        orders.insert(mk_sub("cloid-hung", 40_000));
        let _hung_guard = orders.mark_in_flight("cloid-hung".to_string());
        let _guard2 = orders.mark_in_flight("cloid-in-flight".to_string());
        reconcile_unresolved_for_adapter(&adapter, &orders, None, &bus, "acc-1").await;
        assert_eq!(adapter.queries.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn wake_sync_coalesces_at_350ms_during_5s_grace_while_periodic_skips() {
        let running = Arc::new(AtomicBool::new(true));
        let wake = Arc::new(tokio::sync::Notify::new());
        let stop = Arc::new(tokio::sync::Notify::new());
        let last_poll = Arc::new(Mutex::new(None));
        let reconcile = Arc::new(ReconcileState::new());
        let polls = Arc::new(Mutex::new(Vec::<bool>::new()));

        let r2 = Arc::clone(&running);
        let w2 = Arc::clone(&wake);
        let s2 = Arc::clone(&stop);
        let lp2 = Arc::clone(&last_poll);
        let rec2 = Arc::clone(&reconcile);
        let p2 = Arc::clone(&polls);

        let handle = tokio::spawn(async move {
            run_account_reconcile_loop(
                AccountReconcileLoop {
                    account_id: "acc-coalesce",
                    poll_interval: Duration::from_millis(100),
                    healthy_active_poll: HEALTHY_RECONCILE_ACTIVE_INTERVAL,
                    healthy_idle_poll: HEALTHY_RECONCILE_IDLE_INTERVAL,
                    running: &r2,
                    wake: &w2,
                    stop: &s2,
                    last_poll: &lp2,
                    reconcile: &rec2,
                    live: None,
                    orders: None,
                    rest_ok: None,
                    ws_pushes_positions: true,
                },
                || false, // degraded WS so periodic ticks would normally poll every 100ms
                |force| {
                    let lp = Arc::clone(&lp2);
                    let pl = Arc::clone(&p2);
                    async move {
                        *lp.lock().unwrap() = Some(Instant::now());
                        pl.lock().unwrap().push(force);
                    }
                },
                || async {},
            )
            .await;
        });

        // Initial startup poll(false) runs immediately.
        tokio::task::yield_now().await;
        assert_eq!(polls.lock().unwrap().as_slice(), &[false]);

        // Enter 5s post-fill grace window and fire burst wakes.
        reconcile.note_fill("acc-coalesce");
        wake.notify_one();
        tokio::task::yield_now().await;
        wake.notify_one();

        // At 300ms (< 350ms WAKE_COALESCE): woken poll has NOT fired yet, and
        // periodic ticks at 100ms / 200ms / 300ms are skipped due to 5s grace.
        tokio::time::advance(Duration::from_millis(300)).await;
        tokio::task::yield_now().await;
        assert_eq!(polls.lock().unwrap().as_slice(), &[false]);

        // Advance another 60ms (total 360ms > 350ms, still well inside 5s grace):
        // woken poll(true) fires ONCE!
        tokio::time::advance(Duration::from_millis(60)).await;
        tokio::task::yield_now().await;
        assert_eq!(polls.lock().unwrap().as_slice(), &[false, true]);

        // Another 200ms of periodic ticks during grace -> still skipped (no force=false added).
        tokio::time::advance(Duration::from_millis(200)).await;
        tokio::task::yield_now().await;
        assert_eq!(polls.lock().unwrap().as_slice(), &[false, true]);

        running.store(false, Ordering::SeqCst);
        stop.notify_waiters();
        let _ = tokio::time::timeout(Duration::from_millis(200), handle).await;
    }

    #[tokio::test]
    async fn unsettled_submitted_transitions_to_unresolved_and_releases_active_gate() {
        use crate::core::error::{VenueError, VenueResult};
        use crate::venues::ExchangeAdapter;
        use async_trait::async_trait;

        struct TransientErrorAdapter;
        #[async_trait]
        impl ExchangeAdapter for TransientErrorAdapter {
            fn id(&self) -> &str { "mock" }
            fn name(&self) -> &str { "Mock" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<crate::core::types::Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: crate::core::types::OrderRequest) -> VenueResult<crate::core::types::Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_order_by_cloid(&self, _account_id: &str, _cloid: &str) -> VenueResult<OrderInfo> {
                Err(VenueError::transport("timeout".to_string()))
            }
        }

        let orders = Arc::new(OrderStore::new());
        let sync = Arc::new(SyncManager::new());
        let bus = EventBus::new(16);
        let adapter = TransientErrorAdapter;
        let origin = "strategy:s1";

        let initial = OrderInfo {
            order_id: String::new(),
            client_order_id: "0xstucksub1".into(),
            origin: origin.into(),
            created_at: crate::core::util::now_ms(),
            updated_at: crate::core::util::now_ms(),
            ..mk_order()
        };
        orders.insert(initial.clone());
        assert!(orders.has_active_for_origin(origin));

        // 1) confirm_order_after_submit finishes without settlement -> Submitted becomes Unresolved.
        let confirmed = confirm_order_after_submit(
            &adapter,
            &orders,
            Some(sync.as_ref()),
            &bus,
            initial,
            false,
        )
        .await;
        assert_eq!(confirmed.status, OrderStatus::Unresolved);
        assert_eq!(
            orders.get("0xstucksub1").expect("stored").status,
            OrderStatus::Unresolved
        );
        assert!(
            !orders.has_active_for_origin(origin),
            "Unresolved order must not block has_active_for_origin indefinitely"
        );

        // 2) reconcile_unresolved_for_adapter also promotes >= 15s non-in-flight Submitted on transient error.
        let old_ts = crate::core::util::now_ms() - 20_000;
        let stale_sub = OrderInfo {
            order_id: String::new(),
            client_order_id: "0xstucksub2".into(),
            origin: origin.into(),
            created_at: old_ts,
            updated_at: old_ts,
            ..mk_order()
        };
        orders.insert(stale_sub);
        assert!(orders.has_active_for_origin(origin));
        reconcile_unresolved_for_adapter(&adapter, &orders, Some(sync.as_ref()), &bus, "acc-1").await;
        assert_eq!(
            orders.get("0xstucksub2").expect("stored").status,
            OrderStatus::Unresolved
        );
        assert!(!orders.has_active_for_origin(origin));
    }

    #[tokio::test]
    async fn fifth_unknown_oid_strike_does_not_overwrite_concurrent_partially_filled() {
        use crate::core::error::{VenueError, VenueResult};
        use crate::venues::ExchangeAdapter;
        use async_trait::async_trait;

        struct RacingUnknownOidAdapter {
            orders: Arc<OrderStore>,
        }
        #[async_trait]
        impl ExchangeAdapter for RacingUnknownOidAdapter {
            fn id(&self) -> &str { "mock" }
            fn name(&self) -> &str { "Mock" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<crate::core::types::Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: crate::core::types::OrderRequest) -> VenueResult<crate::core::types::Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
                // Simulate WS delivering PartiallyFilled while the 5th UNKNOWN_OID query is in flight.
                if let Some(mut cur) = self.orders.get(cloid) {
                    cur.status = OrderStatus::PartiallyFilled;
                    cur.filled_quantity = 0.4;
                    cur.remaining_quantity = 0.6;
                    cur.average_fill_price = Some(90_500.0);
                    self.orders.insert(cur);
                }
                Err(VenueError::rejected(UNKNOWN_OID.to_string()))
            }
        }

        let now = crate::core::util::now_ms();
        let orders = Arc::new(OrderStore::new());
        let bus = EventBus::new(16);
        let cloid = "0xrace-5th-strike";
        let initial = OrderInfo {
            order_id: String::new(),
            client_order_id: cloid.into(),
            status: OrderStatus::Unresolved,
            price: Some(90_500.0),
            created_at: now - 10_000,
            updated_at: now - 10_000,
            ..mk_order()
        };
        orders.insert(initial);
        for _ in 0..4 {
            orders.unknown_oid_strike(cloid, now);
        }

        let adapter = RacingUnknownOidAdapter {
            orders: Arc::clone(&orders),
        };
        reconcile_unresolved_for_adapter(&adapter, &orders, None, &bus, "acc-1").await;

        let cur = orders.get(cloid).expect("stored");
        assert_eq!(cur.status, OrderStatus::PartiallyFilled);
        assert!((cur.filled_quantity - 0.4).abs() < 1e-12);
        assert_eq!(cur.average_fill_price, Some(90_500.0));
    }

    #[tokio::test(start_paused = true)]
    async fn healthy_loop_does_not_amplify_sync_orders_on_failed_poll_or_grace() {
        let running = Arc::new(AtomicBool::new(true));
        let wake = Arc::new(tokio::sync::Notify::new());
        let stop = Arc::new(tokio::sync::Notify::new());
        // Never updated by poll_account (simulating failed polls -> acct_due always true).
        let last_poll = Arc::new(Mutex::new(None));
        let reconcile = Arc::new(ReconcileState::new());
        let order_syncs = Arc::new(AtomicUsize::new(0));

        let r2 = Arc::clone(&running);
        let w2 = Arc::clone(&wake);
        let s2 = Arc::clone(&stop);
        let lp2 = Arc::clone(&last_poll);
        let rec2 = Arc::clone(&reconcile);
        let os2 = Arc::clone(&order_syncs);
        let handle = tokio::spawn(async move {
            run_account_reconcile_loop(
                AccountReconcileLoop {
                    account_id: "acc-healthy-fail",
                    poll_interval: Duration::from_secs(1),
                    healthy_active_poll: HEALTHY_RECONCILE_ACTIVE_INTERVAL,
                    healthy_idle_poll: HEALTHY_RECONCILE_IDLE_INTERVAL,
                    running: &r2,
                    wake: &w2,
                    stop: &s2,
                    last_poll: &lp2,
                    reconcile: &rec2,
                    live: None,
                    orders: None,
                    rest_ok: None,
                    ws_pushes_positions: true,
                },
                || true, // healthy WS
                |_force| async {
                    // Simulate failed poll_account: last_poll remains None.
                },
                || {
                    let o = Arc::clone(&os2);
                    async move {
                        o.fetch_add(1, Ordering::SeqCst);
                    }
                },
            )
            .await;
        });

        // Initial startup sync_orders runs once.
        tokio::task::yield_now().await;
        assert_eq!(order_syncs.load(Ordering::SeqCst), 1);

        // Advance 5 seconds (5 ticks) with failed poll_account and inside grace:
        // sync_orders must NOT fire at 1 Hz!
        reconcile.note_fill("acc-healthy-fail");
        for _ in 0..5 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(
            order_syncs.load(Ordering::SeqCst),
            1,
            "stale acct_due must not trigger 1 Hz sync_orders"
        );

        // Advance past HEALTHY_RECONCILE_ACTIVE_INTERVAL (30s): orders_due fires sync_orders once.
        tokio::time::advance(Duration::from_secs(26)).await;
        tokio::task::yield_now().await;
        assert_eq!(order_syncs.load(Ordering::SeqCst), 2);

        running.store(false, Ordering::SeqCst);
        stop.notify_waiters();
        let _ = tokio::time::timeout(Duration::from_millis(200), handle).await;
    }

    #[tokio::test]
    async fn record_fill_delta_uses_real_oid_for_synthetic_cloid_and_skips_limit_price_fill() {
        use crate::core::error::{VenueError, VenueResult};
        use crate::venues::ExchangeAdapter;
        use async_trait::async_trait;

        struct CaptureQueryFillsAdapter {
            seen_keys: Mutex<Vec<String>>,
        }
        #[async_trait]
        impl ExchangeAdapter for CaptureQueryFillsAdapter {
            fn id(&self) -> &str { "mock" }
            fn name(&self) -> &str { "Mock" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<crate::core::types::Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: crate::core::types::OrderRequest) -> VenueResult<crate::core::types::Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_fills(&self, _account_id: &str, order_id: &str) -> VenueResult<Vec<TradeInfo>> {
                self.seen_keys
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(order_id.to_string());
                Ok(vec![])
            }
        }

        let orders = OrderStore::new();
        let bus = EventBus::new(16);
        let adapter = CaptureQueryFillsAdapter {
            seen_keys: Mutex::new(Vec::new()),
        };

        // Synthetic cloid `<account_id>:oid:<order_id>` with average_fill_price = None
        // and limit price = Some(95_000.0): must pass bare `order_id` to query_fills
        // and must NOT persist the limit price into trade_fills.
        let synth_info = OrderInfo {
            order_id: "123456".to_string(),
            client_order_id: "acc-1:oid:123456".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Filled,
            price: Some(95_000.0),
            quantity: 0.5,
            filled_quantity: 0.5,
            remaining_quantity: 0.0,
            origin: "manual".to_string(),
            created_at: 1_000,
            updated_at: 1_000,
            ..mk_order()
        };
        orders.insert(synth_info.clone());

        record_fill_delta_and_wake(
            &FillDeltaDeps {
                adapter: &adapter,
                orders: &orders,
                sync: None,
                bus: &bus,
            },
            &synth_info,
            &synth_info,
            Instant::now(),
        )
        .await;

        assert_eq!(
            adapter
                .seen_keys
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_slice(),
            &["123456"]
        );
        assert!(
            orders.list_fills().is_empty(),
            "limit price must never be persisted into trade_fills when average_fill_price is None"
        );

        // When average_fill_price is Some(positive finite), synthetic fill IS recorded.
        let mut with_avg = synth_info;
        with_avg.average_fill_price = Some(94_100.5);
        record_fill_delta_and_wake(
            &FillDeltaDeps {
                adapter: &adapter,
                orders: &orders,
                sync: None,
                bus: &bus,
            },
            &with_avg,
            &with_avg,
            Instant::now(),
        )
        .await;
        let fills = orders.list_fills();
        assert_eq!(fills.len(), 1);
        assert!((fills[0].price - 94_100.5).abs() < 1e-12);
    }

    mod watermark_props {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #[test]
            fn prop_watermark_monotonic_across_arbitrary_sequences(
                ops in proptest::collection::vec((0u8..3, 0u64..100_000), 1..64),
            ) {
                let base = Instant::now();
                let mut wm = SyncWatermark::new();
                let mut high_water: Option<Instant> = None;

                for (kind, offset_ms) in ops {
                    let ts = base + Duration::from_millis(offset_ms);
                    match kind {
                        0 => {
                            let expected = high_water.map(|hw| ts >= hw).unwrap_or(true);
                            let accepted = wm.accept_snapshot(ts);
                            prop_assert_eq!(accepted, expected);
                            if expected {
                                high_water = Some(ts);
                            }
                        }
                        1 => {
                            wm.note_ws_position_snapshot(ts);
                            high_water = Some(high_water.map(|hw| hw.max(ts)).unwrap_or(ts));
                        }
                        _ => {
                            wm.note_fill(ts);
                            high_water = Some(high_water.map(|hw| hw.max(ts)).unwrap_or(ts));
                        }
                    }
                    prop_assert_eq!(wm.high_water(), high_water);
                }
            }

            #[test]
            fn prop_watermark_multi_account_isolation_and_removal(
                ops in proptest::collection::vec(
                    (0u8..4, 0u8..4, 0u64..100_000),
                    1..80
                )
            ) {
                let base = Instant::now();
                let state = ReconcileState::new();
                let mut model: HashMap<String, Instant> = HashMap::new();

                for (acct_idx, kind, offset_ms) in ops {
                    let acct = format!("acct-{acct_idx}");
                    let ts = base + Duration::from_millis(offset_ms);
                    match kind {
                        0 => {
                            state.remove_account(&acct);
                            model.remove(&acct);
                            prop_assert_eq!(state.last_watermark(&acct), None);
                        }
                        1 => {
                            let expected = model.get(&acct).map(|&hw| ts >= hw).unwrap_or(true);
                            let actual = state.accept_snapshot(&acct, ts);
                            prop_assert_eq!(actual, expected);
                            if expected {
                                model.insert(acct.clone(), ts);
                            }
                        }
                        2 => {
                            state.note_ws_position_snapshot(&acct, ts);
                            let next = model.get(&acct).map(|&hw| hw.max(ts)).unwrap_or(ts);
                            model.insert(acct.clone(), next);
                        }
                        _ => {
                            state.note_fill_at(&acct, ts);
                            let next = model.get(&acct).map(|&hw| hw.max(ts)).unwrap_or(ts);
                            model.insert(acct.clone(), next);
                        }
                    }
                    prop_assert_eq!(state.last_watermark(&acct), model.get(&acct).copied());
                }
            }
        }
    }

    #[test]
    fn format_order_log_label_and_price_formats_tpsl_and_trigger() {
        let mut info = OrderInfo {
            order_id: "1".into(),
            client_order_id: "c1".into(),
            exchange_id: "hyperliquid".into(),
            side: "sell".into(),
            order_type: "trigger".into(),
            status: OrderStatus::Open,
            price: Some(95000.0),
            quantity: 0.1,
            remaining_quantity: 0.1,
            trigger_px: Some(100000.0),
            tpsl: Some("tp".into()),
            reduce_only: true,
            origin: "protect:test".into(),
            created_at: 0,
            updated_at: 0,
            ..mk_order()
        };
        let (lbl, px) = format_order_log_label_and_price(&info, "[已挂单]");
        assert_eq!(lbl, "[止盈]");
        assert!(px.contains("触发 100000") && px.contains("限价 95000"));

        info.tpsl = Some("sl".into());
        assert_eq!(format_order_log_label_and_price(&info, "[已挂单]").0, "[止损]");

        info.tpsl = None;
        assert_eq!(format_order_log_label_and_price(&info, "[已挂单]").0, "[条件单]");

        info.trigger_px = None;
        let (lbl2, px2) = format_order_log_label_and_price(&info, "[已受理]");
        assert_eq!(lbl2, "[已受理]");
        assert_eq!(px2, "@ 95000");
    }

    #[tokio::test]
    async fn reconcile_order_stops_vwap_backfill_on_non_positive_fills() {
        struct NonPositiveFillAdapter {
            order: OrderInfo,
            calls: std::sync::atomic::AtomicU32,
        }

        #[async_trait::async_trait]
        impl ExchangeAdapter for NonPositiveFillAdapter {
            fn id(&self) -> &str { "mock" }
            fn name(&self) -> &str { "Mock" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<crate::core::types::Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: crate::core::types::OrderRequest) -> VenueResult<crate::core::types::Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_order_by_oid(&self, _account_id: &str, _oid: u64) -> VenueResult<OrderInfo> {
                Ok(self.order.clone())
            }
            async fn query_fills(&self, _account_id: &str, _order_id: &str) -> VenueResult<Vec<TradeInfo>> {
                self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(vec![TradeInfo {
                    trade_id: "local:synth-non-pos".to_string(),
                    exchange_id: "mock".to_string(),
                    order_id: self.order.order_id.clone(),
                    client_order_id: self.order.client_order_id.clone(),
                    account_id: self.order.account_id.clone(),
                    symbol: self.order.symbol.clone(),
                    side: self.order.side.clone(),
                    price: 0.0,
                    quantity: 0.0,
                    fee: None,
                    fee_currency: None,
                    timestamp: 1_000,
                }])
            }
        }

        let info = OrderInfo {
            order_id: "998877".to_string(),
            client_order_id: "acc-vwap:oid:998877".to_string(),
            account_id: "acc-vwap".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Filled,
            price: Some(95_000.0),
            quantity: 0.5,
            filled_quantity: 0.5,
            remaining_quantity: 0.0,
            origin: "manual".to_string(),
            created_at: 1_000,
            updated_at: 1_000,
            ..mk_order()
        };
        let orders = OrderStore::new();
        orders.insert(info.clone());
        let bus = EventBus::new(16);
        let adapter = NonPositiveFillAdapter {
            order: info.clone(),
            calls: std::sync::atomic::AtomicU32::new(0),
        };

        for _ in 0..5 {
            let out = reconcile_order_inner_with_unknown_oid(
                &adapter,
                &orders,
                None,
                &bus,
                &info,
                false,
                None,
            )
            .await
            .0;
            assert!(out.average_fill_price.is_none());
        }

        assert_eq!(
            adapter.calls.load(std::sync::atomic::Ordering::SeqCst),
            3,
            "query_fills must stop retrying after MAX_VWAP_BACKFILL_ATTEMPTS when fills do not populate average_fill_price"
        );
    }

    #[test]
    fn record_synthetic_fill_for_rejects_non_finite_and_non_positive() {
        let orders = OrderStore::new();
        let info = OrderInfo {
            order_id: "oid-sf".to_string(),
            client_order_id: "cloid-sf".to_string(),
            account_id: "acc-sf".to_string(),
            status: OrderStatus::Filled,
            filled_quantity: 1.0,
            remaining_quantity: 0.0,
            average_fill_price: Some(100.0),
            created_at: 1_000,
            updated_at: 1_000,
            ..mk_order()
        };
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.0, -1.0] {
            record_synthetic_fill_for(&orders, &info, "oid-sf", "buy", bad, 100.0, 1_000);
            record_synthetic_fill_for(&orders, &info, "oid-sf", "buy", 1.0, bad, 1_000);
        }
        assert!(orders.list_fills().is_empty());
        record_synthetic_fill_for(&orders, &info, "oid-sf", "buy", 0.5, 100.0, 1_000);
        assert_eq!(orders.list_fills().len(), 1);
    }

    #[test]
    fn apply_cum_fill_deduped_does_not_advance_watermark_on_zero_price_or_bad_side() {
        let orders = OrderStore::new();
        let bus = crate::bus::EventBus::new(16);
        let sync = crate::market::sync::SyncManager::new();
        let now = Instant::now();
        // Seed live account entry so SyncManager::apply_fill can apply fills.
        sync.live_map().write().unwrap().insert(
            "acc-wm".to_string(),
            crate::core::types::AccountLive {
                account_id: "acc-wm".to_string(),
                adapter_id: "hyperliquid".to_string(),
                wallet_key: None,
                status: "ok".to_string(),
                latency_ms: Some(10),
                equity_usd: 1_000.0,
                available_usd: Some(1_000.0),
                pnl_usd: Some(0.0),
                currency: "USDC".to_string(),
                positions: vec![],
                source: "ws".to_string(),
                degraded: false,
                error: None,
                ts: 1_000,
            },
        );
        // First update arrives with cum_qty > 0 but missing/zero fill_price -> must NOT advance watermark.
        apply_cum_fill_deduped(
            &orders,
            Some(&sync),
            &bus,
            &CumFillApply {
                account_id: "acc-wm",
                order_key: "oid-wm-1",
                symbol: "BTC",
                side: "buy",
                cum_qty: 1.5,
                fill_price: 0.0,
                fill_ts: now,
            },
        );
        assert!(
            sync.get_live("acc-wm")
                .map(|l| l.positions.is_empty())
                .unwrap_or(true),
            "zero-price fill must not mutate position"
        );
        // Invalid side must also NOT advance watermark.
        apply_cum_fill_deduped(
            &orders,
            Some(&sync),
            &bus,
            &CumFillApply {
                account_id: "acc-wm",
                order_key: "oid-wm-1",
                symbol: "BTC",
                side: "unknown",
                cum_qty: 1.5,
                fill_price: 100.0,
                fill_ts: now,
            },
        );
        // Now the real fill price arrives for the same cum_qty -> must apply full 1.5 delta.
        apply_cum_fill_deduped(
            &orders,
            Some(&sync),
            &bus,
            &CumFillApply {
                account_id: "acc-wm",
                order_key: "oid-wm-1",
                symbol: "BTC",
                side: "buy",
                cum_qty: 1.5,
                fill_price: 100.0,
                fill_ts: now,
            },
        );
        let live = sync.get_live("acc-wm").expect("live account");
        assert_eq!(live.positions.len(), 1);
        assert!((live.positions[0].qty - 1.5).abs() < 1e-9);
        assert!((live.positions[0].entry_price - 100.0).abs() < 1e-9);
    }

    #[test]
    fn lit_46_12_ws_trade_then_binding_then_cum_fill_applies_23_06_once() {
        let bus = EventBus::new(16);
        let sync = crate::market::sync::SyncManager::new();
        let orders = OrderStore::new();
        sync.live_map().write().unwrap().insert(
            "acc-lit".to_string(),
            crate::core::types::AccountLive {
                account_id: "acc-lit".to_string(),
                adapter_id: "lighter".to_string(),
                wallet_key: None,
                status: "connected".to_string(),
                latency_ms: None,
                equity_usd: 1000.0,
                available_usd: Some(1000.0),
                pnl_usd: Some(0.0),
                currency: "USDC".to_string(),
                positions: vec![],
                source: "ws".to_string(),
                degraded: false,
                error: None,
                ts: 0,
            },
        );
        let now = Instant::now();

        // 1. Out-of-order WS trade fill arrives keyed by order_id BEFORE place_order binds order_id <-> cloid.
        let ws_delta = orders.note_applied_trade_fill_with_alias(
            "acc-lit",
            "lit-oid-42",
            Some("0xcloid-lit-42"),
            "tid-lit-1",
            23.06,
        );
        assert!((ws_delta - 23.06).abs() < 1e-12);
        sync.apply_fill("acc-lit", "LIT", "buy", ws_delta, 1.5);

        // 2. place_order binds cloid <-> order_id in OrderStore.
        orders.insert(OrderInfo {
            order_id: "lit-oid-42".to_string(),
            client_order_id: "0xcloid-lit-42".to_string(),
            exchange_id: "lighter".to_string(),
            account_id: "acc-lit".to_string(),
            symbol: "LIT".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Filled,
            price: Some(1.5),
            quantity: 23.06,
            filled_quantity: 23.06,
            remaining_quantity: 0.0,
            average_fill_price: Some(1.5),
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            error: None,
            origin: String::new(),
            created_at: 0,
            updated_at: 0,
        });

        // 3. REST/WS cum_fill keyed by cloid must NOT double-count (position stays 23.06, never 46.12).
        apply_cum_fill_deduped(
            &orders,
            Some(&sync),
            &bus,
            &CumFillApply {
                account_id: "acc-lit",
                order_key: "0xcloid-lit-42",
                symbol: "LIT",
                side: "buy",
                cum_qty: 23.06,
                fill_price: 1.5,
                fill_ts: now,
            },
        );
        let live = sync.get_live("acc-lit").expect("live account");
        assert_eq!(live.positions.len(), 1);
        assert!(
            (live.positions[0].qty - 23.06).abs() < 1e-9,
            "LIT position must be 23.06 (never 46.12), got {}",
            live.positions[0].qty
        );
    }

    #[test]
    fn format_order_log_and_outcome_trim_float_tail_noise() {
        let bus = EventBus::new(16);
        let mut rx = bus.subscribe();
        let noisy = 36.19000000000001_f64;

        let open_order = OrderInfo {
            order_id: "oid-noise-1".to_string(),
            client_order_id: "cloid-noise-1".to_string(),
            status: OrderStatus::Open,
            price: Some(noisy),
            quantity: noisy,
            filled_quantity: 0.0,
            remaining_quantity: noisy,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            ..mk_order()
        };
        let (_, px_str) = format_order_log_label_and_price(&open_order, "[已挂单]");
        assert_eq!(px_str, "@ 36.19");

        let tp_order = OrderInfo {
            trigger_px: Some(noisy),
            tpsl: Some("tp".to_string()),
            ..open_order.clone()
        };
        let (label, tp_px_str) = format_order_log_label_and_price(&tp_order, "[已挂单]");
        assert_eq!(label, "[止盈]");
        assert_eq!(tp_px_str, "触发 36.19 / 限价 36.19");

        let filled_order = OrderInfo {
            status: OrderStatus::Filled,
            filled_quantity: noisy,
            remaining_quantity: 0.0,
            average_fill_price: Some(noisy),
            ..open_order
        };
        log_order_outcome(&bus, "[REST]", &filled_order);
        let mut saw_clean = false;
        while let Ok(ev) = rx.try_recv() {
            if let crate::bus::AppEvent::Log(entry) = ev {
                assert!(
                    !entry.message.contains("36.190000"),
                    "log should not contain IEEE 754 float tail: {}",
                    entry.message
                );
                if entry.message.contains("36.19") && entry.message.contains("[已成交]") {
                    saw_clean = true;
                }
            }
        }
        assert!(saw_clean, "expected clean [已成交] log containing 36.19");
    }

    #[tokio::test]
    async fn reconcile_order_does_not_duplicate_fill_log_when_already_filled() {
        struct StaticOrderAdapter {
            order: OrderInfo,
        }

        #[async_trait::async_trait]
        impl ExchangeAdapter for StaticOrderAdapter {
            fn id(&self) -> &str { "mock" }
            fn name(&self) -> &str { "Mock" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<crate::core::types::Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: crate::core::types::OrderRequest) -> VenueResult<crate::core::types::Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_order_by_oid(&self, _account_id: &str, _oid: u64) -> VenueResult<OrderInfo> {
                Ok(self.order.clone())
            }
            async fn query_order_by_cloid(&self, _account_id: &str, _cloid: &str) -> VenueResult<OrderInfo> {
                Ok(self.order.clone())
            }
        }

        let open_snapshot = OrderInfo {
            order_id: "445566".to_string(),
            client_order_id: "cloid-dedup-445566".to_string(),
            account_id: "acc-dedup".to_string(),
            exchange_id: "mock".to_string(),
            status: OrderStatus::Open,
            price: Some(10.0),
            quantity: 2.0,
            filled_quantity: 0.0,
            remaining_quantity: 2.0,
            average_fill_price: None,
            ..mk_order()
        };
        let filled_remote = OrderInfo {
            status: OrderStatus::Filled,
            filled_quantity: 2.0,
            remaining_quantity: 0.0,
            average_fill_price: Some(10.0),
            ..open_snapshot.clone()
        };
        let orders = OrderStore::new();
        orders.insert(open_snapshot.clone());
        let bus = EventBus::new(32);
        let mut rx = bus.subscribe();
        let adapter = StaticOrderAdapter { order: filled_remote };

        // First reconcile transitions Open -> Filled and emits [REST] [已成交] once.
        let (first, _) =
            reconcile_order_with_unknown_oid(&adapter, &orders, None, &bus, &open_snapshot).await;
        assert_eq!(first.status, OrderStatus::Filled);

        // Second reconcile with STALE open_snapshot must NOT emit a duplicate [REST] [已成交].
        let (second, _) =
            reconcile_order_with_unknown_oid(&adapter, &orders, None, &bus, &open_snapshot).await;
        assert_eq!(second.status, OrderStatus::Filled);

        let mut rest_fill_logs = 0usize;
        while let Ok(ev) = rx.try_recv() {
            if let crate::bus::AppEvent::Log(entry) = ev {
                if entry.message.contains("[REST]") && entry.message.contains("[已成交]") {
                    rest_fill_logs += 1;
                }
            }
        }
        assert_eq!(rest_fill_logs, 1, "expected exactly 1 [REST] [已成交] log");
    }

    #[tokio::test]
    async fn reconcile_unresolved_clears_unknown_oid_on_partially_filled() {
        struct PartialOrderAdapter {
            order: OrderInfo,
        }

        #[async_trait::async_trait]
        impl ExchangeAdapter for PartialOrderAdapter {
            fn id(&self) -> &str { "mock" }
            fn name(&self) -> &str { "Mock" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<crate::core::types::Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: crate::core::types::OrderRequest) -> VenueResult<crate::core::types::Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_order_by_cloid(&self, _account_id: &str, _cloid: &str) -> VenueResult<OrderInfo> {
                Ok(self.order.clone())
            }
        }

        let now = crate::core::util::now_ms();
        let cloid = "0xclear-on-partial";
        let initial = OrderInfo {
            order_id: String::new(),
            client_order_id: cloid.into(),
            status: OrderStatus::Unresolved,
            price: Some(100.0),
            created_at: now - 10_000,
            updated_at: now - 10_000,
            ..mk_order()
        };
        let partial = OrderInfo {
            order_id: "998877".into(),
            status: OrderStatus::PartiallyFilled,
            filled_quantity: 0.5,
            remaining_quantity: 0.5,
            average_fill_price: Some(100.0),
            ..initial.clone()
        };
        let orders = OrderStore::new();
        orders.insert(initial);
        for _ in 0..4 {
            orders.unknown_oid_strike(cloid, now);
        }
        let bus = EventBus::new(16);
        let adapter = PartialOrderAdapter { order: partial };

        reconcile_unresolved_for_adapter(&adapter, &orders, None, &bus, "acc-1").await;

        // If PartiallyFilled cleared the 4 prior strikes, a subsequent strike must start at 1 (not 5).
        assert_eq!(orders.unknown_oid_strike(cloid, now), 1);
    }

    #[tokio::test]
    async fn fifth_unknown_oid_strike_preserves_strikes_when_fail_declined_while_still_unresolved() {
        struct InFlightUnknownOidAdapter {
            orders: Arc<OrderStore>,
        }

        #[async_trait::async_trait]
        impl ExchangeAdapter for InFlightUnknownOidAdapter {
            fn id(&self) -> &str { "mock" }
            fn name(&self) -> &str { "Mock" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<crate::core::types::Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: crate::core::types::OrderRequest) -> VenueResult<crate::core::types::Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
                // Keep status Unresolved while marking the order in_flight so fail_if_still_in declines.
                std::mem::forget(self.orders.mark_in_flight(cloid.to_string()));
                Err(VenueError::rejected(UNKNOWN_OID.to_string()))
            }
        }

        let now = crate::core::util::now_ms();
        let cloid = "0xpreserve-on-inflight-decline";
        let initial = OrderInfo {
            order_id: String::new(),
            client_order_id: cloid.into(),
            status: OrderStatus::Unresolved,
            price: Some(100.0),
            created_at: now - 10_000,
            updated_at: now - 10_000,
            ..mk_order()
        };
        let orders = Arc::new(OrderStore::new());
        orders.insert(initial);
        for _ in 0..4 {
            orders.unknown_oid_strike(cloid, now);
        }
        let bus = EventBus::new(16);
        let adapter = InFlightUnknownOidAdapter {
            orders: Arc::clone(&orders),
        };

        reconcile_unresolved_for_adapter(&adapter, &orders, None, &bus, "acc-1").await;

        assert_eq!(orders.get(cloid).expect("stored").status, OrderStatus::Unresolved);
        // Strikes must NOT have been cleared while status remained Unresolved.
        assert!(orders.unknown_oid_strike(cloid, now) >= 6);
    }

    #[tokio::test]
    async fn zombie_open_and_partial_orders_converge_on_unknown_oid_and_break_on_429() {
        use crate::core::types::{Order, OrderRequest};
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct StormAdapter {
            mode_rate_limit: bool,
            calls: AtomicUsize,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for StormAdapter {
            fn id(&self) -> &str { "popdex" }
            fn name(&self) -> &str { "PopDEX" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                Err(VenueError::rejected("unused"))
            }
            async fn cancel_order(&self, _a: &str, _o: &str, _s: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_order_by_cloid(&self, _a: &str, _c: &str) -> VenueResult<OrderInfo> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                if self.mode_rate_limit {
                    Err(VenueError::rate_limited(Some(429), "429 storm"))
                } else {
                    Err(VenueError::rejected(UNKNOWN_OID.to_string()))
                }
            }
        }

        let now = crate::core::util::now_ms();
        let orders = Arc::new(OrderStore::new());
        // Seed 10 Open + 10 PartiallyFilled zombie orders older than 15s.
        for i in 0..20 {
            let is_partial = i >= 10;
            orders.insert(OrderInfo {
                order_id: format!("oid-{i}"),
                client_order_id: format!("cloid-{i}"),
                status: if is_partial { OrderStatus::PartiallyFilled } else { OrderStatus::Open },
                quantity: 1.0,
                filled_quantity: if is_partial { 0.4 } else { 0.0 },
                remaining_quantity: if is_partial { 0.6 } else { 1.0 },
                created_at: now - 30_000,
                updated_at: now - 30_000,
                ..mk_order()
            });
        }
        let bus = EventBus::new(64);

        // Part A: On HTTP 429, sync loop MUST break on the very first RateLimited error (1 call, not 20).
        let rl_adapter = StormAdapter {
            mode_rate_limit: true,
            calls: AtomicUsize::new(0),
        };
        let _ = sync_open_orders_for_adapter(&rl_adapter, &orders, None, &bus, "acc-1").await;
        assert_eq!(
            rl_adapter.calls.load(Ordering::SeqCst),
            1,
            "sync_open_orders_for_adapter must break immediately on first RateLimited"
        );

        // Part B: On repeated UNKNOWN_OID, after 5 cycles all 20 zombie Open/PartiallyFilled orders converge to Canceled.
        let zombie_adapter = StormAdapter {
            mode_rate_limit: false,
            calls: AtomicUsize::new(0),
        };
        for _ in 0..5 {
            let _ = sync_open_orders_for_adapter(&zombie_adapter, &orders, None, &bus, "acc-1").await;
        }
        for i in 0..20 {
            let st = orders.get(&format!("cloid-{i}")).expect("stored");
            assert_eq!(st.status, OrderStatus::Canceled, "zombie order {i} must converge to Canceled");
            if i >= 10 {
                assert!(
                    (st.filled_quantity - 0.4).abs() < 1e-9,
                    "PartiallyFilled zombie must preserve filled_quantity"
                );
            }
        }
        // Part C: P1-1 — merge_open_orders must report changed=true when discovering a missing order_id.
        let orders2 = OrderStore::new();
        orders2.insert(OrderInfo {
            order_id: String::new(),
            client_order_id: "cloid-discover".into(),
            status: OrderStatus::Open,
            quantity: 1.0,
            remaining_quantity: 1.0,
            ..mk_order()
        });
        let (changed_orders, _missing) = orders2.merge_open_orders(
            "acc-1",
            &[Order {
                order_id: "999001".into(),
                client_order_id: "cloid-discover".into(),
                exchange_id: "popdex".into(),
                account_id: "acc-1".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                order_type: "limit".into(),
                quantity: 1.0,
                price: Some(100.0),
                status: OrderStatus::Open,
                ts: now,
                trigger_px: None,
                tpsl: None,
                filled_quantity: 0.0,
                average_fill_price: None,
                reduce_only: false,
                is_position_tpsl: false,
            }],
        );
        assert!(!changed_orders.is_empty(), "discovering missing order_id must mark merge_open_orders as changed");
        assert_eq!(orders2.get("cloid-discover").unwrap().order_id, "999001");
    }

    #[tokio::test]
    async fn sync_open_orders_preserves_unknown_oid_strikes_on_transient_error() {
        use crate::core::types::{Order, OrderRequest};
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct FlakyUnknownAdapter {
            step: AtomicUsize,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for FlakyUnknownAdapter {
            fn id(&self) -> &str { "popdex" }
            fn name(&self) -> &str { "PopDEX" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                Err(VenueError::rejected("unused"))
            }
            async fn cancel_order(&self, _a: &str, _o: &str, _s: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_order_by_cloid(&self, _a: &str, _c: &str) -> VenueResult<OrderInfo> {
                let s = self.step.fetch_add(1, Ordering::SeqCst);
                if s == 2 {
                    Err(VenueError::transport("transient 503"))
                } else {
                    Err(VenueError::rejected(UNKNOWN_OID.to_string()))
                }
            }
        }
        let orders = OrderStore::new();
        let bus = EventBus::new(16);
        let now = crate::core::util::now_ms();
        orders.insert(OrderInfo {
            order_id: "oid-flaky".into(),
            client_order_id: "cloid-flaky".into(),
            status: OrderStatus::Open,
            quantity: 1.0,
            remaining_quantity: 1.0,
            created_at: now - 30_000,
            updated_at: now - 30_000,
            ..mk_order()
        });
        let adapter = FlakyUnknownAdapter { step: AtomicUsize::new(0) };
        // Steps 0,1 = UNKNOWN_OID (2 strikes); Step 2 = transient 503 (must NOT reset); Steps 3,4,5 = UNKNOWN_OID (5 strikes -> converge)
        for _ in 0..6 {
            let _ = sync_open_orders_for_adapter(&adapter, &orders, None, &bus, "acc-1").await;
        }
        assert_eq!(
            orders.get("cloid-flaky").unwrap().status,
            OrderStatus::Canceled,
            "transient REST error must not reset accumulated unknown_oid strikes"
        );
    }
}
