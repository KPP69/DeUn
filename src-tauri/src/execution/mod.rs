//! Execution engine: the only path from a trading
//! intent to an adapter.
//!
//! Pipeline: 下单意图 → Execution Engine（内联硬安全不变量 + 精度对齐） → Adapter.
//! Nothing — no page, no command, no other module — calls an adapter's
//! `place_order` / `cancel_order` directly; every write goes through here.
//!
//! Rules the engine enforces:
//! - Prices / quantities are aligned to the catalog tick / step in
//!   Decimal before the gateway sees them (buy rounds down,
//!   sell rounds up); the gateway re-verifies alignment.
//! - While an order is Unresolved, a duplicate submission of the
//!   same intent is rejected — the user must reconcile first.
//! - A write whose outcome is unknown (`VenueError::UnknownOutcome`)
//!   becomes Unresolved and is reconciled by cloid immediately;
//!   a timeout is never treated as a fill.
//! - Cancels wait for their result: the cancel is submitted, then
//!   the order is queried — canceled / already filled /
//!   partially-filled-then-canceled / unknown are all recorded.
//! - Fills are applied once only (the delta vs. the previously
//!   recorded filled quantity), then the local position estimate is
//!   updated and a reconciliation is triggered after the grace.
//! - Gateway rejections do NOT count toward the auto-pause counter:
//!   a rejection is the gateway working, not an anomaly. Exchange
//!   failures (UnknownOutcome, definite rejections) do.


pub mod hedge;

use std::sync::Arc;

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use crate::bus::EventBus;
use crate::core::error::VenueError;
use crate::core::precision::{
    align_down, align_price_for_order_type, align_up, is_aligned, to_decimal,
};
use crate::venues::hyperliquid::signing;
use crate::core::types::{Order, OrderInfo, OrderRequest, OrderStatus};
use crate::data_engine::realtime::RealtimeEngine;
use crate::market::catalog::MarketCatalog;
use crate::market::sync::SyncManager;
use crate::store::orders::OrderStore;
use crate::venues::ExchangeAdapter;

/// Everything the engine needs, passed explicitly so the pipeline
/// stays testable without the whole app state.
#[derive(Clone)]
pub struct ExecDeps {
    pub orders: Arc<OrderStore>,
    pub sync: Arc<SyncManager>,
    pub streams: Arc<RealtimeEngine>,
    pub catalog: Arc<MarketCatalog>,
    pub bus: EventBus,
}

fn resolve_catalog_instrument(
    catalog: &MarketCatalog,
    exchange_id: &str,
    symbol: &str,
) -> (String, Option<f64>, Option<f64>) {
    if let Some(ins) = catalog.get_exact(exchange_id, symbol) {
        (ins.symbol, ins.tick_size, ins.step_size)
    } else if let Some(row) = catalog
        .search(symbol, std::slice::from_ref(&exchange_id.to_string()))
        .into_iter()
        .find(|r| r.symbol.eq_ignore_ascii_case(symbol))
    {
        (row.symbol, row.tick_size, row.step_size)
    } else {
        (symbol.to_string(), None, None)
    }
}

#[inline]
fn order_key_for<'a>(order_id: &'a str, cloid: &'a str) -> &'a str {
    if !order_id.is_empty() {
        order_id
    } else {
        cloid
    }
}

fn maybe_record_synthetic_fill(
    orders: &OrderStore,
    info: &OrderInfo,
    order_key: &str,
    fill_qty: f64,
    resolved_avg: Option<f64>,
    now_ts: i64,
) {
    if let Some(avg_px) = resolved_avg.filter(|p| p.is_finite() && *p > 0.0) {
        crate::reconcile::record_synthetic_fill_for(
            orders,
            info,
            order_key,
            &info.side,
            fill_qty,
            avg_px,
            now_ts,
        );
    }
}

/// Configure leverage before opening a position. Venues that do not support
/// `set_leverage` return `VenueError::Unsupported`, which is treated as `Ok(())`;
/// missing adapters and hard `set_leverage` errors return `Err(...)`.
pub async fn ensure_leverage(
    deps: &ExecDeps,
    account_id: &str,
    symbol: &str,
    leverage: u32,
) -> Result<(), String> {
    if leverage == 0 {
        return Ok(());
    }
    if deps.sync.cached_leverage(account_id, symbol) == Some(leverage) {
        return Ok(());
    }
    let Some(adapter) = deps.sync.adapter(account_id) else {
        return Err(format!(
            "账户 {} 未连接，无法设置 {symbol} 杠杆 {leverage}x",
            deps.bus.account_tag(account_id)
        ));
    };
    match adapter.set_leverage(symbol, leverage).await {
        Ok(()) | Err(VenueError::Unsupported(_)) => {
            deps.sync.set_cached_leverage(account_id, symbol, leverage);
            Ok(())
        }
        Err(e) => {
            deps.sync.invalidate_leverage_symbol(account_id, symbol);
            let msg = format!(
                "[REST] {} 设置 {symbol} 杠杆 {leverage}x 失败：{e}",
                deps.bus.account_tag(account_id)
            );
            log(deps, "warn", msg.clone());
            Err(msg)
        }
    }
}

/// A manual order intent from the Trading page.
#[derive(Clone)]
pub struct PlaceIntent {
    pub account_id: String,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    pub quantity: f64,
    pub price: f64,
    /// Reduce-only (strategy fill-balancing; manual close / TP/SL).
    pub reduce_only: bool,
    /// Trigger (TP/SL) price — when set, the order is a trigger
    /// order (wire "t" is the trigger variant, grouping
    /// "positionTpsl"). `price` is the wire limit price `p`: for a
    /// stop-loss place_order pre-buffers it 3% beyond the trigger
    /// (SL_SLIPPAGE_BPS); for a take-profit it equals the trigger.
    pub trigger_px: Option<f64>,
    /// Trigger purpose: "tp" | "sl" (required with `trigger_px`).
    pub tpsl: Option<String>,
    /// After the trigger fires, execute at market (default true;
    /// resolved in the adapter). Ignored for non-trigger orders.
    pub is_market: Option<bool>,
    /// Explicit V3.1 market-vs-limit trigger execution flag (passed
    /// through to `OrderRequest.trigger_is_market`).
    pub trigger_is_market: Option<bool>,
    /// "manual", "strategy:<id>", "rescue:<id>", or "protect:<id>" — carried onto the order record.
    pub origin: String,
    /// Optional pre-armed client order id (for Maker loops subscribing to WS before send).
    pub client_order_id: Option<String>,
    /// Optional explicit market-trigger slippage override in bps (e.g. Some(500) for ±5% protection TP/SL).
    pub trigger_slippage_bps: Option<i64>,
}

impl PlaceIntent {
    /// Standard IOC (marketable limit) order intent.
    pub fn ioc(
        account_id: impl Into<String>,
        symbol: impl Into<String>,
        side: impl Into<String>,
        quantity: f64,
        price: f64,
        reduce_only: bool,
        origin: impl Into<String>,
    ) -> Self {
        Self {
            account_id: account_id.into(),
            symbol: symbol.into(),
            side: side.into(),
            order_type: "ioc".to_string(),
            quantity,
            price,
            reduce_only,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            origin: origin.into(),
            client_order_id: None,
            trigger_slippage_bps: None,
        }
    }

    /// Resting post-only limit order intent (Maker leg).
    pub fn post_only(
        account_id: impl Into<String>,
        symbol: impl Into<String>,
        side: impl Into<String>,
        quantity: f64,
        price: f64,
        reduce_only: bool,
        origin: impl Into<String>,
    ) -> Self {
        Self {
            order_type: "post_only".to_string(),
            ..Self::ioc(account_id, symbol, side, quantity, price, reduce_only, origin)
        }
    }

    pub fn with_cloid(mut self, cloid: Option<String>) -> Self {
        self.client_order_id = cloid;
        self
    }
}


fn log(deps: &ExecDeps, level: &str, message: String) {
    deps.bus.log(level, "委托", message);
}

fn origin_tag(origin: &str) -> &'static str {
    if origin == "manual" {
        "手动"
    } else if origin.starts_with("rescue:") {
        "补平"
    } else if origin.starts_with("protect:") {
        "保护"
    } else if origin.starts_with("strategy:") {
        "策略"
    } else {
        "系统"
    }
}

fn live_of(deps: &ExecDeps, account_id: &str) -> Option<crate::core::types::AccountLive> {
    deps.sync.get_live(account_id)
}

/// D8: stop-loss slippage buffer, in basis points (3%). For a market
/// trigger (isMarket=true) the wire limit price `p` is still the
/// worst-acceptable price after the trigger — the official SDK
/// example `basic_tpsl.py` sets the stop's limit ~3-4% beyond the
/// trigger (and the take-profit's limit equal to it). A stop whose
/// `p` equals its trigger can rest unfilled through a gap, so a
/// stop-loss gets its `p` set 3% beyond the trigger price; a
/// take-profit hugs the trigger price.
const SL_SLIPPAGE_BPS: i64 = 300;

/// Hard pre-trade notional ceiling for a single non-reduce-only order ($10M USD).
pub const MAX_SINGLE_ORDER_NOTIONAL_USD: f64 = 10_000_000.0;

/// Pure pre-trade notional sanity guardrail: for non-reduce-only orders with a
/// price, `qty * price` must be finite, strictly positive, and within
/// `MAX_SINGLE_ORDER_NOTIONAL_USD`. Reduce-only orders are never blocked by
/// the notional ceiling.
pub fn validate_pre_trade_notional(
    qty: f64,
    price: Option<f64>,
    reduce_only: bool,
) -> Result<(), String> {
    if reduce_only {
        return Ok(());
    }
    let Some(px) = price else {
        return Ok(());
    };
    if !qty.is_finite() || !px.is_finite() || qty <= 0.0 || px <= 0.0 {
        return Err("订单数量与价格必须为有限正数".to_string());
    }
    let notional = qty * px;
    if !notional.is_finite() || notional <= 0.0 {
        return Err("订单名义价值无效（非有限正数）".to_string());
    }
    if notional > MAX_SINGLE_ORDER_NOTIONAL_USD {
        return Err(format!(
            "单笔订单名义价值 ${notional:.2} 超过安全上限 ${MAX_SINGLE_ORDER_NOTIONAL_USD:.0}"
        ));
    }
    Ok(())
}

/// Single-leg pre-trade margin cap fallback when leverage is unset (conservative 5x instead of assuming max venue leverage).
const SINGLE_LEG_UNKNOWN_LEVERAGE_FALLBACK: f64 = 5.0;
/// Shared-wallet dual-leg combined margin pool fallback when leverage is unset (strict 1x fail-closed).
const SHARED_POOL_UNKNOWN_LEVERAGE_FALLBACK: f64 = 1.0;

/// Pure pre-trade margin cap circuit breaker for non-`reduce_only` orders on
/// live-synced accounts.
///
/// - `reduce_only == true` always passes (never blocks de-risking or flattening).
/// - When `live` is `Some(l)` and `!reduce_only`, `available_usd` must be `Some`,
///   finite, and strictly positive (fail-closed; no `equity_usd` fallback),
///   and `quantity * price <= budget * eff_lev * (1.0 + 1e-6)` where `eff_lev` is
///   `leverage` if `> 0`, else conservative fallback `5.0`.
pub fn validate_pre_trade_margin_cap(
    live: Option<&crate::core::types::AccountLive>,
    quantity: f64,
    price: f64,
    leverage: Option<u32>,
    reduce_only: bool,
) -> Result<(), String> {
    if reduce_only {
        return Ok(());
    }
    let Some(l) = live else {
        return Ok(());
    };
    let Some(budget) = l.available_usd else {
        return Err("账户可用保证金未知或不足（fail-closed 拦截开仓）".to_string());
    };
    if !budget.is_finite() || budget <= 0.0 {
        return Err("账户可用保证金未知或不足（fail-closed 拦截开仓）".to_string());
    }
    if !quantity.is_finite() || !price.is_finite() || quantity <= 0.0 || price <= 0.0 {
        return Err("订单数量与价格必须为有限正数".to_string());
    }
    let notional = quantity * price;
    if !notional.is_finite() || notional <= 0.0 {
        return Err("订单名义价值无效（非有限正数）".to_string());
    }
    let eff_lev = leverage
        .filter(|&lv| lv > 0)
        .map(f64::from)
        .unwrap_or(SINGLE_LEG_UNKNOWN_LEVERAGE_FALLBACK);
    let max_notional = budget * eff_lev * (1.0 + 1e-6);
    if !max_notional.is_finite() || notional > max_notional {
        return Err(format!(
            "开仓名义价值 ${notional:.2} 超过账户可用保证金上限（可用 ${budget:.2} × {eff_lev:.0}x = ${:.2}）",
            budget * eff_lev
        ));
    }
    Ok(())
}

/// Synchronous local preflight check for one opening leg before a two-leg
/// strategy sends Leg 1. Mirrors the notional and live-margin checks inside
/// `place_order` so an invalid or under-margined Leg 2 aborts the batch
/// locally instead of leaving Leg 1 exposed.
pub struct OpenLegPreflight<'a> {
    pub account_id: &'a str,
    pub symbol: &'a str,
    pub quantity: f64,
    pub price: f64,
    pub reduce_only: bool,
}

/// Resolve effective leverage for margin-cap validation:
/// `cached_leverage -> LivePosition.leverage -> intent_leverage -> catalog.max_leverage`.
fn resolve_effective_leverage(
    deps: &ExecDeps,
    account_id: &str,
    exchange_id: Option<&str>,
    symbol: &str,
    live_snap: Option<&crate::core::types::AccountLive>,
    intent_leverage: Option<u32>,
) -> Option<u32> {
    if let Some(lv) = deps.sync.cached_leverage(account_id, symbol).filter(|&v| v > 0) {
        return Some(lv);
    }
    if let Some(lv) = live_snap.and_then(|l| {
        l.positions
            .iter()
            .find(|p| p.symbol.eq_ignore_ascii_case(symbol))
            .and_then(|p| p.leverage)
            .filter(|v| v.is_finite() && *v >= 1.0)
            .map(|v| v.round() as u32)
            .filter(|&v| v > 0)
    }) {
        return Some(lv);
    }
    if let Some(lv) = intent_leverage.filter(|&v| v > 0) {
        return Some(lv);
    }
    let ex = exchange_id.or_else(|| live_snap.map(|l| l.adapter_id.as_str()));
    ex.and_then(|e| deps.catalog.get_exact(e, symbol))
        .and_then(|i| i.max_leverage)
        .filter(|v| v.is_finite() && *v >= 1.0)
        .map(|v| v.round() as u32)
        .filter(|&v| v > 0)
}

pub fn preflight_validate_open_leg(
    deps: &ExecDeps,
    account_id: &str,
    symbol: &str,
    quantity: f64,
    price: f64,
    reduce_only: bool,
) -> Result<(), String> {
    if reduce_only {
        return Ok(());
    }
    validate_pre_trade_notional(quantity, Some(price), false)?;
    let live_snap = deps.sync.get_live(account_id);
    if let Some(inst) = live_snap
        .as_ref()
        .and_then(|l| deps.catalog.get_exact(&l.adapter_id, symbol))
    {
        if let Some(min_n) = inst.min_notional.filter(|m| m.is_finite() && *m > 0.0) {
            let eff_qty = if let Some(step) = inst.step_size.filter(|s| s.is_finite() && *s > 0.0) {
                use rust_decimal::prelude::ToPrimitive;
                crate::core::precision::align_down(
                    crate::core::precision::to_decimal(quantity),
                    crate::core::precision::to_decimal(step),
                )
                .to_f64()
                .unwrap_or(quantity)
            } else {
                quantity
            };
            let notional = eff_qty * price;
            if !notional.is_finite() || notional < min_n {
                return Err(format!("订单名义价值低于该标的最小值 ${min_n}"));
            }
        }
    }
    let eff_lev = resolve_effective_leverage(deps, account_id, None, symbol, live_snap.as_ref(), None);
    validate_pre_trade_margin_cap(live_snap.as_ref(), quantity, price, eff_lev, false)
}

/// Dual-leg synchronous preflight before sending Leg 1.
/// Checks both legs individually AND, when both legs share the same account or
/// unified wallet (`wallet_key`), verifies that the combined initial margin of
/// both legs fits inside the shared available margin pool.
pub fn preflight_validate_open_pair(
    deps: &ExecDeps,
    leg_a: &OpenLegPreflight<'_>,
    leg_b: &OpenLegPreflight<'_>,
) -> Result<(), String> {
    preflight_validate_open_leg(
        deps,
        leg_a.account_id,
        leg_a.symbol,
        leg_a.quantity,
        leg_a.price,
        leg_a.reduce_only,
    )?;
    preflight_validate_open_leg(
        deps,
        leg_b.account_id,
        leg_b.symbol,
        leg_b.quantity,
        leg_b.price,
        leg_b.reduce_only,
    )?;
    if leg_a.reduce_only || leg_b.reduce_only {
        return Ok(());
    }
    let live_a = deps.sync.get_live(leg_a.account_id);
    let live_b = deps.sync.get_live(leg_b.account_id);
    let same_account = leg_a.account_id == leg_b.account_id;
    let same_wallet = match (
        live_a.as_ref().and_then(|l| l.wallet_key.as_deref()),
        live_b.as_ref().and_then(|l| l.wallet_key.as_deref()),
    ) {
        (Some(wa), Some(wb)) if !wa.trim().is_empty() && !wb.trim().is_empty() => {
            wa.trim().eq_ignore_ascii_case(wb.trim())
        }
        _ => false,
    };
    if !same_account && !same_wallet {
        return Ok(());
    }
    let budget = match (
        live_a.as_ref().and_then(|l| l.available_usd),
        live_b.as_ref().and_then(|l| l.available_usd),
    ) {
        (Some(ba), Some(bb)) => {
            if !ba.is_finite() || !bb.is_finite() {
                return Err("共用保证金池可用余额未知（fail-closed 拦截开仓）".to_string());
            }
            ba.min(bb)
        }
        _ => return Err("共用保证金池可用余额未知（fail-closed 拦截开仓）".to_string()),
    };
    if !budget.is_finite() || budget <= 0.0 {
        return Err("共用保证金池可用余额不足（fail-closed 拦截开仓）".to_string());
    }
    let lev_a = resolve_effective_leverage(
        deps,
        leg_a.account_id,
        None,
        leg_a.symbol,
        live_a.as_ref(),
        None,
    )
    .map(f64::from)
    .unwrap_or(SHARED_POOL_UNKNOWN_LEVERAGE_FALLBACK);
    let lev_b = resolve_effective_leverage(
        deps,
        leg_b.account_id,
        None,
        leg_b.symbol,
        live_b.as_ref(),
        None,
    )
    .map(f64::from)
    .unwrap_or(SHARED_POOL_UNKNOWN_LEVERAGE_FALLBACK);
    let req_a = (leg_a.quantity * leg_a.price) / lev_a;
    let req_b = (leg_b.quantity * leg_b.price) / lev_b;
    let total_req = req_a + req_b;
    if !total_req.is_finite() || total_req > budget * (1.0 + 1e-6) {
        return Err(format!(
            "双腿共用保证金池，合计所需保证金 ${total_req:.2} 超过账户可用保证金 ${budget:.2}"
        ));
    }
    Ok(())
}

/// Place one order through the full pipeline. Returns the order
/// record: Open / Filled / Unresolved are all `Ok` (an Unresolved
/// order is a result the user must see, not a thrown error);
/// definite failures (gateway rejection, validation, exchange
/// rejection) are `Err` with the reason.
fn write_transport_tag(adapter: &Arc<dyn ExchangeAdapter>) -> &'static str {
    if adapter.ws_healthy() && adapter.supports_ws_trading() {
        "[私有 WS]"
    } else {
        "[REST]"
    }
}

struct AlignOrderInput<'a> {
    price: f64,
    quantity: f64,
    side: &'a str,
    order_type: &'a str,
    trigger_px: Option<f64>,
    tpsl: Option<&'a str>,
    is_market: Option<bool>,
    trigger_is_market: Option<bool>,
    trigger_slippage_bps: Option<i64>,
    origin: &'a str,
    tick: Decimal,
    step: Decimal,
}

/// Shared Decimal trigger buffering & tick/step alignment for both single-leg
/// `place_order` and atomic `place_position_tpsl_pair`.
fn compute_aligned_order_prices(
    input: AlignOrderInput<'_>,
) -> Result<(Decimal, Decimal, Option<Decimal>), String> {
    let AlignOrderInput {
        price,
        quantity,
        side,
        order_type,
        trigger_px,
        tpsl,
        is_market,
        trigger_is_market,
        trigger_slippage_bps,
        origin,
        tick,
        step,
    } = input;
    let price_dec = to_decimal(price);
    let qty_dec = to_decimal(quantity);
    if price_dec <= Decimal::ZERO || qty_dec <= Decimal::ZERO {
        return Err("价格和数量必须大于 0".to_string());
    }
    let eff_trigger_is_market = trigger_is_market.or(is_market).unwrap_or(true);
    let is_protect_trigger = origin.starts_with("protect:") || trigger_slippage_bps.is_some();
    let tpsl_kind = tpsl.unwrap_or("sl");
    let buffered_price = if trigger_px.is_some()
        && eff_trigger_is_market
        && (is_protect_trigger || tpsl_kind == "sl")
    {
        let slip_bps = trigger_slippage_bps
            .unwrap_or(if is_protect_trigger {
                500
            } else {
                SL_SLIPPAGE_BPS
            })
            .clamp(0, 9_999);
        let bps = if side == "sell" {
            10_000 - slip_bps
        } else {
            10_000 + slip_bps
        };
        price_dec
            .checked_mul(Decimal::new(bps, 4))
            .ok_or_else(|| "触发缓冲价格计算溢出".to_string())?
    } else {
        price_dec
    };
    let aligned_price = align_price_for_order_type(buffered_price, tick, side == "buy", order_type);
    if aligned_price <= Decimal::ZERO {
        return Err("价格对齐步长后为 0 或负数".to_string());
    }
    let aligned_trigger_px = trigger_px.map(|tp| {
        crate::core::precision::align_trigger_price(
            to_decimal(tp),
            tick,
            side == "buy",
            tpsl_kind,
        )
    });
    if let Some(tp) = aligned_trigger_px {
        if tp <= Decimal::ZERO {
            return Err("触发价对齐步长后为 0 或负数".to_string());
        }
    }
    let aligned_qty = align_down(qty_dec, step);
    if aligned_qty <= Decimal::ZERO {
        return Err("数量对齐步长后为 0（数量小于最小步长）".to_string());
    }
    Ok((aligned_price, aligned_qty, aligned_trigger_px))
}

fn fresh_aggressive_price(
    exec: &ExecDeps,
    exchange_id: &str,
    symbol: &str,
    side: &str,
    fallback_px: f64,
    slip_bps: f64,
) -> f64 {
    let book_key = (exchange_id.to_string(), symbol.to_string());
    let now_ms = crate::core::util::now_ms();
    let latest_book = exec.bus.get_book(exchange_id, symbol).filter(|b| {
        exec.streams.is_fresh_at(&book_key, Some(b.ts), now_ms)
            && !b.bids.is_empty()
            && !b.asks.is_empty()
            && b.bids[0].0.is_finite()
            && b.asks[0].0.is_finite()
            && b.bids[0].0 > 0.0
            && b.asks[0].0 > 0.0
            && b.bids[0].0 < b.asks[0].0
    });
    aggressive_flatten_price(latest_book.as_deref(), side, fallback_px, slip_bps)
}

#[inline]
fn resolve_cloid_for_exchange(exchange_id: &str, client_order_id: Option<&str>) -> String {
    client_order_id
        .filter(|c| !c.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            crate::venues::by_id(exchange_id)
                .map(|v| v.generate_cloid())
                .unwrap_or_else(signing::generate_cloid)
        })
}

async fn resolve_tick_step(
    deps: &ExecDeps,
    exchange_id: &str,
    query: &str,
    require_listed: bool,
) -> Result<(String, Decimal, Decimal, Option<Decimal>), String> {
    ensure_catalog_ready(deps, exchange_id).await;
    let (symbol, tick_opt, step_opt, min_notional_opt) =
        if let Some(ins) = deps.catalog.get_exact(exchange_id, query) {
            (ins.symbol, ins.tick_size, ins.step_size, ins.min_notional)
        } else if let Some(row) = deps
            .catalog
            .search(query, std::slice::from_ref(&exchange_id.to_string()))
            .into_iter()
            .find(|r| r.symbol.eq_ignore_ascii_case(query))
        {
            (row.symbol, row.tick_size, row.step_size, row.min_notional)
        } else if require_listed {
            return Err(format!(
                "{query} 不在 {} 的标的目录中",
                crate::core::util::exchange_label(exchange_id)
            ));
        } else {
            (query.to_string(), None, None, None)
        };
    let tick = tick_opt
        .map(to_decimal)
        .filter(|t| *t > Decimal::ZERO)
        .ok_or_else(|| format!("{symbol} 没有可用的 tick 数据，无法对齐价格"))?;
    let step = step_opt
        .map(to_decimal)
        .filter(|s| *s > Decimal::ZERO)
        .ok_or_else(|| format!("{symbol} 没有可用的 step 数据，无法对齐数量"))?;
    Ok((symbol, tick, step, min_notional_opt.map(to_decimal)))
}

fn new_order_skeleton(
    intent: &PlaceIntent,
    exchange_id: &str,
    cloid: &str,
    status: OrderStatus,
    is_position_tpsl: bool,
    now: i64,
) -> OrderInfo {
    OrderInfo {
        order_id: String::new(),
        client_order_id: cloid.to_string(),
        exchange_id: exchange_id.to_string(),
        account_id: intent.account_id.clone(),
        symbol: intent.symbol.clone(),
        side: intent.side.clone(),
        order_type: intent.order_type.clone(),
        status,
        price: Some(intent.price),
        quantity: intent.quantity,
        filled_quantity: 0.0,
        remaining_quantity: intent.quantity,
        average_fill_price: None,
        error: None,
        trigger_px: intent.trigger_px,
        tpsl: intent.tpsl.clone(),
        reduce_only: intent.reduce_only,
        is_position_tpsl,
        origin: intent.origin.clone(),
        created_at: now,
        updated_at: now,
    }
}

fn find_closing_position_mark_price(
    positions: &[crate::core::types::LivePosition],
    symbol: &str,
    side: &str,
) -> Option<f64> {
    positions
        .iter()
        .find(|p| {
            if !p.symbol.eq_ignore_ascii_case(symbol) || !p.qty.is_finite() || p.qty.abs() <= 1e-12
            {
                return false;
            }
            let signed_qty = if p.side == "short" { -p.qty } else { p.qty };
            if side == "sell" {
                signed_qty > 0.0
            } else {
                signed_qty < 0.0
            }
        })
        .map(|p| p.mark_price)
        .filter(|px| px.is_finite() && *px > 0.0)
}

pub async fn place_order(deps: &ExecDeps, mut intent: PlaceIntent) -> Result<OrderInfo, String> {
    if intent.side != "buy" && intent.side != "sell" {
        return Err("下单方向只能是 buy 或 sell".to_string());
    }
    match intent.order_type.as_str() {
        "limit" | "market" | "post_only" | "ioc" | "fok" | "trigger" => {}
        other => return Err(format!("不支持的订单类型：{other}")),
    }
    if let Some(tp) = intent.trigger_px {
        if matches!(intent.order_type.as_str(), "post_only" | "ioc" | "fok") {
            return Err(format!("{} 不能与 triggerPx 同时使用", intent.order_type));
        }
        if !tp.is_finite() || tp <= 0.0 {
            return Err("触发价必须大于 0".to_string());
        }
        match intent.tpsl.as_deref() {
            Some("tp") | Some("sl") => {}
            _ => return Err("触发单必须指定 tpsl 为 tp 或 sl".to_string()),
        }
    } else if intent.tpsl.is_some() {
        return Err("tpsl 需要配合 triggerPx 使用".to_string());
    }
    let now = crate::core::util::now_ms();
    let adapter = deps
        .sync
        .adapter(&intent.account_id)
        .ok_or_else(|| "账户未连接，请先在账户中心连接".to_string())?;
    let exchange_id = adapter.id().to_string();
    let (symbol, tick, step, min_notional) =
        resolve_tick_step(deps, &exchange_id, intent.symbol.trim(), true).await?;

    let (aligned_price, aligned_qty, aligned_trigger_px) =
        compute_aligned_order_prices(AlignOrderInput {
            price: intent.price,
            quantity: intent.quantity,
            side: &intent.side,
            order_type: &intent.order_type,
            trigger_px: intent.trigger_px,
            tpsl: intent.tpsl.as_deref(),
            is_market: intent.is_market,
            trigger_is_market: intent.trigger_is_market,
            trigger_slippage_bps: intent.trigger_slippage_bps,
            origin: &intent.origin,
            tick,
            step,
        })?;
    if intent.reduce_only {
        if let Some(tp) = aligned_trigger_px.and_then(|d| d.to_f64()) {
            let reference_px = deps
                .sync
                .with_live(&intent.account_id, |live| {
                    find_closing_position_mark_price(&live.positions, &symbol, &intent.side)
                })
                .flatten();
            if reference_px.is_some() {
                let is_long = intent.side == "sell";
                match intent.tpsl.as_deref() {
                    Some("sl") => {
                        hedge::validate_tpsl_ordering(is_long, Some(tp), None, reference_px)?
                    }
                    Some("tp") => {
                        hedge::validate_tpsl_ordering(is_long, None, Some(tp), reference_px)?
                    }
                    _ => {}
                }
            }
        }
    }
    if !intent.reduce_only {
        if let Some(min) = min_notional {
            let notional = aligned_price
                .checked_mul(aligned_qty)
                .ok_or_else(|| "订单名义价值计算溢出".to_string())?;
            if notional < min {
                return Err(format!("订单名义价值低于该标的最小值 ${min}"));
            }
        }
    }
    let aligned_price_f64 = aligned_price.to_f64().unwrap_or(0.0);
    let aligned_qty_f64 = aligned_qty.to_f64().unwrap_or(0.0);
    validate_pre_trade_notional(
        aligned_qty_f64,
        Some(aligned_price_f64),
        intent.reduce_only,
    )?;
    if !intent.reduce_only {
        let live_snap = deps.sync.get_live(&intent.account_id);
        let eff_lev = resolve_effective_leverage(
            deps,
            &intent.account_id,
            Some(&exchange_id),
            &symbol,
            live_snap.as_ref(),
            None,
        );
        validate_pre_trade_margin_cap(
            live_snap.as_ref(),
            aligned_qty.to_f64().unwrap_or(intent.quantity),
            aligned_price.to_f64().unwrap_or(intent.price),
            eff_lev,
            false,
        )?;
    }
    let price_dec = to_decimal(intent.price);
    let qty_dec = to_decimal(intent.quantity);
    if aligned_price != price_dec || aligned_qty != qty_dec {
        log(
            deps,
            "debug",
            format!(
                "[对齐] {} {} {}：价 {} → {}，量 {} → {}",
                deps.bus.account_tag_with_exchange(&intent.account_id, &exchange_id),
                symbol,
                if intent.side == "buy" { "买" } else { "卖" },
                crate::core::util::fmt_num(price_dec.to_f64().unwrap_or(intent.price)),
                crate::core::util::fmt_num(aligned_price_f64),
                crate::core::util::fmt_num(qty_dec.to_f64().unwrap_or(intent.quantity)),
                crate::core::util::fmt_num(aligned_qty_f64),
            ),
        );
    }

    let cloid = resolve_cloid_for_exchange(&exchange_id, intent.client_order_id.as_deref());
    intent.symbol = symbol.clone();
    intent.price = aligned_price_f64;
    intent.quantity = aligned_qty_f64;
    intent.trigger_px = aligned_trigger_px.and_then(|d| d.to_f64());
    let mut info = new_order_skeleton(
        &intent,
        &exchange_id,
        &cloid,
        OrderStatus::Pending,
        aligned_trigger_px.is_some() && intent.origin.starts_with("protect:"),
        now,
    );
    let inserted_pending = {
        let _cfg_guard = crate::strategy::strategy_cfg_lock();
        let still_same_adapter = deps
            .sync
            .adapter(&intent.account_id)
            .as_ref()
            .is_some_and(|cur| Arc::ptr_eq(cur, &adapter));
        if !still_same_adapter {
            return Err("账户连接已变更或已断开，请重试下单".to_string());
        }
        match deps
            .orders
            .try_insert_if_no_unresolved_duplicate_deferred(info.clone(), aligned_price_f64)
        {
            Ok(opt) => opt,
            Err(dup) => {
                return Err(format!(
                    "存在未确认订单 {}（相同账户/标的/方向/数量/价格），请先查询或对账，禁止重复提交",
                    crate::core::util::short_id(&dup)
                ));
            }
        }
    };
    if let Some(ref inserted) = inserted_pending {
        deps.orders.notify_order_change(inserted);
    }

    // Only pin the stream temporarily when it is currently stale/cold;
    // if a live book is already fresh (UI, strategy, or test inject),
    // leave the stream untouched so dropping the guard never tears down
    // an active book or clears `last_update`.
    struct OrderPinGuard {
        streams: Arc<RealtimeEngine>,
        owner: String,
    }
    impl Drop for OrderPinGuard {
        fn drop(&mut self) {
            self.streams.release_all_for(&self.owner, "临时下单结束");
        }
    }
    let stream_key = (exchange_id.clone(), symbol.clone());
    // N5: reduce_only (emergency close / orphan rescue) bypasses stream pinning
    // and the 3s first-frame wait so naked positions can always exit immediately.
    let _pin_guard = if !intent.reduce_only && deps.streams.is_stale(&stream_key) {
        let pin_owner = format!("order:{cloid}");
        deps.streams
            .ensure_wanted_for(&pin_owner, vec![stream_key.clone()]);
        Some(OrderPinGuard {
            streams: deps.streams.clone(),
            owner: pin_owner,
        })
    } else {
        None
    };

    // Cancel-safety RAII guard: if the caller cancels `place_order` during the
    // 3s first-frame wait (before submission), remove the orphan `Pending` row.
    struct PendingCleanupGuard<'a> {
        orders: &'a OrderStore,
        cloid: String,
        disarmed: bool,
    }
    impl Drop for PendingCleanupGuard<'_> {
        fn drop(&mut self) {
            if !self.disarmed {
                self.orders.remove_if_pending(&self.cloid);
            }
        }
    }
    let mut pending_guard = PendingCleanupGuard {
        orders: &deps.orders,
        cloid: cloid.clone(),
        disarmed: false,
    };

    // F6: cold start — a freshly subscribed stream has no frame
    // yet. Wait up to 3s for the first one before the risk check
    // (which would only see "stale"); on timeout the order is
    // Rejected, never sent on an empty book. Skipped for reduce_only (N5).
    if !intent.reduce_only
        && !deps
            .streams
            .wait_for_first_frame(
                &(exchange_id.clone(), symbol.clone()),
                std::time::Duration::from_secs(3),
            )
            .await
    {
        pending_guard.disarmed = true;
        let err = "行情尚未就绪，请稍后重试".to_string();
        info.transition(OrderStatus::Rejected, now).ok();
        info.error = Some(err.clone());
        deps.orders.insert(info.clone());
        return Err(err);
    }
    pending_guard.disarmed = true;

    // Non-configurable hard safety invariants: account connected, fresh
    // book (for non-reduce-only orders), and positive aligned price/qty.
    let live = live_of(deps, &intent.account_id);
    let connected = live
        .as_ref()
        .map(|s| s.status == "connected")
        .unwrap_or(false);
    let safety_err = if !connected {
        Some("账户未连接，无法下单".to_string())
    } else if !intent.reduce_only
        && deps
            .streams
            .is_stale(&(exchange_id.clone(), symbol.clone()))
    {
        Some("行情已过期（超过 10 秒未更新），禁止下单".to_string())
    } else if aligned_qty <= Decimal::ZERO || !is_aligned(aligned_qty, step) {
        Some(format!(
            "数量 {} 未按步长 {} 对齐",
            aligned_qty
                .to_f64()
                .map(crate::core::util::fmt_price_or_qty)
                .unwrap_or_else(|| aligned_qty.normalize().to_string()),
            step.to_f64()
                .map(crate::core::util::fmt_price_or_qty)
                .unwrap_or_else(|| step.normalize().to_string()),
        ))
    } else if aligned_price <= Decimal::ZERO || !is_aligned(aligned_price, tick) {
        Some(format!(
            "价格 {} 未按步长 {} 对齐",
            aligned_price
                .to_f64()
                .map(crate::core::util::fmt_price_or_qty)
                .unwrap_or_else(|| aligned_price.normalize().to_string()),
            tick.to_f64()
                .map(crate::core::util::fmt_price_or_qty)
                .unwrap_or_else(|| tick.normalize().to_string()),
        ))
    } else {
        aligned_trigger_px
            .filter(|tp| *tp <= Decimal::ZERO || !is_aligned(*tp, tick))
            .map(|tp| {
                format!(
                    "触发价 {} 未按步长 {} 对齐",
                    tp.to_f64()
                        .map(crate::core::util::fmt_price_or_qty)
                        .unwrap_or_else(|| tp.normalize().to_string()),
                    tick.to_f64()
                        .map(crate::core::util::fmt_price_or_qty)
                        .unwrap_or_else(|| tick.normalize().to_string()),
                )
            })
    };
    if let Some(e) = safety_err {
        info.transition(OrderStatus::Rejected, crate::core::util::now_ms())
            .ok();
        info.error = Some(e.clone());
        deps.orders.insert(info.clone());
        return Err(e);
    }

    let req = OrderRequest {
        exchange_id: exchange_id.clone(),
        account_id: intent.account_id.clone(),
        symbol: symbol.clone(),
        side: intent.side.clone(),
        order_type: intent.order_type.clone(),
        quantity: aligned_qty.to_f64().unwrap_or(0.0),
        price: Some(aligned_price.to_f64().unwrap_or(0.0)),
        client_order_id: Some(cloid.clone()),
        reduce_only: intent.reduce_only,
        trigger_px: aligned_trigger_px.map(|d| d.to_f64().unwrap_or(0.0)),
        tpsl: intent.tpsl.clone(),
        is_market: intent.is_market,
        trigger_is_market: intent.trigger_is_market.or(intent.is_market),
        trigger_slippage_bps: intent.trigger_slippage_bps,
            expires_after_ms: None,
    };
    info.transition(OrderStatus::Submitted, crate::core::util::now_ms())
        .ok();
    deps.orders.insert(info.clone());

    let transport = write_transport_tag(&adapter);
    // Capture send instant BEFORE calling the exchange: if a fresh private-WS
    // account snapshot arrives while `place_order` is in flight, `sent_at`
    // will be <= `last_snapshot_at` so `fill_fresh` skips the local fill
    // estimate instead of double-counting on top of the WS snapshot.
    let sent_at = std::time::Instant::now();
    let _in_flight = deps.orders.mark_in_flight(cloid.clone());
    match adapter.place_order(req).await {
        Ok(order) => {
            info.order_id = order.order_id.clone();
            if !order.order_id.is_empty() {
                deps.orders.migrate_fill_watermark(
                    &info.account_id,
                    &info.client_order_id,
                    &order.order_id,
                );
            }
            match order.status {
                OrderStatus::Open => {
                    info.transition(OrderStatus::Open, crate::core::util::now_ms())
                        .ok();
                    deps.orders.insert(info.clone());
                    let (status_label, px_str) =
                        crate::reconcile::format_order_log_label_and_price(&info, "[已挂单]");
                    log(
                        deps,
                        "info",
                        format!(
                            "{transport} [{}] {} {} {status_label} {} {} {px_str}（{}）",
                            origin_tag(&intent.origin),
                            deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                            info.symbol,
                            if info.side == "buy" {
                                "买入"
                            } else {
                                "卖出"
                            },
                            crate::core::util::fmt_price_or_qty(info.quantity),
                            crate::core::util::short_id(order_key_for(
                                &info.order_id,
                                &info.client_order_id
                            ))
                        ),
                    );
                    Ok(deps.orders.get(&cloid).unwrap_or(info))
                }
                OrderStatus::Filled | OrderStatus::PartiallyFilled => {
                    let now_ts = crate::core::util::now_ms();
                    let is_full = order.status == OrderStatus::Filled;
                    let raw_fill_qty = if order.filled_quantity.is_finite() && order.filled_quantity > 0.0 {
                        order.filled_quantity
                    } else if is_full {
                        if order.quantity.is_finite() && order.quantity > 0.0 { order.quantity } else { info.quantity }
                    } else {
                        0.0
                    };
                    let fill_qty = if info.quantity.is_finite() && info.quantity > 0.0 {
                        raw_fill_qty.min(info.quantity)
                    } else {
                        raw_fill_qty
                    };
                    let resolved_avg = positive_finite_price(order.average_fill_price)
                        .or_else(|| {
                            deps.orders.real_fill_vwap_if_covered_for_account(
                                &info.account_id,
                                &cloid,
                                fill_qty,
                            )
                        });
                    if fill_qty > 0.0 {
                        info.filled_quantity = fill_qty;
                        info.average_fill_price = resolved_avg;
                        info.remaining_quantity = if is_full { 0.0 } else { (info.quantity - fill_qty).max(0.0) };
                    }
                    info.transition(order.status, now_ts).ok();
                    deps.orders.insert(info.clone());
                    if fill_qty > 0.0 {
                        record_sync_fill(deps, adapter.as_ref(), SyncFillInput { info: &info, fill_qty, resolved_avg, fallback_px: order.price, sent_at, now_ts });
                    }
                    let info = deps.orders.get(&cloid).unwrap_or(info);
                    crate::reconcile::log_order_outcome(&deps.bus, transport, &info);
                    Ok(info)
                }
                other => {
                    let now_ts = crate::core::util::now_ms();
                    let filled = if order.filled_quantity.is_finite() && order.filled_quantity > 0.0 {
                        order.filled_quantity.min(info.quantity)
                    } else {
                        0.0
                    };
                    let resolved_avg = if filled > 0.0 {
                        let avg = positive_finite_price(order.average_fill_price)
                            .or_else(|| {
                                deps.orders.real_fill_vwap_if_covered_for_account(
                                    &info.account_id,
                                    &cloid,
                                    filled,
                                )
                            });
                        info.filled_quantity = filled;
                        info.average_fill_price = avg;
                        info.remaining_quantity = if other.is_terminal() { 0.0 } else { (info.quantity - filled).max(0.0) };
                        avg
                    } else {
                        None
                    };
                    if let Err(err) = info.transition(other, now_ts) {
                        log(
                            deps,
                            "debug",
                            format!(
                                "{transport} {} {} 忽略过期状态回推（{}）：{err}",
                                deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                                info.symbol,
                                crate::core::util::short_id(&info.client_order_id)
                            ),
                        );
                    }
                    deps.orders.insert(info.clone());
                    if filled > 0.0 {
                        record_sync_fill(deps, adapter.as_ref(), SyncFillInput { info: &info, fill_qty: filled, resolved_avg, fallback_px: order.price, sent_at, now_ts });
                    }
                    if filled > 0.0 || matches!(other, OrderStatus::Canceled | OrderStatus::Expired | OrderStatus::Unresolved) {
                        crate::reconcile::log_order_outcome(&deps.bus, transport, &info);
                    } else if other == OrderStatus::Submitted {
                        let order_key = if !order.order_id.is_empty() {
                            order.order_id.as_str()
                        } else {
                            info.client_order_id.as_str()
                        };
                        let (status_label, px_str) =
                            crate::reconcile::format_order_log_label_and_price(&info, "[已受理]");
                        log(
                            deps,
                            "info",
                            format!(
                                "{transport} [{}] {} {} {status_label} {} {} {px_str}（{}，待对账）",
                                origin_tag(&intent.origin),
                                deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                                info.symbol,
                                if info.side == "buy" { "买入" } else { "卖出" },
                                crate::core::util::fmt_price_or_qty(info.quantity),
                                crate::core::util::short_id(order_key)
                            ),
                        );
                    }
                    if matches!(other, OrderStatus::Submitted | OrderStatus::Unresolved) {
                        let is_resting = matches!(
                            intent.order_type.as_str(),
                            "post_only" | "limit" | "trigger"
                        ) || intent.trigger_px.is_some();
                        let latest = deps.orders.get(&cloid).unwrap_or(info);
                        return Ok(crate::reconcile::confirm_order_after_submit_at(
                            adapter.as_ref(),
                            &deps.orders,
                            Some(deps.sync.as_ref()),
                            &deps.bus,
                            latest,
                            is_resting,
                            sent_at,
                        )
                        .await);
                    }
                    Ok(deps.orders.get(&cloid).unwrap_or(info))
                }
            }
        }
        Err(VenueError::UnknownOutcome(msg)) | Err(VenueError::Transport(msg)) => {
            // The order may have landed: Unresolved, then reconcile
            // by cloid right away.
            info.transition(OrderStatus::Unresolved, crate::core::util::now_ms())
                .ok();
            info.error = Some(msg.clone());
            deps.orders.insert(info.clone());
            log(
                deps,
                "warn",
                format!(
                    "{transport} [{}] {} {} [结果未知] {}，立即对账（{}）",
                    origin_tag(&intent.origin),
                    deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                    info.symbol,
                    crate::core::util::sanitize_error(&msg),
                    crate::core::util::short_id(&info.client_order_id)
                ),
            );
            let is_resting = matches!(
                intent.order_type.as_str(),
                "post_only" | "limit" | "trigger"
            ) || intent.trigger_px.is_some();
            let latest = deps.orders.get(&cloid).unwrap_or(info);
            Ok(crate::reconcile::confirm_order_after_submit_at(
                adapter.as_ref(),
                &deps.orders,
                Some(deps.sync.as_ref()),
                &deps.bus,
                latest,
                is_resting,
                sent_at,
            )
            .await)
        }
        Err(VenueError::Rejected { msg, .. }) | Err(VenueError::RateLimited { msg, .. }) => {
            // A definite exchange rejection.
            info.transition(OrderStatus::Rejected, crate::core::util::now_ms())
                .ok();
            info.error = Some(msg.clone());
            deps.orders.insert(info.clone());
            log(
                deps,
                "warn",
                format!(
                    "{transport} [{}] {} {} [被拒] {} {}：{msg}",
                    origin_tag(&intent.origin),
                    deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                    info.symbol,
                    if info.side == "buy" { "买入" } else { "卖出" },
                    crate::core::util::fmt_price_or_qty(info.quantity)
                ),
            );
            Err(msg)
        }
        Err(e @ VenueError::Unsupported(_)) => {
            // The venue does not implement ordering: definitely not
            // sent, same treatment as a rejection.
            info.transition(OrderStatus::Rejected, crate::core::util::now_ms())
                .ok();
            info.error = Some(e.to_string());
            deps.orders.insert(info.clone());
            Err(e.to_string())
        }
        Err(VenueError::NotConnected) => {
            info.transition(OrderStatus::Failed, crate::core::util::now_ms())
                .ok();
            info.error = Some("账户未连接".to_string());
            deps.orders.insert(info.clone());
            Err("账户未连接，无法下单".to_string())
        }
    }
}

async fn ensure_catalog_ready(deps: &ExecDeps, exchange_id: &str) {
    if !deps.catalog.has_rows_for(exchange_id) {
        log(
            deps,
            "info",
            format!(
                "[REST] {} 标的目录尚未加载，正在按需拉取…",
                crate::core::util::exchange_label(exchange_id)
            ),
        );
        deps.catalog.ensure_exchange_loaded(exchange_id).await;
    }
}

struct SyncFillInput<'a> {
    info: &'a OrderInfo,
    fill_qty: f64,
    resolved_avg: Option<f64>,
    fallback_px: Option<f64>,
    sent_at: std::time::Instant,
    now_ts: i64,
}

/// Return `Some(p)` only when `p` is finite and strictly positive.
pub fn positive_finite_price(px: Option<f64>) -> Option<f64> {
    px.filter(|p| p.is_finite() && *p > 0.0)
}

fn record_sync_fill(deps: &ExecDeps, adapter: &dyn ExchangeAdapter, input: SyncFillInput<'_>) {
    let order_key = order_key_for(&input.info.order_id, &input.info.client_order_id);
    let safe_avg = positive_finite_price(input.resolved_avg);
    let safe_px = safe_avg
        .or_else(|| positive_finite_price(input.fallback_px))
        .unwrap_or(0.0);
    crate::reconcile::apply_cum_fill_deduped_with_alias(
        &deps.orders,
        Some(deps.sync.as_ref()),
        &deps.bus,
        &crate::reconcile::CumFillApply {
            account_id: &input.info.account_id,
            order_key,
            symbol: &input.info.symbol,
            side: &input.info.side,
            cum_qty: input.fill_qty,
            fill_price: safe_px,
            fill_ts: input.sent_at,
        },
        Some(&input.info.client_order_id),
    );
    adapter.wake_sync();
    maybe_record_synthetic_fill(
        &deps.orders,
        input.info,
        order_key,
        input.fill_qty,
        safe_avg,
        input.now_ts,
    );
}

/// Resting check for non-atomic sequential TP/SL placement: an already-`Filled`
/// leg closed the position immediately, so placing or retaining the sibling leg
/// would leave an unlinked orphan order.
fn tpsl_leg_resting(st: OrderStatus) -> bool {
    matches!(st, OrderStatus::Open | OrderStatus::PartiallyFilled)
}

/// Active check for atomic OCO TP/SL venues, where an immediate fill on one leg
/// is handled atomically by the venue's OCO engine.
fn tpsl_leg_active(st: OrderStatus) -> bool {
    matches!(
        st,
        OrderStatus::Open | OrderStatus::PartiallyFilled | OrderStatus::Filled
    )
}

/// Complete check for atomic OCO TP/SL pairs: either both legs are active/resting,
/// or one leg immediately filled and the venue's OCO engine canceled/expired its sibling.
pub(crate) fn tpsl_pair_complete(sl: OrderStatus, tp: OrderStatus) -> bool {
    (tpsl_leg_active(sl) && tpsl_leg_active(tp))
        || (sl == OrderStatus::Filled && matches!(tp, OrderStatus::Canceled | OrderStatus::Expired))
        || (tp == OrderStatus::Filled && matches!(sl, OrderStatus::Canceled | OrderStatus::Expired))
}

async fn confirm_order_if_pending(
    deps: &ExecDeps,
    adapter: &dyn ExchangeAdapter,
    info: OrderInfo,
    sent_at: std::time::Instant,
) -> OrderInfo {
    let latest = deps.orders.get(&info.client_order_id).unwrap_or(info);
    if matches!(latest.status, OrderStatus::Submitted | OrderStatus::Unresolved) {
        crate::reconcile::confirm_order_after_submit_at(
            adapter,
            &deps.orders,
            Some(deps.sync.as_ref()),
            &deps.bus,
            latest,
            true,
            sent_at,
        )
        .await
    } else {
        latest
    }
}

async fn rollback_incomplete_tpsl_pair(
    deps: &ExecDeps,
    adapter: &dyn ExchangeAdapter,
    exchange_id: &str,
    sl: &OrderInfo,
    tp: &OrderInfo,
    reason_prefix: &str,
) -> Vec<String> {
    let mut failed_legs = Vec::new();
    for (label, leg) in [("止损", sl), ("止盈", tp)] {
        let ctx = format!("{reason_prefix}，补偿撤单{label}腿");
        if let Some(summary) =
            compensate_cancel_leg(deps, adapter, exchange_id, leg, Some(&ctx)).await
        {
            failed_legs.push(format!("{label}({summary})"));
        }
    }
    failed_legs
}

/// Pure settlement predicate for post-submit confirmation (delegated to `crate::reconcile`).
pub fn order_is_settled(status: &OrderStatus, is_resting_order: bool) -> bool {
    crate::reconcile::order_is_settled(status, is_resting_order)
}

/// Aggressive crossing price for `reduce_only` IOC flattening.
pub fn aggressive_flatten_price(
    book: Option<&crate::core::types::OrderBook>,
    close_side: &str,
    fallback_px: f64,
    slippage_bps: f64,
) -> f64 {
    let slip = if slippage_bps.is_finite() && slippage_bps > 0.0 {
        (slippage_bps / 10_000.0).min(0.9999)
    } else {
        0.0
    };
    if close_side == "buy" {
        let base = book
            .and_then(|b| b.asks.first().map(|l| l.0))
            .filter(|px| px.is_finite() && *px > 0.0)
            .unwrap_or(fallback_px);
        base * (1.0 + slip)
    } else {
        let base = book
            .and_then(|b| b.bids.first().map(|l| l.0))
            .filter(|px| px.is_finite() && *px > 0.0)
            .unwrap_or(fallback_px);
        base * (1.0 - slip)
    }
}

/// True when an order rejection error is a deterministic minimum-notional
/// rejection from any supported venue or the local execution check.
pub fn is_min_notional_rejection(err: &str) -> bool {
    matches!(
        crate::core::error::classify_order_error(err),
        crate::core::error::OrderErrorKind::MinNotional
    )
}

/// Parameters for [`flatten_leg_ladder`] and [`flatten_leg_with_steps`].
pub struct FlattenLegParams<'a> {
    pub account_id: &'a str,
    pub exchange_id: &'a str,
    pub symbol: &'a str,
    pub original_side: &'a str,
    pub excess: f64,
    pub fallback_px: f64,
    pub origin: &'a str,
    pub base_slippage_bps: f64,
}

/// Parameters for [`top_up_lighter_leg`] and [`bump_and_flatten_leg`].
pub struct TopUpLegParams<'a> {
    pub account_id: &'a str,
    pub exchange_id: &'a str,
    pub symbol: &'a str,
    pub side: &'a str,
    pub qty: f64,
    pub fallback_px: f64,
    pub leverage: f64,
    pub origin: &'a str,
    pub slippage_bps: f64,
}

/// Flatten `excess` on a single leg with a 4-step escalating `reduce_only` IOC
/// ladder `[base, base+10, base+20, 80.0]` (capped at 80 bps). Relies on
/// `execution::place_order`'s built-in WS+REST short confirmation instead of
/// duplicating order polling in upper layers.
#[inline]
fn clamp_slippage_bps(bps: f64) -> f64 {
    if bps > 0.0 && bps.is_finite() {
        bps.min(80.0)
    } else {
        10.0
    }
}

fn build_ioc_intent(
    account_id: &str,
    symbol: &str,
    side: &str,
    quantity: f64,
    price: f64,
    reduce_only: bool,
    origin: &str,
) -> PlaceIntent {
    PlaceIntent {
        account_id: account_id.to_string(),
        symbol: symbol.to_string(),
        side: side.to_string(),
        order_type: "ioc".to_string(),
        quantity,
        price,
        reduce_only,
        trigger_px: None,
        tpsl: None,
        is_market: None,
        trigger_is_market: None,
        origin: origin.to_string(),
        client_order_id: None,
        trigger_slippage_bps: None,
    }
}

fn check_available_margin(
    exec: &ExecDeps,
    account_id: &str,
    qty: f64,
    px: f64,
    leverage: f64,
    label: &str,
) -> Result<(), String> {
    let eff_lev = if leverage.is_finite() && leverage > 0.0 {
        leverage
    } else {
        1.0
    };
    let req_margin = qty * px / eff_lev * 1.05;
    match exec
        .sync
        .with_live(account_id, |l| l.available_usd)
        .flatten()
    {
        Some(a) if a >= req_margin => Ok(()),
        Some(a) => Err(format!(
            "{label}可用保证金不足（需 ${req_margin:.2}，可用 ${a:.2}）"
        )),
        None => Err(format!("无法获取{label}可用保证金")),
    }
}

fn finalize_flatten_summary(
    mut summary: OrderInfo,
    total_filled: f64,
    priced_filled: f64,
    total_notional: f64,
    remaining_qty: f64,
) -> OrderInfo {
    if total_filled > 0.0 {
        summary.filled_quantity = total_filled;
        summary.average_fill_price = (priced_filled > 0.0).then_some(total_notional / priced_filled);
    }
    summary.remaining_quantity = remaining_qty;
    summary
}

pub async fn flatten_leg_ladder(
    exec: &ExecDeps,
    params: &FlattenLegParams<'_>,
) -> Result<OrderInfo, String> {
    flatten_leg_ladder_detailed(exec, params)
        .await
        .map_err(|e| e.message)
}

/// Structured error from a reduce-only IOC flatten ladder, preserving any partial
/// fill achieved before a later step hit minimum-notional rejection or exhausted steps.
#[derive(Debug, Clone)]
pub struct FlattenAttemptErr {
    pub message: String,
    pub filled_qty: f64,
    pub remaining_qty: f64,
    pub min_notional_rejected: bool,
    pub average_fill_price: Option<f64>,
    pub close_cloids: Vec<String>,
}

/// Same as [`flatten_leg_ladder`] but preserves partial-fill accounting on error
/// so rescue fallbacks never reuse stale pre-partial-fill quantities.
pub async fn flatten_leg_ladder_detailed(
    exec: &ExecDeps,
    params: &FlattenLegParams<'_>,
) -> Result<OrderInfo, FlattenAttemptErr> {
    let base = clamp_slippage_bps(params.base_slippage_bps);
    let ladder = [
        base,
        (base + 10.0).min(80.0),
        (base + 20.0).min(80.0),
        80.0,
    ];
    flatten_leg_with_steps_detailed(exec, params, &ladder).await
}

/// Parameterized reduce-only IOC flatten ladder.
///
/// Walks `slippage_steps_bps` sequentially until `remaining` is flat (within `step_size`)
/// or all steps are exhausted. Used by `rotation` orphan recovery (`[3, 6, 10, 15]` bps
/// up to 150 bps) without altering `spread`'s 80 bps ladder.
pub async fn flatten_leg_with_steps(
    exec: &ExecDeps,
    params: &FlattenLegParams<'_>,
    slippage_steps_bps: &[f64],
) -> Result<OrderInfo, String> {
    flatten_leg_with_steps_detailed(exec, params, slippage_steps_bps)
        .await
        .map_err(|e| e.message)
}

/// Detailed variant of [`flatten_leg_with_steps`] returning [`FlattenAttemptErr`]
/// so callers know the exact `filled_qty` and `remaining_qty` when a later step fails.
pub async fn flatten_leg_with_steps_detailed(
    exec: &ExecDeps,
    params: &FlattenLegParams<'_>,
    slippage_steps_bps: &[f64],
) -> Result<OrderInfo, FlattenAttemptErr> {
    let FlattenLegParams {
        account_id,
        exchange_id,
        symbol,
        original_side,
        excess,
        fallback_px,
        origin,
        ..
    } = *params;
    let close_side = if original_side == "sell" { "buy" } else { "sell" };
    ensure_catalog_ready(exec, exchange_id).await;
    let (_, _, step_opt) = resolve_catalog_instrument(&exec.catalog, exchange_id, symbol);
    let mut step_size = step_opt.filter(|s| s.is_finite() && *s > 0.0).unwrap_or(0.0);
    use rust_decimal::prelude::ToPrimitive;
    use rust_decimal::Decimal;
    let mut remaining_dec = crate::core::precision::to_decimal(excess).max(Decimal::ZERO);
    let (mut total_filled, mut priced_filled, mut total_notional) = (0.0f64, 0.0f64, 0.0f64);
    let mut close_cloids: Vec<String> = Vec::new();
    let mut last_order: Option<OrderInfo> = None;
    let mut last_err: Option<String> = None;
    let current_vwap = |pf: f64, tn: f64| -> Option<f64> {
        if pf.is_finite() && pf > 0.0 && tn.is_finite() && tn > 0.0 {
            let v = tn / pf;
            if v.is_finite() && v > 0.0 { Some(v) } else { None }
        } else {
            None
        }
    };

    for &slip_bps in slippage_steps_bps {
        let rem_f64 = remaining_dec.to_f64().unwrap_or(0.0);
        if crate::core::precision::is_order_flat(rem_f64, step_size) {
            break;
        }
        let order_qty = if step_size > 0.0 {
            crate::core::precision::align_down(
                remaining_dec,
                crate::core::precision::to_decimal(step_size),
            )
            .to_f64()
            .unwrap_or(rem_f64)
        } else {
            rem_f64
        };
        if crate::core::precision::is_order_flat(order_qty, step_size) {
            break;
        }
        let price = fresh_aggressive_price(exec, exchange_id, symbol, close_side, fallback_px, slip_bps);
        let intent = build_ioc_intent(account_id, symbol, close_side, order_qty, price, true, origin);
        match place_order(exec, intent).await {
            Ok(info) => {
                if !info.client_order_id.is_empty() && !close_cloids.contains(&info.client_order_id) {
                    close_cloids.push(info.client_order_id.clone());
                }
                if step_size <= 0.0 {
                    step_size = exec
                        .catalog
                        .get_exact(&info.exchange_id, &info.symbol)
                        .and_then(|i| i.step_size)
                        .filter(|s| s.is_finite() && *s > 0.0)
                        .unwrap_or(0.0);
                }
                if info.filled_quantity.is_finite() && info.filled_quantity > 0.0 {
                    total_filled += info.filled_quantity;
                    if let Some(avg_px) = info
                        .average_fill_price
                        .filter(|p| p.is_finite() && *p > 0.0)
                    {
                        priced_filled += info.filled_quantity;
                        total_notional += info.filled_quantity * avg_px;
                    }
                    remaining_dec = (remaining_dec
                        - crate::core::precision::to_decimal(info.filled_quantity))
                        .max(Decimal::ZERO);
                }
                if !info.status.is_terminal() {
                    let rem_now = remaining_dec.to_f64().unwrap_or(0.0);
                    return Err(FlattenAttemptErr {
                        message: format!(
                            "敞口补平第 {} bps 档返回{}（{}），停止加档等待对账",
                            slip_bps,
                            info.status.label_zh(),
                            crate::core::util::short_id(&info.client_order_id)
                        ),
                        filled_qty: total_filled,
                        remaining_qty: rem_now,
                        min_notional_rejected: false,
                        average_fill_price: current_vwap(priced_filled, total_notional),
                        close_cloids,
                    });
                }
                last_order = Some(info);
                let rem_now = remaining_dec.to_f64().unwrap_or(0.0);
                if crate::core::precision::is_order_flat(rem_now, step_size) {
                    let summary = last_order.ok_or_else(|| FlattenAttemptErr {
                        message: "敞口补平缺少订单回报".to_string(),
                        filled_qty: total_filled,
                        remaining_qty: rem_now,
                        min_notional_rejected: false,
                        average_fill_price: current_vwap(priced_filled, total_notional),
                        close_cloids: close_cloids.clone(),
                    })?;
                    return Ok(finalize_flatten_summary(summary, total_filled, priced_filled, total_notional, rem_now));
                }
            }
            Err(e) => {
                if is_min_notional_rejection(&e) {
                    let rem_now = remaining_dec.to_f64().unwrap_or(0.0);
                    return Err(FlattenAttemptErr {
                        message: e,
                        filled_qty: total_filled,
                        remaining_qty: rem_now,
                        min_notional_rejected: true,
                        average_fill_price: current_vwap(priced_filled, total_notional),
                        close_cloids,
                    });
                }
                last_err = Some(e);
            }
        }
    }

    let rem_final = remaining_dec.to_f64().unwrap_or(0.0);
    if crate::core::precision::is_order_flat(rem_final, step_size) {
        if let Some(summary) = last_order {
            return Ok(finalize_flatten_summary(summary, total_filled, priced_filled, total_notional, rem_final));
        }
    }
    Err(FlattenAttemptErr {
        message: format!(
            "敞口补平 {} 档滑点后仍余 {} 未成交（最近错误：{}）",
            slippage_steps_bps.len(),
            crate::core::util::fmt_num(rem_final),
            last_err.unwrap_or_else(|| "IOC 未完全成交".to_string())
        ),
        filled_qty: total_filled,
        remaining_qty: rem_final,
        min_notional_rejected: false,
        average_fill_price: current_vwap(priced_filled, total_notional),
        close_cloids,
    })
}

/// Step 2 of the 5-step dust closure: when reducing the heavier leg fails with a
/// minimum-notional rejection, attempt ONE same-direction IOC top-up on the
/// lighter leg strictly aligned DOWN to `step_size` (never rounding up) with a
/// 1.05x available-margin safety check.
pub async fn top_up_lighter_leg(
    exec: &ExecDeps,
    params: &TopUpLegParams<'_>,
) -> Result<(OrderInfo, f64), String> {
    let TopUpLegParams {
        account_id,
        exchange_id,
        symbol,
        side: lighter_side,
        qty: excess,
        fallback_px,
        leverage,
        origin,
        slippage_bps,
    } = *params;
    let step_size = exec
        .catalog
        .get_exact(exchange_id, symbol)
        .and_then(|i| i.step_size)
        .filter(|s| s.is_finite() && *s > 0.0)
        .ok_or_else(|| "较轻腿标的规格缺少有效步长".to_string())?;
    let aligned_qty = align_down(to_decimal(excess), to_decimal(step_size))
        .to_f64()
        .unwrap_or(0.0);
    if aligned_qty <= 0.0 {
        return Err("较轻腿差额补仓数量小于最小步长".to_string());
    }
    let price = fresh_aggressive_price(
        exec,
        exchange_id,
        symbol,
        lighter_side,
        fallback_px,
        clamp_slippage_bps(slippage_bps),
    );
    if !(price > 0.0 && price.is_finite()) {
        return Err("较轻腿补仓缺少有效参考价".to_string());
    }
    check_available_margin(exec, account_id, aligned_qty, price, leverage, "较轻腿")?;
    let info = place_order(
        exec,
        build_ioc_intent(account_id, symbol, lighter_side, aligned_qty, price, false, origin),
    )
    .await?;
    Ok((info, aligned_qty))
}

/// Step 5 extreme fallback for a naked dust leg whose direct `reduce_only` full
/// close was rejected for minimum notional:
/// 1) Place ONE same-direction IOC bump order (`target = max(min_notional, 10) * 1.15`,
///    aligned UP to `step_size`) after verifying 1.05x available margin;
/// 2) Only if the bump order reaches terminal state with `filled_quantity > 0`,
///    immediately flatten `naked_qty + bump_info.filled_quantity` via `reduce_only`
///    `flatten_leg_ladder`. Never loops.
pub async fn bump_and_flatten_leg(
    exec: &ExecDeps,
    params: &TopUpLegParams<'_>,
) -> Result<OrderInfo, String> {
    let TopUpLegParams {
        account_id,
        exchange_id,
        symbol,
        side: original_side,
        qty: naked_qty,
        fallback_px,
        leverage,
        origin,
        slippage_bps: base_slippage_bps,
    } = *params;
    let ins = exec
        .catalog
        .get_exact(exchange_id, symbol)
        .ok_or_else(|| "凑单清仓缺少标的目录规格".to_string())?;
    let step_size = ins
        .step_size
        .filter(|s| s.is_finite() && *s > 0.0)
        .ok_or_else(|| "凑单清仓缺少有效步长".to_string())?;
    let slip = clamp_slippage_bps(base_slippage_bps);
    let bump_px = fresh_aggressive_price(exec, exchange_id, symbol, original_side, fallback_px, slip);
    if !(bump_px > 0.0 && bump_px.is_finite()) {
        return Err("凑单清仓缺少有效参考价".to_string());
    }
    let target_notional = ins.min_notional.unwrap_or(10.0).max(10.0) * 1.15;
    let bump_qty = align_up(to_decimal(target_notional / bump_px), to_decimal(step_size))
        .to_f64()
        .unwrap_or(0.0);
    if bump_qty <= 0.0 {
        return Err("凑单数量对齐后为 0".to_string());
    }
    check_available_margin(exec, account_id, bump_qty, bump_px, leverage, "凑单清仓")?;

    let bump_info = place_order(
        exec,
        build_ioc_intent(account_id, symbol, original_side, bump_qty, bump_px, false, origin),
    )
    .await?;

    if !bump_info.status.is_terminal()
        || !bump_info.filled_quantity.is_finite()
        || bump_info.filled_quantity <= 0.0
    {
        if let Some(adapter) = exec.sync.adapter(account_id) {
            adapter.wake_sync();
        }
        return Err(format!(
            "凑单未成交或状态未决（{}，成交量 {}），中止放大平仓并等待对账",
            bump_info.status.label_zh(),
            crate::core::util::fmt_num(bump_info.filled_quantity)
        ));
    }

    flatten_leg_ladder(
        exec,
        &FlattenLegParams {
            account_id,
            exchange_id,
            symbol,
            original_side,
            excess: naked_qty + bump_info.filled_quantity,
            fallback_px,
            origin,
            base_slippage_bps: slip,
        },
    )
    .await
}

/// Cancel a non-terminal TPSL leg during pair compensation, verifying terminal status,
/// waking background sync on failure/non-terminal outcome, and returning an unconfirmed
/// leg summary when rollback could not be confirmed.
async fn compensate_cancel_leg(
    deps: &ExecDeps,
    adapter: &dyn ExchangeAdapter,
    exchange_id: &str,
    order: &OrderInfo,
    warn_context: Option<&str>,
) -> Option<String> {
    let current = deps
        .orders
        .get(&order.client_order_id)
        .unwrap_or_else(|| order.clone());
    if current.status.is_terminal() {
        return None;
    }
    let short_id = crate::core::util::short_id(&current.client_order_id);
    match cancel_order(
        deps,
        &current.account_id,
        &current.client_order_id,
        &current.symbol,
    )
    .await
    {
        Ok(updated) if updated.status.is_terminal() => None,
        Ok(updated) => {
            if let Some(ctx) = warn_context {
                log(
                    deps,
                    "warn",
                    format!(
                        "[TPSL] {} {} {ctx}({})未确认终结（状态：{:?}）",
                        deps.bus
                            .account_tag_with_exchange(&current.account_id, exchange_id),
                        current.symbol,
                        short_id,
                        updated.status,
                    ),
                );
            }
            adapter.wake_sync();
            Some(format!("{short_id}(状态:{:?})", updated.status))
        }
        Err(cancel_err) => {
            if let Some(ctx) = warn_context {
                log(
                    deps,
                    "warn",
                    format!(
                        "[TPSL] {} {} {ctx}({})失败：{}",
                        deps.bus
                            .account_tag_with_exchange(&current.account_id, exchange_id),
                        current.symbol,
                        short_id,
                        crate::core::util::sanitize_error(&cancel_err),
                    ),
                );
            }
            adapter.wake_sync();
            Some(format!("{short_id}(撤单失败)"))
        }
    }
}

pub async fn place_position_tpsl_pair(
    deps: &ExecDeps,
    mut sl_intent: PlaceIntent,
    mut tp_intent: PlaceIntent,
) -> Result<(OrderInfo, OrderInfo), String> {
    // P1 #8: normalize protective TP/SL invariants consistently across both
    // atomic and non-atomic venues before guardrail checks and routing.
    sl_intent.reduce_only = true;
    tp_intent.reduce_only = true;
    sl_intent.tpsl = Some("sl".to_string());
    tp_intent.tpsl = Some("tp".to_string());
    sl_intent.symbol = sl_intent.symbol.trim().to_string();
    tp_intent.symbol = tp_intent.symbol.trim().to_string();

    let reference_px = deps
        .sync
        .with_live(&sl_intent.account_id, |live| {
            find_closing_position_mark_price(&live.positions, &sl_intent.symbol, &sl_intent.side)
        })
        .flatten();
    hedge::validate_tpsl_pair_guardrails(&sl_intent, &tp_intent, reference_px)?;
    let adapter = deps
        .sync
        .adapter(&sl_intent.account_id)
        .ok_or_else(|| "账户未连接，请先在账户中心连接".to_string())?;
    let exchange_id = adapter.id().to_string();

    // Normalize both symbols to the same canonical form (preferring catalog spelling)
    // before branching on `atomic`.
    let (canonical_symbol, _, _) =
        resolve_catalog_instrument(&deps.catalog, &exchange_id, &sl_intent.symbol);
    sl_intent.symbol = canonical_symbol.clone();
    tp_intent.symbol = canonical_symbol;

    let atomic = crate::venues::by_id(&exchange_id)
        .map(|v| v.capabilities().atomic_tpsl_pair)
        .unwrap_or(false);
    if !atomic {
        if !deps.catalog.has_rows_for(&exchange_id) {
            deps.catalog.ensure_exchange_loaded(&exchange_id).await;
        }
        let (canonical_sym, tick_opt, _) =
            resolve_catalog_instrument(&deps.catalog, &exchange_id, &sl_intent.symbol);
        sl_intent.symbol = canonical_sym.clone();
        tp_intent.symbol = canonical_sym;
        if let Some(tick) = tick_opt.map(to_decimal).filter(|t| *t > Decimal::ZERO) {
            let mut sl_check = sl_intent.clone();
            let mut tp_check = tp_intent.clone();
            for (leg, default_tpsl) in [(&mut sl_check, "sl"), (&mut tp_check, "tp")] {
                if let Some(tp) = leg.trigger_px {
                    let aligned_tp = crate::core::precision::align_trigger_price(
                        to_decimal(tp),
                        tick,
                        leg.side == "buy",
                        leg.tpsl.as_deref().unwrap_or(default_tpsl),
                    );
                    if aligned_tp <= Decimal::ZERO {
                        return Err("触发价对齐步长后为 0 或负数".to_string());
                    }
                    leg.trigger_px = aligned_tp.to_f64();
                }
            }
            hedge::validate_tpsl_pair_guardrails(&sl_check, &tp_check, reference_px)?;
        }

        let sl = place_order(deps, sl_intent).await?;
        let sl_cur = deps.orders.get(&sl.client_order_id).unwrap_or(sl);
        if !tpsl_leg_resting(sl_cur.status) {
            let sl_ctx = format!("止损腿未确认生效({:?})后补偿撤单", sl_cur.status);
            let failed =
                compensate_cancel_leg(deps, adapter.as_ref(), &exchange_id, &sl_cur, Some(&sl_ctx))
                    .await;
            let suffix = failed
                .map(|f| format!("；回滚撤单未确认：{f}"))
                .unwrap_or_default();
            return Err(format!("止损腿未确认生效（状态：{:?}）{suffix}", sl_cur.status));
        }
        match place_order(deps, tp_intent).await {
            Ok(tp) => {
                let tp_cur = deps.orders.get(&tp.client_order_id).unwrap_or(tp);
                let sl_latest = deps
                    .orders
                    .get(&sl_cur.client_order_id)
                    .unwrap_or(sl_cur);
                if tpsl_leg_resting(tp_cur.status) && tpsl_leg_resting(sl_latest.status) {
                    return Ok((sl_latest, tp_cur));
                }
                let sl_ctx = format!("止盈腿状态异常({:?})后补偿撤单止损腿", tp_cur.status);
                let tp_ctx = format!("双腿保护校验失败(SL:{:?}/TP:{:?})后补偿撤单止盈腿", sl_latest.status, tp_cur.status);
                let mut failed_legs = Vec::new();
                if let Some(f) = compensate_cancel_leg(deps, adapter.as_ref(), &exchange_id, &sl_latest, Some(&sl_ctx)).await {
                    failed_legs.push(format!("SL:{f}"));
                }
                if let Some(f) = compensate_cancel_leg(deps, adapter.as_ref(), &exchange_id, &tp_cur, Some(&tp_ctx)).await {
                    failed_legs.push(format!("TP:{f}"));
                }
                let suffix = if failed_legs.is_empty() {
                    String::new()
                } else {
                    format!("；回滚撤单未确认：{}", failed_legs.join(", "))
                };
                return Err(if !tpsl_leg_resting(sl_latest.status) && tpsl_leg_resting(tp_cur.status) {
                    format!("止损腿在止盈下单期间失效（状态：{:?}）{suffix}", sl_latest.status)
                } else {
                    format!("止盈腿未确认生效（状态：{:?}，止损腿状态：{:?}）{suffix}", tp_cur.status, sl_latest.status)
                });
            }
            Err(tp_err) => {
                let sl_latest = deps
                    .orders
                    .get(&sl_cur.client_order_id)
                    .unwrap_or(sl_cur);
                let failed = compensate_cancel_leg(
                    deps,
                    adapter.as_ref(),
                    &exchange_id,
                    &sl_latest,
                    Some("止盈腿下单失败后补偿撤单止损腿"),
                )
                .await;
                let suffix = failed
                    .map(|f| format!("；止损腿回滚撤单未确认：{f}"))
                    .unwrap_or_default();
                return Err(format!("{tp_err}{suffix}"));
            }
        }
    }
    let live = live_of(deps, &sl_intent.account_id);
    if !live
        .as_ref()
        .map(|s| s.status == "connected")
        .unwrap_or(false)
    {
        return Err("账户未连接，无法下单".to_string());
    }

    let (canonical_symbol, tick, step, _) =
        resolve_tick_step(deps, &exchange_id, &sl_intent.symbol, false).await?;
    sl_intent.symbol = canonical_symbol.clone();
    tp_intent.symbol = canonical_symbol;

    let align_atomic_leg = |intent: &mut PlaceIntent, default_tpsl: &str| -> Result<(), String> {
        let tpsl_kind = intent.tpsl.as_deref().unwrap_or(default_tpsl);
        let (aligned_price, aligned_qty, aligned_trigger_px) =
            compute_aligned_order_prices(AlignOrderInput {
                price: intent.price,
                quantity: intent.quantity,
                side: &intent.side,
                order_type: &intent.order_type,
                trigger_px: intent.trigger_px,
                tpsl: Some(tpsl_kind),
                is_market: intent.is_market,
                trigger_is_market: intent.trigger_is_market,
                trigger_slippage_bps: intent.trigger_slippage_bps,
                origin: &intent.origin,
                tick,
                step,
            })?;
        intent.price = aligned_price.to_f64().unwrap_or(intent.price);
        intent.quantity = aligned_qty.to_f64().unwrap_or(intent.quantity);
        intent.trigger_px = aligned_trigger_px.and_then(|d| d.to_f64());
        Ok(())
    };
    align_atomic_leg(&mut sl_intent, "sl")?;
    align_atomic_leg(&mut tp_intent, "tp")?;
    hedge::validate_tpsl_pair_guardrails(&sl_intent, &tp_intent, reference_px)?;

    let build_req = |intent: &PlaceIntent, default_tpsl: &str| -> OrderRequest {
        let cloid = resolve_cloid_for_exchange(&exchange_id, intent.client_order_id.as_deref());
        OrderRequest {
            exchange_id: exchange_id.clone(),
            account_id: intent.account_id.clone(),
            symbol: intent.symbol.clone(),
            side: intent.side.clone(),
            order_type: intent.order_type.clone(),
            quantity: intent.quantity,
            price: Some(intent.price),
            client_order_id: Some(cloid),
            reduce_only: true,
            trigger_px: intent.trigger_px,
            tpsl: intent.tpsl.clone().or_else(|| Some(default_tpsl.to_string())),
            is_market: intent.is_market.or(Some(true)),
            trigger_is_market: intent.trigger_is_market.or(intent.is_market).or(Some(true)),
            trigger_slippage_bps: intent.trigger_slippage_bps,
            expires_after_ms: None,
        }
    };
    let sl_req = build_req(&sl_intent, "sl");
    let tp_req = build_req(&tp_intent, "tp");
    let sl_cloid = sl_req.client_order_id.clone().unwrap_or_default();
    let tp_cloid = tp_req.client_order_id.clone().unwrap_or_default();
    let submit_ts = crate::core::util::now_ms();
    let mut sl_submitted =
        new_order_skeleton(&sl_intent, &exchange_id, &sl_cloid, OrderStatus::Submitted, true, submit_ts);
    let mut tp_submitted =
        new_order_skeleton(&tp_intent, &exchange_id, &tp_cloid, OrderStatus::Submitted, true, submit_ts);
    let [sl_inserted, tp_inserted] = {
        let _cfg_guard = crate::strategy::strategy_cfg_lock();
        let still_same_adapter = deps
            .sync
            .adapter(&sl_intent.account_id)
            .as_ref()
            .is_some_and(|cur| Arc::ptr_eq(cur, &adapter));
        if !still_same_adapter {
            return Err("账户连接已变更或已断开，请重试下单".to_string());
        }
        match deps.orders.try_insert_pair_if_no_unresolved_duplicate_deferred(
            sl_submitted.clone(),
            sl_intent.price,
            tp_submitted.clone(),
            tp_intent.price,
        ) {
            Ok(pair) => pair,
            Err((leg, dup)) => {
                let label = if leg == "sl" { "止损" } else { "止盈" };
                return Err(format!(
                    "存在未确认{label}订单 {}（相同账户/标的/方向/数量/价格），请先查询或对账，禁止重复提交",
                    crate::core::util::short_id(&dup)
                ));
            }
        }
    };
    if let Some(ref s) = sl_inserted {
        deps.orders.notify_order_change(s);
    }
    if let Some(ref t) = tp_inserted {
        deps.orders.notify_order_change(t);
    }
    let transport = write_transport_tag(&adapter);
    let acct_tag = deps.bus.account_tag_with_exchange(&sl_intent.account_id, &exchange_id);
    let sent_at = std::time::Instant::now();
    let pair_res = {
        let _in_flight_sl = deps.orders.mark_in_flight(sl_cloid.clone());
        let _in_flight_tp = deps.orders.mark_in_flight(tp_cloid.clone());
        adapter.place_tpsl_pair(sl_req, tp_req).await
    };
    let (sl_ord, tp_ord) = match pair_res {
        Ok(pair) => pair,
        Err(VenueError::UnknownOutcome(msg)) | Err(VenueError::Transport(msg)) => {
            let now_ts = crate::core::util::now_ms();
            sl_submitted.transition(OrderStatus::Unresolved, now_ts).ok();
            sl_submitted.error = Some(msg.clone());
            tp_submitted.transition(OrderStatus::Unresolved, now_ts).ok();
            tp_submitted.error = Some(msg.clone());
            deps.orders.insert(sl_submitted.clone());
            deps.orders.insert(tp_submitted.clone());
            log(
                deps,
                "warn",
                format!(
                    "{transport} [{}] {} {} [止盈止损结果未知] {}，立即对账（{} / {}）",
                    origin_tag(&sl_intent.origin),
                    deps.bus.account_tag_with_exchange(&sl_intent.account_id, &exchange_id),
                    sl_intent.symbol,
                    crate::core::util::sanitize_error(&msg),
                    crate::core::util::short_id(&sl_cloid),
                    crate::core::util::short_id(&tp_cloid),
                ),
            );
            let (sl_confirmed, tp_confirmed) = tokio::join!(
                crate::reconcile::confirm_order_after_submit_at(
                    adapter.as_ref(),
                    &deps.orders,
                    Some(deps.sync.as_ref()),
                    &deps.bus,
                    deps.orders.get(&sl_cloid).unwrap_or(sl_submitted),
                    true,
                    sent_at,
                ),
                crate::reconcile::confirm_order_after_submit_at(
                    adapter.as_ref(),
                    &deps.orders,
                    Some(deps.sync.as_ref()),
                    &deps.bus,
                    deps.orders.get(&tp_cloid).unwrap_or(tp_submitted),
                    true,
                    sent_at,
                ),
            );
            if !tpsl_pair_complete(sl_confirmed.status, tp_confirmed.status) {
                log(
                    deps,
                    "warn",
                    format!(
                        "{transport} [保护] {acct_tag} {} 原子止盈止损未完整确认（SL={:?}, TP={:?}），执行回滚",
                        sl_intent.symbol, sl_confirmed.status, tp_confirmed.status
                    ),
                );
                let failed_legs = rollback_incomplete_tpsl_pair(
                    deps,
                    adapter.as_ref(),
                    &exchange_id,
                    &sl_confirmed,
                    &tp_confirmed,
                    "原子止盈止损未完整确认",
                )
                .await;
                let rollback_note = if failed_legs.is_empty() {
                    String::new()
                } else {
                    format!("；补偿撤单未确认：[{}]", failed_legs.join(", "))
                };
                return Err(format!(
                    "原子止盈止损保护单未完整确认（SL={:?}, TP={:?}）：{}{rollback_note}",
                    sl_confirmed.status,
                    tp_confirmed.status,
                    crate::core::util::sanitize_error(&msg)
                ));
            }
            log(
                deps,
                "info",
                format!(
                    "{transport} [保护] {acct_tag} {} [止盈止损已挂] SL 触发 {} / TP 触发 {}（{} / {}）",
                    sl_confirmed.symbol,
                    sl_confirmed.trigger_px.map(|v| format!("{v}")).unwrap_or_else(|| "—".into()),
                    tp_confirmed.trigger_px.map(|v| format!("{v}")).unwrap_or_else(|| "—".into()),
                    crate::core::util::short_id(&sl_confirmed.client_order_id),
                    crate::core::util::short_id(&tp_confirmed.client_order_id),
                ),
            );
            return Ok((sl_confirmed, tp_confirmed));
        }
        Err(e) => {
            let now_ts = crate::core::util::now_ms();
            let (status, rec_err, ret_err) = match e {
                VenueError::NotConnected => (
                    OrderStatus::Failed,
                    "账户未连接".to_string(),
                    "账户未连接，无法下单".to_string(),
                ),
                other => {
                    let s = crate::core::util::sanitize_error(&other.to_string());
                    (OrderStatus::Rejected, s.clone(), s)
                }
            };
            for mut leg in [sl_submitted, tp_submitted] {
                leg.transition(status, now_ts).ok();
                leg.error = Some(rec_err.clone());
                deps.orders.insert(leg);
            }
            log(
                deps,
                "warn",
                format!(
                    "{transport} [保护] {acct_tag} {} [止盈止损失败] {ret_err}",
                    sl_intent.symbol
                ),
            );
            return Err(ret_err);
        }
    };
    let to_info = |o: Order, fallback_cloid: &str, fallback_qty: f64, origin: String| {
        let qty = if o.quantity.is_finite() && o.quantity > 0.0 {
            o.quantity
        } else if fallback_qty.is_finite() && fallback_qty > 0.0 {
            fallback_qty
        } else {
            0.0
        };
        let filled_quantity = if o.filled_quantity.is_finite() && o.filled_quantity > 0.0 {
            o.filled_quantity.min(qty)
        } else {
            0.0
        };
        OrderInfo {
            order_id: o.order_id,
            client_order_id: if o.client_order_id.is_empty() {
                fallback_cloid.to_string()
            } else {
                o.client_order_id
            },
            exchange_id: o.exchange_id,
            account_id: o.account_id,
            symbol: o.symbol,
            side: o.side,
            order_type: o.order_type,
            status: o.status,
            price: o.price,
            quantity: qty,
            filled_quantity,
            remaining_quantity: (qty - filled_quantity).max(0.0),
            average_fill_price: o.average_fill_price,
            trigger_px: o.trigger_px,
            tpsl: o.tpsl,
            reduce_only: o.reduce_only,
            is_position_tpsl: o.is_position_tpsl,
            error: None,
            origin,
            created_at: o.ts,
            updated_at: o.ts,
        }
    };
    let mut sl_info = to_info(sl_ord, &sl_cloid, sl_intent.quantity, sl_intent.origin);
    let mut tp_info = to_info(tp_ord, &tp_cloid, tp_intent.quantity, tp_intent.origin);
    let now_ts = crate::core::util::now_ms();
    for info in [&mut sl_info, &mut tp_info] {
        if !info.order_id.is_empty() {
            deps.orders.migrate_fill_watermark(&info.account_id, &info.client_order_id, &info.order_id);
        }
        let fill_qty = if info.filled_quantity.is_finite() && info.filled_quantity > 0.0 {
            info.filled_quantity.min(info.quantity)
        } else if info.status == OrderStatus::Filled && info.quantity.is_finite() && info.quantity > 0.0 {
            info.quantity
        } else {
            0.0
        };
        if fill_qty > 0.0 {
            let resolved_avg = positive_finite_price(info.average_fill_price)
                .or_else(|| {
                    deps.orders.real_fill_vwap_if_covered_for_account(
                        &info.account_id,
                        &info.client_order_id,
                        fill_qty,
                    )
                });
            info.filled_quantity = fill_qty;
            info.average_fill_price = resolved_avg;
            info.remaining_quantity = if info.status == OrderStatus::Filled { 0.0 } else { (info.quantity - fill_qty).max(0.0) };
            deps.orders.insert(info.clone());
            record_sync_fill(deps, adapter.as_ref(), SyncFillInput { info, fill_qty, resolved_avg, fallback_px: info.price, sent_at, now_ts });
        } else {
            deps.orders.insert(info.clone());
        }
    }
    let (sl_final, tp_final) = tokio::join!(
        confirm_order_if_pending(deps, adapter.as_ref(), sl_info, sent_at),
        confirm_order_if_pending(deps, adapter.as_ref(), tp_info, sent_at),
    );
    if !tpsl_pair_complete(sl_final.status, tp_final.status) {
        log(
            deps,
            "warn",
            format!(
                "{transport} [保护] {acct_tag} {} 原子止盈止损部分失败（SL={:?}, TP={:?}），执行回滚",
                sl_final.symbol, sl_final.status, tp_final.status
            ),
        );
        let failed_legs = rollback_incomplete_tpsl_pair(
            deps,
            adapter.as_ref(),
            &exchange_id,
            &sl_final,
            &tp_final,
            "原子止盈止损部分失败",
        )
        .await;
        let rollback_note = if failed_legs.is_empty() {
            String::new()
        } else {
            format!("；补偿撤单未确认：[{}]", failed_legs.join(", "))
        };
        return Err(format!(
            "原子止盈止损保护单未完整生效（SL={:?}, TP={:?}）{rollback_note}",
            sl_final.status, tp_final.status
        ));
    }
    log(
        deps,
        "info",
        format!(
            "{transport} [保护] {acct_tag} {} [止盈止损已挂] SL 触发 {} / TP 触发 {}（{} / {}）",
            sl_final.symbol,
            sl_final.trigger_px.map(|v| format!("{v}")).unwrap_or_else(|| "—".into()),
            tp_final.trigger_px.map(|v| format!("{v}")).unwrap_or_else(|| "—".into()),
            crate::core::util::short_id(&sl_final.client_order_id),
            crate::core::util::short_id(&tp_final.client_order_id),
        ),
    );
    Ok((sl_final, tp_final))
}

struct ZombieCleanupCtx<'a> {
    deps: &'a ExecDeps,
    adapter: &'a dyn ExchangeAdapter,
    transport: &'a str,
    account_id: &'a str,
    symbol: &'a str,
    is_unknown_oid: bool,
    label: &'a str,
}

async fn try_cleanup_zombie_submitted(
    ctx: ZombieCleanupCtx<'_>,
    updated: &mut OrderInfo,
) -> Option<OrderInfo> {
    let ZombieCleanupCtx {
        deps,
        adapter,
        transport,
        account_id,
        symbol,
        is_unknown_oid,
        label,
    } = ctx;
    let now = crate::core::util::now_ms();
    if !(is_unknown_oid
        && matches!(
            updated.status,
            OrderStatus::Submitted
                | OrderStatus::Open
                | OrderStatus::Unresolved
                | OrderStatus::PartiallyFilled
        )
        && now.saturating_sub(updated.updated_at) > 15_000)
    {
        return None;
    }
    let live_open = adapter.get_open_orders(account_id).await.ok()?;
    let still_live = live_open.iter().any(|o| {
        (!updated.order_id.is_empty() && o.order_id == updated.order_id)
            || (!o.client_order_id.is_empty() && o.client_order_id == updated.client_order_id)
    });
    if still_live {
        return None;
    }
    let is_flat_tpsl_cleanup = matches!(label, "撤单清理" | "撤单被拒后清理")
        && (updated.is_position_tpsl || updated.tpsl.is_some())
        && deps
            .sync
            .with_live(account_id, |l| {
                !l.positions.iter().any(|p| {
                    p.symbol.eq_ignore_ascii_case(symbol)
                        && (!p.qty.is_finite() || p.qty.abs() > 1e-12)
                })
            })
            .unwrap_or(false);
    let reason = if is_flat_tpsl_cleanup {
        "仓位已平，保护单已随平仓自动撤销并清理".to_string()
    } else {
        "交易所无此订单记录，已清理本地残留".to_string()
    };
    if let Some(failed) = deps.orders.converge_zombie_order(
        &updated.client_order_id,
        now,
        15_000,
        reason,
    ) {
        deps.orders.clear_unknown_oid(&failed.client_order_id);
        if is_flat_tpsl_cleanup {
            log(
                deps,
                "info",
                format!(
                    "{transport} {} {} {label}（{}）：仓位已平，保护单已随平仓自动撤销并清理",
                    deps.bus.account_tag_with_exchange(account_id, adapter.id()),
                    symbol,
                    crate::core::util::short_id(&failed.client_order_id)
                ),
            );
        } else {
            log(
                deps,
                "warn",
                format!(
                    "{transport} {} {} {label}（{}）：交易所无记录，已标记为{}并移出委托",
                    deps.bus.account_tag_with_exchange(account_id, adapter.id()),
                    symbol,
                    crate::core::util::short_id(&failed.client_order_id),
                    failed.status.label_zh()
                ),
            );
        }
        return Some(failed);
    }
    if let Some(latest) = deps.orders.get(&updated.client_order_id) {
        *updated = latest;
    }
    None
}

fn log_cancel_outcome(
    deps: &ExecDeps,
    transport: &str,
    account_id: &str,
    exchange_id: &str,
    symbol: &str,
    updated: &OrderInfo,
    suffix: &str,
) {
    let level = if matches!(updated.status, OrderStatus::Canceled | OrderStatus::Filled) {
        "info"
    } else {
        "warn"
    };
    let id = order_key_for(&updated.order_id, &updated.client_order_id);
    log(
        deps,
        level,
        format!(
            "{transport} {} {} 撤单结果（{}）→ {}{suffix}",
            deps.bus.account_tag_with_exchange(account_id, exchange_id),
            symbol,
            crate::core::util::short_id(id),
            updated.status.label_zh()
        ),
    );
}

async fn await_ws_cancel_terminal(
    orders: &OrderStore,
    cloid: &str,
    notify: &tokio::sync::Notify,
    mut wake: std::pin::Pin<Box<tokio::sync::futures::Notified<'_>>>,
    wait_ms: u64,
) -> Option<OrderInfo> {
    let is_cancel_terminal = |s: OrderStatus| {
        matches!(
            s,
            OrderStatus::Canceled
                | OrderStatus::Filled
                | OrderStatus::Rejected
                | OrderStatus::Expired
        )
    };
    if let Some(o) = orders.get(cloid).filter(|o| is_cancel_terminal(o.status)) {
        return Some(o);
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(wait_ms);
    while let Some(remaining) = deadline.checked_duration_since(tokio::time::Instant::now()) {
        if remaining.is_zero() {
            break;
        }
        if tokio::time::timeout(remaining, wake.as_mut()).await.is_err() {
            break;
        }
        wake.set(notify.notified());
        wake.as_mut().enable();
        if let Some(o) = orders.get(cloid).filter(|o| is_cancel_terminal(o.status)) {
            return Some(o);
        }
    }
    None
}

pub async fn cancel_order(
    deps: &ExecDeps,
    account_id: &str,
    order_id: &str,
    symbol: &str,
) -> Result<OrderInfo, String> {
    let adapter = deps
        .sync
        .adapter(account_id)
        .ok_or_else(|| "账户未连接，请先在账户中心连接".to_string())?;
    let connected = live_of(deps, account_id)
        .as_ref()
        .is_some_and(|s| s.status == "connected");
    if !connected {
        return Err("账户未连接，无法撤单".to_string());
    }
    let now = crate::core::util::now_ms();
    let (found_in_store, cancel_id, info) = match deps
        .orders
        .get_by_account_oid(account_id, order_id)
        .or_else(|| deps.orders.get(order_id).filter(|o| o.account_id == account_id))
    {
        Some(stored) => {
            let synthetic = format!("{account_id}:oid:{}", stored.order_id);
            let cid = if !stored.order_id.is_empty() && stored.client_order_id == synthetic {
                stored.order_id.clone()
            } else {
                stored.client_order_id.clone()
            };
            (true, cid, stored)
        }
        None => (
            false,
            order_id.to_string(),
            OrderInfo {
                order_id: order_id.to_string(),
                client_order_id: order_id.to_string(),
                exchange_id: adapter.id().to_string(),
                account_id: account_id.to_string(),
                symbol: symbol.to_string(),
                side: String::new(),
                order_type: "limit".to_string(),
                status: OrderStatus::Open,
                price: None,
                quantity: 0.0,
                filled_quantity: 0.0,
                remaining_quantity: 0.0,
                average_fill_price: None,
                error: None,
                trigger_px: None,
                tpsl: None,
                origin: "manual".to_string(),
                created_at: now,
                updated_at: now,
                reduce_only: false,
                is_position_tpsl: false,
            },
        ),
    };

    let ws_cancel_notify = (found_in_store && adapter.ws_healthy())
        .then(|| deps.orders.notifier_for(&info.client_order_id));
    let mut ws_cancel_wake = ws_cancel_notify.as_ref().map(|n| Box::pin(n.notified()));
    if let Some(ref mut w) = ws_cancel_wake {
        w.as_mut().enable();
    }

    let transport = write_transport_tag(&adapter);
    let acct_tag = deps.bus.account_tag_with_exchange(account_id, adapter.id());
    match adapter.cancel_order(account_id, &cancel_id, symbol).await {
        Ok(()) | Err(VenueError::UnknownOutcome(_)) | Err(VenueError::Transport(_)) => {
            if let (Some(notify), Some(wake)) = (ws_cancel_notify.as_ref(), ws_cancel_wake) {
                let cancel_wait_ms = if crate::venues::by_id(adapter.id())
                    .is_some_and(|v| v.capabilities().fast_cancel)
                {
                    120
                } else {
                    250
                };
                if let Some(mut updated) = await_ws_cancel_terminal(
                    &deps.orders,
                    &info.client_order_id,
                    notify,
                    wake,
                    cancel_wait_ms,
                )
                .await
                {
                    if updated.filled_quantity.is_finite() && updated.filled_quantity > 0.0 {
                        if updated.average_fill_price.is_none() {
                            if let Some(vwap) = deps.orders.real_fill_vwap_if_covered_for_account(
                                &updated.account_id,
                                &updated.client_order_id,
                                updated.filled_quantity,
                            ) {
                                updated.average_fill_price = Some(vwap);
                                deps.orders.apply_query(&updated);
                            } else if let Ok(fills) = tokio::time::timeout(
                                std::time::Duration::from_millis(600),
                                adapter.query_fills(
                                    &updated.account_id,
                                    crate::reconcile::query_fills_key(&updated),
                                ),
                            )
                            .await
                            .unwrap_or(Err(VenueError::Transport("timeout".into())))
                            {
                                if !fills.is_empty() {
                                    deps.orders.record_fills(&updated.client_order_id, fills);
                                    if let Some(vwap) = deps
                                        .orders
                                        .real_fill_vwap_if_covered_for_account(
                                            &updated.account_id,
                                            &updated.client_order_id,
                                            updated.filled_quantity,
                                        )
                                        .or_else(|| {
                                            deps.orders.real_fill_vwap_for_account(
                                                &updated.account_id,
                                                &updated.client_order_id,
                                            )
                                        })
                                    {
                                        updated.average_fill_price = Some(vwap);
                                        deps.orders.apply_query(&updated);
                                    }
                                }
                            }
                        }
                        let order_key = if !updated.order_id.is_empty() {
                            updated.order_id.as_str()
                        } else {
                            updated.client_order_id.as_str()
                        };
                        let fill_px = updated
                            .average_fill_price
                            .filter(|p| p.is_finite() && *p > 0.0)
                            .or_else(|| updated.price.filter(|p| p.is_finite() && *p > 0.0))
                            .unwrap_or(0.0);
                        crate::reconcile::apply_cum_fill_deduped_with_alias(
                            &deps.orders,
                            Some(deps.sync.as_ref()),
                            &deps.bus,
                            &crate::reconcile::CumFillApply {
                                account_id: &updated.account_id,
                                order_key,
                                symbol: &updated.symbol,
                                side: &updated.side,
                                cum_qty: updated.filled_quantity,
                                fill_price: fill_px,
                                fill_ts: crate::reconcile::conservative_fill_ts(
                                    &updated,
                                    std::time::Instant::now(),
                                    None,
                                ),
                            },
                            Some(&updated.client_order_id),
                        );
                        adapter.wake_sync();
                    }
                    log_cancel_outcome(deps, transport, account_id, adapter.id(), symbol, &updated, " [WS]");
                    return Ok(updated);
                }
            }
            let (mut updated, is_unknown_oid) =
                crate::reconcile::reconcile_order_with_unknown_oid_quiet(
                    adapter.as_ref(),
                    &deps.orders,
                    Some(deps.sync.as_ref()),
                    &deps.bus,
                    &info,
                )
                .await;
            if let Some(failed) = try_cleanup_zombie_submitted(
                ZombieCleanupCtx {
                    deps,
                    adapter: adapter.as_ref(),
                    transport,
                    account_id,
                    symbol,
                    is_unknown_oid,
                    label: "撤单清理",
                },
                &mut updated,
            )
            .await
            {
                return Ok(failed);
            }
            if !updated.status.is_terminal() || updated.status == info.status {
                log_cancel_outcome(deps, transport, account_id, adapter.id(), symbol, &updated, "");
            }
            Ok(updated)
        }
        Err(VenueError::Rejected { msg, .. }) => {
            // C7: query REST to resolve cancel-vs-fill races before surfacing an error.
            if found_in_store {
                let (mut updated, is_unknown_oid) =
                    crate::reconcile::reconcile_order_with_unknown_oid(
                        adapter.as_ref(),
                        &deps.orders,
                        Some(deps.sync.as_ref()),
                        &deps.bus,
                        &info,
                    )
                    .await;
                if updated.status.is_terminal() {
                    if updated.status != info.status {
                        log(
                            deps,
                            "info",
                            format!(
                                "{transport} {acct_tag} {symbol} 撤单被拒后对账确认（{}）：{}",
                                crate::core::util::short_id(&cancel_id),
                                updated.status.label_zh()
                            ),
                        );
                    }
                    return Ok(updated);
                }
                if let Some(failed) = try_cleanup_zombie_submitted(
                    ZombieCleanupCtx {
                        deps,
                        adapter: adapter.as_ref(),
                        transport,
                        account_id,
                        symbol,
                        is_unknown_oid,
                        label: "撤单被拒后清理",
                    },
                    &mut updated,
                )
                .await
                {
                    return Ok(failed);
                }
                if updated.status.is_terminal() {
                    return Ok(updated);
                }
            }
            log(
                deps,
                "warn",
                format!("{transport} {acct_tag} {symbol} 撤单被拒（{}）：{msg}", crate::core::util::short_id(&cancel_id)),
            );
            Err(msg)
        }
        Err(VenueError::RateLimited { msg, .. }) => {
            // C7: never follow a 429 rate-limit with an immediate REST query.
            log(
                deps,
                "warn",
                format!("{transport} {acct_tag} {symbol} 撤单触发限频（{}）：{msg}", crate::core::util::short_id(&cancel_id)),
            );
            Err(msg)
        }
        Err(err @ (VenueError::Unsupported(_) | VenueError::NotConnected)) => {
            let msg = if matches!(err, VenueError::NotConnected) {
                "账户未连接，无法撤单"
            } else {
                "该交易所撤单将在下一阶段接入"
            }
            .to_string();
            log(deps, "warn", format!("{transport} {acct_tag} {symbol} 撤单失败：{msg}"));
            Err(msg)
        }
    }
}

/// Cancel all non-terminal orders on `(account_id, symbol)` regardless of
/// `origin` (including post-restart `"manual"` imports from `merge_open_orders`),
/// returning `(attempted, all_ok)`.
/// When `include_protect` is `false`, protective trigger orders (`tpsl.is_some()`,
/// `trigger_px.is_some()`, `is_position_tpsl`, or `origin.starts_with("protect:")`)
/// are excluded so pre-close / pre-reconcile / manual-close calls never strip SL/TP
/// protection. When `include_protect` is `true`, all non-terminal orders are canceled.
pub async fn cancel_open_orders_for_leg_with_status(
    deps: &ExecDeps,
    account_id: &str,
    symbol: &str,
    include_protect: bool,
) -> (usize, bool) {
    let targets: Vec<(String, String)> = deps
        .orders
        .list_open_for_account(account_id)
        .into_iter()
        .filter(|o| {
            o.symbol.eq_ignore_ascii_case(symbol)
                && (include_protect
                    || (o.tpsl.is_none()
                        && o.trigger_px.is_none()
                        && !o.is_position_tpsl
                        && !o.origin.starts_with("protect:")))
        })
        .map(|o| {
            let id = if !o.order_id.is_empty() {
                o.order_id
            } else {
                o.client_order_id
            };
            (id, o.symbol)
        })
        .collect();
    let attempted = targets.len();
    let futs = targets.into_iter().map(|(order_id, sym)| async move {
        match cancel_order(deps, account_id, &order_id, &sym).await {
            Ok(info) if info.status.is_terminal() => true,
            Ok(info) => {
                tracing::warn!(
                    account_id = %account_id,
                    symbol = %sym,
                    order_id = %order_id,
                    status = ?info.status,
                    include_protect,
                    "cancel_open_orders_for_leg returned non-terminal status"
                );
                false
            }
            Err(e) => {
                tracing::warn!(
                    account_id = %account_id,
                    symbol = %sym,
                    order_id = %order_id,
                    include_protect,
                    "cancel_open_orders_for_leg failed: {e}"
                );
                false
            }
        }
    });
    let results = futures_util::future::join_all(futs).await;
    let all_ok = results.into_iter().all(|ok| ok);
    (attempted, all_ok)
}

pub async fn cancel_open_orders_for_leg_with_protect(
    deps: &ExecDeps,
    account_id: &str,
    symbol: &str,
    include_protect: bool,
) -> usize {
    cancel_open_orders_for_leg_with_status(deps, account_id, symbol, include_protect)
        .await
        .0
}

/// Cancel all non-terminal non-protective orders on `(account_id, symbol)` regardless of
/// `origin` (including post-restart `"manual"` imports from `merge_open_orders`).
/// Delegates to [`cancel_open_orders_for_leg_with_protect`] with `include_protect = false`.
pub async fn cancel_open_orders_for_leg(
    deps: &ExecDeps,
    account_id: &str,
    symbol: &str,
) -> usize {
    cancel_open_orders_for_leg_with_protect(deps, account_id, symbol, false).await
}

/// Live open orders from the in-memory `OrderStore` only: the unified
/// `reconcile::run_account_reconcile_loop` owns exchange sync (15s healthy / ~5s degraded).
/// Includes `Unresolved` and `Pending` so timed-out/unreconciled orders remain visible.
pub async fn list_open_orders(deps: &ExecDeps, account_id: &str) -> Result<Vec<OrderInfo>, String> {
    Ok(deps.orders.list_open_for_account(account_id))
}

#[cfg(test)]
mod tests {

    fn mk_intent() -> PlaceIntent {
        PlaceIntent {
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            quantity: 0.01,
            price: 90000.0,
            reduce_only: false,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            origin: "manual".to_string(),
            client_order_id: None,
            trigger_slippage_bps: None,
        }
    }
    use super::*;
    use crate::bus::EventBus;
    use crate::core::error::{VenueResult, UNKNOWN_OID};
    use crate::core::types::Order;
    use crate::data_engine::realtime::RealtimeEngine;
    use crate::market::catalog::MarketCatalog;
    use crate::market::sync::SyncManager;
    use async_trait::async_trait;
    use std::collections::HashMap;

    fn deps_with(store: Arc<OrderStore>, sync: Arc<SyncManager>) -> ExecDeps {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        ExecDeps {
            orders: store,
            sync,
            streams: Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None)),
            catalog,
            bus,
        }
    }

    fn record(cloid: &str, status: OrderStatus) -> OrderInfo {
        OrderInfo {
            order_id: "1".to_string(),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status,
            price: Some(90000.0),
            quantity: 0.01,
            filled_quantity: 0.0,
            remaining_quantity: 0.01,
            average_fill_price: None,
            error: None,
            trigger_px: None,
            tpsl: None,
            origin: "manual".to_string(),
            created_at: 1000,
            updated_at: 1000,
            reduce_only: false,
            is_position_tpsl: false,
        }
    }

    #[test]
    fn duplicate_guard_only_blocks_unresolved() {
        let store = OrderStore::new();
        let mut unresolved = record("0xaaa", OrderStatus::Unresolved);
        unresolved.price = Some(90000.0);
        store.insert(unresolved);
        store.insert(record("0xbbb", OrderStatus::Filled));

        let dup = store.has_unresolved_duplicate(&crate::store::orders::DuplicateOrderQuery {
            account_id: "acc-1",
            symbol: "BTC",
            side: "buy",
            reduce_only: false,
            order_type: "limit",
            qty: 0.01,
            price: 90000.0,
            tpsl: None,
            trigger_px: None,
        });
        assert_eq!(dup.as_deref(), Some("0xaaa"));
        assert!(store
            .has_unresolved_duplicate(&crate::store::orders::DuplicateOrderQuery {
                account_id: "acc-1",
                symbol: "BTC",
                side: "sell",
                reduce_only: false,
                order_type: "limit",
                qty: 0.01,
                price: 90000.0,
                tpsl: None,
                trigger_px: None,
            })
            .is_none());
        assert!(store
            .has_unresolved_duplicate(&crate::store::orders::DuplicateOrderQuery {
                account_id: "acc-1",
                symbol: "ETH",
                side: "buy",
                reduce_only: false,
                order_type: "limit",
                qty: 0.01,
                price: 90000.0,
                tpsl: None,
                trigger_px: None,
            })
            .is_none());
        assert!(store
            .has_unresolved_duplicate(&crate::store::orders::DuplicateOrderQuery {
                account_id: "acc-1",
                symbol: "BTC",
                side: "buy",
                reduce_only: false,
                order_type: "limit",
                qty: 0.02,
                price: 90000.0,
                tpsl: None,
                trigger_px: None,
            })
            .is_none());
    }

    #[test]
    fn apply_query_merges_authoritative_state() {
        let store = OrderStore::new();
        store.insert(record("0xaaa", OrderStatus::Submitted));
        let mut queried = record("0xaaa", OrderStatus::PartiallyFilled);
        queried.filled_quantity = 0.004;
        queried.remaining_quantity = 0.006;
        queried.average_fill_price = Some(90100.0);
        let merged = store.apply_query(&queried);
        assert_eq!(merged.status, OrderStatus::PartiallyFilled);
        assert!((merged.filled_quantity - 0.004).abs() < 1e-12);
        assert_eq!(
            store.get("0xaaa").unwrap().status,
            OrderStatus::PartiallyFilled
        );
    }

    #[test]
    fn open_list_keeps_only_live_orders() {
        let store = OrderStore::new();
        store.insert(record("0xaaa", OrderStatus::Open));
        store.insert(record("0xbbb", OrderStatus::Filled));
        store.insert(record("0xccc", OrderStatus::Unresolved));
        let open = store.list_open();
        assert_eq!(open.len(), 2);
        assert!(open.iter().all(|o| !o.status.is_terminal()));
    }

    /// Cold-start order (incident 2026-11-26): the user opened the app
    /// and ordered BTC on Hyperliquid without ever visiting the Data
    /// page, so the catalog was empty and `place_order` failed with
    /// "BTC 不在 hyperliquid 的标的目录中". The order path must now
    /// load just that one exchange's catalog on demand first.
    ///
    /// The test does one real Hyperliquid `meta` fetch (the scratch
    /// crate has network; CI never runs `cargo test`). The intent uses
    /// lowercase "btc" on purpose: the engine must normalize the symbol
    /// before matching, or the row is missed even when loaded. The order
    /// itself is expected to fail later in the pipeline — there is no
    /// live account state here, so the execution engine rejects it — but
    /// never with the catalog-missing error.
    #[tokio::test]
    async fn place_order_loads_cold_catalog_for_its_exchange() {
        use crate::bus::EventBus;
        use crate::data_engine::realtime::RealtimeEngine;
        use crate::market::catalog::MarketCatalog;
        use crate::market::sync::SyncManager;
        use crate::venues::hyperliquid::HyperliquidAdapter;

        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let sync = Arc::new(SyncManager::new());
        let adapter = Arc::new(HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("hyperliquid", "acc-1".to_string(), bus.clone(), sync.live_map(), Arc::new(crate::store::orders::OrderStore::new()), sync.reconcile_state()),
            None,
            "0x0000000000000000000000000000000000000000".to_string(),
            None,
            sync.clone(),
        ));
        sync.insert("acc-1".to_string(), adapter);
        let deps = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync: sync.clone(),
            streams: Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None)),
            catalog: catalog.clone(),
            bus: bus.clone(),
        };
        assert!(!catalog.has_rows_for("hyperliquid"));
        let err = place_order(
            &deps,
            PlaceIntent {
                symbol: "btc".to_string(),
                ..mk_intent()
            },
        )
        .await
        .unwrap_err();
        // The cold catalog must have triggered a load attempt for
        // exactly this exchange: either the rows arrived, or the
        // failure was recorded. Other exchanges are never touched.
        assert!(
            catalog.has_rows_for("hyperliquid")
                || catalog.last_refresh_error("hyperliquid").is_some(),
            "cold catalog must trigger a load attempt for hyperliquid"
        );
        assert!(!catalog.has_rows_for("entropy"));
        assert!(catalog.last_refresh_error("entropy").is_none());
        if catalog.has_rows_for("hyperliquid") {
            // The catalog stage passed; the stored record carries the
            // normalized symbol even though the intent was lowercase.
            assert!(!err.contains("标的目录"), "{err}");
            let records = deps.orders.list();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].symbol, "BTC");
        }
    }

    /// F6: an unknown side is rejected before anything else runs —
    /// no adapter call, no record, no silent conversion to buy/sell.
    #[tokio::test]
    async fn place_order_rejects_unknown_side_without_fallback() {
        let deps = deps_with(Arc::new(OrderStore::new()), Arc::new(SyncManager::new()));
        let err = place_order(
            &deps,
            PlaceIntent {
                side: "hold".to_string(),
                ..mk_intent()
            },
        )
        .await
        .unwrap_err();
        assert!(err.contains("buy") && err.contains("sell"), "{err}");
        assert!(deps.orders.list().is_empty());
    }

    /// A trigger (TP/SL) intent reaches the adapter with
    /// reduce_only + trigger fields intact, and the stored record
    /// carries them (so the Trading page can show the protection).
    /// A plain reduce-only close carries reduce_only and no trigger.
    #[tokio::test]
    async fn place_order_passes_trigger_fields_to_the_adapter() {
        use crate::core::market::Instrument;
        use crate::core::types::{AccountLive, LivePosition, OrderBook, PriceLevel};
        use crate::core::util::now_ms;
        use crate::strategy::testkit::{self, FakeStrategyAdapter};

        let now = now_ms();
        let (db, _dir) = testkit::temp_db();
        let sync = Arc::new(SyncManager::new());
        let fake = Arc::new(FakeStrategyAdapter::new("hyperliquid"));
        db.insert_account(&testkit::account_row("acc-1", "hyperliquid"))
            .expect("account");
        sync.insert("acc-1".to_string(), fake.clone());
        db.replace_instruments(
            "hyperliquid",
            &[Instrument {
                exchange_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
                tick_size: Some(1.0),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                max_leverage: Some(40.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".to_string(),
                market_id: None,
                status: "trading".to_string(),
                updated_at: now,
                maintenance_margin_fraction: None,
            }],
        )
        .expect("seed catalog");
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db.clone()));
        let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None));
        // Connected, with a long 0.01 BTC to reduce.
        {
            let map = sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-1".to_string(),
                AccountLive {
                    account_id: "acc-1".to_string(),
                    adapter_id: "hyperliquid".to_string(),
                    wallet_key: None,
                    status: "connected".to_string(),
                    latency_ms: Some(50),
                    equity_usd: 10_000.0,
                    available_usd: Some(10_000.0),
                    pnl_usd: Some(0.0),
                    currency: "USDC".to_string(),
                    positions: vec![LivePosition {
                        symbol: "BTC".to_string(),
                        side: "long".to_string(),
                        qty: 0.01,
                        entry_price: 90000.0,
                        mark_price: 91000.0,
                        unrealized_pnl: 10.0,
                        liquidation_price: None,
                        margin_used: None,
                        is_isolated: None,
                        leverage: None,
                        cum_funding_usd: None,
                    }],
                    source: "rest".to_string(),
                    degraded: false,
                    error: None,
                    ts: now,
                },
            );
        }
        streams.inject_book(
            &("hyperliquid".to_string(), "BTC".to_string()),
            OrderBook {
                adapter_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
                bids: vec![PriceLevel(91000.0, 1.0)],
                asks: vec![PriceLevel(91010.0, 1.0)],
                ts: now,
            },
        );
        let deps = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync: sync.clone(),
            streams: streams.clone(),
            catalog: catalog.clone(),
            bus: bus.clone(),
        };
        // A stop-loss: sell 0.01, trigger 89000, reduce-only, market.
        let info = place_order(
            &deps,
            PlaceIntent {
                side: "sell".to_string(),
                order_type: "trigger".to_string(),
                price: 89000.0,
                reduce_only: true,
                trigger_px: Some(89000.0),
                tpsl: Some("sl".to_string()),
                is_market: Some(true),
                trigger_is_market: Some(true),
                ..mk_intent()
            },
        )
        .await
        .expect("trigger order places");
        assert_eq!(info.status, OrderStatus::Open);
        assert_eq!(info.trigger_px, Some(89000.0));
        assert_eq!(info.tpsl.as_deref(), Some("sl"));
        // Scoped block, not an explicit drop: the guard must be
        // released before the next `place_order(...).await` — a std
        // Mutex is not reentrant and holding its guard across an
        // await would also trip clippy's await_holding_lock.
        {
            let placed = fake.placed.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(placed.len(), 1);
            assert!(placed[0].reduce_only, "reduceOnly must reach the adapter");
            assert_eq!(placed[0].trigger_px, Some(89000.0));
            assert_eq!(placed[0].tpsl.as_deref(), Some("sl"));
            assert_eq!(placed[0].is_market, Some(true));
            // D8: a stop-loss's `p` is NOT the trigger price — it is
            // the trigger buffered 3% beyond it (89000 x 0.97).
            assert_eq!(placed[0].price, Some(86330.0));
        }
        // A plain reduce-only close: reduce_only rides, no trigger.
        let info = place_order(
            &deps,
            PlaceIntent {
                side: "sell".to_string(),
                order_type: "ioc".to_string(),
                price: 90981.8,
                reduce_only: true,
                ..mk_intent()
            },
        )
        .await
        .expect("close places");
        assert_eq!(info.status, OrderStatus::Open);
        assert_eq!(info.trigger_px, None);
        assert_eq!(info.tpsl, None);
        // Same scoping as above: the final assertion below locks
        // `placed` again on this same thread, and a std Mutex is not
        // reentrant — holding this guard would deadlock the test.
        {
            let placed = fake.placed.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(placed.len(), 2);
            assert!(placed[1].reduce_only);
            assert_eq!(placed[1].trigger_px, None);
            assert_eq!(placed[1].tpsl, None);
        }
        // A take-profit hugs the trigger: its `p` IS the trigger (strictly above mark 91000).
        let info = place_order(
            &deps,
            PlaceIntent {
                side: "sell".to_string(),
                order_type: "trigger".to_string(),
                price: 92000.0,
                reduce_only: true,
                trigger_px: Some(92000.0),
                tpsl: Some("tp".to_string()),
                is_market: Some(true),
                trigger_is_market: Some(true),
                ..mk_intent()
            },
        )
        .await
        .expect("take-profit places");
        assert_eq!(info.status, OrderStatus::Open);
        assert_eq!(info.trigger_px, Some(92000.0));
        assert_eq!(info.tpsl.as_deref(), Some("tp"));
        {
            let placed = fake.placed.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(placed.len(), 3);
            assert_eq!(placed[2].price, Some(92000.0));
            assert_eq!(placed[2].trigger_px, Some(92000.0));
            assert_eq!(placed[2].tpsl.as_deref(), Some("tp"));
        }
        // Invalid trigger inputs fail before any adapter call.
        for (tp, tpsl, why) in [
            (Some(0.0), Some("sl".to_string()), "trigger 0"),
            (Some(89000.0), None, "tpsl missing"),
            (Some(89000.0), Some("xx".to_string()), "tpsl xx"),
            (None, Some("sl".to_string()), "tpsl without trigger"),
        ] {
            let err = place_order(
                &deps,
                PlaceIntent {
                    side: "sell".to_string(),
                    order_type: "trigger".to_string(),
                    price: 89000.0,
                    reduce_only: true,
                    trigger_px: tp,
                    tpsl,
                    is_market: Some(true),
                    trigger_is_market: Some(true),
                    ..mk_intent()
                },
            )
            .await
            .unwrap_err();
            assert!(!err.is_empty(), "{why}");
        }
        assert_eq!(
            fake.placed.lock().unwrap_or_else(|e| e.into_inner()).len(),
            3,
            "invalid trigger inputs must not reach the adapter"
        );
    }

    /// D10 harness: one connected account, flat, with a fresh book and
    /// catalog row; the fake fills per `fill_fraction` (0 = resting).
    fn filled_harness() -> (
        Arc<SyncManager>,
        Arc<crate::strategy::testkit::FakeStrategyAdapter>,
        EventBus,
        Arc<MarketCatalog>,
        Arc<RealtimeEngine>,
    ) {
        use crate::core::market::Instrument;
        use crate::core::types::{AccountLive, OrderBook, PriceLevel};
        use crate::core::util::now_ms;
        use crate::strategy::testkit::{self, FakeStrategyAdapter};

        let now = now_ms();
        let (db, _dir) = testkit::temp_db();
        let sync = Arc::new(SyncManager::new());
        let fake = Arc::new(FakeStrategyAdapter::new("hyperliquid"));
        db.insert_account(&testkit::account_row("acc-1", "hyperliquid"))
            .expect("account");
        sync.insert("acc-1".to_string(), fake.clone());
        db.replace_instruments(
            "hyperliquid",
            &[Instrument {
                exchange_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
                tick_size: Some(1.0),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                max_leverage: Some(40.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".to_string(),
                market_id: None,
                status: "trading".to_string(),
                updated_at: now,
                maintenance_margin_fraction: None,
            }],
        )
        .expect("seed catalog");
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db.clone()));
        let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None));
        {
            let map = sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-1".to_string(),
                AccountLive {
                    account_id: "acc-1".to_string(),
                    adapter_id: "hyperliquid".to_string(),
                    wallet_key: None,
                    status: "connected".to_string(),
                    latency_ms: Some(50),
                    equity_usd: 10_000.0,
                    available_usd: Some(10_000.0),
                    pnl_usd: Some(0.0),
                    currency: "USDC".to_string(),
                    positions: vec![],
                    source: "rest".to_string(),
                    degraded: false,
                    error: None,
                    ts: now,
                },
            );
        }
        streams.inject_book(
            &("hyperliquid".to_string(), "BTC".to_string()),
            OrderBook {
                adapter_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
                bids: vec![PriceLevel(91000.0, 1.0)],
                asks: vec![PriceLevel(91010.0, 1.0)],
                ts: now,
            },
        );
        (sync, fake, bus, catalog, streams)
    }

    fn deps_for(
        store: Arc<OrderStore>,
        sync: &Arc<SyncManager>,
        catalog: &Arc<MarketCatalog>,
        streams: &Arc<RealtimeEngine>,
        bus: &EventBus,
    ) -> ExecDeps {
        ExecDeps {
            orders: store,
            sync: sync.clone(),
            streams: streams.clone(),
            catalog: catalog.clone(),
            bus: bus.clone(),
        }
    }

    /// D10 helper: one manual buy, no trigger, no reduce-only.
    async fn place_into(
        deps: &ExecDeps,
        order_type: &str,
        qty: f64,
        price: f64,
    ) -> Result<OrderInfo, String> {
        place_order(
            deps,
            PlaceIntent {
                order_type: order_type.to_string(),
                quantity: qty,
                price,
                ..mk_intent()
            },
        )
        .await
    }

    /// D10 (a) + §2 + (e): a filled response applies the position at
    /// once (no query — the fake's order-status map is empty, so the
    /// old query path would leave the order Submitted); a partial IOC
    /// applies only totalSz; a resting order moves nothing; an
    /// exchange error is Rejected with the message verbatim.
    #[tokio::test]
    async fn filled_response_applies_position_immediately() {
        use crate::bus::AppEvent;

        let (sync, fake, bus, catalog, streams) = filled_harness();
        let mut rx = bus.subscribe();
        let set_fraction = |f: f64| {
            fake.fill_fraction
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert("acc-1".to_string(), f);
        };
        let positions = || {
            sync.live_states()
                .into_iter()
                .find(|l| l.account_id == "acc-1")
                .map(|l| l.positions)
                .unwrap_or_default()
        };
        // Full fill: position appears at once, and the UI hears it.
        set_fraction(1.0);
        let deps = deps_for(Arc::new(OrderStore::new()), &sync, &catalog, &streams, &bus);
        let info = place_into(&deps, "ioc", 0.01, 90000.0)
            .await
            .expect("fill places");
        assert_eq!(info.status, OrderStatus::Filled);
        assert!((info.filled_quantity - 0.01).abs() < 1e-12);
        assert_eq!(info.average_fill_price, Some(90000.0));
        assert_eq!(info.remaining_quantity, 0.0);
        let p = positions();
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].side, "long");
        assert!((p[0].qty - 0.01).abs() < 1e-12);
        let mut saw_live = false;
        for _ in 0..8 {
            match rx.try_recv() {
                Ok(AppEvent::AccountLive(l)) if l.account_id == "acc-1" => {
                    assert_eq!(l.positions.len(), 1);
                    saw_live = true;
                    break;
                }
                Ok(_) => continue,
                Err(_) => break,
            }
        }
        assert!(saw_live, "fill must publish AccountLive at once");
        // Partial IOC: only totalSz (0.01 of 0.02) is added.
        set_fraction(0.5);
        let deps = deps_for(Arc::new(OrderStore::new()), &sync, &catalog, &streams, &bus);
        let info = place_into(&deps, "ioc", 0.02, 90000.0)
            .await
            .expect("partial places");
        assert_eq!(info.status, OrderStatus::Filled);
        assert!((info.filled_quantity - 0.01).abs() < 1e-12);
        let p = positions();
        assert_eq!(p.len(), 1);
        assert!(
            (p[0].qty - 0.02).abs() < 1e-12,
            "0.01 + 0.01, not 0.01 + 0.02"
        );
        // Resting: the position does not move.
        set_fraction(0.0);
        let deps = deps_for(Arc::new(OrderStore::new()), &sync, &catalog, &streams, &bus);
        let info = place_into(&deps, "limit", 0.01, 90000.0)
            .await
            .expect("resting places");
        assert_eq!(info.status, OrderStatus::Open);
        assert!((positions()[0].qty - 0.02).abs() < 1e-12);
        // Exchange error: Rejected, message verbatim.
        fake.fail_accounts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-1".to_string());
        let store = Arc::new(OrderStore::new());
        let deps = deps_for(store.clone(), &sync, &catalog, &streams, &bus);
        let err = place_into(&deps, "ioc", 0.01, 90000.0).await.unwrap_err();
        assert_eq!(err, "模拟拒单");
        let rec = store.list().into_iter().next().expect("record kept");
        assert_eq!(rec.status, OrderStatus::Rejected);
        assert_eq!(rec.error.as_deref(), Some("模拟拒单"));
        assert!((positions()[0].qty - 0.02).abs() < 1e-12);
    }

    /// One exchange open-orders row, for the sync tests.
    fn exchange_order(oid: &str, cloid: &str) -> Order {
        Order {
            order_id: oid.to_string(),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            quantity: 0.01,
            price: Some(90000.0),
            status: OrderStatus::Open,
            ts: 1000,
            trigger_px: None,
            tpsl: None,
            filled_quantity: 0.0,
            average_fill_price: None,
            reduce_only: false,
            is_position_tpsl: false,
        }
    }

    /// Test double for the open-orders sync: a canned open-orders
    /// list and canned order-status answers, no network.
    struct FakeOrdersAdapter {
        open: std::sync::Mutex<Vec<Order>>,
        by_cloid: std::sync::Mutex<HashMap<String, OrderInfo>>,
        by_oid: std::sync::Mutex<HashMap<u64, OrderInfo>>,
    }

    #[async_trait]
    impl ExchangeAdapter for FakeOrdersAdapter {
        fn id(&self) -> &str {
            "hyperliquid"
        }
        fn name(&self) -> &str {
            "Fake Hyperliquid"
        }
        async fn connect(&self) -> VenueResult<()> {
            Ok(())
        }
        async fn disconnect(&self) -> VenueResult<()> {
            Ok(())
        }
        async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
            Ok(self.open.lock().unwrap_or_else(|e| e.into_inner()).clone())
        }
        async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
            Err(VenueError::unsupported("下单"))
        }
        async fn cancel_order(
            &self,
            _account_id: &str,
            _order_id: &str,
            _symbol: &str,
        ) -> VenueResult<()> {
            Ok(())
        }
        async fn query_order_by_cloid(
            &self,
            _account_id: &str,
            cloid: &str,
        ) -> VenueResult<OrderInfo> {
            if cloid == "0xerr" {
                // A read-path transport failure: realistic `Transport`,
                // deliberately NOT "unknownOid" — it must never
                // strike (F4a).
                return Err(VenueError::transport(
                    "Hyperliquid 查询失败：connection reset".to_string(),
                ));
            }
            self.by_cloid
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(cloid)
                .cloned()
                .ok_or_else(|| VenueError::rejected(UNKNOWN_OID.to_string()))
        }
        async fn query_order_by_oid(&self, _account_id: &str, oid: u64) -> VenueResult<OrderInfo> {
            self.by_oid
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&oid)
                .cloned()
                .ok_or_else(|| VenueError::rejected(UNKNOWN_OID.to_string()))
        }
    }

    #[test]
    fn merge_open_orders_reports_missing_and_imports_external() {
        let store = OrderStore::new();
        let mut a = record("0xaaa", OrderStatus::Open);
        a.order_id = "1".to_string();
        store.insert(a);
        let mut b = record("0xbbb", OrderStatus::Open);
        b.order_id = "2".to_string();
        store.insert(b);
        let mut filled = record("0xeee", OrderStatus::Filled);
        filled.order_id = "5".to_string();
        store.insert(filled);
        let mut unresolved = record("0xfff", OrderStatus::Unresolved);
        unresolved.order_id = "6".to_string();
        store.insert(unresolved);

        let (live, missing) = store.merge_open_orders(
            "acc-1",
            &[exchange_order("2", "0xbbb"), exchange_order("3", "0xccc")],
        );
        assert_eq!(live.len(), 2);
        assert_eq!(live[0].order_id, "2");
        assert_eq!(live[1].order_id, "3");
        assert_eq!(live[1].client_order_id, "0xccc");
        // Only A is missing: the Filled record is terminal, and the
        // Unresolved one is deliberately never cleaned up by a list
        // diff.
        assert_eq!(missing.len(), 1);
        assert_eq!(missing[0].client_order_id, "0xaaa");
        // The website order was imported into the store.
        assert_eq!(store.get("0xccc").unwrap().status, OrderStatus::Open);
    }

    /// End-to-end sync (real-machine incident 2026-11-26): an order
    /// canceled on the website must leave the store, and a
    /// website-placed order must appear and be cancellable.
    #[tokio::test]
    async fn sync_open_orders_imports_external_and_cleans_up_missing() {
        use crate::bus::EventBus;
        use crate::data_engine::realtime::RealtimeEngine;
        use crate::market::catalog::MarketCatalog;
        use crate::market::sync::SyncManager;

        // Local records: A (oid "1", Open) will be missing from the
        // exchange list — the fake query says Canceled. B (oid "2",
        // Open) stays listed — stays Open.
        let store = Arc::new(OrderStore::new());
        let mut a = record("0xaaa", OrderStatus::Open);
        a.order_id = "1".to_string();
        store.insert(a);
        let mut b = record("0xbbb", OrderStatus::Open);
        b.order_id = "2".to_string();
        store.insert(b);
        // A record for another account must be untouched.
        let mut other = record("0xddd", OrderStatus::Open);
        other.account_id = "acc-2".to_string();
        other.order_id = "9".to_string();
        store.insert(other);

        // Exchange list: B (still open) + C (oid "3", placed on the
        // website with a cloid) + D (oid "4", website order, no cloid).
        let fake = Arc::new(FakeOrdersAdapter {
            open: std::sync::Mutex::new(vec![
                exchange_order("2", "0xbbb"),
                exchange_order("3", "0xccc"),
                exchange_order("4", ""),
            ]),
            by_cloid: std::sync::Mutex::new(HashMap::from([("0xaaa".to_string(), {
                let mut q = record("0xaaa", OrderStatus::Canceled);
                q.order_id = "1".to_string();
                q
            })])),
            by_oid: std::sync::Mutex::new(HashMap::new()),
        });
        let sync = Arc::new(SyncManager::new());
        sync.insert("acc-1".to_string(), fake);
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let deps = ExecDeps {
            orders: store.clone(),
            sync: sync.clone(),
            streams: Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None)),
            catalog: catalog.clone(),
            bus: bus.clone(),
        };
        let live = crate::reconcile::sync_open_orders_for_adapter(deps.sync.adapter("acc-1").unwrap().as_ref(), &deps.orders, Some(deps.sync.as_ref()), &deps.bus, "acc-1").await.expect("sync");
        // Live list: B + C + D, in exchange order.
        assert_eq!(live.len(), 3);
        assert_eq!(live[0].order_id, "2");
        assert_eq!(live[1].order_id, "3");
        assert_eq!(live[1].client_order_id, "0xccc");
        assert_eq!(live[2].order_id, "4");
        assert_eq!(live[2].client_order_id, "acc-1:oid:4");
        // A was queried and marked Canceled; B stayed Open; the
        // website orders were imported into the store.
        assert_eq!(store.get("0xaaa").unwrap().status, OrderStatus::Canceled);
        assert_eq!(store.get("0xbbb").unwrap().status, OrderStatus::Open);
        assert_eq!(store.get("0xccc").unwrap().status, OrderStatus::Open);
        assert_eq!(store.get("acc-1:oid:4").unwrap().status, OrderStatus::Open);
        // The other account's record was not touched.
        assert_eq!(store.get("0xddd").unwrap().status, OrderStatus::Open);
    }

    /// F4: an Unresolved record older than 3s is re-queried on the unified
    /// reconcile loop; 5 consecutive `unknownOid` strikes turn it Failed
    /// (releasing the duplicate guard), a terminal answer updates
    /// it, and a fresh Unresolved record is never touched.
    #[tokio::test]
    async fn unresolved_requery_five_strikes_turns_failed() {
        let store = Arc::new(OrderStore::new());
        let mut old = record("0xaaa", OrderStatus::Unresolved);
        old.updated_at = crate::core::util::now_ms() - 31_000;
        store.insert(old);
        let mut fresh = record("0xbbb", OrderStatus::Unresolved);
        fresh.side = "sell".to_string();
        fresh.updated_at = crate::core::util::now_ms();
        store.insert(fresh);
        // A transport failure (not unknownOid) must never strike.
        let mut err = record("0xerr", OrderStatus::Unresolved);
        err.side = "sell".to_string();
        err.updated_at = crate::core::util::now_ms() - 31_000;
        store.insert(err);
        let fake = Arc::new(FakeOrdersAdapter {
            open: std::sync::Mutex::new(vec![]),
            by_cloid: std::sync::Mutex::new(HashMap::new()),
            by_oid: std::sync::Mutex::new(HashMap::new()),
        });
        let sync = Arc::new(SyncManager::new());
        sync.insert("acc-1".to_string(), fake.clone());
        let deps = deps_with(store.clone(), sync);
        for _ in 0..4 {
            crate::reconcile::sync_open_orders_for_adapter(deps.sync.adapter("acc-1").unwrap().as_ref(), &deps.orders, Some(deps.sync.as_ref()), &deps.bus, "acc-1").await.expect("sync");
            assert_eq!(store.get("0xaaa").unwrap().status, OrderStatus::Unresolved);
        }
        crate::reconcile::sync_open_orders_for_adapter(deps.sync.adapter("acc-1").unwrap().as_ref(), &deps.orders, Some(deps.sync.as_ref()), &deps.bus, "acc-1").await.expect("sync");
        let failed = store.get("0xaaa").unwrap();
        assert_eq!(failed.status, OrderStatus::Failed);
        assert_eq!(
            failed.error.as_deref(),
            Some("多次查询仍无此单，请人工核对")
        );
        // Fresh record untouched, transport-error record never
        // struck, and the Failed one no longer blocks the
        // same-params order.
        assert_eq!(store.get("0xbbb").unwrap().status, OrderStatus::Unresolved);
        assert_eq!(store.get("0xerr").unwrap().status, OrderStatus::Unresolved);
        assert!(store
            .has_unresolved_duplicate(&crate::store::orders::DuplicateOrderQuery {
                account_id: "acc-1",
                symbol: "BTC",
                side: "buy",
                reduce_only: false,
                order_type: "limit",
                qty: 0.01,
                price: 90000.0,
                tpsl: None,
                trigger_px: None,
            })
            .is_none());
        // A terminal answer updates the record instead of striking.
        let mut old2 = record("0xccc", OrderStatus::Unresolved);
        old2.updated_at = crate::core::util::now_ms() - 31_000;
        store.insert(old2);
        fake.by_cloid
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("0xccc".to_string(), record("0xccc", OrderStatus::Canceled));
        crate::reconcile::sync_open_orders_for_adapter(deps.sync.adapter("acc-1").unwrap().as_ref(), &deps.orders, Some(deps.sync.as_ref()), &deps.bus, "acc-1").await.expect("sync");
        assert_eq!(store.get("0xccc").unwrap().status, OrderStatus::Canceled);
    }

    /// F7: listing open orders is a pure store read — no adapter is
    /// needed (or consulted), and only open-state records come back.
    #[tokio::test]
    async fn list_open_orders_reads_the_store_only() {
        let store = Arc::new(OrderStore::new());
        store.insert(record("0xaaa", OrderStatus::Open));
        store.insert(record("0xbbb", OrderStatus::Unresolved));
        store.insert(record("0xccc", OrderStatus::Filled));
        let deps = deps_with(store, Arc::new(SyncManager::new()));
        let open = list_open_orders(&deps, "acc-1").await.expect("list");
        assert_eq!(open.len(), 2);
        assert!(open.iter().any(|o| o.client_order_id == "0xaaa"));
        assert!(open.iter().any(|o| o.client_order_id == "0xbbb"));
    }

    /// F4b: strikes clear explicitly on leaving Unresolved, and the
    /// 10-minute sweep drops entries that stopped updating.
    #[test]
    fn unknown_oid_strikes_clear_and_prune() {
        let store = OrderStore::new();
        assert_eq!(store.unknown_oid_strike("0xaaa", 1000), 1);
        assert_eq!(store.unknown_oid_strike("0xaaa", 2000), 2);
        store.clear_unknown_oid("0xaaa");
        assert_eq!(store.unknown_oid_strike("0xaaa", 3000), 1);
        store.unknown_oid_strike("0xold", 0);
        store.prune_unknown_oid_strikes(600_001);
        assert_eq!(store.unknown_oid_strike("0xold", 600_002), 1);
    }

    /// P0-7 regression: explicit limit stop-loss (`trigger_is_market: Some(false)`)
    /// preserves the user's exact tick-aligned limit price (NO ±3% SL_SLIPPAGE_BPS shift),
    /// whereas market stop-loss (`Some(true)`) still applies the ±3% buffer.
    #[tokio::test]
    async fn limit_stop_loss_preserves_exact_price_while_market_sl_buffers() {
        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let deps = deps_for(Arc::new(OrderStore::new()), &sync, &catalog, &streams, &bus);

        let lim = place_order(
            &deps,
            PlaceIntent {
                side: "sell".to_string(),
                order_type: "trigger".to_string(),
                price: 59500.0,
                reduce_only: true,
                trigger_px: Some(60000.0),
                tpsl: Some("sl".to_string()),
                is_market: Some(false),
                trigger_is_market: Some(false),
                ..mk_intent()
            },
        )
        .await
        .expect("limit SL places");
        assert_eq!(lim.price, Some(59500.0));

        let mkt = place_order(
            &deps,
            PlaceIntent {
                side: "sell".to_string(),
                order_type: "trigger".to_string(),
                price: 60000.0,
                reduce_only: true,
                trigger_px: Some(60000.0),
                tpsl: Some("sl".to_string()),
                is_market: Some(true),
                trigger_is_market: Some(true),
                ..mk_intent()
            },
        )
        .await
        .expect("market SL places");
        assert_eq!(mkt.price, Some(58200.0)); // 60000 * 0.97
    }

    #[tokio::test]
    async fn place_position_tpsl_pair_enforces_hedge_guardrails_before_adapter() {
        let bus = EventBus::new(16);
        let sync = Arc::new(SyncManager::new());
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let deps = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync: Arc::clone(&sync),
            streams: Arc::new(RealtimeEngine::new(
                bus.clone(),
                Arc::clone(&catalog),
                Some(sync),
            )),
            catalog,
            bus,
        };
        // Inverted long TP/SL (sl 120 > tp 90) on an unconnected account must fail
        // with the guardrail error rather than an adapter-missing error.
        let sl_intent = PlaceIntent {
            account_id: "unconnected-acc".to_string(),
            side: "sell".to_string(),
            order_type: "market".to_string(),
            quantity: 1.0,
            price: 120.0,
            reduce_only: true,
            trigger_px: Some(120.0),
            tpsl: Some("sl".to_string()),
            is_market: Some(true),
            trigger_is_market: Some(true),
            origin: "protect:test".to_string(),
            trigger_slippage_bps: Some(500),
            ..mk_intent()
        };
        let tp_intent = PlaceIntent {
            account_id: "unconnected-acc".to_string(),
            side: "sell".to_string(),
            order_type: "market".to_string(),
            quantity: 1.0,
            price: 90.0,
            reduce_only: true,
            trigger_px: Some(90.0),
            tpsl: Some("tp".to_string()),
            is_market: Some(true),
            trigger_is_market: Some(true),
            origin: "protect:test".to_string(),
            trigger_slippage_bps: Some(500),
            ..mk_intent()
        };
        let err = place_position_tpsl_pair(&deps, sl_intent, tp_intent)
            .await
            .expect_err("inverted long TP/SL must be rejected before adapter lookup");
        assert!(
            err.contains("止损触发价") || err.contains("止盈触发价"),
            "expected TP/SL guardrail error before adapter lookup, got: {err}"
        );
    }

    #[tokio::test]
    async fn place_position_tpsl_pair_preserves_limit_is_market_false() {
        use crate::core::error::VenueResult;

        struct RecordingTpslAdapter {
            captured: std::sync::Mutex<Option<(OrderRequest, OrderRequest)>>,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for RecordingTpslAdapter {
            fn id(&self) -> &str {
                "arcus"
            }
            fn name(&self) -> &str {
                "Arcus"
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(
                &self,
                _account_id: &str,
                _order_id: &str,
                _symbol: &str,
            ) -> VenueResult<()> {
                Ok(())
            }
            async fn place_tpsl_pair(
                &self,
                sl: OrderRequest,
                tp: OrderRequest,
            ) -> VenueResult<(Order, Order)> {
                let sl_ord = Order {
                    order_id: "sl-1".to_string(),
                    client_order_id: sl.client_order_id.clone().unwrap_or_default(),
                    exchange_id: sl.exchange_id.clone(),
                    account_id: sl.account_id.clone(),
                    symbol: sl.symbol.clone(),
                    side: sl.side.clone(),
                    order_type: sl.order_type.clone(),
                    status: OrderStatus::Open,
                    price: sl.price,
                    quantity: sl.quantity,
                    filled_quantity: 0.0,
                    average_fill_price: None,
                    trigger_px: sl.trigger_px,
                    tpsl: sl.tpsl.clone(),
                    reduce_only: true,
                    is_position_tpsl: true,
                    ts: 1_000,
                };
                let tp_ord = Order {
                    order_id: "tp-1".to_string(),
                    client_order_id: tp.client_order_id.clone().unwrap_or_default(),
                    exchange_id: tp.exchange_id.clone(),
                    account_id: tp.account_id.clone(),
                    symbol: tp.symbol.clone(),
                    side: tp.side.clone(),
                    order_type: tp.order_type.clone(),
                    status: OrderStatus::Open,
                    price: tp.price,
                    quantity: tp.quantity,
                    filled_quantity: 0.0,
                    average_fill_price: None,
                    trigger_px: tp.trigger_px,
                    tpsl: tp.tpsl.clone(),
                    reduce_only: true,
                    is_position_tpsl: true,
                    ts: 1_000,
                };
                *self.captured.lock().unwrap_or_else(|e| e.into_inner()) = Some((sl, tp));
                Ok((sl_ord, tp_ord))
            }
        }

        let (sync, _fake, bus, _old_catalog, streams) = filled_harness();
        let (db, _dir) = crate::strategy::testkit::temp_db();
        db.replace_instruments(
            "arcus",
            &[crate::core::market::Instrument {
                exchange_id: "arcus".to_string(),
                symbol: "BTC".to_string(),
                tick_size: Some(1.0),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".to_string(),
                market_id: None,
                status: "trading".to_string(),
                updated_at: crate::core::util::now_ms(),
                maintenance_margin_fraction: None,
            }],
        )
        .expect("seed arcus catalog");
        let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db));
        let adapter = Arc::new(RecordingTpslAdapter {
            captured: std::sync::Mutex::new(None),
        });
        sync.insert("acc-1".to_string(), adapter.clone());
        let deps = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync,
            streams,
            catalog,
            bus,
        };
        let sl_intent = PlaceIntent {
            side: "sell".to_string(),
            quantity: 1.0,
            price: 89.0,
            reduce_only: true,
            trigger_px: Some(90.0),
            tpsl: Some("sl".to_string()),
            is_market: Some(false),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };
        let tp_intent = PlaceIntent {
            side: "sell".to_string(),
            quantity: 1.0,
            price: 120.0,
            reduce_only: true,
            trigger_px: Some(120.0),
            tpsl: Some("tp".to_string()),
            is_market: Some(false),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };
        place_position_tpsl_pair(&deps, sl_intent, tp_intent)
            .await
            .expect("limit TPSL pair should succeed");
        let (sl_req, tp_req) = adapter
            .captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .expect("adapter should capture both requests");
        assert_eq!(sl_req.is_market, Some(false));
        assert_eq!(sl_req.trigger_is_market, Some(false));
        assert_eq!(tp_req.is_market, Some(false));
        assert_eq!(tp_req.trigger_is_market, Some(false));
    }

    #[tokio::test]
    async fn place_order_migrates_preseeded_cloid_watermark_without_double_counting() {
        let (sync, fake, bus, catalog, streams) = filled_harness();
        fake.fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-1".to_string(), 1.0);
        let store = Arc::new(OrderStore::new());
        let cloid = "0xpreseedwatermark0000000000000001".to_string();
        // Pre-seed 0.004 BTC already applied under `cloid` before exchange assigns `order_id`.
        let pre = store.note_applied_cum_fill("acc-1", &cloid, 0.004);
        assert!((pre - 0.004).abs() < 1e-12);
        let deps = deps_for(store, &sync, &catalog, &streams, &bus);

        let info = place_order(
            &deps,
            PlaceIntent {
                order_type: "ioc".to_string(),
                client_order_id: Some(cloid),
                ..mk_intent()
            },
        )
        .await
        .expect("place_order succeeds");
        assert_eq!(info.status, OrderStatus::Filled);
        assert!(!info.order_id.is_empty());

        // Only the remaining 0.006 delta (0.01 - 0.004) should be applied to SyncManager.
        let live = sync.get_live("acc-1").expect("live present");
        assert_eq!(live.positions.len(), 1);
        assert!(
            (live.positions[0].qty - 0.006).abs() < 1e-12,
            "expected migrated delta 0.006, got {}",
            live.positions[0].qty
        );
    }

    #[tokio::test]
    async fn place_order_preserves_ws_backfilled_real_fill_vwap_when_adapter_returns_none() {
        use crate::core::error::VenueResult;
        use crate::core::types::TradeInfo;

        struct FilledNoAvgAdapter;
        #[async_trait::async_trait]
        impl ExchangeAdapter for FilledNoAvgAdapter {
            fn id(&self) -> &str { "hyperliquid" }
            fn name(&self) -> &str { "Hyperliquid" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
                Ok(Order {
                    order_id: "oid-no-avg-1".to_string(),
                    client_order_id: req.client_order_id.unwrap_or_default(),
                    exchange_id: "hyperliquid".to_string(),
                    account_id: req.account_id,
                    symbol: req.symbol,
                    side: req.side,
                    order_type: req.order_type,
                    quantity: req.quantity,
                    price: req.price,
                    status: OrderStatus::Filled,
                    ts: crate::core::util::now_ms(),
                    trigger_px: None,
                    tpsl: None,
                    filled_quantity: req.quantity,
                    average_fill_price: None,
                    reduce_only: req.reduce_only,
                    is_position_tpsl: false,
                })
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
        }

        let (sync, _fake, bus, catalog, streams) = filled_harness();
        sync.insert("acc-1".to_string(), Arc::new(FilledNoAvgAdapter));
        let store = Arc::new(OrderStore::new());
        let cloid = "0xwsvwappreserve0000000000000002".to_string();
        store.append_fills(
            &cloid,
            vec![TradeInfo {
                trade_id: "ws-fill-1".to_string(),
                exchange_id: "hyperliquid".to_string(),
                order_id: "oid-no-avg-1".to_string(),
                client_order_id: cloid.clone(),
                account_id: "acc-1".to_string(),
                symbol: "BTC".to_string(),
                side: "buy".to_string(),
                price: 91_234.5,
                quantity: 0.01,
                fee: Some(0.05),
                fee_currency: Some("USDC".to_string()),
                timestamp: crate::core::util::now_ms(),
            }],
        );
        let deps = deps_for(store.clone(), &sync, &catalog, &streams, &bus);

        let info = place_order(
            &deps,
            PlaceIntent {
                order_type: "ioc".to_string(),
                client_order_id: Some(cloid.clone()),
                ..mk_intent()
            },
        )
        .await
        .expect("place_order succeeds");

        assert_eq!(info.status, OrderStatus::Filled);
        assert_eq!(info.average_fill_price, Some(91_234.5));
        assert_eq!(
            store.get(&cloid).expect("stored").average_fill_price,
            Some(91_234.5)
        );
        let live = sync.get_live("acc-1").expect("live present");
        assert_eq!(live.positions.len(), 1);
        assert!((live.positions[0].entry_price - 91_234.5).abs() < 1e-12);
    }

    #[tokio::test]
    async fn place_order_returns_ws_updated_filled_when_adapter_returns_open() {
        use crate::core::error::VenueResult;

        struct WsRacesOpenAdapter {
            store: Arc<OrderStore>,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for WsRacesOpenAdapter {
            fn id(&self) -> &str { "hyperliquid" }
            fn name(&self) -> &str { "Hyperliquid" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
                let cloid = req.client_order_id.clone().unwrap_or_default();
                let now_ts = crate::core::util::now_ms();
                // Simulate private WS delivering terminal Filled before HTTP response returns Open.
                let ws_filled = OrderInfo {
                    order_id: "oid-ws-race-1".to_string(),
                    client_order_id: cloid.clone(),
                    exchange_id: "hyperliquid".to_string(),
                    account_id: req.account_id.clone(),
                    symbol: req.symbol.clone(),
                    side: req.side.clone(),
                    order_type: req.order_type.clone(),
                    status: OrderStatus::Filled,
                    price: req.price,
                    quantity: req.quantity,
                    filled_quantity: req.quantity,
                    remaining_quantity: 0.0,
                    average_fill_price: Some(90_123.0),
                    error: None,
                    trigger_px: None,
                    tpsl: None,
                    reduce_only: req.reduce_only,
                    is_position_tpsl: false,
                    origin: "manual".to_string(),
                    created_at: now_ts,
                    updated_at: now_ts,
                };
                self.store.insert(ws_filled);
                Ok(Order {
                    order_id: "oid-ws-race-1".to_string(),
                    client_order_id: cloid,
                    exchange_id: "hyperliquid".to_string(),
                    account_id: req.account_id,
                    symbol: req.symbol,
                    side: req.side,
                    order_type: req.order_type,
                    quantity: req.quantity,
                    price: req.price,
                    status: OrderStatus::Open,
                    ts: now_ts,
                    trigger_px: None,
                    tpsl: None,
                    filled_quantity: 0.0,
                    average_fill_price: None,
                    reduce_only: req.reduce_only,
                    is_position_tpsl: false,
                })
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
        }

        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let store = Arc::new(OrderStore::new());
        sync.insert(
            "acc-1".to_string(),
            Arc::new(WsRacesOpenAdapter {
                store: Arc::clone(&store),
            }),
        );
        let deps = deps_for(store.clone(), &sync, &catalog, &streams, &bus);

        let info = place_into(&deps, "limit", 0.01, 90_000.0)
            .await
            .expect("place_order succeeds");
        assert_eq!(info.status, OrderStatus::Filled);
        assert!((info.filled_quantity - 0.01).abs() < 1e-12);
        assert_eq!(info.average_fill_price, Some(90_123.0));
    }

    #[tokio::test]
    async fn cancel_open_orders_for_leg_cancels_manual_post_restart_orders() {
        use crate::core::error::VenueResult;

        struct RecordingCancelAdapter {
            canceled: std::sync::Mutex<Vec<(String, String, String)>>,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for RecordingCancelAdapter {
            fn id(&self) -> &str { "hyperliquid" }
            fn name(&self) -> &str { "Hyperliquid" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(
                &self,
                account_id: &str,
                order_id: &str,
                symbol: &str,
            ) -> VenueResult<()> {
                self.canceled
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push((account_id.to_string(), order_id.to_string(), symbol.to_string()));
                Ok(())
            }
            async fn query_order_by_cloid(&self, account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
                let mut o = record(cloid, OrderStatus::Canceled);
                o.account_id = account_id.to_string();
                Ok(o)
            }
        }

        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let adapter = Arc::new(RecordingCancelAdapter {
            canceled: std::sync::Mutex::new(Vec::new()),
        });
        sync.insert("acc-1".to_string(), adapter.clone());
        let store = Arc::new(OrderStore::new());

        // Post-restart imported manual order on acc-1 BTC (should be canceled).
        let mut manual_btc = record("0xmanual-btc", OrderStatus::Open);
        manual_btc.order_id = "oid-m1".to_string();
        manual_btc.origin = "manual".to_string();
        store.insert(manual_btc);

        // Strategy order on acc-1 BTC (should also be canceled).
        let mut strat_btc = record("0xstrat-btc", OrderStatus::PartiallyFilled);
        strat_btc.order_id = "oid-s1".to_string();
        strat_btc.origin = "strategy:s1".to_string();
        store.insert(strat_btc);

        // Terminal order on acc-1 BTC (must be skipped).
        let mut filled_btc = record("0xfilled-btc", OrderStatus::Filled);
        filled_btc.order_id = "oid-f1".to_string();
        store.insert(filled_btc);

        // Open order on different symbol ETH (must be skipped).
        let mut open_eth = record("0xopen-eth", OrderStatus::Open);
        open_eth.symbol = "ETH".to_string();
        open_eth.order_id = "oid-e1".to_string();
        store.insert(open_eth);

        // Open order on different account acc-2 BTC (must be skipped).
        let mut open_acc2 = record("0xopen-acc2", OrderStatus::Open);
        open_acc2.account_id = "acc-2".to_string();
        open_acc2.order_id = "oid-a2".to_string();
        store.insert(open_acc2);

        let deps = deps_for(store.clone(), &sync, &catalog, &streams, &bus);
        let attempted = cancel_open_orders_for_leg(&deps, "acc-1", "btc").await;
        assert_eq!(attempted, 2);

        let canceled = adapter.canceled.lock().unwrap_or_else(|e| e.into_inner()).clone();
        assert_eq!(canceled.len(), 2);
        let ids: Vec<&str> = canceled.iter().map(|(_, id, _)| id.as_str()).collect();
        assert!(ids.contains(&"0xmanual-btc"));
        assert!(ids.contains(&"0xstrat-btc"));
    }

    #[tokio::test]
    async fn cancel_open_orders_for_leg_skips_protective_orders() {
        use crate::core::error::VenueResult;

        struct RecordingCancelAdapter {
            canceled: std::sync::Mutex<Vec<String>>,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for RecordingCancelAdapter {
            fn id(&self) -> &str { "hyperliquid" }
            fn name(&self) -> &str { "Hyperliquid" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(
                &self,
                _account_id: &str,
                order_id: &str,
                _symbol: &str,
            ) -> VenueResult<()> {
                self.canceled
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(order_id.to_string());
                Ok(())
            }
            async fn query_order_by_cloid(&self, account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
                let mut o = record(cloid, OrderStatus::Canceled);
                o.account_id = account_id.to_string();
                Ok(o)
            }
        }

        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let adapter = Arc::new(RecordingCancelAdapter {
            canceled: std::sync::Mutex::new(Vec::new()),
        });
        sync.insert("acc-1".to_string(), adapter.clone());
        let store = Arc::new(OrderStore::new());

        // Plain resting order on acc-1 BTC (must be canceled).
        let mut resting = record("0xplain-btc", OrderStatus::Open);
        resting.order_id = "oid-plain".to_string();
        store.insert(resting);

        // Order with origin = "protect:*" (must be skipped).
        let mut protect_origin = record("0xprotect-origin", OrderStatus::Open);
        protect_origin.order_id = "oid-prot".to_string();
        protect_origin.origin = "protect:strat-1".to_string();
        store.insert(protect_origin);

        // Order with tpsl = Some("sl") even with manual origin (must be skipped).
        let mut tpsl_sl = record("0xtpsl-sl", OrderStatus::Open);
        tpsl_sl.order_id = "oid-sl".to_string();
        tpsl_sl.origin = "manual".to_string();
        tpsl_sl.tpsl = Some("sl".to_string());
        tpsl_sl.trigger_px = Some(85_000.0);
        store.insert(tpsl_sl);

        // Order with tpsl = Some("tp") (must be skipped).
        let mut tpsl_tp = record("0xtpsl-tp", OrderStatus::Open);
        tpsl_tp.order_id = "oid-tp".to_string();
        tpsl_tp.origin = "strategy:s1".to_string();
        tpsl_tp.tpsl = Some("tp".to_string());
        tpsl_tp.trigger_px = Some(98_000.0);
        store.insert(tpsl_tp);

        let deps = deps_for(store.clone(), &sync, &catalog, &streams, &bus);
        let attempted = cancel_open_orders_for_leg(&deps, "acc-1", "BTC").await;
        assert_eq!(attempted, 1);

        let canceled = adapter.canceled.lock().unwrap_or_else(|e| e.into_inner()).clone();
        assert_eq!(canceled.as_slice(), &["0xplain-btc"]);
        drop(canceled);

        let attempted_all =
            cancel_open_orders_for_leg_with_protect(&deps, "acc-1", "BTC", true).await;
        assert_eq!(attempted_all, 3);
        let canceled_all = adapter.canceled.lock().unwrap_or_else(|e| e.into_inner()).clone();
        assert!(canceled_all.contains(&"0xprotect-origin".to_string()));
        assert!(canceled_all.contains(&"0xtpsl-sl".to_string()));
        assert!(canceled_all.contains(&"0xtpsl-tp".to_string()));

        let unres = record("0xunres-btc", OrderStatus::Unresolved);
        let pend = record("0xpend-btc", OrderStatus::Pending);
        store.insert(unres);
        store.insert(pend);
        let open_list = list_open_orders(&deps, "acc-1").await.unwrap_or_default();
        assert!(open_list.iter().any(|o| o.client_order_id == "0xunres-btc"));
        assert!(open_list.iter().any(|o| o.client_order_id == "0xpend-btc"));
    }

    #[tokio::test]
    async fn place_order_filled_branch_returns_ws_backfilled_average_fill_price_from_store() {
        use crate::core::error::VenueResult;

        struct WsBackfillDuringFilledAdapter {
            store: Arc<OrderStore>,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for WsBackfillDuringFilledAdapter {
            fn id(&self) -> &str { "hyperliquid" }
            fn name(&self) -> &str { "Hyperliquid" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
                let cloid = req.client_order_id.clone().unwrap_or_default();
                let now_ts = crate::core::util::now_ms();
                // Simulate private WS order update backfilling average_fill_price onto the
                // Submitted record in OrderStore before HTTP place_order returns Filled
                // with average_fill_price = None (and no TradeInfo fills yet).
                if let Some(mut cur) = self.store.get(&cloid) {
                    cur.average_fill_price = Some(91_555.5);
                    cur.updated_at = now_ts;
                    self.store.insert(cur);
                }
                Ok(Order {
                    order_id: "oid-filled-ws-avg-1".to_string(),
                    client_order_id: cloid,
                    exchange_id: "hyperliquid".to_string(),
                    account_id: req.account_id,
                    symbol: req.symbol,
                    side: req.side,
                    order_type: req.order_type,
                    quantity: req.quantity,
                    price: req.price,
                    status: OrderStatus::Filled,
                    ts: now_ts,
                    trigger_px: None,
                    tpsl: None,
                    filled_quantity: req.quantity,
                    average_fill_price: None,
                    reduce_only: req.reduce_only,
                    is_position_tpsl: false,
                })
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
        }

        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let store = Arc::new(OrderStore::new());
        sync.insert(
            "acc-1".to_string(),
            Arc::new(WsBackfillDuringFilledAdapter {
                store: Arc::clone(&store),
            }),
        );
        let deps = deps_for(store.clone(), &sync, &catalog, &streams, &bus);

        let info = place_into(&deps, "ioc", 0.01, 90_000.0)
            .await
            .expect("place_order succeeds");
        assert_eq!(info.status, OrderStatus::Filled);
        assert_eq!(info.average_fill_price, Some(91_555.5));
        assert_eq!(
            store.get(&info.client_order_id).expect("stored").average_fill_price,
            Some(91_555.5)
        );
    }

    #[tokio::test]
    async fn cancel_order_cleans_up_stale_submitted_on_unknown_oid_only() {
        use crate::core::error::{VenueError, VenueResult, UNKNOWN_OID};

        struct QueryErrorAdapter {
            unknown_oid: bool,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for QueryErrorAdapter {
            fn id(&self) -> &str { "hyperliquid" }
            fn name(&self) -> &str { "Hyperliquid" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                Err(VenueError::rejected("unused"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_order_by_cloid(&self, _account_id: &str, _cloid: &str) -> VenueResult<OrderInfo> {
                if self.unknown_oid {
                    Err(VenueError::Rejected {
                        code: None,
                        msg: UNKNOWN_OID.to_string(),
                    })
                } else {
                    Err(VenueError::Transport("timeout".into()))
                }
            }
        }

        let stale_ts = crate::core::util::now_ms() - 20_000;
        let make_stale_submitted = |cloid: &str| OrderInfo {
            order_id: String::new(),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            quantity: 0.01,
            price: Some(90_000.0),
            trigger_px: None,
            tpsl: None,
            status: OrderStatus::Submitted,
            filled_quantity: 0.0,
            remaining_quantity: 0.01,
            average_fill_price: None,
            error: None,
            origin: "manual".to_string(),
            created_at: stale_ts,
            updated_at: stale_ts,
            reduce_only: false,
            is_position_tpsl: false,
        };

        // Case 1: UNKNOWN_OID + empty open orders -> transitions to Failed
        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let store = Arc::new(OrderStore::new());
        store.insert(make_stale_submitted("cloid-zombie-unk"));
        sync.insert("acc-1".to_string(), Arc::new(QueryErrorAdapter { unknown_oid: true }));
        let deps = deps_for(store.clone(), &sync, &catalog, &streams, &bus);

        let out = cancel_order(&deps, "acc-1", "cloid-zombie-unk", "BTC")
            .await
            .expect("cancel_order should succeed and clean up zombie");
        assert_eq!(out.status, OrderStatus::Failed);
        assert_eq!(
            store.get("cloid-zombie-unk").expect("stored").status,
            OrderStatus::Failed
        );

        // Case 2: Transport error -> stays Submitted
        let (sync2, _fake2, bus2, catalog2, streams2) = filled_harness();
        let store2 = Arc::new(OrderStore::new());
        store2.insert(make_stale_submitted("cloid-zombie-net"));
        sync2.insert("acc-1".to_string(), Arc::new(QueryErrorAdapter { unknown_oid: false }));
        let deps2 = deps_for(store2.clone(), &sync2, &catalog2, &streams2, &bus2);

        let out2 = cancel_order(&deps2, "acc-1", "cloid-zombie-net", "BTC")
            .await
            .expect("cancel_order should return order on transport error");
        assert_eq!(out2.status, OrderStatus::Submitted);
        assert_eq!(
            store2.get("cloid-zombie-net").expect("stored").status,
            OrderStatus::Submitted
        );
    }

    #[tokio::test]
    async fn cancel_order_rejected_cleans_up_stale_submitted_on_unknown_oid() {
        use crate::core::error::{VenueError, VenueResult, UNKNOWN_OID};

        struct RejectedCancelUnknownOidAdapter;
        #[async_trait::async_trait]
        impl ExchangeAdapter for RejectedCancelUnknownOidAdapter {
            fn id(&self) -> &str { "hyperliquid" }
            fn name(&self) -> &str { "Hyperliquid" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                Err(VenueError::rejected("unused"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Err(VenueError::rejected("order not found"))
            }
            async fn query_order_by_cloid(&self, _account_id: &str, _cloid: &str) -> VenueResult<OrderInfo> {
                Err(VenueError::Rejected {
                    code: None,
                    msg: UNKNOWN_OID.to_string(),
                })
            }
        }

        let stale_ts = crate::core::util::now_ms() - 20_000;
        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let store = Arc::new(OrderStore::new());
        store.insert(OrderInfo {
            order_id: String::new(),
            client_order_id: "cloid-rej-zombie".to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            quantity: 0.01,
            price: Some(90_000.0),
            trigger_px: None,
            tpsl: None,
            status: OrderStatus::Submitted,
            filled_quantity: 0.0,
            remaining_quantity: 0.01,
            average_fill_price: None,
            error: None,
            origin: "manual".to_string(),
            created_at: stale_ts,
            updated_at: stale_ts,
            reduce_only: false,
            is_position_tpsl: false,
        });
        sync.insert("acc-1".to_string(), Arc::new(RejectedCancelUnknownOidAdapter));
        let deps = deps_for(store.clone(), &sync, &catalog, &streams, &bus);

        let out = cancel_order(&deps, "acc-1", "cloid-rej-zombie", "BTC")
            .await
            .expect("rejected cancel with UNKNOWN_OID should clean up stale zombie");
        assert_eq!(out.status, OrderStatus::Failed);
        assert_eq!(
            store.get("cloid-rej-zombie").expect("stored").status,
            OrderStatus::Failed
        );
    }

    #[tokio::test]
    async fn cancel_order_rejected_preserves_err_on_live_partially_filled() {
        use crate::core::error::{VenueError, VenueResult};

        struct RejectedCancelPartiallyFilledAdapter;
        #[async_trait::async_trait]
        impl ExchangeAdapter for RejectedCancelPartiallyFilledAdapter {
            fn id(&self) -> &str { "hyperliquid" }
            fn name(&self) -> &str { "Hyperliquid" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                Err(VenueError::rejected("unused"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Err(VenueError::rejected("cancel rejected temporarily"))
            }
            async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
                let now = crate::core::util::now_ms();
                Ok(OrderInfo {
                    order_id: "oid-live-pf".to_string(),
                    client_order_id: cloid.to_string(),
                    exchange_id: "hyperliquid".to_string(),
                    account_id: "acc-1".to_string(),
                    symbol: "BTC".to_string(),
                    side: "buy".to_string(),
                    order_type: "limit".to_string(),
                    quantity: 1.0,
                    price: Some(90_000.0),
                    trigger_px: None,
                    tpsl: None,
                    status: OrderStatus::PartiallyFilled,
                    filled_quantity: 0.4,
                    remaining_quantity: 0.6,
                    average_fill_price: Some(90_000.0),
                    error: None,
                    origin: "manual".to_string(),
                    created_at: now,
                    updated_at: now,
                    reduce_only: false,
                    is_position_tpsl: false,
                })
            }
        }

        let now = crate::core::util::now_ms();
        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let store = Arc::new(OrderStore::new());
        store.insert(OrderInfo {
            order_id: "oid-live-pf".to_string(),
            client_order_id: "cloid-live-pf".to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            quantity: 1.0,
            price: Some(90_000.0),
            trigger_px: None,
            tpsl: None,
            status: OrderStatus::PartiallyFilled,
            filled_quantity: 0.4,
            remaining_quantity: 0.6,
            average_fill_price: Some(90_000.0),
            error: None,
            origin: "manual".to_string(),
            created_at: now,
            updated_at: now,
            reduce_only: false,
            is_position_tpsl: false,
        });
        sync.insert("acc-1".to_string(), Arc::new(RejectedCancelPartiallyFilledAdapter));
        let deps = deps_for(store.clone(), &sync, &catalog, &streams, &bus);

        let res = cancel_order(&deps, "acc-1", "cloid-live-pf", "BTC").await;
        assert!(
            res.is_err(),
            "cancel_order Rejected on a live PartiallyFilled order must return Err, not Ok"
        );
        assert_eq!(
            store.get("cloid-live-pf").expect("stored").status,
            OrderStatus::PartiallyFilled
        );
    }

    #[tokio::test]
    async fn place_position_tpsl_pair_atomic_aligns_and_applies_immediate_fills() {
        use crate::core::error::VenueResult;
        use crate::core::market::Instrument;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct AtomicFillAdapter {
            captured: std::sync::Mutex<Option<(OrderRequest, OrderRequest)>>,
            wake_count: AtomicUsize,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for AtomicFillAdapter {
            fn id(&self) -> &str { "arcus" }
            fn name(&self) -> &str { "Arcus" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
            fn wake_sync(&self) {
                self.wake_count.fetch_add(1, Ordering::Relaxed);
            }
            async fn place_tpsl_pair(
                &self,
                sl: OrderRequest,
                tp: OrderRequest,
            ) -> VenueResult<(Order, Order)> {
                let sl_ord = Order {
                    order_id: "arcus-sl-1".to_string(),
                    client_order_id: sl.client_order_id.clone().unwrap_or_default(),
                    exchange_id: sl.exchange_id.clone(),
                    account_id: sl.account_id.clone(),
                    symbol: sl.symbol.clone(),
                    side: sl.side.clone(),
                    order_type: sl.order_type.clone(),
                    status: OrderStatus::Filled,
                    price: sl.price,
                    quantity: sl.quantity,
                    filled_quantity: sl.quantity,
                    average_fill_price: Some(85_500.0),
                    trigger_px: sl.trigger_px,
                    tpsl: sl.tpsl.clone(),
                    reduce_only: true,
                    is_position_tpsl: true,
                    ts: crate::core::util::now_ms(),
                };
                let tp_ord = Order {
                    order_id: "arcus-tp-1".to_string(),
                    client_order_id: tp.client_order_id.clone().unwrap_or_default(),
                    exchange_id: tp.exchange_id.clone(),
                    account_id: tp.account_id.clone(),
                    symbol: tp.symbol.clone(),
                    side: tp.side.clone(),
                    order_type: tp.order_type.clone(),
                    status: OrderStatus::Open,
                    price: tp.price,
                    quantity: tp.quantity,
                    filled_quantity: 0.0,
                    average_fill_price: None,
                    trigger_px: tp.trigger_px,
                    tpsl: tp.tpsl.clone(),
                    reduce_only: true,
                    is_position_tpsl: true,
                    ts: crate::core::util::now_ms(),
                };
                *self.captured.lock().unwrap_or_else(|e| e.into_inner()) = Some((sl, tp));
                Ok((sl_ord, tp_ord))
            }
        }

        let (sync, _fake, bus, _old_catalog, streams) = filled_harness();
        let (db, _dir) = crate::strategy::testkit::temp_db();
        db.replace_instruments(
            "arcus",
            &[Instrument {
                exchange_id: "arcus".to_string(),
                symbol: "BTC".to_string(),
                tick_size: Some(1.0),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".to_string(),
                market_id: None,
                status: "trading".to_string(),
                updated_at: crate::core::util::now_ms(),
                maintenance_margin_fraction: None,
            }],
        )
        .expect("seed arcus catalog");
        let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db));
        let adapter = Arc::new(AtomicFillAdapter {
            captured: std::sync::Mutex::new(None),
            wake_count: AtomicUsize::new(0),
        });
        sync.insert("acc-1".to_string(), adapter.clone());
        let store = Arc::new(OrderStore::new());
        let deps = ExecDeps {
            orders: store.clone(),
            sync,
            streams,
            catalog,
            bus,
        };

        let sl_intent = PlaceIntent {
            side: "sell".to_string(),
            order_type: "market".to_string(),
            quantity: 0.129,
            reduce_only: true,
            trigger_px: Some(90_000.4),
            tpsl: Some("sl".to_string()),
            is_market: Some(true),
            trigger_is_market: Some(true),
            origin: "protect:test".to_string(),
            trigger_slippage_bps: Some(500),
            ..mk_intent()
        };
        let tp_intent = PlaceIntent {
            side: "sell".to_string(),
            quantity: 0.129,
            price: 100_000.3,
            reduce_only: true,
            trigger_px: Some(100_000.3),
            tpsl: Some("tp".to_string()),
            is_market: Some(false),
            trigger_is_market: Some(false),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };

        let (sl_out, tp_out) = place_position_tpsl_pair(&deps, sl_intent, tp_intent)
            .await
            .expect("atomic TPSL pair should succeed");
        let (sl_req, tp_req) = adapter
            .captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .expect("adapter should capture requests");

        // Quantity aligned down to 0.01 step.
        assert!((sl_req.quantity - 0.12).abs() < 1e-12);
        assert!((tp_req.quantity - 0.12).abs() < 1e-12);
        // Market SL buffered by 500 bps (90_000 * 0.95 = 85_500) and tick-aligned.
        assert!((sl_req.price.unwrap_or(0.0) - 85_500.0).abs() < 1e-9);
        assert!((sl_req.trigger_px.unwrap_or(0.0) - 90_001.0).abs() < 1e-9);
        // Limit TP preserves is_market=false (no slippage buffer) and aligns to tick.
        assert_eq!(tp_req.is_market, Some(false));
        assert!((tp_req.price.unwrap_or(0.0) - 100_001.0).abs() < 1e-9);
        // Immediate fill recorded and wake_sync triggered.
        assert_eq!(sl_out.status, OrderStatus::Filled);
        assert!((sl_out.filled_quantity - 0.12).abs() < 1e-12);
        assert_eq!(sl_out.remaining_quantity, 0.0);
        assert_eq!(tp_out.status, OrderStatus::Open);
        assert!(adapter.wake_count.load(Ordering::Relaxed) >= 1);
    }

    #[tokio::test]
    async fn place_order_other_arm_rejects_non_finite_filled_quantity() {
        use crate::core::error::VenueResult;

        struct NonFiniteCanceledAdapter {
            filled_qty: f64,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for NonFiniteCanceledAdapter {
            fn id(&self) -> &str {
                "hyperliquid"
            }
            fn name(&self) -> &str {
                "Hyperliquid"
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
                Ok(Order {
                    order_id: "oid-nonfinite-1".to_string(),
                    client_order_id: req.client_order_id.unwrap_or_default(),
                    exchange_id: "hyperliquid".to_string(),
                    account_id: req.account_id,
                    symbol: req.symbol,
                    side: req.side,
                    order_type: req.order_type,
                    quantity: req.quantity,
                    price: req.price,
                    status: OrderStatus::Canceled,
                    ts: crate::core::util::now_ms(),
                    trigger_px: None,
                    tpsl: None,
                    filled_quantity: self.filled_qty,
                    average_fill_price: Some(90_000.0),
                    reduce_only: req.reduce_only,
                    is_position_tpsl: false,
                })
            }
            async fn cancel_order(
                &self,
                _account_id: &str,
                _order_id: &str,
                _symbol: &str,
            ) -> VenueResult<()> {
                Ok(())
            }
        }

        for bad_filled in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let (sync, _fake, bus, catalog, streams) = filled_harness();
            let store = Arc::new(OrderStore::new());
            sync.insert(
                "acc-1".to_string(),
                Arc::new(NonFiniteCanceledAdapter {
                    filled_qty: bad_filled,
                }),
            );
            let deps = deps_for(store, &sync, &catalog, &streams, &bus);

            let info = place_into(&deps, "ioc", 0.01, 90_000.0)
                .await
                .expect("place_order should succeed for Canceled order");
            assert_eq!(info.status, OrderStatus::Canceled);
            assert_eq!(
                info.filled_quantity, 0.0,
                "expected 0.0 filled_quantity for {bad_filled}"
            );
        }
    }

    #[tokio::test]
    async fn place_order_partially_filled_zero_or_non_finite_does_not_fabricate_full_fill() {
        use crate::core::error::VenueResult;

        struct PartialAdapter {
            filled_qty: f64,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for PartialAdapter {
            fn id(&self) -> &str {
                "hyperliquid"
            }
            fn name(&self) -> &str {
                "Hyperliquid"
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
                Ok(Order {
                    order_id: "oid-partial-1".to_string(),
                    client_order_id: req.client_order_id.unwrap_or_default(),
                    exchange_id: "hyperliquid".to_string(),
                    account_id: req.account_id,
                    symbol: req.symbol,
                    side: req.side,
                    order_type: req.order_type,
                    quantity: req.quantity,
                    price: req.price,
                    status: OrderStatus::PartiallyFilled,
                    ts: crate::core::util::now_ms(),
                    trigger_px: None,
                    tpsl: None,
                    filled_quantity: self.filled_qty,
                    average_fill_price: Some(90_000.0),
                    reduce_only: req.reduce_only,
                    is_position_tpsl: false,
                })
            }
            async fn cancel_order(
                &self,
                _account_id: &str,
                _order_id: &str,
                _symbol: &str,
            ) -> VenueResult<()> {
                Ok(())
            }
        }

        for bad_filled in [0.0, f64::NAN, f64::INFINITY] {
            let (sync, _fake, bus, catalog, streams) = filled_harness();
            let store = Arc::new(OrderStore::new());
            sync.insert(
                "acc-1".to_string(),
                Arc::new(PartialAdapter {
                    filled_qty: bad_filled,
                }),
            );
            let deps = deps_for(store, &sync, &catalog, &streams, &bus);

            let info = place_into(&deps, "ioc", 0.01, 90_000.0)
                .await
                .expect("place_order should succeed for PartiallyFilled order");
            assert_eq!(info.status, OrderStatus::PartiallyFilled);
            assert_eq!(
                info.filled_quantity, 0.0,
                "PartiallyFilled must not fabricate full fill for {bad_filled}"
            );
            assert!(
                (info.remaining_quantity - 0.01).abs() < 1e-12,
                "expected full remaining_quantity for {bad_filled}, got {}",
                info.remaining_quantity
            );
        }
    }

    #[tokio::test]
    async fn place_order_filled_non_finite_falls_back_to_finite_quantity() {
        use crate::core::error::VenueResult;

        struct FilledAdapter {
            filled_qty: f64,
            order_qty: f64,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for FilledAdapter {
            fn id(&self) -> &str {
                "hyperliquid"
            }
            fn name(&self) -> &str {
                "Hyperliquid"
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
                Ok(Order {
                    order_id: "oid-filled-nf-1".to_string(),
                    client_order_id: req.client_order_id.unwrap_or_default(),
                    exchange_id: "hyperliquid".to_string(),
                    account_id: req.account_id,
                    symbol: req.symbol,
                    side: req.side,
                    order_type: req.order_type,
                    quantity: self.order_qty,
                    price: req.price,
                    status: OrderStatus::Filled,
                    ts: crate::core::util::now_ms(),
                    trigger_px: None,
                    tpsl: None,
                    filled_quantity: self.filled_qty,
                    average_fill_price: Some(90_000.0),
                    reduce_only: req.reduce_only,
                    is_position_tpsl: false,
                })
            }
            async fn cancel_order(
                &self,
                _account_id: &str,
                _order_id: &str,
                _symbol: &str,
            ) -> VenueResult<()> {
                Ok(())
            }
        }

        for (bad_filled, order_qty, expected) in [
            (f64::INFINITY, 0.006, 0.006),
            (f64::NAN, 0.006, 0.006),
            (f64::INFINITY, f64::NAN, 0.01),
            (f64::NAN, f64::INFINITY, 0.01),
        ] {
            let (sync, _fake, bus, catalog, streams) = filled_harness();
            let store = Arc::new(OrderStore::new());
            sync.insert(
                "acc-1".to_string(),
                Arc::new(FilledAdapter {
                    filled_qty: bad_filled,
                    order_qty,
                }),
            );
            let deps = deps_for(store, &sync, &catalog, &streams, &bus);

            let info = place_into(&deps, "ioc", 0.01, 90_000.0)
                .await
                .expect("place_order should succeed for Filled order");
            assert_eq!(info.status, OrderStatus::Filled);
            assert!(
                info.filled_quantity.is_finite() && (info.filled_quantity - expected).abs() < 1e-12,
                "expected {expected} for filled={bad_filled}, qty={order_qty}, got {}",
                info.filled_quantity
            );
            assert_eq!(info.remaining_quantity, 0.0);
        }
    }

    #[tokio::test]
    async fn place_position_tpsl_pair_non_atomic_cancels_sl_on_tp_err() {
        use crate::core::error::VenueResult;

        struct PartialFailNonAtomicAdapter {
            place_calls: std::sync::atomic::AtomicUsize,
            canceled: std::sync::Mutex<Vec<String>>,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for PartialFailNonAtomicAdapter {
            fn id(&self) -> &str {
                "hyperliquid"
            }
            fn name(&self) -> &str {
                "Hyperliquid"
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
                let n = self
                    .place_calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if n == 0 {
                    Ok(Order {
                        order_id: "sl-oid-1".to_string(),
                        client_order_id: req.client_order_id.unwrap_or_default(),
                        exchange_id: req.exchange_id,
                        account_id: req.account_id,
                        symbol: req.symbol,
                        side: req.side,
                        order_type: req.order_type,
                        status: OrderStatus::Open,
                        price: req.price,
                        quantity: req.quantity,
                        filled_quantity: 0.0,
                        average_fill_price: None,
                        trigger_px: req.trigger_px,
                        tpsl: req.tpsl,
                        reduce_only: true,
                        is_position_tpsl: true,
                        ts: crate::core::util::now_ms(),
                    })
                } else {
                    Err(VenueError::rejected("tp leg rejected"))
                }
            }
            async fn cancel_order(
                &self,
                _account_id: &str,
                order_id: &str,
                _symbol: &str,
            ) -> VenueResult<()> {
                self.canceled
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(order_id.to_string());
                Ok(())
            }
        }

        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let adapter = Arc::new(PartialFailNonAtomicAdapter {
            place_calls: std::sync::atomic::AtomicUsize::new(0),
            canceled: std::sync::Mutex::new(Vec::new()),
        });
        sync.insert("acc-1".to_string(), adapter.clone());
        let deps = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync,
            streams,
            catalog,
            bus,
        };
        let sl_intent = PlaceIntent {
            client_order_id: Some("cloid-sl-na".to_string()),
            side: "sell".to_string(),
            quantity: 1.0,
            price: 89.0,
            reduce_only: true,
            trigger_px: Some(90.0),
            tpsl: Some("sl".to_string()),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };
        let tp_intent = PlaceIntent {
            client_order_id: Some("cloid-tp-na".to_string()),
            side: "sell".to_string(),
            quantity: 1.0,
            price: 120.0,
            reduce_only: true,
            trigger_px: Some(120.0),
            tpsl: Some("tp".to_string()),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };

        let res = place_position_tpsl_pair(&deps, sl_intent, tp_intent).await;
        assert!(res.is_err());
        let canceled = adapter
            .canceled
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(canceled, vec!["cloid-sl-na".to_string()]);
    }

    #[tokio::test]
    async fn place_position_tpsl_pair_non_atomic_rejects_crossed_triggers_after_tick_alignment() {
        use crate::core::error::VenueResult;

        struct RejectIfCalledAdapter {
            calls: std::sync::atomic::AtomicUsize,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for RejectIfCalledAdapter {
            fn id(&self) -> &str {
                "hyperliquid"
            }
            fn name(&self) -> &str {
                "Hyperliquid"
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                self.calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Err(VenueError::rejected("must not be called"))
            }
            async fn cancel_order(
                &self,
                _account_id: &str,
                _order_id: &str,
                _symbol: &str,
            ) -> VenueResult<()> {
                Ok(())
            }
        }

        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let adapter = Arc::new(RejectIfCalledAdapter {
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        sync.insert("acc-1".to_string(), adapter.clone());
        // filled_harness seeds hyperliquid BTC with tick_size = 1.0 and live acc-1.
        if let Some(live) = sync.live_map().write().unwrap().get_mut("acc-1") {
            live.positions.push(crate::core::types::LivePosition {
                symbol: "BTC".to_string(),
                side: "long".to_string(),
                qty: 1.0,
                entry_price: 100.0,
                mark_price: 100.0,
                unrealized_pnl: 0.0,
                leverage: Some(5.0),
                liquidation_price: Some(80.0),
                margin_used: Some(20.0),
                is_isolated: Some(false),
                cum_funding_usd: None,
            });
        }
        let deps = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync,
            streams,
            catalog,
            bus,
        };

        // Raw triggers 99.6 < 100.0 < 100.4 pass pre-alignment, but tick=1.0 rounds both to 100.0.
        let sl_intent = PlaceIntent {
            client_order_id: Some("cloid-sl-cross".to_string()),
            side: "sell".to_string(),
            quantity: 1.0,
            price: 99.6,
            reduce_only: true,
            trigger_px: Some(99.6),
            tpsl: Some("sl".to_string()),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };
        let tp_intent = PlaceIntent {
            client_order_id: Some("cloid-tp-cross".to_string()),
            side: "sell".to_string(),
            quantity: 1.0,
            price: 100.4,
            reduce_only: true,
            trigger_px: Some(100.4),
            tpsl: Some("tp".to_string()),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };

        let res = place_position_tpsl_pair(&deps, sl_intent, tp_intent).await;
        assert!(res.is_err(), "aligned equal triggers must be rejected before submit");
        assert_eq!(adapter.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn place_position_tpsl_pair_non_atomic_cancels_sl_when_tp_returns_canceled_status() {
        use crate::core::error::VenueResult;

        struct TpCanceledNonAtomicAdapter {
            place_calls: std::sync::atomic::AtomicUsize,
            canceled: std::sync::Mutex<Vec<String>>,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for TpCanceledNonAtomicAdapter {
            fn id(&self) -> &str {
                "hyperliquid"
            }
            fn name(&self) -> &str {
                "Hyperliquid"
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
                let n = self
                    .place_calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(Order {
                    order_id: if n == 0 {
                        "sl-oid-c".to_string()
                    } else {
                        "tp-oid-c".to_string()
                    },
                    client_order_id: req.client_order_id.unwrap_or_default(),
                    exchange_id: req.exchange_id,
                    account_id: req.account_id,
                    symbol: req.symbol,
                    side: req.side,
                    order_type: req.order_type,
                    status: if n == 0 {
                        OrderStatus::Open
                    } else {
                        OrderStatus::Canceled
                    },
                    price: req.price,
                    quantity: req.quantity,
                    filled_quantity: 0.0,
                    average_fill_price: None,
                    trigger_px: req.trigger_px,
                    tpsl: req.tpsl,
                    reduce_only: true,
                    is_position_tpsl: true,
                    ts: crate::core::util::now_ms(),
                })
            }
            async fn cancel_order(
                &self,
                _account_id: &str,
                order_id: &str,
                _symbol: &str,
            ) -> VenueResult<()> {
                self.canceled
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(order_id.to_string());
                Ok(())
            }
        }

        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let adapter = Arc::new(TpCanceledNonAtomicAdapter {
            place_calls: std::sync::atomic::AtomicUsize::new(0),
            canceled: std::sync::Mutex::new(Vec::new()),
        });
        sync.insert("acc-1".to_string(), adapter.clone());
        let deps = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync,
            streams,
            catalog,
            bus,
        };
        let sl_intent = PlaceIntent {
            client_order_id: Some("cloid-sl-ok".to_string()),
            side: "sell".to_string(),
            quantity: 1.0,
            price: 89.0,
            reduce_only: true,
            trigger_px: Some(90.0),
            tpsl: Some("sl".to_string()),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };
        let tp_intent = PlaceIntent {
            client_order_id: Some("cloid-tp-can".to_string()),
            side: "sell".to_string(),
            quantity: 1.0,
            price: 120.0,
            reduce_only: true,
            trigger_px: Some(120.0),
            tpsl: Some("tp".to_string()),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };

        let res = place_position_tpsl_pair(&deps, sl_intent, tp_intent).await;
        assert!(res.is_err(), "Canceled TP leg must fail the pair");
        let canceled = adapter
            .canceled
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(canceled, vec!["cloid-sl-ok".to_string()]);
    }

    #[tokio::test]
    async fn place_position_tpsl_pair_non_atomic_cancels_tp_when_sl_dies_during_tp_submit() {
        use crate::core::error::VenueResult;

        struct SlDiesDuringTpAdapter {
            place_calls: std::sync::atomic::AtomicUsize,
            canceled: std::sync::Mutex<Vec<String>>,
            orders: Arc<OrderStore>,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for SlDiesDuringTpAdapter {
            fn id(&self) -> &str {
                "hyperliquid"
            }
            fn name(&self) -> &str {
                "Hyperliquid"
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
                let n = self
                    .place_calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if n == 1 {
                    // Simulate WS canceling SL while TP is being placed.
                    if let Some(mut sl_ord) = self.orders.get("cloid-sl-dies") {
                        let _ = sl_ord.transition(OrderStatus::Canceled, crate::core::util::now_ms());
                        self.orders.insert(sl_ord);
                    }
                }
                Ok(Order {
                    order_id: if n == 0 {
                        "sl-oid-d".to_string()
                    } else {
                        "tp-oid-d".to_string()
                    },
                    client_order_id: req.client_order_id.unwrap_or_default(),
                    exchange_id: req.exchange_id,
                    account_id: req.account_id,
                    symbol: req.symbol,
                    side: req.side,
                    order_type: req.order_type,
                    status: OrderStatus::Open,
                    price: req.price,
                    quantity: req.quantity,
                    filled_quantity: 0.0,
                    average_fill_price: None,
                    trigger_px: req.trigger_px,
                    tpsl: req.tpsl,
                    reduce_only: true,
                    is_position_tpsl: true,
                    ts: crate::core::util::now_ms(),
                })
            }
            async fn cancel_order(
                &self,
                _account_id: &str,
                order_id: &str,
                _symbol: &str,
            ) -> VenueResult<()> {
                self.canceled
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(order_id.to_string());
                Ok(())
            }
        }

        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let orders = Arc::new(OrderStore::new());
        let adapter = Arc::new(SlDiesDuringTpAdapter {
            place_calls: std::sync::atomic::AtomicUsize::new(0),
            canceled: std::sync::Mutex::new(Vec::new()),
            orders: orders.clone(),
        });
        sync.insert("acc-1".to_string(), adapter.clone());
        let deps = ExecDeps {
            orders,
            sync,
            streams,
            catalog,
            bus,
        };
        let sl_intent = PlaceIntent {
            client_order_id: Some("cloid-sl-dies".to_string()),
            side: "sell".to_string(),
            quantity: 1.0,
            price: 89.0,
            reduce_only: true,
            trigger_px: Some(90.0),
            tpsl: Some("sl".to_string()),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };
        let tp_intent = PlaceIntent {
            client_order_id: Some("cloid-tp-live".to_string()),
            side: "sell".to_string(),
            quantity: 1.0,
            price: 120.0,
            reduce_only: true,
            trigger_px: Some(120.0),
            tpsl: Some("tp".to_string()),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };

        let res = place_position_tpsl_pair(&deps, sl_intent, tp_intent).await;
        assert!(res.is_err(), "pair must fail when SL dies while TP is placed");
        let canceled = adapter
            .canceled
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(canceled, vec!["cloid-tp-live".to_string()]);
    }

    #[tokio::test]
    async fn place_position_tpsl_pair_atomic_rejects_expired_confirmation() {
        use crate::core::error::VenueResult;
        use crate::core::market::Instrument;

        struct AtomicConfirmAdapter {
            sl_status: OrderStatus,
            tp_status: OrderStatus,
            canceled: std::sync::Mutex<Vec<String>>,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for AtomicConfirmAdapter {
            fn id(&self) -> &str {
                "arcus"
            }
            fn name(&self) -> &str {
                "Arcus"
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(
                &self,
                _account_id: &str,
                order_id: &str,
                _symbol: &str,
            ) -> VenueResult<()> {
                self.canceled
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(order_id.to_string());
                Ok(())
            }
            async fn place_tpsl_pair(
                &self,
                _sl: OrderRequest,
                _tp: OrderRequest,
            ) -> VenueResult<(Order, Order)> {
                Err(VenueError::UnknownOutcome("timeout".to_string()))
            }
            async fn query_order_by_cloid(
                &self,
                account_id: &str,
                cloid: &str,
            ) -> VenueResult<OrderInfo> {
                let status = if cloid == "cloid-sl-exp" {
                    self.sl_status
                } else {
                    self.tp_status
                };
                let now = crate::core::util::now_ms();
                Ok(OrderInfo {
                    order_id: format!("oid-{cloid}"),
                    client_order_id: cloid.to_string(),
                    exchange_id: "arcus".to_string(),
                    account_id: account_id.to_string(),
                    symbol: "BTC".to_string(),
                    side: "sell".to_string(),
                    order_type: "limit".to_string(),
                    status,
                    price: Some(90.0),
                    quantity: 1.0,
                    filled_quantity: 0.0,
                    remaining_quantity: 1.0,
                    average_fill_price: None,
                    trigger_px: Some(90.0),
                    tpsl: Some("sl".to_string()),
                    reduce_only: true,
                    is_position_tpsl: true,
                    error: None,
                    origin: "protect:test".to_string(),
                    created_at: now,
                    updated_at: now,
                })
            }
        }

        let (sync, _fake, bus, _old_catalog, streams) = filled_harness();
        let (db, _dir) = crate::strategy::testkit::temp_db();
        db.replace_instruments(
            "arcus",
            &[Instrument {
                exchange_id: "arcus".to_string(),
                symbol: "BTC".to_string(),
                tick_size: Some(1.0),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".to_string(),
                market_id: None,
                status: "trading".to_string(),
                updated_at: crate::core::util::now_ms(),
                maintenance_margin_fraction: None,
            }],
        )
        .expect("seed arcus catalog");
        let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db));
        let adapter = Arc::new(AtomicConfirmAdapter {
            sl_status: OrderStatus::Expired,
            tp_status: OrderStatus::Expired,
            canceled: std::sync::Mutex::new(Vec::new()),
        });
        sync.insert("acc-1".to_string(), adapter.clone());
        let deps = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync,
            streams,
            catalog,
            bus,
        };
        let sl_intent = PlaceIntent {
            client_order_id: Some("cloid-sl-exp".to_string()),
            side: "sell".to_string(),
            quantity: 1.0,
            price: 89.0,
            reduce_only: true,
            trigger_px: Some(90.0),
            tpsl: Some("sl".to_string()),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };
        let tp_intent = PlaceIntent {
            client_order_id: Some("cloid-tp-exp".to_string()),
            side: "sell".to_string(),
            quantity: 1.0,
            price: 120.0,
            reduce_only: true,
            trigger_px: Some(120.0),
            tpsl: Some("tp".to_string()),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };

        let res = place_position_tpsl_pair(&deps, sl_intent, tp_intent).await;
        assert!(res.is_err());
        let canceled = adapter
            .canceled
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert!(canceled.is_empty());
    }

    #[tokio::test]
    async fn place_position_tpsl_pair_atomic_cancels_live_sibling_on_partial_confirm() {
        use crate::core::error::VenueResult;
        use crate::core::market::Instrument;

        struct HalfLiveAtomicAdapter {
            canceled: std::sync::Mutex<Vec<String>>,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for HalfLiveAtomicAdapter {
            fn id(&self) -> &str {
                "arcus"
            }
            fn name(&self) -> &str {
                "Arcus"
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(
                &self,
                _account_id: &str,
                order_id: &str,
                _symbol: &str,
            ) -> VenueResult<()> {
                self.canceled
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(order_id.to_string());
                Ok(())
            }
            async fn place_tpsl_pair(
                &self,
                _sl: OrderRequest,
                _tp: OrderRequest,
            ) -> VenueResult<(Order, Order)> {
                Err(VenueError::Transport("conn reset".to_string()))
            }
            async fn query_order_by_cloid(
                &self,
                account_id: &str,
                cloid: &str,
            ) -> VenueResult<OrderInfo> {
                let status = if cloid == "cloid-sl-live" {
                    OrderStatus::Open
                } else {
                    OrderStatus::Expired
                };
                let now = crate::core::util::now_ms();
                Ok(OrderInfo {
                    order_id: format!("oid-{cloid}"),
                    client_order_id: cloid.to_string(),
                    exchange_id: "arcus".to_string(),
                    account_id: account_id.to_string(),
                    symbol: "BTC".to_string(),
                    side: "sell".to_string(),
                    order_type: "limit".to_string(),
                    status,
                    price: Some(90.0),
                    quantity: 1.0,
                    filled_quantity: 0.0,
                    remaining_quantity: 1.0,
                    average_fill_price: None,
                    trigger_px: Some(90.0),
                    tpsl: Some(if cloid == "cloid-sl-live" { "sl" } else { "tp" }.to_string()),
                    reduce_only: true,
                    is_position_tpsl: true,
                    error: None,
                    origin: "protect:test".to_string(),
                    created_at: now,
                    updated_at: now,
                })
            }
        }

        let (sync, _fake, bus, _old_catalog, streams) = filled_harness();
        let (db, _dir) = crate::strategy::testkit::temp_db();
        db.replace_instruments(
            "arcus",
            &[Instrument {
                exchange_id: "arcus".to_string(),
                symbol: "BTC".to_string(),
                tick_size: Some(1.0),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".to_string(),
                market_id: None,
                status: "trading".to_string(),
                updated_at: crate::core::util::now_ms(),
                maintenance_margin_fraction: None,
            }],
        )
        .expect("seed arcus catalog");
        let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db));
        let adapter = Arc::new(HalfLiveAtomicAdapter {
            canceled: std::sync::Mutex::new(Vec::new()),
        });
        sync.insert("acc-1".to_string(), adapter.clone());
        let deps = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync,
            streams,
            catalog,
            bus,
        };
        let sl_intent = PlaceIntent {
            client_order_id: Some("cloid-sl-live".to_string()),
            side: "sell".to_string(),
            quantity: 1.0,
            price: 89.0,
            reduce_only: true,
            trigger_px: Some(90.0),
            tpsl: Some("sl".to_string()),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };
        let tp_intent = PlaceIntent {
            client_order_id: Some("cloid-tp-exp2".to_string()),
            side: "sell".to_string(),
            quantity: 1.0,
            price: 120.0,
            reduce_only: true,
            trigger_px: Some(120.0),
            tpsl: Some("tp".to_string()),
            origin: "protect:test".to_string(),
            ..mk_intent()
        };

        let res = place_position_tpsl_pair(&deps, sl_intent, tp_intent).await;
        assert!(res.is_err());
        let canceled = adapter
            .canceled
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(canceled, vec!["cloid-sl-live".to_string()]);
    }
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::{aggressive_flatten_price, order_is_settled, validate_pre_trade_notional, MAX_SINGLE_ORDER_NOTIONAL_USD};
    use crate::core::types::{OrderBook, OrderStatus, PriceLevel};

    proptest! {
        #[test]
        fn prop_order_settle_predicate_distinguishes_resting_and_ioc(
            status in prop_oneof![
                Just(OrderStatus::Pending),
                Just(OrderStatus::Submitted),
                Just(OrderStatus::Open),
                Just(OrderStatus::PartiallyFilled),
                Just(OrderStatus::Filled),
                Just(OrderStatus::Canceled),
                Just(OrderStatus::Rejected),
                Just(OrderStatus::Expired),
                Just(OrderStatus::Failed),
                Just(OrderStatus::Unresolved),
            ],
            is_resting in any::<bool>(),
        ) {
            let settled = order_is_settled(&status, is_resting);
            if status.is_terminal() {
                prop_assert!(settled);
            } else if status == OrderStatus::Open {
                prop_assert_eq!(settled, is_resting);
            } else {
                prop_assert!(!settled);
            }
        }

        #[test]
        fn prop_aggressive_flatten_price_crosses_book_monotonically(
            bid in 10.0f64..100_000.0,
            spread in 0.01f64..50.0,
            slip1 in 0.0f64..75.0,
            slip2 in 75.0f64..150.0,
        ) {
            let ask = bid + spread;
            let book = OrderBook {
                adapter_id: "test".to_string(),
                symbol: "BTC".to_string(),
                bids: vec![PriceLevel(bid, 10.0)],
                asks: vec![PriceLevel(ask, 10.0)],
                ts: 1000,
            };
            let buy1 = aggressive_flatten_price(Some(&book), "buy", ask, slip1);
            let buy2 = aggressive_flatten_price(Some(&book), "buy", ask, slip2);
            prop_assert!(buy1 >= ask && buy2 >= buy1);

            let sell1 = aggressive_flatten_price(Some(&book), "sell", bid, slip1);
            let sell2 = aggressive_flatten_price(Some(&book), "sell", bid, slip2);
            prop_assert!(sell1 <= bid && sell2 <= sell1);
        }

        #[test]
        fn prop_pre_trade_notional_guardrail_enforces_ceiling_and_exempts_reduce_only(
            price in 1.0f64..1_000_000.0,
            excess_factor in 1.0001f64..1_000.0,
            valid_notional in 1.0f64..=MAX_SINGLE_ORDER_NOTIONAL_USD,
        ) {
            let excessive_qty = (MAX_SINGLE_ORDER_NOTIONAL_USD / price) * excess_factor;
            if excessive_qty.is_finite() && (excessive_qty * price) > MAX_SINGLE_ORDER_NOTIONAL_USD {
                prop_assert!(
                    validate_pre_trade_notional(excessive_qty, Some(price), false).is_err(),
                    "non-reduce-only order above $10M must be rejected"
                );
                prop_assert!(
                    validate_pre_trade_notional(excessive_qty, Some(price), true).is_ok(),
                    "reduce-only order must never be blocked by ceiling"
                );
            }

            let ok_qty = valid_notional / price;
            if ok_qty.is_finite() && ok_qty > 0.0 && (ok_qty * price) <= MAX_SINGLE_ORDER_NOTIONAL_USD {
                prop_assert!(
                    validate_pre_trade_notional(ok_qty, Some(price), false).is_ok(),
                    "valid notional within ceiling must pass"
                );
            }
        }

        #[test]
        fn prop_pre_trade_notional_rejects_non_finite_and_non_positive_for_open_orders(
            bad in prop_oneof![
                Just(f64::NAN),
                Just(f64::INFINITY),
                Just(f64::NEG_INFINITY),
                Just(0.0),
                Just(-0.0),
                -1e9f64..-1e-6f64,
            ],
            ok in 1.0f64..10_000.0,
        ) {
            prop_assert!(validate_pre_trade_notional(bad, Some(ok), false).is_err());
            prop_assert!(validate_pre_trade_notional(ok, Some(bad), false).is_err());
            prop_assert!(validate_pre_trade_notional(bad, Some(ok), true).is_ok());
            prop_assert!(validate_pre_trade_notional(ok, Some(bad), true).is_ok());
            prop_assert!(validate_pre_trade_notional(bad, None, false).is_ok());
        }
    }

    #[test]
    fn slip_bps_clamp_keeps_atomic_trigger_price_positive() {
        use crate::core::precision::to_decimal;
        use rust_decimal::Decimal;
        let price_dec = to_decimal(100.0);
        for raw_slip in [-500_i64, 0, 500, 9_999, 15_000] {
            let clamped = raw_slip.clamp(0, 9_999);
            let sell_bps = 10_000 - clamped;
            let buy_bps = 10_000 + clamped;
            assert!((1..=10_000).contains(&sell_bps));
            assert!((10_000..=19_999).contains(&buy_bps));
            let sell_px = price_dec * Decimal::new(sell_bps, 4);
            let buy_px = price_dec * Decimal::new(buy_bps, 4);
            assert!(sell_px > Decimal::ZERO);
            assert!(buy_px > Decimal::ZERO);
        }
    }

    #[test]
    fn align_price_below_tick_rounds_to_zero_and_is_caught() {
        use crate::core::precision::to_decimal;
        use rust_decimal::Decimal;
        let tick = to_decimal(0.1);
        let aligned =
            crate::execution::align_price_for_order_type(to_decimal(0.05), tick, true, "limit");
        assert_eq!(aligned, Decimal::ZERO);
        assert!(aligned <= Decimal::ZERO);
    }

    #[test]
    fn validate_pre_trade_margin_cap_enforces_nan_fail_closed_and_reduce_only_bypass() {
        let mk_live = |eq: f64, avail: Option<f64>| crate::core::types::AccountLive {
            account_id: "acc-cap".into(),
            adapter_id: "hyperliquid".into(),
            wallet_key: None,
            status: "connected".into(),
            latency_ms: None,
            equity_usd: eq,
            available_usd: avail,
            pnl_usd: None,
            currency: "USD".into(),
            positions: vec![],
            error: None,
            source: "ws".into(),
            degraded: false,
            ts: 0,
        };
        // reduce_only always passes even on NaN/negative/zero equity.
        assert!(crate::execution::validate_pre_trade_margin_cap(Some(&mk_live(f64::NAN, Some(0.0))), 100.0, 100.0, Some(1), true).is_ok());
        assert!(crate::execution::validate_pre_trade_margin_cap(Some(&mk_live(-5.0, Some(-1.0))), 100.0, 100.0, Some(1), true).is_ok());
        // Non-reduce-only fails closed on NaN, Inf, zero, or negative budget.
        assert!(crate::execution::validate_pre_trade_margin_cap(Some(&mk_live(f64::NAN, None)), 1.0, 10.0, Some(5), false).is_err());
        assert!(crate::execution::validate_pre_trade_margin_cap(Some(&mk_live(100.0, Some(f64::NAN))), 1.0, 10.0, Some(5), false).is_err());
        assert!(crate::execution::validate_pre_trade_margin_cap(Some(&mk_live(100.0, Some(0.0))), 1.0, 10.0, Some(5), false).is_err());
        assert!(crate::execution::validate_pre_trade_margin_cap(Some(&mk_live(100.0, Some(f64::INFINITY))), 1.0, 10.0, Some(5), false).is_err());
        // Enforce budget * lev cap.
        let live = mk_live(100.0, Some(50.0));
        assert!(crate::execution::validate_pre_trade_margin_cap(Some(&live), 1.0, 100.0, Some(2), false).is_ok());
        assert!(crate::execution::validate_pre_trade_margin_cap(Some(&live), 1.0, 100.1, Some(2), false).is_err());
    }

    #[test]
    fn preflight_validate_open_leg_checks_live_margin_and_allows_reduce_only() {
        let store = std::sync::Arc::new(crate::store::orders::OrderStore::new());
        let bus = crate::bus::EventBus::new(16);
        let catalog = std::sync::Arc::new(crate::market::catalog::MarketCatalog::new(bus.clone()));
        let sync = std::sync::Arc::new(crate::market::sync::SyncManager::new());
        sync.live_map().write().unwrap().insert(
            "acc-preflight".to_string(),
            crate::core::types::AccountLive {
                account_id: "acc-preflight".into(),
                adapter_id: "hyperliquid".into(),
                wallet_key: None,
                status: "connected".into(),
                latency_ms: None,
                equity_usd: 10.0,
                available_usd: Some(10.0),
                pnl_usd: None,
                currency: "USD".into(),
                positions: vec![],
                error: None,
                source: "ws".into(),
                degraded: false,
                ts: 0,
            },
        );
        let deps = crate::execution::ExecDeps {
            orders: store,
            sync,
            streams: std::sync::Arc::new(crate::data_engine::realtime::RealtimeEngine::new(
                bus.clone(),
                catalog.clone(),
                None,
            )),
            catalog,
            bus,
        };
        // With $10 available margin and unset leverage, conservative 5x fallback allows $40 (0.0005 * 80k)
        // and rejects $400 (0.005 * 80k) instead of assuming 50x.
        assert!(crate::execution::preflight_validate_open_leg(
            &deps,
            "acc-preflight",
            "BTC",
            0.0005,
            80_000.0,
            false,
        )
        .is_ok());
        assert!(crate::execution::preflight_validate_open_leg(
            &deps,
            "acc-preflight",
            "BTC",
            0.005,
            80_000.0,
            false,
        )
        .is_err());
        assert!(crate::execution::preflight_validate_open_leg(
            &deps,
            "acc-preflight",
            "BTC",
            1.0,
            80_000.0,
            true,
        )
        .is_ok());

        // Shared wallet_key (e.g., Hyperliquid + Entropy unified margin pool):
        // Each leg is $400 notional ($8 margin at 50x <= $10 individually),
        // but combined required margin is $16 > $10 -> must reject before Leg 1 fires.
        {
            let live_map = deps.sync.live_map();
            let mut m = live_map.write().unwrap();
            m.insert(
                "acc-hl-main".to_string(),
                crate::core::types::AccountLive {
                    account_id: "acc-hl-main".into(),
                    adapter_id: "hyperliquid".into(),
                    wallet_key: Some("0xAbCdEf".into()),
                    status: "connected".into(),
                    latency_ms: None,
                    equity_usd: 10.0,
                    available_usd: Some(10.0),
                    pnl_usd: None,
                    currency: "USD".into(),
                    positions: vec![],
                    error: None,
                    source: "ws".into(),
                    degraded: false,
                    ts: 0,
                },
            );
            m.insert(
                "acc-hl-entropy".to_string(),
                crate::core::types::AccountLive {
                    account_id: "acc-hl-entropy".into(),
                    adapter_id: "hyperliquid".into(),
                    wallet_key: Some("0xabcdef".into()),
                    status: "connected".into(),
                    latency_ms: None,
                    equity_usd: 10.0,
                    available_usd: Some(10.0),
                    pnl_usd: None,
                    currency: "USD".into(),
                    positions: vec![],
                    error: None,
                    source: "ws".into(),
                    degraded: false,
                    ts: 0,
                },
            );
        }
        let leg_main = crate::execution::OpenLegPreflight {
            account_id: "acc-hl-main",
            symbol: "BTC",
            quantity: 0.0005,
            price: 80_000.0,
            reduce_only: false,
        };
        let leg_ent = crate::execution::OpenLegPreflight {
            account_id: "acc-hl-entropy",
            symbol: "io:BTC",
            quantity: 0.0005,
            price: 80_000.0,
            reduce_only: false,
        };
        assert!(crate::execution::preflight_validate_open_pair(&deps, &leg_main, &leg_ent).is_err());

        let leg_other = crate::execution::OpenLegPreflight {
            account_id: "acc-preflight",
            symbol: "BTC",
            quantity: 0.0005,
            price: 80_000.0,
            reduce_only: false,
        };
        assert!(crate::execution::preflight_validate_open_pair(&deps, &leg_main, &leg_other).is_ok());

        // With unknown leverage (conservative 1.0x fallback), $20 + $20 = $40 > $10 budget must fail closed.
        let leg_main_over = crate::execution::OpenLegPreflight {
            quantity: 0.00025,
            ..leg_main
        };
        let leg_ent_over = crate::execution::OpenLegPreflight {
            quantity: 0.00025,
            ..leg_ent
        };
        assert!(crate::execution::preflight_validate_open_pair(&deps, &leg_main_over, &leg_ent_over).is_err());

        // Within 1.0x conservative budget ($4 + $4 = $8 <= $10), pair passes.
        let leg_main_ok = crate::execution::OpenLegPreflight {
            quantity: 0.00005,
            ..leg_main
        };
        let leg_ent_ok = crate::execution::OpenLegPreflight {
            quantity: 0.00005,
            ..leg_ent
        };
        assert!(crate::execution::preflight_validate_open_pair(&deps, &leg_main_ok, &leg_ent_ok).is_ok());
    }

    proptest::proptest! {
        #[test]
        fn prop_pre_trade_margin_cap_respects_budget_times_leverage(
            avail in 1.0f64..100_000.0,
            lev in 1u32..50,
            frac in 0.1f64..2.0,
        ) {
            let live = crate::core::types::AccountLive {
                account_id: "acc-p".into(),
                adapter_id: "hyperliquid".into(),
                wallet_key: None,
                status: "connected".into(),
                latency_ms: None,
                equity_usd: avail,
                available_usd: Some(avail),
                pnl_usd: None,
                currency: "USD".into(),
                positions: vec![],
                error: None,
                source: "ws".into(),
                degraded: false,
                ts: 0,
            };
            let cap = avail * (lev as f64);
            let notional = cap * frac;
            let res = crate::execution::validate_pre_trade_margin_cap(Some(&live), notional / 100.0, 100.0, Some(lev), false);
            if frac <= 0.999 {
                proptest::prop_assert!(res.is_ok());
            } else if frac >= 1.001 {
                proptest::prop_assert!(res.is_err());
            }
            proptest::prop_assert!(crate::execution::validate_pre_trade_margin_cap(Some(&live), notional / 100.0, 100.0, Some(lev), true).is_ok());
        }
    }

    #[test]
    fn order_key_for_and_short_id_fallback_when_order_id_empty() {
        let cloid = "0x1234567890abcdef1234567890abcdef";
        let fallback_key = super::order_key_for("", cloid);
        assert_eq!(fallback_key, cloid);
        assert_eq!(crate::core::util::short_id(fallback_key), "#0x12345678");
        assert_ne!(crate::core::util::short_id(fallback_key), "-");

        let with_oid = super::order_key_for("987654321", cloid);
        assert_eq!(with_oid, "987654321");
        assert_eq!(crate::core::util::short_id(with_oid), "#987654321");
    }

    #[test]
    fn compute_aligned_order_prices_rejects_buffer_overflow() {
        let res = super::compute_aligned_order_prices(super::AlignOrderInput {
            price: f64::MAX,
            quantity: 1.0,
            side: "buy",
            order_type: "trigger",
            trigger_px: Some(100.0),
            tpsl: Some("sl"),
            is_market: Some(true),
            trigger_is_market: Some(true),
            trigger_slippage_bps: Some(500),
            origin: "protect:test",
            tick: rust_decimal::Decimal::new(1, 1),
            step: rust_decimal::Decimal::new(1, 3),
        });
        assert!(res.is_err());
    }

    #[test]
    fn find_closing_position_mark_price_filters_flat_and_matches_closing_side() {
        let mk_pos = |symbol: &str, side: &str, qty: f64, mark_price: f64| {
            crate::core::types::LivePosition {
                symbol: symbol.to_string(),
                side: side.to_string(),
                qty,
                entry_price: mark_price,
                mark_price,
                unrealized_pnl: 0.0,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: None,
                cum_funding_usd: None,
            }
        };
        let positions = vec![
            mk_pos("BTC", "long", 0.0, 90_000.0),
            mk_pos("BTC", "short", 0.5, 91_000.0),
            mk_pos("BTC", "long", 0.25, 92_000.0),
            mk_pos("ETH", "long", 1.0, 3_000.0),
        ];
        // Closing a long with "sell" ignores flat long (90k) and short (91k), selects active long (92k).
        assert_eq!(
            super::find_closing_position_mark_price(&positions, "btc", "sell"),
            Some(92_000.0)
        );
        // Closing a short with "buy" ignores flat long and active long, selects short (91k).
        assert_eq!(
            super::find_closing_position_mark_price(&positions, "BTC", "buy"),
            Some(91_000.0)
        );
        // No short ETH position to close with "buy".
        assert_eq!(
            super::find_closing_position_mark_price(&positions, "ETH", "buy"),
            None
        );
    }

    #[test]
    fn preflight_validate_open_leg_handles_ieee754_step_multiple_without_false_floor() {
        let store = std::sync::Arc::new(crate::store::orders::OrderStore::new());
        let bus = crate::bus::EventBus::new(16);
        let catalog = std::sync::Arc::new(crate::market::catalog::MarketCatalog::new(bus.clone()));
        catalog.replace_rows_for_bench(
            "hyperliquid",
            &[crate::core::market::Instrument {
                exchange_id: "hyperliquid".into(),
                symbol: "SOL".into(),
                tick_size: Some(0.01),
                step_size: Some(0.1),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                maintenance_margin_fraction: None,
                funding_interval_h: Some(1.0),
                settlement_currency: "USD".into(),
                market_id: None,
                status: "active".into(),
                updated_at: 1_700_000_000_000,
            }],
        );
        let sync = std::sync::Arc::new(crate::market::sync::SyncManager::new());
        sync.live_map().write().unwrap().insert(
            "acc-ieee".to_string(),
            crate::core::types::AccountLive {
                account_id: "acc-ieee".into(),
                adapter_id: "hyperliquid".into(),
                wallet_key: None,
                status: "connected".into(),
                latency_ms: None,
                equity_usd: 1_000.0,
                available_usd: Some(1_000.0),
                pnl_usd: None,
                currency: "USD".into(),
                positions: vec![],
                error: None,
                source: "ws".into(),
                degraded: false,
                ts: 1_700_000_000_000,
            },
        );
        let deps = crate::execution::ExecDeps {
            orders: store,
            sync,
            streams: std::sync::Arc::new(crate::data_engine::realtime::RealtimeEngine::new(
                bus.clone(),
                catalog.clone(),
                None,
            )),
            catalog,
            bus,
        };
        let res = crate::execution::preflight_validate_open_leg(&deps, "acc-ieee", "SOL", 0.3, 35.0, false);
        assert!(
            res.is_ok(),
            "[EXE-3] exact step multiple 0.3 with step 0.1 and notional $10.50 must pass preflight, got: {res:?}"
        );
    }
}
