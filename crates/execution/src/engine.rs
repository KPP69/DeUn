//! Unified write gateway (`ExecutionEngine`) for all order, cancel, leverage,
//! and isolated-margin operations.
//!
//! Enforces:
//! - Exact `Decimal` tick/step precision alignment via [`MarketCatalog`]
//! - Duplicate `cloid` and `Unresolved` guards
//! - Strict [`VenueError::pre_send`] vs `UnknownOutcome` classification
//! - Cancel-then-query verification

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use deun_core::precision::{align_down, align_price_for_order_type, align_up, to_decimal};
use deun_core::{OrderInfo, OrderRequest, OrderStatus, RejectReason, VenueError};
use deun_market_data::{MarketCatalog, RealtimeEngine};
use deun_venues::common::now_ms;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use tokio::sync::broadcast;

use crate::accounts::AccountManager;
use crate::orders::OrderStore;
use crate::reconcile::{ReconcileEngine, ReconcileOutcome};
use crate::{ExecutionEvent, ExecutionEventTx};

/// Execution gateway error with clear pre-send vs unresolved semantics.
#[derive(Debug, thiserror::Error)]
pub enum ExecutionError {
    #[error("下单参数校验失败：{0}")]
    Validation(String),
    #[error("重复的 client_order_id：{0}")]
    DuplicateClientOrderId(String),
    #[error("账户未连接：{0}")]
    AccountNotConnected(String),
    #[error("交易所返回错误：{0}")]
    Venue(#[from] VenueError),
    #[error("订单结果未确认（{cloid}）：{reason}")]
    Unresolved { cloid: String, reason: String },
}

impl ExecutionError {
    /// Strongly-typed rejection reason, if this error is a venue rejection,
    /// rate limit, or local parameter validation failure.
    pub fn reject_reason(&self) -> Option<RejectReason> {
        match self {
            Self::Venue(v) => v.reject_reason(),
            Self::Validation(_) => Some(RejectReason::InvalidParams),
            Self::DuplicateClientOrderId(_)
            | Self::AccountNotConnected(_)
            | Self::Unresolved { .. } => None,
        }
    }

    /// True strictly when the venue driver classified the rejection as [`RejectReason::MinNotional`].
    pub fn is_min_notional(&self) -> bool {
        self.reject_reason() == Some(RejectReason::MinNotional)
    }
}

/// Default slippage protection buffer (bps) applied to market stop-loss (`tpsl = "sl"`) orders.
pub const SL_SLIPPAGE_BPS: i64 = 300;

/// Apply a 3% (`300 bps`) slippage protection buffer to market stop-loss orders
/// when `price` is omitted or equals `trigger_px`. Never modifies TP or limit SL orders.
pub(crate) fn apply_stop_loss_slippage_buffer(req: &mut OrderRequest, is_buy: bool) {
    let Some(trigger_px) = req.trigger_px.filter(|v| v.is_finite() && *v > 0.0) else {
        return;
    };
    if !req
        .tpsl
        .as_deref()
        .is_some_and(|t| t.eq_ignore_ascii_case("sl"))
    {
        return;
    }
    let trigger_is_market = req.trigger_is_market.or(req.is_market).unwrap_or(true);
    if !trigger_is_market {
        return;
    }
    let needs_buffer = match req.price {
        None => true,
        Some(px) => (px - trigger_px).abs() <= 1e-9 * trigger_px,
    };
    if !needs_buffer {
        return;
    }
    let trig_dec = to_decimal(trigger_px);
    let num = Decimal::from(if is_buy {
        10_000 + SL_SLIPPAGE_BPS
    } else {
        10_000 - SL_SLIPPAGE_BPS
    });
    let buffered = (trig_dec * num) / Decimal::from(10_000i64);
    if let Some(px) = buffered.to_f64()
        && px.is_finite()
        && px > 0.0
    {
        req.price = Some(px);
    }
}

/// RAII guard that releases a temporary cold-start order-book pin on drop.
struct OrderPinGuard {
    realtime: Arc<RealtimeEngine>,
    owner: String,
}

impl Drop for OrderPinGuard {
    fn drop(&mut self) {
        self.realtime.release_all_for(&self.owner);
    }
}

/// Single write gateway for manual UI orders and strategy engines.
pub struct ExecutionEngine {
    accounts: Arc<AccountManager>,
    orders: Arc<OrderStore>,
    catalog: Arc<MarketCatalog>,
    reconcile: Arc<ReconcileEngine>,
    realtime: Option<Arc<RealtimeEngine>>,
    cold_start_pin_timeout: std::time::Duration,
    events_tx: ExecutionEventTx,
    cloid_seq: AtomicU64,
}

impl ExecutionEngine {
    pub fn new(
        accounts: Arc<AccountManager>,
        orders: Arc<OrderStore>,
        catalog: Arc<MarketCatalog>,
        reconcile: Arc<ReconcileEngine>,
        events_tx: ExecutionEventTx,
    ) -> Self {
        Self {
            accounts,
            orders,
            catalog,
            reconcile,
            realtime: None,
            cold_start_pin_timeout: std::time::Duration::from_secs(3),
            events_tx,
            cloid_seq: AtomicU64::new(1),
        }
    }

    /// Attach a [`RealtimeEngine`] to enable cold-start book pinning for
    /// non-reduce-only orders (e.g. manual UI orders on unsubscribed symbols).
    pub fn with_realtime(mut self, realtime: Arc<RealtimeEngine>) -> Self {
        self.realtime = Some(realtime);
        self
    }

    /// Override the cold-start book wait timeout (default 3s; primarily for tests).
    pub fn with_cold_start_pin_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.cold_start_pin_timeout = timeout;
        self
    }

    pub fn subscribe(&self) -> broadcast::Receiver<ExecutionEvent> {
        self.events_tx.subscribe()
    }

    pub fn accounts(&self) -> Arc<AccountManager> {
        Arc::clone(&self.accounts)
    }

    pub fn orders(&self) -> Arc<OrderStore> {
        Arc::clone(&self.orders)
    }

    pub fn reconcile(&self) -> Arc<ReconcileEngine> {
        Arc::clone(&self.reconcile)
    }

    /// Place an order through the unified write gateway.
    ///
    /// `origin` identifies the caller (e.g. `"manual"` or `"strategy:<id>"`).
    pub async fn place_order(
        &self,
        mut req: OrderRequest,
        origin: &str,
    ) -> Result<OrderInfo, ExecutionError> {
        // 1. Basic request validation.
        let side_lower = req.side.trim().to_ascii_lowercase();
        let is_buy = match side_lower.as_str() {
            "buy" => true,
            "sell" => false,
            _ => {
                return Err(ExecutionError::Validation(format!(
                    "无效下单方向：{}",
                    req.side
                )));
            }
        };
        req.side = side_lower;

        let order_type_lower = req.order_type.trim().to_ascii_lowercase();
        if !matches!(
            order_type_lower.as_str(),
            "limit" | "ioc" | "post_only" | "market" | "trigger"
        ) {
            return Err(ExecutionError::Validation(format!(
                "无效订单类型：{}",
                req.order_type
            )));
        }
        req.order_type = order_type_lower;

        if !req.quantity.is_finite() || req.quantity <= 0.0 {
            return Err(ExecutionError::Validation("下单数量必须大于 0".to_string()));
        }
        if let Some(px) = req.price
            && (!px.is_finite() || px <= 0.0)
        {
            return Err(ExecutionError::Validation("下单价格必须大于 0".to_string()));
        }
        if let Some(tpx) = req.trigger_px
            && (!tpx.is_finite() || tpx <= 0.0)
        {
            return Err(ExecutionError::Validation("触发价格必须大于 0".to_string()));
        }

        // 3. Resolve connected account and exchange_id.
        let venue = self
            .accounts
            .get_venue(&req.account_id)
            .ok_or_else(|| ExecutionError::AccountNotConnected(req.account_id.clone()))?;
        if req.exchange_id.is_empty()
            && let Some(ex) = self.accounts.get_exchange_id(&req.account_id)
        {
            req.exchange_id = ex;
        }

        // 3b. Market stop-loss 3% slippage protection buffer before precision alignment.
        apply_stop_loss_slippage_buffer(&mut req, is_buy);

        // 3c. Cold-start MarketCatalog auto-load when the exchange has no cached rows yet.
        if !req.exchange_id.is_empty()
            && self.catalog.get_exact(&req.exchange_id, &req.symbol).is_none()
            && !self.catalog.has_rows_for(&req.exchange_id)
        {
            let _ = self.catalog.ensure_exchange_loaded(&req.exchange_id).await;
        }

        // 4. Decimal precision alignment via MarketCatalog.
        self.align_request_precision(&mut req, is_buy)?;

        // 5. Assign or verify client_order_id & guard against duplicates.
        let cloid = match req.client_order_id.as_deref() {
            Some(c) if !c.trim().is_empty() => c.trim().to_string(),
            _ => self.next_cloid(),
        };
        if self.orders.has_active_cloid(&cloid) {
            return Err(ExecutionError::DuplicateClientOrderId(cloid));
        }
        req.client_order_id = Some(cloid.clone());

        // 5b. Cold-start book pin for non-reduce-only orders when local book is missing/stale.
        // Strictly skipped when `req.reduce_only` is true so close/rescue orders never wait.
        let _pin_guard = if !req.reduce_only
            && let Some(ref realtime) = self.realtime
        {
            let key = (req.exchange_id.clone(), req.symbol.clone());
            if realtime.get_book_arc(&key).is_none() || realtime.is_stale(&key) {
                let owner = format!("order:{cloid}");
                realtime.ensure_wanted_for(&owner, vec![key.clone()]);
                let guard = OrderPinGuard {
                    realtime: Arc::clone(realtime),
                    owner,
                };
                if !realtime
                    .wait_for_first_frame(&key, self.cold_start_pin_timeout)
                    .await
                {
                    tracing::debug!(
                        exchange_id = %req.exchange_id,
                        symbol = %req.symbol,
                        cloid = %cloid,
                        "cold-start order book pin timed out; proceeding with order placement"
                    );
                }
                Some(guard)
            } else {
                None
            }
        } else {
            None
        };

        // 6. Record Pending -> Submitted in OrderStore before network I/O.
        let ts = now_ms();
        let pending = OrderInfo {
            order_id: String::new(),
            client_order_id: cloid.clone(),
            exchange_id: req.exchange_id.clone(),
            account_id: req.account_id.clone(),
            symbol: req.symbol.clone(),
            side: req.side.clone(),
            order_type: req.order_type.clone(),
            status: OrderStatus::Pending,
            price: req.price,
            quantity: req.quantity,
            filled_quantity: 0.0,
            remaining_quantity: req.quantity,
            average_fill_price: None,
            trigger_px: req.trigger_px,
            tpsl: req.tpsl.clone(),
            error: None,
            origin: origin.to_string(),
            created_at: ts,
            updated_at: ts,
        };
        self.orders
            .insert_pending(pending)
            .map_err(|_| ExecutionError::DuplicateClientOrderId(cloid.clone()))?;
        let submitted = self
            .orders
            .transition(&cloid, OrderStatus::Submitted, None, now_ms())
            .map_err(ExecutionError::Validation)?;
        let _ = self
            .events_tx
            .send(ExecutionEvent::OrderUpdated(Box::new(submitted)));

        // 7. Execute against the venue.
        let account_id = req.account_id.clone();
        match venue.place_order(req).await {
            Ok(wire_order) => {
                let merged = self.orders.upsert_from_venue_order(&wire_order);
                if wire_order.filled_quantity.is_finite() && wire_order.filled_quantity > 0.0 {
                    let order_key = if !wire_order.order_id.is_empty() {
                        wire_order.order_id.clone()
                    } else {
                        cloid.clone()
                    };
                    let fill_px = wire_order
                        .average_fill_price
                        .or(wire_order.price)
                        .or(merged.average_fill_price)
                        .or(merged.price)
                        .unwrap_or(0.0);
                    self.accounts.apply_immediate_fill_delta(
                        &account_id,
                        &order_key,
                        &merged.symbol,
                        &merged.side,
                        wire_order.filled_quantity,
                        fill_px,
                    );
                    let synthetic = deun_core::TradeInfo {
                        trade_id: format!("local:{order_key}"),
                        order_id: merged.order_id.clone(),
                        client_order_id: merged.client_order_id.clone(),
                        exchange_id: merged.exchange_id.clone(),
                        account_id: account_id.clone(),
                        symbol: merged.symbol.clone(),
                        side: merged.side.clone(),
                        price: fill_px,
                        quantity: wire_order.filled_quantity,
                        fee: None,
                        fee_currency: None,
                        timestamp: if wire_order.ts > 0 {
                            wire_order.ts
                        } else {
                            now_ms()
                        },
                    };
                    self.orders
                        .record_synthetic_fill(&merged.client_order_id, synthetic);
                }
                let _ = self
                    .events_tx
                    .send(ExecutionEvent::OrderUpdated(Box::new(merged.clone())));
                self.accounts.wake_sync(&account_id);
                Ok(merged)
            }
            Err(err) if err.pre_send() => {
                let target = match err {
                    VenueError::Rejected { .. } | VenueError::RateLimited { .. } => {
                        OrderStatus::Rejected
                    }
                    _ => OrderStatus::Failed,
                };
                if let Ok(updated) =
                    self.orders
                        .transition(&cloid, target, Some(err.to_string()), now_ms())
                {
                    let _ = self.events_tx.send(ExecutionEvent::OrderUpdated(Box::new(updated)));
                }
                Err(ExecutionError::Venue(err))
            }
            Err(err) => {
                // UnknownOutcome / Transport: NEVER assume filled or failed.
                let reason = err.to_string();
                if let Ok(unresolved) = self.orders.transition(
                    &cloid,
                    OrderStatus::Unresolved,
                    Some(reason.clone()),
                    now_ms(),
                ) {
                    let _ = self
                        .events_tx
                        .send(ExecutionEvent::OrderUpdated(Box::new(unresolved)));
                }

                // Immediately run stepped short-poll reconciliation.
                match self
                    .reconcile
                    .poll_until_resolved(&account_id, &cloid, false)
                    .await
                {
                    ReconcileOutcome::Resolved(info) => {
                        self.accounts.wake_sync(&account_id);
                        Ok(*info)
                    }
                    ReconcileOutcome::NotFound | ReconcileOutcome::StillUnknown(_) => {
                        Err(ExecutionError::Unresolved { cloid, reason })
                    }
                }
            }
        }
    }

    /// Cancel an order by either `client_order_id` or exchange `order_id`,
    /// followed by cancel-then-query verification to confirm whether it ended
    /// up `Canceled` or `Filled`.
    pub async fn cancel_order(
        &self,
        account_id: &str,
        cloid_or_oid: &str,
        symbol: &str,
    ) -> Result<OrderInfo, ExecutionError> {
        let venue = self
            .accounts
            .get_venue(account_id)
            .ok_or_else(|| ExecutionError::AccountNotConnected(account_id.to_string()))?;

        let local = self.orders.get_by_cloid_or_oid(account_id, cloid_or_oid);
        let (cloid, oid) = match local {
            Some(ref info) => {
                if info.status.is_terminal() {
                    return Ok(info.clone());
                }
                let oid = if !info.order_id.is_empty() {
                    info.order_id.clone()
                } else {
                    cloid_or_oid.to_string()
                };
                (info.client_order_id.clone(), oid)
            }
            None => (cloid_or_oid.to_string(), cloid_or_oid.to_string()),
        };

        let cancel_res = venue.cancel_order(account_id, &oid, symbol).await;
        match cancel_res {
            Ok(()) => {}
            Err(err) if err.pre_send() => {
                // Order may already have filled/canceled right before cancel arrived; verify once.
                if let ReconcileOutcome::Resolved(info) =
                    self.reconcile.reconcile_cloid(account_id, &cloid).await
                    && info.status.is_terminal()
                {
                    return Ok(*info);
                }
                return Err(ExecutionError::Venue(err));
            }
            Err(err) => {
                // Transport/UnknownOutcome on cancel: still run stepped verification.
                tracing::warn!(
                    account_id = %account_id,
                    cloid = %cloid,
                    err = %err,
                    "cancel_order returned unknown outcome, verifying via reconcile"
                );
            }
        }

        // Cancel-then-query verification.
        match self
            .reconcile
            .poll_until_resolved(account_id, &cloid, true)
            .await
        {
            ReconcileOutcome::Resolved(info) => {
                self.accounts.wake_sync(account_id);
                Ok(*info)
            }
            ReconcileOutcome::NotFound => {
                if let Ok(updated) =
                    self.orders
                        .transition(&cloid, OrderStatus::Canceled, None, now_ms())
                {
                    let _ = self
                        .events_tx
                        .send(ExecutionEvent::OrderUpdated(Box::new(updated.clone())));
                    self.accounts.wake_sync(account_id);
                    return Ok(updated);
                }
                // External order not tracked locally, confirmed absent from book.
                self.accounts.wake_sync(account_id);
                Err(ExecutionError::Validation(format!(
                    "撤单已提交且未在挂单簿中找到订单：{cloid_or_oid}"
                )))
            }
            ReconcileOutcome::StillUnknown(reason) => {
                let msg = format!("撤单结果待确认：{reason}");
                if let Ok(updated) =
                    self.orders
                        .transition(&cloid, OrderStatus::Unresolved, Some(msg.clone()), now_ms())
                {
                    let _ = self
                        .events_tx
                        .send(ExecutionEvent::OrderUpdated(Box::new(updated)));
                }
                Err(ExecutionError::Unresolved { cloid, reason: msg })
            }
        }
    }

    /// Cancel all active open/partially-filled orders for an account (optionally filtered by symbol).
    pub async fn cancel_all_open_orders(
        &self,
        account_id: &str,
        symbol: Option<&str>,
    ) -> Vec<Result<OrderInfo, ExecutionError>> {
        let targets: Vec<OrderInfo> = self
            .orders
            .active_orders(Some(account_id))
            .into_iter()
            .filter(|o| {
                matches!(o.status, OrderStatus::Open | OrderStatus::PartiallyFilled)
                    && symbol.is_none_or(|s| o.symbol == s)
            })
            .collect();

        let mut results = Vec::with_capacity(targets.len());
        for order in targets {
            let res = self
                .cancel_order(account_id, &order.client_order_id, &order.symbol)
                .await;
            results.push(res);
        }
        results
    }

    /// Set leverage for one symbol on a connected account.
    pub async fn set_leverage(
        &self,
        account_id: &str,
        symbol: &str,
        leverage: u32,
    ) -> Result<(), ExecutionError> {
        if leverage == 0 {
            return Err(ExecutionError::Validation("杠杆倍数必须大于 0".to_string()));
        }
        let venue = self
            .accounts
            .get_venue(account_id)
            .ok_or_else(|| ExecutionError::AccountNotConnected(account_id.to_string()))?;
        venue
            .set_leverage(symbol, leverage)
            .await
            .map_err(ExecutionError::Venue)
    }

    /// Cached leverage alignment: 0ms on cache hit, silent skip on `VenueError::Unsupported`,
    /// evicts cache entry on error.
    pub async fn ensure_leverage(
        &self,
        account_id: &str,
        symbol: &str,
        leverage: u32,
    ) -> Result<(), ExecutionError> {
        if leverage == 0 {
            return Err(ExecutionError::Validation("杠杆倍数必须大于 0".to_string()));
        }
        if self.accounts.get_venue(account_id).is_none() {
            return Err(ExecutionError::AccountNotConnected(account_id.to_string()));
        }
        self.accounts
            .ensure_leverage(account_id, symbol, leverage)
            .await
            .map_err(ExecutionError::Venue)
    }

    /// Bump a single-leg residual dust position below `min_notional` by 1 minimum-notional
    /// same-direction IOC order, then immediately flatten the full leg with 1 `reduce_only`
    /// IOC order. Executes strictly at most once per call.
    #[allow(clippy::too_many_arguments)]
    pub async fn bump_and_flatten_leg(
        &self,
        account_id: &str,
        exchange_id: &str,
        symbol: &str,
        signed_qty: f64,
        ref_px: f64,
        slippage_bps: f64,
        min_notional: f64,
        origin: &str,
    ) -> Result<OrderInfo, ExecutionError> {
        if !signed_qty.is_finite() || signed_qty.abs() <= 1e-12 {
            return Err(ExecutionError::Validation(
                "尾仓数量为 0，无需 bump_and_flatten".to_string(),
            ));
        }
        if !ref_px.is_finite() || ref_px <= 0.0 {
            return Err(ExecutionError::Validation(
                "参考价格无效，无法执行 bump_and_flatten".to_string(),
            ));
        }
        let step = self
            .catalog
            .get_exact(exchange_id, symbol)
            .and_then(|m| m.step_size)
            .filter(|s| *s > 0.0)
            .unwrap_or(1e-6);
        let eff_min_ntl = min_notional.max(1.0);
        // Add 5% safety buffer above min_notional so price slippage doesn't trigger rejection.
        let raw_bump = (eff_min_ntl * 1.05) / ref_px;
        let bump_qty = align_up(to_decimal(raw_bump), to_decimal(step))
            .to_f64()
            .unwrap_or(raw_bump)
            .max(step);

        let is_long = signed_qty > 0.0;
        let bump_side = if is_long { "buy" } else { "sell" };
        let close_side = if is_long { "sell" } else { "buy" };
        let slip = slippage_bps.clamp(5.0, 80.0) / 10_000.0;
        let bump_px = if is_long {
            ref_px * (1.0 + slip)
        } else {
            (ref_px * (1.0 - slip)).max(1e-9)
        };
        let close_px = if is_long {
            (ref_px * (1.0 - slip)).max(1e-9)
        } else {
            ref_px * (1.0 + slip)
        };

        // Step 1: 1 same-direction bump IOC order.
        let bump_req = OrderRequest {
            exchange_id: exchange_id.to_string(),
            account_id: account_id.to_string(),
            symbol: symbol.to_string(),
            side: bump_side.to_string(),
            order_type: "ioc".to_string(),
            quantity: bump_qty,
            price: Some(bump_px),
            reduce_only: false,
            client_order_id: None,
            trigger_px: None,
            tpsl: None,
            is_market: Some(false),
            trigger_is_market: Some(true),
        };
        let bump_raw = self.place_order(bump_req, origin).await?;
        let bump_ord = self
            .reconcile
            .wait_order_settled(
                account_id,
                &bump_raw.client_order_id.clone(),
                bump_raw,
                std::time::Duration::from_secs(5),
            )
            .await;
        let added = if bump_ord.filled_quantity > 0.0 {
            bump_ord.filled_quantity
        } else if bump_ord.status == OrderStatus::Filled {
            bump_ord.quantity
        } else {
            0.0
        };
        if added <= 0.0 {
            return Err(ExecutionError::Validation(format!(
                "bump_and_flatten 同向补仓未成交（status={:?}），中止平仓",
                bump_ord.status
            )));
        }

        // Step 2: 1 immediate opposite-direction reduce_only IOC flatten order, settled via dual-track reconcile.
        let total_close_raw = signed_qty.abs() + added;
        let total_close = align_up(to_decimal(total_close_raw), to_decimal(step))
            .to_f64()
            .unwrap_or(total_close_raw);
        let close_req = OrderRequest {
            exchange_id: exchange_id.to_string(),
            account_id: account_id.to_string(),
            symbol: symbol.to_string(),
            side: close_side.to_string(),
            order_type: "ioc".to_string(),
            quantity: total_close,
            price: Some(close_px),
            reduce_only: true,
            client_order_id: None,
            trigger_px: None,
            tpsl: None,
            is_market: Some(false),
            trigger_is_market: Some(true),
        };
        let close_raw = self.place_order(close_req, origin).await?;
        Ok(self
            .reconcile
            .wait_order_settled(
                account_id,
                &close_raw.client_order_id.clone(),
                close_raw,
                std::time::Duration::from_secs(5),
            )
            .await)
    }

    /// Add (`delta_usd > 0`) or remove (`delta_usd < 0`) isolated margin.
    pub async fn update_isolated_margin(
        &self,
        account_id: &str,
        symbol: &str,
        is_buy: bool,
        delta_usd: f64,
    ) -> Result<(), ExecutionError> {
        if !delta_usd.is_finite() || delta_usd == 0.0 {
            return Err(ExecutionError::Validation(
                "逐仓保证金调整金额必须为非零有限值".to_string(),
            ));
        }
        let venue = self
            .accounts
            .get_venue(account_id)
            .ok_or_else(|| ExecutionError::AccountNotConnected(account_id.to_string()))?;
        venue
            .update_isolated_margin(symbol, is_buy, delta_usd)
            .await
            .map_err(ExecutionError::Venue)
    }

    fn align_request_precision(
        &self,
        req: &mut OrderRequest,
        is_buy: bool,
    ) -> Result<(), ExecutionError> {
        let Some(ins) = self.catalog.get_exact(&req.exchange_id, &req.symbol) else {
            return Ok(());
        };

        if let Some(step) = ins.step_size
            && step > 0.0
        {
            let aligned_qty = align_down(to_decimal(req.quantity), to_decimal(step));
            if aligned_qty <= Decimal::ZERO {
                return Err(ExecutionError::Validation(format!(
                    "数量 {} 按步长 {} 对齐后为 0",
                    req.quantity, step
                )));
            }
            req.quantity = aligned_qty.to_f64().unwrap_or(req.quantity);
        }

        if let Some(tick) = ins.tick_size
            && tick > 0.0
        {
            let tick_d = to_decimal(tick);
            if let Some(px) = req.price {
                let aligned_px =
                    align_price_for_order_type(to_decimal(px), tick_d, is_buy, &req.order_type);
                if aligned_px <= Decimal::ZERO {
                    return Err(ExecutionError::Validation(format!(
                        "价格 {} 按最小变动 {} 对齐后为 0",
                        px, tick
                    )));
                }
                req.price = aligned_px.to_f64();
            }
            if let Some(tpx) = req.trigger_px {
                let aligned_tpx =
                    align_price_for_order_type(to_decimal(tpx), tick_d, is_buy, &req.order_type);
                if aligned_tpx <= Decimal::ZERO {
                    return Err(ExecutionError::Validation(format!(
                        "触发价 {} 按最小变动 {} 对齐后为 0",
                        tpx, tick
                    )));
                }
                req.trigger_px = aligned_tpx.to_f64();
            }
        }

        Ok(())
    }

    fn next_cloid(&self) -> String {
        let seq = self.cloid_seq.fetch_add(1, Ordering::Relaxed);
        format!("deun-{}-{seq}", now_ms())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use deun_core::{Instrument, LegRef, LivePosition, Order, PrivateVenue, TradeInfo, VenueResult};
    use std::collections::HashMap;
    use tokio::sync::Mutex as AsyncMutex;

    #[derive(Clone)]
    enum PlaceBehavior {
        AcceptOpen(String),
        Reject(String),
        UnknownTimeoutThenResolve(OrderStatus),
        UnknownTimeoutStillUnknown,
    }

    struct MockVenue {
        id: String,
        behavior: AsyncMutex<PlaceBehavior>,
        last_req: AsyncMutex<Option<OrderRequest>>,
        orders: AsyncMutex<HashMap<String, OrderInfo>>,
        cancel_final_status: AsyncMutex<OrderStatus>,
        rest_positions: AsyncMutex<Option<Vec<LivePosition>>>,
    }

    impl MockVenue {
        fn new(id: &str, behavior: PlaceBehavior) -> Self {
            Self {
                id: id.to_string(),
                behavior: AsyncMutex::new(behavior),
                last_req: AsyncMutex::new(None),
                orders: AsyncMutex::new(HashMap::new()),
                cancel_final_status: AsyncMutex::new(OrderStatus::Canceled),
                rest_positions: AsyncMutex::new(None),
            }
        }
    }

    #[async_trait]
    impl PrivateVenue for MockVenue {
        fn id(&self) -> &str {
            &self.id
        }
        fn name(&self) -> &str {
            &self.id
        }
        async fn connect(&self) -> VenueResult<()> {
            Ok(())
        }
        async fn disconnect(&self) -> VenueResult<()> {
            Ok(())
        }
        async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
            let g = self.orders.lock().await;
            Ok(g.values()
                .filter(|o| !o.status.is_terminal())
                .map(Order::from)
                .collect())
        }
        async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
            *self.last_req.lock().await = Some(req.clone());
            let behavior = self.behavior.lock().await.clone();
            let cloid = req.client_order_id.clone().unwrap_or_default();
            match behavior {
                PlaceBehavior::AcceptOpen(oid) => {
                    let info = OrderInfo {
                        order_id: oid.clone(),
                        client_order_id: cloid.clone(),
                        exchange_id: req.exchange_id.clone(),
                        account_id: req.account_id.clone(),
                        symbol: req.symbol.clone(),
                        side: req.side.clone(),
                        order_type: req.order_type.clone(),
                        status: OrderStatus::Open,
                        price: req.price,
                        quantity: req.quantity,
                        filled_quantity: 0.0,
                        remaining_quantity: req.quantity,
                        average_fill_price: None,
                        trigger_px: req.trigger_px,
                        tpsl: req.tpsl.clone(),
                        error: None,
                        origin: "mock".to_string(),
                        created_at: now_ms(),
                        updated_at: now_ms(),
                    };
                    let wire = Order::from(&info);
                    self.orders.lock().await.insert(cloid, info);
                    Ok(wire)
                }
                PlaceBehavior::Reject(msg) => Err(VenueError::rejected(msg)),
                PlaceBehavior::UnknownTimeoutThenResolve(final_status) => {
                    let filled = if final_status == OrderStatus::Filled {
                        req.quantity
                    } else {
                        0.0
                    };
                    let info = OrderInfo {
                        order_id: "oid-recovered".to_string(),
                        client_order_id: cloid.clone(),
                        exchange_id: req.exchange_id.clone(),
                        account_id: req.account_id.clone(),
                        symbol: req.symbol.clone(),
                        side: req.side.clone(),
                        order_type: req.order_type.clone(),
                        status: final_status,
                        price: req.price,
                        quantity: req.quantity,
                        filled_quantity: filled,
                        remaining_quantity: (req.quantity - filled).max(0.0),
                        average_fill_price: if filled > 0.0 { req.price } else { None },
                        trigger_px: None,
                        tpsl: None,
                        error: None,
                        origin: "mock".to_string(),
                        created_at: now_ms(),
                        updated_at: now_ms(),
                    };
                    self.orders.lock().await.insert(cloid, info);
                    Err(VenueError::UnknownOutcome("socket read timeout".into()))
                }
                PlaceBehavior::UnknownTimeoutStillUnknown => {
                    Err(VenueError::UnknownOutcome("gateway timeout".into()))
                }
            }
        }
        async fn cancel_order(
            &self,
            _account_id: &str,
            order_id: &str,
            _symbol: &str,
        ) -> VenueResult<()> {
            let final_status = *self.cancel_final_status.lock().await;
            let mut g = self.orders.lock().await;
            if let Some(order) = g
                .values_mut()
                .find(|o| o.order_id == order_id || o.client_order_id == order_id)
            {
                order.status = final_status;
                if final_status == OrderStatus::Filled {
                    order.filled_quantity = order.quantity;
                    order.remaining_quantity = 0.0;
                    order.average_fill_price = order.price;
                }
            }
            Ok(())
        }
        async fn query_order_by_cloid(
            &self,
            _account_id: &str,
            cloid: &str,
        ) -> VenueResult<OrderInfo> {
            let g = self.orders.lock().await;
            if let Some(info) = g.get(cloid) {
                return Ok(info.clone());
            }
            Err(VenueError::UnknownOutcome("still syncing".into()))
        }
        async fn query_fills(&self, _account_id: &str, _cloid: &str) -> VenueResult<Vec<TradeInfo>> {
            Ok(vec![])
        }
        async fn fetch_positions_rest(&self) -> VenueResult<Option<Vec<LivePosition>>> {
            Ok(self.rest_positions.lock().await.clone())
        }
    }

    async fn setup_engine(
        venue: Arc<MockVenue>,
    ) -> (ExecutionEngine, Arc<MarketCatalog>, Arc<AccountManager>) {
        let (tx, _rx) = broadcast::channel(64);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));
        accounts
            .register_venue(
                "acc-1".to_string(),
                "hyperliquid".to_string(),
                venue,
                false,
            )
            .await
            .unwrap();
        let catalog = Arc::new(MarketCatalog::new());
        catalog.seed_instruments(vec![Instrument {
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            tick_size: Some(0.5),
            step_size: Some(0.01),
            min_notional: Some(10.0),
            max_leverage: Some(50.0),
            funding_interval_h: Some(1.0),
            settlement_currency: "USDC".to_string(),
            market_id: None,
            status: "active".to_string(),
            updated_at: 1,
        }]);
        let reconcile = Arc::new(
            ReconcileEngine::new(Arc::clone(&accounts), Arc::clone(&orders), tx.clone())
                .with_poll_steps(vec![0, 0]),
        );
        let engine = ExecutionEngine::new(
            Arc::clone(&accounts),
            orders,
            Arc::clone(&catalog),
            reconcile,
            tx,
        );
        (engine, catalog, accounts)
    }

    fn base_req(cloid: Option<&str>) -> OrderRequest {
        OrderRequest {
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            quantity: 0.029,     // aligns down to 0.02
            price: Some(90000.3), // buy limit aligns down to 90000.0
            client_order_id: cloid.map(str::to_string),
            reduce_only: false,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
        }
    }

    #[tokio::test]
    async fn place_order_aligns_decimal_precision_and_guards_duplicate_cloid() {
        let venue = Arc::new(MockVenue::new(
            "hyperliquid",
            PlaceBehavior::AcceptOpen("oid-1".into()),
        ));
        let (engine, _, _) = setup_engine(Arc::clone(&venue)).await;

        let info = engine
            .place_order(base_req(Some("cloid-1")), "manual")
            .await
            .expect("place order");
        assert_eq!(info.status, OrderStatus::Open);
        assert!((info.quantity - 0.02).abs() < 1e-12);
        assert_eq!(info.price, Some(90000.0));

        // Duplicate cloid must be rejected while order is still active.
        let dup = engine.place_order(base_req(Some("cloid-1")), "manual").await;
        assert!(matches!(dup, Err(ExecutionError::DuplicateClientOrderId(_))));
    }

    #[tokio::test]
    async fn unknown_outcome_transitions_unresolved_and_recovers_via_reconcile() {
        let venue = Arc::new(MockVenue::new(
            "hyperliquid",
            PlaceBehavior::UnknownTimeoutThenResolve(OrderStatus::Filled),
        ));
        let (engine, _, _) = setup_engine(Arc::clone(&venue)).await;

        let info = engine
            .place_order(base_req(Some("cloid-timeout")), "strategy:1")
            .await
            .expect("should recover via reconcile");
        assert_eq!(info.status, OrderStatus::Filled);
    }

    #[tokio::test]
    async fn unresolved_order_stays_unresolved_when_exchange_still_unknown() {
        let venue = Arc::new(MockVenue::new(
            "hyperliquid",
            PlaceBehavior::UnknownTimeoutStillUnknown,
        ));
        let (engine, _, _) = setup_engine(Arc::clone(&venue)).await;

        let err = engine
            .place_order(base_req(Some("cloid-stuck")), "manual")
            .await
            .unwrap_err();
        assert!(matches!(err, ExecutionError::Unresolved { .. }));
        assert!(engine.orders().has_unresolved_for("acc-1", "BTC"));
    }

    #[tokio::test]
    async fn cancel_then_query_detects_fill_race() {
        let venue = Arc::new(MockVenue::new(
            "hyperliquid",
            PlaceBehavior::AcceptOpen("oid-race".into()),
        ));
        *venue.cancel_final_status.lock().await = OrderStatus::Filled;
        let (engine, _, _) = setup_engine(Arc::clone(&venue)).await;

        engine
            .place_order(base_req(Some("cloid-race")), "manual")
            .await
            .unwrap();
        let confirmed = engine
            .cancel_order("acc-1", "cloid-race", "BTC")
            .await
            .expect("cancel verified");
        assert_eq!(confirmed.status, OrderStatus::Filled);
    }

    #[tokio::test]
    async fn repeated_failures_never_globally_block_subsequent_orders() {
        let venue = Arc::new(MockVenue::new(
            "hyperliquid",
            PlaceBehavior::Reject("insufficient margin".into()),
        ));
        let (engine, _, _) = setup_engine(Arc::clone(&venue)).await;

        for _ in 0..8 {
            assert!(engine.place_order(base_req(None), "manual").await.is_err());
        }

        // ExecutionEngine is pure protocol pass-through: once venue accepts, orders proceed.
        *venue.behavior.lock().await = PlaceBehavior::AcceptOpen("oid-ok".into());
        let accepted = engine
            .place_order(base_req(None), "manual")
            .await
            .expect("execution layer must not globally block after prior failures");
        assert_eq!(accepted.status, OrderStatus::Open);
    }

    #[tokio::test]
    async fn dual_leg_rest_check_handles_matched_and_nan_safely() {
        let venue_a = Arc::new(MockVenue::new(
            "hyperliquid",
            PlaceBehavior::AcceptOpen("o1".into()),
        ));
        let venue_b = Arc::new(MockVenue::new(
            "lighter",
            PlaceBehavior::AcceptOpen("o2".into()),
        ));
        *venue_a.rest_positions.lock().await = Some(vec![LivePosition {
            symbol: "BTC".into(),
            side: "buy".into(),
            qty: 0.5,
            entry_price: 90000.0,
            mark_price: 90100.0,
            unrealized_pnl: 50.0,
        }]);
        *venue_b.rest_positions.lock().await = Some(vec![LivePosition {
            symbol: "BTC".into(),
            side: "sell".into(),
            qty: 0.5,
            entry_price: 90050.0,
            mark_price: 90100.0,
            unrealized_pnl: -25.0,
        }]);

        let (engine, _, accounts) = setup_engine(Arc::clone(&venue_a)).await;
        accounts
            .register_venue("acc-2".into(), "lighter".into(), Arc::clone(&venue_b) as Arc<dyn PrivateVenue>, false)
            .await
            .unwrap();

        let leg_a = LegRef {
            account_id: "acc-1".into(),
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
        };
        let leg_b = LegRef {
            account_id: "acc-2".into(),
            exchange_id: "lighter".into(),
            symbol: "BTC".into(),
        };
        let check = engine
            .reconcile()
            .verify_dual_leg_positions_rest(&leg_a, &leg_b, 1e-6)
            .await;
        assert!(check.matched);
        assert!(check.used_rest_a && check.used_rest_b);
        assert!(check.net_delta.abs() < 1e-9);

        // Inject NaN and verify NaN-safe rejection.
        *venue_b.rest_positions.lock().await = Some(vec![LivePosition {
            symbol: "BTC".into(),
            side: "sell".into(),
            qty: f64::NAN,
            entry_price: 90050.0,
            mark_price: 90100.0,
            unrealized_pnl: 0.0,
        }]);
        let nan_check = engine
            .reconcile()
            .verify_dual_leg_positions_rest(&leg_a, &leg_b, 1e-6)
            .await;
        assert!(!nan_check.matched);
        assert!(nan_check.error.is_some());
    }

    #[test]
    fn execution_error_reject_reason_and_is_min_notional() {
        let min_err = ExecutionError::Venue(VenueError::rejected_with(
            Some(21706),
            RejectReason::MinNotional,
            "min_base_amount",
        ));
        assert_eq!(min_err.reject_reason(), Some(RejectReason::MinNotional));
        assert!(min_err.is_min_notional());

        let sym_err = ExecutionError::Venue(VenueError::rejected_with(
            Some(21753),
            RejectReason::SymbolRestricted,
            "too far from index price",
        ));
        assert_eq!(sym_err.reject_reason(), Some(RejectReason::SymbolRestricted));
        assert!(!sym_err.is_min_notional());

        let val_err = ExecutionError::Validation("qty <= 0".into());
        assert_eq!(val_err.reject_reason(), Some(RejectReason::InvalidParams));
        assert!(!val_err.is_min_notional());

        let unres = ExecutionError::Unresolved {
            cloid: "c1".into(),
            reason: "timeout".into(),
        };
        assert_eq!(unres.reject_reason(), None);
        assert!(!unres.is_min_notional());
    }

    #[tokio::test]
    async fn cold_start_pin_guard_pins_and_releases_for_open_and_skips_reduce_only() {
        let venue = Arc::new(MockVenue::new("hyperliquid", PlaceBehavior::AcceptOpen("oid-cold".into())));
        let catalog = Arc::new(MarketCatalog::new());
        let realtime = RealtimeEngine::new(Arc::clone(&catalog));
        let (tx, _) = broadcast::channel(64);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));
        accounts
            .register_venue(
                "acc-1".into(),
                "hyperliquid".into(),
                Arc::clone(&venue) as Arc<dyn PrivateVenue>,
                false,
            )
            .await
            .unwrap();
        let reconcile = Arc::new(ReconcileEngine::new(
            Arc::clone(&accounts),
            Arc::clone(&orders),
            tx.clone(),
        ));
        let engine = ExecutionEngine::new(
            Arc::clone(&accounts),
            Arc::clone(&orders),
            Arc::clone(&catalog),
            reconcile,
            tx,
        )
        .with_realtime(Arc::clone(&realtime))
        .with_cold_start_pin_timeout(std::time::Duration::from_millis(30));

        let key = ("hyperliquid".to_string(), "SOL".to_string());
        assert!(!realtime.is_wanted(&key));

        // 1) Non-reduce-only order on cold symbol: pins temporarily, times out cleanly, releases on drop.
        let req_open = OrderRequest {
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "SOL".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: 1.0,
            price: Some(150.0),
            client_order_id: Some("cloid-cold-open".into()),
            reduce_only: false,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
        };
        let res = engine.place_order(req_open, "manual").await;
        assert!(res.is_ok());
        // RAII guard must have released the pin immediately on return.
        assert!(!realtime.is_wanted(&key));

        // 2) reduce_only order on cold symbol: must strictly skip pin & wait (<20ms even with long timeout).
        let engine_slow = ExecutionEngine::new(
            Arc::clone(&accounts),
            Arc::clone(&orders),
            Arc::clone(&catalog),
            Arc::new(ReconcileEngine::new(
                Arc::clone(&accounts),
                Arc::clone(&orders),
                broadcast::channel(8).0,
            )),
            broadcast::channel(8).0,
        )
        .with_realtime(Arc::clone(&realtime))
        .with_cold_start_pin_timeout(std::time::Duration::from_secs(5));

        let req_close = OrderRequest {
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "SOL".into(),
            side: "sell".into(),
            order_type: "ioc".into(),
            quantity: 1.0,
            price: Some(149.0),
            client_order_id: Some("cloid-cold-close".into()),
            reduce_only: true,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
        };
        let t0 = tokio::time::Instant::now();
        let res2 = engine_slow.place_order(req_close, "manual").await;
        assert!(res2.is_ok());
        assert!(
            t0.elapsed() < std::time::Duration::from_millis(500),
            "reduce_only order must never wait for cold-start book pin"
        );
        assert!(!realtime.is_wanted(&key));
    }

    #[test]
    fn stop_loss_slippage_buffer_applies_only_to_market_sl() {
        let mut long_sl = OrderRequest {
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "sell".into(),
            order_type: "limit".into(),
            quantity: 0.1,
            price: None,
            reduce_only: true,
            client_order_id: None,
            trigger_px: Some(89000.0),
            tpsl: Some("sl".into()),
            is_market: Some(true),
            trigger_is_market: Some(true),
        };
        apply_stop_loss_slippage_buffer(&mut long_sl, false);
        assert!((long_sl.price.unwrap() - 86330.0).abs() < 1e-6);

        let mut short_sl = OrderRequest {
            side: "buy".into(),
            price: Some(1000.0),
            trigger_px: Some(1000.0),
            ..long_sl.clone()
        };
        apply_stop_loss_slippage_buffer(&mut short_sl, true);
        assert!((short_sl.price.unwrap() - 1030.0).abs() < 1e-6);

        // TP must remain untouched.
        let mut tp = OrderRequest {
            tpsl: Some("tp".into()),
            price: Some(95000.0),
            trigger_px: Some(95000.0),
            ..long_sl.clone()
        };
        apply_stop_loss_slippage_buffer(&mut tp, false);
        assert_eq!(tp.price, Some(95000.0));

        // Limit SL (trigger_is_market = false) must remain untouched.
        let mut limit_sl = OrderRequest {
            trigger_is_market: Some(false),
            price: Some(89000.0),
            trigger_px: Some(89000.0),
            ..long_sl
        };
        apply_stop_loss_slippage_buffer(&mut limit_sl, false);
        assert_eq!(limit_sl.price, Some(89000.0));
    }
}
