//! Order and position reconciliation engine.
//!
//! - 5s post-fill grace window ([`POST_FILL_GRACE_MS`]) to prevent false
//!   mismatches while exchange WS positions settle.
//! - Stepped short-poll (`0.3s → 0.5s → 0.8s → 1.2s`) for resolving
//!   `UnknownOutcome` placements and confirming cancellations.
//! - Periodic / reconnect open-order reconciliation and stale `Unresolved` scan.
//! - NaN-safe dual-leg REST position verification.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use deun_core::{RejectReason, LegRef, LivePosition, OrderInfo, OrderStatus, UNKNOWN_OID, VenueError};
use deun_venues::common::now_ms;
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;

use crate::accounts::AccountManager;
use crate::orders::OrderStore;
use crate::{ExecutionEvent, ExecutionEventTx};

/// Grace period after a fill on `(account_id, symbol)` before flagging missing open orders.
pub const POST_FILL_GRACE_MS: i64 = 5_000;

/// Default stepped short-poll intervals (ms): 0.3s → 0.5s → 0.8s → 1.2s.
pub const RECONCILE_POLL_STEPS_MS: [u64; 4] = [300, 500, 800, 1200];

/// Default minimum age (ms) before periodic reconciliation retries `Unresolved` orders.
pub const DEFAULT_UNRESOLVED_AGE_MS: i64 = 3_000;

/// Result of reconciling a single order against the exchange.
#[derive(Clone, Debug)]
pub enum ReconcileOutcome {
    /// Exchange returned an authoritative state (merged into [`OrderStore`]).
    Resolved(Box<OrderInfo>),
    /// Exchange explicitly confirmed the order does not exist.
    NotFound,
    /// Query failed with a transient/transport error; order remains `Unresolved`.
    StillUnknown(String),
}

/// Result of verifying a hedged dual-leg position pair via REST.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DualLegPositionCheck {
    pub qty_a: f64,
    pub qty_b: f64,
    /// `qty_a + qty_b` (0.0 when perfectly hedged long + short).
    pub net_delta: f64,
    pub matched: bool,
    pub used_rest_a: bool,
    pub used_rest_b: bool,
    pub error: Option<String>,
}

/// Reconciles local [`OrderStore`] state and dual-leg positions against exchanges.
pub struct ReconcileEngine {
    accounts: Arc<AccountManager>,
    orders: Arc<OrderStore>,
    events_tx: ExecutionEventTx,
    poll_steps_ms: Vec<u64>,
}

impl ReconcileEngine {
    pub fn new(
        accounts: Arc<AccountManager>,
        orders: Arc<OrderStore>,
        events_tx: ExecutionEventTx,
    ) -> Self {
        Self {
            accounts,
            orders,
            events_tx,
            poll_steps_ms: RECONCILE_POLL_STEPS_MS.to_vec(),
        }
    }

    /// Override the stepped short-poll schedule (useful for deterministic fast tests).
    pub fn with_poll_steps(mut self, steps_ms: Vec<u64>) -> Self {
        self.poll_steps_ms = steps_ms;
        self
    }

    /// Single-shot reconciliation of one order by `client_order_id`.
    pub async fn reconcile_cloid(&self, account_id: &str, cloid: &str) -> ReconcileOutcome {
        let Some(venue) = self.accounts.get_venue(account_id) else {
            return ReconcileOutcome::StillUnknown(format!("账户未连接：{account_id}"));
        };

        // 1. Primary path: query by cloid.
        match venue.query_order_by_cloid(account_id, cloid).await {
            Ok(info) => {
                let merged = self.merge_and_sync_fills(account_id, cloid, &info).await;
                return ReconcileOutcome::Resolved(Box::new(merged));
            }
            Err(VenueError::Rejected { reason, ref msg, .. }) if reason == RejectReason::OrderNotFound || msg.contains(UNKNOWN_OID) => {
                // Fall through to oid / open-orders check before declaring NotFound.
            }
            Err(VenueError::Unsupported(_)) => {
                // Venue does not support cloid query; try oid / open-orders fallback.
            }
            Err(err) => {
                return ReconcileOutcome::StillUnknown(err.to_string());
            }
        }

        // 2. Fallback: query by numeric exchange oid if known locally.
        let local = self.orders.get_by_cloid(cloid);
        if let Some(ref info) = local
            && let Ok(oid_num) = info.order_id.parse::<u64>()
        {
            match venue.query_order_by_oid(account_id, oid_num).await {
                Ok(queried) => {
                    let merged = self.merge_and_sync_fills(account_id, cloid, &queried).await;
                    return ReconcileOutcome::Resolved(Box::new(merged));
                }
                Err(VenueError::Rejected { reason, ref msg, .. }) if reason == RejectReason::OrderNotFound || msg.contains(UNKNOWN_OID) => {}
                Err(VenueError::Unsupported(_)) => {}
                Err(err) => return ReconcileOutcome::StillUnknown(err.to_string()),
            }
        }

        // 3. Fallback: scan current open orders from the venue.
        match venue.get_open_orders(account_id).await {
            Ok(open_orders) => {
                let local_oid = local.as_ref().map(|o| o.order_id.as_str()).unwrap_or("");
                if let Some(found) = open_orders.iter().find(|o| {
                    o.client_order_id == cloid
                        || (!local_oid.is_empty() && o.order_id == local_oid)
                }) {
                    let merged = self.orders.upsert_from_venue_order(found);
                    let _ = self.events_tx.send(ExecutionEvent::OrderUpdated(Box::new(merged.clone())));
                    return ReconcileOutcome::Resolved(Box::new(merged));
                }
                ReconcileOutcome::NotFound
            }
            Err(err) => ReconcileOutcome::StillUnknown(err.to_string()),
        }
    }

    /// Stepped short-poll (`0.3s → 0.5s → 0.8s → 1.2s`) until the order reaches a confirmed
    /// state (or a terminal state when `expect_terminal` is true).
    pub async fn poll_until_resolved(
        &self,
        account_id: &str,
        cloid: &str,
        expect_terminal: bool,
    ) -> ReconcileOutcome {
        let mut last = ReconcileOutcome::StillUnknown("未开始对账".to_string());
        for &delay_ms in &self.poll_steps_ms {
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            match self.reconcile_cloid(account_id, cloid).await {
                ReconcileOutcome::Resolved(info) => {
                    if !expect_terminal || info.status.is_terminal() {
                        return ReconcileOutcome::Resolved(info);
                    }
                    last = ReconcileOutcome::Resolved(info);
                }
                ReconcileOutcome::NotFound => {
                    return ReconcileOutcome::NotFound;
                }
                ReconcileOutcome::StillUnknown(reason) => {
                    last = ReconcileOutcome::StillUnknown(reason);
                }
            }
        }
        last
    }

    /// Reconcile all open orders for one account:
    /// - Upsert all open orders reported by the exchange.
    /// - For local `Open`/`PartiallyFilled` orders missing from the exchange's open list
    ///   (and outside [`POST_FILL_GRACE_MS`]), query the exchange to confirm terminal status.
    pub async fn reconcile_account_open_orders(&self, account_id: &str) -> Result<usize, String> {
        let Some(venue) = self.accounts.get_venue(account_id) else {
            return Err(format!("账户未连接：{account_id}"));
        };
        let open_orders = venue
            .get_open_orders(account_id)
            .await
            .map_err(|e| e.to_string())?;

        let mut seen_cloids = HashSet::new();
        let mut seen_oids = HashSet::new();
        for wire in &open_orders {
            let merged = self.orders.upsert_from_venue_order(wire);
            seen_cloids.insert(merged.client_order_id.clone());
            if !merged.order_id.is_empty() {
                seen_oids.insert(merged.order_id.clone());
            }
            let _ = self.events_tx.send(ExecutionEvent::OrderUpdated(Box::new(merged)));
        }

        let now = now_ms();
        let local_active = self.orders.active_orders(Some(account_id));
        let mut reconciled = 0usize;

        for local in local_active {
            if !matches!(
                local.status,
                OrderStatus::Open | OrderStatus::PartiallyFilled | OrderStatus::Submitted
            ) {
                continue;
            }
            let on_book = seen_cloids.contains(&local.client_order_id)
                || (!local.order_id.is_empty() && seen_oids.contains(&local.order_id));
            if on_book {
                continue;
            }
            // Respect 5s post-fill grace window so freshly filled orders aren't churned.
            if let Some(fill_ts) = self.orders.last_fill_ts(account_id, &local.symbol)
                && now - fill_ts < POST_FILL_GRACE_MS
            {
                continue;
            }
            match self.reconcile_cloid(account_id, &local.client_order_id).await {
                ReconcileOutcome::Resolved(_) => reconciled += 1,
                ReconcileOutcome::NotFound => {
                    // Missing from open orders AND unknownOid on query -> treat as canceled.
                    if let Ok(updated) = self.orders.transition(
                        &local.client_order_id,
                        OrderStatus::Canceled,
                        Some("对账确认已不在挂单簿".to_string()),
                        now,
                    ) {
                        let _ = self.events_tx.send(ExecutionEvent::OrderUpdated(Box::new(updated)));
                        reconciled += 1;
                    }
                }
                ReconcileOutcome::StillUnknown(_) => {}
            }
        }
        Ok(reconciled)
    }

    /// Scan and reconcile all `Unresolved` orders older than `min_age_ms`.
    pub async fn reconcile_stale_unresolved(&self, min_age_ms: i64) -> usize {
        let stale = self.orders.unresolved_older_than(min_age_ms, now_ms());
        let mut resolved = 0usize;
        for order in stale {
            if let ReconcileOutcome::Resolved(_) = self
                .reconcile_cloid(&order.account_id, &order.client_order_id)
                .await
            {
                resolved += 1;
            }
        }
        resolved
    }

    /// NaN-safe dual-leg REST position check comparing two legs of a hedged pair.
    pub async fn verify_dual_leg_positions_rest(
        &self,
        leg_a: &LegRef,
        leg_b: &LegRef,
        tolerance: f64,
    ) -> DualLegPositionCheck {
        let res_a = self.fetch_leg_signed_qty(leg_a).await;
        let res_b = self.fetch_leg_signed_qty(leg_b).await;

        match (res_a, res_b) {
            (Ok((qty_a, used_rest_a)), Ok((qty_b, used_rest_b))) => {
                if !qty_a.is_finite() || !qty_b.is_finite() {
                    return DualLegPositionCheck {
                        qty_a: 0.0,
                        qty_b: 0.0,
                        net_delta: f64::NAN,
                        matched: false,
                        used_rest_a,
                        used_rest_b,
                        error: Some("持仓数量包含非有限数值（NaN/Inf）".to_string()),
                    };
                }
                let net_delta = qty_a + qty_b;
                let tol = if tolerance.is_finite() && tolerance >= 0.0 {
                    tolerance
                } else {
                    1e-9
                };
                DualLegPositionCheck {
                    qty_a,
                    qty_b,
                    net_delta,
                    matched: net_delta.abs() <= tol,
                    used_rest_a,
                    used_rest_b,
                    error: None,
                }
            }
            (Err(e), _) | (_, Err(e)) => DualLegPositionCheck {
                qty_a: 0.0,
                qty_b: 0.0,
                net_delta: 0.0,
                matched: false,
                used_rest_a: false,
                used_rest_b: false,
                error: Some(e),
            },
        }
    }

    /// Spawn a periodic background reconciliation loop covering all connected accounts
    /// and stale `Unresolved` orders.
    pub fn spawn_periodic(self: &Arc<Self>, interval: Duration) -> JoinHandle<()> {
        let engine = Arc::clone(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let _ = engine
                    .reconcile_stale_unresolved(DEFAULT_UNRESOLVED_AGE_MS)
                    .await;
                for account_id in engine.accounts.connected_account_ids() {
                    if let Err(err) = engine.reconcile_account_open_orders(&account_id).await {
                        tracing::debug!(
                            account_id = %account_id,
                            err = %err,
                            "periodic open-order reconcile skipped"
                        );
                    }
                }
            }
        })
    }

    async fn merge_and_sync_fills(
        &self,
        account_id: &str,
        cloid: &str,
        queried: &OrderInfo,
    ) -> OrderInfo {
        if matches!(
            queried.status,
            OrderStatus::Filled | OrderStatus::PartiallyFilled
        ) && let Some(venue) = self.accounts.get_venue(account_id)
            && let Ok(fills) = venue.query_fills(account_id, cloid).await
        {
            for fill in fills {
                if let Some((deduped, updated)) = self.orders.apply_trade_fill(fill) {
                    let _ = self.events_tx.send(ExecutionEvent::FillApplied {
                        trade: Box::new(deduped),
                        order: updated.map(Box::new),
                    });
                }
            }
        }
        let merged = self.orders.apply_venue_order_info(queried);
        let _ = self.events_tx.send(ExecutionEvent::OrderUpdated(Box::new(merged.clone())));
        merged
    }

    async fn fetch_leg_signed_qty(&self, leg: &LegRef) -> Result<(f64, bool), String> {
        let Some(venue) = self.accounts.get_venue(&leg.account_id) else {
            return Err(format!("账户未连接：{}", leg.account_id));
        };
        match venue.fetch_positions_rest().await {
            Ok(Some(positions)) => {
                let qty = sum_signed_positions(&positions, &leg.symbol)?;
                Ok((qty, true))
            }
            Ok(None) => {
                let qty = self.accounts.position_qty(&leg.account_id, &leg.symbol);
                if !qty.is_finite() {
                    return Err(format!("账户 {} 缓存持仓包含非有限数值", leg.account_id));
                }
                Ok((qty, false))
            }
            Err(err) => Err(format!("REST 查询持仓失败（{}）：{err}", leg.account_id)),
        }
    }
}

fn sum_signed_positions(positions: &[LivePosition], symbol: &str) -> Result<f64, String> {
    let mut total = 0.0f64;
    for pos in positions.iter().filter(|p| p.symbol == symbol) {
        if !pos.qty.is_finite() {
            return Err(format!("交易对 {symbol} 持仓数量非有限值"));
        }
        let q = pos.qty.abs();
        if pos.side.eq_ignore_ascii_case("sell") || pos.side.eq_ignore_ascii_case("short") {
            total -= q;
        } else {
            total += q;
        }
    }
    Ok(total)
}
