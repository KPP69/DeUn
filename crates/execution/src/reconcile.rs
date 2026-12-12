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
/// Consecutive `NotFound` reconcile misses required before marking an open order `Canceled`.
pub const UNKNOWN_OID_STRIKE_THRESHOLD: u32 = 3;
/// Consecutive `NotFound` reconcile misses required before closing a stale `Unresolved` order as `Failed`.
pub const UNRESOLVED_UNKNOWN_OID_STRIKES: u32 = 5;

/// Default stepped short-poll intervals (ms): 0.3s → 0.5s → 0.8s → 1.2s.
pub const RECONCILE_POLL_STEPS_MS: [u64; 4] = [300, 500, 800, 1200];

/// Default stepped active-query intervals (ms) for [`ReconcileEngine::wait_order_settled`].
pub const SETTLE_POLL_STEPS_MS: [u64; 5] = [300, 500, 800, 1200, 1500];

/// Default interval (ms) between consecutive REST snapshots in
/// [`ReconcileEngine::verify_dual_leg_positions_stable`].
pub const DEFAULT_STABLE_CHECK_INTERVAL_MS: u64 = 800;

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
    settle_poll_steps_ms: Vec<u64>,
    stable_check_interval_ms: u64,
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
            settle_poll_steps_ms: SETTLE_POLL_STEPS_MS.to_vec(),
            stable_check_interval_ms: DEFAULT_STABLE_CHECK_INTERVAL_MS,
        }
    }

    /// Override the stepped short-poll schedule (useful for deterministic fast tests).
    pub fn with_poll_steps(mut self, steps_ms: Vec<u64>) -> Self {
        self.poll_steps_ms = steps_ms;
        self
    }

    /// Override the stepped active-query schedule used by [`Self::wait_order_settled`].
    pub fn with_settle_poll_steps(mut self, steps_ms: Vec<u64>) -> Self {
        self.settle_poll_steps_ms = steps_ms;
        self
    }

    /// Override the interval between REST snapshots in [`Self::verify_dual_leg_positions_stable`].
    pub fn with_stable_check_interval_ms(mut self, interval_ms: u64) -> Self {
        self.stable_check_interval_ms = interval_ms;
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
                    if !expect_terminal {
                        return ReconcileOutcome::NotFound;
                    }
                    last = ReconcileOutcome::NotFound;
                }
                ReconcileOutcome::StillUnknown(reason) => {
                    last = ReconcileOutcome::StillUnknown(reason);
                }
            }
        }
        last
    }

    /// Dual-track settlement wait combining real-time 账户 WS events with stepped
    /// active order queries (`300ms -> 500ms -> 800ms -> 1200ms -> 1500ms`).
    ///
    /// - If `initial.status.is_terminal()`, returns immediately with 0 delay.
    /// - Subscribes to `events_tx` BEFORE reading `OrderStore` so no WS event is missed.
    /// - Never exits early on `NotFound` or non-terminal states before `timeout` expires.
    /// - On timeout without a terminal status, marks/keeps the order as `Unresolved`
    ///   (never silently marking `Canceled` or assuming zero fill).
    pub async fn wait_order_settled(
        &self,
        account_id: &str,
        cloid: &str,
        initial: OrderInfo,
        timeout: Duration,
    ) -> OrderInfo {
        if initial.status.is_terminal() {
            return initial;
        }

        // Subscribe BEFORE reading OrderStore to eliminate the check-then-subscribe race.
        let mut rx = self.events_tx.subscribe();
        let mut latest = self.orders.get_by_cloid(cloid).unwrap_or(initial);
        if latest.status.is_terminal() {
            return latest;
        }

        let deadline = tokio::time::Instant::now() + timeout;
        let mut poll_idx = 0usize;
        let mut ws_closed = false;

        let mut next_poll_at = if let Some(&step_ms) = self.settle_poll_steps_ms.first() {
            (tokio::time::Instant::now() + Duration::from_millis(step_ms)).min(deadline)
        } else {
            deadline
        };

        while tokio::time::Instant::now() < deadline {
            tokio::select! {
                ev = rx.recv(), if !ws_closed => {
                    match ev {
                        Ok(ExecutionEvent::OrderUpdated(ord)) => {
                            let matched = ord.client_order_id == cloid
                                || (!latest.order_id.is_empty()
                                    && ord.order_id == latest.order_id
                                    && ord.account_id == account_id);
                            if matched {
                                latest = self.orders.get_by_cloid(cloid).unwrap_or(*ord);
                                if latest.status.is_terminal() {
                                    return latest;
                                }
                            }
                        }
                        Ok(ExecutionEvent::FillApplied { trade, order }) => {
                            let order_matched = order.as_ref().is_some_and(|o| {
                                o.client_order_id == cloid
                                    || (!latest.order_id.is_empty()
                                        && o.order_id == latest.order_id
                                        && o.account_id == account_id)
                            });
                            let trade_matched = !latest.order_id.is_empty()
                                && trade.order_id == latest.order_id
                                && trade.account_id == account_id;
                            if order_matched || trade_matched {
                                if let Some(cur) = self.orders.get_by_cloid(cloid) {
                                    latest = cur;
                                } else if let Some(ord) = order {
                                    latest = *ord;
                                }
                                if latest.status.is_terminal() {
                                    return latest;
                                }
                            }
                        }
                        Ok(_) => {}
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            if let Some(cur) = self.orders.get_by_cloid(cloid) {
                                latest = cur;
                                if latest.status.is_terminal() {
                                    return latest;
                                }
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            ws_closed = true;
                        }
                    }
                }
                _ = tokio::time::sleep_until(next_poll_at) => {
                    if let Some(cur) = self.orders.get_by_cloid(cloid) {
                        latest = cur;
                        if latest.status.is_terminal() {
                            return latest;
                        }
                    }

                    let now_inst = tokio::time::Instant::now();
                    if now_inst >= deadline {
                        break;
                    }

                    if poll_idx < self.settle_poll_steps_ms.len() {
                        poll_idx += 1;
                        let remaining = deadline.saturating_duration_since(now_inst);
                        if !remaining.is_zero()
                            && let Ok(ReconcileOutcome::Resolved(info)) = tokio::time::timeout(
                                remaining,
                                self.reconcile_cloid(account_id, cloid),
                            )
                            .await
                        {
                            latest = *info;
                            if latest.status.is_terminal() {
                                return latest;
                            }
                        }
                        // NotFound / StillUnknown / non-terminal: keep waiting until deadline.
                        if let Some(&step_ms) = self.settle_poll_steps_ms.get(poll_idx) {
                            next_poll_at = (tokio::time::Instant::now()
                                + Duration::from_millis(step_ms))
                            .min(deadline);
                        } else {
                            next_poll_at = deadline;
                        }
                    } else {
                        break;
                    }
                }
            }
        }

        // Final check in case a terminal update landed right at the deadline.
        if let Some(cur) = self.orders.get_by_cloid(cloid) {
            if cur.status.is_terminal() {
                return cur;
            }
            latest = cur;
        }

        let ts = now_ms();
        match self.orders.transition(
            cloid,
            OrderStatus::Unresolved,
            Some("等待订单结清超时，保持未确认态交由对账跟进".to_string()),
            ts,
        ) {
            Ok(updated) => {
                let _ = self
                    .events_tx
                    .send(ExecutionEvent::OrderUpdated(Box::new(updated.clone())));
                updated
            }
            Err(_) => {
                if let Some(cur) = self.orders.get_by_cloid(cloid) {
                    return cur;
                }
                latest.status = OrderStatus::Unresolved;
                latest.updated_at = ts;
                latest
            }
        }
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
                    // 3-strike protection: avoid prematurely canceling orders during transient
                    // venue API indexing delays; require 3 consecutive NotFound confirmations.
                    let strikes = self.orders.record_missing_strike(&local.client_order_id);
                    if strikes >= UNKNOWN_OID_STRIKE_THRESHOLD {
                        self.orders.clear_missing_strike(&local.client_order_id);
                        if let Ok(updated) = self.orders.transition(
                            &local.client_order_id,
                            OrderStatus::Canceled,
                            Some("对账连续 3 次确认已不在挂单簿".to_string()),
                            now,
                        ) {
                            let _ = self
                                .events_tx
                                .send(ExecutionEvent::OrderUpdated(Box::new(updated)));
                            reconciled += 1;
                        }
                    } else {
                        tracing::debug!(
                            account_id = %account_id,
                            cloid = %local.client_order_id,
                            strikes,
                            "open order missing on reconcile pass; waiting for 3-strike confirmation"
                        );
                    }
                }
                ReconcileOutcome::StillUnknown(_) => {}
            }
        }
        Ok(reconciled)
    }

    /// Scan and reconcile all `Unresolved` orders older than `min_age_ms`.
    ///
    /// - `Resolved(_)`: clears consecutive `NotFound` strikes and increments count.
    /// - `NotFound`: increments consecutive strikes; after [`UNRESOLVED_UNKNOWN_OID_STRIKES`] (5)
    ///   consecutive misses, transitions the order to terminal `Failed` with a manual-check note.
    /// - `StillUnknown(_)`: keeps `Unresolved` without incrementing strikes.
    pub async fn reconcile_stale_unresolved(&self, min_age_ms: i64) -> usize {
        let stale = self.orders.unresolved_older_than(min_age_ms, now_ms());
        let mut resolved = 0usize;
        for order in stale {
            match self
                .reconcile_cloid(&order.account_id, &order.client_order_id)
                .await
            {
                ReconcileOutcome::Resolved(_) => {
                    self.orders.clear_unresolved_strike(&order.client_order_id);
                    resolved += 1;
                }
                ReconcileOutcome::NotFound => {
                    let strikes = self
                        .orders
                        .record_unresolved_strike(&order.client_order_id);
                    if strikes >= UNRESOLVED_UNKNOWN_OID_STRIKES {
                        self.orders.clear_unresolved_strike(&order.client_order_id);
                        if let Ok(updated) = self.orders.transition(
                            &order.client_order_id,
                            OrderStatus::Failed,
                            Some("多次查询仍无此单，请人工核对".to_string()),
                            now_ms(),
                        ) {
                            let _ = self
                                .events_tx
                                .send(ExecutionEvent::OrderUpdated(Box::new(updated)));
                            resolved += 1;
                        }
                    } else {
                        tracing::debug!(
                            account_id = %order.account_id,
                            cloid = %order.client_order_id,
                            strikes,
                            "unresolved order NotFound on reconcile pass; waiting for 5-strike closure"
                        );
                    }
                }
                ReconcileOutcome::StillUnknown(_) => {}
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
        self.verify_dual_leg_positions_rest_with_raw(leg_a, leg_b, tolerance)
            .await
            .0
    }

    async fn verify_dual_leg_positions_rest_with_raw(
        &self,
        leg_a: &LegRef,
        leg_b: &LegRef,
        tolerance: f64,
    ) -> (
        DualLegPositionCheck,
        Option<Vec<LivePosition>>,
        Option<Vec<LivePosition>>,
    ) {
        let res_a = self.fetch_leg_signed_qty(leg_a).await;
        let res_b = self.fetch_leg_signed_qty(leg_b).await;

        match (res_a, res_b) {
            (Ok((qty_a, used_rest_a, raw_a)), Ok((qty_b, used_rest_b, raw_b))) => {
                if !qty_a.is_finite() || !qty_b.is_finite() {
                    return (
                        DualLegPositionCheck {
                            qty_a: 0.0,
                            qty_b: 0.0,
                            net_delta: f64::NAN,
                            matched: false,
                            used_rest_a,
                            used_rest_b,
                            error: Some("持仓数量包含非有限数值（NaN/Inf）".to_string()),
                        },
                        None,
                        None,
                    );
                }
                let net_delta = qty_a + qty_b;
                let tol = if tolerance.is_finite() && tolerance >= 0.0 {
                    tolerance
                } else {
                    1e-9
                };
                (
                    DualLegPositionCheck {
                        qty_a,
                        qty_b,
                        net_delta,
                        matched: net_delta.abs() <= tol,
                        used_rest_a,
                        used_rest_b,
                        error: None,
                    },
                    raw_a,
                    raw_b,
                )
            }
            (Err(e), _) | (_, Err(e)) => (
                DualLegPositionCheck {
                    qty_a: 0.0,
                    qty_b: 0.0,
                    net_delta: 0.0,
                    matched: false,
                    used_rest_a: false,
                    used_rest_b: false,
                    error: Some(e),
                },
                None,
                None,
            ),
        }
    }

    /// Dual-leg REST position verification with post-trade grace period and stability confirmation.
    ///
    /// - If `now_ms() - last_trade_ts_ms < grace_ms`, sleeps for the remaining grace window.
    /// - Takes 2 consecutive REST snapshots separated by `stable_check_interval_ms` (default 800ms);
    ///   if the first fails, returns the error immediately.
    /// - If both `qty_a` and `qty_b` stabilize within `tolerance.max(1e-9)`, syncs authoritative
    ///   REST positions back into `AccountManager` and returns snapshot #2; otherwise performs at
    ///   most 1 additional confirmation snapshot, syncs on success, and returns the latest.
    pub async fn verify_dual_leg_positions_stable(
        &self,
        leg_a: &LegRef,
        leg_b: &LegRef,
        tolerance: f64,
        last_trade_ts_ms: i64,
        grace_ms: i64,
    ) -> DualLegPositionCheck {
        if grace_ms > 0 && last_trade_ts_ms > 0 {
            let elapsed = now_ms().saturating_sub(last_trade_ts_ms);
            if elapsed < grace_ms {
                let wait_ms = (grace_ms - elapsed) as u64;
                tokio::time::sleep(Duration::from_millis(wait_ms)).await;
            }
        }

        let (first, _, _) = self
            .verify_dual_leg_positions_rest_with_raw(leg_a, leg_b, tolerance)
            .await;
        if first.error.is_some() {
            return first;
        }

        if self.stable_check_interval_ms > 0 {
            tokio::time::sleep(Duration::from_millis(self.stable_check_interval_ms)).await;
        }

        let (second, raw_a2, raw_b2) = self
            .verify_dual_leg_positions_rest_with_raw(leg_a, leg_b, tolerance)
            .await;
        if second.error.is_some() {
            return second;
        }

        let stable_tol = if tolerance.is_finite() && tolerance >= 0.0 {
            tolerance.max(1e-9)
        } else {
            1e-9
        };
        if (second.qty_a - first.qty_a).abs() <= stable_tol
            && (second.qty_b - first.qty_b).abs() <= stable_tol
        {
            if second.used_rest_a
                && let Some(pos_a) = raw_a2
            {
                self.accounts
                    .sync_positions_from_rest(&leg_a.account_id, pos_a);
            }
            if second.used_rest_b
                && let Some(pos_b) = raw_b2
            {
                self.accounts
                    .sync_positions_from_rest(&leg_b.account_id, pos_b);
            }
            return second;
        }

        // Still settling: do at most 1 final confirmation snapshot.
        if self.stable_check_interval_ms > 0 {
            tokio::time::sleep(Duration::from_millis(self.stable_check_interval_ms)).await;
        }
        let (third, raw_a3, raw_b3) = self
            .verify_dual_leg_positions_rest_with_raw(leg_a, leg_b, tolerance)
            .await;
        if third.error.is_none() {
            if third.used_rest_a
                && let Some(pos_a) = raw_a3
            {
                self.accounts
                    .sync_positions_from_rest(&leg_a.account_id, pos_a);
            }
            if third.used_rest_b
                && let Some(pos_b) = raw_b3
            {
                self.accounts
                    .sync_positions_from_rest(&leg_b.account_id, pos_b);
            }
        }
        third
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

    /// Spawn an adaptive periodic background reconciliation loop that polls
    /// degraded accounts at `degraded_interval` (e.g. 5s) and healthy accounts
    /// at `healthy_interval` (e.g. 20s) on a 1s base clock.
    pub fn spawn_adaptive_periodic(
        self: &Arc<Self>,
        healthy_interval: Duration,
        degraded_interval: Duration,
    ) -> JoinHandle<()> {
        let engine = Arc::clone(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last_reconciled: std::collections::HashMap<String, tokio::time::Instant> =
                std::collections::HashMap::new();
            let mut last_stale_scan: Option<tokio::time::Instant> = None;

            loop {
                ticker.tick().await;
                let now = tokio::time::Instant::now();
                let connected = engine.accounts.connected_account_ids();
                let connected_set: HashSet<&str> =
                    connected.iter().map(String::as_str).collect();
                last_reconciled.retain(|acc, _| connected_set.contains(acc.as_str()));

                let mut any_degraded = false;
                for account_id in &connected {
                    let degraded = engine.accounts.is_ws_degraded(account_id);
                    if degraded {
                        any_degraded = true;
                    }
                    let cadence = if degraded {
                        degraded_interval
                    } else {
                        healthy_interval
                    };
                    let due = last_reconciled
                        .get(account_id)
                        .is_none_or(|prev| now.duration_since(*prev) >= cadence);
                    if due {
                        last_reconciled.insert(account_id.clone(), now);
                        if let Err(err) = engine.reconcile_account_open_orders(account_id).await {
                            tracing::debug!(
                                account_id = %account_id,
                                err = %err,
                                "adaptive periodic open-order reconcile skipped"
                            );
                        }
                    }
                }

                let stale_cadence = if any_degraded {
                    degraded_interval
                } else {
                    healthy_interval
                };
                if last_stale_scan.is_none_or(|prev| now.duration_since(prev) >= stale_cadence) {
                    last_stale_scan = Some(now);
                    let _ = engine
                        .reconcile_stale_unresolved(DEFAULT_UNRESOLVED_AGE_MS)
                        .await;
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

    async fn fetch_leg_signed_qty(
        &self,
        leg: &LegRef,
    ) -> Result<(f64, bool, Option<Vec<LivePosition>>), String> {
        let Some(venue) = self.accounts.get_venue(&leg.account_id) else {
            return Err(format!("账户未连接：{}", leg.account_id));
        };
        match venue.fetch_positions_rest().await {
            Ok(Some(positions)) => {
                let qty = sum_signed_positions(&positions, &leg.symbol)?;
                Ok((qty, true, Some(positions)))
            }
            Ok(None) => {
                let qty = self.accounts.position_qty(&leg.account_id, &leg.symbol);
                if !qty.is_finite() {
                    return Err(format!("账户 {} 缓存持仓包含非有限数值", leg.account_id));
                }
                Ok((qty, false, None))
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

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use deun_core::{Order, OrderRequest, PrivateVenue, TradeInfo, VenueResult};
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::broadcast;

    struct ReconcileMockVenue {
        id: String,
        cloid_responses: Mutex<VecDeque<VenueResult<OrderInfo>>>,
        position_snapshots: Mutex<VecDeque<VenueResult<Option<Vec<LivePosition>>>>>,
        query_count: AtomicUsize,
        pos_query_count: AtomicUsize,
    }

    impl ReconcileMockVenue {
        fn new(id: &str) -> Self {
            Self {
                id: id.into(),
                cloid_responses: Mutex::new(VecDeque::new()),
                position_snapshots: Mutex::new(VecDeque::new()),
                query_count: AtomicUsize::new(0),
                pos_query_count: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl PrivateVenue for ReconcileMockVenue {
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
            Ok(vec![])
        }
        async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
            Err(VenueError::Unsupported("mock"))
        }
        async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
            Ok(())
        }
        async fn query_order_by_cloid(&self, _account_id: &str, _cloid: &str) -> VenueResult<OrderInfo> {
            self.query_count.fetch_add(1, Ordering::SeqCst);
            let mut q = self.cloid_responses.lock().unwrap();
            q.pop_front().unwrap_or_else(|| {
                Err(VenueError::rejected_with(
                    None,
                    RejectReason::OrderNotFound,
                    UNKNOWN_OID,
                ))
            })
        }
        async fn query_order_by_oid(&self, _account_id: &str, _oid: u64) -> VenueResult<OrderInfo> {
            Err(VenueError::rejected_with(None, 
                RejectReason::OrderNotFound,
                UNKNOWN_OID,
            ))
        }
        async fn query_fills(&self, _account_id: &str, _order_id: &str) -> VenueResult<Vec<TradeInfo>> {
            Ok(vec![])
        }
        async fn fetch_positions_rest(&self) -> VenueResult<Option<Vec<LivePosition>>> {
            self.pos_query_count.fetch_add(1, Ordering::SeqCst);
            let mut q = self.position_snapshots.lock().unwrap();
            q.pop_front().unwrap_or_else(|| Ok(Some(vec![])))
        }
        async fn run(&self) {}
    }

    fn sample_order(cloid: &str, status: OrderStatus, filled: f64) -> OrderInfo {
        OrderInfo {
            order_id: "oid-1".to_string(),
            client_order_id: cloid.to_string(),
            exchange_id: "lighter".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "ioc".to_string(),
            status,
            price: Some(50_000.0),
            quantity: 1.0,
            filled_quantity: filled,
            remaining_quantity: (1.0 - filled).max(0.0),
            average_fill_price: if filled > 0.0 { Some(50_000.0) } else { None },
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "strategy".to_string(),
            created_at: 1_700_000_000_000,
            updated_at: 1_700_000_000_000,
        }
    }

    #[tokio::test]
    async fn wait_order_settled_returns_immediately_on_terminal_initial() {
        let (tx, _) = broadcast::channel(32);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));
        let reconcile = ReconcileEngine::new(accounts, orders, tx);

        let initial = sample_order("c-term", OrderStatus::Filled, 1.0);
        let start = tokio::time::Instant::now();
        let settled = reconcile
            .wait_order_settled("acc-1", "c-term", initial.clone(), Duration::from_secs(5))
            .await;
        assert_eq!(settled.status, OrderStatus::Filled);
        assert!(start.elapsed() < Duration::from_millis(50));
    }

    #[tokio::test]
    async fn wait_order_settled_wakes_immediately_on_ws_order_updated() {
        let (tx, _) = broadcast::channel(32);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));
        let reconcile = Arc::new(
            ReconcileEngine::new(accounts, Arc::clone(&orders), tx.clone())
                .with_settle_poll_steps(vec![500, 500]),
        );

        let initial = sample_order("c-ws", OrderStatus::Submitted, 0.0);
        orders.insert_pending(initial.clone()).unwrap();

        let tx_clone = tx.clone();
        let orders_clone = Arc::clone(&orders);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            let filled = sample_order("c-ws", OrderStatus::Filled, 1.0);
            let merged = orders_clone.apply_venue_order_info(&filled);
            let _ = tx_clone.send(ExecutionEvent::OrderUpdated(Box::new(merged)));
        });

        let start = tokio::time::Instant::now();
        let settled = reconcile
            .wait_order_settled("acc-1", "c-ws", initial, Duration::from_secs(2))
            .await;
        assert_eq!(settled.status, OrderStatus::Filled);
        assert!((settled.filled_quantity - 1.0).abs() < 1e-9);
        assert!(
            start.elapsed() < Duration::from_millis(250),
            "WS push should wake before first 500ms active poll"
        );
    }

    #[tokio::test]
    async fn wait_order_settled_falls_back_to_active_poll_and_ignores_early_not_found() {
        let (tx, _) = broadcast::channel(32);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));
        let venue = Arc::new(ReconcileMockVenue::new("lighter"));
        {
            let mut q = venue.cloid_responses.lock().unwrap();
            // Poll 1: NotFound (must NOT exit early!)
            q.push_back(Err(VenueError::rejected_with(None, 
                RejectReason::OrderNotFound,
                UNKNOWN_OID,
            )));
            // Poll 2: still Open with 0 fill (must NOT exit early!)
            q.push_back(Ok(sample_order("c-poll", OrderStatus::Open, 0.0)));
            // Poll 3: Filled!
            q.push_back(Ok(sample_order("c-poll", OrderStatus::Filled, 1.0)));
        }
        accounts
            .register_venue("acc-1".into(), "lighter".into(), venue.clone(), false)
            .await
            .unwrap();

        let reconcile = ReconcileEngine::new(accounts, Arc::clone(&orders), tx)
            .with_settle_poll_steps(vec![15, 15, 15, 15]);

        let initial = sample_order("c-poll", OrderStatus::Submitted, 0.0);
        orders.insert_pending(initial.clone()).unwrap();

        let settled = reconcile
            .wait_order_settled("acc-1", "c-poll", initial, Duration::from_secs(1))
            .await;
        assert_eq!(settled.status, OrderStatus::Filled);
        assert!((settled.filled_quantity - 1.0).abs() < 1e-9);
        assert_eq!(venue.query_count.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn wait_order_settled_marks_unresolved_on_timeout_never_canceled() {
        let (tx, _) = broadcast::channel(32);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));
        let venue = Arc::new(ReconcileMockVenue::new("lighter"));
        accounts
            .register_venue("acc-1".into(), "lighter".into(), venue.clone(), false)
            .await
            .unwrap();

        let reconcile = ReconcileEngine::new(accounts, Arc::clone(&orders), tx)
            .with_settle_poll_steps(vec![15, 15, 15]);

        let initial = sample_order("c-timeout", OrderStatus::Submitted, 0.0);
        orders.insert_pending(initial.clone()).unwrap();

        let settled = reconcile
            .wait_order_settled("acc-1", "c-timeout", initial, Duration::from_millis(80))
            .await;
        assert_eq!(settled.status, OrderStatus::Unresolved);
        assert_ne!(settled.status, OrderStatus::Canceled);
        assert_eq!(
            orders.get_by_cloid("c-timeout").unwrap().status,
            OrderStatus::Unresolved
        );
    }

    #[tokio::test]
    async fn poll_until_resolved_expect_terminal_continues_after_first_not_found() {
        let (tx, _) = broadcast::channel(32);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));
        let venue = Arc::new(ReconcileMockVenue::new("lighter"));
        {
            let mut q = venue.cloid_responses.lock().unwrap();
            q.push_back(Err(VenueError::rejected_with(None, 
                RejectReason::OrderNotFound,
                UNKNOWN_OID,
            )));
            q.push_back(Ok(sample_order("c-ntf", OrderStatus::Filled, 1.0)));
        }
        accounts
            .register_venue("acc-1".into(), "lighter".into(), venue.clone(), false)
            .await
            .unwrap();

        let reconcile = ReconcileEngine::new(accounts, Arc::clone(&orders), tx)
            .with_poll_steps(vec![5, 5, 5]);
        orders
            .insert_pending(sample_order("c-ntf", OrderStatus::Submitted, 0.0))
            .unwrap();

        let outcome = reconcile.poll_until_resolved("acc-1", "c-ntf", true).await;
        match outcome {
            ReconcileOutcome::Resolved(info) => assert_eq!(info.status, OrderStatus::Filled),
            other => panic!("expected Resolved(Filled), got {other:?}"),
        }
        assert_eq!(venue.query_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn verify_dual_leg_positions_stable_waits_grace_and_rechecks_when_changing() {
        let (tx, _) = broadcast::channel(32);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));

        let venue_a = Arc::new(ReconcileMockVenue::new("hyperliquid"));
        let venue_b = Arc::new(ReconcileMockVenue::new("lighter"));

        let mk_pos = |side: &str, qty: f64| LivePosition {
            symbol: "BTC".into(),
            side: side.into(),
            qty,
            entry_price: 50_000.0,
            mark_price: 50_000.0,
            unrealized_pnl: 0.0,
        };
        {
            let mut qa = venue_a.position_snapshots.lock().unwrap();
            qa.push_back(Ok(Some(vec![mk_pos("long", 1.0)])));
            qa.push_back(Ok(Some(vec![mk_pos("long", 1.0)])));
            qa.push_back(Ok(Some(vec![mk_pos("long", 1.0)])));
        }
        {
            let mut qb = venue_b.position_snapshots.lock().unwrap();
            // Snapshot 1: lagged 0.0 on Lighter; Snapshot 2: updated -1.0; Snapshot 3: stable -1.0.
            qb.push_back(Ok(Some(vec![])));
            qb.push_back(Ok(Some(vec![mk_pos("short", 1.0)])));
            qb.push_back(Ok(Some(vec![mk_pos("short", 1.0)])));
        }
        accounts
            .register_venue("acc-a".into(), "hyperliquid".into(), venue_a.clone(), false)
            .await
            .unwrap();
        accounts
            .register_venue("acc-b".into(), "lighter".into(), venue_b.clone(), false)
            .await
            .unwrap();

        let reconcile = ReconcileEngine::new(accounts, orders, tx)
            .with_stable_check_interval_ms(15);

        let leg_a = LegRef {
            account_id: "acc-a".into(),
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
        };
        let leg_b = LegRef {
            account_id: "acc-b".into(),
            exchange_id: "lighter".into(),
            symbol: "BTC".into(),
        };

        let trade_ts = now_ms();
        let start = tokio::time::Instant::now();
        let chk = reconcile
            .verify_dual_leg_positions_stable(&leg_a, &leg_b, 1e-6, trade_ts, 40)
            .await;

        assert!(start.elapsed() >= Duration::from_millis(35), "must respect grace_ms");
        assert!(chk.error.is_none());
        assert!(chk.matched);
        assert!((chk.qty_a - 1.0).abs() < 1e-9);
        assert!((chk.qty_b + 1.0).abs() < 1e-9);
        // Changed between snapshot 1 and 2 -> performed 3rd confirmation snapshot.
        assert_eq!(venue_b.pos_query_count.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn three_strike_protection_requires_three_consecutive_not_found_passes() {
        let (tx, _) = broadcast::channel(32);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));
        let venue = Arc::new(ReconcileMockVenue::new("lighter"));
        accounts
            .register_venue(
                "acc-1".into(),
                "lighter".into(),
                Arc::clone(&venue) as Arc<dyn PrivateVenue>,
                false,
            )
            .await
            .unwrap();
        let reconcile = ReconcileEngine::new(accounts, Arc::clone(&orders), tx);

        // Insert an Open order that is NOT returned by get_open_orders and returns OrderNotFound on query.
        let open_ord = sample_order("c-3strike", OrderStatus::Open, 0.0);
        orders.insert_pending(open_ord).unwrap();

        // Pass 1 -> strike 1, still Open
        let r1 = reconcile.reconcile_account_open_orders("acc-1").await.unwrap();
        assert_eq!(r1, 0);
        assert_eq!(orders.get_by_cloid("c-3strike").unwrap().status, OrderStatus::Open);

        // Pass 2 -> strike 2, still Open
        let r2 = reconcile.reconcile_account_open_orders("acc-1").await.unwrap();
        assert_eq!(r2, 0);
        assert_eq!(orders.get_by_cloid("c-3strike").unwrap().status, OrderStatus::Open);

        // Pass 3 -> strike 3, transitions to Canceled with 3-strike reason
        let r3 = reconcile.reconcile_account_open_orders("acc-1").await.unwrap();
        assert_eq!(r3, 1);
        let final_ord = orders.get_by_cloid("c-3strike").unwrap();
        assert_eq!(final_ord.status, OrderStatus::Canceled);
        assert_eq!(
            final_ord.error.as_deref(),
            Some("对账连续 3 次确认已不在挂单簿")
        );
    }

    #[tokio::test]
    async fn three_strike_counter_resets_when_order_update_arrives() {
        let (tx, _) = broadcast::channel(32);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));
        let venue = Arc::new(ReconcileMockVenue::new("lighter"));
        accounts
            .register_venue(
                "acc-1".into(),
                "lighter".into(),
                Arc::clone(&venue) as Arc<dyn PrivateVenue>,
                false,
            )
            .await
            .unwrap();
        let reconcile = ReconcileEngine::new(accounts, Arc::clone(&orders), tx);

        let open_ord = sample_order("c-reset", OrderStatus::Open, 0.0);
        orders.insert_pending(open_ord).unwrap();

        // 2 misses -> still Open
        reconcile.reconcile_account_open_orders("acc-1").await.unwrap();
        reconcile.reconcile_account_open_orders("acc-1").await.unwrap();
        assert_eq!(orders.get_by_cloid("c-reset").unwrap().status, OrderStatus::Open);

        // Simulate WS/REST order update arriving -> resets strike counter to 0
        orders.upsert_from_venue_order(&Order {
            order_id: "oid-1".into(),
            client_order_id: "c-reset".into(),
            exchange_id: "lighter".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            quantity: 1.0,
            price: Some(50_000.0),
            status: OrderStatus::Open,
            ts: now_ms(),
            trigger_px: None,
            tpsl: None,
            filled_quantity: 0.0,
            average_fill_price: None,
        });

        // Next 2 misses must STILL keep order Open (reset worked)
        reconcile.reconcile_account_open_orders("acc-1").await.unwrap();
        reconcile.reconcile_account_open_orders("acc-1").await.unwrap();
        assert_eq!(orders.get_by_cloid("c-reset").unwrap().status, OrderStatus::Open);
    }

    #[tokio::test]
    async fn unresolved_5_strikes_transitions_to_failed_and_unblocks_symbol() {
        let (tx, _rx) = tokio::sync::broadcast::channel(32);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));
        let venue = Arc::new(ReconcileMockVenue::new("hyperliquid"));
        accounts
            .register_venue("acc-1".into(), "hyperliquid".into(), venue, false)
            .await
            .unwrap();

        let pending = OrderInfo {
            order_id: String::new(),
            client_order_id: "cloid-5strike".into(),
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            status: OrderStatus::Pending,
            price: Some(90000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            remaining_quantity: 0.1,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "strategy".into(),
            created_at: 1,
            updated_at: 1,
        };
        orders.insert_pending(pending).unwrap();
        orders
            .transition("cloid-5strike", OrderStatus::Submitted, None, 2)
            .unwrap();
        orders
            .transition("cloid-5strike", OrderStatus::Unresolved, Some("timeout".into()), 3)
            .unwrap();

        let eng = ReconcileEngine::new(accounts, Arc::clone(&orders), tx);
        for _ in 0..4 {
            assert_eq!(eng.reconcile_stale_unresolved(0).await, 0);
            assert!(orders.has_unresolved_for("acc-1", "BTC"));
        }
        // 5th consecutive NotFound closes it as Failed.
        assert_eq!(eng.reconcile_stale_unresolved(0).await, 1);
        assert!(!orders.has_unresolved_for("acc-1", "BTC"));
        let final_ord = orders.get_by_cloid("cloid-5strike").unwrap();
        assert_eq!(final_ord.status, OrderStatus::Failed);
        assert!(final_ord.error.unwrap_or_default().contains("多次查询仍无此单"));
    }

    #[tokio::test]
    async fn verify_dual_leg_positions_stable_syncs_rest_positions_back_to_account_cache() {
        let (tx, _rx) = broadcast::channel(32);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));
        let va = Arc::new(ReconcileMockVenue::new("hyperliquid"));
        let vb = Arc::new(ReconcileMockVenue::new("lighter"));

        let pos_a = LivePosition {
            symbol: "BTC".into(),
            side: "long".into(),
            qty: 0.5,
            entry_price: 90000.0,
            mark_price: 90000.0,
            unrealized_pnl: 0.0,
        };
        let pos_b = LivePosition {
            symbol: "BTC".into(),
            side: "short".into(),
            qty: 0.5,
            entry_price: 90000.0,
            mark_price: 90000.0,
            unrealized_pnl: 0.0,
        };
        {
            let mut qa = va.position_snapshots.lock().unwrap();
            qa.push_back(Ok(Some(vec![pos_a.clone()])));
            qa.push_back(Ok(Some(vec![pos_a.clone()])));
        }
        {
            let mut qb = vb.position_snapshots.lock().unwrap();
            qb.push_back(Ok(Some(vec![pos_b.clone()])));
            qb.push_back(Ok(Some(vec![pos_b.clone()])));
        }

        accounts
            .register_venue(
                "acc-a".into(),
                "hyperliquid".into(),
                Arc::clone(&va) as Arc<dyn PrivateVenue>,
                false,
            )
            .await
            .unwrap();
        accounts
            .register_venue(
                "acc-b".into(),
                "lighter".into(),
                Arc::clone(&vb) as Arc<dyn PrivateVenue>,
                false,
            )
            .await
            .unwrap();

        // Simulate WS flash-0 on acc-a (local cache has empty positions) while acc-b has -0.5.
        let ptx = accounts.private_event_tx();
        let _ = ptx.send(deun_core::PrivateEvent::AccountUpdated(
            deun_core::AccountLive {
                account_id: "acc-a".into(),
                adapter_id: "hyperliquid".into(),
                wallet_key: None,
                status: "connected".into(),
                latency_ms: Some(10),
                equity_usd: 10000.0,
                available_usd: Some(7500.0),
                pnl_usd: Some(0.0),
                currency: "USDC".into(),
                positions: vec![],
                error: None,
                source: "ws".into(),
                degraded: false,
                ts: now_ms(),
            },
        ));
        let _ = ptx.send(deun_core::PrivateEvent::AccountUpdated(
            deun_core::AccountLive {
                account_id: "acc-b".into(),
                adapter_id: "lighter".into(),
                wallet_key: None,
                status: "connected".into(),
                latency_ms: Some(10),
                equity_usd: 10000.0,
                available_usd: Some(7500.0),
                pnl_usd: Some(0.0),
                currency: "USDC".into(),
                positions: vec![pos_b.clone()],
                error: None,
                source: "ws".into(),
                degraded: false,
                ts: now_ms(),
            },
        ));
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(accounts.position_qty("acc-a", "BTC"), 0.0);

        let eng = ReconcileEngine::new(Arc::clone(&accounts), orders, tx)
            .with_stable_check_interval_ms(0);
        let leg_a = LegRef {
            account_id: "acc-a".into(),
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
        };
        let leg_b = LegRef {
            account_id: "acc-b".into(),
            exchange_id: "lighter".into(),
            symbol: "BTC".into(),
        };

        let check = eng
            .verify_dual_leg_positions_stable(&leg_a, &leg_b, 1e-4, 0, 0)
            .await;
        assert!(check.error.is_none());
        assert!(check.matched);
        assert!(check.used_rest_a && check.used_rest_b);
        // Flash-0 local cache on acc-a must be repaired to +0.5 while preserving available_usd.
        assert!((accounts.position_qty("acc-a", "BTC") - 0.5).abs() < 1e-12);
        assert!((accounts.position_qty("acc-b", "BTC") + 0.5).abs() < 1e-12);
        assert_eq!(
            accounts.get_live("acc-a").and_then(|l| l.available_usd),
            Some(7500.0)
        );
    }
}
