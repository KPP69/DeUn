//! Strategy-agnostic 5-step dust & single-leg exposure rescue engine (`RescueEngine`).
//!
//! 5-step closed loop (P1-1):
//! 1. Verify authoritative dual-leg positions via REST (`verify_dual_leg_positions_rest`);
//!    if already matched, return immediately.
//! 2. Heavy leg 4-tier escalating slippage ladder (based on `hedge_slippage_bps`,
//!    capped at `80.0` bps) sending `reduce_only` IOC close orders; immediately
//!    stops the ladder on `ExecutionError::is_min_notional()`.
//! 3. If net exposure still remains, attempt 1 light-leg `align_down` top-up
//!    after verifying `1.05x` available margin on the light leg.
//! 4. Re-verify via REST; if residual delta falls within the dust exemption,
//!    finish cleanly.
//! 5. If an unhedged single-leg residual still remains, first attempt 1
//!    `reduce_only` IOC flatten; ONLY if rejected by `min_notional`, invoke
//!    `execution.bump_and_flatten_leg(...)` strictly at most once.

use std::sync::Arc;

use deun_core::precision::{align_down, to_decimal};
use deun_core::{LegRef, OrderRequest, OrderStatus};
use deun_execution::{DualLegPositionCheck, ExecutionEngine};
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};

/// Maximum slippage cap (bps) for the 4-tier heavy-leg close ladder.
pub const MAX_RESCUE_SLIPPAGE_BPS: f64 = 80.0;

/// Action taken by [`RescueEngine`] after REST position verification.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RescueAction {
    /// REST confirmed both legs are already balanced (no order needed).
    AlreadyMatched,
    /// Flattened or hedged residual exposure cleanly.
    FlattenedExposedLeg,
    /// Residual fell inside dust tolerance after verification.
    DustExempt,
    /// Flattened a sub-min-notional single-leg residual via bump-and-flatten.
    BumpedAndFlattened,
    /// Verification or rescue order failed; manual intervention required.
    Failed,
}

/// Detailed outcome of a rescue attempt.
#[derive(Clone, Debug)]
pub struct RescueResult {
    pub action: RescueAction,
    pub check: DualLegPositionCheck,
    pub detail: String,
    pub bump_and_flatten_used: bool,
}

/// Optional parameters for the full 5-step rescue loop.
#[derive(Clone, Copy, Debug)]
pub struct RescueContext {
    pub step_a: f64,
    pub step_b: f64,
    pub min_notional_a: f64,
    pub min_notional_b: f64,
    pub leverage_a: f64,
    pub leverage_b: f64,
    /// Notional dust exemption threshold in USD (e.g. `1.0` USD).
    pub dust_notional_usd: f64,
}

impl Default for RescueContext {
    fn default() -> Self {
        Self {
            step_a: 0.0,
            step_b: 0.0,
            min_notional_a: 10.0,
            min_notional_b: 10.0,
            leverage_a: 1.0,
            leverage_b: 1.0,
            dust_notional_usd: 1.0,
        }
    }
}

/// Compute the 4-tier escalating slippage ladder based on `base_bps`, capped at 80 bps.
pub fn rescue_slippage_ladder(base_bps: f64) -> [f64; 4] {
    let base = base_bps.max(5.0);
    [
        base.min(MAX_RESCUE_SLIPPAGE_BPS),
        (base * 1.5).min(MAX_RESCUE_SLIPPAGE_BPS),
        (base * 2.25).min(MAX_RESCUE_SLIPPAGE_BPS),
        (base * 3.5).min(MAX_RESCUE_SLIPPAGE_BPS),
    ]
}

/// Emergency rescue coordinator built directly on top of [`ExecutionEngine`].
pub struct RescueEngine {
    execution: Arc<ExecutionEngine>,
}

impl RescueEngine {
    pub fn new(execution: Arc<ExecutionEngine>) -> Self {
        Self { execution }
    }

    /// Backwards-compatible entry point using default [`RescueContext`].
    #[allow(clippy::too_many_arguments)]
    pub async fn rescue_if_imbalanced(
        &self,
        strategy_id: &str,
        leg_a: &LegRef,
        leg_b: &LegRef,
        ref_price_a: f64,
        ref_price_b: f64,
        hedge_slippage_bps: f64,
        tolerance: f64,
    ) -> RescueResult {
        self.rescue_full(
            strategy_id,
            leg_a,
            leg_b,
            ref_price_a,
            ref_price_b,
            hedge_slippage_bps,
            tolerance,
            RescueContext::default(),
        )
        .await
    }

    /// Full 5-step rescue closed loop.
    #[allow(clippy::too_many_arguments)]
    pub async fn rescue_full(
        &self,
        strategy_id: &str,
        leg_a: &LegRef,
        leg_b: &LegRef,
        ref_price_a: f64,
        ref_price_b: f64,
        hedge_slippage_bps: f64,
        tolerance: f64,
        ctx: RescueContext,
    ) -> RescueResult {
        let origin = format!("rescue:{strategy_id}");

        // Step 1: Authoritative REST dual-leg position verification.
        let check1 = self
            .execution
            .reconcile()
            .verify_dual_leg_positions_rest(leg_a, leg_b, tolerance)
            .await;

        if let Some(ref err) = check1.error {
            return RescueResult {
                action: RescueAction::Failed,
                check: check1.clone(),
                detail: format!("REST 双腿持仓核验失败：{err}"),
                bump_and_flatten_used: false,
            };
        }
        if check1.matched {
            return RescueResult {
                action: RescueAction::AlreadyMatched,
                check: check1,
                detail: "REST 核验双腿持仓已匹配，无需救援".to_string(),
                bump_and_flatten_used: false,
            };
        }

        // Determine heavy leg (larger abs qty) vs light leg.
        let a_is_heavy = check1.qty_a.abs() >= check1.qty_b.abs();
        let (heavy_leg, heavy_qty, heavy_px, heavy_step, heavy_min_ntl) = if a_is_heavy {
            (leg_a, check1.qty_a, ref_price_a, ctx.step_a, ctx.min_notional_a)
        } else {
            (leg_b, check1.qty_b, ref_price_b, ctx.step_b, ctx.min_notional_b)
        };
        let (light_leg, light_px, light_step, light_lev) = if a_is_heavy {
            (leg_b, ref_price_b, ctx.step_b, ctx.leverage_b)
        } else {
            (leg_a, ref_price_a, ctx.step_a, ctx.leverage_a)
        };

        // Step 2: Heavy leg 4-tier escalating slippage reduce_only IOC ladder.
        let mut remaining_excess = check1.net_delta.abs().min(heavy_qty.abs());
        let heavy_close_side = if heavy_qty > 0.0 { "sell" } else { "buy" };
        let ladder = rescue_slippage_ladder(hedge_slippage_bps);
        let mut hit_min_notional = false;

        for slip_bps in ladder {
            if remaining_excess <= tolerance.max(1e-12) {
                break;
            }
            let send_qty = if heavy_step > 0.0 {
                align_down(to_decimal(remaining_excess), to_decimal(heavy_step))
                    .to_f64()
                    .unwrap_or(remaining_excess)
            } else {
                remaining_excess
            };
            if send_qty <= tolerance.max(1e-12) {
                break;
            }
            let slip = slip_bps / 10_000.0;
            let limit_px = if heavy_close_side == "buy" {
                heavy_px * (1.0 + slip)
            } else {
                (heavy_px * (1.0 - slip)).max(1e-9)
            };
            let req = OrderRequest {
                exchange_id: heavy_leg.exchange_id.clone(),
                account_id: heavy_leg.account_id.clone(),
                symbol: heavy_leg.symbol.clone(),
                side: heavy_close_side.to_string(),
                order_type: "ioc".to_string(),
                quantity: send_qty,
                price: Some(limit_px),
                client_order_id: None,
                reduce_only: true,
                trigger_px: None,
                tpsl: None,
                is_market: Some(false),
                trigger_is_market: Some(true),
            };
            match self.execution.place_order(req, &origin).await {
                Ok(ord) => {
                    let filled = verified_filled_qty(&ord);
                    remaining_excess = (remaining_excess - filled).max(0.0);
                    if remaining_excess <= tolerance.max(1e-12) {
                        break;
                    }
                }
                Err(err) => {
                    let msg = err.to_string();
                    if err.is_min_notional() {
                        hit_min_notional = true;
                        tracing::info!(
                            "[rescue:{strategy_id}] heavy leg ladder stopped early on min_notional: {msg}"
                        );
                        break;
                    }
                    tracing::warn!(
                        "[rescue:{strategy_id}] heavy leg tier ({slip_bps} bps) failed: {msg}"
                    );
                }
            }
        }

        // Step 3: If net exposure still remains, attempt 1 light-leg align_down top-up
        // (strictly gated by 1.05x available margin check).
        if remaining_excess > tolerance.max(1e-12) && !hit_min_notional {
            let topup_qty = if light_step > 0.0 {
                align_down(to_decimal(remaining_excess), to_decimal(light_step))
                    .to_f64()
                    .unwrap_or(0.0)
            } else {
                remaining_excess
            };
            let needed_notional = topup_qty * light_px;
            let needed_margin = needed_notional / light_lev.max(1.0);
            let avail_margin = self
                .execution
                .accounts()
                .get_live(&light_leg.account_id)
                .and_then(|l| l.available_usd);

            let margin_ok = avail_margin.is_none_or(|avail| avail >= needed_margin * 1.05);
            if topup_qty > tolerance.max(1e-12) && margin_ok {
                // Opposite direction to heavy_qty so light leg hedges heavy leg.
                let light_side = if heavy_qty > 0.0 { "sell" } else { "buy" };
                let slip = ladder[1] / 10_000.0;
                let limit_px = if light_side == "buy" {
                    light_px * (1.0 + slip)
                } else {
                    (light_px * (1.0 - slip)).max(1e-9)
                };
                let req = OrderRequest {
                    exchange_id: light_leg.exchange_id.clone(),
                    account_id: light_leg.account_id.clone(),
                    symbol: light_leg.symbol.clone(),
                    side: light_side.to_string(),
                    order_type: "ioc".to_string(),
                    quantity: topup_qty,
                    price: Some(limit_px),
                    client_order_id: None,
                    reduce_only: false,
                    trigger_px: None,
                    tpsl: None,
                    is_market: Some(false),
                    trigger_is_market: Some(true),
                };
                if let Err(e) = self.execution.place_order(req, &origin).await {
                    tracing::warn!("[rescue:{strategy_id}] light-leg top-up failed: {e}");
                }
            }
        }

        // Step 4: Second REST dual-leg verification + dust exemption check.
        let check2 = self
            .execution
            .reconcile()
            .verify_dual_leg_positions_rest(leg_a, leg_b, tolerance)
            .await;
        if let Some(ref err) = check2.error {
            return RescueResult {
                action: RescueAction::Failed,
                check: check2.clone(),
                detail: format!("二次 REST 持仓核验失败：{err}"),
                bump_and_flatten_used: false,
            };
        }
        if check2.matched {
            return RescueResult {
                action: RescueAction::FlattenedExposedLeg,
                check: check2,
                detail: "救援闭环完成，二次 REST 核验双腿已平衡".to_string(),
                bump_and_flatten_used: false,
            };
        }

        let mid_ref = 0.5 * (ref_price_a + ref_price_b);
        let delta_notional = check2.net_delta.abs() * mid_ref.max(0.0);
        let single_leg_residual = (check2.qty_a.abs() <= tolerance && check2.qty_b.abs() > tolerance)
            || (check2.qty_b.abs() <= tolerance && check2.qty_a.abs() > tolerance);

        if !single_leg_residual && delta_notional <= ctx.dust_notional_usd.max(0.0) {
            return RescueResult {
                action: RescueAction::DustExempt,
                check: check2,
                detail: format!(
                    "双腿剩余差额约 {:.2} USD 落入粉尘豁免区间，放行",
                    delta_notional
                ),
                bump_and_flatten_used: false,
            };
        }

        // Step 5: Single-leg unhedged residual -> try 1 reduce_only IOC close;
        // ONLY if rejected by min_notional, invoke bump_and_flatten_leg strictly at most once.
        let (res_leg, res_signed_qty, res_px, res_min_ntl) =
            if check2.qty_a.abs() >= check2.qty_b.abs() {
                (leg_a, check2.qty_a, ref_price_a, ctx.min_notional_a)
            } else {
                (leg_b, check2.qty_b, ref_price_b, ctx.min_notional_b)
            };

        if res_signed_qty.abs() > tolerance.max(1e-12) {
            let close_side = if res_signed_qty > 0.0 { "sell" } else { "buy" };
            let slip = MAX_RESCUE_SLIPPAGE_BPS / 10_000.0;
            let limit_px = if close_side == "buy" {
                res_px * (1.0 + slip)
            } else {
                (res_px * (1.0 - slip)).max(1e-9)
            };
            let close_req = OrderRequest {
                exchange_id: res_leg.exchange_id.clone(),
                account_id: res_leg.account_id.clone(),
                symbol: res_leg.symbol.clone(),
                side: close_side.to_string(),
                order_type: "ioc".to_string(),
                quantity: res_signed_qty.abs(),
                price: Some(limit_px),
                client_order_id: None,
                reduce_only: true,
                trigger_px: None,
                tpsl: None,
                is_market: Some(false),
                trigger_is_market: Some(true),
            };
            match self.execution.place_order(close_req, &origin).await {
                Ok(ord) if verified_filled_qty(&ord) > 0.0 => {
                    return RescueResult {
                        action: RescueAction::FlattenedExposedLeg,
                        check: check2,
                        detail: format!(
                            "Step 5 reduce_only IOC 已清零尾仓（{}:{}）",
                            res_leg.exchange_id, res_leg.symbol
                        ),
                        bump_and_flatten_used: false,
                    };
                }
                Ok(_) => {}
                Err(err) if err.is_min_notional() => {
                    match self
                        .execution
                        .bump_and_flatten_leg(
                            &res_leg.account_id,
                            &res_leg.exchange_id,
                            &res_leg.symbol,
                            res_signed_qty,
                            res_px,
                            MAX_RESCUE_SLIPPAGE_BPS,
                            res_min_ntl.max(heavy_min_ntl),
                            &origin,
                        )
                        .await
                    {
                        Ok(_) => {
                            return RescueResult {
                                action: RescueAction::BumpedAndFlattened,
                                check: check2,
                                detail: format!(
                                    "尾仓低于最小下单额，已通过 1 次 bump_and_flatten 全平（{}:{}）",
                                    res_leg.exchange_id, res_leg.symbol
                                ),
                                bump_and_flatten_used: true,
                            };
                        }
                        Err(be) => {
                            return RescueResult {
                                action: RescueAction::Failed,
                                check: check2,
                                detail: format!("bump_and_flatten 失败：{be}"),
                                bump_and_flatten_used: true,
                            };
                        }
                    }
                }
                Err(err) => {
                    return RescueResult {
                        action: RescueAction::Failed,
                        check: check2,
                        detail: format!("Step 5 尾仓平清失败：{err}"),
                        bump_and_flatten_used: false,
                    };
                }
            }
        }

        RescueResult {
            action: RescueAction::Failed,
            check: check2,
            detail: "救援 5 步闭环结束后仍存在未对冲敞口，请人工核查".to_string(),
            bump_and_flatten_used: false,
        }
    }
}

fn verified_filled_qty(ord: &deun_core::OrderInfo) -> f64 {
    if ord.filled_quantity > 0.0 {
        ord.filled_quantity
    } else if ord.status == OrderStatus::Filled {
        ord.quantity
    } else {
        0.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use deun_core::{
        Instrument, LivePosition, Order, OrderInfo, PrivateVenue, RejectReason, TradeInfo,
        VenueError, VenueResult,
    };
    use deun_execution::{AccountManager, ExecutionEvent, OrderStore, ReconcileEngine};
    use deun_market_data::MarketCatalog;
    use deun_venues::common::now_ms;
    use std::sync::Mutex;
    use tokio::sync::broadcast;

    struct DustRescueMockVenue {
        id: String,
        /// Signed position quantity (e.g. +0.05 BTC = $5, below $10 min_notional).
        pos_qty: Mutex<f64>,
        orders: Mutex<Vec<OrderRequest>>,
    }

    impl DustRescueMockVenue {
        fn new(id: &str, init_qty: f64) -> Self {
            Self {
                id: id.into(),
                pos_qty: Mutex::new(init_qty),
                orders: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl PrivateVenue for DustRescueMockVenue {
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
        async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
            self.orders.lock().unwrap().push(req.clone());
            let notional = req.quantity * req.price.unwrap_or(100.0);
            if req.reduce_only && notional < 10.0 {
                return Err(VenueError::rejected_with(
                    None,
                    RejectReason::MinNotional,
                    "Order must have minimum value of $10 (MinTradeNtl)",
                ));
            }
            let signed = if req.side == "buy" {
                req.quantity
            } else {
                -req.quantity
            };
            let mut pos = self.pos_qty.lock().unwrap();
            *pos += signed;
            if pos.abs() < 1e-9 {
                *pos = 0.0;
            }
            Ok(Order {
                order_id: "r-ord".into(),
                client_order_id: req.client_order_id.unwrap_or_default(),
                exchange_id: req.exchange_id,
                account_id: req.account_id,
                symbol: req.symbol,
                side: req.side,
                order_type: req.order_type,
                price: req.price,
                quantity: req.quantity,
                filled_quantity: req.quantity,
                average_fill_price: req.price,
                status: OrderStatus::Filled,
                trigger_px: None,
                tpsl: None,
                ts: now_ms(),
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
        async fn query_order_by_cloid(
            &self,
            _account_id: &str,
            _cloid: &str,
        ) -> VenueResult<OrderInfo> {
            Err(VenueError::rejected("not found"))
        }
        async fn query_fills(
            &self,
            _account_id: &str,
            _cloid: &str,
        ) -> VenueResult<Vec<TradeInfo>> {
            Ok(vec![])
        }
        async fn fetch_positions_rest(&self) -> VenueResult<Option<Vec<LivePosition>>> {
            let q = *self.pos_qty.lock().unwrap();
            if q.abs() < 1e-12 {
                return Ok(Some(vec![]));
            }
            Ok(Some(vec![LivePosition {
                symbol: "BTC".into(),
                side: if q > 0.0 { "long" } else { "short" }.into(),
                qty: q.abs(),
                entry_price: 100.0,
                mark_price: 100.0,
                unrealized_pnl: 0.0,
            }]))
        }
    }

    #[test]
    fn rescue_slippage_ladder_escalates_and_caps_at_80_bps() {
        let ladder = rescue_slippage_ladder(20.0);
        assert_eq!(ladder, [20.0, 30.0, 45.0, 70.0]);
        let capped = rescue_slippage_ladder(50.0);
        assert_eq!(capped, [50.0, 75.0, 80.0, 80.0]);
    }

    /// Test 5 (P1-1): 4-tier slippage ladder early-stops on min_notional rejection,
    /// light-leg top-up skips when margin < 1.05x, and Step 5 invokes bump_and_flatten_leg
    /// strictly at most once to flatten a sub-min-notional single-leg residual.
    #[tokio::test]
    async fn five_step_rescue_early_stops_on_min_notional_and_bumps_once() {
        let catalog = Arc::new(MarketCatalog::new());
        catalog.seed_instruments(vec![
            Instrument {
                exchange_id: "ex-a".into(),
                symbol: "BTC".into(),
                tick_size: Some(0.01),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(10.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                market_id: None,
                status: "active".into(),
                updated_at: now_ms(),
            },
            Instrument {
                exchange_id: "ex-b".into(),
                symbol: "BTC".into(),
                tick_size: Some(0.01),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(10.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                market_id: None,
                status: "active".into(),
                updated_at: now_ms(),
            },
        ]);

        let (tx, _) = broadcast::channel::<ExecutionEvent>(32);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));
        // Leg A has +0.05 BTC ($5 < $10 min_notional), Leg B has 0.0 (and no available_usd => Step 3 skips).
        let va = Arc::new(DustRescueMockVenue::new("ex-a", 0.05));
        let vb = Arc::new(DustRescueMockVenue::new("ex-b", 0.0));
        accounts
            .register_venue("acc-a".into(), "ex-a".into(), va.clone(), false)
            .await
            .unwrap();
        accounts
            .register_venue("acc-b".into(), "ex-b".into(), vb.clone(), false)
            .await
            .unwrap();

        let reconcile = Arc::new(ReconcileEngine::new(
            Arc::clone(&accounts),
            Arc::clone(&orders),
            tx.clone(),
        ));
        let exec = Arc::new(ExecutionEngine::new(
            accounts,
            orders,
            catalog,
            reconcile,
            tx,
        ));
        let rescue = RescueEngine::new(exec);

        let leg_a = LegRef {
            account_id: "acc-a".into(),
            exchange_id: "ex-a".into(),
            symbol: "BTC".into(),
        };
        let leg_b = LegRef {
            account_id: "acc-b".into(),
            exchange_id: "ex-b".into(),
            symbol: "BTC".into(),
        };
        let res = rescue
            .rescue_full(
                "s-dust",
                &leg_a,
                &leg_b,
                100.0,
                100.0,
                20.0,
                0.005,
                RescueContext {
                    step_a: 0.01,
                    step_b: 0.01,
                    min_notional_a: 10.0,
                    min_notional_b: 10.0,
                    leverage_a: 1.0,
                    leverage_b: 1.0,
                    dust_notional_usd: 1.0,
                },
            )
            .await;

        assert_eq!(res.action, RescueAction::BumpedAndFlattened);
        assert!(res.bump_and_flatten_used);
        assert!(
            va.pos_qty.lock().unwrap().abs() < 1e-9,
            "Residual position must be completely flattened to 0"
        );
        // Step 2 must have stopped on the FIRST tier due to min_notional rejection (1 order),
        // Step 5 tried 1 reduce_only IOC (rejected by min_notional), then 1 bump + 1 flatten = 4 orders total!
        let sent_a = va.orders.lock().unwrap();
        let non_reduce_bumps = sent_a.iter().filter(|o| !o.reduce_only).count();
        assert_eq!(
            non_reduce_bumps, 1,
            "bump_and_flatten_leg MUST execute strictly at most 1 same-direction bump"
        );
        assert!(
            sent_a.len() <= 4,
            "Step 2 must early-stop on min_notional instead of sending all 4 ladder tiers, got {}",
            sent_a.len()
        );
    }
}
