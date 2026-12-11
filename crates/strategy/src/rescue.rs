//! One-legged / partial-fill emergency rescue engine (`RescueEngine`).
//!
//! When one leg of a dual-leg spread trade fills while the other leg fails or
//! lands in `Unresolved`, this module NEVER blindly re-submits. It first
//! verifies both legs' authoritative positions via REST (`verify_dual_leg_positions_rest`),
//! then flattens any verified residual exposure using `reduce_only` IOC orders
//! (which bypass both the execution circuit breaker and the opening rate guard).

use std::sync::Arc;

use deun_core::{LegRef, OrderRequest};
use deun_execution::{DualLegPositionCheck, ExecutionEngine};
use serde::{Deserialize, Serialize};

/// Action taken by [`RescueEngine`] after REST position verification.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RescueAction {
    /// REST confirmed both legs are already balanced (no order needed).
    AlreadyMatched,
    /// Flattened the exposed leg with a `reduce_only` IOC order.
    FlattenedExposedLeg,
    /// Verification or rescue order failed; manual intervention required.
    Failed,
}

/// Detailed outcome of a rescue attempt.
#[derive(Clone, Debug)]
pub struct RescueResult {
    pub action: RescueAction,
    pub check: DualLegPositionCheck,
    pub detail: String,
}

/// Emergency rescue coordinator built directly on top of [`ExecutionEngine`].
pub struct RescueEngine {
    execution: Arc<ExecutionEngine>,
}

impl RescueEngine {
    pub fn new(execution: Arc<ExecutionEngine>) -> Self {
        Self { execution }
    }

    /// Verify dual-leg positions via REST and flatten any residual net exposure
    /// with a `reduce_only` IOC order using `hedge_slippage_bps` price protection.
    ///
    /// - `ref_price_a` / `ref_price_b`: current mid/mark reference prices for
    ///   computing aggressive IOC close limits.
    /// - `tolerance`: flat threshold (typically `0.5 * step_size`).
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
        let check = self
            .execution
            .reconcile()
            .verify_dual_leg_positions_rest(leg_a, leg_b, tolerance)
            .await;

        if let Some(ref err) = check.error {
            return RescueResult {
                action: RescueAction::Failed,
                check: check.clone(),
                detail: format!("REST 双腿持仓核验失败：{err}"),
            };
        }

        if check.matched {
            return RescueResult {
                action: RescueAction::AlreadyMatched,
                check,
                detail: "REST 核验双腿持仓已匹配，无需救援".to_string(),
            };
        }

        // Determine which leg holds the larger absolute exposure and reduce it by `|net_delta|`.
        let excess = check.net_delta.abs();
        let (target_leg, target_signed_qty, ref_px) = if check.qty_a.abs() >= check.qty_b.abs() {
            (leg_a, check.qty_a, ref_price_a)
        } else {
            (leg_b, check.qty_b, ref_price_b)
        };

        let close_side = if target_signed_qty > 0.0 {
            "sell"
        } else {
            "buy"
        };
        let slip = hedge_slippage_bps.max(5.0) / 10_000.0;
        let limit_px = if close_side == "buy" {
            ref_px * (1.0 + slip)
        } else {
            (ref_px * (1.0 - slip)).max(1e-9)
        };

        let req = OrderRequest {
            exchange_id: target_leg.exchange_id.clone(),
            account_id: target_leg.account_id.clone(),
            symbol: target_leg.symbol.clone(),
            side: close_side.to_string(),
            order_type: "ioc".to_string(),
            quantity: excess.min(target_signed_qty.abs()),
            price: Some(limit_px),
            client_order_id: None,
            reduce_only: true,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
        };

        let origin = format!("rescue:{strategy_id}");
        match self.execution.place_order(req, &origin).await {
            Ok(info) => RescueResult {
                action: RescueAction::FlattenedExposedLeg,
                check,
                detail: format!(
                    "已对 {}:{} 发出 reduce_only 救援平仓单（方向 {}，数量 {:.6}，状态 {}）",
                    target_leg.exchange_id,
                    target_leg.symbol,
                    close_side,
                    info.quantity,
                    info.status.label_zh()
                ),
            },
            Err(err) => RescueResult {
                action: RescueAction::Failed,
                check,
                detail: format!(
                    "救援平仓失败（{}:{}）：{err}",
                    target_leg.exchange_id, target_leg.symbol
                ),
            },
        }
    }
}
