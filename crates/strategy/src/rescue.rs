//! Strategy-agnostic 2-branch minimum-loss & dust-clearing rescue engine (`RescueEngine`).
//!
//! Closed-loop contract:
//! 1. Verify dual-leg positions via [`ReconcileEngine::verify_dual_leg_positions_stable`]
//!    (post-trade grace + REST confirmation); if `|pos_a + pos_b| <= tolerance`,
//!    return [`RescueAction::AlreadyMatched`].
//! 2. **Branch A** (both legs non-zero: `|pos_a| > 1e-12 && |pos_b| > 1e-12`):
//!    - If net delta notional `< heavy_min_notional`, return
//!      [`RescueAction::CarryMicroImbalance`] so the strategy keeps the symbol locked
//!      and clears both legs simultaneously on the next full close at zero extra cost.
//!    - Otherwise, if the imbalance came from an opening trade (`is_open_trade == true`),
//!      the light leg has `>= 1.05x` required available margin, and the real-book
//!      light-leg top-up cost (slippage + light fee) is strictly cheaper than the
//!      heavy-leg round-trip close cost (2x fees + spread/slippage), attempt 1
//!      `align_down` light-leg top-up (settled via `wait_order_settled`).
//!    - Otherwise (or if light-leg top-up did not fully balance), execute the 4-tier
//!      escalating slippage (`<= 80 bps`) `reduce_only` IOC close ladder on the heavy
//!      leg (each order settled via `wait_order_settled`, stopping immediately on
//!      `RejectReason::MinNotional`).
//! 3. **Branch B** (only one leg non-zero, even `0.01` dust):
//!    - If `is_open_trade` and light-leg top-up passes margin (`>= 1.05x`) & min-loss
//!      cost comparison, attempt 1 light-leg top-up first.
//!    - Otherwise (or if still single-leg), execute the 4-tier `reduce_only` IOC full
//!      flatten (trying direct `reduce_only` even when below normal `min_notional`).
//!    - ONLY when the venue explicitly returns `RejectReason::MinNotional`, invoke
//!      `execution.bump_and_flatten_leg(...)` strictly at most once (which settles both
//!      the bump and flatten orders via `wait_order_settled`).
//!    - If still not flat, return [`RescueAction::Failed`] (caller pauses strategy and
//!      alerts the user; NEVER leaves dust behind and switches symbols).

use std::sync::Arc;
use std::time::Duration;

use deun_core::precision::{align_down, to_decimal};
use deun_core::{LegRef, OrderBook, OrderInfo, OrderRequest, OrderStatus};
use deun_execution::{DualLegPositionCheck, ExecutionEngine};
use deun_venues::common::now_ms;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};

use crate::spread::signal::walk_depth;

/// Maximum slippage cap (bps) for the 4-tier rescue IOC ladder.
pub const MAX_RESCUE_SLIPPAGE_BPS: f64 = 80.0;

/// Default wait timeout for settling each rescue IOC order via `ReconcileEngine`.
const RESCUE_SETTLE_TIMEOUT: Duration = Duration::from_secs(5);

/// Default post-trade grace window before REST position verification (3 seconds).
pub const DEFAULT_RESCUE_GRACE_MS: i64 = 3_000;

/// Strict zero threshold for checking whether a leg holds any position (even dust).
const POS_EPS: f64 = 1e-12;

/// Action taken by [`RescueEngine`] after dual-leg position verification.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RescueAction {
    /// Verified both legs are already balanced (no rescue order needed).
    AlreadyMatched,
    /// Flattened or hedged residual exposure cleanly.
    FlattenedExposedLeg,
    /// Both legs hold positions and the tiny net delta is below the heavy leg's
    /// `min_notional`; carry the micro-imbalance with symbol locked until full close.
    CarryMicroImbalance,
    /// Flattened a sub-min-notional single-leg residual via bump-and-flatten (max once).
    BumpedAndFlattened,
    /// Verification or rescue failed; caller must pause strategy and alert user.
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

/// Context passed into [`RescueEngine::rescue_full`].
#[derive(Clone, Debug)]
pub struct RescueContext {
    pub step_a: f64,
    pub step_b: f64,
    pub min_notional_a: f64,
    pub min_notional_b: f64,
    pub leverage_a: f64,
    pub leverage_b: f64,
    /// Timestamp (ms) of the triggering trade for `verify_dual_leg_positions_stable`.
    pub last_trade_ts_ms: i64,
    /// Grace window (ms) for `verify_dual_leg_positions_stable` (default `3_000`).
    pub grace_ms: i64,
    /// `true` when the imbalance originated from an opening trade (eligible for light-leg top-up).
    pub is_open_trade: bool,
    /// Taker fee (bps) on leg A.
    pub fee_bps_a: f64,
    /// Taker fee (bps) on leg B.
    pub fee_bps_b: f64,
    /// Latest live order book for leg A (used for real-book slippage cost comparison).
    pub book_a: Option<OrderBook>,
    /// Latest live order book for leg B (used for real-book slippage cost comparison).
    pub book_b: Option<OrderBook>,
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
            last_trade_ts_ms: 0,
            grace_ms: DEFAULT_RESCUE_GRACE_MS,
            is_open_trade: false,
            fee_bps_a: 0.0,
            fee_bps_b: 0.0,
            book_a: None,
            book_b: None,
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

/// Estimate execution slippage cost in bps against a live order book relative to `ref_px`.
fn estimate_book_slippage_bps(
    book: Option<&OrderBook>,
    side: &str,
    qty: f64,
    ref_px: f64,
    fallback_bps: f64,
) -> f64 {
    let Some(b) = book else {
        return fallback_bps.max(0.0);
    };
    if !ref_px.is_finite() || ref_px <= 0.0 || qty <= 0.0 {
        return fallback_bps.max(0.0);
    }
    let levels = if side == "buy" { &b.asks } else { &b.bids };
    let Some(w) = walk_depth(levels, qty) else {
        return fallback_bps.max(0.0);
    };
    if w.fillable_qty + 1e-12 < qty {
        // Insufficient visible depth -> penalize heavily so we don't blindly chase.
        return MAX_RESCUE_SLIPPAGE_BPS;
    }
    let slip_bps = if side == "buy" {
        ((w.vwap_price - ref_px) / ref_px) * 10_000.0
    } else {
        ((ref_px - w.vwap_price) / ref_px) * 10_000.0
    };
    slip_bps.max(0.0)
}

/// Decide whether topping up the light leg is strictly cheaper than unwinding the heavy leg:
/// - Light-leg top-up cost = `light_slip_bps + light_fee_bps`
/// - Heavy-leg unwind cost = `2 * heavy_fee_bps + heavy_close_slip_bps + heavy_spread_bps`
#[allow(clippy::too_many_arguments)]
pub fn is_light_topup_cheaper(
    qty: f64,
    light_side: &str,
    light_px: f64,
    light_fee_bps: f64,
    light_book: Option<&OrderBook>,
    heavy_close_side: &str,
    heavy_px: f64,
    heavy_fee_bps: f64,
    heavy_book: Option<&OrderBook>,
    fallback_slip_bps: f64,
) -> bool {
    let light_slip =
        estimate_book_slippage_bps(light_book, light_side, qty, light_px, fallback_slip_bps);
    let heavy_slip = estimate_book_slippage_bps(
        heavy_book,
        heavy_close_side,
        qty,
        heavy_px,
        fallback_slip_bps,
    );
    let heavy_spread_bps = heavy_book
        .and_then(|b| Some((b.bids.first()?.0, b.asks.first()?.0)))
        .filter(|(bid, ask)| *bid > 0.0 && *ask > *bid)
        .map(|(bid, ask)| ((ask - bid) / (0.5 * (bid + ask))) * 10_000.0)
        .unwrap_or(0.0);

    let topup_cost = light_slip + light_fee_bps.max(0.0);
    let close_cost = 2.0 * heavy_fee_bps.max(0.0) + heavy_slip + heavy_spread_bps;
    topup_cost < close_cost
}

/// Emergency rescue coordinator built directly on top of [`ExecutionEngine`].
pub struct RescueEngine {
    execution: Arc<ExecutionEngine>,
}

impl RescueEngine {
    pub fn new(execution: Arc<ExecutionEngine>) -> Self {
        Self { execution }
    }

    async fn place_and_settle(
        &self,
        req: OrderRequest,
        origin: &str,
    ) -> Result<OrderInfo, deun_execution::ExecutionError> {
        let account_id = req.account_id.clone();
        let initial = self.execution.place_order(req, origin).await?;
        let cloid = initial.client_order_id.clone();
        Ok(self
            .execution
            .reconcile()
            .wait_order_settled(&account_id, &cloid, initial, RESCUE_SETTLE_TIMEOUT)
            .await)
    }

    /// Unified 2-branch minimum-loss & dust-clearing rescue closed loop.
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
        let tol = tolerance.max(POS_EPS);

        // Step 1: Authoritative dual-leg position verification (grace + REST).
        let check1 = self
            .execution
            .reconcile()
            .verify_dual_leg_positions_stable(
                leg_a,
                leg_b,
                tol,
                ctx.last_trade_ts_ms,
                ctx.grace_ms,
            )
            .await;

        if let Some(ref err) = check1.error {
            return RescueResult {
                action: RescueAction::Failed,
                check: check1.clone(),
                detail: format!("双腿持仓稳态核验失败：{err}"),
                bump_and_flatten_used: false,
            };
        }
        if check1.matched {
            return RescueResult {
                action: RescueAction::AlreadyMatched,
                check: check1,
                detail: "双腿持仓已匹配，无需救援".to_string(),
                bump_and_flatten_used: false,
            };
        }

        let both_nonzero = check1.qty_a.abs() > POS_EPS && check1.qty_b.abs() > POS_EPS;
        let same_direction = both_nonzero && (check1.qty_a * check1.qty_b > 0.0);

        let ladder = rescue_slippage_ladder(hedge_slippage_bps);

        // ── Same-Direction Double Exposure: NEVER carry or top-up; flatten BOTH legs ──
        if same_direction {
            return self
                .flatten_same_direction_both_legs(
                    strategy_id,
                    &origin,
                    leg_a,
                    leg_b,
                    check1.qty_a,
                    check1.qty_b,
                    ref_price_a,
                    ref_price_b,
                    &ctx,
                    ladder,
                    tol,
                )
                .await;
        }

        let a_is_heavy = check1.qty_a.abs() >= check1.qty_b.abs();
        let (heavy_qty, heavy_px, heavy_min_ntl, heavy_fee, heavy_book) = if a_is_heavy {
            (
                check1.qty_a,
                ref_price_a,
                ctx.min_notional_a,
                ctx.fee_bps_a,
                ctx.book_a.as_ref(),
            )
        } else {
            (
                check1.qty_b,
                ref_price_b,
                ctx.min_notional_b,
                ctx.fee_bps_b,
                ctx.book_b.as_ref(),
            )
        };
        let (light_leg, light_px, light_step, light_lev, light_fee, light_book) = if a_is_heavy {
            (
                leg_b,
                ref_price_b,
                ctx.step_b,
                ctx.leverage_b,
                ctx.fee_bps_b,
                ctx.book_b.as_ref(),
            )
        } else {
            (
                leg_a,
                ref_price_a,
                ctx.step_a,
                ctx.leverage_a,
                ctx.fee_bps_a,
                ctx.book_a.as_ref(),
            )
        };

        let heavy_close_side = if heavy_qty > 0.0 { "sell" } else { "buy" };
        let light_topup_side = if heavy_qty > 0.0 { "sell" } else { "buy" };
        let excess_qty = check1.net_delta.abs().min(heavy_qty.abs());

        // ── Branch A: Both legs non-zero ────────────────────────────────────────
        if both_nonzero {
            let delta_notional = excess_qty * heavy_px.max(0.0);
            if heavy_min_ntl > 0.0 && delta_notional + 1e-9 < heavy_min_ntl {
                return RescueResult {
                    action: RescueAction::CarryMicroImbalance,
                    check: check1,
                    detail: format!(
                        "双腿均有持仓且净差额约 {:.2} USD < {:.2} USD 最小下单额，锁定标的保留微差并在全平时一次清零",
                        delta_notional, heavy_min_ntl
                    ),
                    bump_and_flatten_used: false,
                };
            }

            // Try 1 light-leg top-up first when open-induced, margin >= 1.05x, and strictly cheaper.
            if ctx.is_open_trade
                && self
                    .try_light_leg_topup(
                        strategy_id,
                        &origin,
                        light_leg,
                        light_topup_side,
                        excess_qty,
                        light_px,
                        light_step,
                        light_lev,
                        light_fee,
                        light_book,
                        heavy_close_side,
                        heavy_px,
                        heavy_fee,
                        heavy_book,
                        ladder[0],
                        tol,
                    )
                    .await
            {
                let check_after_topup = self
                    .execution
                    .reconcile()
                    .verify_dual_leg_positions_stable(leg_a, leg_b, tol, now_ms(), 0)
                    .await;
                if let Some(ref err) = check_after_topup.error {
                    return RescueResult {
                        action: RescueAction::Failed,
                        check: check_after_topup.clone(),
                        detail: format!("Branch A 轻腿补齐后持仓复核失败：{err}"),
                        bump_and_flatten_used: false,
                    };
                }
                if check_after_topup.matched {
                    return RescueResult {
                        action: RescueAction::FlattenedExposedLeg,
                        check: check_after_topup,
                        detail: format!(
                            "Branch A 轻腿补齐完成（{}:{}），双腿已平衡",
                            light_leg.exchange_id, light_leg.symbol
                        ),
                        bump_and_flatten_used: false,
                    };
                }
                // Partial top-up (or unexpected residual): re-dispatch strictly from authoritative
                // latest positions instead of stale check1 excess_qty.
                return self
                    .unwind_from_authoritative_check(
                        strategy_id,
                        &origin,
                        leg_a,
                        leg_b,
                        ref_price_a,
                        ref_price_b,
                        &ctx,
                        ladder,
                        tol,
                        check_after_topup,
                    )
                    .await;
            }

            return self
                .unwind_from_authoritative_check(
                    strategy_id,
                    &origin,
                    leg_a,
                    leg_b,
                    ref_price_a,
                    ref_price_b,
                    &ctx,
                    ladder,
                    tol,
                    check1,
                )
                .await;
        }

        // ── Branch B: Only one leg non-zero (single-leg exposure or dust) ───────
        // If open-induced and light-leg top-up is strictly cheaper & margin-safe, try 1 top-up first.
        if ctx.is_open_trade
            && self
                .try_light_leg_topup(
                    strategy_id,
                    &origin,
                    light_leg,
                    light_topup_side,
                    heavy_qty.abs(),
                    light_px,
                    light_step,
                    light_lev,
                    light_fee,
                    light_book,
                    heavy_close_side,
                    heavy_px,
                    heavy_fee,
                    heavy_book,
                    ladder[0],
                    tol,
                )
                .await
        {
            let check_after_topup = self
                .execution
                .reconcile()
                .verify_dual_leg_positions_stable(leg_a, leg_b, tol, now_ms(), 0)
                .await;
            if let Some(ref err) = check_after_topup.error {
                return RescueResult {
                    action: RescueAction::Failed,
                    check: check_after_topup.clone(),
                    detail: format!("Branch B 轻腿补齐后持仓复核失败：{err}"),
                    bump_and_flatten_used: false,
                };
            }
            if check_after_topup.matched {
                return RescueResult {
                    action: RescueAction::FlattenedExposedLeg,
                    check: check_after_topup,
                    detail: format!(
                        "Branch B 轻腿补齐单腿敞口完成（{}:{}），双腿已平衡",
                        light_leg.exchange_id, light_leg.symbol
                    ),
                    bump_and_flatten_used: false,
                };
            }
            // Partial top-up turned single-leg exposure into opposite-direction both-nonzero
            // (or residual): re-dispatch strictly from authoritative latest positions.
            return self
                .unwind_from_authoritative_check(
                    strategy_id,
                    &origin,
                    leg_a,
                    leg_b,
                    ref_price_a,
                    ref_price_b,
                    &ctx,
                    ladder,
                    tol,
                    check_after_topup,
                )
                .await;
        }

        self.unwind_from_authoritative_check(
            strategy_id,
            &origin,
            leg_a,
            leg_b,
            ref_price_a,
            ref_price_b,
            &ctx,
            ladder,
            tol,
            check1,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn flatten_same_direction_both_legs(
        &self,
        strategy_id: &str,
        origin: &str,
        leg_a: &LegRef,
        leg_b: &LegRef,
        qty_a: f64,
        qty_b: f64,
        ref_price_a: f64,
        ref_price_b: f64,
        ctx: &RescueContext,
        ladder: [f64; 4],
        tol: f64,
    ) -> RescueResult {
        let (bump_a, bump_b) = tokio::join!(
            self.flatten_single_leg_full(
                strategy_id,
                origin,
                leg_a,
                qty_a,
                ref_price_a,
                ctx.step_a,
                ctx.min_notional_a,
                ladder,
                tol,
            ),
            self.flatten_single_leg_full(
                strategy_id,
                origin,
                leg_b,
                qty_b,
                ref_price_b,
                ctx.step_b,
                ctx.min_notional_b,
                ladder,
                tol,
            ),
        );
        let used_bump = bump_a || bump_b;
        let check2 = self
            .execution
            .reconcile()
            .verify_dual_leg_positions_rest(leg_a, leg_b, tol)
            .await;
        if let Some(ref err) = check2.error {
            return RescueResult {
                action: RescueAction::Failed,
                check: check2.clone(),
                detail: format!("同向双倍敞口全平后复核失败：{err}"),
                bump_and_flatten_used: used_bump,
            };
        }
        if check2.qty_a.abs() <= tol && check2.qty_b.abs() <= tol {
            return RescueResult {
                action: if used_bump {
                    RescueAction::BumpedAndFlattened
                } else {
                    RescueAction::FlattenedExposedLeg
                },
                check: check2,
                detail: "检测到双腿同向双倍敞口，已将双腿全平归零".to_string(),
                bump_and_flatten_used: used_bump,
            };
        }
        RescueResult {
            action: RescueAction::Failed,
            check: check2,
            detail: "双腿同向双倍敞口未能全部平清，请人工核查".to_string(),
            bump_and_flatten_used: used_bump,
        }
    }

    /// Re-dispatch heavy-leg unwind or full flatten strictly from an authoritative
    /// `DualLegPositionCheck` snapshot (never using stale pre-topup quantities).
    #[allow(clippy::too_many_arguments)]
    async fn unwind_from_authoritative_check(
        &self,
        strategy_id: &str,
        origin: &str,
        leg_a: &LegRef,
        leg_b: &LegRef,
        ref_price_a: f64,
        ref_price_b: f64,
        ctx: &RescueContext,
        ladder: [f64; 4],
        tol: f64,
        check: DualLegPositionCheck,
    ) -> RescueResult {
        let both_nonzero = check.qty_a.abs() > POS_EPS && check.qty_b.abs() > POS_EPS;
        if both_nonzero && check.qty_a * check.qty_b > 0.0 {
            return self
                .flatten_same_direction_both_legs(
                    strategy_id,
                    origin,
                    leg_a,
                    leg_b,
                    check.qty_a,
                    check.qty_b,
                    ref_price_a,
                    ref_price_b,
                    ctx,
                    ladder,
                    tol,
                )
                .await;
        }

        let a_is_heavy = check.qty_a.abs() >= check.qty_b.abs();
        let (heavy_leg, heavy_qty, heavy_px, heavy_step, heavy_min_ntl) = if a_is_heavy {
            (leg_a, check.qty_a, ref_price_a, ctx.step_a, ctx.min_notional_a)
        } else {
            (leg_b, check.qty_b, ref_price_b, ctx.step_b, ctx.min_notional_b)
        };
        let heavy_close_side = if heavy_qty > 0.0 { "sell" } else { "buy" };

        if both_nonzero {
            let remaining_excess = (check.qty_a.abs() - check.qty_b.abs()).abs();
            let rem_delta_notional = remaining_excess * heavy_px.max(0.0);
            if heavy_min_ntl > 0.0 && rem_delta_notional + 1e-9 < heavy_min_ntl {
                return RescueResult {
                    action: RescueAction::CarryMicroImbalance,
                    check,
                    detail: format!(
                        "双腿均有持仓且剩余净差额约 {:.2} USD < {:.2} USD 最小下单额，锁定标的保留微差并在全平时一次清零",
                        rem_delta_notional, heavy_min_ntl
                    ),
                    bump_and_flatten_used: false,
                };
            }

            let _ = self
                .run_heavy_reduce_only_ladder(
                    strategy_id,
                    origin,
                    heavy_leg,
                    heavy_close_side,
                    remaining_excess,
                    heavy_px,
                    heavy_step,
                    ladder,
                    tol,
                    false,
                )
                .await;

            let check2 = self
                .execution
                .reconcile()
                .verify_dual_leg_positions_stable(leg_a, leg_b, tol, now_ms(), 0)
                .await;
            if let Some(ref err) = check2.error {
                return RescueResult {
                    action: RescueAction::Failed,
                    check: check2.clone(),
                    detail: format!("Branch A 二次持仓核验失败：{err}"),
                    bump_and_flatten_used: false,
                };
            }
            if check2.matched {
                return RescueResult {
                    action: RescueAction::FlattenedExposedLeg,
                    check: check2,
                    detail: "Branch A 重腿减仓完成，双腿持仓已平衡".to_string(),
                    bump_and_flatten_used: false,
                };
            }
            if check2.qty_a.abs() > POS_EPS
                && check2.qty_b.abs() > POS_EPS
                && check2.qty_a * check2.qty_b < 0.0
            {
                let rem_notional = check2.net_delta.abs() * heavy_px.max(0.0);
                if heavy_min_ntl > 0.0 && rem_notional + 1e-9 < heavy_min_ntl {
                    return RescueResult {
                        action: RescueAction::CarryMicroImbalance,
                        check: check2,
                        detail: format!(
                            "Branch A 减仓后双腿剩余微差约 {:.2} USD < {:.2} USD，锁定标的待全平清零",
                            rem_notional, heavy_min_ntl
                        ),
                        bump_and_flatten_used: false,
                    };
                }
            }
            return RescueResult {
                action: RescueAction::Failed,
                check: check2,
                detail: "Branch A 救援后仍存在显著不对称敞口，请人工核查".to_string(),
                bump_and_flatten_used: false,
            };
        }

        // Single-leg non-zero: direct 4-tier reduce_only IOC full flatten using latest |heavy_qty|.
        let hit_min_notional = self
            .run_heavy_reduce_only_ladder(
                strategy_id,
                origin,
                heavy_leg,
                heavy_close_side,
                heavy_qty.abs(),
                heavy_px,
                heavy_step,
                ladder,
                tol,
                true,
            )
            .await;

        let check2 = self
            .execution
            .reconcile()
            .verify_dual_leg_positions_stable(leg_a, leg_b, tol, now_ms(), 0)
            .await;
        if let Some(ref err) = check2.error {
            return RescueResult {
                action: RescueAction::Failed,
                check: check2.clone(),
                detail: format!("Branch B 二次持仓核验失败：{err}"),
                bump_and_flatten_used: false,
            };
        }
        if check2.matched && check2.qty_a.abs() <= POS_EPS && check2.qty_b.abs() <= POS_EPS {
            return RescueResult {
                action: RescueAction::FlattenedExposedLeg,
                check: check2,
                detail: format!(
                    "Branch B reduce_only IOC 已全平单腿残仓（{}:{}）",
                    heavy_leg.exchange_id, heavy_leg.symbol
                ),
                bump_and_flatten_used: false,
            };
        }

        // ONLY when the venue explicitly rejected with MinNotional, call bump_and_flatten_leg max once.
        let (res_leg, res_signed_qty, res_px, res_min_ntl) =
            if check2.qty_a.abs() >= check2.qty_b.abs() {
                (leg_a, check2.qty_a, ref_price_a, ctx.min_notional_a)
            } else {
                (leg_b, check2.qty_b, ref_price_b, ctx.min_notional_b)
            };

        if hit_min_notional && res_signed_qty.abs() > POS_EPS {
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
                    origin,
                )
                .await
            {
                Ok(_) => {
                    let check3 = self
                        .execution
                        .reconcile()
                        .verify_dual_leg_positions_stable(leg_a, leg_b, tol, now_ms(), 0)
                        .await;
                    if check3.error.is_none()
                        && check3.qty_a.abs() <= POS_EPS
                        && check3.qty_b.abs() <= POS_EPS
                    {
                        return RescueResult {
                            action: RescueAction::BumpedAndFlattened,
                            check: check3,
                            detail: format!(
                                "Branch B 尾仓触发 MinNotional，已通过 1 次 bump_and_flatten 全平（{}:{}）",
                                res_leg.exchange_id, res_leg.symbol
                            ),
                            bump_and_flatten_used: true,
                        };
                    }
                    return RescueResult {
                        action: RescueAction::Failed,
                        check: check3,
                        detail: format!(
                            "Branch B bump_and_flatten 后仍存在残仓（{}:{}），已暂停策略等待人工核查",
                            res_leg.exchange_id, res_leg.symbol
                        ),
                        bump_and_flatten_used: true,
                    };
                }
                Err(be) => {
                    return RescueResult {
                        action: RescueAction::Failed,
                        check: check2,
                        detail: format!("Branch B bump_and_flatten 失败：{be}"),
                        bump_and_flatten_used: true,
                    };
                }
            }
        }

        RescueResult {
            action: RescueAction::Failed,
            check: check2,
            detail: "Branch B 单腿残仓未能清零，已暂停策略并锁定标的等待人工处理".to_string(),
            bump_and_flatten_used: false,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn flatten_single_leg_full(
        &self,
        strategy_id: &str,
        origin: &str,
        leg: &LegRef,
        signed_qty: f64,
        ref_px: f64,
        step: f64,
        min_ntl: f64,
        ladder: [f64; 4],
        tol: f64,
    ) -> bool {
        let close_side = if signed_qty > 0.0 { "sell" } else { "buy" };
        let min_ntl_hit = self
            .run_heavy_reduce_only_ladder(
                strategy_id,
                origin,
                leg,
                close_side,
                signed_qty.abs(),
                ref_px,
                step,
                ladder,
                tol,
                true,
            )
            .await;
        if min_ntl_hit {
            let _ = self
                .execution
                .bump_and_flatten_leg(
                    &leg.account_id,
                    &leg.exchange_id,
                    &leg.symbol,
                    signed_qty,
                    ref_px,
                    ladder[1],
                    min_ntl.max(10.0),
                    origin,
                )
                .await;
            return true;
        }
        false
    }

    #[allow(clippy::too_many_arguments)]
    async fn try_light_leg_topup(
        &self,
        strategy_id: &str,
        origin: &str,
        light_leg: &LegRef,
        light_side: &str,
        excess_qty: f64,
        light_px: f64,
        light_step: f64,
        light_lev: f64,
        light_fee: f64,
        light_book: Option<&OrderBook>,
        heavy_close_side: &str,
        heavy_px: f64,
        heavy_fee: f64,
        heavy_book: Option<&OrderBook>,
        base_slip_bps: f64,
        tol: f64,
    ) -> bool {
        let topup_qty = if light_step > 0.0 {
            align_down(to_decimal(excess_qty), to_decimal(light_step))
                .to_f64()
                .unwrap_or(0.0)
        } else {
            excess_qty
        };
        if topup_qty <= tol {
            return false;
        }
        let needed_notional = topup_qty * light_px.max(0.0);
        let needed_margin = needed_notional / light_lev.max(1.0);
        let avail_margin = self
            .execution
            .accounts()
            .get_live(&light_leg.account_id)
            .and_then(|l| l.available_usd);
        // Require verified >= 1.05x available margin on the light leg.
        let Some(avail) = avail_margin else {
            return false;
        };
        if avail < needed_margin * 1.05 {
            return false;
        }
        if !is_light_topup_cheaper(
            topup_qty,
            light_side,
            light_px,
            light_fee,
            light_book,
            heavy_close_side,
            heavy_px,
            heavy_fee,
            heavy_book,
            base_slip_bps,
        ) {
            return false;
        }

        let slip = (base_slip_bps * 1.5).min(MAX_RESCUE_SLIPPAGE_BPS) / 10_000.0;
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
        match self.place_and_settle(req, origin).await {
            Ok(ord) => verified_filled_qty(&ord) > 0.0,
            Err(e) => {
                tracing::warn!("[rescue:{strategy_id}] light-leg top-up failed: {e}");
                false
            }
        }
    }

    /// Execute the 4-tier escalating slippage `reduce_only` IOC ladder on the heavy leg.
    /// Returns `true` if any tier was explicitly rejected with `RejectReason::MinNotional`.
    #[allow(clippy::too_many_arguments)]
    async fn run_heavy_reduce_only_ladder(
        &self,
        strategy_id: &str,
        origin: &str,
        heavy_leg: &LegRef,
        close_side: &str,
        initial_qty: f64,
        heavy_px: f64,
        heavy_step: f64,
        ladder: [f64; 4],
        tol: f64,
        exact_full_flatten: bool,
    ) -> bool {
        let mut remaining = initial_qty;
        for slip_bps in ladder {
            if remaining <= POS_EPS || (!exact_full_flatten && remaining <= tol) {
                break;
            }
            let send_qty = if exact_full_flatten {
                remaining
            } else if heavy_step > 0.0 {
                align_down(to_decimal(remaining), to_decimal(heavy_step))
                    .to_f64()
                    .unwrap_or(remaining)
            } else {
                remaining
            };
            if send_qty <= POS_EPS {
                break;
            }
            let slip = slip_bps / 10_000.0;
            let limit_px = if close_side == "buy" {
                heavy_px * (1.0 + slip)
            } else {
                (heavy_px * (1.0 - slip)).max(1e-9)
            };
            let req = OrderRequest {
                exchange_id: heavy_leg.exchange_id.clone(),
                account_id: heavy_leg.account_id.clone(),
                symbol: heavy_leg.symbol.clone(),
                side: close_side.to_string(),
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
            match self.place_and_settle(req, origin).await {
                Ok(ord) => {
                    let filled = verified_filled_qty(&ord);
                    remaining = (remaining - filled).max(0.0);
                    if remaining <= POS_EPS || (!exact_full_flatten && remaining <= tol) {
                        break;
                    }
                }
                Err(err) => {
                    let msg = err.to_string();
                    if err.is_min_notional() {
                        tracing::info!(
                            "[rescue:{strategy_id}] reduce_only ladder stopped early on MinNotional: {msg}"
                        );
                        return true;
                    }
                    tracing::warn!(
                        "[rescue:{strategy_id}] reduce_only tier ({slip_bps} bps) failed: {msg}"
                    );
                }
            }
        }
        false
    }
}

fn verified_filled_qty(ord: &OrderInfo) -> f64 {
    if ord.filled_quantity.is_finite() && ord.filled_quantity > 0.0 {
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
        AccountLive, Instrument, LivePosition, Order, PriceLevel, PrivateEvent, PrivateVenue, RejectReason, TradeInfo,
        VenueError, VenueResult,
    };
    use deun_execution::{AccountManager, ExecutionEvent, OrderStore, ReconcileEngine};
    use deun_market_data::MarketCatalog;
    use std::sync::Mutex;
    use tokio::sync::broadcast;

    struct RescueMockVenue {
        id: String,
        pos_qty: Mutex<f64>,
        orders: Mutex<Vec<OrderRequest>>,
        reject_small_reduce_only: bool,
        reject_all_orders: bool,
        max_fill_qty: Option<f64>,
    }

    impl RescueMockVenue {
        fn new(id: &str, init_qty: f64, reject_small_reduce_only: bool) -> Self {
            Self {
                id: id.into(),
                pos_qty: Mutex::new(init_qty),
                orders: Mutex::new(Vec::new()),
                reject_small_reduce_only,
                reject_all_orders: false,
                max_fill_qty: None,
            }
        }

        fn rejecting_all(id: &str, init_qty: f64) -> Self {
            Self {
                id: id.into(),
                pos_qty: Mutex::new(init_qty),
                orders: Mutex::new(Vec::new()),
                reject_small_reduce_only: false,
                reject_all_orders: true,
                max_fill_qty: None,
            }
        }
    }

    #[async_trait]
    impl PrivateVenue for RescueMockVenue {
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
            if self.reject_all_orders {
                return Err(VenueError::rejected_with(
                    None,
                    RejectReason::SymbolRestricted,
                    "market halted",
                ));
            }
            let notional = req.quantity * req.price.unwrap_or(100.0);
            if self.reject_small_reduce_only && req.reduce_only && notional < 10.0 {
                return Err(VenueError::rejected_with(
                    None,
                    RejectReason::MinNotional,
                    "Order must have minimum value of $10 (MinTradeNtl)",
                ));
            }
            let fill_qty = self
                .max_fill_qty
                .map(|cap| req.quantity.min(cap))
                .unwrap_or(req.quantity);
            let is_partial = fill_qty + 1e-12 < req.quantity;
            let signed = if req.side == "buy" {
                fill_qty
            } else {
                -fill_qty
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
                filled_quantity: fill_qty,
                average_fill_price: req.price,
                status: if is_partial {
                    OrderStatus::Canceled
                } else {
                    OrderStatus::Filled
                },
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

    async fn setup_rescue(
        va: Arc<RescueMockVenue>,
        vb: Arc<RescueMockVenue>,
        avail_b: Option<f64>,
    ) -> (RescueEngine, LegRef, LegRef) {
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
        accounts
            .register_venue("acc-a".into(), "ex-a".into(), va, false)
            .await
            .unwrap();
        accounts
            .register_venue("acc-b".into(), "ex-b".into(), vb, false)
            .await
            .unwrap();
        if let Some(av) = avail_b {
            let _ = accounts.private_event_tx().send(PrivateEvent::AccountUpdated(AccountLive {
                account_id: "acc-b".into(),
                adapter_id: "ex-b".into(),
                wallet_key: Some("0x0".into()),
                status: "connected".into(),
                latency_ms: Some(10),
                equity_usd: av,
                available_usd: Some(av),
                pnl_usd: Some(0.0),
                currency: "USDC".into(),
                positions: vec![],
                error: None,
                source: "ws".into(),
                degraded: false,
                ts: now_ms(),
            }));
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let reconcile = Arc::new(ReconcileEngine::new(
            Arc::clone(&accounts),
            Arc::clone(&orders),
            tx.clone(),
        ).with_stable_check_interval_ms(10));
        let exec = Arc::new(ExecutionEngine::new(
            accounts, orders, catalog, reconcile, tx,
        ));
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
        (RescueEngine::new(exec), leg_a, leg_b)
    }

    fn simple_book(ex: &str, bid: f64, ask: f64, sz: f64) -> OrderBook {
        OrderBook {
            adapter_id: ex.into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(bid, sz)],
            asks: vec![PriceLevel(ask, sz)],
            ts: now_ms(),
        }
    }

    #[test]
    fn rescue_slippage_ladder_escalates_and_caps_at_80_bps() {
        let ladder = rescue_slippage_ladder(20.0);
        assert_eq!(ladder, [20.0, 30.0, 45.0, 70.0]);
        let capped = rescue_slippage_ladder(50.0);
        assert_eq!(capped, [50.0, 75.0, 80.0, 80.0]);
    }

    #[tokio::test]
    async fn branch_a_carries_micro_imbalance_below_min_notional() {
        // Both legs non-zero: +2.05 vs -2.00 -> net delta 0.05 * $100 = $5 < $10 min_notional.
        let va = Arc::new(RescueMockVenue::new("ex-a", 2.05, true));
        let vb = Arc::new(RescueMockVenue::new("ex-b", -2.00, true));
        let (rescue, leg_a, leg_b) = setup_rescue(va.clone(), vb.clone(), Some(500.0)).await;

        let res = rescue
            .rescue_full(
                "s-micro",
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
                    grace_ms: 0,
                    ..RescueContext::default()
                },
            )
            .await;

        assert_eq!(res.action, RescueAction::CarryMicroImbalance);
        assert!(!res.bump_and_flatten_used);
        assert!(va.orders.lock().unwrap().is_empty());
        assert!(vb.orders.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn branch_a_prefers_cheaper_light_leg_topup_on_open() {
        // Open-induced gap: A=+1.0, B=-0.5 -> delta=0.5 ($50).
        // Light leg B has tight book & $500 margin; top-up cost < heavy-leg close cost (2x fee + spread).
        let va = Arc::new(RescueMockVenue::new("ex-a", 1.0, true));
        let vb = Arc::new(RescueMockVenue::new("ex-b", -0.5, true));
        let (rescue, leg_a, leg_b) = setup_rescue(va.clone(), vb.clone(), Some(500.0)).await;

        let res = rescue
            .rescue_full(
                "s-topup",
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
                    leverage_a: 5.0,
                    leverage_b: 5.0,
                    grace_ms: 0,
                    is_open_trade: true,
                    fee_bps_a: 4.5,
                    fee_bps_b: 4.5,
                    book_a: Some(simple_book("ex-a", 99.95, 100.05, 10.0)),
                    book_b: Some(simple_book("ex-b", 99.99, 100.01, 10.0)),
                    ..RescueContext::default()
                },
            )
            .await;

        assert_eq!(res.action, RescueAction::FlattenedExposedLeg);
        assert!((*va.pos_qty.lock().unwrap() - 1.0).abs() < 1e-9);
        assert!((*vb.pos_qty.lock().unwrap() + 1.0).abs() < 1e-9);
        assert!(va.orders.lock().unwrap().is_empty());
        assert_eq!(vb.orders.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn branch_b_direct_reduce_only_flattens_dust_without_bump() {
        // Single-leg dust +0.05 ($5 < $10), venue accepts reduce_only -> NO bump_and_flatten needed!
        let va = Arc::new(RescueMockVenue::new("ex-a", 0.05, false));
        let vb = Arc::new(RescueMockVenue::new("ex-b", 0.0, false));
        let (rescue, leg_a, leg_b) = setup_rescue(va.clone(), vb.clone(), None).await;

        let res = rescue
            .rescue_full(
                "s-direct-dust",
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
                    grace_ms: 0,
                    ..RescueContext::default()
                },
            )
            .await;

        assert_eq!(res.action, RescueAction::FlattenedExposedLeg);
        assert!(!res.bump_and_flatten_used);
        assert!(va.pos_qty.lock().unwrap().abs() < 1e-9);
        assert_eq!(va.orders.lock().unwrap().len(), 1);
        assert!(va.orders.lock().unwrap()[0].reduce_only);
    }

    #[tokio::test]
    async fn branch_b_min_notional_triggers_single_bump_and_flatten() {
        // Single-leg dust +0.05 ($5 < $10), venue rejects reduce_only with MinNotional
        // -> early-stops ladder on first rejection, then calls bump_and_flatten_leg strictly once.
        let va = Arc::new(RescueMockVenue::new("ex-a", 0.05, true));
        let vb = Arc::new(RescueMockVenue::new("ex-b", 0.0, true));
        let (rescue, leg_a, leg_b) = setup_rescue(va.clone(), vb.clone(), None).await;

        let res = rescue
            .rescue_full(
                "s-bump",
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
                    grace_ms: 0,
                    ..RescueContext::default()
                },
            )
            .await;

        assert_eq!(res.action, RescueAction::BumpedAndFlattened);
        assert!(res.bump_and_flatten_used);
        assert!(va.pos_qty.lock().unwrap().abs() < 1e-9);
        let sent_a = va.orders.lock().unwrap();
        let non_reduce_bumps = sent_a.iter().filter(|o| !o.reduce_only).count();
        assert_eq!(non_reduce_bumps, 1, "bump MUST execute strictly once");
        assert_eq!(
            sent_a.len(),
            3,
            "1 rejected reduce_only + 1 bump + 1 flatten = 3 orders, got {}",
            sent_a.len()
        );
    }

    #[tokio::test]
    async fn branch_b_returns_failed_when_flatten_rejected_non_min_notional() {
        let va = Arc::new(RescueMockVenue::rejecting_all("ex-a", 0.05));
        let vb = Arc::new(RescueMockVenue::new("ex-b", 0.0, false));
        let (rescue, leg_a, leg_b) = setup_rescue(va.clone(), vb.clone(), None).await;

        let res = rescue
            .rescue_full(
                "s-fail",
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
                    grace_ms: 0,
                    ..RescueContext::default()
                },
            )
            .await;

        assert_eq!(res.action, RescueAction::Failed);
        assert!(!res.bump_and_flatten_used);
    }

    #[tokio::test]
    async fn same_direction_double_exposure_flattens_both_legs_for_long_and_short() {
        for (qty_a, qty_b, expect_side) in [(0.5, 0.5, "sell"), (-0.5, -0.5, "buy")] {
            let (tx, _rx) = tokio::sync::broadcast::channel(32);
            let orders = Arc::new(deun_execution::OrderStore::new());
            let accounts = Arc::new(deun_execution::AccountManager::new(
                Arc::clone(&orders),
                tx.clone(),
            ));
            let catalog = Arc::new(deun_market_data::MarketCatalog::new());
            let reconcile = Arc::new(
                deun_execution::ReconcileEngine::new(
                    Arc::clone(&accounts),
                    Arc::clone(&orders),
                    tx.clone(),
                )
                .with_poll_steps(vec![0])
                .with_settle_poll_steps(vec![0])
                .with_stable_check_interval_ms(0),
            );
            let va = Arc::new(RescueMockVenue::new("hyperliquid", qty_a, false));
            let vb = Arc::new(RescueMockVenue::new("lighter", qty_b, false));
            accounts
                .register_venue("acc-a".into(), "hyperliquid".into(), va.clone(), false)
                .await
                .unwrap();
            accounts
                .register_venue("acc-b".into(), "lighter".into(), vb.clone(), false)
                .await
                .unwrap();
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
                exchange_id: "hyperliquid".into(),
                symbol: "BTC".into(),
            };
            let leg_b = LegRef {
                account_id: "acc-b".into(),
                exchange_id: "lighter".into(),
                symbol: "BTC".into(),
            };
            let res = rescue
                .rescue_full(
                    "s-same-dir",
                    &leg_a,
                    &leg_b,
                    90000.0,
                    90000.0,
                    20.0,
                    1e-4,
                    RescueContext {
                        step_a: 0.001,
                        step_b: 0.001,
                        grace_ms: 0,
                        ..RescueContext::default()
                    },
                )
                .await;
            assert_eq!(res.action, RescueAction::FlattenedExposedLeg);
            assert!(res.check.qty_a.abs() <= 1e-4);
            assert!(res.check.qty_b.abs() <= 1e-4);
            let oa = va.orders.lock().unwrap();
            let ob = vb.orders.lock().unwrap();
            assert_eq!(oa.len(), 1);
            assert_eq!(ob.len(), 1);
            assert_eq!(oa[0].side, expect_side);
            assert!(oa[0].reduce_only);
            assert_eq!(ob[0].side, expect_side);
            assert!(ob[0].reduce_only);
        }
    }

    #[tokio::test]
    async fn same_direction_double_exposure_returns_failed_when_one_leg_cannot_flatten() {
        let (tx, _rx) = tokio::sync::broadcast::channel(32);
        let orders = Arc::new(deun_execution::OrderStore::new());
        let accounts = Arc::new(deun_execution::AccountManager::new(
            Arc::clone(&orders),
            tx.clone(),
        ));
        let catalog = Arc::new(deun_market_data::MarketCatalog::new());
        let reconcile = Arc::new(
            deun_execution::ReconcileEngine::new(
                Arc::clone(&accounts),
                Arc::clone(&orders),
                tx.clone(),
            )
            .with_poll_steps(vec![0])
            .with_settle_poll_steps(vec![0])
            .with_stable_check_interval_ms(0),
        );
        let va = Arc::new(RescueMockVenue::new("hyperliquid", 0.5, false));
        let mut vb_raw = RescueMockVenue::new("lighter", 0.5, false);
        vb_raw.reject_all_orders = true;
        let vb = Arc::new(vb_raw);
        accounts
            .register_venue("acc-a".into(), "hyperliquid".into(), va, false)
            .await
            .unwrap();
        accounts
            .register_venue("acc-b".into(), "lighter".into(), vb, false)
            .await
            .unwrap();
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
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
        };
        let leg_b = LegRef {
            account_id: "acc-b".into(),
            exchange_id: "lighter".into(),
            symbol: "BTC".into(),
        };
        let res = rescue
            .rescue_full(
                "s-same-fail",
                &leg_a,
                &leg_b,
                90000.0,
                90000.0,
                20.0,
                1e-4,
                RescueContext {
                    step_a: 0.001,
                    step_b: 0.001,
                    grace_ms: 0,
                    ..RescueContext::default()
                },
            )
            .await;
        assert_eq!(res.action, RescueAction::Failed);
    }

    #[tokio::test]
    async fn passive_patrol_ws_flash0_but_rest_matched_returns_already_matched_zero_orders() {
        let (tx, _rx) = tokio::sync::broadcast::channel(32);
        let orders = Arc::new(deun_execution::OrderStore::new());
        let accounts = Arc::new(deun_execution::AccountManager::new(
            Arc::clone(&orders),
            tx.clone(),
        ));
        let catalog = Arc::new(deun_market_data::MarketCatalog::new());
        let reconcile = Arc::new(
            deun_execution::ReconcileEngine::new(
                Arc::clone(&accounts),
                Arc::clone(&orders),
                tx.clone(),
            )
            .with_poll_steps(vec![0])
            .with_settle_poll_steps(vec![0])
            .with_stable_check_interval_ms(0),
        );
        // Authoritative REST reports balanced hedged positions (+0.5 / -0.5) despite WS flash-0.
        let va = Arc::new(RescueMockVenue::new("hyperliquid", 0.5, false));
        let vb = Arc::new(RescueMockVenue::new("lighter", -0.5, false));
        accounts
            .register_venue("acc-a".into(), "hyperliquid".into(), va.clone(), false)
            .await
            .unwrap();
        accounts
            .register_venue("acc-b".into(), "lighter".into(), vb.clone(), false)
            .await
            .unwrap();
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
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
        };
        let leg_b = LegRef {
            account_id: "acc-b".into(),
            exchange_id: "lighter".into(),
            symbol: "BTC".into(),
        };
        let res = rescue
            .rescue_full(
                "s-flash0-ok",
                &leg_a,
                &leg_b,
                90000.0,
                90000.0,
                20.0,
                1e-4,
                RescueContext {
                    step_a: 0.001,
                    step_b: 0.001,
                    last_trade_ts_ms: 0,
                    grace_ms: 0,
                    is_open_trade: false,
                    ..RescueContext::default()
                },
            )
            .await;
        assert_eq!(res.action, RescueAction::AlreadyMatched);
        assert!(va.orders.lock().unwrap().is_empty());
        assert!(vb.orders.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn rescue_branch_b_partial_topup_unwinds_only_remaining_excess() {
        // Initial single-leg exposure: A = +1.0, B = 0.0.
        // Light-leg B top-up partially fills -0.5 (leaving A = +1.0, B = -0.5).
        // Fallback MUST unwind ONLY 0.5 of A (never 1.0), ending balanced at +0.5 / -0.5.
        let va = Arc::new(RescueMockVenue::new("ex-a", 1.0, false));
        let mut vb_raw = RescueMockVenue::new("ex-b", 0.0, false);
        vb_raw.max_fill_qty = Some(0.5);
        let vb = Arc::new(vb_raw);
        let (rescue, leg_a, leg_b) = setup_rescue(va.clone(), vb.clone(), Some(500.0)).await;

        let res = rescue
            .rescue_full(
                "s-branch-b-partial",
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
                    leverage_a: 5.0,
                    leverage_b: 5.0,
                    last_trade_ts_ms: 0,
                    grace_ms: 0,
                    is_open_trade: true,
                    fee_bps_a: 10.0, // heavy leg more expensive => try light-leg top-up first
                    fee_bps_b: 1.0,
                    book_a: None,
                    book_b: None,
                },
            )
            .await;

        assert_ne!(res.action, RescueAction::Failed, "detail: {}", res.detail);
        assert_eq!(res.action, RescueAction::FlattenedExposedLeg);
        assert!((*va.pos_qty.lock().unwrap() - 0.5).abs() < 1e-6);
        assert!((*vb.pos_qty.lock().unwrap() + 0.5).abs() < 1e-6);

        // Verify A received a reduce_only sell of 0.5 (NOT 1.0).
        let a_orders = va.orders.lock().unwrap();
        assert_eq!(a_orders.len(), 1);
        assert_eq!(a_orders[0].side, "sell");
        assert!(a_orders[0].reduce_only);
        assert!((a_orders[0].quantity - 0.5).abs() < 1e-6);
    }

    #[tokio::test]
    async fn rescue_branch_a_partial_topup_unwinds_only_remaining_excess() {
        // Initial both-nonzero imbalance: A = +1.0, B = -0.2 (excess = 0.8).
        // Light-leg B top-up partially fills -0.5 (leaving A = +1.0, B = -0.7, remaining excess = 0.3).
        // Fallback MUST unwind ONLY 0.3 of A (never 0.8), ending balanced at +0.7 / -0.7.
        let va = Arc::new(RescueMockVenue::new("ex-a", 1.0, false));
        let mut vb_raw = RescueMockVenue::new("ex-b", -0.2, false);
        vb_raw.max_fill_qty = Some(0.5);
        let vb = Arc::new(vb_raw);
        let (rescue, leg_a, leg_b) = setup_rescue(va.clone(), vb.clone(), Some(500.0)).await;

        let res = rescue
            .rescue_full(
                "s-branch-a-partial",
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
                    leverage_a: 5.0,
                    leverage_b: 5.0,
                    last_trade_ts_ms: 0,
                    grace_ms: 0,
                    is_open_trade: true,
                    fee_bps_a: 10.0, // heavy leg more expensive => try light-leg top-up first
                    fee_bps_b: 1.0,
                    book_a: None,
                    book_b: None,
                },
            )
            .await;

        assert_ne!(res.action, RescueAction::Failed, "detail: {}", res.detail);
        assert_eq!(res.action, RescueAction::FlattenedExposedLeg);
        assert!((*va.pos_qty.lock().unwrap() - 0.7).abs() < 1e-6);
        assert!((*vb.pos_qty.lock().unwrap() + 0.7).abs() < 1e-6);

        // Verify A received a reduce_only sell of 0.3 (NOT 0.8).
        let a_orders = va.orders.lock().unwrap();
        assert_eq!(a_orders.len(), 1);
        assert_eq!(a_orders[0].side, "sell");
        assert!(a_orders[0].reduce_only);
        assert!((a_orders[0].quantity - 0.3).abs() < 1e-6);
    }
}
