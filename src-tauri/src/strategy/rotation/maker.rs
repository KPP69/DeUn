//! Maker+Taker hybrid execution engine and orphan rollback ladder for `费率对冲轮换`.
//!
//! Lives under `strategy/rotation/maker.rs` (respecting DeUn's static gate banning
//! `execution/maker.rs`) and routes 100% of exchange writes through `crate::execution`
//! (`place_order`, `cancel_order`, `flatten_leg_with_steps`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::core::error::{classify_order_error, is_trading_bound_error, OrderErrorKind};
use crate::core::types::{OrderInfo, OrderStatus};
use crate::core::util::{fmt_num, now_ms};
use crate::execution::{self, ExecDeps, PlaceIntent};
use crate::strategy::funding::{resolve_maker_role_with_caps, FundingLegInput, MakerFeeRole};

/// Taker hedge slippage allowance (bps) once the Maker leg fills.
pub const HEDGE_SLIPPAGE_BPS: f64 = 25.0;

/// Resting Maker order poll cadence (ms) for fast adverse-selection cancellation.
pub const MAKER_POLL_MS: u64 = 100;

/// Adverse Taker-leg price drift (bps) that triggers immediate cancellation of a 0-filled Maker order.
pub const ADVERSE_TAKER_DRIFT_BPS: f64 = 6.0;

/// Number of top book levels inspected for Order-Book Imbalance (OBI) toxic-fill protection.
pub const OBI_DEPTH_LEVELS: usize = 3;

/// Opposing top-`OBI_DEPTH_LEVELS` imbalance threshold that steps a Maker quote back by `+1` tick.
pub const OBI_STEP_BACK_THRESHOLD: f64 = 0.70;

/// Extreme opposing top-`OBI_DEPTH_LEVELS` imbalance threshold that cancels a 0-filled resting Maker quote.
pub const OBI_CANCEL_THRESHOLD: f64 = 0.80;

/// Compute top-`levels` order-book imbalance `(bid_vol - ask_vol) / (bid_vol + ask_vol)` in `[-1.0, 1.0]`.
/// Returns `None` when total visible depth across `levels` is zero or non-finite.
pub fn orderbook_top_imbalance(
    book: &crate::core::types::OrderBook,
    levels: usize,
) -> Option<f64> {
    if levels == 0 {
        return None;
    }
    let bid_vol: f64 = book
        .bids
        .iter()
        .take(levels)
        .map(|l| l.1)
        .filter(|q| q.is_finite() && *q > 0.0)
        .sum();
    let ask_vol: f64 = book
        .asks
        .iter()
        .take(levels)
        .map(|l| l.1)
        .filter(|q| q.is_finite() && *q > 0.0)
        .sum();
    let total = bid_vol + ask_vol;
    if !total.is_finite() || total <= 0.0 {
        return None;
    }
    let obi = (bid_vol - ask_vol) / total;
    obi.is_finite().then_some(obi)
}

/// True when `obi` indicates strong adverse flow opposing a resting Maker order on `side`.
pub fn is_toxic_obi(side: &str, obi: f64, threshold: f64) -> bool {
    if !obi.is_finite() || !threshold.is_finite() {
        return false;
    }
    if side == "buy" {
        obi < -threshold
    } else {
        obi > threshold
    }
}

/// Progressive orphan rollback slippage ladder (bps), capped at 150 bps.
pub const ORPHAN_SLIPPAGE_STEPS: &[f64] = &[3.0, 6.0, 10.0, 15.0, 30.0, 60.0, 100.0, 150.0];

/// Minimum remaining hold time (seconds) to allow a position top-up.
pub const TOPUP_MIN_LEFT_SEC: i64 = 300;

/// Minimum missing fraction (`2%`) before attempting a top-up.
pub const TOPUP_MIN_FRACTION: f64 = 0.02;

/// Structured reason why a resting Maker wait exited without filling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MakerStopReason {
    AdverseDrift,
    ToxicObi,
    Timeout,
    CanceledByFlag,
    PostOnlyRejected,
}

/// Fill metadata captured when an orphan leg is flattened via `ORPHAN_SLIPPAGE_STEPS`.
#[derive(Debug, Clone, PartialEq)]
pub struct RollbackFill {
    pub qty: f64,
    pub avg_px: f64,
    pub closed_at: i64,
}

/// Orphan roundtrip details propagated to `exec.rs` for PnL recording via `round_tracker`.
#[derive(Debug, Clone, PartialEq)]
pub struct OrphanRollbackInfo {
    pub leg_exchange: String,
    pub leg_account_id: String,
    pub opened_long: bool,
    pub qty: f64,
    pub entry_px: f64,
    pub exit_px: f64,
    pub opened_at: i64,
    pub closed_at: i64,
    /// `true` for pure single-leg rollback (no matched hedged leg); `false` for partial-open excess.
    pub allow_real_fee_lookup: bool,
}

/// Returns `true` when `desired_px` is within `0.5 * tick_size` of `resting_px`,
/// meaning the resting Maker order should be kept in place to preserve FIFO queue priority.
pub fn should_keep_resting_price(resting_px: f64, desired_px: f64, tick_size: f64) -> bool {
    if !resting_px.is_finite() || !desired_px.is_finite() || !tick_size.is_finite() {
        return false;
    }
    if resting_px <= 0.0 || desired_px <= 0.0 || tick_size <= 0.0 {
        return false;
    }
    (desired_px - resting_px).abs() < 0.5 * tick_size
}

/// Outcome of executing a two-leg open or close batch.
#[derive(Debug, Clone)]
pub enum TwoLegOutcome {
    /// Both legs filled cleanly and are hedged.
    Hedged {
        filled_qty: f64,
        avg_px: f64,
        /// Actual average fill price for `leg_a` when reported by the exchange.
        avg_px_a: Option<f64>,
        /// Actual average fill price for `leg_b` when reported by the exchange.
        avg_px_b: Option<f64>,
        /// Excess leg rollback metadata when a partial-open hedge rolled back the unmatched qty.
        orphan_rollback: Option<OrphanRollbackInfo>,
    },
    /// Neither leg filled (or clean zero-fill timeout).
    NoFill {
        reason: String,
        stop_reason: Option<MakerStopReason>,
    },
    /// One leg filled and was rolled back flat via `ORPHAN_SLIPPAGE_STEPS`.
    RolledBack {
        reason: String,
        orphan_rollback: Option<OrphanRollbackInfo>,
    },
    /// Venue returned a trading price-bound error -> pause 30 min.
    TradingBound { reason: String },
    /// Non-flat residual exposure remains -> transition to `Reconciling`.
    /// Optional `filled_a`/`avg_a` and `filled_b`/`avg_b` preserve already-closed leg fills
    /// so `run_close` can record realized PnL into `closed_tranche_*` before reconciling.
    Imbalanced {
        reason: String,
        filled_a: f64,
        avg_a: Option<f64>,
        filled_b: f64,
        avg_b: Option<f64>,
    },
}

/// Parameters for one leg in a two-leg execution.
#[derive(Debug, Clone)]
pub struct LegExecSpec {
    pub account_id: String,
    pub exchange_id: String,
    pub symbol: String,
    pub side: String, // "buy" | "sell"
    pub mark_px: f64,
    pub reduce_only: bool,
    pub taker_fee: f64,
    pub maker_fee: f64,
}

/// Compute an aggressive IOC limit price given `side` and `slippage_bps`.
pub fn ioc_price(mark_px: f64, side: &str, slippage_bps: f64) -> f64 {
    if !mark_px.is_finite() || mark_px <= 0.0 {
        return 0.0;
    }
    let safe_slip = if slippage_bps.is_finite() {
        slippage_bps.clamp(0.0, 300.0)
    } else {
        0.0
    };
    let frac = safe_slip / 10_000.0;
    if side == "buy" {
        mark_px * (1.0 + frac)
    } else {
        (mark_px * (1.0 - frac)).max(f64::EPSILON)
    }
}

/// Best-effort cancel for a non-terminal order, falling back to `client_order_id`
/// when the venue `order_id` is empty. Returns the refreshed `OrderInfo` from the
/// cancel response or local order store when available, logging any cancel error.
async fn best_effort_cancel_non_terminal(
    exec: &ExecDeps,
    leg: &LegExecSpec,
    order: &OrderInfo,
) -> Option<OrderInfo> {
    if order.status.is_terminal() {
        return Some(order.clone());
    }
    let cancel_id = if order.order_id.trim().is_empty() {
        order.client_order_id.as_str()
    } else {
        order.order_id.as_str()
    };
    match execution::cancel_order(exec, &leg.account_id, cancel_id, &leg.symbol).await {
        Ok(canceled) => Some(canceled),
        Err(e) => {
            tracing::warn!(
                "[maker] cancel_order failed for {} {} ({}): {e}",
                leg.exchange_id,
                leg.symbol,
                cancel_id
            );
            exec.bus.log(
                "warn",
                "委托",
                format!(
                    "[撤单失败] {} {} ({cancel_id})：{e}",
                    crate::core::util::exchange_label(&leg.exchange_id),
                    leg.symbol
                ),
            );
            exec.orders.get(&order.client_order_id)
        }
    }
}

fn refresh_order(exec: &ExecDeps, ord: &mut OrderInfo) {
    if let Some(latest) = exec.orders.get(&ord.client_order_id) {
        *ord = latest;
    }
}

fn positive_avg_px(order: &OrderInfo) -> Option<f64> {
    order
        .average_fill_price
        .filter(|p| p.is_finite() && *p > 0.0)
}

fn blend_fill_px(avg_a: Option<f64>, avg_b: Option<f64>, mark_a: f64, mark_b: f64) -> f64 {
    match (avg_a, avg_b) {
        (Some(a), Some(b)) => (a + b) * 0.5,
        (Some(a), None) => a,
        (None, Some(b)) => b,
        (None, None) => (mark_a + mark_b) * 0.5,
    }
}

fn resolve_hedge_slippage_bps(order_slippage_bps: f64) -> f64 {
    if order_slippage_bps.is_finite() && order_slippage_bps > 0.0 {
        order_slippage_bps
    } else {
        HEDGE_SLIPPAGE_BPS
    }
}

fn is_adverse_drift(exec: &ExecDeps, leg: &LegExecSpec, init_ref: f64, now_t: i64) -> bool {
    if init_ref <= 0.0 {
        return false;
    }
    let live_ref = fresh_taker_ref_price(exec, leg, now_t);
    if !live_ref.is_finite() || live_ref <= 0.0 {
        return false;
    }
    let adverse_bps = if leg.side == "buy" {
        (live_ref - init_ref) / init_ref * 10_000.0
    } else {
        (init_ref - live_ref) / init_ref * 10_000.0
    };
    adverse_bps > ADVERSE_TAKER_DRIFT_BPS
}

fn is_maker_obi_toxic(exec: &ExecDeps, leg: &LegExecSpec, now_t: i64) -> bool {
    let key = (leg.exchange_id.clone(), leg.symbol.clone());
    exec.bus
        .get_book(&leg.exchange_id, &leg.symbol)
        .filter(|b| exec.streams.is_fresh_at(&key, Some(b.ts), now_t))
        .and_then(|b| orderbook_top_imbalance(&b, OBI_DEPTH_LEVELS))
        .is_some_and(|obi| is_toxic_obi(&leg.side, obi, OBI_CANCEL_THRESHOLD))
}

async fn rollback_orphan_leg(
    exec: &ExecDeps,
    leg: &LegExecSpec,
    qty: f64,
    origin: &str,
) -> Result<RollbackFill, String> {
    let rollback_side = if leg.side == "buy" { "sell" } else { "buy" };
    let rollback_spec = LegExecSpec {
        side: rollback_side.to_string(),
        reduce_only: true,
        ..leg.clone()
    };
    let fresh_ref_px = fresh_taker_ref_price(exec, &rollback_spec, now_ms());
    execution::flatten_leg_with_steps(
        exec,
        &execution::FlattenLegParams {
            account_id: &leg.account_id,
            exchange_id: &leg.exchange_id,
            symbol: &leg.symbol,
            original_side: &leg.side,
            excess: qty,
            fallback_px: fresh_ref_px,
            origin: &format!("{origin}:orphan"),
            base_slippage_bps: 0.0,
        },
        ORPHAN_SLIPPAGE_STEPS,
    )
    .await
    .map(|o| {
        let exit_px = positive_avg_px(&o).unwrap_or(fresh_ref_px);
        RollbackFill {
            qty: o.filled_quantity,
            avg_px: exit_px,
            closed_at: now_ms(),
        }
    })
}

fn leg_tick_size(exec: &ExecDeps, leg: &LegExecSpec) -> f64 {
    exec.catalog
        .get_exact(&leg.exchange_id, &leg.symbol)
        .and_then(|i| i.tick_size)
        .filter(|t| t.is_finite() && *t > 0.0)
        .unwrap_or_else(|| (leg.mark_px * 1e-4).max(1e-8))
}

/// Resolve a fresh live reference price for a Taker IOC hedge after a Maker wait:
/// 1. Live `EventBus` top-of-book (best ask for buy, best bid for sell), only if
///    fresh via `exec.streams.is_fresh_at` and non-empty/uncrossed (`bid < ask`).
/// 2. `MarketCatalog` quote price (`get_quote_px`).
/// 3. Fallback `taker_leg.mark_px`.
fn fresh_taker_ref_price(exec: &ExecDeps, taker_leg: &LegExecSpec, now: i64) -> f64 {
    let key = (taker_leg.exchange_id.clone(), taker_leg.symbol.clone());
    if let Some(book) = exec.bus.get_book(&taker_leg.exchange_id, &taker_leg.symbol) {
        if exec.streams.is_fresh_at(&key, Some(book.ts), now) {
            if let (Some(bid_lvl), Some(ask_lvl)) = (book.bids.first(), book.asks.first()) {
                let (bid, ask) = (bid_lvl.0, ask_lvl.0);
                if bid.is_finite() && ask.is_finite() && bid > 0.0 && bid < ask {
                    return if taker_leg.side == "buy" { ask } else { bid };
                }
            }
        }
    }
    exec.catalog
        .get_quote_px(&taker_leg.exchange_id, &taker_leg.symbol)
        .filter(|p| p.is_finite() && *p > 0.0)
        .unwrap_or(taker_leg.mark_px)
}

/// Compute a passive top-of-book Post-Only price stepped back by `extra_ticks`.
pub fn passive_maker_price(
    exec: &ExecDeps,
    leg: &LegExecSpec,
    extra_ticks: u32,
) -> f64 {
    let tick = leg_tick_size(exec, leg);
    let key = (leg.exchange_id.clone(), leg.symbol.clone());
    let now = now_ms();
    let fresh_book = exec
        .bus
        .get_book(&leg.exchange_id, &leg.symbol)
        .filter(|b| {
            if leg.reduce_only {
                exec.streams.is_fresh_at(&key, Some(b.ts), now)
            } else {
                exec.streams.is_entry_fresh_at(&key, Some(b.ts), now)
            }
        });
    let obi_extra: u32 = fresh_book
        .as_deref()
        .and_then(|b| orderbook_top_imbalance(b, OBI_DEPTH_LEVELS))
        .filter(|&obi| is_toxic_obi(&leg.side, obi, OBI_STEP_BACK_THRESHOLD))
        .map(|_| 1)
        .unwrap_or(0);
    let fresh_top = fresh_book.and_then(|b| {
        let bid = b.bids.first()?.0;
        let ask = b.asks.first()?.0;
        if bid.is_finite() && ask.is_finite() && bid > 0.0 && bid < ask {
            Some((bid, ask))
        } else {
            None
        }
    });
    let base = match fresh_top {
        Some((bid, ask)) => {
            if leg.side == "buy" {
                bid
            } else {
                ask
            }
        }
        None => {
            let ref_px = exec
                .catalog
                .get_quote_px(&leg.exchange_id, &leg.symbol)
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(leg.mark_px);
            if leg.side == "buy" {
                ref_px - tick
            } else {
                ref_px + tick
            }
        }
    };
    let step = tick * ((extra_ticks.saturating_add(obi_extra)) as f64);
    if leg.side == "buy" {
        (base - step).max(tick)
    } else {
        base + step
    }
}

/// Taker-anchored Maker price: computes passive Maker BBO price, then ensures it does not
/// worsen the entry/exit basis relative to the live opposite Taker BBO beyond `max_adverse_bps`.
pub fn anchored_maker_price(
    exec: &ExecDeps,
    maker_leg: &LegExecSpec,
    taker_leg: &LegExecSpec,
    extra_ticks: u32,
    anchor_taker_ref: f64,
) -> f64 {
    let passive = passive_maker_price(exec, maker_leg, extra_ticks);
    let live_taker = fresh_taker_ref_price(exec, taker_leg, now_ms());
    if !anchor_taker_ref.is_finite() || anchor_taker_ref <= 0.0 || !live_taker.is_finite() || live_taker <= 0.0 {
        return passive;
    }
    // If Taker leg moved adversely since initial snapshot, shift Maker quote defensively by that delta.
    let drift_frac = if taker_leg.side == "buy" {
        ((live_taker - anchor_taker_ref) / anchor_taker_ref).max(0.0)
    } else {
        ((anchor_taker_ref - live_taker) / anchor_taker_ref).max(0.0)
    };
    if drift_frac <= 0.0 {
        return passive;
    }
    if maker_leg.side == "buy" {
        let raw_tick = leg_tick_size(exec, maker_leg);
        let min_px = if raw_tick.is_finite() && raw_tick > 0.0 {
            raw_tick
        } else {
            f64::EPSILON
        };
        (passive * (1.0 - drift_frac)).max(min_px)
    } else {
        passive * (1.0 + drift_frac)
    }
}

/// Execute a two-leg open or close via DeUn's single write path (`crate::execution`).
///
/// - When `maker_mode` selects a leg whose venue supports `post_only_orders` and
///   `maker_timeout_sec > 0`, places a Post-Only limit order on the Maker leg (repricing
///   up to 3 ticks on `PostOnlyCrossed`), waits up to `maker_timeout_sec` for fill, and
///   immediately hedges the exact filled quantity on the second leg via Taker IOC at
///   `HEDGE_SLIPPAGE_BPS` (with `ORPHAN_SLIPPAGE_STEPS` rollback on hedge failure).
/// - Otherwise executes simultaneous dual-Taker IOC at `order_slippage_bps` with
///   automatic orphan rollback.
/// - Accepts an optional cooperative cancellation flag checked during resting Maker polls
///   so disable/delete/save commands interrupt promptly without waiting for `maker_timeout_sec`.
///
/// Inputs for [`execute_two_leg_with_cancel`].
pub struct TwoLegExecCtx<'a> {
    pub leg_a: &'a LegExecSpec,
    pub leg_b: &'a LegExecSpec,
    pub quantity: f64,
    pub maker_timeout_sec: f64,
    pub order_slippage_bps: f64,
    pub origin: &'a str,
    pub cancel_flag: Option<&'a AtomicBool>,
    pub action_label: &'a str,
}

struct MakerTakerCtx<'a> {
    maker_leg: &'a LegExecSpec,
    taker_leg: &'a LegExecSpec,
    maker_is_a: bool,
    quantity: f64,
    maker_timeout_sec: f64,
    order_slippage_bps: f64,
    origin: &'a str,
    cancel_flag: Option<&'a AtomicBool>,
}

struct OrphanEntryCtx {
    leg_exchange: String,
    leg_account_id: String,
    opened_long: bool,
    entry_px: f64,
    opened_at: i64,
}

struct AsymmetricFillCtx<'a> {
    reduce_only: bool,
    excess_qty: f64,
    hedged_qty: f64,
    filled_a: f64,
    filled_b: f64,
    avg_px: f64,
    avg_px_a: Option<f64>,
    avg_px_b: Option<f64>,
    orphan_ctx: Option<OrphanEntryCtx>,
    close_imbalance_reason: String,
    rollback_ok_reason: String,
    rollback_partial_reason: String,
    rollback_err_prefix: &'a str,
}

pub async fn execute_two_leg_with_cancel(
    exec: &ExecDeps,
    ctx: &TwoLegExecCtx<'_>,
) -> TwoLegOutcome {
    let TwoLegExecCtx {
        leg_a,
        leg_b,
        quantity,
        maker_timeout_sec,
        order_slippage_bps,
        origin,
        cancel_flag,
        action_label,
    } = *ctx;
    if cancel_flag.is_some_and(|f| f.load(Ordering::Relaxed)) {
        return TwoLegOutcome::NoFill {
            reason: "策略已停用或删除，跳过下单".into(),
            stop_reason: Some(MakerStopReason::CanceledByFlag),
        };
    }
    if !quantity.is_finite() || quantity <= 0.0 {
        return TwoLegOutcome::NoFill {
            reason: "下单数量无效".into(),
            stop_reason: None,
        };
    }
    if !leg_a.reduce_only && !leg_b.reduce_only {
        let live_a = exec.sync.get_live(&leg_a.account_id);
        let live_b = exec.sync.get_live(&leg_b.account_id);
        let a_ok = live_a
            .as_ref()
            .is_some_and(|l| l.status == "connected" && !l.degraded && l.ts > 0);
        let b_ok = live_b
            .as_ref()
            .is_some_and(|l| l.status == "connected" && !l.degraded && l.ts > 0);
        if !a_ok || !b_ok {
            return TwoLegOutcome::NoFill {
                reason: "开仓前检测到账户未处于已连接状态，已中止发单".into(),
                stop_reason: None,
            };
        }
        if let Err(e) = execution::preflight_validate_open_pair(
            exec,
            &execution::OpenLegPreflight {
                account_id: &leg_a.account_id,
                symbol: &leg_a.symbol,
                quantity,
                price: leg_a.mark_px,
                reduce_only: false,
            },
            &execution::OpenLegPreflight {
                account_id: &leg_b.account_id,
                symbol: &leg_b.symbol,
                quantity,
                price: leg_b.mark_px,
                reduce_only: false,
            },
        ) {
            return TwoLegOutcome::NoFill {
                reason: format!("开仓前双腿本地校验未通过，已中止发单：{e}"),
                stop_reason: None,
            };
        }
    }

    let a_eligible = crate::venues::by_id(&leg_a.exchange_id)
        .map(|v| {
            let c = v.capabilities();
            c.post_only_orders && c.fast_cancel
        })
        .unwrap_or(false);
    let b_eligible = crate::venues::by_id(&leg_b.exchange_id)
        .map(|v| {
            let c = v.capabilities();
            c.post_only_orders && c.fast_cancel
        })
        .unwrap_or(false);

    let role = if maker_timeout_sec > 0.0 {
        resolve_maker_role_with_caps(
            MakerFeeRole::AutoLowFee,
            &FundingLegInput {
                rate_raw: None,
                next_rate_raw: None,
                interval_hours: None,
                taker_fee: leg_a.taker_fee,
                maker_fee: leg_a.maker_fee,
            },
            &FundingLegInput {
                rate_raw: None,
                next_rate_raw: None,
                interval_hours: None,
                taker_fee: leg_b.taker_fee,
                maker_fee: leg_b.maker_fee,
            },
            a_eligible,
            b_eligible,
        )
    } else {
        MakerFeeRole::None
    };

    let started_ms = now_ms();
    let mode_label = match (maker_timeout_sec > 0.0, role) {
        (true, MakerFeeRole::LegA) if a_eligible => "A腿Maker",
        (true, MakerFeeRole::LegB) if b_eligible => "B腿Maker",
        _ => "双腿IOC",
    };
    let mode_detail = if mode_label == "双腿IOC" {
        format!("模式 {mode_label}")
    } else {
        format!("模式 {mode_label}，超时 {:.0}s", maker_timeout_sec.max(0.0))
    };
    exec.bus.log(
        "info",
        "策略",
        format!(
            "[{action_label}] {} / {} {}，数量 {}，{mode_detail}",
            crate::core::util::exchange_label(&leg_a.exchange_id),
            crate::core::util::exchange_label(&leg_b.exchange_id),
            leg_a.symbol,
            fmt_num(quantity),
        ),
    );

    let outcome = if maker_timeout_sec > 0.0 {
        match role {
            MakerFeeRole::LegA if a_eligible => {
                execute_maker_then_taker(
                    exec,
                    &MakerTakerCtx {
                        maker_leg: leg_a,
                        taker_leg: leg_b,
                        maker_is_a: true,
                        quantity,
                        maker_timeout_sec,
                        order_slippage_bps,
                        origin,
                        cancel_flag,
                    },
                )
                .await
            }
            MakerFeeRole::LegB if b_eligible => {
                execute_maker_then_taker(
                    exec,
                    &MakerTakerCtx {
                        maker_leg: leg_b,
                        taker_leg: leg_a,
                        maker_is_a: false,
                        quantity,
                        maker_timeout_sec,
                        order_slippage_bps,
                        origin,
                        cancel_flag,
                    },
                )
                .await
            }
            _ => execute_dual_ioc(exec, leg_a, leg_b, quantity, order_slippage_bps, origin).await,
        }
    } else {
        execute_dual_ioc(exec, leg_a, leg_b, quantity, order_slippage_bps, origin).await
    };

    let elapsed_sec = (now_ms().saturating_sub(started_ms) as f64) / 1000.0;
    match &outcome {
        TwoLegOutcome::Hedged { filled_qty, avg_px, .. } => {
            exec.bus.log(
                "info",
                "策略",
                format!(
                    "[{action_label}完成] {} 数量 {}，均价 {}，耗时 {:.1}s",
                    leg_a.symbol,
                    fmt_num(*filled_qty),
                    fmt_num(*avg_px),
                    elapsed_sec,
                ),
            );
        }
        TwoLegOutcome::NoFill { reason, .. } => {
            exec.bus.log(
                "info",
                "策略",
                format!(
                    "[{action_label}未成交] {} 耗时 {:.1}s；原因：{reason}",
                    leg_a.symbol,
                    elapsed_sec,
                ),
            );
        }
        TwoLegOutcome::RolledBack { reason, .. } => {
            exec.bus.log(
                "warn",
                "策略",
                format!(
                    "[{action_label}回滚] {} 耗时 {:.1}s；原因：{reason}",
                    leg_a.symbol,
                    elapsed_sec,
                ),
            );
        }
        TwoLegOutcome::Imbalanced { reason, .. } => {
            exec.bus.log(
                "warn",
                "策略",
                format!(
                    "[{action_label}失衡] {} 耗时 {:.1}s；原因：{reason}",
                    leg_a.symbol,
                    elapsed_sec,
                ),
            );
        }
        TwoLegOutcome::TradingBound { reason } => {
            exec.bus.log(
                "error",
                "策略",
                format!(
                    "[{action_label}受限] {} 耗时 {:.1}s；原因：{reason}",
                    leg_a.symbol,
                    elapsed_sec,
                ),
            );
        }
    }

    outcome
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MakerWaitStop {
    Done,
    Timeout,
    CanceledByFlag,
    AdverseDrift,
    ToxicObi,
}

impl MakerWaitStop {
    fn to_stop_reason(self) -> Option<MakerStopReason> {
        match self {
            Self::Done => None,
            Self::Timeout => Some(MakerStopReason::Timeout),
            Self::CanceledByFlag => Some(MakerStopReason::CanceledByFlag),
            Self::AdverseDrift => Some(MakerStopReason::AdverseDrift),
            Self::ToxicObi => Some(MakerStopReason::ToxicObi),
        }
    }
}

async fn wait_resting_notifiers(
    notifiers: &[std::sync::Arc<tokio::sync::Notify>],
    sleep_ms: u64,
) {
    let mut futs: Vec<_> = notifiers.iter().map(|n| Box::pin(n.notified())).collect();
    for f in &mut futs {
        f.as_mut().enable();
    }
    let any_wake = async {
        std::future::poll_fn(|cx| {
            for f in &mut futs {
                if let std::task::Poll::Ready(()) = std::future::Future::poll(f.as_mut(), cx) {
                    return std::task::Poll::Ready(());
                }
            }
            std::task::Poll::Pending
        })
        .await
    };
    tokio::select! {
        biased;
        _ = any_wake => {}
        _ = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
    }
}

async fn monitor_resting_makers(
    notifiers: &[std::sync::Arc<tokio::sync::Notify>],
    maker_timeout_sec: f64,
    mut on_tick: impl FnMut() -> Option<MakerWaitStop>,
) -> MakerWaitStop {
    let deadline_ms = now_ms() + (maker_timeout_sec.clamp(0.0, 600.0) * 1000.0) as i64;
    while now_ms() < deadline_ms {
        if let Some(stop) = on_tick() {
            return stop;
        }
        let remaining_ms = deadline_ms.saturating_sub(now_ms()).max(0) as u64;
        let sleep_ms = MAKER_POLL_MS.min(remaining_ms.max(1));
        wait_resting_notifiers(notifiers, sleep_ms).await;
    }
    MakerWaitStop::Timeout
}

async fn place_post_only_with_price(
    exec: &ExecDeps,
    leg: &LegExecSpec,
    quantity: f64,
    origin: &str,
    cancel_flag: Option<&AtomicBool>,
    price_fn: impl Fn(u32) -> f64,
) -> Result<OrderInfo, String> {
    let mut last_err = "Maker 挂单连续穿过盘口".to_string();
    for attempt in 0..3u32 {
        if cancel_flag.is_some_and(|f| f.load(Ordering::Relaxed)) {
            return Err("策略已停用或删除，取消 Maker 挂单".to_string());
        }
        let intent = PlaceIntent::post_only(
            leg.account_id.clone(),
            leg.symbol.clone(),
            leg.side.clone(),
            quantity,
            price_fn(attempt),
            leg.reduce_only,
            origin,
        );
        match execution::place_order(exec, intent).await {
            Ok(order) => return Ok(order),
            Err(e) => {
                if !is_trading_bound_error(&e)
                    && classify_order_error(&e) == OrderErrorKind::PostOnlyCrossed
                    && attempt < 2
                {
                    last_err = e;
                    continue;
                }
                return Err(e);
            }
        }
    }
    Err(last_err)
}

async fn place_ioc_order(
    exec: &ExecDeps,
    leg: &LegExecSpec,
    quantity: f64,
    slippage_bps: f64,
    origin: &str,
) -> Result<OrderInfo, String> {
    let ref_px = fresh_taker_ref_price(exec, leg, now_ms());
    let px = ioc_price(ref_px, &leg.side, slippage_bps);
    execution::place_order(
        exec,
        PlaceIntent::ioc(
            leg.account_id.clone(),
            leg.symbol.clone(),
            leg.side.clone(),
            quantity,
            px,
            leg.reduce_only,
            origin,
        ),
    )
    .await
}

fn is_non_terminal_order(ord: &OrderInfo) -> bool {
    ord.status == OrderStatus::Unresolved || !ord.status.is_terminal()
}

fn hedged_outcome(
    filled_qty: f64,
    avg_px_a: Option<f64>,
    avg_px_b: Option<f64>,
    mark_a: f64,
    mark_b: f64,
) -> TwoLegOutcome {
    TwoLegOutcome::Hedged {
        filled_qty,
        avg_px: blend_fill_px(avg_px_a, avg_px_b, mark_a, mark_b),
        avg_px_a,
        avg_px_b,
        orphan_rollback: None,
    }
}

async fn execute_maker_then_taker(
    exec: &ExecDeps,
    ctx: &MakerTakerCtx<'_>,
) -> TwoLegOutcome {
    let MakerTakerCtx {
        maker_leg,
        taker_leg,
        maker_is_a,
        quantity,
        maker_timeout_sec,
        order_slippage_bps,
        origin,
        cancel_flag,
    } = *ctx;
    let hedge_slippage_bps = resolve_hedge_slippage_bps(order_slippage_bps);
    let initial_taker_ref = fresh_taker_ref_price(exec, taker_leg, now_ms());
    let maker_opened_at = now_ms();

    // 1. Place Post-Only Maker order, backing off 1 tick on PostOnlyCrossed (up to 3 tries).
    let mut maker_order = match place_post_only_with_price(
        exec,
        maker_leg,
        quantity,
        origin,
        cancel_flag,
        |attempt| anchored_maker_price(exec, maker_leg, taker_leg, attempt, initial_taker_ref),
    )
    .await
    {
        Ok(order) => order,
        Err(e) if is_trading_bound_error(&e) => return TwoLegOutcome::TradingBound { reason: e },
        Err(e) => {
            return TwoLegOutcome::NoFill {
                reason: format!("Maker 挂单失败: {e}"),
                stop_reason: None,
            };
        }
    };

    // 2. Event-driven wait until filled, adverse Taker drift / toxic OBI cancel, flag, or timeout.
    //    On timeout, keep the resting order in place (renewing the window) if price moved < 0.5 tick.
    let notifiers = [
        exec.orders.notifier_for(&maker_order.client_order_id),
        exec.bus.book_notify(&taker_leg.exchange_id, &taker_leg.symbol),
        exec.bus.book_notify(&maker_leg.exchange_id, &maker_leg.symbol),
    ];
    let maker_tick = leg_tick_size(exec, maker_leg);
    let taker_inst = exec
        .catalog
        .get_exact(&taker_leg.exchange_id, &taker_leg.symbol);
    let taker_step = taker_inst
        .as_ref()
        .and_then(|i| i.step_size)
        .filter(|s| s.is_finite() && *s > 0.0)
        .unwrap_or(0.0);
    let taker_min_notional = taker_inst
        .as_ref()
        .and_then(|i| i.min_notional)
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(0.0);
    let is_partial_hedgeable = |filled: f64| -> bool {
        filled.is_finite()
            && filled > 0.0
            && !crate::core::precision::is_order_flat(filled, taker_step)
            && (taker_min_notional <= 0.0
                || !initial_taker_ref.is_finite()
                || initial_taker_ref <= 0.0
                || filled * initial_taker_ref >= taker_min_notional)
    };
    const PARTIAL_FILL_TAIL_SWEEP_MS: i64 = 200;
    const PARTIAL_DUST_ACCUM_MS: i64 = 1_500;
    let mut partial_fill_seen_at_ms: Option<i64> = None;
    let hard_deadline_ms =
        now_ms() + ((maker_timeout_sec * 3.0).max(120.0).clamp(1.0, 600.0) * 1000.0) as i64;
    let stop_reason = loop {
        let now_loop = now_ms();
        let rem_hard_sec = (hard_deadline_ms.saturating_sub(now_loop).max(0) as f64) / 1000.0;
        if rem_hard_sec <= 0.0 {
            break MakerWaitStop::Timeout;
        }
        let mut window_sec = maker_timeout_sec.min(rem_hard_sec);
        if let Some(seen_at) = partial_fill_seen_at_ms {
            let cap_ms = if is_partial_hedgeable(maker_order.filled_quantity) {
                PARTIAL_FILL_TAIL_SWEEP_MS
            } else {
                PARTIAL_DUST_ACCUM_MS
            };
            let rem_partial = cap_ms.saturating_sub(now_loop.saturating_sub(seen_at)).max(0);
            if rem_partial == 0 {
                break MakerWaitStop::Done;
            }
            window_sec = window_sec.min((rem_partial as f64) / 1000.0);
        }
        let stop = monitor_resting_makers(&notifiers, window_sec, || {
            refresh_order(exec, &mut maker_order);
            if maker_order.status.is_terminal() || maker_order.filled_quantity >= quantity * 0.98 {
                return Some(MakerWaitStop::Done);
            }
            if cancel_flag.is_some_and(|f| f.load(Ordering::Relaxed)) {
                return Some(MakerWaitStop::CanceledByFlag);
            }
            if maker_order.filled_quantity > 0.0
                || maker_order.status == OrderStatus::PartiallyFilled
            {
                let now_p = now_ms();
                let seen_at = *partial_fill_seen_at_ms.get_or_insert(now_p);
                let cap_ms = if is_partial_hedgeable(maker_order.filled_quantity) {
                    PARTIAL_FILL_TAIL_SWEEP_MS
                } else {
                    PARTIAL_DUST_ACCUM_MS
                };
                if now_p.saturating_sub(seen_at) >= cap_ms {
                    return Some(MakerWaitStop::Done);
                }
            }
            if (quantity - maker_order.filled_quantity) > quantity * 0.02 {
                let now_t = now_ms();
                if is_adverse_drift(exec, taker_leg, initial_taker_ref, now_t) {
                    return Some(MakerWaitStop::AdverseDrift);
                }
                if is_maker_obi_toxic(exec, maker_leg, now_t) {
                    return Some(MakerWaitStop::ToxicObi);
                }
            }
            None
        })
        .await;
        if stop != MakerWaitStop::Timeout {
            break stop;
        }
        refresh_order(exec, &mut maker_order);
        if maker_order.status.is_terminal() || maker_order.filled_quantity >= quantity * 0.98 {
            break MakerWaitStop::Done;
        }
        if cancel_flag.is_some_and(|f| f.load(Ordering::Relaxed)) {
            break MakerWaitStop::CanceledByFlag;
        }
        let now_t = now_ms();
        if maker_order.filled_quantity > 0.0
            || maker_order.status == OrderStatus::PartiallyFilled
        {
            let seen_at = *partial_fill_seen_at_ms.get_or_insert(now_t);
            let cap_ms = if is_partial_hedgeable(maker_order.filled_quantity) {
                PARTIAL_FILL_TAIL_SWEEP_MS
            } else {
                PARTIAL_DUST_ACCUM_MS
            };
            if now_t.saturating_sub(seen_at) >= cap_ms {
                break MakerWaitStop::Done;
            }
            // Wait only the remaining partial tail-sweep/accumulation grace, never full timeout renew.
            continue;
        }
        if (quantity - maker_order.filled_quantity) > quantity * 0.02 {
            if is_adverse_drift(exec, taker_leg, initial_taker_ref, now_t) {
                break MakerWaitStop::AdverseDrift;
            }
            if is_maker_obi_toxic(exec, maker_leg, now_t) {
                break MakerWaitStop::ToxicObi;
            }
        }
        let desired_px = anchored_maker_price(exec, maker_leg, taker_leg, 0, initial_taker_ref);
        let resting_px = maker_order.price.unwrap_or(0.0);
        if now_t < hard_deadline_ms
            && maker_order.status == OrderStatus::Open
            && maker_order.filled_quantity <= 0.0
            && should_keep_resting_price(resting_px, desired_px, maker_tick)
        {
            continue;
        }
        break MakerWaitStop::Timeout;
    };
    refresh_order(exec, &mut maker_order);

    // Cancel any resting remainder before hedging and verify terminal state.
    if !maker_order.status.is_terminal() {
        let cancel_id = if maker_order.order_id.trim().is_empty() {
            maker_order.client_order_id.as_str()
        } else {
            maker_order.order_id.as_str()
        };
        let cancel_res = execution::cancel_order(
            exec,
            &maker_leg.account_id,
            cancel_id,
            &maker_leg.symbol,
        )
        .await;
        if let Some(latest) = exec.orders.get(&maker_order.client_order_id) {
            maker_order = latest;
        } else if let Ok(ref canceled) = cancel_res {
            maker_order = canceled.clone();
        }
        if !maker_order.status.is_terminal() {
            let detail = match cancel_res {
                Ok(_) => format!("status={:?}", maker_order.status),
                Err(e) => format!("cancel_err={e}, status={:?}", maker_order.status),
            };
            let partial_filled = if maker_order.filled_quantity.is_finite() && maker_order.filled_quantity > 0.0 {
                maker_order.filled_quantity
            } else {
                0.0
            };
            let partial_px = if partial_filled > 0.0 { positive_avg_px(&maker_order) } else { None };
            let (fa, aa, fb, ab) = if maker_is_a {
                (partial_filled, partial_px, 0.0, None)
            } else {
                (0.0, None, partial_filled, partial_px)
            };
            return TwoLegOutcome::Imbalanced {
                reason: format!("Maker 撤单后仍非终态 ({detail})，禁止对冲并交由单腿修复"),
                filled_a: fa,
                avg_a: aa,
                filled_b: fb,
                avg_b: ab,
            };
        }
    }

    let filled_maker = maker_order.filled_quantity;
    if !filled_maker.is_finite() || filled_maker < 0.0 {
        return TwoLegOutcome::Imbalanced {
            reason: format!("Maker 成交数量异常 ({filled_maker})，禁止对冲并交由单腿修复"),
            filled_a: 0.0,
            avg_a: None,
            filled_b: 0.0,
            avg_b: None,
        };
    }
    if filled_maker <= 0.0 {
        return TwoLegOutcome::NoFill {
            reason: match stop_reason {
                MakerWaitStop::CanceledByFlag => "策略已停用/删除，Maker 挂单已撤单",
                MakerWaitStop::AdverseDrift => "对冲腿盘口反向漂移超阈值，主动撤离防逆向选择",
                MakerWaitStop::ToxicObi => "盘口失衡度超阈值，主动撤离防逆向毒单",
                MakerWaitStop::Timeout => "Maker 挂单超时未成交，已撤单",
                MakerWaitStop::Done => "Maker 挂单被交易所撤回/拒单，未成交",
            }
            .into(),
            stop_reason: match stop_reason {
                MakerWaitStop::Done => Some(MakerStopReason::PostOnlyRejected),
                other => other.to_stop_reason(),
            },
        };
    }

    // 3. Refresh live Taker book after Maker wait, then hedge exact filled qty via IOC.
    let hedge_res = place_ioc_order(exec, taker_leg, filled_maker, hedge_slippage_bps, origin).await;

    // If Taker IOC is Unresolved or non-terminal, best-effort cancel it and transition
    // to Reconciling WITHOUT blind rollback of the Maker leg.
    match hedge_res {
        Ok(ref hedge_order) if is_non_terminal_order(hedge_order) => {
            let latest = best_effort_cancel_non_terminal(exec, taker_leg, hedge_order)
                .await
                .unwrap_or_else(|| hedge_order.clone());
            let latest_filled = if latest.filled_quantity.is_finite() {
                latest.filled_quantity.max(0.0)
            } else {
                0.0
            };
            let maker_px = positive_avg_px(&maker_order);
            let latest_px = positive_avg_px(&latest);
            let (fa, aa, fb, ab) = if maker_is_a {
                (filled_maker, maker_px, latest_filled, latest_px)
            } else {
                (latest_filled, latest_px, filled_maker, maker_px)
            };
            return TwoLegOutcome::Imbalanced {
                reason: format!(
                    "Taker 对冲单未达终态 (status={:?}, filled={})，跳过盲目回滚并交由单腿修复核实",
                    latest.status,
                    fmt_num(latest_filled)
                ),
                filled_a: fa,
                avg_a: aa,
                filled_b: fb,
                avg_b: ab,
            };
        }
        Err(ref e) => {
            tracing::warn!(
                "[maker] maker-then-taker hedge IOC failed on {} {}: {e}",
                taker_leg.exchange_id,
                taker_leg.symbol
            );
            exec.bus.log(
                "warn",
                "委托",
                format!(
                    "[Taker 对冲失败] {} {}：{e}",
                    crate::core::util::exchange_label(&taker_leg.exchange_id),
                    taker_leg.symbol
                ),
            );
        }
        Ok(_) => {}
    }

    let filled_taker = hedge_res.as_ref().map(|o| o.filled_quantity).unwrap_or(0.0);
    if filled_taker > 0.0 && (filled_maker - filled_taker).abs() / filled_maker <= 0.02 {
        let avg_m_opt = positive_avg_px(&maker_order);
        let avg_t_opt = hedge_res.as_ref().ok().and_then(positive_avg_px);
        let (avg_a, avg_b, mark_a, mark_b) = if maker_is_a {
            (avg_m_opt, avg_t_opt, maker_leg.mark_px, taker_leg.mark_px)
        } else {
            (avg_t_opt, avg_m_opt, taker_leg.mark_px, maker_leg.mark_px)
        };
        return hedged_outcome(filled_maker.min(filled_taker), avg_a, avg_b, mark_a, mark_b);
    }

    let avg_m_opt = positive_avg_px(&maker_order);
    let avg_t_opt = hedge_res.as_ref().ok().and_then(positive_avg_px);
    let (filled_a, filled_b, avg_px_a, avg_px_b) = if maker_is_a {
        (filled_maker, filled_taker, avg_m_opt, avg_t_opt)
    } else {
        (filled_taker, filled_maker, avg_t_opt, avg_m_opt)
    };

    // 4. If Taker overfilled beyond the 2% tolerance, fail closed to Imbalanced immediately.
    if let Some(imbalanced) = check_taker_overfill(filled_maker, filled_taker, maker_is_a, avg_px_a, avg_px_b) {
        return imbalanced;
    }

    // 5. On CLOSE paths (`reduce_only`), never roll back; on OPEN paths, roll back excess.
    let excess = (filled_maker - filled_taker).max(0.0);
    let avg_m_partial = avg_m_opt.unwrap_or(maker_leg.mark_px);
    let avg_t_partial = avg_t_opt.unwrap_or(taker_leg.mark_px);
    let orphan_ctx = Some(OrphanEntryCtx {
        leg_exchange: maker_leg.exchange_id.clone(),
        leg_account_id: maker_leg.account_id.clone(),
        opened_long: maker_leg.side == "buy",
        entry_px: avg_m_opt.unwrap_or(maker_leg.mark_px),
        opened_at: maker_opened_at,
    });
    resolve_asymmetric_fill(
        AsymmetricFillCtx {
            reduce_only: maker_leg.reduce_only,
            excess_qty: excess,
            hedged_qty: filled_taker,
            filled_a,
            filled_b,
            avg_px: (avg_m_partial + avg_t_partial) * 0.5,
            avg_px_a,
            avg_px_b,
            orphan_ctx,
            close_imbalance_reason: format!(
                "平仓双腿成交不对称 (Maker={}, Taker={})，交由单腿修复平掉剩余持仓",
                fmt_num(filled_maker),
                fmt_num(filled_taker)
            ),
            rollback_ok_reason: format!("Taker 对冲未成交，Maker 腿已自动回滚 ({})", fmt_num(excess)),
            rollback_partial_reason: format!("Maker 孤儿腿部分回滚未清零 ({})", fmt_num(excess)),
            rollback_err_prefix: "Maker 孤儿腿回滚失败",
        },
        |qty| rollback_orphan_leg(exec, maker_leg, qty, origin),
    )
    .await
}

fn validate_dual_ioc_fills(filled_a: f64, filled_b: f64) -> Option<TwoLegOutcome> {
    if !filled_a.is_finite() || !filled_b.is_finite() || filled_a < 0.0 || filled_b < 0.0 {
        return Some(TwoLegOutcome::Imbalanced {
            reason: format!(
                "双腿 IOC 返回非法成交量 (A={filled_a}, B={filled_b})，进入单腿修复"
            ),
            filled_a: 0.0, avg_a: None, filled_b: 0.0, avg_b: None,
        });
    }
    None
}

/// Compute live executable BBO basis in the `(px_b - px_a) / mid * 10_000` convention
/// when both legs have fresh, uncrossed top-of-book quotes.
pub(crate) fn fresh_executable_bbo_basis_bps(
    exec: &ExecDeps,
    ex_a: &str,
    sym_a: &str,
    ex_b: &str,
    sym_b: &str,
    long_a_short_b: bool,
    now: i64,
) -> Option<f64> {
    let key_a = (ex_a.to_string(), sym_a.to_string());
    let key_b = (ex_b.to_string(), sym_b.to_string());
    let book_a = exec.bus.get_book(ex_a, sym_a)?;
    let book_b = exec.bus.get_book(ex_b, sym_b)?;
    if !exec.streams.is_fresh_at(&key_a, Some(book_a.ts), now)
        || !exec.streams.is_fresh_at(&key_b, Some(book_b.ts), now)
    {
        return None;
    }
    let (bid_a, ask_a) = (book_a.bids.first()?.0, book_a.asks.first()?.0);
    let (bid_b, ask_b) = (book_b.bids.first()?.0, book_b.asks.first()?.0);
    if !(bid_a.is_finite()
        && ask_a.is_finite()
        && bid_b.is_finite()
        && ask_b.is_finite()
        && bid_a > 0.0
        && bid_b > 0.0
        && bid_a < ask_a
        && bid_b < ask_b)
    {
        return None;
    }
    let (px_a, px_b) = if long_a_short_b {
        (ask_a, bid_b)
    } else {
        (bid_a, ask_b)
    };
    let mid = 0.5 * (px_a + px_b);
    if !(mid.is_finite() && mid > 0.0) {
        return None;
    }
    let basis = (px_b - px_a) / mid * 10_000.0;
    basis.is_finite().then_some(basis)
}

/// Execute both legs concurrently via aggressive IOC orders and reconcile any fill asymmetry.
async fn execute_dual_ioc(
    exec: &ExecDeps,
    leg_a: &LegExecSpec,
    leg_b: &LegExecSpec,
    quantity: f64,
    order_slippage_bps: f64,
    origin: &str,
) -> TwoLegOutcome {
    let ioc_opened_at = now_ms();
    if !leg_a.reduce_only && !leg_b.reduce_only {
        let long_a_short_b = leg_a.side == "buy";
        if let Some(exec_basis) = fresh_executable_bbo_basis_bps(
            exec,
            &leg_a.exchange_id,
            &leg_a.symbol,
            &leg_b.exchange_id,
            &leg_b.symbol,
            long_a_short_b,
            ioc_opened_at,
        ) {
            let adverse_bps = if long_a_short_b { -exec_basis } else { exec_basis };
            let max_adverse_bps = (order_slippage_bps.max(0.0) * 2.0)
                .clamp(15.0, super::timing::MAX_OPEN_BASIS_BPS);
            if adverse_bps > max_adverse_bps {
                return TwoLegOutcome::NoFill {
                    reason: format!(
                        "双腿 IOC 开仓前盘口实时逆向点差过大 ({adverse_bps:.1} bps > {max_adverse_bps:.1} bps)，已中止发单"
                    ),
                    stop_reason: None,
                };
            }
        }
    }
    let (res_a, res_b) = tokio::join!(
        place_ioc_order(exec, leg_a, quantity, order_slippage_bps, origin),
        place_ioc_order(exec, leg_b, quantity, order_slippage_bps, origin),
    );

    if res_a.as_ref().is_ok_and(is_non_terminal_order)
        || res_b.as_ref().is_ok_and(is_non_terminal_order)
    {
        let final_a = match res_a {
            Ok(oa) => Ok(best_effort_cancel_non_terminal(exec, leg_a, &oa).await.unwrap_or(oa)),
            Err(e) => Err(e),
        };
        let final_b = match res_b {
            Ok(ob) => Ok(best_effort_cancel_non_terminal(exec, leg_b, &ob).await.unwrap_or(ob)),
            Err(e) => Err(e),
        };
        let filled_a = final_a
            .as_ref()
            .map(|o| if o.filled_quantity.is_finite() { o.filled_quantity.max(0.0) } else { 0.0 })
            .unwrap_or(0.0);
        let avg_a = final_a.as_ref().ok().and_then(positive_avg_px);
        let filled_b = final_b
            .as_ref()
            .map(|o| if o.filled_quantity.is_finite() { o.filled_quantity.max(0.0) } else { 0.0 })
            .unwrap_or(0.0);
        let avg_b = final_b.as_ref().ok().and_then(positive_avg_px);
        return TwoLegOutcome::Imbalanced {
            reason: format!(
                "双腿 IOC 存在未达终态订单 (A={:?}, B={:?})，跳过盲目回滚并交由单腿修复核实",
                final_a.as_ref().map(|o| o.status),
                final_b.as_ref().map(|o| o.status),
            ),
            filled_a,
            avg_a,
            filled_b,
            avg_b,
        };
    }

    let filled_a = res_a.as_ref().map(|o| o.filled_quantity).unwrap_or(0.0);
    let filled_b = res_b.as_ref().map(|o| o.filled_quantity).unwrap_or(0.0);

    if let Some(imbalanced) = validate_dual_ioc_fills(filled_a, filled_b) {
        return imbalanced;
    }

    if filled_a <= 0.0 && filled_b <= 0.0 {
        for err in [res_a.err(), res_b.err()].into_iter().flatten() {
            if is_trading_bound_error(&err) {
                return TwoLegOutcome::TradingBound { reason: err };
            }
        }
        return TwoLegOutcome::NoFill {
            reason: "双腿均未成交".into(),
            stop_reason: None,
        };
    }

    if filled_a > 0.0 && filled_b > 0.0 && (filled_a - filled_b).abs() / filled_a.max(filled_b) <= 0.02
    {
        return hedged_outcome(
            filled_a.min(filled_b),
            res_a.as_ref().ok().and_then(positive_avg_px),
            res_b.as_ref().ok().and_then(positive_avg_px),
            leg_a.mark_px,
            leg_b.mark_px,
        );
    }

    let (excess_leg, excess_qty, excess_res) = if filled_a > filled_b {
        (leg_a, filled_a - filled_b, res_a.as_ref().ok())
    } else {
        (leg_b, filled_b - filled_a, res_b.as_ref().ok())
    };
    let avg_a_opt = res_a.as_ref().ok().and_then(positive_avg_px);
    let avg_b_opt = res_b.as_ref().ok().and_then(positive_avg_px);
    let avg_a_partial = avg_a_opt.unwrap_or(leg_a.mark_px);
    let avg_b_partial = avg_b_opt.unwrap_or(leg_b.mark_px);
    let orphan_ctx = Some(OrphanEntryCtx {
        leg_exchange: excess_leg.exchange_id.clone(),
        leg_account_id: excess_leg.account_id.clone(),
        opened_long: excess_leg.side == "buy",
        entry_px: excess_res
            .and_then(positive_avg_px)
            .unwrap_or(excess_leg.mark_px),
        opened_at: ioc_opened_at,
    });
    resolve_asymmetric_fill(
        AsymmetricFillCtx {
            reduce_only: excess_leg.reduce_only,
            excess_qty,
            hedged_qty: filled_a.min(filled_b),
            filled_a,
            filled_b,
            avg_px: (avg_a_partial + avg_b_partial) * 0.5,
            avg_px_a: avg_a_opt,
            avg_px_b: avg_b_opt,
            orphan_ctx,
            close_imbalance_reason: format!(
                "双腿平仓成交不对称 (A={}, B={}, 差额={})，交由单腿修复平掉剩余持仓",
                fmt_num(filled_a),
                fmt_num(filled_b),
                fmt_num(excess_qty)
            ),
            rollback_ok_reason: format!("单腿成交已自动回滚 ({})", fmt_num(excess_qty)),
            rollback_partial_reason: format!(
                "孤儿腿部分回滚未清零，需进入单腿修复 ({})",
                fmt_num(excess_qty)
            ),
            rollback_err_prefix: "孤儿腿回滚失败",
        },
        |qty| rollback_orphan_leg(exec, excess_leg, qty, origin),
    )
    .await
}

/// Return `Some(TwoLegOutcome::Imbalanced)` when the taker leg overfilled beyond the
/// 2% hedge tolerance relative to `filled_maker`, preventing `(filled_maker - filled_taker).max(0.0)`
/// from clamping the excess to `0.0` and calling `rollback_fn(0.0)`.
fn check_taker_overfill(
    filled_maker: f64,
    filled_taker: f64,
    maker_is_a: bool,
    avg_a: Option<f64>,
    avg_b: Option<f64>,
) -> Option<TwoLegOutcome> {
    if !filled_maker.is_finite() || !filled_taker.is_finite() || filled_maker < 0.0 || filled_taker < 0.0 {
        Some(TwoLegOutcome::Imbalanced {
            reason: format!(
                "成交数量非法 (Maker={filled_maker}, Taker={filled_taker})，交由单腿修复核实"
            ),
            filled_a: 0.0, avg_a: None, filled_b: 0.0, avg_b: None,
        })
    } else if filled_taker > filled_maker * 1.02 {
        let (filled_a, filled_b) = if maker_is_a {
            (filled_maker, filled_taker)
        } else {
            (filled_taker, filled_maker)
        };
        Some(TwoLegOutcome::Imbalanced {
            reason: format!(
                "Taker 对冲单超额成交 (Maker={}, Taker={})，交由单腿修复核实",
                fmt_num(filled_maker),
                fmt_num(filled_taker)
            ),
            filled_a,
            avg_a,
            filled_b,
            avg_b,
        })
    } else {
        None
    }
}

/// Resolve an asymmetric two-leg fill.
///
/// - On CLOSE paths (`reduce_only == true`), the over-filled leg is already
///   reduced/flat, so issuing `flatten_leg_with_steps` on it would send
///   `reduce_only: true` to a flat leg and fail every slippage step. Return
///   `TwoLegOutcome::Imbalanced` immediately so the FSM transitions to
///   `Reconciling` to close the remaining open leg.
/// - On OPEN paths (`reduce_only == false`), roll back the excess on the
///   over-filled leg via `rollback_fn`.
async fn resolve_asymmetric_fill<F, Fut>(
    ctx: AsymmetricFillCtx<'_>,
    rollback_fn: F,
) -> TwoLegOutcome
where
    F: FnOnce(f64) -> Fut,
    Fut: std::future::Future<Output = Result<RollbackFill, String>>,
{
    let AsymmetricFillCtx {
        reduce_only,
        excess_qty,
        hedged_qty,
        filled_a,
        filled_b,
        avg_px,
        avg_px_a,
        avg_px_b,
        orphan_ctx,
        close_imbalance_reason,
        rollback_ok_reason,
        rollback_partial_reason,
        rollback_err_prefix,
    } = ctx;
    if reduce_only {
        return TwoLegOutcome::Imbalanced {
            reason: close_imbalance_reason,
            filled_a,
            avg_a: avg_px_a,
            filled_b,
            avg_b: avg_px_b,
        };
    }

    match rollback_fn(excess_qty).await {
        Ok(rolled) if rolled.qty >= excess_qty * 0.98 => {
            let allow_real_fee_lookup = hedged_qty <= 0.0;
            let orphan_rollback = orphan_ctx.map(|entry| OrphanRollbackInfo {
                leg_exchange: entry.leg_exchange,
                leg_account_id: entry.leg_account_id,
                opened_long: entry.opened_long,
                qty: rolled.qty,
                entry_px: entry.entry_px,
                exit_px: rolled.avg_px,
                opened_at: entry.opened_at,
                closed_at: rolled.closed_at,
                allow_real_fee_lookup,
            });
            if hedged_qty <= 0.0 {
                TwoLegOutcome::RolledBack {
                    reason: rollback_ok_reason,
                    orphan_rollback,
                }
            } else {
                TwoLegOutcome::Hedged {
                    filled_qty: hedged_qty,
                    avg_px,
                    avg_px_a,
                    avg_px_b,
                    orphan_rollback,
                }
            }
        }
        Ok(_) => TwoLegOutcome::Imbalanced {
            reason: rollback_partial_reason,
            filled_a: 0.0, avg_a: None, filled_b: 0.0, avg_b: None,
        },
        Err(e) => TwoLegOutcome::Imbalanced {
            reason: format!("{rollback_err_prefix}: {e}"),
            filled_a: 0.0, avg_a: None, filled_b: 0.0, avg_b: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ioc_price_moves_aggressively_by_side() {
        let buy_px = ioc_price(100.0, "buy", 10.0);
        let sell_px = ioc_price(100.0, "sell", 10.0);
        assert!((buy_px - 100.1).abs() < 1e-9);
        assert!((sell_px - 99.9).abs() < 1e-9);
    }

    #[test]
    fn orphan_ladder_is_monotonically_increasing_and_capped_at_150_bps() {
        assert!(!ORPHAN_SLIPPAGE_STEPS.is_empty());
        assert_eq!(*ORPHAN_SLIPPAGE_STEPS.last().unwrap(), 150.0);
        for w in ORPHAN_SLIPPAGE_STEPS.windows(2) {
            assert!(w[1] > w[0]);
        }
    }

    #[tokio::test]
    async fn close_path_asymmetry_returns_imbalanced_without_rollback() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let rollback_calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = rollback_calls.clone();

        let outcome = resolve_asymmetric_fill(
            AsymmetricFillCtx {
                reduce_only: true,
                excess_qty: 1.0,
                hedged_qty: 0.0,
                filled_a: 1.0,
                filled_b: 0.0,
                avg_px: 100.0,
                avg_px_a: Some(100.2),
                avg_px_b: None,
                orphan_ctx: None,
                close_imbalance_reason: "close asymmetry".to_string(),
                rollback_ok_reason: "rolled back".to_string(),
                rollback_partial_reason: "partial".to_string(),
                rollback_err_prefix: "err",
            },
            move |qty| async move {
                calls_ref.fetch_add(1, Ordering::SeqCst);
                Ok(RollbackFill {
                    qty,
                    avg_px: 99.5,
                    closed_at: 2_000,
                })
            },
        )
        .await;

        assert_eq!(rollback_calls.load(Ordering::SeqCst), 0);
        match outcome {
            TwoLegOutcome::Imbalanced {
                filled_a,
                avg_a,
                filled_b,
                avg_b,
                ..
            } => {
                assert!((filled_a - 1.0).abs() < 1e-9);
                assert_eq!(avg_a, Some(100.2));
                assert!((filled_b - 0.0).abs() < 1e-9);
                assert_eq!(avg_b, None);
            }
            other => panic!("expected Imbalanced with preserved fills, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn open_path_asymmetry_still_invokes_rollback() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let rollback_calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = rollback_calls.clone();

        let outcome = resolve_asymmetric_fill(
            AsymmetricFillCtx {
                reduce_only: false,
                excess_qty: 1.0,
                hedged_qty: 0.0,
                filled_a: 1.0,
                filled_b: 0.0,
                avg_px: 100.0,
                avg_px_a: None,
                avg_px_b: None,
                orphan_ctx: Some(OrphanEntryCtx {
                    leg_exchange: "hyperliquid".to_string(),
                    leg_account_id: "acct-hl-1".to_string(),
                    opened_long: true,
                    entry_px: 100.2,
                    opened_at: 1_000,
                }),
                close_imbalance_reason: "close asymmetry".to_string(),
                rollback_ok_reason: "rolled back".to_string(),
                rollback_partial_reason: "partial".to_string(),
                rollback_err_prefix: "err",
            },
            move |qty| async move {
                calls_ref.fetch_add(1, Ordering::SeqCst);
                Ok(RollbackFill {
                    qty,
                    avg_px: 99.8,
                    closed_at: 2_500,
                })
            },
        )
        .await;

        assert_eq!(rollback_calls.load(Ordering::SeqCst), 1);
        match outcome {
            TwoLegOutcome::RolledBack {
                orphan_rollback: Some(rb),
                ..
            } => {
                assert_eq!(rb.leg_exchange, "hyperliquid");
                assert_eq!(rb.leg_account_id, "acct-hl-1");
                assert!(rb.opened_long);
                assert!((rb.qty - 1.0).abs() < 1e-9);
                assert!((rb.entry_px - 100.2).abs() < 1e-9);
                assert!((rb.exit_px - 99.8).abs() < 1e-9);
                assert_eq!(rb.opened_at, 1_000);
                assert_eq!(rb.closed_at, 2_500);
                assert!(rb.allow_real_fee_lookup);
            }
            other => panic!("expected RolledBack with orphan_rollback, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn open_path_partial_hedge_rollback_returns_hedged_for_matched_qty() {
        let outcome = resolve_asymmetric_fill(
            AsymmetricFillCtx {
                reduce_only: false,
                excess_qty: 0.4,
                hedged_qty: 0.6,
                filled_a: 0.6,
                filled_b: 1.0,
                avg_px: 100.0,
                avg_px_a: Some(99.5),
                avg_px_b: Some(100.5),
                orphan_ctx: Some(OrphanEntryCtx {
                    leg_exchange: "lighter".to_string(),
                    leg_account_id: "acct-lt-2".to_string(),
                    opened_long: false,
                    entry_px: 100.5,
                    opened_at: 3_000,
                }),
                close_imbalance_reason: "close asymmetry".to_string(),
                rollback_ok_reason: "rolled back".to_string(),
                rollback_partial_reason: "partial".to_string(),
                rollback_err_prefix: "err",
            },
            |qty| async move {
                Ok(RollbackFill {
                    qty,
                    avg_px: 100.9,
                    closed_at: 4_000,
                })
            },
        )
        .await;

        match outcome {
            TwoLegOutcome::Hedged {
                filled_qty,
                avg_px,
                avg_px_a,
                avg_px_b,
                orphan_rollback: Some(rb),
            } => {
                assert!((filled_qty - 0.6).abs() < 1e-9);
                assert!((avg_px - 100.0).abs() < 1e-9);
                assert_eq!(avg_px_a, Some(99.5));
                assert_eq!(avg_px_b, Some(100.5));
                assert_eq!(rb.leg_exchange, "lighter");
                assert!(!rb.opened_long);
                assert!((rb.qty - 0.4).abs() < 1e-9);
                assert!((rb.entry_px - 100.5).abs() < 1e-9);
                assert!((rb.exit_px - 100.9).abs() < 1e-9);
                assert_eq!(rb.opened_at, 3_000);
                assert_eq!(rb.closed_at, 4_000);
                assert!(!rb.allow_real_fee_lookup);
            }
            other => panic!("expected Hedged with orphan_rollback, got {other:?}"),
        }
    }

    #[test]
    fn keep_resting_price_respects_half_tick_tolerance() {
        assert!(should_keep_resting_price(100.0, 100.0, 0.5));
        assert!(should_keep_resting_price(100.0, 100.24, 0.5));
        assert!(!should_keep_resting_price(100.0, 100.25, 0.5));
        assert!(!should_keep_resting_price(100.0, 100.5, 0.5));
        assert!(!should_keep_resting_price(100.0, 99.5, 0.5));
        assert!(!should_keep_resting_price(0.0, 100.0, 0.5));
        assert!(!should_keep_resting_price(100.0, f64::NAN, 0.5));
        assert!(!should_keep_resting_price(100.0, 100.0, 0.0));
    }

    #[test]
    fn maker_wait_stop_distinguishes_toxic_obi_from_adverse_drift() {
        assert_eq!(
            MakerWaitStop::ToxicObi.to_stop_reason(),
            Some(MakerStopReason::ToxicObi)
        );
        assert_eq!(
            MakerWaitStop::AdverseDrift.to_stop_reason(),
            Some(MakerStopReason::AdverseDrift)
        );
        assert_eq!(
            MakerWaitStop::Timeout.to_stop_reason(),
            Some(MakerStopReason::Timeout)
        );
        assert_eq!(
            MakerWaitStop::CanceledByFlag.to_stop_reason(),
            Some(MakerStopReason::CanceledByFlag)
        );
        assert_eq!(MakerWaitStop::Done.to_stop_reason(), None);
        assert_ne!(
            MakerWaitStop::ToxicObi.to_stop_reason(),
            MakerWaitStop::AdverseDrift.to_stop_reason()
        );
    }

    #[test]
    fn passive_maker_price_ignores_stale_or_crossed_book_and_falls_back_to_mark_px() {
        use std::sync::Arc;
        use crate::bus::{AppEvent, EventBus};
        use crate::core::types::{OrderBook, PriceLevel};
        use crate::data_engine::realtime::RealtimeEngine;
        use crate::market::catalog::MarketCatalog;
        use crate::market::sync::SyncManager;
        use crate::store::orders::OrderStore;

        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None));
        let exec = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync: Arc::new(SyncManager::new()),
            streams,
            catalog,
            bus: bus.clone(),
        };

        let buy_leg = LegExecSpec {
            account_id: "acc-a".into(),
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            mark_px: 100.0,
            reduce_only: false,
            taker_fee: 0.00045,
            maker_fee: 0.00015,
        };
        let sell_leg = LegExecSpec {
            side: "sell".into(),
            ..buy_leg.clone()
        };
        let default_tick = (100.0 * 1e-4_f64).max(1e-8);

        // 1. Stale book (ancient timestamp): must ignore bid=50/ask=51 and fall back to leg.mark_px.
        bus.publish(AppEvent::Book(OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(50.0, 1.0)],
            asks: vec![PriceLevel(51.0, 1.0)],
            ts: 1,
        }));
        let stale_buy = passive_maker_price(&exec, &buy_leg, 0);
        let stale_sell = passive_maker_price(&exec, &sell_leg, 0);
        assert!((stale_buy - (100.0 - default_tick)).abs() < 1e-9);
        assert!((stale_sell - (100.0 + default_tick)).abs() < 1e-9);

        // 2. Fresh but crossed book (bid >= ask): must ignore and fall back to leg.mark_px.
        let now = now_ms();
        bus.publish(AppEvent::Book(OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(105.0, 1.0)],
            asks: vec![PriceLevel(104.0, 1.0)],
            ts: now,
        }));
        let crossed_buy = passive_maker_price(&exec, &buy_leg, 0);
        let crossed_sell = passive_maker_price(&exec, &sell_leg, 0);
        assert!((crossed_buy - (100.0 - default_tick)).abs() < 1e-9);
        assert!((crossed_sell - (100.0 + default_tick)).abs() < 1e-9);

        // 3. Fresh, uncrossed book: must use top-of-book bid/ask.
        let fresh_ts = now_ms();
        exec.streams
            .seed_primed_for_test(&("hyperliquid".to_string(), "BTC".to_string()), fresh_ts);
        bus.publish(AppEvent::Book(OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(99.5, 1.0)],
            asks: vec![PriceLevel(100.5, 1.0)],
            ts: fresh_ts,
        }));
        let fresh_buy = passive_maker_price(&exec, &buy_leg, 0);
        let fresh_sell = passive_maker_price(&exec, &sell_leg, 0);
        assert!((fresh_buy - 99.5).abs() < 1e-9);
        assert!((fresh_sell - 100.5).abs() < 1e-9);
    }

    #[test]
    fn check_taker_overfill_returns_imbalanced_beyond_two_percent_tolerance() {
        assert!(check_taker_overfill(1.0, 0.5, true, Some(100.0), Some(101.0)).is_none());
        assert!(check_taker_overfill(1.0, 1.0, true, Some(100.0), Some(101.0)).is_none());
        assert!(check_taker_overfill(1.0, 1.02, true, Some(100.0), Some(101.0)).is_none());
        match check_taker_overfill(1.0, 1.05, true, Some(100.0), Some(101.0)) {
            Some(TwoLegOutcome::Imbalanced {
                reason,
                filled_a,
                avg_a,
                filled_b,
                avg_b,
            }) => {
                assert!(reason.contains("超额成交"));
                assert!((filled_a - 1.0).abs() < 1e-9);
                assert_eq!(avg_a, Some(100.0));
                assert!((filled_b - 1.05).abs() < 1e-9);
                assert_eq!(avg_b, Some(101.0));
            }
            other => panic!("expected Imbalanced for taker overfill, got {other:?}"),
        }
        assert!(matches!(
            check_taker_overfill(f64::NAN, 1.0, true, None, None),
            Some(TwoLegOutcome::Imbalanced { .. })
        ));
        assert!(matches!(
            check_taker_overfill(1.0, f64::NAN, true, None, None),
            Some(TwoLegOutcome::Imbalanced { .. })
        ));
        assert!(matches!(
            check_taker_overfill(f64::INFINITY, 1.0, true, None, None),
            Some(TwoLegOutcome::Imbalanced { .. })
        ));
        assert!(matches!(
            check_taker_overfill(1.0, f64::INFINITY, true, None, None),
            Some(TwoLegOutcome::Imbalanced { .. })
        ));
        assert!(matches!(
            check_taker_overfill(1.0, -0.5, true, None, None),
            Some(TwoLegOutcome::Imbalanced { .. })
        ));
        assert!(matches!(
            check_taker_overfill(-0.1, 0.0, true, None, None),
            Some(TwoLegOutcome::Imbalanced { .. })
        ));
    }

    #[test]
    fn validate_dual_ioc_fills_rejects_non_finite_and_negative_without_rollback() {
        for (fa, fb) in [
            (f64::NAN, 1.0),
            (1.0, f64::NAN),
            (f64::INFINITY, 1.0),
            (1.0, f64::NEG_INFINITY),
            (-0.1, 1.0),
            (1.0, -0.01),
        ] {
            match validate_dual_ioc_fills(fa, fb) {
                Some(TwoLegOutcome::Imbalanced { reason, .. }) => {
                    assert!(
                        reason.contains("非法成交量"),
                        "expected invalid fill guard reason for ({fa}, {fb}), got {reason}"
                    );
                }
                other => panic!("expected Imbalanced for ({fa}, {fb}), got {other:?}"),
            }
        }
        assert!(validate_dual_ioc_fills(0.0, 0.0).is_none());
        assert!(validate_dual_ioc_fills(1.0, 1.0).is_none());
        assert!(validate_dual_ioc_fills(0.5, 0.0).is_none());
    }

    #[test]
    fn orderbook_obi_guard_detects_toxic_flow_and_steps_maker_back() {
        use std::sync::Arc;
        use crate::bus::{AppEvent, EventBus};
        use crate::core::market::MarketInfo;
        use crate::core::types::{OrderBook, PriceLevel};
        use crate::data_engine::realtime::RealtimeEngine;
        use crate::market::catalog::MarketCatalog;
        use crate::market::sync::SyncManager;
        use crate::store::orders::OrderStore;

        let now = now_ms();
        let make_book = |bids: Vec<(f64, f64)>, asks: Vec<(f64, f64)>| OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: bids.into_iter().map(|(p, q)| PriceLevel(p, q)).collect(),
            asks: asks.into_iter().map(|(p, q)| PriceLevel(p, q)).collect(),
            ts: now,
        };
        // Empty / zero depth returns None.
        assert_eq!(orderbook_top_imbalance(&make_book(vec![], vec![]), 3), None);
        assert_eq!(
            orderbook_top_imbalance(&make_book(vec![(100.0, 1.0)], vec![(101.0, 1.0)]), 0),
            None
        );
        // Heavy ask wall: (1 - 9) / 10 = -0.80 -> toxic for buy, benign for sell.
        let ask_heavy = make_book(vec![(100.0, 1.0)], vec![(101.0, 9.0)]);
        let obi = orderbook_top_imbalance(&ask_heavy, 3).expect("obi");
        assert!((obi - (-0.80)).abs() < 1e-12);
        assert!(is_toxic_obi("buy", obi, OBI_STEP_BACK_THRESHOLD));
        assert!(!is_toxic_obi("sell", obi, OBI_STEP_BACK_THRESHOLD));
        assert!(!is_toxic_obi("buy", f64::NAN, OBI_STEP_BACK_THRESHOLD));

        // Verify passive_maker_price steps back +1 tick when opposing OBI > 0.70.
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        catalog.store(
            "hyperliquid",
            vec![MarketInfo {
                exchange_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                base_symbol: "BTC".into(),
                market_id: None,
                settlement_currency: "USDC".into(),
                max_leverage: Some(20.0),
                maintenance_margin_fraction: None,
                tick_size: Some(0.5),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                bid_px: Some(100.0),
                ask_px: Some(101.0),
                mid_px: Some(100.5),
                mark_px: Some(100.5),
                index_px: Some(100.5),
                funding_rate_raw: Some(0.0),
                next_funding_rate: None,
                funding_interval_hours: Some(1.0),
                funding_1h: Some(0.0),
                funding_apr: Some(0.0),
                next_funding_time: None,
                volume_24h_usd: None,
                open_interest_usd: None,
                change_24h: None,
                quote_at: Some(now),
                updated_at: now,
            }],
        );
        let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None));
        let exec = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync: Arc::new(SyncManager::new()),
            streams,
            catalog,
            bus: bus.clone(),
        };
        let buy_leg = LegExecSpec {
            account_id: "a1".into(),
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            mark_px: 100.5,
            reduce_only: false,
            taker_fee: 0.00045,
            maker_fee: 0.00015,
        };
        let sell_leg = LegExecSpec {
            side: "sell".into(),
            ..buy_leg.clone()
        };
        // Balanced book -> exact best bid (99.0) / best ask (102.0), distinct from mark_px fallback.
        exec.streams
            .seed_primed_for_test(&("hyperliquid".to_string(), "BTC".to_string()), now);
        bus.publish(AppEvent::Book(make_book(vec![(99.0, 5.0)], vec![(102.0, 5.0)])));
        assert_eq!(passive_maker_price(&exec, &buy_leg, 0), 99.0);
        assert_eq!(passive_maker_price(&exec, &sell_leg, 0), 102.0);
        // Heavy ask wall -> buy steps back 1 tick to 98.5, sell stays at 102.0.
        let toxic_book = make_book(vec![(99.0, 1.0)], vec![(102.0, 9.0)]);
        bus.publish(AppEvent::Book(toxic_book));
        assert_eq!(passive_maker_price(&exec, &buy_leg, 0), 98.5);
        assert_eq!(passive_maker_price(&exec, &sell_leg, 0), 102.0);
    }

    #[test]
    fn ioc_price_returns_zero_for_non_finite_or_non_positive_mark_px() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.0, -10.0] {
            assert_eq!(ioc_price(bad, "buy", 15.0), 0.0);
            assert_eq!(ioc_price(bad, "sell", 15.0), 0.0);
        }
        assert!(ioc_price(100.0, "buy", 10.0) > 100.0);
        assert!(ioc_price(100.0, "sell", 10.0) < 100.0);
    }

    #[test]
    fn h3_4_fresh_executable_bbo_basis_bps_reflects_taker_crossing_cost() {
        let now = now_ms();
        let env = crate::strategy::testkit::pair_env(now, crate::strategy::testkit::input());
        env.exec.bus.publish(crate::bus::AppEvent::Book(crate::core::types::OrderBook {
            adapter_id: "arcus".into(),
            symbol: "MU-USD".into(),
            bids: vec![crate::core::types::PriceLevel(684.20, 5.0)],
            asks: vec![crate::core::types::PriceLevel(684.40, 5.0)],
            ts: now,
        }));
        env.exec.bus.publish(crate::bus::AppEvent::Book(crate::core::types::OrderBook {
            adapter_id: "lighter".into(),
            symbol: "MU".into(),
            bids: vec![crate::core::types::PriceLevel(684.50, 5.0)],
            asks: vec![crate::core::types::PriceLevel(684.80, 5.0)],
            ts: now,
        }));
        env.exec.streams.seed_primed_for_test(&("arcus".to_string(), "MU-USD".to_string()), now);
        env.exec.streams.seed_primed_for_test(&("lighter".to_string(), "MU".to_string()), now);
        let basis_short_a = fresh_executable_bbo_basis_bps(
            &env.exec,
            "arcus",
            "MU-USD",
            "lighter",
            "MU",
            false,
            now,
        )
        .expect("fresh BBO basis");
        assert!(
            (basis_short_a - 8.7655).abs() < 0.05,
            "expected ~+8.77 bps adverse basis for shortA/longB, got {basis_short_a}"
        );
        let basis_long_a = fresh_executable_bbo_basis_bps(
            &env.exec,
            "arcus",
            "MU-USD",
            "lighter",
            "MU",
            true,
            now,
        )
        .expect("fresh BBO basis");
        assert!(
            (basis_long_a - 1.4610).abs() < 0.05,
            "expected ~+1.46 bps favorable basis for longA/shortB, got {basis_long_a}"
        );
    }
}
