//! Maker+Taker hybrid execution engine and orphan rollback ladder for `费率对冲轮换`.
//!
//! Lives under `strategy/rotation/maker.rs` (respecting DeUn's static gate banning
//! `execution/maker.rs`) and routes 100% of exchange writes through `crate::execution`
//! (`place_order`, `cancel_order`, `flatten_leg_with_steps`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::core::error::{classify_order_error, is_trading_bound_error, OrderErrorKind};
use crate::core::types::{OrderInfo, OrderStatus};
use crate::core::util::now_ms;
use crate::execution::{self, ExecDeps, PlaceIntent};
use crate::strategy::funding::{resolve_maker_role_with_caps, FundingLegInput, MakerFeeRole};
use crate::strategy::rotation::params::MakerLegMode;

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
    },
    /// Neither leg filled (or clean zero-fill timeout).
    NoFill { reason: String },
    /// One leg filled and was rolled back flat via `ORPHAN_SLIPPAGE_STEPS`.
    RolledBack { reason: String },
    /// Venue returned a trading price-bound error -> pause 30 min.
    TradingBound { reason: String },
    /// Non-flat residual exposure remains -> transition to `Reconciling`.
    Imbalanced { reason: String },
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
    let frac = slippage_bps.clamp(0.0, 300.0) / 10_000.0;
    if side == "buy" {
        mark_px * (1.0 + frac)
    } else {
        (mark_px * (1.0 - frac)).max(f64::EPSILON)
    }
}

/// Best-effort cancel for a non-terminal order, falling back to `client_order_id`
/// when the venue `order_id` is empty.
async fn best_effort_cancel_non_terminal(
    exec: &ExecDeps,
    leg: &LegExecSpec,
    order: &OrderInfo,
) {
    if order.status.is_terminal() {
        return;
    }
    let cancel_id = if order.order_id.trim().is_empty() {
        order.client_order_id.as_str()
    } else {
        order.order_id.as_str()
    };
    let _ = execution::cancel_order(exec, &leg.account_id, cancel_id, &leg.symbol).await;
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
    let tick = exec
        .catalog
        .get_exact(&leg.exchange_id, &leg.symbol)
        .and_then(|i| i.tick_size)
        .filter(|t| t.is_finite() && *t > 0.0)
        .unwrap_or_else(|| (leg.mark_px * 1e-4).max(1e-8));
    let key = (leg.exchange_id.clone(), leg.symbol.clone());
    let fresh_book = exec
        .bus
        .get_book(&leg.exchange_id, &leg.symbol)
        .filter(|b| exec.streams.is_fresh_at(&key, Some(b.ts), now_ms()));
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
        (passive * (1.0 - drift_frac)).max(f64::EPSILON)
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
    pub maker_mode: MakerLegMode,
    pub maker_timeout_sec: f64,
    pub order_slippage_bps: f64,
    pub origin: &'a str,
    pub cancel_flag: Option<&'a AtomicBool>,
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

struct BothMakerCtx<'a> {
    leg_a: &'a LegExecSpec,
    leg_b: &'a LegExecSpec,
    quantity: f64,
    maker_timeout_sec: f64,
    order_slippage_bps: f64,
    origin: &'a str,
    cancel_flag: Option<&'a AtomicBool>,
}

struct AsymmetricFillCtx<'a> {
    reduce_only: bool,
    excess_qty: f64,
    hedged_qty: f64,
    avg_px: f64,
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
        maker_mode,
        maker_timeout_sec,
        order_slippage_bps,
        origin,
        cancel_flag,
    } = *ctx;
    if cancel_flag.is_some_and(|f| f.load(Ordering::Relaxed)) {
        return TwoLegOutcome::NoFill {
            reason: "策略已停用或删除，跳过下单".into(),
        };
    }
    if !quantity.is_finite() || quantity <= 0.0 {
        return TwoLegOutcome::NoFill {
            reason: "下单数量无效".into(),
        };
    }

    let a_post_only = crate::venues::by_id(&leg_a.exchange_id)
        .map(|v| v.capabilities().post_only_orders)
        .unwrap_or(false);
    let b_post_only = crate::venues::by_id(&leg_b.exchange_id)
        .map(|v| v.capabilities().post_only_orders)
        .unwrap_or(false);

    let role = resolve_maker_role_with_caps(
        maker_mode.into(),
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
        a_post_only,
        b_post_only,
    );

    if maker_timeout_sec > 0.0 {
        match role {
            MakerFeeRole::BothMaker if a_post_only && b_post_only => {
                return execute_both_maker_then_hedge(
                    exec,
                    &BothMakerCtx {
                        leg_a,
                        leg_b,
                        quantity,
                        maker_timeout_sec,
                        order_slippage_bps,
                        origin,
                        cancel_flag,
                    },
                )
                .await;
            }
            MakerFeeRole::LegA if a_post_only => {
                return execute_maker_then_taker(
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
                .await;
            }
            MakerFeeRole::LegB if b_post_only => {
                return execute_maker_then_taker(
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
                .await;
            }
            _ => {}
        }
    }

    execute_dual_ioc(exec, leg_a, leg_b, quantity, order_slippage_bps, origin).await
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
    let hedge_slippage_bps = if order_slippage_bps.is_finite() && order_slippage_bps > 0.0 {
        order_slippage_bps
    } else {
        HEDGE_SLIPPAGE_BPS
    };
    // Snapshot initial Taker opposite BBO so we can anchor Maker quotes and guard against
    // adverse selection if Taker runs away while our Maker order is still resting.
    let initial_taker_ref = fresh_taker_ref_price(exec, taker_leg, now_ms());

    // 1. Place Post-Only Maker order, backing off 1 tick on PostOnlyCrossed (up to 3 tries).
    let mut placed = None;
    for attempt in 0..3u32 {
        if cancel_flag.is_some_and(|f| f.load(Ordering::Relaxed)) {
            return TwoLegOutcome::NoFill {
                reason: "策略已停用或删除，取消 Maker 挂单".into(),
            };
        }
        let px = anchored_maker_price(exec, maker_leg, taker_leg, attempt, initial_taker_ref);
        let intent = PlaceIntent {
            account_id: maker_leg.account_id.clone(),
            symbol: maker_leg.symbol.clone(),
            side: maker_leg.side.clone(),
            order_type: "post_only".to_string(),
            quantity,
            price: px,
            reduce_only: maker_leg.reduce_only,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            origin: origin.to_string(),
            client_order_id: None,
            trigger_slippage_bps: None,
        };
        match execution::place_order(exec, intent).await {
            Ok(order) => {
                placed = Some(order);
                break;
            }
            Err(e) => {
                if is_trading_bound_error(&e) {
                    return TwoLegOutcome::TradingBound { reason: e };
                }
                if classify_order_error(&e) == OrderErrorKind::PostOnlyCrossed && attempt < 2 {
                    continue;
                }
                return TwoLegOutcome::NoFill {
                    reason: format!("Maker 挂单失败: {e}"),
                };
            }
        }
    }

    let Some(mut maker_order) = placed else {
        return TwoLegOutcome::NoFill {
            reason: "Maker 挂单连续穿过盘口，放弃本轮".into(),
        };
    };

    // 2. Poll order store every 100ms until filled, adverse Taker drift triggers protective cancel,
    //    canceled by strategy command, or `maker_timeout_sec` elapses.
    let mut canceled_by_flag = false;
    let mut canceled_by_adverse_drift = false;
    let mut canceled_by_toxic_obi = false;
    let deadline_ms = now_ms() + (maker_timeout_sec.clamp(1.0, 600.0) * 1000.0) as i64;
    let order_notify = exec.orders.notifier_for(&maker_order.client_order_id);
    let taker_book_notify = exec.bus.book_notify(&taker_leg.exchange_id, &taker_leg.symbol);
    let maker_book_notify = exec.bus.book_notify(&maker_leg.exchange_id, &maker_leg.symbol);
    let mut order_wake = Box::pin(order_notify.notified());
    order_wake.as_mut().enable();
    let mut taker_book_wake = Box::pin(taker_book_notify.notified());
    taker_book_wake.as_mut().enable();
    let mut maker_book_wake = Box::pin(maker_book_notify.notified());
    maker_book_wake.as_mut().enable();
    if let Some(latest) = exec.orders.get(&maker_order.client_order_id) {
        maker_order = latest;
    }
    while !maker_order.status.is_terminal() && now_ms() < deadline_ms {
        if maker_order.filled_quantity >= quantity * 0.98 {
            break;
        }
        if cancel_flag.is_some_and(|f| f.load(Ordering::Relaxed)) {
            canceled_by_flag = true;
            break;
        }
        // Adverse-selection guard: if Maker has zero fill and Taker opposite BBO drifted adversely
        // by > ADVERSE_TAKER_DRIFT_BPS, pull our stale resting Maker quote immediately.
        if (quantity - maker_order.filled_quantity) > quantity * 0.02 && initial_taker_ref > 0.0 {
            let live_taker = fresh_taker_ref_price(exec, taker_leg, now_ms());
            if live_taker.is_finite() && live_taker > 0.0 {
                let adverse_bps = if taker_leg.side == "buy" {
                    (live_taker - initial_taker_ref) / initial_taker_ref * 10_000.0
                } else {
                    (initial_taker_ref - live_taker) / initial_taker_ref * 10_000.0
                };
                if adverse_bps > ADVERSE_TAKER_DRIFT_BPS {
                    canceled_by_adverse_drift = true;
                    break;
                }
            }
        }
        // Toxic-fill OBI guard: cancel resting 0-filled Maker quote when top-3 opposing
        // order-book imbalance exceeds OBI_CANCEL_THRESHOLD.
        if (quantity - maker_order.filled_quantity) > quantity * 0.02 {
            let mkey = (maker_leg.exchange_id.clone(), maker_leg.symbol.clone());
            let toxic = exec
                .bus
                .get_book(&maker_leg.exchange_id, &maker_leg.symbol)
                .filter(|b| exec.streams.is_fresh_at(&mkey, Some(b.ts), now_ms()))
                .and_then(|b| orderbook_top_imbalance(&b, OBI_DEPTH_LEVELS))
                .is_some_and(|obi| is_toxic_obi(&maker_leg.side, obi, OBI_CANCEL_THRESHOLD));
            if toxic {
                canceled_by_toxic_obi = true;
                break;
            }
        }
        let remaining_ms = deadline_ms.saturating_sub(now_ms()).max(0) as u64;
        let sleep_ms = MAKER_POLL_MS.min(remaining_ms.max(1));
        tokio::select! {
            biased;
            _ = order_wake.as_mut() => {
                order_wake.set(order_notify.notified());
                order_wake.as_mut().enable();
            }
            _ = taker_book_wake.as_mut() => {
                taker_book_wake.set(taker_book_notify.notified());
                taker_book_wake.as_mut().enable();
            }
            _ = maker_book_wake.as_mut() => {
                maker_book_wake.set(maker_book_notify.notified());
                maker_book_wake.as_mut().enable();
            }
            _ = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
        }
        if let Some(latest) = exec.orders.get(&maker_order.client_order_id) {
            maker_order = latest;
        }
    }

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
            return TwoLegOutcome::Imbalanced {
                reason: format!(
                    "Maker 撤单后仍非终态 ({detail})，禁止对冲并交由单腿修复"
                ),
            };
        }
    }

    let filled_maker = maker_order.filled_quantity;
    if !filled_maker.is_finite() || filled_maker < 0.0 {
        return TwoLegOutcome::Imbalanced {
            reason: format!(
                "Maker 成交数量异常 ({filled_maker})，禁止对冲并交由单腿修复"
            ),
        };
    }
    if filled_maker <= 0.0 {
        return TwoLegOutcome::NoFill {
            reason: if canceled_by_flag {
                "策略已停用/删除，Maker 挂单已撤单".into()
            } else if canceled_by_adverse_drift {
                "对冲腿盘口反向漂移超阈值，主动撤离防逆向选择".into()
            } else if canceled_by_toxic_obi {
                "盘口失衡度超阈值，主动撤离防逆向毒单".into()
            } else {
                "Maker 挂单超时未成交，已撤单".into()
            },
        };
    }

    // 3. Refresh live Taker book after Maker wait, then hedge exact filled qty via IOC.
    let taker_ref_px = fresh_taker_ref_price(exec, taker_leg, now_ms());
    let hedge_px = ioc_price(taker_ref_px, &taker_leg.side, hedge_slippage_bps);
    let hedge_res = execution::place_order(
        exec,
        PlaceIntent {
            account_id: taker_leg.account_id.clone(),
            symbol: taker_leg.symbol.clone(),
            side: taker_leg.side.clone(),
            order_type: "ioc".to_string(),
            quantity: filled_maker,
            price: hedge_px,
            reduce_only: taker_leg.reduce_only,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            origin: origin.to_string(),
            client_order_id: None,
            trigger_slippage_bps: None,
        },
    )
    .await;

    // If Taker IOC is Unresolved or non-terminal, best-effort cancel it and transition
    // to Reconciling WITHOUT blind rollback of the Maker leg.
    if let Ok(ref hedge_order) = hedge_res {
        if hedge_order.status == OrderStatus::Unresolved || !hedge_order.status.is_terminal() {
            best_effort_cancel_non_terminal(exec, taker_leg, hedge_order).await;
            return TwoLegOutcome::Imbalanced {
                reason: format!(
                    "Taker 对冲单未达终态 (status={:?}, filled={:.6})，跳过盲目回滚并交由单腿修复核实",
                    hedge_order.status, hedge_order.filled_quantity
                ),
            };
        }
    }

    let filled_taker = hedge_res.as_ref().map(|o| o.filled_quantity).unwrap_or(0.0);
    if filled_taker > 0.0 && (filled_maker - filled_taker).abs() / filled_maker <= 0.02 {
        let avg_m_opt = maker_order
            .average_fill_price
            .filter(|p| p.is_finite() && *p > 0.0);
        let avg_t_opt = hedge_res
            .as_ref()
            .ok()
            .and_then(|o| o.average_fill_price)
            .filter(|p| p.is_finite() && *p > 0.0);
        let avg_m = avg_m_opt.unwrap_or(maker_leg.mark_px);
        let avg_t = avg_t_opt.unwrap_or(taker_leg.mark_px);
        let (avg_px_a, avg_px_b) = if maker_is_a {
            (avg_m_opt, avg_t_opt)
        } else {
            (avg_t_opt, avg_m_opt)
        };
        return TwoLegOutcome::Hedged {
            filled_qty: filled_maker.min(filled_taker),
            avg_px: (avg_m + avg_t) * 0.5,
            avg_px_a,
            avg_px_b,
        };
    }

    // 4. If Taker overfilled beyond the 2% tolerance, fail closed to Imbalanced immediately
    //    instead of clamping `(filled_maker - filled_taker).max(0.0)` to 0.0 and calling rollback(0.0).
    if let Some(imbalanced) = check_taker_overfill(filled_maker, filled_taker) {
        return imbalanced;
    }

    // 5. On CLOSE paths (`reduce_only`), never roll back the already-reduced/flat
    //    Maker leg; transition directly to `Reconciling` so the remaining open leg closes.
    //    On OPEN paths, roll back unhedged Maker excess via `ORPHAN_SLIPPAGE_STEPS`.
    let excess = (filled_maker - filled_taker).max(0.0);
    let avg_m_partial = maker_order.average_fill_price.unwrap_or(maker_leg.mark_px);
    let avg_t_partial = hedge_res
        .as_ref()
        .ok()
        .and_then(|o| o.average_fill_price)
        .unwrap_or(taker_leg.mark_px);
    resolve_asymmetric_fill(
        AsymmetricFillCtx {
            reduce_only: maker_leg.reduce_only,
            excess_qty: excess,
            hedged_qty: filled_taker,
            avg_px: (avg_m_partial + avg_t_partial) * 0.5,
            close_imbalance_reason: format!(
                "平仓双腿成交不对称 (Maker={:.6}, Taker={:.6})，交由单腿修复平掉剩余持仓",
                filled_maker, filled_taker
            ),
            rollback_ok_reason: format!("Taker 对冲未成交，Maker 腿已自动回滚 ({:.6})", excess),
            rollback_partial_reason: format!("Maker 孤儿腿部分回滚未清零 ({:.6})", excess),
            rollback_err_prefix: "Maker 孤儿腿回滚失败",
        },
        |qty| async move {
            let rollback_side = if maker_leg.side == "buy" {
                "sell"
            } else {
                "buy"
            };
            let rollback_spec = LegExecSpec {
                account_id: maker_leg.account_id.clone(),
                exchange_id: maker_leg.exchange_id.clone(),
                symbol: maker_leg.symbol.clone(),
                side: rollback_side.to_string(),
                mark_px: maker_leg.mark_px,
                reduce_only: true,
                taker_fee: maker_leg.taker_fee,
                maker_fee: maker_leg.maker_fee,
            };
            let fresh_ref_px = fresh_taker_ref_price(exec, &rollback_spec, now_ms());
            execution::flatten_leg_with_steps(
                exec,
                &execution::FlattenLegParams {
                    account_id: &maker_leg.account_id,
                    exchange_id: &maker_leg.exchange_id,
                    symbol: &maker_leg.symbol,
                    original_side: &maker_leg.side,
                    excess: qty,
                    fallback_px: fresh_ref_px,
                    origin: &format!("{origin}:orphan"),
                    base_slippage_bps: 0.0,
                },
                ORPHAN_SLIPPAGE_STEPS,
            )
            .await
            .map(|o| o.filled_quantity)
        },
    )
    .await
}

fn validate_dual_ioc_fills(filled_a: f64, filled_b: f64) -> Option<TwoLegOutcome> {
    if !filled_a.is_finite() || !filled_b.is_finite() || filled_a < 0.0 || filled_b < 0.0 {
        return Some(TwoLegOutcome::Imbalanced {
            reason: format!(
                "双腿 IOC 返回非法成交量 (A={filled_a}, B={filled_b})，进入单腿修复"
            ),
        });
    }
    None
}

/// Quantity-weighted average fill price combining two partial fill legs
/// (e.g. a lagging Maker partial fill plus the Taker IOC hedge fill).
pub fn weighted_fill_vwap(
    qty_1: f64,
    px_1: Option<f64>,
    qty_2: f64,
    px_2: Option<f64>,
) -> Option<f64> {
    let valid_1 = if qty_1.is_finite() && qty_1 > 0.0 {
        px_1.filter(|p| p.is_finite() && *p > 0.0)
            .map(|p| (qty_1, p))
    } else {
        None
    };
    let valid_2 = if qty_2.is_finite() && qty_2 > 0.0 {
        px_2.filter(|p| p.is_finite() && *p > 0.0)
            .map(|p| (qty_2, p))
    } else {
        None
    };
    match (valid_1, valid_2) {
        (Some((q1, p1)), Some((q2, p2))) => {
            let denom = q1 + q2;
            (denom.is_finite() && denom > 0.0).then(|| (q1 * p1 + q2 * p2) / denom)
        }
        (Some((_, p1)), None) => Some(p1),
        (None, Some((_, p2))) => Some(p2),
        (None, None) => None,
    }
}

/// Fail-closed decision when one leg of `BothMaker` fails initial placement
/// and the surviving leg has been canceled and re-read from `OrderStore`.
pub fn classify_both_maker_single_leg_error(
    surviving_status: OrderStatus,
    surviving_filled_qty: f64,
    err: String,
    failed_leg_label: &str,
) -> TwoLegOutcome {
    if !surviving_status.is_terminal()
        || !surviving_filled_qty.is_finite()
        || surviving_filled_qty != 0.0
    {
        return TwoLegOutcome::Imbalanced {
            reason: format!(
                "双腿 Maker {failed_leg_label} 腿挂单失败且对端未确认零成交终态 (status={surviving_status:?}, filled={surviving_filled_qty})，交由单腿修复核实: {err}"
            ),
        };
    }
    if is_trading_bound_error(&err) {
        return TwoLegOutcome::TradingBound { reason: err };
    }
    TwoLegOutcome::NoFill {
        reason: format!("双腿 Maker {failed_leg_label} 腿挂单失败，对端已确认零成交撤单: {err}"),
    }
}

/// Conditional dual-Maker Post-Only execution: places passive Post-Only orders on both legs
/// simultaneously; polls every `MAKER_POLL_MS`; as soon as either leg fills (or timeout/cancel),
/// cancels both resting remainders and hedges any net filled imbalance via Taker IOC.
async fn place_post_only_with_backoff(
    exec: &ExecDeps,
    leg: &LegExecSpec,
    quantity: f64,
    origin: &str,
    cancel_flag: Option<&AtomicBool>,
) -> Result<OrderInfo, String> {
    let mut last_err = "Maker 挂单连续穿过盘口".to_string();
    for attempt in 0..3u32 {
        if cancel_flag.is_some_and(|f| f.load(Ordering::Relaxed)) {
            return Err("策略已停用或删除，取消 Maker 挂单".to_string());
        }
        let px = passive_maker_price(exec, leg, attempt);
        let intent = PlaceIntent {
            account_id: leg.account_id.clone(),
            symbol: leg.symbol.clone(),
            side: leg.side.clone(),
            order_type: "post_only".to_string(),
            quantity,
            price: px,
            reduce_only: leg.reduce_only,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            origin: origin.to_string(),
            client_order_id: None,
            trigger_slippage_bps: None,
        };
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

async fn execute_both_maker_then_hedge(
    exec: &ExecDeps,
    ctx: &BothMakerCtx<'_>,
) -> TwoLegOutcome {
    let BothMakerCtx {
        leg_a,
        leg_b,
        quantity,
        maker_timeout_sec,
        order_slippage_bps,
        origin,
        cancel_flag,
    } = *ctx;
    let hedge_slippage_bps = if order_slippage_bps.is_finite() && order_slippage_bps > 0.0 {
        order_slippage_bps
    } else {
        HEDGE_SLIPPAGE_BPS
    };
    let initial_ref_a = fresh_taker_ref_price(exec, leg_a, now_ms());
    let initial_ref_b = fresh_taker_ref_price(exec, leg_b, now_ms());

    let (res_a, res_b) = tokio::join!(
        place_post_only_with_backoff(exec, leg_a, quantity, origin, cancel_flag),
        place_post_only_with_backoff(exec, leg_b, quantity, origin, cancel_flag),
    );
    let (mut ord_a, mut ord_b) = match (res_a, res_b) {
        (Ok(a), Ok(b)) => (a, b),
        (Ok(mut a), Err(e)) => {
            best_effort_cancel_non_terminal(exec, leg_a, &a).await;
            if let Some(latest) = exec.orders.get(&a.client_order_id) {
                a = latest;
            }
            return classify_both_maker_single_leg_error(a.status, a.filled_quantity, e, "B");
        }
        (Err(e), Ok(mut b)) => {
            best_effort_cancel_non_terminal(exec, leg_b, &b).await;
            if let Some(latest) = exec.orders.get(&b.client_order_id) {
                b = latest;
            }
            return classify_both_maker_single_leg_error(b.status, b.filled_quantity, e, "A");
        }
        (Err(ea), Err(eb)) => {
            if is_trading_bound_error(&ea) {
                return TwoLegOutcome::TradingBound { reason: ea };
            }
            if is_trading_bound_error(&eb) {
                return TwoLegOutcome::TradingBound { reason: eb };
            }
            return TwoLegOutcome::NoFill {
                reason: format!("双腿 Maker 挂单均失败: A={ea}; B={eb}"),
            };
        }
    };

    let deadline_ms = now_ms() + (maker_timeout_sec.clamp(1.0, 600.0) * 1000.0) as i64;
    let notify_a = exec.orders.notifier_for(&ord_a.client_order_id);
    let notify_b = exec.orders.notifier_for(&ord_b.client_order_id);
    let book_notify_a = exec.bus.book_notify(&leg_a.exchange_id, &leg_a.symbol);
    let book_notify_b = exec.bus.book_notify(&leg_b.exchange_id, &leg_b.symbol);
    let mut wake_a = Box::pin(notify_a.notified());
    wake_a.as_mut().enable();
    let mut wake_b = Box::pin(notify_b.notified());
    wake_b.as_mut().enable();
    let mut book_wake_a = Box::pin(book_notify_a.notified());
    book_wake_a.as_mut().enable();
    let mut book_wake_b = Box::pin(book_notify_b.notified());
    book_wake_b.as_mut().enable();
    if let Some(la) = exec.orders.get(&ord_a.client_order_id) {
        ord_a = la;
    }
    if let Some(lb) = exec.orders.get(&ord_b.client_order_id) {
        ord_b = lb;
    }
    while (!ord_a.status.is_terminal() || !ord_b.status.is_terminal()) && now_ms() < deadline_ms {
        if ord_a.filled_quantity > 0.0 || ord_b.filled_quantity > 0.0 {
            // Give the opposite resting Maker a brief 200ms grace window to also fill passively.
            if ord_a.filled_quantity >= quantity * 0.98 && ord_b.filled_quantity >= quantity * 0.98 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            if let Some(la) = exec.orders.get(&ord_a.client_order_id) {
                ord_a = la;
            }
            if let Some(lb) = exec.orders.get(&ord_b.client_order_id) {
                ord_b = lb;
            }
            break;
        }
        if cancel_flag.is_some_and(|f| f.load(Ordering::Relaxed)) {
            break;
        }
        // Adverse-selection drift guard while both legs have zero fills.
        let now_t = now_ms();
        let drifted = [(leg_a, initial_ref_a), (leg_b, initial_ref_b)]
            .iter()
            .any(|(leg, init_ref)| {
                if *init_ref <= 0.0 {
                    return false;
                }
                let live_ref = fresh_taker_ref_price(exec, leg, now_t);
                if !live_ref.is_finite() || live_ref <= 0.0 {
                    return false;
                }
                let adverse_bps = if leg.side == "buy" {
                    (live_ref - *init_ref) / *init_ref * 10_000.0
                } else {
                    (*init_ref - live_ref) / *init_ref * 10_000.0
                };
                adverse_bps > ADVERSE_TAKER_DRIFT_BPS
            });
        if drifted {
            break;
        }
        // Toxic-fill OBI guard while both legs have zero fills.
        let toxic_obi = [leg_a, leg_b].iter().any(|leg| {
            let key = (leg.exchange_id.clone(), leg.symbol.clone());
            exec.bus
                .get_book(&leg.exchange_id, &leg.symbol)
                .filter(|b| exec.streams.is_fresh_at(&key, Some(b.ts), now_t))
                .and_then(|b| orderbook_top_imbalance(&b, OBI_DEPTH_LEVELS))
                .is_some_and(|obi| is_toxic_obi(&leg.side, obi, OBI_CANCEL_THRESHOLD))
        });
        if toxic_obi {
            break;
        }
        let remaining_ms = deadline_ms.saturating_sub(now_ms()).max(0) as u64;
        let sleep_ms = MAKER_POLL_MS.min(remaining_ms.max(1));
        tokio::select! {
            biased;
            _ = wake_a.as_mut() => {
                wake_a.set(notify_a.notified());
                wake_a.as_mut().enable();
            }
            _ = wake_b.as_mut() => {
                wake_b.set(notify_b.notified());
                wake_b.as_mut().enable();
            }
            _ = book_wake_a.as_mut() => {
                book_wake_a.set(book_notify_a.notified());
                book_wake_a.as_mut().enable();
            }
            _ = book_wake_b.as_mut() => {
                book_wake_b.set(book_notify_b.notified());
                book_wake_b.as_mut().enable();
            }
            _ = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
        }
        if let Some(la) = exec.orders.get(&ord_a.client_order_id) {
            ord_a = la;
        }
        if let Some(lb) = exec.orders.get(&ord_b.client_order_id) {
            ord_b = lb;
        }
    }

    // Cancel any resting remainders on both legs and refresh terminal state.
    if !ord_a.status.is_terminal() {
        best_effort_cancel_non_terminal(exec, leg_a, &ord_a).await;
        if let Some(la) = exec.orders.get(&ord_a.client_order_id) {
            ord_a = la;
        }
    }
    if !ord_b.status.is_terminal() {
        best_effort_cancel_non_terminal(exec, leg_b, &ord_b).await;
        if let Some(lb) = exec.orders.get(&ord_b.client_order_id) {
            ord_b = lb;
        }
    }

    if !ord_a.status.is_terminal() || !ord_b.status.is_terminal() {
        return TwoLegOutcome::Imbalanced {
            reason: format!(
                "双腿 Maker 撤单后未达终态 (A={:?}, B={:?})，交由单腿修复核实",
                ord_a.status, ord_b.status
            ),
        };
    }

    if let Some(imbalanced) = validate_dual_ioc_fills(ord_a.filled_quantity, ord_b.filled_quantity)
    {
        return imbalanced;
    }
    let fa = ord_a.filled_quantity;
    let fb = ord_b.filled_quantity;
    if fa <= 0.0 && fb <= 0.0 {
        return TwoLegOutcome::NoFill {
            reason: "双腿 Maker 挂单未成交，已撤单".into(),
        };
    }

    let max_f = fa.max(fb);
    if (fa - fb).abs() / max_f <= 0.02 {
        let avg_a = ord_a.average_fill_price.filter(|p| p.is_finite() && *p > 0.0);
        let avg_b = ord_b.average_fill_price.filter(|p| p.is_finite() && *p > 0.0);
        let avg_px = match (avg_a, avg_b) {
            (Some(a), Some(b)) => (a + b) * 0.5,
            (Some(a), None) => a,
            (None, Some(b)) => b,
            (None, None) => (leg_a.mark_px + leg_b.mark_px) * 0.5,
        };
        return TwoLegOutcome::Hedged {
            filled_qty: fa.min(fb),
            avg_px,
            avg_px_a: avg_a,
            avg_px_b: avg_b,
        };
    }

    // Hedge the remaining delta via Taker IOC on the lagging leg.
    let (lag_leg, delta, lag_is_a) = if fa > fb {
        (leg_b, fa - fb, false)
    } else {
        (leg_a, fb - fa, true)
    };
    let ref_px = fresh_taker_ref_price(exec, lag_leg, now_ms());
    let hedge_px = ioc_price(ref_px, &lag_leg.side, hedge_slippage_bps);
    let hedge_res = execution::place_order(
        exec,
        PlaceIntent {
            account_id: lag_leg.account_id.clone(),
            symbol: lag_leg.symbol.clone(),
            side: lag_leg.side.clone(),
            order_type: "ioc".to_string(),
            quantity: delta,
            price: hedge_px,
            reduce_only: lag_leg.reduce_only,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            origin: origin.to_string(),
            client_order_id: None,
            trigger_slippage_bps: None,
        },
    )
    .await;

    if let Ok(ref h) = hedge_res {
        if h.status == OrderStatus::Unresolved || !h.status.is_terminal() {
            best_effort_cancel_non_terminal(exec, lag_leg, h).await;
            return TwoLegOutcome::Imbalanced {
                reason: format!("双腿 Maker 差额对冲未达终态 (status={:?})，交由单腿修复", h.status),
            };
        }
        if !h.filled_quantity.is_finite() || h.filled_quantity < 0.0 {
            return TwoLegOutcome::Imbalanced {
                reason: format!(
                    "双腿 Maker 差额对冲返回非法成交量 ({})，交由单腿修复",
                    h.filled_quantity
                ),
            };
        }
        let lag_maker_qty = if lag_is_a { fa } else { fb };
        let total_lag = lag_maker_qty + h.filled_quantity;
        let lead = fa.max(fb);
        if total_lag > 0.0 && (lead - total_lag).abs() / lead <= 0.02 {
            let h_px = h.average_fill_price.filter(|p| p.is_finite() && *p > 0.0);
            let raw_a = ord_a.average_fill_price.filter(|p| p.is_finite() && *p > 0.0);
            let raw_b = ord_b.average_fill_price.filter(|p| p.is_finite() && *p > 0.0);
            let avg_a = if lag_is_a {
                weighted_fill_vwap(fa, raw_a, h.filled_quantity, h_px)
            } else {
                raw_a
            };
            let avg_b = if !lag_is_a {
                weighted_fill_vwap(fb, raw_b, h.filled_quantity, h_px)
            } else {
                raw_b
            };
            let avg_px = match (avg_a, avg_b) {
                (Some(a), Some(b)) => (a + b) * 0.5,
                (Some(a), None) => a,
                (None, Some(b)) => b,
                (None, None) => (leg_a.mark_px + leg_b.mark_px) * 0.5,
            };
            return TwoLegOutcome::Hedged {
                filled_qty: lead.min(total_lag),
                avg_px,
                avg_px_a: avg_a,
                avg_px_b: avg_b,
            };
        }
    }

    TwoLegOutcome::Imbalanced {
        reason: format!("双腿 Maker 差额补齐未完全对冲 (fa={fa:.6}, fb={fb:.6})，交由单腿修复"),
    }
}

async fn execute_dual_ioc(
    exec: &ExecDeps,
    leg_a: &LegExecSpec,
    leg_b: &LegExecSpec,
    quantity: f64,
    order_slippage_bps: f64,
    origin: &str,
) -> TwoLegOutcome {
    let now = now_ms();
    let ref_px_a = fresh_taker_ref_price(exec, leg_a, now);
    let ref_px_b = fresh_taker_ref_price(exec, leg_b, now);
    let px_a = ioc_price(ref_px_a, &leg_a.side, order_slippage_bps);
    let px_b = ioc_price(ref_px_b, &leg_b.side, order_slippage_bps);

    let intent_a = PlaceIntent {
        account_id: leg_a.account_id.clone(),
        symbol: leg_a.symbol.clone(),
        side: leg_a.side.clone(),
        order_type: "ioc".to_string(),
        quantity,
        price: px_a,
        reduce_only: leg_a.reduce_only,
        trigger_px: None,
        tpsl: None,
        is_market: None,
        trigger_is_market: None,
        origin: origin.to_string(),
        client_order_id: None,
        trigger_slippage_bps: None,
    };
    let intent_b = PlaceIntent {
        account_id: leg_b.account_id.clone(),
        symbol: leg_b.symbol.clone(),
        side: leg_b.side.clone(),
        order_type: "ioc".to_string(),
        quantity,
        price: px_b,
        reduce_only: leg_b.reduce_only,
        trigger_px: None,
        tpsl: None,
        is_market: None,
        trigger_is_market: None,
        origin: origin.to_string(),
        client_order_id: None,
        trigger_slippage_bps: None,
    };

    let (res_a, res_b) = tokio::join!(
        execution::place_order(exec, intent_a),
        execution::place_order(exec, intent_b),
    );

    // If either IOC leg is Unresolved or non-terminal, best-effort cancel non-terminal
    // open orders and return Imbalanced WITHOUT blind rollback of the other leg.
    let non_term_a = res_a
        .as_ref()
        .is_ok_and(|o| o.status == OrderStatus::Unresolved || !o.status.is_terminal());
    let non_term_b = res_b
        .as_ref()
        .is_ok_and(|o| o.status == OrderStatus::Unresolved || !o.status.is_terminal());
    if non_term_a || non_term_b {
        if let Ok(ref oa) = res_a {
            best_effort_cancel_non_terminal(exec, leg_a, oa).await;
        }
        if let Ok(ref ob) = res_b {
            best_effort_cancel_non_terminal(exec, leg_b, ob).await;
        }
        return TwoLegOutcome::Imbalanced {
            reason: format!(
                "双腿 IOC 存在未达终态订单 (A={:?}, B={:?})，跳过盲目回滚并交由单腿修复核实",
                res_a.as_ref().map(|o| o.status),
                res_b.as_ref().map(|o| o.status),
            ),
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
        };
    }

    let max_fill = filled_a.max(filled_b);
    let diff = (filled_a - filled_b).abs();
    if filled_a > 0.0 && filled_b > 0.0 && diff / max_fill <= 0.02 {
        let avg_a_opt = res_a
            .as_ref()
            .ok()
            .and_then(|o| o.average_fill_price)
            .filter(|p| p.is_finite() && *p > 0.0);
        let avg_b_opt = res_b
            .as_ref()
            .ok()
            .and_then(|o| o.average_fill_price)
            .filter(|p| p.is_finite() && *p > 0.0);
        let avg_a = avg_a_opt.unwrap_or(leg_a.mark_px);
        let avg_b = avg_b_opt.unwrap_or(leg_b.mark_px);
        return TwoLegOutcome::Hedged {
            filled_qty: filled_a.min(filled_b),
            avg_px: (avg_a + avg_b) * 0.5,
            avg_px_a: avg_a_opt,
            avg_px_b: avg_b_opt,
        };
    }

    let (excess_leg, excess_qty) = if filled_a > filled_b {
        (leg_a, filled_a - filled_b)
    } else {
        (leg_b, filled_b - filled_a)
    };

    let avg_a_partial = res_a
        .as_ref()
        .ok()
        .and_then(|o| o.average_fill_price)
        .unwrap_or(leg_a.mark_px);
    let avg_b_partial = res_b
        .as_ref()
        .ok()
        .and_then(|o| o.average_fill_price)
        .unwrap_or(leg_b.mark_px);
    resolve_asymmetric_fill(
        AsymmetricFillCtx {
            reduce_only: excess_leg.reduce_only,
            excess_qty,
            hedged_qty: filled_a.min(filled_b),
            avg_px: (avg_a_partial + avg_b_partial) * 0.5,
            close_imbalance_reason: format!(
                "双腿平仓成交不对称 (A={:.6}, B={:.6}, 差额={:.6})，交由单腿修复平掉剩余持仓",
                filled_a, filled_b, excess_qty
            ),
            rollback_ok_reason: format!("单腿成交已自动回滚 ({:.6})", excess_qty),
            rollback_partial_reason: format!("孤儿腿部分回滚未清零，需进入单腿修复 ({:.6})", excess_qty),
            rollback_err_prefix: "孤儿腿回滚失败",
        },
        |qty| async move {
            let rollback_side = if excess_leg.side == "buy" {
                "sell"
            } else {
                "buy"
            };
            let rollback_spec = LegExecSpec {
                account_id: excess_leg.account_id.clone(),
                exchange_id: excess_leg.exchange_id.clone(),
                symbol: excess_leg.symbol.clone(),
                side: rollback_side.to_string(),
                mark_px: excess_leg.mark_px,
                reduce_only: true,
                taker_fee: excess_leg.taker_fee,
                maker_fee: excess_leg.maker_fee,
            };
            let fresh_ref_px = fresh_taker_ref_price(exec, &rollback_spec, now_ms());
            execution::flatten_leg_with_steps(
                exec,
                &execution::FlattenLegParams {
                    account_id: &excess_leg.account_id,
                    exchange_id: &excess_leg.exchange_id,
                    symbol: &excess_leg.symbol,
                    original_side: &excess_leg.side,
                    excess: qty,
                    fallback_px: fresh_ref_px,
                    origin: &format!("{origin}:orphan"),
                    base_slippage_bps: 0.0,
                },
                ORPHAN_SLIPPAGE_STEPS,
            )
            .await
            .map(|o| o.filled_quantity)
        },
    )
    .await
}

/// Return `Some(TwoLegOutcome::Imbalanced)` when the taker leg overfilled beyond the
/// 2% hedge tolerance relative to `filled_maker`, preventing `(filled_maker - filled_taker).max(0.0)`
/// from clamping the excess to `0.0` and calling `rollback_fn(0.0)`.
fn check_taker_overfill(filled_maker: f64, filled_taker: f64) -> Option<TwoLegOutcome> {
    if !filled_maker.is_finite() || !filled_taker.is_finite() || filled_maker < 0.0 || filled_taker < 0.0 {
        Some(TwoLegOutcome::Imbalanced {
            reason: format!(
                "成交数量非法 (Maker={filled_maker}, Taker={filled_taker})，交由单腿修复核实"
            ),
        })
    } else if filled_taker > filled_maker * 1.02 {
        Some(TwoLegOutcome::Imbalanced {
            reason: format!(
                "Taker 对冲单超额成交 (Maker={:.6}, Taker={:.6})，交由单腿修复核实",
                filled_maker, filled_taker
            ),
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
    Fut: std::future::Future<Output = Result<f64, String>>,
{
    let AsymmetricFillCtx {
        reduce_only,
        excess_qty,
        hedged_qty,
        avg_px,
        close_imbalance_reason,
        rollback_ok_reason,
        rollback_partial_reason,
        rollback_err_prefix,
    } = ctx;
    if reduce_only {
        return TwoLegOutcome::Imbalanced {
            reason: close_imbalance_reason,
        };
    }

    match rollback_fn(excess_qty).await {
        Ok(rolled_qty) if rolled_qty >= excess_qty * 0.98 => {
            if hedged_qty <= 0.0 {
                TwoLegOutcome::RolledBack {
                    reason: rollback_ok_reason,
                }
            } else {
                TwoLegOutcome::Hedged {
                    filled_qty: hedged_qty,
                    avg_px,
                    avg_px_a: None,
                    avg_px_b: None,
                }
            }
        }
        Ok(_) => TwoLegOutcome::Imbalanced {
            reason: rollback_partial_reason,
        },
        Err(e) => TwoLegOutcome::Imbalanced {
            reason: format!("{rollback_err_prefix}: {e}"),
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
                avg_px: 100.0,
                close_imbalance_reason: "close asymmetry".to_string(),
                rollback_ok_reason: "rolled back".to_string(),
                rollback_partial_reason: "partial".to_string(),
                rollback_err_prefix: "err",
            },
            move |_qty| async move {
                calls_ref.fetch_add(1, Ordering::SeqCst);
                Ok(1.0)
            },
        )
        .await;

        assert_eq!(rollback_calls.load(Ordering::SeqCst), 0);
        assert!(matches!(outcome, TwoLegOutcome::Imbalanced { .. }));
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
                avg_px: 100.0,
                close_imbalance_reason: "close asymmetry".to_string(),
                rollback_ok_reason: "rolled back".to_string(),
                rollback_partial_reason: "partial".to_string(),
                rollback_err_prefix: "err",
            },
            move |qty| async move {
                calls_ref.fetch_add(1, Ordering::SeqCst);
                Ok(qty)
            },
        )
        .await;

        assert_eq!(rollback_calls.load(Ordering::SeqCst), 1);
        assert!(matches!(outcome, TwoLegOutcome::RolledBack { .. }));
    }

    #[tokio::test]
    async fn open_path_partial_hedge_rollback_returns_hedged_for_matched_qty() {
        let outcome = resolve_asymmetric_fill(
            AsymmetricFillCtx {
                reduce_only: false,
                excess_qty: 0.4,
                hedged_qty: 0.6,
                avg_px: 100.0,
                close_imbalance_reason: "close asymmetry".to_string(),
                rollback_ok_reason: "rolled back".to_string(),
                rollback_partial_reason: "partial".to_string(),
                rollback_err_prefix: "err",
            },
            |qty| async move { Ok(qty) },
        )
        .await;

        match outcome {
            TwoLegOutcome::Hedged { filled_qty, avg_px, .. } => {
                assert!((filled_qty - 0.6).abs() < 1e-9);
                assert!((avg_px - 100.0).abs() < 1e-9);
            }
            other => panic!("expected Hedged, got {other:?}"),
        }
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
        assert!(check_taker_overfill(1.0, 0.5).is_none());
        assert!(check_taker_overfill(1.0, 1.0).is_none());
        assert!(check_taker_overfill(1.0, 1.02).is_none());
        match check_taker_overfill(1.0, 1.05) {
            Some(TwoLegOutcome::Imbalanced { reason }) => {
                assert!(reason.contains("超额成交"));
            }
            other => panic!("expected Imbalanced for taker overfill, got {other:?}"),
        }
        assert!(matches!(
            check_taker_overfill(f64::NAN, 1.0),
            Some(TwoLegOutcome::Imbalanced { .. })
        ));
        assert!(matches!(
            check_taker_overfill(1.0, f64::NAN),
            Some(TwoLegOutcome::Imbalanced { .. })
        ));
        assert!(matches!(
            check_taker_overfill(f64::INFINITY, 1.0),
            Some(TwoLegOutcome::Imbalanced { .. })
        ));
        assert!(matches!(
            check_taker_overfill(1.0, f64::INFINITY),
            Some(TwoLegOutcome::Imbalanced { .. })
        ));
        assert!(matches!(
            check_taker_overfill(1.0, -0.5),
            Some(TwoLegOutcome::Imbalanced { .. })
        ));
        assert!(matches!(
            check_taker_overfill(-0.1, 0.0),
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
                Some(TwoLegOutcome::Imbalanced { reason }) => {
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
    fn both_maker_partial_submit_nan_and_weighted_vwap_guards() {
        // Surviving leg with partial fill or non-terminal status or NaN must be Imbalanced.
        assert!(matches!(
            classify_both_maker_single_leg_error(OrderStatus::Filled, 0.5, "bound".into(), "B"),
            TwoLegOutcome::Imbalanced { .. }
        ));
        assert!(matches!(
            classify_both_maker_single_leg_error(OrderStatus::Open, 0.0, "err".into(), "B"),
            TwoLegOutcome::Imbalanced { .. }
        ));
        assert!(matches!(
            classify_both_maker_single_leg_error(
                OrderStatus::Canceled,
                f64::NAN,
                "err".into(),
                "A"
            ),
            TwoLegOutcome::Imbalanced { .. }
        ));
        assert!(matches!(
            classify_both_maker_single_leg_error(OrderStatus::Canceled, 0.0, "err".into(), "B"),
            TwoLegOutcome::NoFill { .. }
        ));
        assert!(matches!(
            classify_both_maker_single_leg_error(
                OrderStatus::Canceled,
                0.0,
                "FILL_WILL_EXCEED_TRADING_BOUND".into(),
                "B"
            ),
            TwoLegOutcome::TradingBound { .. }
        ));

        // Partial Maker + Taker hedge VWAP must weight both quantities accurately.
        let vwap = weighted_fill_vwap(0.25, Some(100.0), 0.75, Some(104.0)).expect("vwap");
        assert!((vwap - 103.0).abs() < 1e-9, "expected 103.0, got {vwap}");
        assert_eq!(weighted_fill_vwap(0.0, Some(100.0), 1.0, Some(104.0)), Some(104.0));
        assert_eq!(weighted_fill_vwap(1.0, Some(f64::NAN), 1.0, Some(104.0)), Some(104.0));
        assert_eq!(weighted_fill_vwap(0.0, None, 0.0, None), None);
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
}
