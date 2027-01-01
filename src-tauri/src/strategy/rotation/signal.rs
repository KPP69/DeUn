//! Live `信号数据` analyzer for `费率对冲轮换`.
//!
//! Pure real-time data-driven evaluation across `(exchange_a, exchange_b)` with zero
//! static asset-class buckets, session clocks, or hardcoded depth/horizon fences:
//! 1. Dual-cost split: role-aware effective L2 cost `C_eff(Q)` for EV/sizing vs
//!    worst-case 4x-Taker `C_stress(Q)` for corridor solvency (`corridor_bps >= 2 * C_stress`).
//! 2. Competing-risk survival-EV on a single unified clock (`H*`, `T_be`, `H_diff`, `net_apr`).
//! 3. Discrete L2 breakpoint sizing `Q*` maximizing `50% volume + 50% net funding`
//!    subject to the unbreakable `EV >= 0` (`至少不亏`) hard floor.
//! 4. Native 12h survival-window net APR ranking with fail-closed stale-book protection.

use serde::{Deserialize, Serialize};

use crate::bus::EventBus;
use crate::core::book::{
    basis_bps, executable_bbo_basis_bps, role_aware_depth_cost_bps, strict_vwap_for_qty,
};
use crate::core::market::MarketInfo;
use crate::core::precision::align_qty_pair;
use crate::core::types::OrderBook;
use crate::data_engine::realtime::RealtimeEngine;
use crate::market::catalog::MarketCatalog;
use crate::strategy::funding::{
    dec_to_f64, estimate_funding_decay_lambda, evaluate_funding_with_caps, evaluate_survival_ev,
    median_saturate, DirectionChoice, FundingLegInput, MakerFeeRole,
    SurvivalEvEval, SurvivalEvInput, MIN_SURVIVAL_HOLD_HOURS, OMEGA_WEIGHT_FUNDING,
    OMEGA_WEIGHT_VOLUME,
};
use crate::strategy::guard::BOOK_STALE_MS;
use crate::strategy::rotation::corridor::{
    compute_corridor_plan_with_config, dynamic_corridor_buffer_fraction, CorridorConfig,
    CorridorPlan, LegMarginSpec, OPEN_FEE_SLIPPAGE_BUFFER,
};
use crate::strategy::rotation::params::RotationParams;
use crate::strategy::rotation::timing::MAX_OPEN_BASIS_BPS;

/// One evaluated symbol row in `信号数据` (`RotationSignalView.tsx`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct RotationSignalRow {
    pub symbol: String,
    pub leg_a_symbol: String,
    pub leg_b_symbol: String,
    pub direction: String,
    pub direction_label: String,
    pub tradable: bool,
    pub block_reasons: Vec<String>,
    pub rank_score: f64,

    // Column 1 (Funding)
    pub rate_a_1h_bps: f64,
    pub rate_b_1h_bps: f64,
    pub gross_spread_1h_bps: f64,
    pub gross_apr_pct: f64,
    pub net_apr_pct: f64,
    pub next_apr_pct: Option<f64>,
    #[cfg_attr(test, ts(type = "number | null"))]
    pub next_funding_time_ms: Option<i64>,
    pub round_trip_fee_bps: f64,
    pub breakeven_hours: Option<f64>,
    pub floor_rate_warning: bool,

    // Column 2 (Corridor & Leverage)
    pub mark_px: f64,
    pub safe_leverage: f64,
    pub corridor_pct: f64,
    pub close_corridor_pct: f64,
    pub upper_liq_px: f64,
    pub lower_liq_px: f64,
    pub target_notional_usd: f64,
    pub target_qty: f64,

    // Column 3 (Depth & Basis)
    /// Directional executable BBO basis (positive = favorable to active trade direction).
    pub basis_bps: Option<f64>,
    /// Fixed leg-order mark basis `(mark_b - mark_a) / mid` for `BasisMidlineRing` & SQLite.
    #[serde(default)]
    pub raw_basis_bps: Option<f64>,
    pub depth_cost_bps: Option<f64>,
    pub volume_24h_usd: Option<f64>,
    pub maker_leg_label: String,

    // Ω & Σ-EV diagnostics (split settlement clocks, survival-EV rhythm, diagnostic sub-scores)
    #[serde(default)]
    #[cfg_attr(test, ts(type = "number | null"))]
    pub recv_next_funding_ms: Option<i64>,
    #[serde(default)]
    #[cfg_attr(test, ts(type = "number | null"))]
    pub pay_next_funding_ms: Option<i64>,
    #[serde(default)]
    pub elastic_tp_bps: f64,
    #[serde(default)]
    pub auto_hold_min: f64,
    #[serde(default)]
    pub auto_hold_max: f64,
    #[serde(default)]
    pub auto_maker_timeout_sec: f64,
    #[serde(default)]
    pub volume_score: f64,
    #[serde(default)]
    pub funding_score: f64,
    #[serde(default)]
    pub auto_depth_cap_bps: f64,
    #[serde(default)]
    pub expected_net_usd: f64,
    #[serde(default)]
    pub effective_cost_bps: f64,
    #[serde(default)]
    pub stress_cost_bps: f64,
    #[serde(default)]
    pub optimal_qty_ratio: f64,
    #[serde(default)]
    pub optimal_hold_hours: f64,
    #[serde(default)]
    pub diffusion_horizon_hours: f64,
    #[serde(default)]
    pub expected_net_bps: f64,
    #[serde(default)]
    pub has_fresh_book: bool,
    #[serde(default)]
    pub is_active_holding: bool,
    #[serde(default)]
    pub active_holding_notional_usd: Option<f64>,
    #[serde(default)]
    pub active_holding_qty: Option<f64>,
    #[serde(default)]
    pub active_effective_leverage: Option<f64>,
}

/// Default automatic hold window floor (minutes) used when per-symbol rhythm is unavailable.
pub const DEFAULT_AUTO_HOLD_MIN: f64 = 60.0;

/// Default automatic hold window ceiling (minutes) used when per-symbol rhythm is unavailable.
pub const DEFAULT_AUTO_HOLD_MAX: f64 = 120.0;

/// Discrete L2 breakpoint size multipliers evaluated from full margin down to `10%`.
const L2_QTY_MULTIPLIERS: [f64; 8] = [1.0, 0.88, 0.75, 0.60, 0.45, 0.30, 0.15, 0.10];

/// Complete `信号数据` report returned by `analyze_rotation_signals`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct RotationSignalReport {
    pub exchange_a: String,
    pub exchange_b: String,
    pub total_common: usize,
    pub tradable_count: usize,
    pub best_symbol: Option<String>,
    #[cfg_attr(test, ts(type = "number"))]
    pub generated_at_ms: i64,
    pub rows: Vec<RotationSignalRow>,
    #[serde(default)]
    pub active_symbol: Option<String>,
    #[serde(default)]
    pub active_phase: Option<String>,
}

/// Conservative built-in `(taker, maker)` fee fractions when account fee tiers are left blank,
/// preventing silent zero-fee distortion of EV and `AutoLowFee` role selection.
fn default_fees_for_exchange(exchange_id: &str) -> (f64, f64) {
    crate::venues::by_id(exchange_id.trim())
        .map(|v| v.default_fees())
        .unwrap_or((0.00050, 0.00020))
}

/// Defense-in-depth funding input builder:
/// - When `inst.next_funding_rate.is_some()` (e.g. Arcus), pass raw per-interval rates
///   and `funding_interval_hours`.
/// - Otherwise pass the already-normalized 1h rate `funding_1h` with `interval_hours = Some(1.0)`
///   so venues like Lighter are never double-divided by their settlement interval.
fn leg_funding_input(inst: &MarketInfo, taker_fee: f64, maker_fee: f64) -> FundingLegInput {
    if inst.next_funding_rate.is_some() {
        let rate_raw = inst.funding_rate_raw.or_else(|| {
            let h = inst
                .funding_interval_hours
                .filter(|h| h.is_finite() && *h > 0.0)?;
            inst.funding_1h.map(|r| r * h)
        });
        FundingLegInput {
            rate_raw,
            next_rate_raw: inst.next_funding_rate,
            interval_hours: inst.funding_interval_hours,
            taker_fee,
            maker_fee,
        }
    } else {
        FundingLegInput {
            rate_raw: inst.funding_1h,
            next_rate_raw: None,
            interval_hours: Some(1.0),
            taker_fee,
            maker_fee,
        }
    }
}

/// Freshness and structural sanity check for a live orderbook:
/// requires non-empty, finite, positive, uncrossed top-of-book (`bid < ask`),
/// and freshness via `streams.is_fresh_at` (when available) or `BOOK_STALE_MS`.
fn book_is_fresh(
    book: &OrderBook,
    streams: Option<&RealtimeEngine>,
    exchange_id: &str,
    symbol: &str,
    now_ms: i64,
) -> bool {
    let (Some(bid_lvl), Some(ask_lvl)) = (book.bids.first(), book.asks.first()) else {
        return false;
    };
    let (bid, ask) = (bid_lvl.0, ask_lvl.0);
    if !bid.is_finite() || !ask.is_finite() || bid <= 0.0 || bid >= ask {
        return false;
    }
    if let Some(st) = streams {
        st.is_entry_fresh_at(
            &(exchange_id.to_string(), symbol.to_string()),
            Some(book.ts),
            now_ms,
        )
    } else {
        book.ts > 0 && now_ms.saturating_sub(book.ts) <= BOOK_STALE_MS
    }
}

/// Venues that only expose BBO quotes with a placeholder top-level quantity (`1.0`).
fn is_bbo_only_venue(exchange_id: &str) -> bool {
    crate::venues::is_bbo_only_book(exchange_id)
}

/// Leg-aware VWAP: for BBO-only venues (`arch`), use top-of-book price directly
/// instead of rejecting orders with `qty > 1.0`.
fn vwap_for_leg(levels: &[(f64, f64)], qty: f64, bbo_only: bool) -> Option<f64> {
    if bbo_only {
        if !qty.is_finite() || qty <= 0.0 {
            return None;
        }
        levels
            .first()
            .map(|&(px, _)| px)
            .filter(|px| px.is_finite() && *px > 0.0)
    } else {
        strict_vwap_for_qty(levels, qty)
    }
}

#[derive(Clone, Copy)]
struct LegBookInput<'a> {
    asks: &'a [(f64, f64)],
    bids: &'a [(f64, f64)],
    is_maker: bool,
    bbo_only: bool,
}

/// Role-aware round-trip depth cost that treats BBO-only legs via their
/// top-of-book spread while keeping strict L2 VWAP checking on real-depth legs.
fn role_aware_depth_cost_bps_with_bbo(
    long: LegBookInput<'_>,
    short: LegBookInput<'_>,
    qty: f64,
) -> Option<(f64, f64)> {
    let (long_asks, long_bids, long_is_maker, long_bbo_only) =
        (long.asks, long.bids, long.is_maker, long.bbo_only);
    let (short_asks, short_bids, short_is_maker, short_bbo_only) =
        (short.asks, short.bids, short.is_maker, short.bbo_only);
    if !long_bbo_only && !short_bbo_only {
        return role_aware_depth_cost_bps(
            long_asks,
            long_bids,
            short_asks,
            short_bids,
            qty,
            long_is_maker,
            short_is_maker,
        );
    }
    let long_buy = vwap_for_leg(long_asks, qty, long_bbo_only)?;
    let long_sell = vwap_for_leg(long_bids, qty, long_bbo_only)?;
    let short_buy = vwap_for_leg(short_asks, qty, short_bbo_only)?;
    let short_sell = vwap_for_leg(short_bids, qty, short_bbo_only)?;
    let mid4 = 0.25 * (long_buy + long_sell + short_buy + short_sell);
    if !mid4.is_finite() || mid4 <= 0.0 {
        return None;
    }
    let top_spread_bps = |asks: &[(f64, f64)], bids: &[(f64, f64)]| -> f64 {
        match (asks.first(), bids.first()) {
            (Some(&(a, _)), Some(&(b, _))) if a > b && b > 0.0 => {
                ((a - b) / (0.5 * (a + b))) * 10_000.0
            }
            _ => 0.0,
        }
    };
    let long_top = top_spread_bps(long_asks, long_bids);
    let short_top = top_spread_bps(short_asks, short_bids);
    let long_bbo_buf = if long_bbo_only { 2.0_f64.max(0.5 * long_top) } else { 0.0 };
    let short_bbo_buf = if short_bbo_only { 2.0_f64.max(0.5 * short_top) } else { 0.0 };
    let long_taker_bps = ((long_buy - long_sell).max(0.0) / mid4) * 10_000.0 + long_bbo_buf;
    let short_taker_bps = ((short_buy - short_sell).max(0.0) / mid4) * 10_000.0 + short_bbo_buf;
    let stress_4x = long_taker_bps + short_taker_bps;
    if !stress_4x.is_finite() {
        return None;
    }

    let maker_leg_cost = |taker_bps: f64, top_sp: f64| -> f64 {
        let p_fb = crate::core::book::MAKER_FALLBACK_PROB;
        let adv_reserve = (0.25 * top_sp).clamp(0.30, 1.50);
        (p_fb * taker_bps + (1.0 - p_fb) * adv_reserve).min(taker_bps)
    };

    let effective = match (long_is_maker, short_is_maker) {
        (false, false) => stress_4x,
        (true, false) => maker_leg_cost(long_taker_bps, long_top) + short_taker_bps,
        (false, true) => long_taker_bps + maker_leg_cost(short_taker_bps, short_top),
        (true, true) => {
            let c1 = maker_leg_cost(long_taker_bps, long_top) + short_taker_bps;
            let c2 = long_taker_bps + maker_leg_cost(short_taker_bps, short_top);
            0.7 * c1.max(c2) + 0.3 * c1.min(c2)
        }
    };
    effective.is_finite().then_some((effective, stress_4x))
}

fn align_qty_for_pair(raw_qty: f64, step_a: Option<f64>, step_b: Option<f64>) -> f64 {
    if !raw_qty.is_finite() || raw_qty <= 0.0 {
        return 0.0;
    }
    match (step_a, step_b) {
        (Some(sa), Some(sb)) => align_qty_pair(raw_qty, sa, sb),
        (Some(s), None) | (None, Some(s)) => align_qty_pair(raw_qty, s, s),
        (None, None) => raw_qty,
    }
}

fn median_of_positives(values: &[f64]) -> f64 {
    let mut pos: Vec<f64> = values
        .iter()
        .copied()
        .filter(|v| v.is_finite() && *v > 0.0)
        .collect();
    if pos.is_empty() {
        return 0.0;
    }
    pos.sort_by(|a, b| a.total_cmp(b));
    let mid = pos.len() / 2;
    if pos.len() % 2 == 1 {
        pos[mid]
    } else {
        0.5 * (pos[mid - 1] + pos[mid])
    }
}

#[derive(Clone, Debug)]
struct QtyCandidateEval {
    qty: f64,
    notional_usd: f64,
    eff_depth_bps: f64,
    c_eff_bps: f64,
    c_stress_bps: f64,
    corr: CorridorPlan,
    corr_solvent: bool,
    ev: SurvivalEvEval,
    feasible: bool,
    v_rate: f64,
    f_rate: f64,
}

/// Inputs for [`analyze_rotation_signals`] and [`analyze_rotation_signals_with_pin`].
pub struct RotationSignalCtx<'a> {
    pub catalog: &'a MarketCatalog,
    pub bus: &'a EventBus,
    pub streams: Option<&'a RealtimeEngine>,
    pub exchange_a: &'a str,
    pub exchange_b: &'a str,
    pub params: &'a RotationParams,
    pub fees_a: Option<(f64, f64)>,
    pub fees_b: Option<(f64, f64)>,
    pub now_ms: i64,
    pub pin_symbol: Option<&'a str>,
}

/// Scan all common symbols between `exchange_a` and `exchange_b` and rank them
/// by composite optimal order.
pub fn analyze_rotation_signals(ctx: &RotationSignalCtx<'_>) -> RotationSignalReport {
    analyze_rotation_signals_with_pin(&RotationSignalCtx {
        streams: None,
        pin_symbol: None,
        ..*ctx
    })
}

#[derive(Default)]
struct BookScratch {
    asks_a: Vec<(f64, f64)>,
    bids_a: Vec<(f64, f64)>,
    asks_b: Vec<(f64, f64)>,
    bids_b: Vec<(f64, f64)>,
}

#[derive(Clone, Copy)]
struct EvalVenueMeta {
    fee_a: (f64, f64),
    fee_b: (f64, f64),
    a_post_only: bool,
    b_post_only: bool,
}

/// Evaluate a single `(base, inst_a, inst_b)` symbol pair without scanning the full catalog.
pub fn evaluate_single_rotation_symbol(
    ctx: &RotationSignalCtx<'_>,
    base: &str,
    inst_a: &MarketInfo,
    inst_b: &MarketInfo,
) -> Option<RotationSignalRow> {
    let meta = EvalVenueMeta {
        fee_a: ctx
            .fees_a
            .unwrap_or_else(|| default_fees_for_exchange(ctx.exchange_a)),
        fee_b: ctx
            .fees_b
            .unwrap_or_else(|| default_fees_for_exchange(ctx.exchange_b)),
        a_post_only: crate::venues::by_id(ctx.exchange_a)
            .map(|v| {
                let c = v.capabilities();
                c.post_only_orders && c.fast_cancel
            })
            .unwrap_or(false),
        b_post_only: crate::venues::by_id(ctx.exchange_b)
            .map(|v| {
                let c = v.capabilities();
                c.post_only_orders && c.fast_cancel
            })
            .unwrap_or(false),
    };
    let mut scratch = BookScratch::default();
    evaluate_rotation_symbol_inner(ctx, base.to_string(), inst_a, inst_b, meta, &mut scratch)
}

fn evaluate_rotation_symbol_inner(
    ctx: &RotationSignalCtx<'_>,
    base: String,
    inst_a: &MarketInfo,
    inst_b: &MarketInfo,
    meta: EvalVenueMeta,
    scratch: &mut BookScratch,
) -> Option<RotationSignalRow> {
    let ((taker_a, maker_a), (taker_b, maker_b)) = (meta.fee_a, meta.fee_b);
    let (a_post_only, b_post_only) = (meta.a_post_only, meta.b_post_only);
    let RotationSignalCtx {
        bus,
        streams,
        exchange_a,
        exchange_b,
        params,
        now_ms,
        ..
    } = *ctx;
    // 60.0m (1h unit) is passed solely to extract direction, 1h rates, fee bps, and maker role;
    // net APR, breakeven, and hold cadence are computed exclusively by `evaluate_survival_ev`.
    const UNIT_HOUR_MINUTES: f64 = 60.0;

    let leg_a_in = leg_funding_input(inst_a, taker_a, maker_a);
    let leg_b_in = leg_funding_input(inst_b, taker_b, maker_b);

    let fev = evaluate_funding_with_caps(
        &leg_a_in,
        &leg_b_in,
        MakerFeeRole::AutoLowFee,
        UNIT_HOUR_MINUTES,
        a_post_only,
        b_post_only,
    )?;

    let mark_a = inst_a.mark_px.or(inst_a.mid_px).unwrap_or(0.0);
    let mark_b = inst_b.mark_px.or(inst_b.mid_px).unwrap_or(0.0);
    let mark_px = if mark_a > 0.0 && mark_b > 0.0 {
        (mark_a + mark_b) * 0.5
    } else {
        mark_a.max(mark_b)
    };
    if !mark_px.is_finite() || mark_px <= 0.0 {
        return None;
    }

    let long_a = fev.direction == DirectionChoice::LongAShortB;
    let spec_a = LegMarginSpec {
        max_leverage: inst_a.max_leverage.unwrap_or(10.0),
        maintenance_margin_fraction: inst_a.maintenance_margin_fraction,
        is_long: long_a,
    };
    let spec_b = LegMarginSpec {
        max_leverage: inst_b.max_leverage.unwrap_or(10.0),
        maintenance_margin_fraction: inst_b.maintenance_margin_fraction,
        is_long: !long_a,
    };

    let prelim_corr = compute_corridor_plan_with_config(
        mark_px,
        spec_a,
        spec_b,
        CorridorConfig::auto_for(params.min_corridor_pct, OPEN_FEE_SLIPPAGE_BUFFER),
    )?;

    let raw_max_notional_usd = params.margin_per_leg_usd * prelim_corr.safe_leverage;
    let raw_max_qty = raw_max_notional_usd / mark_px;
    let step_a = inst_a.step_size.filter(|s| s.is_finite() && *s > 0.0);
    let step_b = inst_b.step_size.filter(|s| s.is_finite() && *s > 0.0);
    let q_max = align_qty_for_pair(raw_max_qty, step_a, step_b);

    let min_notional = match (inst_a.min_notional, inst_b.min_notional) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };

    let book_a = bus
        .get_book(exchange_a, &inst_a.symbol)
        .filter(|b| book_is_fresh(b, streams, exchange_a, &inst_a.symbol, now_ms));
    let book_b = bus
        .get_book(exchange_b, &inst_b.symbol)
        .filter(|b| book_is_fresh(b, streams, exchange_b, &inst_b.symbol, now_ms));
    let has_fresh_book = book_a.is_some() && book_b.is_some();

    let (long_is_maker, short_is_maker) = match fev.resolved_maker_role {
        MakerFeeRole::None => (false, false),
        MakerFeeRole::LegA => (long_a, !long_a),
        MakerFeeRole::LegB => (!long_a, long_a),
        MakerFeeRole::AutoLowFee => (false, false),
    };

    let gross_apr = dec_to_f64(fev.gross_apr_pct);
    let gross_spread_1h_bps = dec_to_f64(fev.gross_spread_1h) * 10_000.0;
    let next_spread_1h_bps = fev.next_spread_1h.map(|d| dec_to_f64(d) * 10_000.0);
    let s_1h_conservative = match next_spread_1h_bps {
        Some(ns) => gross_spread_1h_bps.min(ns),
        None => gross_spread_1h_bps,
    };
    let rt_fee_bps = dec_to_f64(fev.round_trip_fee_bps);

    // Logarithmic online funding decay hazard rate (h^-1) using the faster per-leg
    // settlement interval, with conservative online floor when next preview is absent.
    let interval_h = [inst_a.funding_interval_hours, inst_b.funding_interval_hours]
        .into_iter()
        .flatten()
        .filter(|h| h.is_finite() && *h > 0.0)
        .reduce(f64::min)
        .unwrap_or(1.0);
    let lambda_f =
        estimate_funding_decay_lambda(gross_spread_1h_bps, next_spread_1h_bps, interval_h);

    // Fixed leg-order mark basis `(mark_b - mark_a)/mid` for BasisMidlineRing & SQLite,
    // kept strictly separate from directional executable BBO basis to prevent double-inversion.
    let raw_mark_basis = if mark_a > 0.0 && mark_b > 0.0 {
        basis_bps(mark_a, mark_b)
    } else {
        None
    };
    let dir_mark_basis = raw_mark_basis.map(|b| if long_a { b } else { -b });

    let (a_is_bbo_only, b_is_bbo_only) = (
        is_bbo_only_venue(exchange_a),
        is_bbo_only_venue(exchange_b),
    );
    let (long_is_bbo_only, short_is_bbo_only) = if long_a {
        (a_is_bbo_only, b_is_bbo_only)
    } else {
        (b_is_bbo_only, a_is_bbo_only)
    };

    let mut exec_basis = None;
    let mut selected: Option<QtyCandidateEval> = None;
    let mut insufficient_depth = false;

    if let (Some(ba), Some(bb)) = (book_a.as_deref(), book_b.as_deref()) {
        scratch.asks_a.clear();
        scratch.asks_a.extend(ba.asks.iter().map(|l| (l.0, l.1)));
        scratch.bids_a.clear();
        scratch.bids_a.extend(ba.bids.iter().map(|l| (l.0, l.1)));
        scratch.asks_b.clear();
        scratch.asks_b.extend(bb.asks.iter().map(|l| (l.0, l.1)));
        scratch.bids_b.clear();
        scratch.bids_b.extend(bb.bids.iter().map(|l| (l.0, l.1)));
        let (l_asks, l_bids, s_asks, s_bids) = if long_a {
            (
                scratch.asks_a.as_slice(),
                scratch.bids_a.as_slice(),
                scratch.asks_b.as_slice(),
                scratch.bids_b.as_slice(),
            )
        } else {
            (
                scratch.asks_b.as_slice(),
                scratch.bids_b.as_slice(),
                scratch.asks_a.as_slice(),
                scratch.bids_a.as_slice(),
            )
        };
        exec_basis = executable_bbo_basis_bps(l_asks, s_bids);

        if q_max.is_finite() && q_max > 0.0 {
            let mut candidates: Vec<QtyCandidateEval> = Vec::with_capacity(L2_QTY_MULTIPLIERS.len());
            let mut seen_qty = Vec::with_capacity(L2_QTY_MULTIPLIERS.len());

            for &mult in &L2_QTY_MULTIPLIERS {
                let q_cand = align_qty_for_pair(q_max * mult, step_a, step_b);
                if !q_cand.is_finite() || q_cand <= 0.0 {
                    continue;
                }
                if seen_qty.iter().any(|&prev: &f64| (prev - q_cand).abs() <= 1e-12) {
                    continue;
                }
                seen_qty.push(q_cand);

                let notional = q_cand * mark_px;
                // Skip any tier (including mult == 1.0) below min_notional so we
                // never select an un-placeable order size.
                if let Some(min_n) = min_notional {
                    if notional < min_n {
                        continue;
                    }
                }

                let long_leg = LegBookInput {
                    asks: l_asks,
                    bids: l_bids,
                    is_maker: long_is_maker,
                    bbo_only: long_is_bbo_only,
                };
                let short_leg = LegBookInput {
                    asks: s_asks,
                    bids: s_bids,
                    is_maker: short_is_maker,
                    bbo_only: short_is_bbo_only,
                };
                let Some((eff_depth, stress_4x)) =
                    role_aware_depth_cost_bps_with_bbo(long_leg, short_leg, q_cand)
                else {
                    continue;
                };

                let dyn_buffer = dynamic_corridor_buffer_fraction(Some(stress_4x), rt_fee_bps);
                let corr = if dyn_buffer > OPEN_FEE_SLIPPAGE_BUFFER {
                    compute_corridor_plan_with_config(
                        mark_px,
                        spec_a,
                        spec_b,
                        CorridorConfig::auto_for(params.min_corridor_pct, dyn_buffer),
                    )
                    .unwrap_or(prelim_corr)
                } else {
                    prelim_corr
                };
                // Clamp candidate qty if dynamic corridor reduced safe_leverage on full-size.
                let max_allowed_notional = params.margin_per_leg_usd * corr.safe_leverage;
                let adj_qty = if notional > max_allowed_notional + 1e-6 {
                    align_qty_for_pair(max_allowed_notional / mark_px, step_a, step_b)
                } else {
                    q_cand
                };
                if !adj_qty.is_finite() || adj_qty <= 0.0 {
                    continue;
                }
                let (eff_depth, stress_4x) = if adj_qty + 1e-12 < q_cand {
                    role_aware_depth_cost_bps_with_bbo(long_leg, short_leg, adj_qty)
                        .unwrap_or((eff_depth, stress_4x))
                } else {
                    (eff_depth, stress_4x)
                };
                let adj_notional = adj_qty * mark_px;
                let c_eff = rt_fee_bps + eff_depth;
                let c_stress = rt_fee_bps + stress_4x;
                let corridor_bps = corr.corridor_pct * 100.0;
                let corr_solvent = corr.meets_min_corridor && corridor_bps >= 2.0 * c_stress;

                // Only penalize adverse (negative) executable basis + excess tail depth
                // beyond `eff_depth` (avoiding double-counting `eff_depth` already in `c_eff`).
                let adverse_basis = exec_basis
                    .or(dir_mark_basis)
                    .map(|b| (-b).max(0.0))
                    .unwrap_or(0.0);
                let tail_depth = (stress_4x - eff_depth).max(0.0);
                let (sigma_basis, sigma_mark_1h_pct) =
                    crate::strategy::funding::estimate_ev_risk_inputs(
                        adverse_basis,
                        tail_depth,
                        stress_4x,
                    );

                let ev = evaluate_survival_ev(&SurvivalEvInput {
                    s_1h_bps: s_1h_conservative,
                    c_eff_bps: c_eff,
                    lambda_f,
                    sigma_basis_bps: sigma_basis,
                    kappa_b: 1.0,
                    close_corridor_pct: corr.close_trigger_fraction * 100.0,
                    sigma_mark_1h_pct,
                });

                let meets_min_notional = min_notional.map(|m| adj_notional >= m).unwrap_or(true);
                let feasible = ev.feasible
                    && ev.expected_net_bps >= 0.0
                    && corr_solvent
                    && meets_min_notional
                    && ev.net_apr_pct >= params.min_apr_pct;

                let h_opt = ev.optimal_hold_hours.max(MIN_SURVIVAL_HOLD_HOURS);
                let h_eval = ev.h_diff_hours.clamp(
                    MIN_SURVIVAL_HOLD_HOURS,
                    crate::strategy::funding::ROTATION_EVAL_HORIZON_CAP_HOURS,
                );
                let p_be_fill = crate::strategy::funding::breakeven_fill_prob(
                    ev.breakeven_hours,
                    h_opt,
                    ev.h_diff_hours,
                );
                let v_rate = (2.0 * adj_notional * p_be_fill) / h_opt;
                let f_rate = (ev.expected_net_bps.max(0.0) / 10_000.0) * adj_notional / h_eval;

                candidates.push(QtyCandidateEval {
                    qty: adj_qty,
                    notional_usd: adj_notional,
                    eff_depth_bps: eff_depth,
                    c_eff_bps: c_eff,
                    c_stress_bps: c_stress,
                    corr,
                    corr_solvent,
                    ev,
                    feasible,
                    v_rate,
                    f_rate,
                });
            }

            if candidates.is_empty() {
                insufficient_depth = true;
            } else {
                let feasible_cands: Vec<&QtyCandidateEval> =
                    candidates.iter().filter(|c| c.feasible).collect();
                if !feasible_cands.is_empty() {
                    let max_v = feasible_cands
                        .iter()
                        .map(|c| c.v_rate)
                        .fold(0.0_f64, f64::max);
                    let max_f = feasible_cands
                        .iter()
                        .map(|c| c.f_rate)
                        .fold(0.0_f64, f64::max);
                    let best = feasible_cands
                        .into_iter()
                        .max_by(|a, b| {
                            let score = |c: &QtyCandidateEval| {
                                let vn = if max_v > 0.0 { c.v_rate / max_v } else { 0.0 };
                                let fn_ = if max_f > 0.0 { c.f_rate / max_f } else { 0.0 };
                                OMEGA_WEIGHT_VOLUME * vn + OMEGA_WEIGHT_FUNDING * fn_
                            };
                            score(a)
                                .total_cmp(&score(b))
                                .then_with(|| a.qty.total_cmp(&b.qty))
                        })
                        .cloned();
                    selected = best;
                } else {
                    // No feasible breakpoint: prefer the largest corridor-solvent sizing so
                    // liquid symbols (e.g. $13M+ daily volume) report their true full target
                    // notional instead of shrinking to a misleading 15% ratio just because EV < 0.
                    // Only fall back to least-lossy bps when no candidate is corridor-solvent.
                    let best_solvent = candidates
                        .iter()
                        .filter(|c| c.corr_solvent)
                        .max_by(|a, b| {
                            a.qty
                                .total_cmp(&b.qty)
                                .then_with(|| a.ev.expected_net_bps.total_cmp(&b.ev.expected_net_bps))
                        })
                        .cloned();
                    selected = best_solvent.or_else(|| {
                        candidates.into_iter().max_by(|a, b| {
                            a.ev.expected_net_bps
                                .total_cmp(&b.ev.expected_net_bps)
                                .then_with(|| a.qty.total_cmp(&b.qty))
                        })
                    });
                }
            }
        }
    } else if q_max.is_finite() && q_max > 0.0 {
        // Single-sided fresh book check for diagnostic clarity.
        if let Some(ba) = book_a.as_deref() {
            scratch.asks_a.clear();
            scratch.asks_a.extend(ba.asks.iter().map(|l| (l.0, l.1)));
            scratch.bids_a.clear();
            scratch.bids_a.extend(ba.bids.iter().map(|l| (l.0, l.1)));
            insufficient_depth = vwap_for_leg(&scratch.asks_a, q_max, a_is_bbo_only).is_none()
                || vwap_for_leg(&scratch.bids_a, q_max, a_is_bbo_only).is_none();
        } else if let Some(bb) = book_b.as_deref() {
            scratch.asks_b.clear();
            scratch.asks_b.extend(bb.asks.iter().map(|l| (l.0, l.1)));
            scratch.bids_b.clear();
            scratch.bids_b.extend(bb.bids.iter().map(|l| (l.0, l.1)));
            insufficient_depth = vwap_for_leg(&scratch.asks_b, q_max, b_is_bbo_only).is_none()
                || vwap_for_leg(&scratch.bids_b, q_max, b_is_bbo_only).is_none();
        }
    }

    let cur_basis = exec_basis.or(dir_mark_basis);

    let (
        corr,
        target_qty,
        target_notional_usd,
        depth_cost,
        c_eff_bps,
        c_stress_bps,
        corr_solvent,
        ev,
    ) = if let Some(sel) = selected {
        (
            sel.corr,
            sel.qty,
            sel.notional_usd,
            Some(sel.eff_depth_bps),
            sel.c_eff_bps,
            sel.c_stress_bps,
            sel.corr_solvent,
            sel.ev,
        )
    } else {
        let sig_m = 0.60_f64;
        let d_close = prelim_corr.close_trigger_fraction * 100.0;
        let ratio = if d_close.is_finite() && d_close > 0.0 {
            d_close / sig_m
        } else {
            0.5 / sig_m
        };
        let h_diff_hours = (1.5 * ratio * ratio).clamp(
            MIN_SURVIVAL_HOLD_HOURS,
            crate::strategy::funding::MAX_SURVIVAL_HOLD_HOURS,
        );
        let fallback_ev = SurvivalEvEval {
            h_diff_hours,
            breakeven_hours: None,
            optimal_hold_hours: h_diff_hours.clamp(MIN_SURVIVAL_HOLD_HOURS, 1.0),
            expected_net_bps: 0.0,
            net_apr_pct: 0.0,
            feasible: false,
        };
        let corr_bps = prelim_corr.corridor_pct * 100.0;
        (
            prelim_corr,
            q_max,
            q_max * mark_px,
            None,
            rt_fee_bps,
            rt_fee_bps,
            prelim_corr.meets_min_corridor && corr_bps >= 2.0 * rt_fee_bps,
            fallback_ev,
        )
    };

    let optimal_qty_ratio = if q_max > 0.0 && target_qty.is_finite() {
        (target_qty / q_max).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let solvency_depth_cap_bps = (0.5 * corr.corridor_pct * 100.0 - rt_fee_bps).max(0.0);

    // Split settlement clocks: separate legs where we RECEIVE funding vs PAY funding.
    let rate_a_1h_bps = dec_to_f64(fev.rate_a_1h) * 10_000.0;
    let rate_b_1h_bps = dec_to_f64(fev.rate_b_1h) * 10_000.0;
    let a_receives = if long_a {
        rate_a_1h_bps < 0.0
    } else {
        rate_a_1h_bps > 0.0
    };
    let a_pays = if long_a {
        rate_a_1h_bps > 0.0
    } else {
        rate_a_1h_bps < 0.0
    };
    let b_receives = if long_a {
        rate_b_1h_bps > 0.0
    } else {
        rate_b_1h_bps < 0.0
    };
    let b_pays = if long_a {
        rate_b_1h_bps < 0.0
    } else {
        rate_b_1h_bps > 0.0
    };
    let nft_a = inst_a.next_funding_time.filter(|&t| t > now_ms);
    let nft_b = inst_b.next_funding_time.filter(|&t| t > now_ms);
    let recv_next_funding_ms = [
        if a_receives { nft_a } else { None },
        if b_receives { nft_b } else { None },
    ]
    .into_iter()
    .flatten()
    .min();
    let pay_next_funding_ms = [
        if a_pays { nft_a } else { None },
        if b_pays { nft_b } else { None },
    ]
    .into_iter()
    .flatten()
    .min();
    let next_funding_time_ms =
        recv_next_funding_ms.or_else(|| [nft_a, nft_b].into_iter().flatten().min());

    let mut block_reasons = Vec::new();
    if !has_fresh_book {
        block_reasons.push("实时盘口缺失或过期".to_string());
    }
    if gross_apr <= 0.0 {
        block_reasons.push("毛年化 ≤ 0%，无正向费率差".to_string());
    }
    if !target_qty.is_finite() || target_qty <= 0.0 {
        block_reasons.push("跨所步长 LCM 对齐后目标数量为 0，单腿保证金不足一手".to_string());
    } else if let Some(min_n) = min_notional {
        if target_notional_usd < min_n {
            block_reasons.push(format!(
                "名义价值 {:.0} USD < 最小下单 {:.0} USD",
                target_notional_usd, min_n
            ));
        }
    }
    if insufficient_depth {
        block_reasons.push(format!("实时盘口深度不足以覆盖目标数量 {:.6}", target_qty));
    }
    if !corr.meets_min_corridor {
        block_reasons.push(format!(
            "安全走廊 {:.2}% < 下限 {:.2}%",
            corr.corridor_pct, params.min_corridor_pct
        ));
    } else if has_fresh_book && !corr_solvent {
        block_reasons.push(format!(
            "极端滑点 {:.1} bps 超走廊偿付上限 {:.1} bps",
            c_stress_bps,
            0.5 * corr.corridor_pct * 100.0
        ));
    }
    if has_fresh_book && depth_cost.is_some() && (!ev.feasible || ev.expected_net_bps < 0.0) {
        if let Some(t_be) = ev.breakeven_hours.filter(|&t| t > ev.h_diff_hours) {
            block_reasons.push(format!(
                "回本 {:.1}h > 生存期 {:.1}h (EV {:.1} bps)",
                t_be, ev.h_diff_hours, ev.expected_net_bps
            ));
        } else {
            block_reasons.push(format!(
                "扣基差波动风险后预期净值 {:.1} bps < 0",
                ev.expected_net_bps
            ));
        }
    }
    if depth_cost.is_some() && ev.net_apr_pct < params.min_apr_pct {
        block_reasons.push(format!(
            "净年化 {:.1}% < 门槛 {:.1}%",
            ev.net_apr_pct, params.min_apr_pct
        ));
    }
    if let Some(b) = cur_basis {
        if b.abs() > MAX_OPEN_BASIS_BPS {
            block_reasons.push(format!("当前基差 {:.1} bps 超过 300 bps 上限", b));
        }
    }

    let tradable = block_reasons.is_empty();
    let expected_net_usd = if depth_cost.is_some() && ev.expected_net_bps.is_finite() {
        (ev.expected_net_bps / 10_000.0) * target_notional_usd.max(0.0)
    } else {
        0.0
    };
    let c_pos = c_eff_bps.max(0.0);
    // Net gain threshold in bps (compared directly against `net_gain_bps` which
    // already deducts entry/exit fees and executable L2 crossing cost).
    let elastic_tp_bps = 0.80 + 0.14 * c_pos;
    let auto_hold_max = if ev.optimal_hold_hours.is_finite() && ev.optimal_hold_hours > 0.0 {
        (ev.optimal_hold_hours * 60.0).clamp(12.0, 1440.0)
    } else {
        120.0
    };
    let auto_hold_min = (ev.breakeven_hours.unwrap_or(ev.optimal_hold_hours) * 60.0)
        .clamp(2.0, 720.0)
        .min(auto_hold_max);
    let auto_maker_timeout_sec = crate::strategy::funding::compute_maker_timeout_sec(
        fev.resolved_maker_role,
        (taker_a, maker_a),
        (taker_b, maker_b),
    );

    let maker_leg_label = match fev.resolved_maker_role {
        MakerFeeRole::LegA => "A 腿 Maker".to_string(),
        MakerFeeRole::LegB => "B 腿 Maker".to_string(),
        MakerFeeRole::None => "双腿吃单".to_string(),
        MakerFeeRole::AutoLowFee => "自动低费腿".to_string(),
    };

    let vol = match (inst_a.volume_24h_usd, inst_b.volume_24h_usd) {
        (Some(va), Some(vb)) => Some(va.min(vb)),
        _ => None,
    };

    Some(RotationSignalRow {
        symbol: base,
        leg_a_symbol: inst_a.symbol.clone(),
        leg_b_symbol: inst_b.symbol.clone(),
        direction: match fev.direction {
            DirectionChoice::LongAShortB => "longAShortB".into(),
            DirectionChoice::ShortALongB => "shortALongB".into(),
        },
        direction_label: fev.direction.label_cn().into(),
        tradable,
        block_reasons,
        rank_score: 0.0,
        rate_a_1h_bps,
        rate_b_1h_bps,
        gross_spread_1h_bps,
        gross_apr_pct: gross_apr,
        net_apr_pct: ev.net_apr_pct,
        next_apr_pct: fev.next_apr_pct.map(dec_to_f64),
        next_funding_time_ms,
        round_trip_fee_bps: rt_fee_bps,
        breakeven_hours: ev.breakeven_hours,
        floor_rate_warning: fev.floor_rate_warning,
        mark_px,
        safe_leverage: corr.safe_leverage,
        corridor_pct: corr.corridor_pct,
        close_corridor_pct: corr.close_trigger_fraction * 100.0,
        upper_liq_px: corr.upper_liq_px,
        lower_liq_px: corr.lower_liq_px,
        target_notional_usd,
        target_qty,
        basis_bps: cur_basis,
        raw_basis_bps: raw_mark_basis,
        depth_cost_bps: depth_cost,
        volume_24h_usd: vol,
        maker_leg_label,
        recv_next_funding_ms,
        pay_next_funding_ms,
        elastic_tp_bps,
        auto_hold_min,
        auto_hold_max,
        auto_maker_timeout_sec,
        volume_score: 0.0,
        funding_score: 0.0,
        auto_depth_cap_bps: solvency_depth_cap_bps,
        expected_net_usd,
        effective_cost_bps: c_eff_bps,
        stress_cost_bps: c_stress_bps,
        optimal_qty_ratio,
        optimal_hold_hours: ev.optimal_hold_hours,
        diffusion_horizon_hours: ev.h_diff_hours,
        expected_net_bps: ev.expected_net_bps,
        has_fresh_book,
        is_active_holding: false,
        active_holding_notional_usd: None,
        active_holding_qty: None,
        active_effective_leverage: None,
    })
}

/// Fast single-symbol evaluation for `Holding` / `Closing` paths: looks up only the
/// active `base_symbol` from the catalog (O(N) zero-map scan) instead of scanning all
/// 200+ symbols.
pub fn evaluate_single_rotation_symbol_from_catalog(
    ctx: &RotationSignalCtx<'_>,
    base_symbol: &str,
) -> Option<RotationSignalRow> {
    let inst_a = ctx
        .catalog
        .best_instrument_for_base(ctx.exchange_a, base_symbol)?;
    let inst_b = ctx
        .catalog
        .best_instrument_for_base(ctx.exchange_b, base_symbol)?;
    evaluate_single_rotation_symbol(ctx, &base_symbol.to_uppercase(), &inst_a, &inst_b)
}

/// Scan all common symbols with optional two-tier stream freshness (`streams`) and
/// optional `pin_symbol` so `rows.truncate(pool_limit)` never drops a currently held symbol.
pub fn analyze_rotation_signals_with_pin(ctx: &RotationSignalCtx<'_>) -> RotationSignalReport {
    let RotationSignalCtx {
        catalog,
        exchange_a,
        exchange_b,
        params,
        fees_a,
        fees_b,
        now_ms,
        pin_symbol,
        ..
    } = *ctx;
    let map_a = catalog.dedup_exchange_by_highest_volume(exchange_a);
    let map_b = catalog.dedup_exchange_by_highest_volume(exchange_b);

    let fee_a = fees_a.unwrap_or_else(|| default_fees_for_exchange(exchange_a));
    let fee_b = fees_b.unwrap_or_else(|| default_fees_for_exchange(exchange_b));
    let a_post_only = crate::venues::by_id(exchange_a)
        .map(|v| {
            let c = v.capabilities();
            c.post_only_orders && c.fast_cancel
        })
        .unwrap_or(false);
    let b_post_only = crate::venues::by_id(exchange_b)
        .map(|v| {
            let c = v.capabilities();
            c.post_only_orders && c.fast_cancel
        })
        .unwrap_or(false);

    let mut rows = Vec::new();
    let mut settle_carries: Vec<(f64, f64)> = Vec::new();
    let pool_limit = params.effective_auto_pool_size();
    let mut scratch = BookScratch::default();

    let earliest_carry = |a: Option<(i64, f64)>, b: Option<(i64, f64)>| -> f64 {
        match (a, b) {
            (Some((ta, ca)), Some((tb, cb))) => {
                if ta < tb {
                    ca
                } else if tb < ta {
                    cb
                } else {
                    ca + cb
                }
            }
            (Some((_, c)), None) | (None, Some((_, c))) => c,
            (None, None) => 0.0,
        }
    };

    for (base, inst_a) in map_a {
        let Some(inst_b) = map_b.get(&base) else {
            continue;
        };
        let meta = EvalVenueMeta { fee_a, fee_b, a_post_only, b_post_only };
        if let Some(row) = evaluate_rotation_symbol_inner(
            ctx,
            base,
            &inst_a,
            inst_b,
            meta,
            &mut scratch,
        ) {
            let int_a = inst_a
                .funding_interval_hours
                .filter(|h| h.is_finite() && *h > 0.0)
                .unwrap_or(1.0);
            let int_b = inst_b
                .funding_interval_hours
                .filter(|h| h.is_finite() && *h > 0.0)
                .unwrap_or(1.0);
            let carry_a = row.rate_a_1h_bps.abs() * int_a;
            let carry_b = row.rate_b_1h_bps.abs() * int_b;
            let long_a = row.direction == "longAShortB";
            let a_recv = if long_a { row.rate_a_1h_bps < 0.0 } else { row.rate_a_1h_bps > 0.0 };
            let b_recv = if long_a { row.rate_b_1h_bps > 0.0 } else { row.rate_b_1h_bps < 0.0 };
            let a_pays = if long_a { row.rate_a_1h_bps > 0.0 } else { row.rate_a_1h_bps < 0.0 };
            let b_pays = if long_a { row.rate_b_1h_bps < 0.0 } else { row.rate_b_1h_bps > 0.0 };
            let nft_a = inst_a.next_funding_time.filter(|&t| t > now_ms);
            let nft_b = inst_b.next_funding_time.filter(|&t| t > now_ms);
            let recv_carry = earliest_carry(
                if a_recv { nft_a.map(|t| (t, carry_a)) } else { None },
                if b_recv { nft_b.map(|t| (t, carry_b)) } else { None },
            );
            let pay_carry = earliest_carry(
                if a_pays { nft_a.map(|t| (t, carry_a)) } else { None },
                if b_pays { nft_b.map(|t| (t, carry_b)) } else { None },
            );
            settle_carries.push((recv_carry, pay_carry));
            rows.push(row);
        }
    }

    // Stage-2 diagnostic rates normalized per `$1` of two-leg margin per hour
    // (`f_rate` uses `h_eval` matching `expected_net_bps` from `evaluate_survival_ev`).
    let margin_usd = (2.0 * params.margin_per_leg_usd).max(1.0);
    let mut tradable_v = Vec::new();
    let mut tradable_f = Vec::new();
    let mut fresh_v = Vec::new();
    let mut fresh_f = Vec::new();

    for r in &rows {
        let hold_h = r.optimal_hold_hours.max(MIN_SURVIVAL_HOLD_HOURS);
        let h_eval = r.diffusion_horizon_hours.clamp(
            MIN_SURVIVAL_HOLD_HOURS,
            crate::strategy::funding::ROTATION_EVAL_HORIZON_CAP_HOURS,
        );
        let p_be_fill = crate::strategy::funding::breakeven_fill_prob(
            r.breakeven_hours,
            hold_h,
            r.diffusion_horizon_hours,
        );
        let v_rate = (r.target_notional_usd.max(0.0) * 4.0 * p_be_fill) / (hold_h * margin_usd);
        let f_rate = (r.expected_net_bps.max(0.0) / 10_000.0) * r.target_notional_usd.max(0.0)
            / (h_eval * margin_usd);
        if r.tradable {
            tradable_v.push(v_rate);
            tradable_f.push(f_rate);
        }
        if r.has_fresh_book {
            fresh_v.push(v_rate);
            fresh_f.push(f_rate);
        }
    }

    let med_v = if !tradable_v.is_empty() {
        median_of_positives(&tradable_v)
    } else {
        median_of_positives(&fresh_v)
    };
    let med_f = if !tradable_f.is_empty() {
        median_of_positives(&tradable_f)
    } else {
        median_of_positives(&fresh_f)
    };

    let now_rank_ms = now_ms;
    for (r, &(recv_carry_bps, pay_carry_bps)) in rows.iter_mut().zip(settle_carries.iter()) {
        let hold_h = r.optimal_hold_hours.max(MIN_SURVIVAL_HOLD_HOURS);
        let h_eval = r.diffusion_horizon_hours.clamp(
            MIN_SURVIVAL_HOLD_HOURS,
            crate::strategy::funding::ROTATION_EVAL_HORIZON_CAP_HOURS,
        );
        let p_be_fill = crate::strategy::funding::breakeven_fill_prob(
            r.breakeven_hours,
            hold_h,
            r.diffusion_horizon_hours,
        );
        let v_rate = (r.target_notional_usd.max(0.0) * 4.0 * p_be_fill) / (hold_h * margin_usd);
        let f_rate = (r.expected_net_bps.max(0.0) / 10_000.0) * r.target_notional_usd.max(0.0)
            / (h_eval * margin_usd);
        let v_norm = median_saturate(v_rate, med_v);
        let f_norm = median_saturate(f_rate, med_f);
        r.volume_score = v_norm;
        r.funding_score = f_norm;

        let dt_recv_m = r
            .recv_next_funding_ms
            .filter(|&t| t > now_rank_ms)
            .map(|t| (t - now_rank_ms) as f64 / 60_000.0);
        let dt_pay_m = r
            .pay_next_funding_ms
            .filter(|&t| t > now_rank_ms)
            .map(|t| (t - now_rank_ms) as f64 / 60_000.0);
        let settle_adj_bps = crate::strategy::funding::settlement_timing_adjustment_bps(
            dt_recv_m,
            dt_pay_m,
            recv_carry_bps,
            pay_carry_bps,
        );
        let has_priced_ev = r.has_fresh_book && r.depth_cost_bps.is_some();
        let adj_ev_bps = if has_priced_ev {
            r.expected_net_bps + settle_adj_bps
        } else {
            r.expected_net_bps
        };
        if has_priced_ev && settle_adj_bps != 0.0 {
            r.expected_net_bps = adj_ev_bps;
            r.net_apr_pct = if h_eval > 0.0 && adj_ev_bps.is_finite() {
                (adj_ev_bps / h_eval) * 87.60
            } else {
                -10_000.0
            };
            if r.tradable && settle_adj_bps < 0.0 {
                if adj_ev_bps < 0.0 {
                    r.tradable = false;
                    r.block_reasons.push(format!(
                        "即将先付资费（扣减 {:.1} bps 后预期净值 {:.1} bps < 0）",
                        -settle_adj_bps, adj_ev_bps
                    ));
                } else if r.net_apr_pct < params.min_apr_pct {
                    r.tradable = false;
                    r.block_reasons.push(format!(
                        "即将先付资费（扣减 {:.1} bps 后净年化 {:.1}% < 门槛 {:.1}%）",
                        -settle_adj_bps, r.net_apr_pct, params.min_apr_pct
                    ));
                }
            }
        }
        if has_priced_ev {
            r.expected_net_usd = (adj_ev_bps / 10_000.0) * r.target_notional_usd.max(0.0);
        }
        let adj_net_apr = if r.tradable && h_eval > 0.0 {
            (adj_ev_bps / h_eval) * 87.60
        } else {
            r.net_apr_pct
        };
        // Native Rotation ranking: strictly monotonic in 12h Horizon-Amortized Net APR
        // (no abstract cross-strategy 50/50 score; slow-breakeven traps already vetoed).
        r.rank_score = if r.tradable && adj_ev_bps >= 0.0 {
            let safe_apr = if adj_net_apr.is_finite() {
                adj_net_apr.clamp(-10_000.0, 100_000.0)
            } else {
                -10_000.0
            };
            10_000.0 + safe_apr
        } else if r.has_fresh_book && r.depth_cost_bps.is_some() {
            if adj_ev_bps.is_finite() {
                adj_ev_bps.clamp(-5000.0, 5000.0)
            } else {
                -5000.0
            }
        } else {
            -10_000.0
        };
    }

    // Sort deterministically by composite optimal score descending, tie-breaking by symbol.
    rows.sort_by(|a, b| {
        b.rank_score
            .total_cmp(&a.rank_score)
            .then_with(|| a.symbol.cmp(&b.symbol))
    });
    if rows.len() > pool_limit {
        let pinned = pin_symbol.and_then(|pin| {
            rows.iter()
                .skip(pool_limit)
                .position(|r| r.symbol.eq_ignore_ascii_case(pin))
                .map(|offset| rows.remove(pool_limit + offset))
        });
        rows.truncate(pool_limit);
        if let Some(pinned_row) = pinned {
            rows.push(pinned_row);
        }
    }

    let tradable_count = rows.iter().filter(|r| r.tradable).count();
    let best_symbol = rows.iter().find(|r| r.tradable).map(|r| r.symbol.clone());

    RotationSignalReport {
        exchange_a: exchange_a.to_string(),
        exchange_b: exchange_b.to_string(),
        total_common: rows.len(),
        tradable_count,
        best_symbol,
        generated_at_ms: now_ms,
        rows,
        active_symbol: pin_symbol.map(|s| s.to_uppercase()),
        active_phase: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::types::PriceLevel;

    fn sample_market(
        exchange_id: &str,
        symbol: &str,
        base_symbol: &str,
        mark_px: f64,
        funding_rate_raw: f64,
    ) -> MarketInfo {
        MarketInfo {
            exchange_id: exchange_id.into(),
            symbol: symbol.into(),
            base_symbol: base_symbol.into(),
            market_id: None,
            settlement_currency: "USDC".into(),
            max_leverage: Some(20.0),
            tick_size: Some(0.1),
            step_size: Some(0.001),
            min_notional: Some(10.0),
            bid_px: None,
            ask_px: None,
            mid_px: Some(mark_px),
            mark_px: Some(mark_px),
            index_px: Some(mark_px),
            funding_rate_raw: Some(funding_rate_raw),
            funding_interval_hours: Some(1.0),
            funding_1h: Some(funding_rate_raw),
            funding_apr: Some(funding_rate_raw * 24.0 * 365.0 * 100.0),
            next_funding_time: None,
            volume_24h_usd: Some(5_000_000.0),
            open_interest_usd: Some(1_000_000.0),
            change_24h: None,
            quote_at: Some(1_700_000_000_000),
            updated_at: 1_700_000_000_000,
            maintenance_margin_fraction: None,
            next_funding_rate: None,
        }
    }

    fn publish_book(
        bus: &EventBus,
        exchange: &str,
        symbol: &str,
        mid: f64,
        half_spread_bps: f64,
        size: f64,
        ts: i64,
    ) {
        let half = mid * (half_spread_bps / 10_000.0);
        bus.publish(crate::bus::AppEvent::Book(OrderBook {
            adapter_id: exchange.into(),
            symbol: symbol.into(),
            bids: vec![PriceLevel(mid - half, size)],
            asks: vec![PriceLevel(mid + half, size)],
            ts,
        }));
    }

    #[test]
    fn analyze_rotation_signals_returns_common_symbols_from_populated_catalog() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        catalog.store(
            "hyperliquid",
            vec![
                sample_market("hyperliquid", "BTC", "BTC", 100_000.0, 0.0010),
                sample_market("hyperliquid", "ETH", "ETH", 3_000.0, -0.0001),
                sample_market("hyperliquid", "SOL", "SOL", 200.0, 0.0005),
            ],
        );
        catalog.store(
            "arcus",
            vec![
                sample_market("arcus", "BTC-USD", "BTC", 100_010.0, -0.0010),
                sample_market("arcus", "ETH-USD", "ETH", 3_001.0, 0.0004),
            ],
        );
        publish_book(&bus, "hyperliquid", "BTC", 100_000.0, 0.5, 10.0, now - 100);
        publish_book(&bus, "arcus", "BTC-USD", 100_010.0, 0.5, 10.0, now - 100);
        publish_book(&bus, "hyperliquid", "ETH", 3_000.0, 0.5, 100.0, now - 100);
        publish_book(&bus, "arcus", "ETH-USD", 3_001.0, 0.5, 100.0, now - 100);

        let params = RotationParams::default();
        let report = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "hyperliquid",
            exchange_b: "arcus",
            params: &params,
            fees_a: Some((0.00045, 0.00015)),
            fees_b: Some((0.00045, 0.00015)),
            now_ms: now,
            pin_symbol: None,
        });

        assert_eq!(report.total_common, 2);
        assert_eq!(report.rows.len(), 2);
        let mut syms: Vec<&str> = report.rows.iter().map(|r| r.symbol.as_str()).collect();
        syms.sort_unstable();
        assert_eq!(syms, vec!["BTC", "ETH"]);
        assert!(report.tradable_count >= 1);
        assert!(report.best_symbol.is_some());
    }

    #[test]
    fn analyze_rotation_signals_populates_unified_survival_ev_and_next_funding() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        let mut btc_a = sample_market("hyperliquid", "BTC", "BTC", 100_000.0, 0.0002);
        btc_a.next_funding_time = Some(1_700_003_600_000);
        let mut btc_b = sample_market("arcus", "BTC-USD", "BTC", 100_000.0, -0.0001);
        btc_b.next_funding_time = Some(1_700_001_800_000); // earlier

        let mut flat_a = sample_market("hyperliquid", "FLAT", "FLAT", 10.0, 0.0001);
        flat_a.next_funding_time = Some(1_699_999_995_000); // stale past (< now_ms), must be ignored
        let mut flat_b = sample_market("arcus", "FLAT-USD", "FLAT", 10.0, 0.0001);
        flat_b.next_funding_time = Some(1_700_005_000_000);

        catalog.store("hyperliquid", vec![btc_a, flat_a]);
        catalog.store("arcus", vec![btc_b, flat_b]);
        publish_book(&bus, "hyperliquid", "BTC", 100_000.0, 0.5, 10.0, now - 100);
        publish_book(&bus, "arcus", "BTC-USD", 100_000.0, 0.5, 10.0, now - 100);
        publish_book(&bus, "hyperliquid", "FLAT", 10.0, 0.5, 100_000.0, now - 100);
        publish_book(&bus, "arcus", "FLAT-USD", 10.0, 0.5, 100_000.0, now - 100);

        let params = RotationParams {
            min_apr_pct: 5.0,
            ..Default::default()
        };
        let report = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "hyperliquid",
            exchange_b: "arcus",
            params: &params,
            fees_a: Some((0.00015, 0.00005)),
            fees_b: Some((0.00015, 0.00005)),
            now_ms: now,
            pin_symbol: None,
        });

        let btc = report
            .rows
            .iter()
            .find(|r| r.symbol == "BTC")
            .expect("BTC row");
        assert!(
            btc.tradable,
            "expected BTC tradable under unified survival-EV, blocks={:?}",
            btc.block_reasons
        );
        assert!(btc.expected_net_bps >= 0.0);
        assert!(btc.net_apr_pct >= 5.0);
        assert!(btc.optimal_hold_hours > 0.0);
        assert!(btc.diffusion_horizon_hours >= btc.optimal_hold_hours);
        assert!((btc.gross_spread_1h_bps - 3.0).abs() < 1e-6);
        assert_eq!(btc.next_funding_time_ms, Some(1_700_001_800_000));

        let flat = report
            .rows
            .iter()
            .find(|r| r.symbol == "FLAT")
            .expect("FLAT row");
        assert!(!flat.tradable);
        assert!(flat.block_reasons.iter().any(|r| r.contains("毛年化 ≤ 0%")));
        assert_eq!(flat.next_funding_time_ms, Some(1_700_005_000_000));
    }

    #[test]
    fn min_notional_takes_max_across_both_legs() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        let mut a = sample_market("hyperliquid", "ETH", "ETH", 3_000.0, 0.0010);
        a.min_notional = Some(10.0);
        let mut b = sample_market("arcus", "ETH-USD", "ETH", 3_000.0, -0.0010);
        b.min_notional = Some(5_000.0);

        catalog.store("hyperliquid", vec![a]);
        catalog.store("arcus", vec![b]);
        publish_book(&bus, "hyperliquid", "ETH", 3_000.0, 0.5, 100.0, now - 100);
        publish_book(&bus, "arcus", "ETH-USD", 3_000.0, 0.5, 100.0, now - 100);

        let params = RotationParams {
            margin_per_leg_usd: 100.0,
            ..Default::default()
        };
        let report = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "hyperliquid",
            exchange_b: "arcus",
            params: &params,
            fees_a: Some((0.00045, 0.00015)),
            fees_b: Some((0.00045, 0.00015)),
            now_ms: now,
            pin_symbol: None,
        });
        let row = report
            .rows
            .iter()
            .find(|r| r.symbol == "ETH")
            .expect("ETH row");
        assert!(
            !row.tradable,
            "must fail closed when leg B min_notional exceeds target notional"
        );
        assert!(row
            .block_reasons
            .iter()
            .any(|r| r.contains("最小下单 5000")));
    }

    #[test]
    fn fails_closed_on_fresh_insufficient_book_and_on_stale_book() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        catalog.store(
            "hyperliquid",
            vec![sample_market("hyperliquid", "SOL", "SOL", 100.0, 0.0010)],
        );
        catalog.store(
            "arcus",
            vec![sample_market("arcus", "SOL-USD", "SOL", 100.0, -0.0010)],
        );

        // Fresh book with tiny liquidity (0.01 SOL << target_qty) -> MUST mark tradable = false.
        bus.publish(crate::bus::AppEvent::Book(OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "SOL".into(),
            bids: vec![PriceLevel(99.9, 0.01)],
            asks: vec![PriceLevel(100.1, 0.01)],
            ts: now - 500,
        }));
        bus.publish(crate::bus::AppEvent::Book(OrderBook {
            adapter_id: "arcus".into(),
            symbol: "SOL-USD".into(),
            bids: vec![PriceLevel(99.9, 0.01)],
            asks: vec![PriceLevel(100.1, 0.01)],
            ts: now - 500,
        }));

        let params = RotationParams {
            margin_per_leg_usd: 1_000.0,
            ..Default::default()
        };
        let report_fresh = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "hyperliquid",
            exchange_b: "arcus",
            params: &params,
            fees_a: Some((0.00045, 0.00015)),
            fees_b: Some((0.00045, 0.00015)),
            now_ms: now,
            pin_symbol: None,
        });
        let sol_fresh = report_fresh
            .rows
            .iter()
            .find(|r| r.symbol == "SOL")
            .expect("SOL row");
        assert!(!sol_fresh.tradable);
        assert!(sol_fresh.depth_cost_bps.is_none());
        assert!(sol_fresh
            .block_reasons
            .iter()
            .any(|r| r.contains("深度不足")));

        // Stale book (older than BOOK_STALE_MS) MUST ALSO fail closed (`tradable = false`).
        let report_stale = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "hyperliquid",
            exchange_b: "arcus",
            params: &params,
            fees_a: Some((0.00045, 0.00015)),
            fees_b: Some((0.00045, 0.00015)),
            now_ms: now + BOOK_STALE_MS + 5_000,
            pin_symbol: None,
        });
        let sol_stale = report_stale
            .rows
            .iter()
            .find(|r| r.symbol == "SOL")
            .expect("SOL row");
        assert!(!sol_stale.tradable);
        assert!(!sol_stale.has_fresh_book);
        assert!(sol_stale
            .block_reasons
            .iter()
            .any(|r| r.contains("盘口缺失或过期")));
    }

    #[test]
    fn soxl_high_carry_wide_depth_is_tradable_without_static_4bps_cap() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        // SOXL-style: 5.5 bps/h spread (482% APR), 13.7 bps 4x-taker depth (half-spread ~3.4 bps/leg),
        // zero account fees -> previously blocked by arbitrary 4 bps/8.25 bps cap, now tradable!
        catalog.store(
            "lighter",
            vec![sample_market("lighter", "SOXL", "SOXL", 30.0, 0.00055)],
        );
        catalog.store(
            "variational",
            vec![sample_market("variational", "SOXL", "SOXL", 30.0, 0.0)],
        );
        publish_book(&bus, "lighter", "SOXL", 30.0, 3.4, 5_000.0, now - 100);
        publish_book(&bus, "variational", "SOXL", 30.0, 3.4, 5_000.0, now - 100);

        let params = RotationParams {
            margin_per_leg_usd: 100.0,
            min_apr_pct: 10.0,
            ..Default::default()
        };
        let report = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "lighter",
            exchange_b: "variational",
            params: &params,
            fees_a: Some((0.0, 0.0)), // explicit 0/0 fee pair
            fees_b: Some((0.0, 0.0)), // explicit 0/0 fee pair
            now_ms: now,
            pin_symbol: None,
        });
        let soxl = report.rows.iter().find(|r| r.symbol == "SOXL").expect("SOXL");
        assert_eq!(soxl.round_trip_fee_bps, 0.0);
        assert!(
            soxl.tradable,
            "SOXL must be tradable without static 4 bps cap, blocks={:?}",
            soxl.block_reasons
        );
        assert!(soxl.stress_cost_bps > 10.0);
        // 0/0 fee pair resolves AutoLowFee -> Dual Taker (no artificial Post-Only lag)
        assert!(soxl.effective_cost_bps <= soxl.stress_cost_bps + 1e-9);
        assert!(soxl.expected_net_bps >= 0.0);
    }

    #[test]
    fn extreme_squeeze_40bps_depth_is_tradable_without_static_25bps_cap() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        // 80 bps/h funding squeeze with 40 bps 4x-taker depth -> previously killed by 25 bps cap,
        // now cleanly tradable because EV > 0 within 1h and corridor >> 80 bps!
        catalog.store(
            "hyperliquid",
            vec![sample_market("hyperliquid", "SQUEEZE", "SQUEEZE", 10.0, 0.0080)],
        );
        catalog.store(
            "arcus",
            vec![sample_market("arcus", "SQUEEZE-USD", "SQUEEZE", 10.0, 0.0)],
        );
        publish_book(&bus, "hyperliquid", "SQUEEZE", 10.0, 10.0, 10_000.0, now - 100);
        publish_book(&bus, "arcus", "SQUEEZE-USD", 10.0, 10.0, 10_000.0, now - 100);

        let params = RotationParams {
            margin_per_leg_usd: 100.0,
            min_apr_pct: 20.0,
            ..Default::default()
        };
        let report = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "hyperliquid",
            exchange_b: "arcus",
            params: &params,
            fees_a: Some((0.0, 0.0)),
            fees_b: Some((0.0, 0.0)),
            now_ms: now,
            pin_symbol: None,
        });
        let row = report.rows.iter().find(|r| r.symbol == "SQUEEZE").expect("SQUEEZE");
        assert!(
            row.tradable,
            "extreme squeeze with 40 bps depth must not be killed by static 25 bps cap, blocks={:?}",
            row.block_reasons
        );
        assert!(row.stress_cost_bps >= 35.0);
        assert!(row.expected_net_bps >= 0.0);
    }

    #[test]
    fn thin_book_287bps_msft_is_blocked_by_ev_and_solvency() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        // MSFT-style: modest 3 bps/h carry with 287 bps round-trip depth -> must be blocked by EV & solvency.
        catalog.store(
            "lighter",
            vec![sample_market("lighter", "MSFT", "MSFT", 400.0, 0.0003)],
        );
        catalog.store(
            "variational",
            vec![sample_market("variational", "MSFT", "MSFT", 400.0, 0.0)],
        );
        publish_book(&bus, "lighter", "MSFT", 400.0, 72.0, 1_000.0, now - 100);
        publish_book(&bus, "variational", "MSFT", 400.0, 72.0, 1_000.0, now - 100);

        let params = RotationParams {
            margin_per_leg_usd: 100.0,
            ..Default::default()
        };
        let report = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "lighter",
            exchange_b: "variational",
            params: &params,
            fees_a: None,
            fees_b: None,
            now_ms: now,
            pin_symbol: None,
        });
        let msft = report.rows.iter().find(|r| r.symbol == "MSFT").expect("MSFT");
        assert!(!msft.tradable, "287 bps thin book must be blocked");
        assert!(msft.expected_net_bps < 0.0);
    }

    #[test]
    fn discrete_l2_breakpoint_downsizes_qty_when_cliff_blocks_full_size() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        let mut a = sample_market("hyperliquid", "CLIFF", "CLIFF", 100.0, 0.0006);
        a.max_leverage = Some(5.0);
        a.step_size = Some(1.0);
        let mut b = sample_market("arcus", "CLIFF-USD", "CLIFF", 100.0, 0.0);
        b.max_leverage = Some(5.0);
        b.step_size = Some(1.0);
        catalog.store("hyperliquid", vec![a]);
        catalog.store("arcus", vec![b]);

        // Margin=100, lev=5 => q_max = 5.0 CLIFF.
        // Top of book has tight 2 bps spread for 2.0 CLIFF, then a massive 500 bps cliff for the rest!
        bus.publish(crate::bus::AppEvent::Book(OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "CLIFF".into(),
            bids: vec![PriceLevel(99.99, 2.0), PriceLevel(95.0, 100.0)],
            asks: vec![PriceLevel(100.01, 2.0), PriceLevel(105.0, 100.0)],
            ts: now - 100,
        }));
        bus.publish(crate::bus::AppEvent::Book(OrderBook {
            adapter_id: "arcus".into(),
            symbol: "CLIFF-USD".into(),
            bids: vec![PriceLevel(99.99, 2.0), PriceLevel(95.0, 100.0)],
            asks: vec![PriceLevel(100.01, 2.0), PriceLevel(105.0, 100.0)],
            ts: now - 100,
        }));

        let params = RotationParams {
            margin_per_leg_usd: 100.0,
            min_apr_pct: 10.0,
            ..Default::default()
        };
        let report = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "hyperliquid",
            exchange_b: "arcus",
            params: &params,
            fees_a: Some((0.0, 0.0)),
            fees_b: Some((0.0, 0.0)),
            now_ms: now,
            pin_symbol: None,
        });
        let row = report.rows.iter().find(|r| r.symbol == "CLIFF").expect("CLIFF");
        assert!(
            row.tradable,
            "L2 breakpoint sizing should downsize below the cliff and stay tradable, blocks={:?}",
            row.block_reasons
        );
        assert!(
            row.optimal_qty_ratio < 0.99 && row.target_qty <= 2.0,
            "expected downsized qty <= 2.0, got qty={} ratio={}",
            row.target_qty,
            row.optimal_qty_ratio
        );
    }

    #[test]
    fn lighter_1h_funding_is_not_double_divided_while_arcus_next_rate_uses_interval() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        let mut lighter = sample_market("lighter", "BTC", "BTC", 100_000.0, 0.0004);
        lighter.funding_1h = Some(0.0004);
        lighter.funding_interval_hours = Some(8.0);
        lighter.next_funding_rate = None;

        let mut arcus = sample_market("arcus", "BTC-USD", "BTC", 100_000.0, 0.0008);
        arcus.funding_1h = Some(0.0001);
        arcus.funding_interval_hours = Some(8.0);
        arcus.next_funding_rate = Some(0.0008);

        catalog.store("lighter", vec![lighter]);
        catalog.store("arcus", vec![arcus]);
        publish_book(&bus, "lighter", "BTC", 100_000.0, 0.5, 10.0, now - 100);
        publish_book(&bus, "arcus", "BTC-USD", 100_000.0, 0.5, 10.0, now - 100);

        let params = RotationParams::default();
        let report = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "lighter",
            exchange_b: "arcus",
            params: &params,
            fees_a: Some((0.00045, 0.00015)),
            fees_b: Some((0.00045, 0.00015)),
            now_ms: now,
            pin_symbol: None,
        });
        let btc = report
            .rows
            .iter()
            .find(|r| r.symbol == "BTC")
            .expect("BTC row");
        assert!((btc.rate_a_1h_bps - 4.0).abs() < 1e-6);
        assert!((btc.rate_b_1h_bps - 1.0).abs() < 1e-6);
        assert!((btc.gross_spread_1h_bps - 3.0).abs() < 1e-6);
    }

    #[test]
    fn duplicate_base_symbol_in_list_b_keeps_highest_volume_and_pin_symbol_survives_truncate() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        catalog.store(
            "hyperliquid",
            vec![
                sample_market("hyperliquid", "BTC", "BTC", 100_000.0, 0.0020),
                sample_market("hyperliquid", "ETH", "ETH", 3_000.0, 0.0010),
                sample_market("hyperliquid", "LOW", "LOW", 10.0, 0.00001),
            ],
        );

        let mut btc_low_vol = sample_market("arcus", "BTC-OLD", "BTC", 100_000.0, -0.0010);
        btc_low_vol.volume_24h_usd = Some(100.0);
        let mut btc_high_vol = sample_market("arcus", "BTC-PERP", "BTC", 100_000.0, -0.0010);
        btc_high_vol.volume_24h_usd = Some(99_000_000.0);
        let eth_b = sample_market("arcus", "ETH-USD", "ETH", 3_000.0, -0.0010);
        let low_b = sample_market("arcus", "LOW-USD", "LOW", 10.0, 0.00001);

        catalog.store("arcus", vec![btc_high_vol, btc_low_vol, eth_b, low_b]);
        publish_book(&bus, "hyperliquid", "BTC", 100_000.0, 0.5, 10.0, now - 100);
        publish_book(&bus, "arcus", "BTC-PERP", 100_000.0, 0.5, 10.0, now - 100);

        let params = RotationParams {
            auto_pool_size: 1,
            ..Default::default()
        };
        let report = analyze_rotation_signals_with_pin(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "hyperliquid",
            exchange_b: "arcus",
            params: &params,
            fees_a: Some((0.00045, 0.00015)),
            fees_b: Some((0.00045, 0.00015)),
            now_ms: now,
            pin_symbol: Some("LOW"),
        });

        let btc = report
            .rows
            .iter()
            .find(|r| r.symbol == "BTC")
            .expect("BTC row");
        assert_eq!(btc.leg_b_symbol, "BTC-PERP");
        assert!(
            report.rows.iter().any(|r| r.symbol == "LOW"),
            "pinned held symbol must survive pool_limit truncation"
        );
    }

    #[test]
    fn duplicate_base_symbol_in_list_a_keeps_single_row_with_highest_volume() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        let mut btc_high_vol = sample_market("hyperliquid", "BTC-PERP", "BTC", 100_000.0, 0.0020);
        btc_high_vol.volume_24h_usd = Some(88_000_000.0);
        let mut btc_low_vol = sample_market("hyperliquid", "BTC-OLD", "BTC", 100_000.0, 0.0020);
        btc_low_vol.volume_24h_usd = Some(250.0);
        let mut btc_no_vol = sample_market("hyperliquid", "BTC-NONE", "BTC", 100_000.0, 0.0020);
        btc_no_vol.volume_24h_usd = None;

        catalog.store("hyperliquid", vec![btc_no_vol, btc_high_vol, btc_low_vol]);
        catalog.store(
            "arcus",
            vec![sample_market("arcus", "BTC-USD", "BTC", 100_000.0, -0.0010)],
        );

        let params = RotationParams::default();
        let report = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "hyperliquid",
            exchange_b: "arcus",
            params: &params,
            fees_a: Some((0.00045, 0.00015)),
            fees_b: Some((0.00045, 0.00015)),
            now_ms: now,
            pin_symbol: None,
        });

        let btc_rows: Vec<&RotationSignalRow> =
            report.rows.iter().filter(|r| r.symbol == "BTC").collect();
        assert_eq!(btc_rows.len(), 1);
        assert_eq!(btc_rows[0].leg_a_symbol, "BTC-PERP");
        assert_eq!(report.total_common, 1);
    }

    #[test]
    fn asymmetric_cross_venue_steps_align_to_lcm_or_block_when_sub_step_or_below_min_notional() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        let mk = |ex: &str, sym: &str, base: &str, mark: f64, rate: f64, step: f64, min_n: f64| {
            let mut m = sample_market(ex, sym, base, mark, rate);
            m.max_leverage = Some(2.0);
            m.step_size = Some(step);
            m.min_notional = Some(min_n);
            m
        };

        catalog.store(
            "hyperliquid",
            vec![
                mk("hyperliquid", "AAA", "AAA", 100.0, 0.0010, 0.01, 10.0),
                mk("hyperliquid", "BBB", "BBB", 500.0, 0.0010, 0.01, 10.0),
                mk("hyperliquid", "CCC", "CCC", 10.0, 0.0010, 0.1, 10.0),
                mk("hyperliquid", "DDD", "DDD", 10.0, 0.0010, 0.1, 10.0),
                mk("hyperliquid", "EEE", "EEE", 50.0, 0.0010, 0.1, 10.0),
            ],
        );
        catalog.store(
            "arcus",
            vec![
                mk("arcus", "AAA-USD", "AAA", 100.0, -0.0010, 1.0, 10.0),
                mk("arcus", "BBB-USD", "BBB", 500.0, -0.0010, 1.0, 10.0),
                mk("arcus", "CCC-USD", "CCC", 10.0, -0.0010, 10.0, 10.0),
                mk("arcus", "DDD-USD", "DDD", 10.0, -0.0010, 10.0, 220.0),
                mk("arcus", "EEE-USD", "EEE", 50.0, -0.0010, 10.0, 10.0),
            ],
        );
        for (sym, px) in [("AAA", 100.0), ("BBB", 500.0), ("CCC", 10.0), ("DDD", 10.0), ("EEE", 50.0)]
        {
            publish_book(&bus, "hyperliquid", sym, px, 0.5, 10_000.0, now - 100);
            publish_book(&bus, "arcus", &format!("{sym}-USD"), px, 0.5, 10_000.0, now - 100);
        }

        let params = RotationParams {
            margin_per_leg_usd: 125.0,
            ..Default::default()
        };
        let report = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "hyperliquid",
            exchange_b: "arcus",
            params: &params,
            fees_a: Some((0.00045, 0.00015)),
            fees_b: Some((0.00045, 0.00015)),
            now_ms: now,
            pin_symbol: None,
        });

        let aaa = report.rows.iter().find(|r| r.symbol == "AAA").expect("AAA row");
        assert!(aaa.tradable, "AAA should be tradable, blocks={:?}", aaa.block_reasons);
        assert!((aaa.target_qty - 2.0).abs() < 1e-9);
        assert!((aaa.target_notional_usd - 200.0).abs() < 1e-6);

        let bbb = report.rows.iter().find(|r| r.symbol == "BBB").expect("BBB row");
        assert!(!bbb.tradable);
        assert_eq!(bbb.target_qty, 0.0);
        assert!(bbb.block_reasons.iter().any(|r| r.contains("步长")));

        let ccc = report.rows.iter().find(|r| r.symbol == "CCC").expect("CCC row");
        assert!(ccc.tradable, "CCC should be tradable, blocks={:?}", ccc.block_reasons);
        assert!((ccc.target_qty - 20.0).abs() < 1e-9);
        assert!((ccc.target_notional_usd - 200.0).abs() < 1e-6);

        let ddd = report.rows.iter().find(|r| r.symbol == "DDD").expect("DDD row");
        assert!(!ddd.tradable);
        assert!((ddd.target_qty - 20.0).abs() < 1e-9);
        assert!(ddd.block_reasons.iter().any(|r| r.contains("最小下单 220")));

        let eee = report.rows.iter().find(|r| r.symbol == "EEE").expect("EEE row");
        assert!(!eee.tradable);
        assert_eq!(eee.target_qty, 0.0);
        assert!(eee.block_reasons.iter().any(|r| r.contains("步长")));
    }

    #[test]
    fn leg_funding_input_does_not_double_divide_funding_1h_when_next_rate_present() {
        let mut inst = sample_market("arcus", "BTC", "BTC", 100.0, 0.0001);
        inst.funding_1h = Some(0.0001);
        inst.funding_rate_raw = None;
        inst.next_funding_rate = Some(0.0008);
        inst.funding_interval_hours = Some(8.0);
        let input = leg_funding_input(&inst, 0.00045, 0.00015);
        assert_eq!(input.interval_hours, Some(8.0));
        let rate_raw = input.rate_raw.expect("scaled rate_raw");
        assert!((rate_raw / 8.0 - 0.0001).abs() < 1e-12);
    }

    #[test]
    fn short_a_long_b_preserves_fixed_leg_raw_basis_separate_from_directional_basis() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        // rate_a = +10 bps/h > rate_b = 0 => Short A / Long B.
        // mark_a = 100.20, mark_b = 100.00 => fixed-leg (B - A)/mid = -20 bps,
        // directional (sell A at 100.20, buy B at 100.00) = +20 bps (favorable!).
        catalog.store(
            "hyperliquid",
            vec![sample_market("hyperliquid", "BTC", "BTC", 100.20, 0.0010)],
        );
        catalog.store(
            "arcus",
            vec![sample_market("arcus", "BTC-USD", "BTC", 100.00, 0.0)],
        );
        publish_book(&bus, "hyperliquid", "BTC", 100.20, 0.5, 100.0, now - 100);
        publish_book(&bus, "arcus", "BTC-USD", 100.00, 0.5, 100.0, now - 100);

        let params = RotationParams::default();
        let report = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "hyperliquid",
            exchange_b: "arcus",
            params: &params,
            fees_a: Some((0.0, 0.0)),
            fees_b: Some((0.0, 0.0)),
            now_ms: now,
            pin_symbol: None,
        });
        let row = report.rows.iter().find(|r| r.symbol == "BTC").expect("BTC");
        assert_eq!(row.direction, "shortALongB");
        let raw = row.raw_basis_bps.expect("raw_basis_bps");
        let dir = row.basis_bps.expect("basis_bps");
        assert!(raw < -15.0, "fixed-leg (B-A)/mid must be ~ -20 bps, got {raw}");
        assert!(dir > 15.0, "directional ShortALongB basis must be ~ +20 bps, got {dir}");
        // Favorable +20 bps basis must not be penalized and timing ring with raw_basis_bps
        // + dir_long_a=false must treat it as favorable (+20 bps), not adverse!
        let mut ring = crate::strategy::rotation::timing::BasisMidlineRing::new(4.0);
        ring.push(now, raw);
        let dec = ring.evaluate_entry(now, now, raw, false, 0.0, 5.0);
        assert!(
            matches!(dec, crate::strategy::rotation::timing::TimingDecision::Execute { .. }),
            "favorable ShortALongB raw basis must execute immediately, got {dec:?}"
        );
    }

    #[test]
    fn missing_depth_never_emits_infinity_sentinel_or_fake_negative_ev() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        catalog.store(
            "hyperliquid",
            vec![sample_market("hyperliquid", "BTC", "BTC", 100.0, 0.0010)],
        );
        catalog.store(
            "arcus",
            vec![sample_market("arcus", "BTC-USD", "BTC", 100.0, 0.0)],
        );
        // Tiny book depth (0.001) insufficient for any target qty candidate.
        publish_book(&bus, "hyperliquid", "BTC", 100.0, 1.0, 0.001, now - 100);
        publish_book(&bus, "arcus", "BTC-USD", 100.0, 1.0, 0.001, now - 100);

        let params = RotationParams::default();
        let report = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "hyperliquid",
            exchange_b: "arcus",
            params: &params,
            fees_a: Some((0.0, 0.0)),
            fees_b: Some((0.0, 0.0)),
            now_ms: now,
            pin_symbol: None,
        });
        let row = report.rows.iter().find(|r| r.symbol == "BTC").expect("BTC");
        assert!(!row.tradable);
        assert!(row.depth_cost_bps.is_none());
        assert_eq!(row.expected_net_bps, 0.0);
        assert_eq!(row.net_apr_pct, 0.0);
        assert_eq!(row.expected_net_usd, 0.0);
        assert!(row.breakeven_hours.is_none());
        assert!(
            row.block_reasons
                .iter()
                .all(|r| !r.contains("净年化") && !r.contains("预期净值")),
            "missing depth must not emit fake EV/APR block reasons: {:?}",
            row.block_reasons
        );
    }

    #[test]
    fn arch_bbo_only_low_price_coin_not_rejected_for_qty_gt_one() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());
        let now = 1_700_000_000_000i64;

        // Low-priced coin ($0.05): target qty >> 1.0, arch only has placeholder qty 1.0.
        catalog.store(
            "arch",
            vec![sample_market("arch", "DOGE-USD", "DOGE", 0.05, 0.0)],
        );
        catalog.store(
            "hyperliquid",
            vec![sample_market("hyperliquid", "DOGE", "DOGE", 0.05, 0.0020)],
        );
        publish_book(&bus, "arch", "DOGE-USD", 0.05, 2.0, 1.0, now - 100);
        publish_book(&bus, "hyperliquid", "DOGE", 0.05, 2.0, 1_000_000.0, now - 100);

        let params = RotationParams::default();
        let report = analyze_rotation_signals(&RotationSignalCtx {
            catalog: &catalog,
            bus: &bus,
            streams: None,
            exchange_a: "arch",
            exchange_b: "hyperliquid",
            params: &params,
            fees_a: Some((0.0, 0.0)),
            fees_b: Some((0.0, 0.0)),
            now_ms: now,
            pin_symbol: None,
        });
        let row = report.rows.iter().find(|r| r.symbol == "DOGE").expect("DOGE");
        assert!(row.target_qty > 1.0, "expected low-price coin qty > 1.0, got {}", row.target_qty);
        assert!(
            row.depth_cost_bps.is_some(),
            "arch BBO-only leg must compute BBO spread cost instead of failing on qty 1.0"
        );
        assert!(
            row.block_reasons.iter().all(|r| !r.contains("深度不足")),
            "arch BBO-only leg must not report insufficient depth: {:?}",
            row.block_reasons
        );
    }
}
