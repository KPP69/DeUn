//! Live `信号数据` analyzer for `费率对冲轮换`.
//!
//! Evaluates every common symbol across `(exchange_a, exchange_b)` from `MarketCatalog`
//! and `EventBus` books, computes funding carry (`funding.rs`), safe leverage & corridor
//! (`corridor.rs`), and orderbook depth cost (`book.rs`), then returns ALL common symbols
//! sorted by `composite_rank_score` (no client-side filter pills or sort selector needed).

use serde::{Deserialize, Serialize};

use crate::bus::EventBus;
use crate::core::book::{basis_bps, round_trip_cost_bps, strict_vwap_for_qty};
use crate::core::market::MarketInfo;
use crate::core::precision::align_qty_pair;
use crate::core::types::OrderBook;
use crate::data_engine::realtime::RealtimeEngine;
use crate::market::catalog::MarketCatalog;
use crate::strategy::funding::{
    dec_to_f64, evaluate_funding_with_caps, omega_rank_score, DirectionChoice, FundingLegInput,
    MakerFeeRole,
};
use crate::strategy::guard::BOOK_STALE_MS;
use crate::strategy::rotation::corridor::{
    compute_corridor_plan_with_config, dynamic_corridor_buffer_fraction, CorridorConfig,
    LegMarginSpec, OPEN_FEE_SLIPPAGE_BUFFER,
};
use crate::strategy::rotation::params::RotationParams;
use crate::strategy::rotation::timing::MAX_OPEN_BASIS_BPS;

/// One evaluated symbol row in `信号数据` (`RotationSignalView.tsx`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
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
    pub basis_bps: Option<f64>,
    pub depth_cost_bps: Option<f64>,
    pub volume_24h_usd: Option<f64>,
    pub maker_leg_label: String,

    // Ω diagnostics (split settlement clocks, fee-elastic auto rhythm, 60/40 sub-scores)
    #[serde(default)]
    pub recv_next_funding_ms: Option<i64>,
    #[serde(default)]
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
}

/// Default automatic hold window floor (minutes) used when per-symbol rhythm is unavailable.
pub const DEFAULT_AUTO_HOLD_MIN: f64 = 60.0;

/// Default automatic hold window ceiling (minutes) used when per-symbol rhythm is unavailable.
pub const DEFAULT_AUTO_HOLD_MAX: f64 = 120.0;

/// Automatic two-leg depth cost ceiling (bps), floored at `4.0 bps` and capped at `25.0 bps`.
pub fn auto_depth_cost_cap_bps(round_trip_fee_bps: f64, gross_spread_1h_bps: f64) -> f64 {
    let fee_pos = if round_trip_fee_bps.is_finite() {
        round_trip_fee_bps.max(0.0)
    } else {
        0.0
    };
    let spread_pos = if gross_spread_1h_bps.is_finite() {
        gross_spread_1h_bps.max(0.0)
    } else {
        0.0
    };
    4.0_f64
        .max(spread_pos * 1.5)
        .max(fee_pos * 0.5)
        .clamp(4.0, 25.0)
}

/// Fee-elastic automatic rhythm derived continuously from all-in round-trip cost `C_rt` (bps)
/// and live hourly funding spread `s_1h` (bps/h).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OmegaRhythm {
    pub all_in_cost_bps: f64,
    pub elastic_tp_bps: f64,
    pub auto_hold_min: f64,
    pub auto_hold_max: f64,
    pub auto_maker_timeout_sec: f64,
}

pub fn compute_omega_rhythm(all_in_cost_bps: f64, gross_spread_1h_bps: f64) -> OmegaRhythm {
    let c_rt = if all_in_cost_bps.is_finite() {
        all_in_cost_bps
    } else {
        0.0
    };
    let c_pos = c_rt.max(0.0);
    let elastic_tp_bps = c_rt + (0.80 + 0.14 * c_pos);
    let t_be_min = if c_rt <= 0.0 {
        0.0
    } else if gross_spread_1h_bps.is_finite() && gross_spread_1h_bps > 0.0 {
        60.0 * c_rt / gross_spread_1h_bps
    } else {
        240.0
    };
    let auto_hold_min = (1.05 * t_be_min).max(2.0).clamp(2.0, 240.0);
    let auto_hold_max = (1.80 * t_be_min + 10.0)
        .max(auto_hold_min + 10.0)
        .max(12.0)
        .clamp(12.0, 480.0);
    let auto_maker_timeout_sec = (15.0 + 12.0 * c_pos).clamp(15.0, 180.0);
    OmegaRhythm {
        all_in_cost_bps: c_rt,
        elastic_tp_bps,
        auto_hold_min,
        auto_hold_max,
        auto_maker_timeout_sec,
    }
}

/// Complete `信号数据` report returned by `analyze_rotation_signals`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RotationSignalReport {
    pub exchange_a: String,
    pub exchange_b: String,
    pub total_common: usize,
    pub tradable_count: usize,
    pub best_symbol: Option<String>,
    pub generated_at_ms: i64,
    pub rows: Vec<RotationSignalRow>,
}

/// Default taker/maker fee estimates when account fee tiers are unavailable.
fn default_fees_for_exchange(exchange_id: &str) -> (f64, f64) {
    // Generic conservative defaults (4.5 bps taker / 1.5 bps maker); live runner passes
    // venue/account-specific fees when available.
    let _ = exchange_id;
    (0.00045, 0.00015)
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
        st.is_fresh_at(
            &(exchange_id.to_string(), symbol.to_string()),
            Some(book.ts),
            now_ms,
        )
    } else {
        book.ts > 0 && now_ms.saturating_sub(book.ts) <= BOOK_STALE_MS
    }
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

/// Scan all common symbols with optional two-tier stream freshness (`streams`) and
/// optional `pin_symbol` so `rows.truncate(pool_limit)` never drops a currently held symbol.
pub fn analyze_rotation_signals_with_pin(ctx: &RotationSignalCtx<'_>) -> RotationSignalReport {
    let RotationSignalCtx {
        catalog,
        bus,
        streams,
        exchange_a,
        exchange_b,
        params,
        fees_a,
        fees_b,
        now_ms,
        pin_symbol,
    } = *ctx;
    let map_a = catalog.dedup_exchange_by_highest_volume(exchange_a);
    let map_b = catalog.dedup_exchange_by_highest_volume(exchange_b);

    let (taker_a, maker_a) = fees_a.unwrap_or_else(|| default_fees_for_exchange(exchange_a));
    let (taker_b, maker_b) = fees_b.unwrap_or_else(|| default_fees_for_exchange(exchange_b));
    let a_post_only = crate::venues::by_id(exchange_a)
        .map(|v| v.capabilities().post_only_orders)
        .unwrap_or(true);
    let b_post_only = crate::venues::by_id(exchange_b)
        .map(|v| v.capabilities().post_only_orders)
        .unwrap_or(true);

    let mut rows = Vec::new();
    let pool_limit = params.auto_pool_size.max(1) as usize;
    let eval_hold_minutes = 0.5 * (DEFAULT_AUTO_HOLD_MIN + DEFAULT_AUTO_HOLD_MAX);

    for (base, inst_a) in map_a {
        let Some(inst_b) = map_b.get(&base) else {
            continue;
        };

        let leg_a_in = leg_funding_input(&inst_a, taker_a, maker_a);
        let leg_b_in = leg_funding_input(inst_b, taker_b, maker_b);

        let Some(fev) = evaluate_funding_with_caps(
            &leg_a_in,
            &leg_b_in,
            params.maker_leg_mode.into(),
            eval_hold_minutes,
            a_post_only,
            b_post_only,
        ) else {
            continue;
        };

        let mark_a = inst_a.mark_px.or(inst_a.mid_px).unwrap_or(0.0);
        let mark_b = inst_b.mark_px.or(inst_b.mid_px).unwrap_or(0.0);
        let mark_px = if mark_a > 0.0 && mark_b > 0.0 {
            (mark_a + mark_b) * 0.5
        } else {
            mark_a.max(mark_b)
        };
        if !mark_px.is_finite() || mark_px <= 0.0 {
            continue;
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

        let Some(prelim_corr) = compute_corridor_plan_with_config(
            mark_px,
            spec_a,
            spec_b,
            CorridorConfig::auto_for(params.min_corridor_pct, OPEN_FEE_SLIPPAGE_BUFFER),
        ) else {
            continue;
        };

        let raw_target_notional_usd = params.margin_per_leg_usd * prelim_corr.safe_leverage;
        let raw_target_qty = raw_target_notional_usd / mark_px;
        let step_a = inst_a.step_size.filter(|s| s.is_finite() && *s > 0.0);
        let step_b = inst_b.step_size.filter(|s| s.is_finite() && *s > 0.0);
        let prelim_target_qty = match (step_a, step_b) {
            (Some(sa), Some(sb)) => align_qty_pair(raw_target_qty, sa, sb),
            (Some(s), None) | (None, Some(s)) => align_qty_pair(raw_target_qty, s, s),
            (None, None) => raw_target_qty,
        };

        let book_a = bus
            .get_book(exchange_a, &inst_a.symbol)
            .filter(|b| book_is_fresh(b, streams, exchange_a, &inst_a.symbol, now_ms));
        let book_b = bus
            .get_book(exchange_b, &inst_b.symbol)
            .filter(|b| book_is_fresh(b, streams, exchange_b, &inst_b.symbol, now_ms));
        let (depth_cost, insufficient_depth) = if !prelim_target_qty.is_finite()
            || prelim_target_qty <= 0.0
        {
            (None, false)
        } else {
            match (book_a.as_deref(), book_b.as_deref()) {
                (Some(ba), Some(bb)) => {
                    let asks_a: Vec<(f64, f64)> = ba.asks.iter().map(|l| (l.0, l.1)).collect();
                    let bids_a: Vec<(f64, f64)> = ba.bids.iter().map(|l| (l.0, l.1)).collect();
                    let asks_b: Vec<(f64, f64)> = bb.asks.iter().map(|l| (l.0, l.1)).collect();
                    let bids_b: Vec<(f64, f64)> = bb.bids.iter().map(|l| (l.0, l.1)).collect();
                    let cost = if long_a {
                        round_trip_cost_bps(&asks_a, &bids_a, &asks_b, &bids_b, prelim_target_qty)
                    } else {
                        round_trip_cost_bps(&asks_b, &bids_b, &asks_a, &bids_a, prelim_target_qty)
                    };
                    (cost, cost.is_none())
                }
                (Some(ba), None) => {
                    let asks_a: Vec<(f64, f64)> = ba.asks.iter().map(|l| (l.0, l.1)).collect();
                    let bids_a: Vec<(f64, f64)> = ba.bids.iter().map(|l| (l.0, l.1)).collect();
                    let lacks = strict_vwap_for_qty(&asks_a, prelim_target_qty).is_none()
                        || strict_vwap_for_qty(&bids_a, prelim_target_qty).is_none();
                    (None, lacks)
                }
                (None, Some(bb)) => {
                    let asks_b: Vec<(f64, f64)> = bb.asks.iter().map(|l| (l.0, l.1)).collect();
                    let bids_b: Vec<(f64, f64)> = bb.bids.iter().map(|l| (l.0, l.1)).collect();
                    let lacks = strict_vwap_for_qty(&asks_b, prelim_target_qty).is_none()
                        || strict_vwap_for_qty(&bids_b, prelim_target_qty).is_none();
                    (None, lacks)
                }
                (None, None) => (None, false),
            }
        };

        let dyn_buffer =
            dynamic_corridor_buffer_fraction(depth_cost, dec_to_f64(fev.round_trip_fee_bps));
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
        let target_qty = if (corr.safe_leverage - prelim_corr.safe_leverage).abs() < 1e-9 {
            prelim_target_qty
        } else {
            let adj_raw = (params.margin_per_leg_usd * corr.safe_leverage) / mark_px;
            match (step_a, step_b) {
                (Some(sa), Some(sb)) => align_qty_pair(adj_raw, sa, sb),
                (Some(s), None) | (None, Some(s)) => align_qty_pair(adj_raw, s, s),
                (None, None) => adj_raw,
            }
        };
        let target_notional_usd = target_qty * mark_px;

        let cur_basis = if mark_a > 0.0 && mark_b > 0.0 {
            basis_bps(mark_a, mark_b)
        } else {
            None
        };

        let net_apr = dec_to_f64(fev.net_apr_pct);
        let gross_apr = dec_to_f64(fev.gross_apr_pct);
        let gross_spread_1h_bps = dec_to_f64(fev.gross_spread_1h) * 10_000.0;
        let be_hours = fev.breakeven_hours.map(dec_to_f64);
        // Split settlement clocks: separate legs where we RECEIVE funding vs PAY funding.
        let rate_a_1h_bps = dec_to_f64(fev.rate_a_1h) * 10_000.0;
        let rate_b_1h_bps = dec_to_f64(fev.rate_b_1h) * 10_000.0;
        let a_receives = if long_a {
            rate_a_1h_bps < 0.0
        } else {
            rate_a_1h_bps > 0.0
        };
        let b_receives = if long_a {
            rate_b_1h_bps > 0.0
        } else {
            rate_b_1h_bps < 0.0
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
            if !a_receives { nft_a } else { None },
            if !b_receives { nft_b } else { None },
        ]
        .into_iter()
        .flatten()
        .min();
        let next_funding_time_ms =
            recv_next_funding_ms.or_else(|| [nft_a, nft_b].into_iter().flatten().min());

        let mut block_reasons = Vec::new();
        if gross_apr <= 0.0 {
            block_reasons.push("毛年化 ≤ 0%，无正向费率差".to_string());
        }
        if net_apr < params.min_apr_pct {
            block_reasons.push(format!(
                "净年化 {:.1}% < 门槛 {:.1}%",
                net_apr, params.min_apr_pct
            ));
        }
        if !corr.meets_min_corridor {
            block_reasons.push(format!(
                "安全走廊 {:.2}% < 下限 {:.2}%",
                corr.corridor_pct, params.min_corridor_pct
            ));
        }
        if insufficient_depth {
            block_reasons.push(format!("实时盘口深度不足以覆盖目标数量 {:.6}", target_qty));
        } else if let Some(dc) = depth_cost {
            let depth_cap =
                auto_depth_cost_cap_bps(dec_to_f64(fev.round_trip_fee_bps), gross_spread_1h_bps);
            if dc > depth_cap {
                block_reasons.push(format!(
                    "深度成本 {:.2} bps > 自动上限 {:.2} bps",
                    dc, depth_cap
                ));
            }
        }
        if let Some(b) = cur_basis {
            if b.abs() > MAX_OPEN_BASIS_BPS {
                block_reasons.push(format!("当前基差 {:.1} bps 超过 300 bps 上限", b));
            }
        }
        if !target_qty.is_finite() || target_qty <= 0.0 {
            block_reasons.push("跨所步长 LCM 对齐后目标数量为 0，单腿保证金不足一手".to_string());
        }
        let min_notional = match (inst_a.min_notional, inst_b.min_notional) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        if let Some(min_n) = min_notional {
            if target_notional_usd < min_n {
                block_reasons.push(format!(
                    "名义价值 {:.0} USD < 最小下单 {:.0} USD",
                    target_notional_usd, min_n
                ));
            }
        }

        let tradable = block_reasons.is_empty();
        let rt_fee_bps = dec_to_f64(fev.round_trip_fee_bps);
        let all_in_cost_bps = rt_fee_bps + depth_cost.unwrap_or(0.0).max(0.0);
        let rhythm = compute_omega_rhythm(all_in_cost_bps, gross_spread_1h_bps);
        let maker_leg_label = match fev.resolved_maker_role {
            MakerFeeRole::LegA => "A 腿 Maker".to_string(),
            MakerFeeRole::LegB => "B 腿 Maker".to_string(),
            MakerFeeRole::BothMaker => "双腿 Maker".to_string(),
            MakerFeeRole::None => "双腿吃单".to_string(),
            MakerFeeRole::AutoLowFee => "自动低费腿".to_string(),
        };

        let vol = match (inst_a.volume_24h_usd, inst_b.volume_24h_usd) {
            (Some(va), Some(vb)) => Some(va.min(vb)),
            (Some(v), None) | (None, Some(v)) => Some(v),
            (None, None) => None,
        };

        rows.push(RotationSignalRow {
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
            net_apr_pct: net_apr,
            next_apr_pct: fev.next_apr_pct.map(dec_to_f64),
            next_funding_time_ms,
            round_trip_fee_bps: rt_fee_bps,
            breakeven_hours: be_hours,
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
            depth_cost_bps: depth_cost,
            volume_24h_usd: vol,
            maker_leg_label,
            recv_next_funding_ms,
            pay_next_funding_ms,
            elastic_tp_bps: rhythm.elastic_tp_bps,
            auto_hold_min: rhythm.auto_hold_min,
            auto_hold_max: rhythm.auto_hold_max,
            auto_maker_timeout_sec: rhythm.auto_maker_timeout_sec,
            volume_score: 0.0,
            funding_score: 0.0,
            auto_depth_cap_bps: auto_depth_cost_cap_bps(rt_fee_bps, gross_spread_1h_bps),
            expected_net_usd: 0.0,
        });
    }

    // Stage-2 Ω ranking: breakeven hard floor (`至少不亏`) + `60% 交易量 + 40% 资金费`.
    let mut max_vol_rate = 0.0f64;
    let mut max_fund_rate = 0.0f64;
    for r in &rows {
        let hold_h = (r.auto_hold_max / 60.0).max(1.0 / 30.0);
        let vol_rate = (r.target_notional_usd.max(0.0) * 2.0) / hold_h;
        let fund_rate =
            (r.gross_spread_1h_bps.max(0.0) / 10_000.0) * r.target_notional_usd.max(0.0);
        if r.tradable {
            if vol_rate > max_vol_rate {
                max_vol_rate = vol_rate;
            }
            if fund_rate > max_fund_rate {
                max_fund_rate = fund_rate;
            }
        }
    }
    for r in &mut rows {
        let hold_h = (r.auto_hold_max / 60.0).max(1.0 / 30.0);
        let vol_rate = (r.target_notional_usd.max(0.0) * 2.0) / hold_h;
        let fund_rate =
            (r.gross_spread_1h_bps.max(0.0) / 10_000.0) * r.target_notional_usd.max(0.0);
        let v_norm = if max_vol_rate > 0.0 {
            (vol_rate / max_vol_rate).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let f_norm = if max_fund_rate > 0.0 {
            (fund_rate / max_fund_rate).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let all_in_cost = r.round_trip_fee_bps + r.depth_cost_bps.unwrap_or(0.0).max(0.0);
        let expected_net_bps = r.gross_spread_1h_bps * hold_h - all_in_cost;
        r.expected_net_usd = (expected_net_bps / 10_000.0) * r.target_notional_usd.max(0.0);
        r.volume_score = v_norm;
        r.funding_score = f_norm;
        r.rank_score =
            omega_rank_score(r.tradable, expected_net_bps, v_norm, f_norm, r.net_apr_pct);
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn analyze_rotation_signals_returns_common_symbols_from_populated_catalog() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());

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
            now_ms: 1_700_000_000_000,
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
    fn analyze_rotation_signals_amortizes_over_hold_max_and_populates_spread_and_next_funding() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());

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

        // Auto midpoint hold window (90m = 1.5h) with zero maker/taker fees vs 12 bps RT:
        // gross spread = 0.0003/h = 3.0 bps/h => gross APR = 262.8%.
        // With 0.00015 taker / 0.00005 maker => 4.0 bps RT over 1.5h => fee APR = 233.6%,
        // net APR = +29.2% >= 20% (tradable) and auto_depth_cap_bps / expected_net_usd populated.
        let params = RotationParams {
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
            fees_a: Some((0.00015, 0.00005)),
            fees_b: Some((0.00015, 0.00005)),
            now_ms: 1_700_000_000_000,
            pin_symbol: None,
        });

        let btc = report
            .rows
            .iter()
            .find(|r| r.symbol == "BTC")
            .expect("BTC row");
        assert!(
            btc.tradable,
            "expected BTC tradable with auto midpoint amortization, blocks={:?}",
            btc.block_reasons
        );
        assert!(
            (btc.net_apr_pct - 29.2).abs() < 0.2,
            "expected midpoint net APR ~29.2%, got {}",
            btc.net_apr_pct
        );
        assert!(btc.auto_depth_cap_bps >= 4.0);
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

        let mut a = sample_market("hyperliquid", "ETH", "ETH", 3_000.0, 0.0010);
        a.min_notional = Some(10.0);
        let mut b = sample_market("arcus", "ETH-USD", "ETH", 3_000.0, -0.0010);
        b.min_notional = Some(5_000.0);

        catalog.store("hyperliquid", vec![a]);
        catalog.store("arcus", vec![b]);

        // target_notional_usd = 100 * safe_leverage (<= 20 * 100 = 2000) < 5000 -> MUST block.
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
            now_ms: 1_700_000_000_000,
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
    fn depth_cost_cap_fails_closed_on_fresh_insufficient_book_and_ignores_stale_book() {
        use crate::core::types::PriceLevel;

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

        // Stale book (older than BOOK_STALE_MS) is ignored rather than treated as fresh.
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
        assert!(sol_stale.tradable);
    }

    #[test]
    fn lighter_1h_funding_is_not_double_divided_while_arcus_next_rate_uses_interval() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());

        // Lighter stores 1h normalized rate in funding_1h (and funding_rate_raw) while
        // funding_interval_hours may be 8.0 and next_funding_rate is None.
        let mut lighter = sample_market("lighter", "BTC", "BTC", 100_000.0, 0.0004);
        lighter.funding_1h = Some(0.0004);
        lighter.funding_interval_hours = Some(8.0);
        lighter.next_funding_rate = None;

        // Arcus provides next_funding_rate with an 8h interval -> 0.0008 / 8 = 0.0001 (1 bps/h).
        let mut arcus = sample_market("arcus", "BTC-USD", "BTC", 100_000.0, 0.0008);
        arcus.funding_1h = Some(0.0001);
        arcus.funding_interval_hours = Some(8.0);
        arcus.next_funding_rate = Some(0.0008);

        catalog.store("lighter", vec![lighter]);
        catalog.store("arcus", vec![arcus]);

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
            now_ms: 1_700_000_000_000,
            pin_symbol: None,
        });
        let btc = report
            .rows
            .iter()
            .find(|r| r.symbol == "BTC")
            .expect("BTC row");
        assert!(
            (btc.rate_a_1h_bps - 4.0).abs() < 1e-6,
            "Lighter 1h rate must stay 4.0 bps/h (not divided by 8), got {}",
            btc.rate_a_1h_bps
        );
        assert!(
            (btc.rate_b_1h_bps - 1.0).abs() < 1e-6,
            "Arcus 8h rate 0.0008 must normalize to 1.0 bps/h, got {}",
            btc.rate_b_1h_bps
        );
        assert!((btc.gross_spread_1h_bps - 3.0).abs() < 1e-6);
    }

    #[test]
    fn duplicate_base_symbol_in_list_b_keeps_highest_volume_and_pin_symbol_survives_truncate() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());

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

        // Insert high-vol first, low-vol second to ensure iteration order cannot overwrite high-vol.
        catalog.store("arcus", vec![btc_high_vol, btc_low_vol, eth_b, low_b]);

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
            now_ms: 1_700_000_000_000,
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

        let mut btc_high_vol = sample_market("hyperliquid", "BTC-PERP", "BTC", 100_000.0, 0.0020);
        btc_high_vol.volume_24h_usd = Some(88_000_000.0);
        let mut btc_low_vol = sample_market("hyperliquid", "BTC-OLD", "BTC", 100_000.0, 0.0020);
        btc_low_vol.volume_24h_usd = Some(250.0);
        let mut btc_no_vol = sample_market("hyperliquid", "BTC-NONE", "BTC", 100_000.0, 0.0020);
        btc_no_vol.volume_24h_usd = None;

        // Put low/none volumes both before and after high volume to ensure order independence.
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
            now_ms: 1_700_000_000_000,
            pin_symbol: None,
        });

        let btc_rows: Vec<&RotationSignalRow> =
            report.rows.iter().filter(|r| r.symbol == "BTC").collect();
        assert_eq!(
            btc_rows.len(),
            1,
            "duplicate base_symbol in list_a must collapse to one row"
        );
        assert_eq!(btc_rows[0].leg_a_symbol, "BTC-PERP");
        assert_eq!(report.total_common, 1);
    }

    #[test]
    fn asymmetric_cross_venue_steps_align_to_lcm_or_block_when_sub_step_or_below_min_notional() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());

        let mk = |ex: &str, sym: &str, base: &str, mark: f64, rate: f64, step: f64, min_n: f64| {
            let mut m = sample_market(ex, sym, base, mark, rate);
            m.max_leverage = Some(2.0);
            m.step_size = Some(step);
            m.min_notional = Some(min_n);
            m
        };

        // margin = 125, max_leverage = 2.0 => safe_leverage = 2.0, raw_notional = 250.0.
        // AAA: steps 0.01 vs 1.0 (LCM = 1.0), mark = 100 => raw_qty = 2.5 -> aligned = 2.0 (tradable).
        // BBB: steps 0.01 vs 1.0 (LCM = 1.0), mark = 500 => raw_qty = 0.5 -> aligned = 0.0 (blocked).
        // CCC: steps 0.1 vs 10.0 (LCM = 10.0), mark = 10 => raw_qty = 25.0 -> aligned = 20.0 (tradable).
        // DDD: steps 0.1 vs 10.0 (LCM = 10.0), mark = 10, min_notional = 220 => raw_notional 250 >= 220,
        //      but aligned_qty * mark = 200 < 220 (blocked by min_notional).
        // EEE: steps 0.1 vs 10.0 (LCM = 10.0), mark = 50 => raw_qty = 5.0 -> aligned = 0.0 (blocked).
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
            now_ms: 1_700_000_000_000,
            pin_symbol: None,
        });

        let aaa = report
            .rows
            .iter()
            .find(|r| r.symbol == "AAA")
            .expect("AAA row");
        assert!(
            aaa.tradable,
            "AAA should be tradable, blocks={:?}",
            aaa.block_reasons
        );
        assert!(
            (aaa.target_qty - 2.0).abs() < 1e-9,
            "expected 2.0, got {}",
            aaa.target_qty
        );
        assert!((aaa.target_notional_usd - 200.0).abs() < 1e-6);

        let bbb = report
            .rows
            .iter()
            .find(|r| r.symbol == "BBB")
            .expect("BBB row");
        assert!(!bbb.tradable, "BBB sub-step qty must not be tradable");
        assert_eq!(bbb.target_qty, 0.0);
        assert!(bbb.block_reasons.iter().any(|r| r.contains("步长")));

        let ccc = report
            .rows
            .iter()
            .find(|r| r.symbol == "CCC")
            .expect("CCC row");
        assert!(
            ccc.tradable,
            "CCC should be tradable, blocks={:?}",
            ccc.block_reasons
        );
        assert!(
            (ccc.target_qty - 20.0).abs() < 1e-9,
            "expected 20.0, got {}",
            ccc.target_qty
        );
        assert!((ccc.target_notional_usd - 200.0).abs() < 1e-6);

        let ddd = report
            .rows
            .iter()
            .find(|r| r.symbol == "DDD")
            .expect("DDD row");
        assert!(
            !ddd.tradable,
            "DDD below min_notional after alignment must not be tradable"
        );
        assert!((ddd.target_qty - 20.0).abs() < 1e-9);
        assert!((ddd.target_notional_usd - 200.0).abs() < 1e-6);
        assert!(ddd.block_reasons.iter().any(|r| r.contains("最小下单 220")));

        let eee = report
            .rows
            .iter()
            .find(|r| r.symbol == "EEE")
            .expect("EEE row");
        assert!(!eee.tradable, "EEE sub-step qty must not be tradable");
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
        assert!(
            (rate_raw / 8.0 - 0.0001).abs() < 1e-12,
            "normalized 1h rate must remain 0.0001, got {}",
            rate_raw / 8.0
        );
    }
}
