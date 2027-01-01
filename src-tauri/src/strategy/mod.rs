//! Strategy module: mean-reversion spread (`spread`) strategies.
//! Instances persist in the `settings` table under the `strategies` key
//! (a JSON array) — no new table. The runtime state (armed spread state,
//! per-instance stats) lives only in memory and resets on restart.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::core::util::now_ms;
use crate::data_engine::realtime::RealtimeEngine;
use crate::data_engine::DataEngine;
use crate::market::catalog::MarketCatalog;
use crate::market::sync::SyncManager;
use crate::store::orders::OrderStore;


pub mod arbiter;
pub mod common;
pub mod guard;
pub mod pairs;
pub mod pool;
pub mod rescue;
pub mod round_tracker;
pub mod funding;
pub mod rotation;
pub mod runtime;
#[cfg(test)]
mod sim_props;
pub mod spread;
#[cfg(test)]
pub(crate) mod testkit;


pub use crate::core::types::LegRef;

fn default_max_failures() -> u32 {
    3
}

fn default_mode() -> String {
    "manual".to_string()
}



fn default_inventory_scale_bps() -> f64 {
    5.0
}

fn default_inventory_floor_frac() -> f64 {
    0.0
}

fn default_order_slice_frac() -> f64 {
    0.5
}

fn default_persist_sec() -> f64 {
    1.0
}

fn default_leg_slippage_bps() -> f64 {
    0.0
}

fn default_hedge_slippage_bps() -> f64 {
    20.0
}

fn default_cooldown_sec() -> f64 {
    10.0
}

fn default_max_price_diff_bps() -> f64 {
    crate::market::catalog::MarketCatalog::DEFAULT_MAX_PRICE_DIFF_BPS
}

/// Hard safety cap for permanent full-recording Auto mode (no eviction/rotation).
pub const MAX_AUTO_RECORDING_SYMBOLS: usize = 200;

fn default_auto_pool_size() -> usize {
    MAX_AUTO_RECORDING_SYMBOLS
}

fn default_auto_min_upper_bps() -> f64 {
    spread::premium::AUTO_MIN_UPPER_BPS
}

fn default_auto_min_lower_bps() -> f64 {
    spread::premium::AUTO_MIN_LOWER_BPS
}

/// Mean-reversion spread parameters (all bps unless noted).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct SpreadParams {
    pub midline_bps: f64,
    pub upper_bps: f64,
    pub lower_bps: f64,
    #[serde(default = "default_persist_sec")]
    pub persist_sec: f64,
    pub take_fraction: f64,
    #[serde(default)]
    pub fee_bps_a: f64,
    #[serde(default)]
    pub fee_bps_b: f64,

    /// Margin allocated per leg, in USD.
    #[serde(default)]
    pub margin_per_leg_usd: f64,
    /// Leverage for leg A (>= 1 in manual mode; 0 = auto max in auto mode).
    #[serde(default)]
    pub leverage_a: f64,
    /// Leverage for leg B (>= 1 in manual mode; 0 = auto max in auto mode).
    #[serde(default)]
    pub leverage_b: f64,
    /// Strategy 1 (`spread`) single-order opening/adding fraction of total position cap (`margin * eff_lev`), (0, 1], default 0.5.
    #[serde(default = "default_order_slice_frac")]
    pub order_slice_frac: f64,

    /// Consecutive order failures that auto-disable this strategy (0 = off).
    #[serde(default = "default_max_failures")]
    pub max_consecutive_failures: u32,
    /// Inventory skew max penalty (bps) added to opening/adding threshold at full cap.
    #[serde(default = "default_inventory_scale_bps")]
    pub inventory_scale_bps: f64,
    /// Utilization fraction above which inventory skew starts ramping (0..1).
    #[serde(default = "default_inventory_floor_frac")]
    pub inventory_floor_frac: f64,
    /// IOC slippage protection (bps) for entry/close legs (0 = auto-bounded by venue cancel speed).
    #[serde(default = "default_leg_slippage_bps")]
    pub leg_slippage_bps: f64,
    /// Starting slippage (bps) for orphan-leg rescue ladder.
    #[serde(default = "default_hedge_slippage_bps")]
    pub hedge_slippage_bps: f64,
    /// Auto-cooldown seconds after 3 consecutive misses or single-leg rescues (default 10s, 0 = off).
    #[serde(default = "default_cooldown_sec")]
    pub cooldown_sec: f64,
    /// Hard upper bound on cross-venue price deviation in bps (default 500 bps = 5%).
    /// Protects against mismatched contracts or abnormal quotes (e.g. $48 vs $143).
    #[serde(default = "default_max_price_diff_bps")]
    pub max_price_diff_bps: f64,
    /// Maximum common symbols recorded concurrently in Auto mode (default 200, clamped 1..=200).
    #[serde(default = "default_auto_pool_size")]
    pub auto_pool_size: usize,
    /// Auto-mode minimum upper p90 net space `upper_bps` (bps, 0 = pure auto-adaptive > 0.0).
    #[serde(default = "default_auto_min_upper_bps")]
    pub auto_min_upper_bps: f64,
    /// Auto-mode minimum lower p90 net space `lower_bps` (bps, 0 = pure auto-adaptive > 0.0).
    #[serde(default = "default_auto_min_lower_bps")]
    pub auto_min_lower_bps: f64,

    /// Runtime-only flag set when 24h calibration is drifting or unqualified while
    /// holding an existing position: blocks adding slices while keeping closes active.
    #[serde(skip)]
    pub close_only: bool,
    /// Runtime-only flag set in Auto mode when a held pair still has no valid rolling
    /// midline (pre-warmup): blocks signal-driven opens and closes against a fabricated
    /// `0.0` midline while keeping single-leg exposure anomaly rescue active.
    #[serde(skip)]
    pub midline_unready: bool,
}

impl Default for SpreadParams {
    fn default() -> Self {
        Self {
            midline_bps: 0.0,
            upper_bps: 0.0,
            lower_bps: 0.0,
            persist_sec: default_persist_sec(),
            take_fraction: 0.0,
            fee_bps_a: 0.0,
            fee_bps_b: 0.0,
            margin_per_leg_usd: 0.0,
            leverage_a: 0.0,
            leverage_b: 0.0,
            order_slice_frac: default_order_slice_frac(),
            max_consecutive_failures: default_max_failures(),
            inventory_scale_bps: default_inventory_scale_bps(),
            inventory_floor_frac: default_inventory_floor_frac(),
            leg_slippage_bps: default_leg_slippage_bps(),
            hedge_slippage_bps: default_hedge_slippage_bps(),
            cooldown_sec: default_cooldown_sec(),
            max_price_diff_bps: default_max_price_diff_bps(),
            auto_pool_size: default_auto_pool_size(),
            auto_min_upper_bps: default_auto_min_upper_bps(),
            auto_min_lower_bps: default_auto_min_lower_bps(),
            close_only: false,
            midline_unready: false,
        }
    }
}

impl SpreadParams {
    /// Strategy 1 (`spread`) effective single-order slice fraction in (0, 1], defaulting to 0.5.
    pub fn effective_order_slice_frac(&self) -> f64 {
        if self.order_slice_frac.is_finite()
            && self.order_slice_frac > 0.0
            && self.order_slice_frac <= 1.0
        {
            self.order_slice_frac
        } else {
            default_order_slice_frac()
        }
    }

    /// Strategy 1 (`spread`) total position notional cap per leg: `margin_per_leg_usd * min(lev_a, lev_b)`.
    pub fn spread_max_pos_usd(&self) -> f64 {
        let eff_lev = if self.leverage_b > 0.0 {
            self.leverage_a.min(self.leverage_b)
        } else {
            self.leverage_a
        };
        self.margin_per_leg_usd * eff_lev
    }

    /// Strategy 1 (`spread`) single-order opening/adding notional cap: `spread_max_pos_usd() * effective_order_slice_frac()`.
    pub fn spread_single_order_usd(&self) -> f64 {
        self.spread_max_pos_usd() * self.effective_order_slice_frac()
    }

    pub fn effective_fee_a(&self) -> f64 {
        self.fee_bps_a
    }

    pub fn effective_fee_b(&self) -> f64 {
        self.fee_bps_b
    }

    pub fn effective_max_price_diff_bps(&self) -> f64 {
        if self.max_price_diff_bps.is_finite() && self.max_price_diff_bps > 0.0 {
            self.max_price_diff_bps
        } else {
            crate::market::catalog::MarketCatalog::DEFAULT_MAX_PRICE_DIFF_BPS
        }
    }

    pub fn effective_auto_pool_size(&self) -> usize {
        if self.auto_pool_size == 0 {
            MAX_AUTO_RECORDING_SYMBOLS
        } else {
            self.auto_pool_size.clamp(1, MAX_AUTO_RECORDING_SYMBOLS)
        }
    }

    pub fn effective_leg_slippage_bps(&self) -> f64 {
        if self.leg_slippage_bps.is_finite() && self.leg_slippage_bps > 0.0 {
            self.leg_slippage_bps
        } else {
            default_leg_slippage_bps()
        }
    }

    pub fn effective_hedge_slippage_bps(&self) -> f64 {
        if self.hedge_slippage_bps.is_finite() && self.hedge_slippage_bps > 0.0 {
            self.hedge_slippage_bps
        } else {
            default_hedge_slippage_bps()
        }
    }

    pub fn effective_auto_min_upper_bps(&self) -> f64 {
        if self.auto_min_upper_bps.is_finite() && self.auto_min_upper_bps > 0.0 {
            self.auto_min_upper_bps
        } else {
            default_auto_min_upper_bps()
        }
    }

    pub fn effective_auto_min_lower_bps(&self) -> f64 {
        if self.auto_min_lower_bps.is_finite() && self.auto_min_lower_bps > 0.0 {
            self.auto_min_lower_bps
        } else {
            default_auto_min_lower_bps()
        }
    }
}

/// One persisted strategy instance.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct StrategyInstance {
    pub id: String,
    #[serde(default)]
    pub pair_id: Option<String>,
    pub kind: String,
    /// `"manual"` (user picks legs) | `"auto"` (runner picks top ranked common symbol).
    #[serde(default = "default_mode")]
    pub mode: String,
    /// Locked base symbol in auto mode while holding a position.
    #[serde(default)]
    pub active_symbol: Option<String>,
    pub leg_a: LegRef,
    pub leg_b: LegRef,
    pub params: SpreadParams,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotation_params: Option<rotation::RotationParams>,
    pub enabled: bool,
    /// Record-only (calibration): sample the books, never order.
    /// `#[serde(default)]` keeps old saved configs readable.
    #[serde(default)]
    pub record_only: bool,
    pub created_at: i64,
}

impl StrategyInstance {
    /// Human-readable tag for console logs, e.g. `Arcus/Lighter QNT(#e4b1d5c1)`.
    pub fn display_tag(&self) -> String {
        let ex_a = crate::core::util::exchange_label(&self.leg_a.exchange_id);
        let ex_b = crate::core::util::exchange_label(&self.leg_b.exchange_id);
        let sym = self
            .active_symbol
            .as_deref()
            .filter(|v| !v.trim().is_empty())
            .or_else(|| {
                if self.mode == "auto" {
                    None
                } else {
                    let s = self.leg_a.symbol.trim();
                    if s.is_empty() { None } else { Some(s) }
                }
            });
        let label = match sym {
            Some(s) => format!("{ex_a}/{ex_b} {s}"),
            None => format!("{ex_a}/{ex_b}"),
        };
        crate::core::util::strategy_tag(&self.id, &label)
    }
}

/// What the frontend sends to save (create or replace) an instance.
/// `id: None` creates one; `Some` replaces the instance with that id
/// (or inserts it when it does not exist yet).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveStrategyInput {
    pub id: Option<String>,
    #[serde(default)]
    pub pair_id: Option<String>,
    pub kind: String,
    #[serde(default = "default_mode")]
    pub mode: String,
    pub leg_a: LegRef,
    pub leg_b: LegRef,
    pub params: SpreadParams,
    pub enabled: bool,
    /// Record-only (calibration): sample the books, never order.
    #[serde(default)]
    pub record_only: bool,
}

/// The save result: the stored instance, plus the midline warning
/// when it applies (a warning, not an error — the save succeeds).
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveStrategyResult {
    pub instance: StrategyInstance,
    pub warning: Option<String>,
}

/// Runtime stats for one instance (memory only, restart resets).
/// `last_skip` is the last round-skip reason, kept so the runner logs
/// a skip only when the reason changes; it is never sent to the frontend.
/// Live telemetry for an active `费率对冲轮换` (`rotation`) strategy position,
/// populated in-memory by the rotation runner (and hydrated from persisted
/// `RotationState` on cold start / pause) so `交易 → 持仓` displays native
/// funding/corridor metrics without extra network calls.
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct RotationLiveSummary {
    pub phase: String,
    pub accrued_funding_usd: f64,
    #[cfg_attr(test, ts(type = "number | null"))]
    pub opened_at_ms: Option<i64>,
    pub net_apr_pct: Option<f64>,
    #[cfg_attr(test, ts(type = "number | null"))]
    pub next_funding_time_ms: Option<i64>,
    pub rate_a_1h_bps: Option<f64>,
    pub rate_b_1h_bps: Option<f64>,
    pub corridor_lower_px: Option<f64>,
    pub corridor_upper_px: Option<f64>,
}

/// Live telemetry snapshot for `spread` strategies (strictly parallel to `RotationLiveSummary`).
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct SpreadLiveSummary {
    pub phase: String,
    pub midline_bps: Option<f64>,
    pub upper_bps: Option<f64>,
    pub lower_bps: Option<f64>,
    pub close_only: bool,
}

#[derive(Clone, Debug, Default)]
pub struct StrategyStats {
    pub last_eval_ms: Option<i64>,
    pub last_error: Option<String>,
    pub last_skip: Option<String>,
    pub consecutive_failures: u32,
    pub status_phase: Option<String>,
    pub status_note: Option<String>,
    /// Last timestamp (ms) when `[监控中]` heartbeat log was emitted (60s cadence).
    pub last_ready_log_ms: Option<i64>,
    /// Live telemetry snapshot for `rotation` strategies while a position is open.
    pub rotation_live: Option<RotationLiveSummary>,
    /// Live telemetry snapshot for `spread` strategies with calibrated bands.
    pub spread_live: Option<SpreadLiveSummary>,
}

pub type StrategyStatsMap = Arc<Mutex<HashMap<String, StrategyStats>>>;

/// One instance as the Strategy page sees it: the persisted fields
/// plus the runtime stats and the order count (orders whose origin is
/// `strategy:<id>`).
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct StrategyView {
    pub id: String,
    #[serde(default)]
    pub pair_id: Option<String>,
    pub kind: String,
    pub mode: String,
    pub active_symbol: Option<String>,
    pub leg_a: LegRef,
    pub leg_b: LegRef,
    pub params: SpreadParams,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotation_params: Option<rotation::RotationParams>,
    pub enabled: bool,
    pub record_only: bool,
    #[cfg_attr(test, ts(type = "number"))]
    pub created_at: i64,
    #[cfg_attr(test, ts(type = "number | null"))]
    pub last_eval_ms: Option<i64>,
    pub last_error: Option<String>,
    pub status_phase: String,
    pub status_note: Option<String>,
    pub orders_placed: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotation_live: Option<RotationLiveSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spread_live: Option<SpreadLiveSummary>,
    #[serde(default = "default_true")]
    pub pnl_valid: bool,
    #[serde(default)]
    pub unreconciled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fee_drift_warning: Option<String>,
}

pub(super) const SETTINGS_KEY: &str = "strategies";

/// Process-level mutex serializing all read-modify-write operations on the
/// `settings(key="strategies")` JSON blob to prevent concurrent Lost Updates.
static STRATEGY_CFG_LOCK: std::sync::OnceLock<Mutex<()>> = std::sync::OnceLock::new();

pub(crate) fn strategy_cfg_lock() -> std::sync::MutexGuard<'static, ()> {
    STRATEGY_CFG_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

/// Pure reconciliation of `(active_symbol, leg_a.symbol, leg_b.symbol)` when
/// saving/editing a strategy (B1):
/// - `mode == "manual"`: `active_symbol` is always `None`.
/// - `mode == "auto"`: preserves `(prev.active_symbol, prev.leg_a.symbol, prev.leg_b.symbol)`
///   ONLY when editing an existing `auto` strategy whose exchanges and accounts
///   did not change and whose prior lock was valid; otherwise clears all three
///   so `active_symbol.is_some()` never coexists with empty leg symbols.
pub fn reconcile_saved_leg_symbols(
    prev: Option<&StrategyInstance>,
    mode: &str,
    leg_a: &mut LegRef,
    leg_b: &mut LegRef,
) -> Option<String> {
    if mode != "auto" {
        return None;
    }
    if let Some(p) = prev {
        let same_legs = p.mode == "auto"
            && p.leg_a.exchange_id == leg_a.exchange_id
            && p.leg_a.account_id == leg_a.account_id
            && p.leg_b.exchange_id == leg_b.exchange_id
            && p.leg_b.account_id == leg_b.account_id;
        if same_legs
            && p.active_symbol.is_some()
            && !p.leg_a.symbol.is_empty()
            && !p.leg_b.symbol.is_empty()
        {
            let both_empty = leg_a.symbol.is_empty() && leg_b.symbol.is_empty();
            let both_match = leg_a.symbol.eq_ignore_ascii_case(&p.leg_a.symbol)
                && leg_b.symbol.eq_ignore_ascii_case(&p.leg_b.symbol);
            if both_empty || both_match {
                leg_a.symbol = p.leg_a.symbol.clone();
                leg_b.symbol = p.leg_b.symbol.clone();
                return p.active_symbol.clone();
            }
        }
    }
    leg_a.symbol.clear();
    leg_b.symbol.clear();
    None
}

/// All persisted instances (empty when nothing was saved yet).
pub fn load_strategies(db: &DataEngine) -> Result<Vec<StrategyInstance>, String> {
    let _guard = strategy_cfg_lock();
    load_strategies_unlocked(db)
}

pub(crate) fn load_strategies_unlocked(db: &DataEngine) -> Result<Vec<StrategyInstance>, String> {
    match db.get_setting(SETTINGS_KEY)? {
        None => Ok(Vec::new()),
        Some(raw) => {
            serde_json::from_str(&raw).map_err(|e| format!("策略配置损坏，无法解析：{e}"))
        }
    }
}

pub(crate) fn store_strategies(db: &DataEngine, list: &[StrategyInstance]) -> Result<(), String> {
    let raw = serde_json::to_string(list).map_err(|e| format!("策略配置序列化失败：{e}"))?;
    db.set_setting(SETTINGS_KEY, &raw)
}

pub fn validate_params(p: &SpreadParams, kind: &str, mode: &str) -> Result<(), String> {
    for (v, name) in [
        (p.midline_bps, "中线"),
        (p.upper_bps, "上轨"),
        (p.lower_bps, "下轨"),
        (p.persist_sec, "持续秒数"),
        (p.take_fraction, "吃深度比例"),
        (p.fee_bps_a, "A 腿费率"),
        (p.fee_bps_b, "B 腿费率"),
        (p.margin_per_leg_usd, "每腿保证金"),
        (p.leverage_a, "A 腿杠杆"),
        (p.leverage_b, "B 腿杠杆"),
        (p.order_slice_frac, "单笔比例"),
        (p.inventory_scale_bps, "加仓步进"),
        (p.inventory_floor_frac, "偏移起点"),
        (p.leg_slippage_bps, "滑点保护"),
        (p.hedge_slippage_bps, "补平滑点"),
        (p.cooldown_sec, "冷却时间"),
        (p.max_price_diff_bps, "最大价差保护"),
        (p.auto_min_upper_bps, "上轨门槛"),
        (p.auto_min_lower_bps, "下轨门槛"),
    ] {
        if !v.is_finite() {
            return Err(format!("{name} 必须是有限数值"));
        }
    }
    if !(0.0..=10_000.0).contains(&p.max_price_diff_bps) {
        return Err("最大价差保护必须在 0 ~ 10000 bps 之间".to_string());
    }
    if p.upper_bps < 0.0 {
        return Err("上轨不能小于 0".to_string());
    }
    if p.lower_bps < 0.0 {
        return Err("下轨不能小于 0".to_string());
    }
    if p.persist_sec < 0.0 {
        return Err("持续秒数不能小于 0".to_string());
    }
    if !(p.take_fraction > 0.0 && p.take_fraction <= 1.0) {
        return Err("吃深度比例必须大于 0 且不超过 1".to_string());
    }
    if p.fee_bps_a < 0.0 || p.fee_bps_b < 0.0 {
        return Err("费率不能小于 0".to_string());
    }
    if p.margin_per_leg_usd <= 0.0 {
        return Err("每腿保证金必须大于 0".to_string());
    }
    // N31 + Manual auto-max: 0/0 means auto bilateral max leverage `min(levA_max, levB_max)`.
    let both_auto_max = p.leverage_a == 0.0 && p.leverage_b == 0.0;
    if mode != "auto" && !both_auto_max && (p.leverage_a < 1.0 || p.leverage_b < 1.0) {
        return Err("杠杆必须大于等于 1（或双腿为 0 自动双边最大杠杆）".to_string());
    }
    if kind == "spread" && !(p.order_slice_frac > 0.0 && p.order_slice_frac <= 1.0) {
        return Err("单笔比例必须大于 0 且不超过 1".to_string());
    }
    if p.inventory_scale_bps < 0.0 {
        return Err("加仓步进不能小于 0".to_string());
    }
    if !(0.0..=1.0).contains(&p.inventory_floor_frac) {
        return Err("偏移起点必须在 0 到 1 之间".to_string());
    }
    if !(0.0..=1_000.0).contains(&p.leg_slippage_bps)
        || !(0.0..=1_000.0).contains(&p.hedge_slippage_bps)
    {
        return Err("滑点保护必须在 0 ~ 1000 bps 之间".to_string());
    }
    if !(0.0..=3_600.0).contains(&p.cooldown_sec) {
        return Err("冷却时间必须在 0 ~ 3600 秒之间".to_string());
    }
    if p.auto_min_upper_bps < 0.0 {
        return Err("上轨门槛不能小于 0".to_string());
    }
    if p.auto_min_lower_bps < 0.0 {
        return Err("下轨门槛不能小于 0".to_string());
    }
    if p.auto_pool_size > MAX_AUTO_RECORDING_SYMBOLS {
        return Err(format!("标的池上限不能超过 {MAX_AUTO_RECORDING_SYMBOLS}"));
    }
    Ok(())
}

pub(crate) fn validate_legs_public(
    sync: &SyncManager,
    db: &DataEngine,
    a: &LegRef,
    b: &LegRef,
) -> Result<(), String> {
    validate_legs(sync, db, a, b)
}

pub(crate) fn assign_strategy_pair_ids_locked(
    db: &DataEngine,
    updates: &[(String, String)],
) -> Result<(), String> {
    if updates.is_empty() {
        return Ok(());
    }
    let mut list = load_strategies_unlocked(db)?;
    let mut changed = false;
    for (sid, pid) in updates {
        if let Some(slot) = list.iter_mut().find(|s| &s.id == sid) {
            if slot.pair_id.as_deref() != Some(pid.as_str()) {
                slot.pair_id = Some(pid.clone());
                changed = true;
            }
        }
    }
    if changed {
        store_strategies(db, &list)?;
        runtime::invalidate_strategy_cache(db);
    }
    Ok(())
}

fn validate_legs(
    sync: &SyncManager,
    db: &DataEngine,
    a: &LegRef,
    b: &LegRef,
) -> Result<(), String> {
    if a.account_id == b.account_id {
        return Err("两条腿不能是同一个账户".to_string());
    }
    for (leg, name) in [(a, "A"), (b, "B")] {
        let Some(venue) = crate::venues::all()
            .iter()
            .find(|v| v.id() == leg.exchange_id.as_str())
        else {
            return Err(format!("{name} 腿：未知交易所 {}", leg.exchange_id));
        };
        if !venue.capabilities().trading {
            return Err(format!("{name} 腿：{} 暂不支持下单", venue.display_name()));
        }
        let row = db
            .get_account(&leg.account_id)?
            .ok_or_else(|| format!("{name} 腿：账户不存在"))?;
        if row.exchange_id != leg.exchange_id {
            return Err(format!("{name} 腿：账户的交易所与腿不符"));
        }
        if !sync.is_running(&leg.account_id) {
            return Err(format!("{name} 腿：账户未连接，请先在账户中心连接"));
        }
    }
    Ok(())
}

/// Enforce per-AB-pair account exclusivity:
/// - Two different AB pairs may NOT share any account.
/// - Inside the SAME canonical AB account pair, multiple sub-strategies CAN
///   coexist (coordinated by the Pull-Based Pair Arbiter & Position Lease),
///   with at most 1 sub-strategy per `kind`.
pub fn check_strategy_account_conflict(
    existing: &[StrategyInstance],
    target: &StrategyInstance,
) -> Result<(), String> {
    let target_pair_key = pairs::canonical_pair_key(&target.leg_a.account_id, &target.leg_b.account_id);
    let target_legs = [
        (&target.leg_a.account_id, "A 腿"),
        (&target.leg_b.account_id, "B 腿"),
    ];
    for other in existing {
        if other.id == target.id {
            continue;
        }
        let other_pair_key = pairs::canonical_pair_key(&other.leg_a.account_id, &other.leg_b.account_id);
        if !target.leg_a.account_id.is_empty()
            && !target.leg_b.account_id.is_empty()
            && target_pair_key == other_pair_key
        {
            if other.kind == target.kind {
                return Err(format!(
                    "账户冲突：同一 AB 腿策略组已存在相同类型的策略（{}）",
                    other.display_tag()
                ));
            }
            // Different strategy kind inside the same AB pair container is allowed.
            continue;
        }
        let other_accounts = [&other.leg_a.account_id, &other.leg_b.account_id];
        for (acc, leg_name) in &target_legs {
            if acc.is_empty() {
                continue;
            }
            if other_accounts.contains(acc) {
                return Err(format!(
                    "账户冲突：{leg_name}账户已被其他策略（{}）占用，每个账户只能参加一个策略组",
                    other.display_tag()
                ));
            }
        }
    }
    Ok(())
}


/// When editing an existing strategy whose legs changed and no other strategy
/// remains in its previous AB-leg pair, clean up the now-empty previous pair so
/// the leg swap is not blocked by its own orphaned container.
/// Pure read-only lookup: if editing `new_inst` moves it off its previous AB pair
/// and no other strategy remains on that previous pair, return the orphaned old pair's ID
/// (if present in SQLite) WITHOUT mutating SQLite yet. The actual delete + target validation
/// runs atomically inside `pairs::rebind_or_ensure_pair_for_legs_locked`.
fn find_orphaned_prev_pair_id_locked(
    db: &DataEngine,
    list: &[StrategyInstance],
    prev: Option<&StrategyInstance>,
    new_inst: &StrategyInstance,
) -> Result<Option<String>, String> {
    let Some(prev) = prev else {
        return Ok(None);
    };
    let prev_key = pairs::canonical_pair_key(&prev.leg_a.account_id, &prev.leg_b.account_id);
    let new_key = pairs::canonical_pair_key(&new_inst.leg_a.account_id, &new_inst.leg_b.account_id);
    if prev_key == new_key {
        return Ok(None);
    }
    let has_other_child = list.iter().any(|s| {
        if s.id == new_inst.id {
            return false;
        }
        if let (Some(p1), Some(p2)) = (prev.pair_id.as_deref(), s.pair_id.as_deref()) {
            if p1 == p2 {
                return true;
            }
        }
        pairs::canonical_pair_key(&s.leg_a.account_id, &s.leg_b.account_id) == prev_key
    });
    if has_other_child {
        return Ok(None);
    }
    let existing_pairs = pairs::load_pairs_cached(db)?;
    let old_id = existing_pairs
        .iter()
        .find(|p| prev.pair_id.as_deref() == Some(p.id.as_str()) || p.pair_key() == prev_key)
        .map(|p| p.id.clone());
    Ok(old_id)
}

/// Resolve native per-leg symbols and catalog step sizes for `verify_confirmed_flat`.
/// For `rotation`, prefers persisted `rotation_state.leg_a_symbol`/`leg_b_symbol` so
/// cross-venue native names (`BTC-USD`, `io:NVDA`, `NVDA/USDG`, `rhSPY/USDC`, `NVDA-USD.P`)
/// are always matched accurately alongside base-symbol fallback.
pub(crate) fn resolve_flat_check_symbols_and_steps(
    db: &DataEngine,
    catalog: &MarketCatalog,
    inst: &StrategyInstance,
    fallback_sym: &str,
) -> (String, String, f64, f64) {
    let (rot_a, rot_b) = if inst.kind == "rotation" {
        let st = rotation::store::load_rotation_state(db, &inst.id);
        (st.leg_a_symbol, st.leg_b_symbol)
    } else {
        (None, None)
    };
    let raw_a = rot_a
        .filter(|s| !s.trim().is_empty())
        .or_else(|| (!inst.leg_a.symbol.trim().is_empty()).then(|| inst.leg_a.symbol.clone()))
        .or_else(|| inst.active_symbol.clone().filter(|s| !s.trim().is_empty()))
        .unwrap_or_else(|| fallback_sym.to_string());
    let raw_b = rot_b
        .filter(|s| !s.trim().is_empty())
        .or_else(|| (!inst.leg_b.symbol.trim().is_empty()).then(|| inst.leg_b.symbol.clone()))
        .or_else(|| inst.active_symbol.clone().filter(|s| !s.trim().is_empty()))
        .unwrap_or_else(|| fallback_sym.to_string());
    let resolve_leg = |ex: &str, raw: &str| -> (String, f64) {
        if raw.trim().is_empty() {
            return (String::new(), 0.0);
        }
        let norm = crate::core::symbol::normalize_base_symbol(raw);
        let sym = if let Some(i) = catalog.get_exact(ex, raw) {
            i.symbol
        } else if let Some(native) = common::lookup_venue_native_symbol(catalog, ex, &norm) {
            native
        } else if let Some(prefix) = crate::venues::by_id(ex).and_then(|v| v.symbol_prefix()) {
            let trimmed = norm.trim();
            if trimmed.to_ascii_lowercase().starts_with(&prefix.to_ascii_lowercase()) {
                trimmed.to_string()
            } else {
                format!("{prefix}{trimmed}")
            }
        } else {
            raw.trim().to_string()
        };
        let step = catalog
            .get_exact(ex, &sym)
            .and_then(|i| i.step_size)
            .filter(|s| s.is_finite() && *s > 0.0)
            .unwrap_or(0.0);
        (sym, step)
    };
    let (sym_a, step_a) = resolve_leg(&inst.leg_a.exchange_id, &raw_a);
    let (sym_b, step_b) = resolve_leg(&inst.leg_b.exchange_id, &raw_b);
    (sym_a, sym_b, step_a, step_b)
}

pub fn save_strategy(
    db: &DataEngine,
    sync: &SyncManager,
    input: SaveStrategyInput,
) -> Result<SaveStrategyResult, String> {
    let mode = if input.mode.is_empty() {
        "manual".to_string()
    } else {
        input.mode.clone()
    };
    if mode != "manual" && mode != "auto" {
        return Err(format!("未知策略模式：{mode}（仅支持 manual 或 auto）"));
    }
    let mut params = input.params;
    if mode == "auto" {
        params.leverage_a = 0.0;
        params.leverage_b = 0.0;
    }
    match input.kind.as_str() {
        "spread" => validate_params(&params, "spread", &mode)?,
        other => return Err(format!("未知策略类型：{other}")),
    }
    if mode == "manual"
        && (input.leg_a.symbol.trim().is_empty() || input.leg_b.symbol.trim().is_empty())
    {
        return Err("手动模式必须选择双腿标的".to_string());
    }
    validate_legs(sync, db, &input.leg_a, &input.leg_b)?;
    let _cfg_guard = strategy_cfg_lock();
    let mut list = load_strategies_unlocked(db)?;
    let now = now_ms();
    let mut leg_a = input.leg_a;
    let mut leg_b = input.leg_b;
    let (id, created_at, active_symbol) = match &input.id {
        Some(id) if !id.is_empty() => {
            let prev = list.iter().find(|s| &s.id == id);
            if let Some(p) = prev {
                if p.kind != input.kind {
                    return Err("不能通过此接口修改策略类型".to_string());
                }
            }
            let reconciled_active = reconcile_saved_leg_symbols(prev, &mode, &mut leg_a, &mut leg_b);
            (
                id.clone(),
                prev.map(|s| s.created_at).unwrap_or(now),
                reconciled_active,
            )
        }
        _ => {
            let reconciled_active = reconcile_saved_leg_symbols(None, &mode, &mut leg_a, &mut leg_b);
            (uuid::Uuid::new_v4().to_string(), now, reconciled_active)
        }
    };
    let warning = None;
    if db.get_account(&leg_a.account_id)?.is_none() {
        return Err("A 腿账户不存在或已被删除".to_string());
    }
    if db.get_account(&leg_b.account_id)?.is_none() {
        return Err("B 腿账户不存在或已被删除".to_string());
    }
    let mut instance = StrategyInstance {
        id,
        pair_id: None,
        kind: input.kind,
        mode,
        active_symbol,
        leg_a,
        leg_b,
        params,
        rotation_params: None,
        enabled: input.enabled,
        record_only: input.record_only,
        created_at,
    };
    check_strategy_account_conflict(&list, &instance)?;
    let prev_snapshot = list.iter().find(|s| s.id == instance.id).cloned();
    let orphan_prev_pair_id =
        find_orphaned_prev_pair_id_locked(db, &list, prev_snapshot.as_ref(), &instance)?;
    let resolved_pair_id = pairs::rebind_or_ensure_pair_for_legs_locked(
        db,
        input.pair_id.as_deref(),
        &instance.leg_a,
        &instance.leg_b,
        input.enabled,
        orphan_prev_pair_id.as_deref(),
    )?;
    instance.pair_id = Some(resolved_pair_id);
    match list.iter_mut().find(|s| s.id == instance.id) {
        Some(slot) => *slot = instance.clone(),
        None => list.push(instance.clone()),
    }
    store_strategies(db, &list)?;
    Ok(SaveStrategyResult { instance, warning })
}

pub fn save_rotation_strategy(
    db: &DataEngine,
    sync: &SyncManager,
    input: rotation::SaveRotationStrategyInput,
) -> Result<SaveStrategyResult, String> {
    input.params.validate()?;
    validate_legs(sync, db, &input.leg_a, &input.leg_b)?;
    let _cfg_guard = strategy_cfg_lock();
    let mut list = load_strategies_unlocked(db)?;
    let now = now_ms();
    let mut leg_a = input.leg_a;
    let mut leg_b = input.leg_b;
    let mode = "auto".to_string();
    let (id, created_at, active_symbol) = match &input.id {
        Some(id) if !id.is_empty() => {
            let prev = list.iter().find(|s| &s.id == id);
            if let Some(p) = prev {
                if p.kind != "rotation" {
                    return Err("不能通过此接口修改策略类型".to_string());
                }
            }
            let reconciled_active = reconcile_saved_leg_symbols(prev, &mode, &mut leg_a, &mut leg_b);
            (
                id.clone(),
                prev.map(|s| s.created_at).unwrap_or(now),
                reconciled_active,
            )
        }
        _ => {
            let reconciled_active = reconcile_saved_leg_symbols(None, &mode, &mut leg_a, &mut leg_b);
            (uuid::Uuid::new_v4().to_string(), now, reconciled_active)
        }
    };
    if db.get_account(&leg_a.account_id)?.is_none() {
        return Err("A 腿账户不存在或已被删除".to_string());
    }
    if db.get_account(&leg_b.account_id)?.is_none() {
        return Err("B 腿账户不存在或已被删除".to_string());
    }
    let mut instance = StrategyInstance {
        id,
        pair_id: None,
        kind: "rotation".to_string(),
        mode,
        active_symbol,
        leg_a,
        leg_b,
        params: SpreadParams::default(),
        rotation_params: Some(input.params),
        enabled: input.enabled,
        record_only: input.record_only,
        created_at,
    };
    check_strategy_account_conflict(&list, &instance)?;
    let prev_snapshot = list.iter().find(|s| s.id == instance.id).cloned();
    let orphan_prev_pair_id =
        find_orphaned_prev_pair_id_locked(db, &list, prev_snapshot.as_ref(), &instance)?;
    let resolved_pair_id = pairs::rebind_or_ensure_pair_for_legs_locked(
        db,
        input.pair_id.as_deref(),
        &instance.leg_a,
        &instance.leg_b,
        input.enabled,
        orphan_prev_pair_id.as_deref(),
    )?;
    instance.pair_id = Some(resolved_pair_id);
    match list.iter_mut().find(|s| s.id == instance.id) {
        Some(slot) => *slot = instance.clone(),
        None => list.push(instance.clone()),
    }
    store_strategies(db, &list)?;
    Ok(SaveStrategyResult {
        instance,
        warning: None,
    })
}

/// Residual net position for a strategy instance, if either leg exceeds one
/// step: the warn text for the disable path, or `None` when both legs are flat.
/// The caller logs it — disabling never auto-closes.
pub fn residual_position_warn(
    sync: &SyncManager,
    catalog: &MarketCatalog,
    inst: &StrategyInstance,
) -> Option<String> {
    residual_position_warn_inner(
        sync,
        catalog,
        inst,
        &inst.leg_a.symbol,
        &inst.leg_b.symbol,
    )
}

/// Like [`residual_position_warn`], but for `kind == "rotation"` resolves
/// venue-native leg symbols from persisted `RotationState` before checking live positions.
pub fn residual_position_warn_with_db(
    db: &DataEngine,
    sync: &SyncManager,
    catalog: &MarketCatalog,
    inst: &StrategyInstance,
) -> Option<String> {
    let (mut sym_a, mut sym_b) = (inst.leg_a.symbol.clone(), inst.leg_b.symbol.clone());
    if inst.kind == "rotation" {
        let rot = crate::strategy::rotation::store::load_rotation_state(db, &inst.id);
        let base_sym = rot
            .active_symbol
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                inst.active_symbol
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            });
        let pick = |persisted: Option<&str>, configured: &str| -> String {
            persisted
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .or_else(|| {
                    let s = configured.trim();
                    (!s.is_empty()).then(|| s.to_string())
                })
                .or_else(|| base_sym.map(str::to_string))
                .unwrap_or_default()
        };
        sym_a = pick(rot.leg_a_symbol.as_deref(), &inst.leg_a.symbol);
        sym_b = pick(rot.leg_b_symbol.as_deref(), &inst.leg_b.symbol);
    }
    residual_position_warn_inner(sync, catalog, inst, &sym_a, &sym_b)
}

fn residual_position_warn_inner(
    sync: &SyncManager,
    catalog: &MarketCatalog,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
) -> Option<String> {
    if sym_a.is_empty() && sym_b.is_empty() {
        return None;
    }
    let live_states = sync.live_states();
    let signed = |account_id: &str, symbol: &str| -> f64 {
        if symbol.is_empty() {
            return 0.0;
        }
        live_states
            .iter()
            .find(|s| s.account_id == account_id)
            .map(|live| {
                live.positions
                    .iter()
                    .filter(|p| p.symbol.eq_ignore_ascii_case(symbol))
                    .map(|p| if p.side == "short" { -p.qty } else { p.qty })
                    .sum()
            })
            .unwrap_or(0.0)
    };
    let pos_a = signed(&inst.leg_a.account_id, sym_a);
    let pos_b = signed(&inst.leg_b.account_id, sym_b);
    let step_a = catalog
        .get_exact(&inst.leg_a.exchange_id, sym_a)
        .and_then(|r| r.step_size)
        .unwrap_or(0.0);
    let step_b = catalog
        .get_exact(&inst.leg_b.exchange_id, sym_b)
        .and_then(|r| r.step_size)
        .unwrap_or(0.0);
    let open_a = !crate::core::precision::is_order_flat(pos_a, step_a);
    let open_b = !crate::core::precision::is_order_flat(pos_b, step_b);
    if open_a || open_b {
        let label = if inst.kind == "rotation" { "费率轮换" } else { "价差回归" };
        let sym = inst
            .active_symbol
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(if !sym_a.is_empty() { sym_a } else { sym_b });
        Some(format!(
            "{label}停止时仍有未平仓位：{sym}（A {} / B {}），请在交易页平仓",
            crate::core::util::fmt_num(pos_a),
            crate::core::util::fmt_num(pos_b)
        ))
    } else {
        None
    }
}

/// Persist the locked active symbol for an auto-mode strategy.
pub fn update_active_symbol(
    db: &DataEngine,
    id: &str,
    active_symbol: Option<String>,
    leg_a_symbol: Option<String>,
    leg_b_symbol: Option<String>,
) -> Result<(), String> {
    let _cfg_guard = strategy_cfg_lock();
    let mut list = load_strategies_unlocked(db)?;
    let Some(slot) = list.iter_mut().find(|s| s.id == id) else {
        return Ok(());
    };
    let mut changed = false;
    let clearing_auto = active_symbol.is_none() && slot.mode == "auto";
    if slot.active_symbol != active_symbol {
        slot.active_symbol = active_symbol;
        changed = true;
    }
    match leg_a_symbol {
        Some(sa) => {
            if slot.leg_a.symbol != sa {
                slot.leg_a.symbol = sa;
                changed = true;
            }
        }
        None if clearing_auto && !slot.leg_a.symbol.is_empty() => {
            slot.leg_a.symbol.clear();
            changed = true;
        }
        None => {}
    }
    match leg_b_symbol {
        Some(sb) => {
            if slot.leg_b.symbol != sb {
                slot.leg_b.symbol = sb;
                changed = true;
            }
        }
        None if clearing_auto && !slot.leg_b.symbol.is_empty() => {
            slot.leg_b.symbol.clear();
            changed = true;
        }
        None => {}
    }
    if changed {
        store_strategies(db, &list)?;
    }
    Ok(())
}

/// Return the display tag of the first strategy (enabled or disabled) that
/// references `account_id`, or `None` if the account is unreferenced.
/// Propagates DB/deserialization errors so callers fail closed.
pub(crate) fn strategy_referencing_account_unlocked(
    db: &DataEngine,
    account_id: &str,
) -> Result<Option<String>, String> {
    let list = load_strategies_unlocked(db)?;
    Ok(list
        .iter()
        .find(|s| s.leg_a.account_id == account_id || s.leg_b.account_id == account_id)
        .map(|s| s.display_tag()))
}

pub fn strategy_referencing_account(
    db: &DataEngine,
    account_id: &str,
) -> Result<Option<String>, String> {
    let strategies = load_strategies(db)?;
    if let Some(tag) = strategies
        .iter()
        .find(|s| s.leg_a.account_id == account_id || s.leg_b.account_id == account_id)
        .map(|s| s.display_tag())
    {
        return Ok(Some(tag));
    }
    pairs::pair_referencing_account(db, account_id)
}

/// Startup I4 guard: scan enabled strategies in creation order; if two
/// persisted strategies share an account (e.g. legacy or manually edited DB),
/// keep the earlier one enabled, disable the conflicting one(s), and log a
/// warning. Returns the number of conflicting strategies disabled.
pub fn enforce_startup_account_exclusivity(
    db: &DataEngine,
    bus: &crate::bus::EventBus,
) -> usize {
    let _cfg_guard = strategy_cfg_lock();
    let Ok(mut list) = load_strategies_unlocked(db) else {
        return 0;
    };
    let mut order: Vec<usize> = (0..list.len()).filter(|&i| list[i].enabled).collect();
    order.sort_by(|&a, &b| {
        list[a]
            .created_at
            .cmp(&list[b].created_at)
            .then_with(|| list[a].id.cmp(&list[b].id))
    });
    let mut claimed_pair_for_acc: HashMap<String, String> = HashMap::new();
    let mut claimed_pair_kinds: std::collections::HashSet<(String, String)> =
        std::collections::HashSet::new();
    let mut disabled = 0usize;
    for idx in order {
        let a = list[idx].leg_a.account_id.clone();
        let b = list[idx].leg_b.account_id.clone();
        let pkey = pairs::canonical_pair_key(&a, &b);
        let kind = list[idx].kind.clone();
        let acc_conflict = (!a.is_empty()
            && claimed_pair_for_acc
                .get(&a)
                .is_some_and(|existing| existing != &pkey))
            || (!b.is_empty()
                && claimed_pair_for_acc
                    .get(&b)
                    .is_some_and(|existing| existing != &pkey));
        let dup_kind = claimed_pair_kinds.contains(&(pkey.clone(), kind.clone()));
        if acc_conflict || dup_kind {
            list[idx].enabled = false;
            disabled += 1;
            bus.log(
                "warn",
                "策略",
                format!(
                    "启动校验检测到账户冲突，已自动停用策略 {}（每账户仅允许参与一个策略组，且同组同类型策略唯一）",
                    list[idx].display_tag()
                ),
            );
        } else {
            if !a.is_empty() {
                claimed_pair_for_acc.insert(a, pkey.clone());
            }
            if !b.is_empty() {
                claimed_pair_for_acc.insert(b, pkey.clone());
            }
            claimed_pair_kinds.insert((pkey, kind));
        }
    }
    if disabled > 0 {
        if let Err(e) = store_strategies(db, &list) {
            tracing::error!("[strategy] enforce_startup_account_exclusivity persist failed: {e}");
        }
    }
    disabled
}

/// Disable all enabled strategy instances in SQLite without releasing streams
/// yet (so callers can drain in-flight rounds before unsubscribing). Returns
/// the IDs of all newly disabled strategies.
pub fn disable_all_strategies_db_only(db: &DataEngine) -> Result<Vec<String>, String> {
    let _cfg_guard = strategy_cfg_lock();
    let mut list = load_strategies_unlocked(db)?;
    let mut ids = Vec::new();
    for inst in &mut list {
        if inst.enabled {
            inst.enabled = false;
            ids.push(inst.id.clone());
        }
    }
    if !ids.is_empty() {
        store_strategies(db, &list)?;
    }
    Ok(ids)
}

/// Flip one instance's enabled flag (what the runner's disable path
/// and the page's启停 button both call).
pub fn set_strategy_enabled(
    db: &DataEngine,
    id: &str,
    enabled: bool,
) -> Result<StrategyInstance, String> {
    let _cfg_guard = strategy_cfg_lock();
    let mut list = load_strategies_unlocked(db)?;
    let Some(mut candidate) = list.iter().find(|s| s.id == id).cloned() else {
        return Err(format!("策略不存在：{id}"));
    };
    candidate.enabled = enabled;
    if enabled {
        check_strategy_account_conflict(&list, &candidate)?;
    }
    let Some(slot) = list.iter_mut().find(|s| s.id == id) else {
        return Err(format!("策略不存在：{id}"));
    };
    slot.enabled = enabled;
    let out = slot.clone();
    store_strategies(db, &list)?;
    // Manual re-enable clears a stale unreconciled_pnl latch once the operator has reviewed the strategy.
    if enabled && out.kind == "rotation" {
        let mut rs = crate::strategy::rotation::store::load_rotation_state(db, id);
        if rs.unreconciled_pnl {
            rs.unreconciled_pnl = false;
            if let Err(e) = crate::strategy::rotation::store::save_rotation_state(
                db,
                id,
                &rs,
                out.record_only,
                crate::core::util::now_ms(),
            ) {
                tracing::warn!("[strategy] clear unreconciled_pnl save failed for {id}: {e}");
            }
        }
    }
    Ok(out)
}

/// Delete one instance (F4.5): remove it from settings, release its
/// legs' pinned streams, and log one line. A deleted instance never
/// trades again; positions and protection orders already on the
/// exchange are unaffected — they belong to the exchange, not the
/// instance. No batch delete, no soft delete.
pub fn delete_strategy(
    db: &DataEngine,
    streams: &RealtimeEngine,
    id: &str,
) -> Result<StrategyInstance, String> {
    delete_strategy_with_canceled(db, streams, id, 0)
}

pub fn delete_strategy_with_canceled(
    db: &DataEngine,
    streams: &RealtimeEngine,
    id: &str,
    canceled: usize,
) -> Result<StrategyInstance, String> {
    let _cfg_guard = strategy_cfg_lock();
    let mut list = load_strategies_unlocked(db)?;
    let Some(pos) = list.iter().position(|s| s.id == id) else {
        return Err(format!("策略不存在：{id}"));
    };
    let removed = list.remove(pos);
    store_strategies(db, &list)?;
    streams.release_all_for(&format!("strategy:{id}"), "策略已删除");
    let msg = if canceled > 0 {
        format!(
            "[策略删除] {}（撤销在途委托 {canceled} 笔）",
            removed.display_tag()
        )
    } else {
        format!("[策略删除] {}", removed.display_tag())
    };
    streams.log("info", "策略", msg);
    Ok(removed)
}

/// Instances with their runtime stats, for the Strategy page. The
/// order count is read from the order store by origin, so it stays
/// exact even when the runner restarts mid-session.
pub fn list_strategy_views(
    db: &DataEngine,
    orders: &OrderStore,
    stats: &StrategyStatsMap,
) -> Result<Vec<StrategyView>, String> {
    // P7: use cached strategies + zero-clone origin counts instead of cloning all 500 orders.
    let list = runtime::cached_strategies(db)?;
    let counts = orders.counts_by_origin();
    // Snapshot runtime stats and drop the Mutex guard BEFORE any SQLite I/O.
    let stats_snap: HashMap<String, StrategyStats> = {
        let guard = stats.lock().unwrap_or_else(|e| e.into_inner());
        list.iter()
            .filter_map(|s| guard.get(&s.id).cloned().map(|st| (s.id.clone(), st)))
            .collect()
    };
    Ok(list
        .into_iter()
        .map(|s| {
            let origin = format!("strategy:{}", s.id);
            let orders_placed = counts.get(&origin).copied().unwrap_or(0);
            let st = stats_snap.get(&s.id);
            let persisted_rot = if s.kind == "rotation" {
                Some(rotation::store::load_rotation_state(db, &s.id))
            } else {
                None
            };
            let (pnl_valid, unreconciled, fee_drift_warning) = match persisted_rot.as_ref() {
                Some(p) => (!p.unreconciled_pnl, p.unreconciled_pnl, p.fee_drift_warning.clone()),
                None => (true, false, None),
            };
            let rotation_live = if s.kind == "rotation" {
                st.and_then(|x| x.rotation_live.clone()).or_else(|| {
                    let persisted = persisted_rot.as_ref()?;
                    let is_flat_phase = matches!(
                        persisted.phase,
                        rotation::state_machine::RotationPhase::Idle
                            | rotation::state_machine::RotationPhase::Cooldown
                    );
                    if !is_flat_phase
                        || persisted.active_symbol.is_some()
                        || persisted.accrued_funding_usd.abs() > 1e-9
                    {
                        Some(RotationLiveSummary {
                            phase: match persisted.phase {
                                rotation::state_machine::RotationPhase::Idle
                                | rotation::state_machine::RotationPhase::Cooldown => "monitoring",
                                rotation::state_machine::RotationPhase::Opening
                                | rotation::state_machine::RotationPhase::Closing => "trading",
                                rotation::state_machine::RotationPhase::Holding => "holding",
                                rotation::state_machine::RotationPhase::Reconciling => "reconciling",
                                rotation::state_machine::RotationPhase::Paused => "paused",
                            }
                            .to_string(),
                            accrued_funding_usd: persisted.accrued_funding_usd,
                            opened_at_ms: persisted.opened_at_ms,
                            net_apr_pct: None,
                            next_funding_time_ms: None,
                            rate_a_1h_bps: None,
                            rate_b_1h_bps: None,
                            corridor_lower_px: None,
                            corridor_upper_px: None,
                        })
                    } else {
                        None
                    }
                })
            } else {
                None
            };
            let spread_live = if s.kind == "spread" {
                st.and_then(|x| x.spread_live.clone())
            } else {
                None
            };
            StrategyView {
                id: s.id.clone(),
                pair_id: s.pair_id.clone(),
                kind: s.kind.clone(),
                mode: s.mode.clone(),
                active_symbol: s.active_symbol.clone(),
                leg_a: s.leg_a.clone(),
                leg_b: s.leg_b.clone(),
                params: s.params.clone(),
                rotation_params: s.rotation_params.clone(),
                enabled: s.enabled,
                record_only: s.record_only,
                created_at: s.created_at,
                last_eval_ms: st.and_then(|x| x.last_eval_ms),
                last_error: st.and_then(|x| x.last_error.clone()),
                status_phase: {
                    let live_phase = st.and_then(|x| x.status_phase.clone());
                    if !s.enabled {
                        let is_critical_or_holding = matches!(
                            live_phase.as_deref(),
                            Some("holding" | "trading" | "rescuing" | "reconciling" | "paused")
                        );
                        if is_critical_or_holding {
                            live_phase.unwrap_or_else(|| "holding".to_string())
                        } else if s.active_symbol.as_deref().is_some_and(|x| !x.trim().is_empty()) {
                            "holding".to_string()
                        } else {
                            "disabled".to_string()
                        }
                    } else {
                        live_phase.unwrap_or_else(|| "monitoring".to_string())
                    }
                },
                status_note: st.and_then(|x| x.status_note.clone()),
                orders_placed,
                rotation_live,
                spread_live,
                pnl_valid,
                unreconciled,
                fee_drift_warning,
            }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::EventBus;

    fn connected_sync(db: &DataEngine) -> Arc<SyncManager> {
        let sync = Arc::new(SyncManager::new());
        for (id, exchange) in [("acc-a", "hyperliquid"), ("acc-b", "entropy")] {
            db.insert_account(&testkit::account_row(id, exchange))
                .expect("insert account");
            sync.insert(
                id.to_string(),
                Arc::new(testkit::FakeStrategyAdapter::new(exchange)),
            );
        }
        sync
    }

    #[test]
    fn save_round_trips_and_generates_id() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        let saved = save_strategy(&db, &sync, testkit::input()).expect("save");
        assert!(!saved.instance.id.is_empty());
        assert!(saved.warning.is_none());
        assert_eq!(saved.instance.kind, "spread");
        assert!(saved.instance.enabled);
        let list = load_strategies(&db).expect("load");
        assert_eq!(list.len(), 1);
        assert_eq!(list[0], saved.instance);
        // Saving the same id again replaces, never duplicates.
        let mut again = testkit::input();
        again.id = Some(saved.instance.id.clone());
        again.params.upper_bps = 25.0;
        let resaved = save_strategy(&db, &sync, again).expect("resave");
        assert_eq!(resaved.instance.id, saved.instance.id);
        assert_eq!(resaved.instance.params.upper_bps, 25.0);
        assert_eq!(load_strategies(&db).unwrap().len(), 1);
    }

    #[test]
    fn save_rejects_bad_params() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        // One mutation per illegal parameter (fn pointers so the
        // cases share one type).
        type ParamCase = (fn(&mut SpreadParams), &'static str);
        let cases: [ParamCase; 10] = [
            (|p: &mut SpreadParams| p.upper_bps = -1.0, "upper -1"),
            (|p: &mut SpreadParams| p.lower_bps = -1.0, "lower -1"),
            (|p: &mut SpreadParams| p.persist_sec = -1.0, "persist -1"),
            (|p: &mut SpreadParams| p.take_fraction = 0.0, "take 0"),
            (|p: &mut SpreadParams| p.take_fraction = 1.5, "take 1.5"),
            (|p: &mut SpreadParams| p.fee_bps_a = -1.0, "fee -1"),

            (
                |p: &mut SpreadParams| p.margin_per_leg_usd = 0.0,
                "margin 0",
            ),
            (|p: &mut SpreadParams| p.leverage_a = 0.5, "lev A 0.5"),
            (|p: &mut SpreadParams| p.leverage_b = 0.0, "lev B 0"),
            (|p: &mut SpreadParams| p.order_slice_frac = 0.0, "order_slice_frac 0"),

        ];
        for (mutate, why) in cases {
            let mut input = testkit::input();
            mutate(&mut input.params);
            assert!(save_strategy(&db, &sync, input).is_err(), "{why}");
        }
        // take_fraction == 1, persist_sec == 0, and 0/0 bands (24h auto-calibrated) are legal.
        let mut ok = testkit::input();
        ok.params.take_fraction = 1.0;
        ok.params.persist_sec = 0.0;
        ok.params.upper_bps = 0.0;
        ok.params.lower_bps = 0.0;
        assert!(save_strategy(&db, &sync, ok).is_ok());
    }

    #[test]
    fn save_accepts_lighter_leg_and_rejects_unconnected_account() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        // Lighter supports trading now (enabled by user order
        // 2026-11-28), so a Lighter leg is accepted.
        db.insert_account(&testkit::account_row("acc-li", "lighter"))
            .expect("insert lighter");
        sync.insert(
            "acc-li".to_string(),
            Arc::new(testkit::FakeStrategyAdapter::new("lighter")),
        );
        let mut input = testkit::input();
        input.leg_b.account_id = "acc-li".to_string();
        input.leg_b.exchange_id = "lighter".to_string();
        assert!(save_strategy(&db, &sync, input).is_ok());
        // An account row with no running adapter is not connected.
        db.insert_account(&testkit::account_row("acc-off", "entropy"))
            .expect("insert off");
        let mut input = testkit::input();
        input.leg_b.account_id = "acc-off".to_string();
        let err = save_strategy(&db, &sync, input).unwrap_err();
        assert!(err.contains("未连接"), "{err}");
        // Same account on both legs is rejected.
        let mut input = testkit::input();
        input.leg_b.account_id = "acc-a".to_string();
        input.leg_b.exchange_id = "hyperliquid".to_string();
        assert!(save_strategy(&db, &sync, input).is_err());
        // Unknown kind is rejected.
        let mut input = testkit::input();
        input.kind = "grid".to_string();
        assert!(save_strategy(&db, &sync, input).is_err());
    }

    #[test]
    fn enable_toggle_and_views_count_strategy_orders() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        let saved = save_strategy(&db, &sync, testkit::input()).expect("save");
        let id = saved.instance.id.clone();
        let orders = Arc::new(OrderStore::new());
        let stats: StrategyStatsMap = Arc::new(Mutex::new(HashMap::new()));
        let views = list_strategy_views(&db, &orders, &stats).expect("views");
        assert_eq!(views.len(), 1);
        assert_eq!(views[0].orders_placed, 0);
        assert!(views[0].last_eval_ms.is_none());
        // One manual order does not count; one strategy order does.
        use crate::core::types::{OrderInfo, OrderStatus};
        let mut manual = OrderInfo {
            order_id: "1".to_string(),
            client_order_id: "0xmanual".to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-a".to_string(),
            symbol: "BTC".to_string(),
            side: "sell".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Open,
            price: Some(90000.0),
            quantity: 0.01,
            filled_quantity: 0.0,
            remaining_quantity: 0.01,
            average_fill_price: None,
            error: None,
            trigger_px: None,
            tpsl: None,
            origin: "manual".to_string(),
            created_at: 0,
            updated_at: 0,
            reduce_only: false,
            is_position_tpsl: false,
        };
        orders.insert(manual.clone());
        manual.client_order_id = "0xstrat".to_string();
        manual.origin = format!("strategy:{id}");
        orders.insert(manual);
        let views = list_strategy_views(&db, &orders, &stats).expect("views");
        assert_eq!(views[0].orders_placed, 1);
        // Disable, then re-enable.
        let off = set_strategy_enabled(&db, &id, false).expect("disable");
        assert!(!off.enabled);
        assert!(!load_strategies(&db).unwrap()[0].enabled);
        assert!(
            set_strategy_enabled(&db, &id, true)
                .expect("enable")
                .enabled
        );
        assert!(set_strategy_enabled(&db, "no-such-id", true).is_err());
    }

    /// F4.5: deleting removes the instance, releases its pinned legs
    /// (a leg still on ui keeps its stream), logs one release line per
    /// leg plus one delete line; an unknown id errors, never panics.
    #[tokio::test]
    async fn delete_strategy_releases_legs_and_logs_once() {
        let (db, _dir) = testkit::temp_db();
        let bus = EventBus::new(32);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog, None));
        let input = testkit::input();
        let inst = StrategyInstance {
            id: "strat-del".to_string(),
            pair_id: None,
            kind: input.kind,
            mode: "manual".to_string(),
            active_symbol: None,
            leg_a: input.leg_a,
            leg_b: input.leg_b,
            params: testkit::params(),
            rotation_params: None,
            enabled: true,
            record_only: false,
            created_at: 0,
        };
        store_strategies(&db, &[inst]).expect("store");
        let leg_a: (String, String) = ("hyperliquid".to_string(), "BTC".to_string());
        let leg_b: (String, String) = ("entropy".to_string(), "io:BTC".to_string());
        streams.ensure_wanted_for("strategy:strat-del", vec![leg_a.clone()]);
        streams.ensure_wanted_for("strategy:strat-del", vec![leg_b.clone()]);
        // The A leg is also on the Data page: its stream must survive.
        streams.ensure_wanted_for("page:data", vec![leg_a.clone()]);
        let removed = delete_strategy(&db, &streams, "strat-del").expect("delete");
        assert_eq!(removed.id, "strat-del");
        assert!(load_strategies(&db).unwrap().is_empty());
        assert!(!streams.is_wanted(&leg_b), "released leg is gone");
        assert!(streams.is_wanted(&leg_a), "ui leg survives the delete");
        let logs = bus.snapshot_logs();
        let msgs: Vec<String> = logs.iter().map(|l| l.message.clone()).collect();
        assert_eq!(
            logs.iter()
                .filter(|l| l.level == "debug" && l.message == "[行情退订] Entropy io:BTC（原因：策略已删除）")
                .count(),
            1,
            "only truly unsubscribed leg logs release at debug with exact reason: {msgs:?}"
        );
        assert_eq!(
            logs.iter()
                .filter(|l| l.level == "info" && l.message.starts_with("[策略删除]") && l.message.contains("#strat-del"))
                .count(),
            1,
            "delete logs one info line with display_tag: {msgs:?}"
        );
        let err = delete_strategy(&db, &streams, "no-such-id").unwrap_err();
        assert!(err.contains("策略不存在"), "{err}");
    }

    /// Total position cap per leg = margin * min(leverage_a, leverage_b).
    #[test]
    fn notional_derivation_margin_times_effective_leverage() {
        let mut p = testkit::params();
        p.margin_per_leg_usd = 100.0;
        p.leverage_a = 10.0;
        p.leverage_b = 5.0;
        assert!((p.spread_max_pos_usd() - 500.0).abs() < 1e-12);
    }

    #[tokio::test]
    async fn disable_all_strategies_disables_and_releases_streams() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        for (id, exchange) in [("acc-c", "hyperliquid"), ("acc-d", "entropy")] {
            db.insert_account(&testkit::account_row(id, exchange))
                .expect("insert account");
            sync.insert(
                id.to_string(),
                Arc::new(testkit::FakeStrategyAdapter::new(exchange)),
            );
        }
        save_strategy(&db, &sync, testkit::input()).unwrap();
        let mut second = testkit::input();
        second.leg_a.account_id = "acc-c".to_string();
        second.leg_b.account_id = "acc-d".to_string();
        second.leg_a.symbol = "ETH".to_string();
        second.leg_b.symbol = "io:ETH".to_string();
        save_strategy(&db, &sync, second).unwrap();
        let disabled = disable_all_strategies_db_only(&db).unwrap().len();
        assert_eq!(disabled, 2);
        assert!(load_strategies(&db).unwrap().iter().all(|s| !s.enabled));
    }

    #[test]
    fn startup_exclusivity_disables_later_conflicting_strategy() {
        let (db, _dir) = testkit::temp_db();
        let bus = EventBus::new(16);
        let raw = r#"[
            {"id":"s-early","kind":"spread","mode":"manual","legA":{"accountId":"acc-a","exchangeId":"hyperliquid","symbol":"BTC"},"legB":{"accountId":"acc-b","exchangeId":"entropy","symbol":"io:BTC"},"params":{"midlineBps":0,"upperBps":10,"lowerBps":10,"persistSec":0,"takeFraction":1,"marginPerLegUsd":100,"leverageA":2,"leverageB":2,"feeBpsA":0,"feeBpsB":0},"enabled":true,"recordOnly":false,"createdAt":100},
            {"id":"s-late","kind":"spread","mode":"manual","legA":{"accountId":"acc-a","exchangeId":"hyperliquid","symbol":"ETH"},"legB":{"accountId":"acc-c","exchangeId":"entropy","symbol":"io:ETH"},"params":{"midlineBps":0,"upperBps":10,"lowerBps":10,"persistSec":0,"takeFraction":1,"marginPerLegUsd":100,"leverageA":2,"leverageB":2,"feeBpsA":0,"feeBpsB":0},"enabled":true,"recordOnly":false,"createdAt":200}
        ]"#;
        db.set_setting(SETTINGS_KEY, raw).expect("seed");
        let disabled = enforce_startup_account_exclusivity(&db, &bus);
        assert_eq!(disabled, 1);
        let list = load_strategies(&db).expect("load");
        assert!(list.iter().find(|s| s.id == "s-early").unwrap().enabled);
        assert!(!list.iter().find(|s| s.id == "s-late").unwrap().enabled);
    }

    #[tokio::test]
    async fn rejects_account_already_used_by_another_strategy() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        let saved = save_strategy(&db, &sync, testkit::input()).unwrap();

        // Even with a different symbol and disabled state, sharing any account is rejected.
        let mut second = testkit::input();
        second.enabled = false;
        second.leg_a.symbol = "ETH".to_string();
        second.leg_b.symbol = "io:ETH".to_string();
        let err = save_strategy(&db, &sync, second).unwrap_err();
        assert!(err.contains("账户冲突"), "unexpected error: {err}");

        // Updating the same strategy in place is allowed.
        let mut edit_self = testkit::input();
        edit_self.id = Some(saved.instance.id);
        assert!(save_strategy(&db, &sync, edit_self).is_ok());
    }

    #[test]
    fn manual_and_auto_modes_allow_zero_upper_and_lower_bands() {
        let mut p = testkit::params();
        p.upper_bps = 0.0;
        p.lower_bps = 0.0;
        p.leverage_a = 0.0;
        p.leverage_b = 0.0;
        assert!(validate_params(&p, "spread", "auto").is_ok());
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;
        assert!(validate_params(&p, "spread", "manual").is_ok());
        p.upper_bps = -1.0;
        assert!(validate_params(&p, "spread", "manual").is_err());
    }

    #[test]
    fn auto_display_tag_hides_stale_leg_symbol_when_flat() {
        let inst = StrategyInstance {
            id: "ec436f42-0000-0000-0000-000000000000".to_string(),
            pair_id: None,
            kind: "spread".to_string(),
            mode: "auto".to_string(),
            active_symbol: None,
            leg_a: LegRef {
                account_id: "a".to_string(),
                exchange_id: "arcus".to_string(),
                symbol: "ZEC-USD".to_string(),
            },
            leg_b: LegRef {
                account_id: "b".to_string(),
                exchange_id: "lighter".to_string(),
                symbol: "ZEC".to_string(),
            },
            params: testkit::params(),
            rotation_params: None,
            enabled: true,
            record_only: false,
            created_at: 0,
        };
        let tag = inst.display_tag();
        assert!(!tag.contains("ZEC"), "flat auto tag must not leak stale symbol: {tag}");
        assert!(tag.contains("Arcus/Lighter"), "got {tag}");
    }

}


#[cfg(test)]
mod prop_tests {
    use std::sync::Arc;

    use proptest::prelude::*;

    use super::{
        check_strategy_account_conflict, load_strategies, reconcile_saved_leg_symbols,
        residual_position_warn, save_strategy, set_strategy_enabled, strategy_referencing_account,
        testkit, update_active_symbol, LegRef, SaveStrategyInput, StrategyInstance,
        MAX_AUTO_RECORDING_SYMBOLS,
    };
    use crate::core::precision::is_order_flat;
    use crate::core::types::LivePosition;
    use crate::core::util::now_ms;

    #[derive(Clone, Debug)]
    enum AutoEditOp {
        LockAutoSymbol(String),
        EditSameExWithEmptyLegs,
        EditSameExWithExplicitLegs(String),
        EditDiffEx,
        EditDiffAccount,
        SwitchManual(String),
        SwitchAuto,
    }

    fn op_arb() -> impl Strategy<Value = AutoEditOp> {
        prop_oneof![
            prop_oneof![Just("BTC".to_string()), Just("ETH".to_string()), Just("SOL".to_string())]
                .prop_map(AutoEditOp::LockAutoSymbol),
            Just(AutoEditOp::EditSameExWithEmptyLegs),
            prop_oneof![Just("ARB".to_string()), Just("OP".to_string())]
                .prop_map(AutoEditOp::EditSameExWithExplicitLegs),
            Just(AutoEditOp::EditDiffEx),
            Just(AutoEditOp::EditDiffAccount),
            prop_oneof![Just("BTC".to_string()), Just("ETH".to_string())]
                .prop_map(AutoEditOp::SwitchManual),
            Just(AutoEditOp::SwitchAuto),
        ]
    }

    struct MkInstSpec<'a> {
        id: &'a str,
        mode: &'a str,
        enabled: bool,
        active_symbol: Option<&'a str>,
        acc_a: &'a str,
        sym_a: &'a str,
        acc_b: &'a str,
        sym_b: &'a str,
    }

    fn mk_inst(s: MkInstSpec<'_>) -> StrategyInstance {
        StrategyInstance {
            id: s.id.to_string(),
            pair_id: None,
            kind: "spread".to_string(),
            mode: s.mode.to_string(),
            active_symbol: s.active_symbol.map(|v| v.to_string()),
            leg_a: LegRef {
                account_id: s.acc_a.to_string(),
                exchange_id: "hyperliquid".to_string(),
                symbol: s.sym_a.to_string(),
            },
            leg_b: LegRef {
                account_id: s.acc_b.to_string(),
                exchange_id: "entropy".to_string(),
                symbol: s.sym_b.to_string(),
            },
            params: testkit::params(),
            rotation_params: None,
            enabled: s.enabled,
            record_only: false,
            created_at: 0,
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn p_i4_account_conflict_detection(
            other_enabled in any::<bool>(),
            target_enabled in any::<bool>(),
            other_auto in any::<bool>(),
            target_auto in any::<bool>(),
            share_leg_a in any::<bool>(),
            share_leg_b in any::<bool>(),
        ) {
            let other_acc_a = if share_leg_a { "acc-1" } else { "acc-3" };
            let other_acc_b = if share_leg_b { "acc-2" } else { "acc-4" };
            let other = mk_inst(MkInstSpec {
                id: "s-other",
                mode: if other_auto { "auto" } else { "manual" },
                enabled: other_enabled,
                active_symbol: None,
                acc_a: other_acc_a,
                sym_a: "ETH",
                acc_b: other_acc_b,
                sym_b: "io:ETH",
            });
            let target = mk_inst(MkInstSpec {
                id: "s-target",
                mode: if target_auto { "auto" } else { "manual" },
                enabled: target_enabled,
                active_symbol: None,
                acc_a: "acc-1",
                sym_a: "BTC",
                acc_b: "acc-2",
                sym_b: "io:BTC",
            });

            let res = check_strategy_account_conflict(&[other, target.clone()], &target);
            prop_assert_eq!(res.is_err(), share_leg_a || share_leg_b);
        }

        #[test]
        fn p7_01_auto_edit_preserves_or_clears_active_symbol_consistently(
            ops in prop::collection::vec(op_arb(), 1..30)
        ) {
            let mut inst = mk_inst(MkInstSpec {
                id: "s-auto",
                mode: "auto",
                enabled: true,
                active_symbol: None,
                acc_a: "acc-a",
                sym_a: "",
                acc_b: "acc-b",
                sym_b: "",
            });

            for op in ops {
                match op {
                    AutoEditOp::LockAutoSymbol(sym) => {
                        if inst.mode == "auto" {
                            inst.active_symbol = Some(sym.clone());
                            inst.leg_a.symbol = sym.clone();
                            inst.leg_b.symbol = sym;
                        }
                    }
                    AutoEditOp::EditSameExWithEmptyLegs => {
                        let mut leg_a = LegRef { symbol: String::new(), ..inst.leg_a.clone() };
                        let mut leg_b = LegRef { symbol: String::new(), ..inst.leg_b.clone() };
                        let prev_active = inst.active_symbol.clone();
                        let next_active = reconcile_saved_leg_symbols(Some(&inst), "auto", &mut leg_a, &mut leg_b);
                        if inst.mode == "auto" && prev_active.is_some() {
                            prop_assert_eq!(next_active.clone(), prev_active);
                            prop_assert!(!leg_a.symbol.is_empty());
                            prop_assert!(!leg_b.symbol.is_empty());
                        }
                        inst.mode = "auto".into();
                        inst.active_symbol = next_active;
                        inst.leg_a = leg_a;
                        inst.leg_b = leg_b;
                    }
                    AutoEditOp::EditSameExWithExplicitLegs(sym) => {
                        let mut leg_a = LegRef { symbol: sym.clone(), ..inst.leg_a.clone() };
                        let mut leg_b = LegRef { symbol: sym, ..inst.leg_b.clone() };
                        let next_active = reconcile_saved_leg_symbols(Some(&inst), "auto", &mut leg_a, &mut leg_b);
                        inst.mode = "auto".into();
                        inst.active_symbol = next_active;
                        inst.leg_a = leg_a;
                        inst.leg_b = leg_b;
                    }
                    AutoEditOp::EditDiffEx => {
                        let next_ex = if inst.leg_a.exchange_id == "lighter" {
                            "hyperliquid"
                        } else {
                            "lighter"
                        };
                        let mut leg_a = LegRef {
                            exchange_id: next_ex.into(),
                            symbol: String::new(),
                            ..inst.leg_a.clone()
                        };
                        let mut leg_b = LegRef { symbol: String::new(), ..inst.leg_b.clone() };
                        let next_active = reconcile_saved_leg_symbols(Some(&inst), "auto", &mut leg_a, &mut leg_b);
                        prop_assert!(next_active.is_none());
                        prop_assert!(leg_a.symbol.is_empty());
                        prop_assert!(leg_b.symbol.is_empty());
                        inst.mode = "auto".into();
                        inst.active_symbol = next_active;
                        inst.leg_a = leg_a;
                        inst.leg_b = leg_b;
                    }
                    AutoEditOp::EditDiffAccount => {
                        let next_acc = if inst.leg_a.account_id == "acc-a-2" {
                            "acc-a"
                        } else {
                            "acc-a-2"
                        };
                        let mut leg_a = LegRef {
                            account_id: next_acc.into(),
                            symbol: String::new(),
                            ..inst.leg_a.clone()
                        };
                        let mut leg_b = LegRef { symbol: String::new(), ..inst.leg_b.clone() };
                        let next_active = reconcile_saved_leg_symbols(Some(&inst), "auto", &mut leg_a, &mut leg_b);
                        prop_assert!(next_active.is_none());
                        inst.mode = "auto".into();
                        inst.active_symbol = next_active;
                        inst.leg_a = leg_a;
                        inst.leg_b = leg_b;
                    }
                    AutoEditOp::SwitchManual(sym) => {
                        let mut leg_a = LegRef { symbol: sym.clone(), ..inst.leg_a.clone() };
                        let mut leg_b = LegRef { symbol: sym, ..inst.leg_b.clone() };
                        let next_active = reconcile_saved_leg_symbols(Some(&inst), "manual", &mut leg_a, &mut leg_b);
                        prop_assert!(next_active.is_none());
                        inst.mode = "manual".into();
                        inst.active_symbol = next_active;
                        inst.leg_a = leg_a;
                        inst.leg_b = leg_b;
                    }
                    AutoEditOp::SwitchAuto => {
                        let mut leg_a = LegRef { symbol: String::new(), ..inst.leg_a.clone() };
                        let mut leg_b = LegRef { symbol: String::new(), ..inst.leg_b.clone() };
                        let next_active = reconcile_saved_leg_symbols(Some(&inst), "auto", &mut leg_a, &mut leg_b);
                        inst.mode = "auto".into();
                        inst.active_symbol = next_active;
                        inst.leg_a = leg_a;
                        inst.leg_b = leg_b;
                    }
                }

                if inst.mode == "auto" && inst.active_symbol.is_some() {
                    prop_assert!(!inst.leg_a.symbol.is_empty());
                    prop_assert!(!inst.leg_b.symbol.is_empty());
                }
                if inst.mode == "manual" {
                    prop_assert!(inst.active_symbol.is_none());
                }
            }
        }

        #[test]
        fn p7_10_residual_position_warn_covers_both_kinds_and_hedged_legs(
            pos_a in -1.0f64..1.0f64,
            pos_b in -1.0f64..1.0f64,
        ) {
            let now = now_ms();
            let env = testkit::pair_env(now, testkit::input());
            let sym_a = env.instance.leg_a.symbol.clone();
            let sym_b = env.instance.leg_b.symbol.clone();
            let step_a = env.exec.catalog.get_exact("hyperliquid", &sym_a).and_then(|r| r.step_size).unwrap_or(0.0);
            let step_b = env.exec.catalog.get_exact("entropy", &sym_b).and_then(|r| r.step_size).unwrap_or(0.0);

            let mk_pos = |sym: &str, q: f64| -> Vec<LivePosition> {
                if q.abs() < 1e-12 {
                    vec![]
                } else {
                    vec![LivePosition {
                        symbol: sym.to_string(),
                        side: if q > 0.0 { "long" } else { "short" }.into(),
                        qty: q.abs(),
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                        liquidation_price: None,
                        margin_used: None,
                        is_isolated: None,
                        leverage: None,
                        cum_funding_usd: None,
                    }]
                }
            };
            {
                let map = env.exec.sync.live_map();
                let mut m = map.write().unwrap();
                m.insert("acc-a".into(), testkit::live_account("acc-a", "hyperliquid", mk_pos(&sym_a, pos_a), now));
                m.insert("acc-b".into(), testkit::live_account("acc-b", "entropy", mk_pos(&sym_b, pos_b), now));
            }

            let mut inst = env.instance.clone();
            inst.kind = "spread".into();
            let warn = residual_position_warn(&env.exec.sync, &env.exec.catalog, &inst);
            let expect_warn = !is_order_flat(pos_a, step_a) || !is_order_flat(pos_b, step_b);
            prop_assert_eq!(warn.is_some(), expect_warn);
        }

        #[test]
        fn p7_11_delete_account_blocked_while_referenced_by_any_strategy(
            enabled in prop::bool::ANY,
            is_auto in prop::bool::ANY,
            query_idx in 0usize..4usize,
        ) {
            let (db, _dir) = testkit::temp_db();
            let mut s = testkit::pair_env(now_ms(), testkit::input()).instance;
            s.id = "s-ref-1".into();
            s.enabled = enabled;
            s.mode = if is_auto { "auto" } else { "manual" }.into();
            s.leg_a.account_id = "acc-0".into();
            s.leg_b.account_id = "acc-1".into();
            let blob = serde_json::to_string(&vec![s]).unwrap();
            db.set_setting("strategies", &blob).unwrap();

            let target = format!("acc-{query_idx}");
            let blocked = strategy_referencing_account(&db, &target)
                .map_err(proptest::test_runner::TestCaseError::fail)?
                .is_some();
            prop_assert_eq!(blocked, query_idx == 0 || query_idx == 1);
        }
    }

    #[test]
    fn p7_02_concurrent_strategy_writes_no_lost_update() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let db = Arc::clone(&env.db);

        let mut seed = Vec::new();
        for i in 0..6 {
            seed.push(StrategyInstance {
                id: format!("strat-{i}"),
            pair_id: None,
                kind: "spread".into(),
                mode: "auto".into(),
                active_symbol: None,
                leg_a: LegRef {
                    exchange_id: "hyperliquid".into(),
                    account_id: format!("acc-a-{i}"),
                    symbol: String::new(),
                },
                leg_b: LegRef {
                    exchange_id: "entropy".into(),
                    account_id: format!("acc-b-{i}"),
                    symbol: String::new(),
                },
                params: testkit::input().params,
                rotation_params: None,
                enabled: false,
                record_only: false,
                created_at: 1000 + i as i64,
            });
        }
        db.set_setting("strategies", &serde_json::to_string(&seed).unwrap())
            .unwrap();

        let mut handles = Vec::new();
        for i in 0..6 {
            let db_c = Arc::clone(&db);
            handles.push(std::thread::spawn(move || {
                let id = format!("strat-{i}");
                let sym = format!("SYM{i}");
                for _ in 0..5 {
                    update_active_symbol(
                        &db_c,
                        &id,
                        Some(sym.clone()),
                        Some(sym.clone()),
                        Some(sym.clone()),
                    )
                    .unwrap();
                    set_strategy_enabled(&db_c, &id, true).unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let final_list = load_strategies(&db).unwrap();
        assert_eq!(final_list.len(), 6);
        for i in 0..6 {
            let id = format!("strat-{i}");
            let sym = format!("SYM{i}");
            let s = final_list.iter().find(|x| x.id == id).unwrap();
            assert!(s.enabled, "strategy {id} lost its enabled=true write");
            assert_eq!(s.active_symbol.as_deref(), Some(sym.as_str()));
            assert_eq!(s.leg_a.symbol, sym);
            assert_eq!(s.leg_b.symbol, sym);
        }
    }

    #[test]
    fn p7_06_backend_boundary_validations_reject_invalid_configs() {
        let now = now_ms();
        let env = testkit::pair_env(now, testkit::input());

        let mut bad_manual: SaveStrategyInput = testkit::input();
        bad_manual.id = None;
        bad_manual.mode = "manual".into();
        bad_manual.leg_a.symbol = "  ".into();
        let err = save_strategy(&env.db, &env.exec.sync, bad_manual).unwrap_err();
        assert!(err.contains("手动模式"), "unexpected error: {err}");

        let mut bad_pool: SaveStrategyInput = testkit::input();
        bad_pool.id = None;
        bad_pool.params.auto_pool_size = MAX_AUTO_RECORDING_SYMBOLS + 1;
        let err = save_strategy(&env.db, &env.exec.sync, bad_pool).unwrap_err();
        assert!(err.contains("标的池上限"), "unexpected error: {err}");
    }

    #[test]
    fn spread_params_defaults_and_update_active_symbol_clears_legs() {
        use crate::strategy::SpreadParams;
        let d = SpreadParams::default();
        assert!((d.persist_sec - 1.0).abs() < 1e-12);
        assert!((d.leg_slippage_bps - 0.0).abs() < 1e-12);
        assert!((d.hedge_slippage_bps - 20.0).abs() < 1e-12);
        assert!((d.effective_leg_slippage_bps() - 0.0).abs() < 1e-12);

        let parsed: SpreadParams = serde_json::from_str(
            r#"{"midlineBps":0,"upperBps":5,"lowerBps":5,"takeFraction":0.5}"#,
        )
        .expect("serde defaults");
        assert!((parsed.persist_sec - 1.0).abs() < 1e-12);
        assert!((parsed.leg_slippage_bps - 0.0).abs() < 1e-12);
        assert!((parsed.hedge_slippage_bps - 20.0).abs() < 1e-12);

        let now = now_ms();
        let env = testkit::pair_env(now, testkit::input());
        let mut auto_inst = env.instance.clone();
        auto_inst.id = "auto-clear-test".into();
        auto_inst.mode = "auto".into();
        auto_inst.active_symbol = Some("BTC".into());
        auto_inst.leg_a.symbol = "BTC".into();
        auto_inst.leg_b.symbol = "io:BTC".into();
        env.db
            .set_setting("strategies", &serde_json::to_string(&vec![auto_inst]).unwrap())
            .unwrap();

        update_active_symbol(
            &env.db,
            "auto-clear-test",
            None,
            Some(String::new()),
            Some(String::new()),
        )
        .unwrap();
        let reloaded = load_strategies(&env.db).unwrap();
        assert_eq!(reloaded[0].active_symbol, None);
        assert_eq!(reloaded[0].leg_a.symbol, "");
        assert_eq!(reloaded[0].leg_b.symbol, "");
    }

    #[test]
    fn residual_position_warn_matches_case_insensitively() {
        let now = now_ms();
        let env = testkit::pair_env(now, testkit::input());
        let mut inst = env.instance.clone();
        inst.leg_a.symbol = "btc-usd".into();
        inst.leg_b.symbol = "BTC-USD".into();
        {
            let map = env.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                inst.leg_a.account_id.clone(),
                crate::core::types::AccountLive {
                    account_id: inst.leg_a.account_id.clone(),
                    adapter_id: inst.leg_a.exchange_id.clone(),
                    wallet_key: None,
                    status: "connected".into(),
                    latency_ms: Some(10),
                    equity_usd: 1000.0,
                    available_usd: Some(1000.0),
                    pnl_usd: Some(0.0),
                    currency: "USD".into(),
                    positions: vec![crate::core::types::LivePosition {
                        symbol: "BTC-USD".into(),
                        side: "long".into(),
                        qty: 1.0,
                        entry_price: 100.0,
                        mark_price: 100.0,
                        unrealized_pnl: 0.0,
                        liquidation_price: None,
                        margin_used: None,
                        is_isolated: None,
                        leverage: None,
                        cum_funding_usd: None,
                    }],
                    error: None,
                    source: "ws".into(),
                    degraded: false,
                    ts: now,
                },
            );
        }
        let warn = residual_position_warn(&env.exec.sync, &env.exec.catalog, &inst);
        assert!(warn.is_some(), "case-insensitive symbol mismatch must still warn");
    }

    #[test]
    fn resolve_lease_and_flat_check_symbols_handle_scoped_and_quoted_native_symbols() {
        let env = crate::strategy::testkit::pair_env(1_700_000_000_000, crate::strategy::testkit::input());
        env.exec.catalog.replace_rows_for_bench(
            "hyperliquid",
            &[crate::core::market::Instrument {
                exchange_id: "hyperliquid".into(),
                symbol: "io:NVDA".into(),
                tick_size: Some(0.01),
                step_size: Some(0.05),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                maintenance_margin_fraction: None,
                funding_interval_h: Some(1.0),
                settlement_currency: "USD".into(),
                market_id: None,
                status: "active".into(),
                updated_at: 1_700_000_000_000,
            }],
        );
        env.exec.catalog.replace_rows_for_bench(
            "arcus",
            &[crate::core::market::Instrument {
                exchange_id: "arcus".into(),
                symbol: "NVDA-USD".into(),
                tick_size: Some(0.01),
                step_size: Some(0.1),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                maintenance_margin_fraction: None,
                funding_interval_h: Some(1.0),
                settlement_currency: "USD".into(),
                market_id: None,
                status: "active".into(),
                updated_at: 1_700_000_000_000,
            }],
        );
        let live_a = crate::core::types::AccountLive {
            account_id: "acc-a".into(),
            adapter_id: "hyperliquid".into(),
            wallet_key: None,
            status: "connected".into(),
            latency_ms: None,
            equity_usd: 1000.0,
            available_usd: Some(1000.0),
            pnl_usd: None,
            currency: "USD".into(),
            positions: vec![],
            error: None,
            source: "ws".into(),
            degraded: false,
            ts: 1_700_000_000_000,
        };
        let mut live_b = live_a.clone();
        live_b.account_id = "acc-b".into();
        live_b.adapter_id = "arcus".into();

        let (sa, sb, step_a, step_b) = crate::strategy::common::resolve_lease_symbols_and_steps_by_accounts(
            &env.exec.catalog,
            Some(&live_a),
            Some(&live_b),
            "io:NVDA",
        );
        assert_eq!(sa, "io:NVDA");
        assert_eq!(sb, "NVDA-USD");
        assert!((step_a - 0.05).abs() < 1e-9);
        assert!((step_b - 0.1).abs() < 1e-9);

        let mut inst = env.instance.clone();
        inst.leg_a.exchange_id = "hyperliquid".into();
        inst.leg_b.exchange_id = "arcus".into();
        inst.leg_a.symbol = "NVDA".into();
        inst.leg_b.symbol = "NVDA".into();
        let (fa, fb, fstep_a, fstep_b) =
            crate::strategy::resolve_flat_check_symbols_and_steps(&env.db, &env.exec.catalog, &inst, "NVDA");
        assert_eq!(fa, "io:NVDA");
        assert_eq!(fb, "NVDA-USD");
        assert!((fstep_a - 0.05).abs() < 1e-9);
        assert!((fstep_b - 0.1).abs() < 1e-9);
    }
}
