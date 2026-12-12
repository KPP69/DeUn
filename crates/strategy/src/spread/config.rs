//! Strategy configuration, live view DTOs, and validation.
//!
//! All wire structs serialize as `camelCase` to stay 100% compatible with the
//! DeUn frontend (`src/lib/types.ts`). Only `"spread"` (`manual` and `auto`
//! modes) is currently registered; unsupported strategy types are
//! automatically pruned on load.

use deun_core::LegRef;
use deun_market_data::MarketCatalog;
use serde::{Deserialize, Serialize};

/// Hard safety cap for concurrent symbols recorded in Auto mode.
pub const MAX_AUTO_RECORDING_SYMBOLS: usize = 200;
/// Default Auto-mode minimum upper p90 net space (bps).
pub const AUTO_MIN_UPPER_BPS: f64 = 4.0;
/// Default Auto-mode minimum lower p90 net space (bps).
pub const AUTO_MIN_LOWER_BPS: f64 = 4.0;

fn default_mode() -> String {
    "manual".to_string()
}
fn default_max_failures() -> u32 {
    3
}
fn default_order_slice_frac() -> f64 {
    0.5
}
fn default_inventory_scale_bps() -> f64 {
    5.0
}
fn default_inventory_floor_frac() -> f64 {
    0.0
}
fn default_leg_slippage_bps() -> f64 {
    20.0
}
fn default_hedge_slippage_bps() -> f64 {
    20.0
}
fn default_cooldown_sec() -> f64 {
    10.0
}
fn default_max_price_diff_bps() -> f64 {
    MarketCatalog::DEFAULT_MAX_PRICE_DIFF_BPS
}
fn default_auto_pool_size() -> usize {
    MAX_AUTO_RECORDING_SYMBOLS
}
fn default_auto_min_upper_bps() -> f64 {
    AUTO_MIN_UPPER_BPS
}
fn default_auto_min_lower_bps() -> f64 {
    AUTO_MIN_LOWER_BPS
}
fn default_pairs() -> f64 {
    1.0
}

/// Mean-reversion spread parameters (all bps unless noted).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SpreadParams {
    pub midline_bps: f64,
    pub upper_bps: f64,
    pub lower_bps: f64,
    pub persist_sec: f64,
    pub take_fraction: f64,
    /// Deserialization compatibility field for persisted SQLite snapshots (unused in active sizing).
    #[serde(default)]
    pub max_notional_usd: f64,
    #[serde(default)]
    pub fee_bps_a: f64,
    #[serde(default)]
    pub fee_bps_b: f64,

    /// Margin allocated per leg in USD.
    #[serde(default)]
    pub margin_per_leg_usd: f64,
    /// Leverage for leg A (`>= 1` in manual mode; `0` = auto max in auto mode).
    #[serde(default)]
    pub leverage_a: f64,
    /// Leverage for leg B (`>= 1` in manual mode; `0` = auto max in auto mode).
    #[serde(default)]
    pub leverage_b: f64,
    /// Deserialization compatibility field for persisted SQLite snapshots (always 1).
    #[serde(default = "default_pairs")]
    pub pairs: f64,
    /// Single-order opening/adding fraction of total cap (`(0, 1]`, default 0.5).
    #[serde(default = "default_order_slice_frac")]
    pub order_slice_frac: f64,

    /// Auto-disable this strategy after N consecutive order failures (`0` = off).
    #[serde(default = "default_max_failures")]
    pub max_consecutive_failures: u32,
    #[serde(default = "default_inventory_scale_bps")]
    pub inventory_scale_bps: f64,
    #[serde(default = "default_inventory_floor_frac")]
    pub inventory_floor_frac: f64,
    #[serde(default = "default_leg_slippage_bps")]
    pub leg_slippage_bps: f64,
    #[serde(default = "default_hedge_slippage_bps")]
    pub hedge_slippage_bps: f64,
    #[serde(default = "default_cooldown_sec")]
    pub cooldown_sec: f64,
    #[serde(default = "default_max_price_diff_bps")]
    pub max_price_diff_bps: f64,
    #[serde(default = "default_auto_pool_size")]
    pub auto_pool_size: usize,
    #[serde(default = "default_auto_min_upper_bps")]
    pub auto_min_upper_bps: f64,
    #[serde(default = "default_auto_min_lower_bps")]
    pub auto_min_lower_bps: f64,
}

impl Default for SpreadParams {
    fn default() -> Self {
        Self {
            midline_bps: 0.0,
            upper_bps: 10.0,
            lower_bps: 10.0,
            persist_sec: 0.3,
            take_fraction: 0.5,
            max_notional_usd: 5000.0,
            fee_bps_a: 0.0,
            fee_bps_b: 0.0,
            margin_per_leg_usd: 10.0,
            leverage_a: 1.0,
            leverage_b: 1.0,
            pairs: 1.0,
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
        }
    }
}

impl SpreadParams {
    /// Total round-trip fee in bps (open + close on both legs = `2 * (fee_a + fee_b)`).
    pub fn round_trip_fee_bps(&self) -> f64 {
        2.0 * (self.fee_bps_a.max(0.0) + self.fee_bps_b.max(0.0))
    }

    /// Effective leverage used for notional cap calculation.
    pub fn effective_leverage(&self, venue_max_a: Option<f64>, venue_max_b: Option<f64>) -> f64 {
        let la = if self.leverage_a > 0.0 {
            self.leverage_a
        } else {
            venue_max_a.unwrap_or(1.0)
        };
        let lb = if self.leverage_b > 0.0 {
            self.leverage_b
        } else {
            venue_max_b.unwrap_or(1.0)
        };
        la.min(lb).max(1.0)
    }

    /// Per-leg maximum position notional in USD (`margin_per_leg_usd * effective_leverage`).
    pub fn position_cap_usd(&self, venue_max_a: Option<f64>, venue_max_b: Option<f64>) -> f64 {
        if self.margin_per_leg_usd > 0.0 {
            self.margin_per_leg_usd * self.effective_leverage(venue_max_a, venue_max_b)
        } else {
            self.max_notional_usd.max(0.0)
        }
    }

    /// Single-order slice notional in USD (`position_cap_usd * order_slice_frac`).
    pub fn slice_notional_usd(&self, venue_max_a: Option<f64>, venue_max_b: Option<f64>) -> f64 {
        let cap = self.position_cap_usd(venue_max_a, venue_max_b);
        let frac = if self.order_slice_frac > 0.0 && self.order_slice_frac <= 1.0 {
            self.order_slice_frac
        } else {
            default_order_slice_frac()
        };
        cap * frac
    }
}

/// Persisted strategy configuration instance.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct StrategyInstance {
    pub id: String,
    /// Always `"spread"` in DeUn.
    pub kind: String,
    /// `"manual"` | `"auto"`.
    #[serde(default = "default_mode")]
    pub mode: String,
    /// Active base symbol selected in `"auto"` mode (or `None`).
    #[serde(default)]
    pub active_symbol: Option<String>,
    pub leg_a: LegRef,
    pub leg_b: LegRef,
    pub params: SpreadParams,
    pub enabled: bool,
    /// Calibration-only mode: samples books and records spreads without placing orders.
    #[serde(default)]
    pub record_only: bool,
    pub created_at: i64,
}

impl StrategyInstance {
    /// Human-readable short tag for logs and conflict messages.
    pub fn display_tag(&self) -> String {
        if self.mode == "auto" {
            let sym = self.active_symbol.as_deref().unwrap_or("自动选币");
            format!("{}/{} [{}]", self.leg_a.exchange_id, self.leg_b.exchange_id, sym)
        } else {
            format!(
                "{}:{} / {}:{}",
                self.leg_a.exchange_id, self.leg_a.symbol, self.leg_b.exchange_id, self.leg_b.symbol
            )
        }
    }
}

/// One strategy instance combined with its live runtime view fields.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyView {
    #[serde(flatten)]
    pub instance: StrategyInstance,
    pub last_eval_ms: Option<i64>,
    pub last_error: Option<String>,
    #[serde(default)]
    pub status_phase: String,
    #[serde(default)]
    pub status_note: Option<String>,
    pub orders_placed: u64,
}

/// Wire input sent by the frontend to create or update a strategy.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveStrategyInput {
    #[serde(default)]
    pub id: Option<String>,
    pub kind: String,
    #[serde(default = "default_mode")]
    pub mode: String,
    pub leg_a: LegRef,
    pub leg_b: LegRef,
    pub params: SpreadParams,
    pub enabled: bool,
    #[serde(default)]
    pub record_only: bool,
}

/// Wire response returned when saving a strategy.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveStrategyResult {
    pub instance: StrategyInstance,
    pub warning: Option<String>,
}

/// One bandwidth frequency tier in premium/auto-pool analysis.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerTier {
    pub bandwidth: f64,
    pub per_day: f64,
    pub sell_per_day: f64,
    pub buy_per_day: f64,
}

/// One ranked row in the Auto-pool 24h calibration table.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutoPoolEntry {
    pub rank: Option<usize>,
    pub symbol: String,
    pub pair_key: String,
    pub minutes: f64,
    pub samples: usize,
    pub is_warmup: bool,
    pub midline_bps: Option<f64>,
    pub upper_bps: Option<f64>,
    pub lower_bps: Option<f64>,
    pub rt_room_bps: Option<f64>,
    pub sell_min_per_day: f64,
    pub buy_min_per_day: f64,
    pub min_freq_per_day: f64,
    pub space_score: f64,
    pub freq_score: f64,
    pub total_score: f64,
    pub upper_ok: bool,
    pub lower_ok: bool,
    pub qualified: bool,
    pub is_top_hit: bool,
    pub tiers: Vec<TriggerTier>,
}

/// Auto-pool 24h calibration ranking (`analyze_auto_pool`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutoPoolAnalysis {
    pub fees_bps: f64,
    pub min_upper_bps: f64,
    pub min_lower_bps: f64,
    pub window_hours: f64,
    pub total_pool: usize,
    pub ready_count: usize,
    pub warmup_count: usize,
    pub qualified_count: usize,
    pub entries: Vec<AutoPoolEntry>,
}

/// Mean-reversion calibration result (`analyze_premium`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PremiumAnalysis {
    pub minutes: f64,
    pub samples: usize,
    pub midline: f64,
    pub upper: f64,
    pub lower: f64,
    pub trigger_per_day: Vec<TriggerTier>,
    pub warnings: Vec<String>,
}

/// Completed dual-leg strategy round record (`list_strategy_records`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyRecord {
    pub id: String,
    pub strategy_id: String,
    pub strategy_kind: String,
    pub symbol: String,
    pub exchange_a: String,
    pub exchange_b: String,
    pub opened_at: i64,
    pub closed_at: i64,
    pub notional_usd: f64,
    pub fee_usd: f64,
    pub net_pnl_usd: f64,
    pub return_pct: f64,
    pub close_reason: String,
}

/// Prune any unsupported non-`"spread"` strategies on load.
/// Returns `(kept, pruned_count)`.
pub fn prune_legacy_strategies(items: Vec<StrategyInstance>) -> (Vec<StrategyInstance>, usize) {
    let total = items.len();
    let kept: Vec<StrategyInstance> = items.into_iter().filter(|s| s.kind == "spread").collect();
    let pruned = total - kept.len();
    (kept, pruned)
}

/// Validate [`SpreadParams`] and mode-specific constraints for a `"spread"` strategy.
pub fn validate_spread_params(params: &SpreadParams, mode: &str) -> Result<(), String> {
    if mode != "manual" && mode != "auto" {
        return Err(format!("未知策略模式：{mode}（仅支持 manual 或 auto）"));
    }
    if !params.midline_bps.is_finite() {
        return Err("中线价差必须为有限数值".to_string());
    }
    if !params.upper_bps.is_finite() || params.upper_bps < 0.0 {
        return Err("上轨偏离（upperBps）不能小于 0".to_string());
    }
    if !params.lower_bps.is_finite() || params.lower_bps < 0.0 {
        return Err("下轨偏离（lowerBps）不能小于 0".to_string());
    }
    if !params.persist_sec.is_finite() || params.persist_sec < 0.0 {
        return Err("持续时间（persistSec）不能小于 0".to_string());
    }
    if !params.take_fraction.is_finite()
        || params.take_fraction <= 0.0
        || params.take_fraction > 1.0
    {
        return Err("吃单比例（takeFraction）必须在 (0, 1] 范围内".to_string());
    }
    if !params.order_slice_frac.is_finite()
        || params.order_slice_frac <= 0.0
        || params.order_slice_frac > 1.0
    {
        return Err("单笔切片比例（orderSliceFrac）必须在 (0, 1] 范围内".to_string());
    }
    if !params.margin_per_leg_usd.is_finite() || params.margin_per_leg_usd <= 0.0 {
        return Err("单腿保证金（marginPerLegUsd）必须大于 0".to_string());
    }
    if mode == "manual" {
        if !params.leverage_a.is_finite() || params.leverage_a < 1.0 {
            return Err("手动模式下 A 腿杠杆必须 >= 1".to_string());
        }
        if !params.leverage_b.is_finite() || params.leverage_b < 1.0 {
            return Err("手动模式下 B 腿杠杆必须 >= 1".to_string());
        }
    }
    if !params.fee_bps_a.is_finite()
        || params.fee_bps_a < 0.0
        || !params.fee_bps_b.is_finite()
        || params.fee_bps_b < 0.0
    {
        return Err("手续费（bps）不能小于 0".to_string());
    }
    if !params.leg_slippage_bps.is_finite()
        || params.leg_slippage_bps < 0.0
        || !params.hedge_slippage_bps.is_finite()
        || params.hedge_slippage_bps < 0.0
    {
        return Err("滑点参数（bps）不能小于 0".to_string());
    }
    if !params.cooldown_sec.is_finite() || params.cooldown_sec < 0.0 {
        return Err("冷却时间（cooldownSec）不能小于 0".to_string());
    }
    if !params.auto_min_upper_bps.is_finite() || params.auto_min_upper_bps < 0.0 {
        return Err("Auto 最低上轨偏离（autoMinUpperBps）不能小于 0".to_string());
    }
    if !params.auto_min_lower_bps.is_finite() || params.auto_min_lower_bps < 0.0 {
        return Err("Auto 最低下轨偏离（autoMinLowerBps）不能小于 0".to_string());
    }
    if params.auto_pool_size > MAX_AUTO_RECORDING_SYMBOLS {
        return Err(format!(
            "Auto 监控池上限不能超过 {MAX_AUTO_RECORDING_SYMBOLS}"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsupported_legacy_strategy_kind_is_pruned_on_load() {
        let json = r#"[
            {"id":"keep-1","kind":"spread","mode":"manual","legA":{"accountId":"a1","exchangeId":"hyperliquid","symbol":"BTC"},"legB":{"accountId":"a2","exchangeId":"lighter","symbol":"BTC"},"params":{"midlineBps":0,"upperBps":10,"lowerBps":10,"persistSec":0.3,"takeFraction":0.5,"marginPerLegUsd":100,"leverageA":2,"leverageB":2,"pairs":1,"maxNotionalUsd":0,"feeBpsA":0,"feeBpsB":0},"enabled":true,"recordOnly":false,"createdAt":1},
            {"id":"drop-1","kind":"legacy_unsupported","mode":"manual","legA":{"accountId":"a3","exchangeId":"hyperliquid","symbol":"ETH"},"legB":{"accountId":"a4","exchangeId":"entropy","symbol":"io:ETH"},"params":{"midlineBps":0,"upperBps":10,"lowerBps":10,"persistSec":0,"takeFraction":1,"marginPerLegUsd":100,"leverageA":2,"leverageB":2,"pairs":1,"maxNotionalUsd":0,"feeBpsA":0,"feeBpsB":0},"enabled":true,"recordOnly":false,"createdAt":2}
        ]"#;
        let loaded: Vec<StrategyInstance> = serde_json::from_str(json).expect("parse");
        let (kept, pruned) = prune_legacy_strategies(loaded);
        assert_eq!(pruned, 1);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].id, "keep-1");
    }

    #[test]
    fn strategy_view_serializes_flattened_camel_case() {
        let view = StrategyView {
            instance: StrategyInstance {
                id: "s-1".into(),
                kind: "spread".into(),
                mode: "manual".into(),
                active_symbol: None,
                leg_a: LegRef {
                    account_id: "acc-a".into(),
                    exchange_id: "hyperliquid".into(),
                    symbol: "BTC".into(),
                },
                leg_b: LegRef {
                    account_id: "acc-b".into(),
                    exchange_id: "lighter".into(),
                    symbol: "BTC".into(),
                },
                params: SpreadParams::default(),
                enabled: true,
                record_only: false,
                created_at: 1000,
            },
            last_eval_ms: Some(1234),
            last_error: None,
            status_phase: "watching".into(),
            status_note: None,
            orders_placed: 3,
        };
        let v = serde_json::to_value(&view).unwrap();
        assert_eq!(v["id"], "s-1");
        assert_eq!(v["legA"]["accountId"], "acc-a");
        assert_eq!(v["ordersPlaced"], 3);
        assert_eq!(v["statusPhase"], "watching");
    }

    #[test]
    fn validate_spread_params_allows_zero_bounds_and_zero_pool_size() {
        let params = SpreadParams {
            midline_bps: 0.0,
            upper_bps: 0.0,
            lower_bps: 0.0,
            auto_pool_size: 0,
            auto_min_upper_bps: 0.0,
            auto_min_lower_bps: 0.0,
            ..Default::default()
        };
        assert!(validate_spread_params(&params, "manual").is_ok());
        assert!(validate_spread_params(&params, "auto").is_ok());

        let mut neg_upper = params.clone();
        neg_upper.upper_bps = -0.1;
        assert!(validate_spread_params(&neg_upper, "manual").is_err());

        let mut neg_lower = params.clone();
        neg_lower.lower_bps = -1.0;
        assert!(validate_spread_params(&neg_lower, "auto").is_err());

        let mut neg_auto_min = params.clone();
        neg_auto_min.auto_min_upper_bps = -0.5;
        assert!(validate_spread_params(&neg_auto_min, "auto").is_err());

        let mut neg_auto_min_low = params.clone();
        neg_auto_min_low.auto_min_lower_bps = f64::NAN;
        assert!(validate_spread_params(&neg_auto_min_low, "auto").is_err());

        let mut over_pool = params.clone();
        over_pool.auto_pool_size = MAX_AUTO_RECORDING_SYMBOLS + 1;
        assert!(validate_spread_params(&over_pool, "auto").is_err());
    }
}
