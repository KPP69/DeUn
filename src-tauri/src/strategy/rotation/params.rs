//! Persisted configuration parameters for `费率对冲轮换` (`kind = "rotation"`).
//!
//! Field names and defaults match the user-approved 5×4 `策略参数` form contract verbatim.

use serde::{Deserialize, Serialize};

use crate::strategy::funding::MakerFeeRole;
use crate::strategy::LegRef;

/// Which leg executes as Maker (Post-Only) during open/close.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub enum MakerLegMode {
    /// Automatically choose the leg with greater taker-minus-maker fee savings.
    #[default]
    AutoLowFee,
    /// Use Leg A as Maker, Leg B as Taker hedge.
    LegA,
    /// Use Leg B as Maker, Leg A as Taker hedge.
    LegB,
    /// Conditional dual-Maker Post-Only on both legs (when both venues support post-only).
    BothMaker,
    /// Dual-Taker IOC on both legs.
    None,
}

impl From<MakerLegMode> for MakerFeeRole {
    fn from(m: MakerLegMode) -> Self {
        match m {
            MakerLegMode::AutoLowFee => MakerFeeRole::AutoLowFee,
            MakerLegMode::LegA => MakerFeeRole::LegA,
            MakerLegMode::LegB => MakerFeeRole::LegB,
            MakerLegMode::BothMaker => MakerFeeRole::BothMaker,
            MakerLegMode::None => MakerFeeRole::None,
        }
    }
}

/// Complete parameter set for `费率对冲轮换` (`kind = "rotation"`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", default)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct RotationParams {
    /// Single-leg margin in USD (Card 3).
    pub margin_per_leg_usd: f64,

    // Row 1
    /// Max number of common symbols scanned in the auto pool.
    pub auto_pool_size: u32,
    /// Rolling basis midline window in hours.
    pub basis_window_hours: f64,
    /// Maker leg assignment mode.
    pub maker_leg_mode: MakerLegMode,

    // Row 2
    /// Minimum net annualized funding yield (%) required to open.
    pub min_apr_pct: f64,
    /// Cooldown (seconds) after closing a cycle before opening the next.
    pub cooldown_seconds: f64,

    // Row 3
    /// Minimum liquidation corridor width (%) required to open (`L_safe` target).
    pub min_corridor_pct: f64,
    /// Buffer (%) pulled inside liquidation when placing SL protective orders.
    pub protect_liq_buffer_pct: f64,

    // Row 4
    /// Minimum favorable basis edge (bps) required to open before timeout.
    pub entry_edge_bps: f64,
    /// Minimum favorable basis edge (bps) required to close before timeout.
    pub exit_edge_bps: f64,
    /// Timing gate wait timeout (minutes) before executing anyway (0 = immediate `TimeoutExecute`).
    pub timing_timeout_min: f64,

    // Row 5
    /// Taker IOC slippage allowance (bps).
    pub order_slippage_bps: f64,
    /// Extra buffer (bps) above round-trip costs for early floating take-profit.
    pub tp_buffer_bps: f64,
    /// Minimum net profit (USD) required for early floating take-profit (0 = disabled).
    pub take_profit_min_usd: f64,

    // Footer toggles
    /// Whether to maintain exchange-side protective TP/SL orders while holding.
    pub protect_orders: bool,
}

impl Default for RotationParams {
    fn default() -> Self {
        Self {
            margin_per_leg_usd: 1000.0,
            auto_pool_size: 200,
            basis_window_hours: 4.0,
            maker_leg_mode: MakerLegMode::AutoLowFee,
            min_apr_pct: 0.0,
            cooldown_seconds: 60.0,
            min_corridor_pct: 3.0,
            protect_liq_buffer_pct: 1.0,
            entry_edge_bps: 2.0,
            exit_edge_bps: 2.0,
            timing_timeout_min: 30.0,
            order_slippage_bps: 10.0,
            tp_buffer_bps: 1.0,
            take_profit_min_usd: 0.0,
            protect_orders: true,
        }
    }
}

impl RotationParams {
    /// Clamped auto-pool size matching WS fan-out safety bounds (`1..=200`).
    pub fn effective_auto_pool_size(&self) -> usize {
        self.auto_pool_size.clamp(1, 200) as usize
    }

    /// Validate all numeric bounds and cross-field constraints before saving.
    pub fn validate(&self) -> Result<(), String> {
        let check_fin = |v: f64, name: &str| -> Result<(), String> {
            if !v.is_finite() {
                Err(format!("{name} 必须是有效数字"))
            } else {
                Ok(())
            }
        };
        check_fin(self.margin_per_leg_usd, "单腿保证金")?;
        if self.margin_per_leg_usd <= 0.0 {
            return Err("单腿保证金必须大于 0".into());
        }
        if self.auto_pool_size == 0 || self.auto_pool_size > 200 {
            return Err("标的池上限必须在 1 ~ 200 之间".into());
        }
        check_fin(self.basis_window_hours, "基差均值窗口")?;
        if !(0.5..=48.0).contains(&self.basis_window_hours) {
            return Err("基差均值窗口必须在 0.5 ~ 48 小时之间".into());
        }
        check_fin(self.min_apr_pct, "净年化门槛")?;
        if self.min_apr_pct < -1000.0 || self.min_apr_pct > 100_000.0 {
            return Err("净年化门槛超出合理范围".into());
        }
        check_fin(self.cooldown_seconds, "轮换冷却")?;
        if !(0.0..=86_400.0).contains(&self.cooldown_seconds) {
            return Err("轮换冷却必须在 0 ~ 86400 秒之间".into());
        }
        check_fin(self.min_corridor_pct, "开仓走廊下限")?;
        check_fin(self.protect_liq_buffer_pct, "防强平缓冲")?;
        if !(0.5..=80.0).contains(&self.min_corridor_pct) {
            return Err("开仓走廊下限必须在 0.5% ~ 80% 之间".into());
        }
        if !(0.2..=25.0).contains(&self.protect_liq_buffer_pct) {
            return Err("防强平缓冲必须在 0.2% ~ 25% 之间".into());
        }
        check_fin(self.entry_edge_bps, "开仓基差优势")?;
        check_fin(self.exit_edge_bps, "平仓基差优势")?;
        check_fin(self.timing_timeout_min, "择时超时")?;
        if self.entry_edge_bps < 0.0 || self.exit_edge_bps < 0.0 || self.timing_timeout_min < 0.0 {
            return Err("基差优势与择时超时不能为负数".into());
        }
        check_fin(self.order_slippage_bps, "吃单滑点上限")?;
        check_fin(self.tp_buffer_bps, "浮盈止盈缓冲")?;
        check_fin(self.take_profit_min_usd, "止盈最低净赚")?;
        if !(0.0..=300.0).contains(&self.order_slippage_bps)
            || self.tp_buffer_bps < 0.0
            || self.take_profit_min_usd < 0.0
        {
            return Err("执行与止盈参数超出有效范围".into());
        }
        Ok(())
    }
}

/// Frontend IPC payload for creating or updating a `费率对冲轮换` strategy.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveRotationStrategyInput {
    pub id: Option<String>,
    #[serde(default)]
    pub pair_id: Option<String>,
    pub leg_a: LegRef,
    pub leg_b: LegRef,
    pub params: RotationParams,
    pub enabled: bool,
    #[serde(default)]
    pub record_only: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_params_are_valid_and_match_approved_values() {
        let p = RotationParams::default();
        assert!(p.validate().is_ok());
        assert_eq!(p.margin_per_leg_usd, 1000.0);
        assert_eq!(p.auto_pool_size, 200);
        assert_eq!(p.basis_window_hours, 4.0);
        assert_eq!(p.min_apr_pct, 0.0);
        assert_eq!(p.cooldown_seconds, 60.0);
        assert_eq!(p.min_corridor_pct, 3.0);
        assert_eq!(p.protect_liq_buffer_pct, 1.0);
        assert_eq!(p.entry_edge_bps, 2.0);
        assert_eq!(p.exit_edge_bps, 2.0);
        assert_eq!(p.timing_timeout_min, 30.0);
        assert_eq!(p.order_slippage_bps, 10.0);
        assert_eq!(p.tp_buffer_bps, 1.0);
        assert_eq!(p.take_profit_min_usd, 0.0);
        assert!(p.protect_orders);
    }

    #[test]
    fn rejects_invalid_corridor_and_buffer_bounds() {
        let p = RotationParams {
            min_corridor_pct: 0.2,
            ..Default::default()
        };
        assert!(p.validate().is_err());

        let p2 = RotationParams {
            protect_liq_buffer_pct: 26.0,
            ..Default::default()
        };
        assert!(p2.validate().is_err());
    }

    #[test]
    fn deserializing_legacy_json_ignores_removed_five_fields() {
        let legacy = r#"{
            "marginPerLegUsd": 250.0,
            "autoPoolSize": 25,
            "minAprPct": 12.5,
            "holdMinutes": 45.0,
            "holdMinutesMax": 180.0,
            "closeCorridorPct": 1.5,
            "monitorCloseFraction": 0.5,
            "depthCostCapBps": 4.0,
            "makerTimeoutSec": 120.0,
            "makerLegMode": "BothMaker"
        }"#;
        let parsed: RotationParams =
            serde_json::from_str(legacy).expect("legacy json must deserialize");
        assert!(parsed.validate().is_ok());
        assert_eq!(parsed.margin_per_leg_usd, 250.0);
        assert_eq!(parsed.auto_pool_size, 25);
        assert_eq!(parsed.min_apr_pct, 12.5);
        assert_eq!(parsed.maker_leg_mode, MakerLegMode::BothMaker);
    }

    #[test]
    fn rejects_excessive_cooldown_seconds() {
        let huge = RotationParams {
            cooldown_seconds: 1e16,
            ..Default::default()
        };
        assert!(huge.validate().is_err(), "cooldown_seconds > 86400 must be rejected");

        let neg = RotationParams {
            cooldown_seconds: -1.0,
            ..Default::default()
        };
        assert!(neg.validate().is_err(), "negative cooldown_seconds must be rejected");

        let max_ok = RotationParams {
            cooldown_seconds: 86_400.0,
            ..Default::default()
        };
        assert!(max_ok.validate().is_ok(), "cooldown_seconds == 86400 must be accepted");
    }

}
