//! Persisted configuration parameters for `费率对冲轮换` (`kind = "rotation"`).
//!
//! Field names and defaults match the user-approved 5×4 `策略参数` form contract verbatim.

use serde::{Deserialize, Serialize};

use crate::strategy::funding::MakerFeeRole;
use crate::strategy::LegRef;

/// Which leg executes as Maker (Post-Only) during open/close.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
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
    /// Minimum hold duration (minutes) before routine rotation exit.
    pub hold_minutes: f64,
    /// Maximum hold duration (minutes) before forced rotation exit.
    pub hold_minutes_max: f64,
    /// Cooldown (seconds) after closing a cycle before opening the next.
    pub cooldown_seconds: f64,

    // Row 3
    /// Minimum liquidation corridor width (%) required to open (`L_safe` target).
    pub min_corridor_pct: f64,
    /// Absolute soft close corridor (%): exit if price moves this far from anchor.
    pub close_corridor_pct: f64,
    /// Fraction of actual liquidation corridor at which soft close triggers (0.1..0.95).
    pub monitor_close_fraction: f64,
    /// Buffer (%) pulled inside liquidation when placing SL protective orders.
    pub protect_liq_buffer_pct: f64,

    // Row 4
    /// Maximum acceptable round-trip orderbook depth cost (bps).
    pub depth_cost_cap_bps: f64,
    /// Minimum favorable basis edge (bps) required to open before timeout.
    pub entry_edge_bps: f64,
    /// Minimum favorable basis edge (bps) required to close before timeout.
    pub exit_edge_bps: f64,
    /// Timing gate wait timeout (minutes) before executing anyway (0 = immediate `TimeoutExecute`).
    pub timing_timeout_min: f64,

    // Row 5
    /// Maker order wait timeout (seconds) before falling back to Taker IOC.
    pub maker_timeout_sec: f64,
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
            hold_minutes: 60.0,
            hold_minutes_max: 120.0,
            cooldown_seconds: 60.0,
            min_corridor_pct: 3.0,
            close_corridor_pct: 1.5,
            monitor_close_fraction: 0.5,
            protect_liq_buffer_pct: 1.0,
            depth_cost_cap_bps: 4.0,
            entry_edge_bps: 2.0,
            exit_edge_bps: 2.0,
            timing_timeout_min: 30.0,
            maker_timeout_sec: 120.0,
            order_slippage_bps: 10.0,
            tp_buffer_bps: 1.0,
            take_profit_min_usd: 0.0,
            protect_orders: true,
        }
    }
}

impl RotationParams {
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
        if self.auto_pool_size == 0 || self.auto_pool_size > 2000 {
            return Err("标的池上限必须在 1 ~ 2000 之间".into());
        }
        check_fin(self.basis_window_hours, "基差均值窗口")?;
        if !(0.5..=48.0).contains(&self.basis_window_hours) {
            return Err("基差均值窗口必须在 0.5 ~ 48 小时之间".into());
        }
        check_fin(self.min_apr_pct, "净年化门槛")?;
        if self.min_apr_pct < -1000.0 || self.min_apr_pct > 100_000.0 {
            return Err("净年化门槛超出合理范围".into());
        }
        check_fin(self.hold_minutes, "轮换周期下限")?;
        check_fin(self.hold_minutes_max, "轮换周期上限")?;
        if self.hold_minutes < 1.0 || self.hold_minutes_max < self.hold_minutes {
            return Err("轮换周期上限必须大于等于轮换周期下限（且下限 ≥ 1 分钟）".into());
        }
        check_fin(self.cooldown_seconds, "轮换冷却")?;
        if self.cooldown_seconds < 0.0 {
            return Err("轮换冷却不能为负数".into());
        }
        check_fin(self.min_corridor_pct, "开仓走廊下限")?;
        check_fin(self.close_corridor_pct, "绝对平仓走廊")?;
        check_fin(self.monitor_close_fraction, "走廊平仓比例")?;
        check_fin(self.protect_liq_buffer_pct, "防强平缓冲")?;
        if !(0.5..=80.0).contains(&self.min_corridor_pct) {
            return Err("开仓走廊下限必须在 0.5% ~ 80% 之间".into());
        }
        if !(0.1..=80.0).contains(&self.close_corridor_pct) {
            return Err("绝对平仓走廊必须在 0.1% ~ 80% 之间".into());
        }
        if self.close_corridor_pct >= self.min_corridor_pct {
            return Err("绝对平仓走廊必须严格小于开仓走廊下限".into());
        }
        if !(0.1..=0.95).contains(&self.monitor_close_fraction) {
            return Err("走廊平仓比例必须在 0.1 ~ 0.95 之间".into());
        }
        if !(0.2..=25.0).contains(&self.protect_liq_buffer_pct) {
            return Err("防强平缓冲必须在 0.2% ~ 25% 之间".into());
        }
        check_fin(self.depth_cost_cap_bps, "深度成本上限")?;
        if !(0.0..=500.0).contains(&self.depth_cost_cap_bps) {
            return Err("深度成本上限必须在 0 ~ 500 bps 之间".into());
        }
        check_fin(self.entry_edge_bps, "开仓基差优势")?;
        check_fin(self.exit_edge_bps, "平仓基差优势")?;
        check_fin(self.timing_timeout_min, "择时超时")?;
        if self.entry_edge_bps < 0.0 || self.exit_edge_bps < 0.0 || self.timing_timeout_min < 0.0 {
            return Err("基差优势与择时超时不能为负数".into());
        }
        check_fin(self.maker_timeout_sec, "Maker 超时")?;
        check_fin(self.order_slippage_bps, "吃单滑点上限")?;
        check_fin(self.tp_buffer_bps, "浮盈止盈缓冲")?;
        check_fin(self.take_profit_min_usd, "止盈最低净赚")?;
        if !(self.maker_timeout_sec == 0.0 || (1.0..=600.0).contains(&self.maker_timeout_sec))
            || !(0.0..=300.0).contains(&self.order_slippage_bps)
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
        assert_eq!(p.hold_minutes, 60.0);
        assert_eq!(p.hold_minutes_max, 120.0);
        assert_eq!(p.cooldown_seconds, 60.0);
        assert_eq!(p.min_corridor_pct, 3.0);
        assert_eq!(p.close_corridor_pct, 1.5);
        assert_eq!(p.monitor_close_fraction, 0.5);
        assert_eq!(p.protect_liq_buffer_pct, 1.0);
        assert_eq!(p.depth_cost_cap_bps, 4.0);
        assert_eq!(p.entry_edge_bps, 2.0);
        assert_eq!(p.exit_edge_bps, 2.0);
        assert_eq!(p.timing_timeout_min, 30.0);
        assert_eq!(p.maker_timeout_sec, 120.0);
        assert_eq!(p.order_slippage_bps, 10.0);
        assert_eq!(p.tp_buffer_bps, 1.0);
        assert_eq!(p.take_profit_min_usd, 0.0);
        assert!(p.protect_orders);
    }

    #[test]
    fn rejects_invalid_corridor_and_hold_bounds() {
        let p = RotationParams {
            close_corridor_pct: 3.0,
            ..Default::default()
        };
        assert!(p.validate().is_err());

        let p2 = RotationParams {
            hold_minutes_max: 30.0,
            ..Default::default()
        };
        assert!(p2.validate().is_err());
    }

    #[test]
    fn validates_maker_timeout_sec_bounds() {
        for valid in [0.0, 1.0, 120.0, 600.0] {
            let p = RotationParams {
                maker_timeout_sec: valid,
                ..Default::default()
            };
            assert!(p.validate().is_ok(), "expected valid maker_timeout_sec={valid}");
        }
        for invalid in [-1.0, 0.5, 0.99, 600.01, 1000.0] {
            let p = RotationParams {
                maker_timeout_sec: invalid,
                ..Default::default()
            };
            assert!(p.validate().is_err(), "expected invalid maker_timeout_sec={invalid}");
        }
    }
}
