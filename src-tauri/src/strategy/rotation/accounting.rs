//! Single source of truth for finalizing and persisting completed rotation cycles.
//!
//! Both automatic closes (`strategy::rotation::exec`) and manual closes
//! (`strategy::runtime::mod`) route through [`finalize_and_record_rotation_close`]
//! so float sanitization, canonical `detail_json` schema, error logging, and the
//! `record_only` guard on `strategy_records` cannot drift between call sites.

use crate::bus::EventBus;
use crate::data_engine::{DataEngine, StrategyRecord};
use crate::strategy::rotation::store::{record_rotation_cycle, RotationCycleInput};
use crate::strategy::StrategyInstance;

/// Origin of a completed rotation close record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseSource {
    Auto,
    Manual,
}

impl CloseSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Manual => "manual",
        }
    }
}

/// Inputs for [`finalize_and_record_rotation_close`].
pub struct RotationCloseRecordInput<'a> {
    pub symbol: &'a str,
    pub plan: &'a str,
    pub close_reason: &'a str,
    pub urgent: bool,
    pub opened_at_ms: Option<i64>,
    pub closed_at_ms: i64,
    pub notional_usd: f64,
    pub fee_cost: f64,
    pub realized_pnl: f64,
    pub funding_pnl: f64,
    pub close_source: CloseSource,
}

/// Summary returned by [`finalize_and_record_rotation_close`].
#[derive(Debug, Clone, PartialEq)]
pub struct RotationCloseRecordOutcome {
    pub cycle_recorded: bool,
    pub record_saved: bool,
    pub net_pnl: f64,
    pub return_pct: f64,
    pub detail_json: String,
}

#[inline]
fn sanitize_finite(v: f64) -> f64 {
    if v.is_finite() {
        v
    } else {
        0.0
    }
}

#[inline]
fn sanitize_positive_finite(v: f64) -> f64 {
    if v.is_finite() && v > 0.0 {
        v
    } else {
        0.0
    }
}

/// Sanitize close accounting figures, emit the canonical 9-key `detail_json`,
/// append to `rotation_cycles`, and persist `strategy_records` ONLY when
/// `!inst.record_only`.
pub fn finalize_and_record_rotation_close(
    db: &DataEngine,
    bus: &EventBus,
    inst: &StrategyInstance,
    input: RotationCloseRecordInput<'_>,
) -> RotationCloseRecordOutcome {
    let safe_notional = sanitize_positive_finite(input.notional_usd);
    let safe_realized_pnl = sanitize_finite(input.realized_pnl);
    let safe_funding_pnl = sanitize_finite(input.funding_pnl);
    let safe_fee_cost = sanitize_finite(input.fee_cost);
    let net_pnl = sanitize_finite(safe_realized_pnl + safe_funding_pnl - safe_fee_cost);
    let return_pct = if safe_notional > 0.0 {
        sanitize_finite(net_pnl / safe_notional * 100.0)
    } else {
        0.0
    };
    let opened_at_ms = input
        .opened_at_ms
        .unwrap_or(inst.created_at)
        .min(input.closed_at_ms);
    let elapsed_sec = sanitize_finite((input.closed_at_ms.saturating_sub(opened_at_ms) as f64) / 1000.0);

    let detail_json = serde_json::json!({
        "realizedPnl": safe_realized_pnl,
        "fundingPnl": safe_funding_pnl,
        "feeCost": safe_fee_cost,
        "netPnl": net_pnl,
        "closeReason": input.close_reason,
        "elapsedSec": elapsed_sec,
        "openedAtMs": opened_at_ms,
        "closedAtMs": input.closed_at_ms,
        "closeSource": input.close_source.as_str(),
    })
    .to_string();

    let cycle_recorded = match record_rotation_cycle(
        db,
        &RotationCycleInput {
            strategy_id: &inst.id,
            symbol: input.symbol,
            plan: input.plan,
            reason: input.close_reason,
            urgent: input.urgent,
            dry_run: inst.record_only,
            detail_json: Some(&detail_json),
            now_ms: input.closed_at_ms,
        },
    ) {
        Ok(()) => true,
        Err(e) => {
            tracing::warn!(
                "[rotation_accounting] record_rotation_cycle failed for {} ({}): {e}",
                inst.id,
                input.close_source.as_str()
            );
            bus.log(
                "warn",
                "策略",
                format!("[记录轮换周期失败] 策略 {}：{e}", inst.display_tag()),
            );
            false
        }
    };

    let mut record_saved = false;
    if !inst.record_only {
        let rec = StrategyRecord {
            id: uuid::Uuid::new_v4().to_string(),
            strategy_id: inst.id.clone(),
            strategy_kind: "rotation".to_string(),
            symbol: input.symbol.to_string(),
            exchange_a: inst.leg_a.exchange_id.clone(),
            exchange_b: inst.leg_b.exchange_id.clone(),
            opened_at: opened_at_ms,
            closed_at: input.closed_at_ms,
            notional_usd: safe_notional,
            fee_usd: safe_fee_cost,
            net_pnl_usd: net_pnl,
            return_pct,
            close_reason: input.close_reason.to_string(),
        };
        match db.save_strategy_record(&rec) {
            Ok(()) => record_saved = true,
            Err(e) => {
                tracing::error!(
                    "[rotation_accounting] save_strategy_record failed for {} ({}): {e}",
                    inst.id,
                    input.close_source.as_str()
                );
                bus.log(
                    "error",
                    "策略",
                    format!("[记录落库失败] 策略 {}：{e}", inst.display_tag()),
                );
            }
        }
    }

    RotationCloseRecordOutcome {
        cycle_recorded,
        record_saved,
        net_pnl,
        return_pct,
        detail_json,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::portable::PortablePaths;
    use crate::strategy::rotation::store::list_rotation_cycles;
    use crate::strategy::{LegRef, SpreadParams};

    fn temp_db() -> (std::path::PathBuf, DataEngine) {
        let root = std::env::temp_dir().join(format!("deun_rot_acct_test_{}", uuid::Uuid::new_v4()));
        let data_dir = root.join("data");
        let paths = PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root.clone(),
            data_dir,
        };
        let engine = DataEngine::open(paths).unwrap();
        (root, engine)
    }

    fn sample_instance(record_only: bool) -> StrategyInstance {
        StrategyInstance {
            id: "rot-acct-1".to_string(),
            pair_id: None,
            kind: "rotation".to_string(),
            mode: "auto".to_string(),
            active_symbol: Some("SOL".to_string()),
            leg_a: LegRef {
                exchange_id: "hyperliquid".to_string(),
                account_id: "acc-a".to_string(),
                symbol: "SOL".to_string(),
            },
            leg_b: LegRef {
                exchange_id: "lighter".to_string(),
                account_id: "acc-b".to_string(),
                symbol: "SOL".to_string(),
            },
            params: SpreadParams {
                midline_bps: 0.0,
                upper_bps: 10.0,
                lower_bps: -10.0,
                persist_sec: 5.0,
                take_fraction: 1.0,
                fee_bps_a: 2.0,
                fee_bps_b: 2.0,
                margin_per_leg_usd: 100.0,
                leverage_a: 5.0,
                leverage_b: 5.0,
                order_slice_frac: 1.0,
                max_consecutive_failures: 3,
                inventory_scale_bps: 0.0,
                inventory_floor_frac: 0.5,
                leg_slippage_bps: 15.0,
                hedge_slippage_bps: 25.0,
                cooldown_sec: 10.0,
                ..Default::default()
            },
            rotation_params: None,
            enabled: true,
            record_only,
            created_at: 1_700_000_000_000,
        }
    }

    #[test]
    fn record_only_skips_strategy_record_but_records_rotation_cycle() {
        let (root, db) = temp_db();
        let bus = EventBus::new(16);
        let inst = sample_instance(true);

        let out = finalize_and_record_rotation_close(
            &db,
            &bus,
            &inst,
            RotationCloseRecordInput {
                symbol: "SOL",
                plan: "空A多B",
                close_reason: "manual_strategy_close",
                urgent: true,
                opened_at_ms: Some(1_700_000_010_000),
                closed_at_ms: 1_700_000_070_000,
                notional_usd: 1000.0,
                fee_cost: 2.0,
                realized_pnl: 10.0,
                funding_pnl: 5.0,
                close_source: CloseSource::Manual,
            },
        );

        assert!(out.cycle_recorded);
        assert!(!out.record_saved);
        assert!((out.net_pnl - 13.0).abs() < 1e-9);

        let cycles = list_rotation_cycles(&db, &inst.id, 10);
        assert_eq!(cycles.len(), 1);
        assert!(cycles[0].dry_run);
        assert_eq!(cycles[0].reason.as_deref(), Some("manual_strategy_close"));

        let recs = db.list_strategy_records(10).unwrap();
        assert!(recs.is_empty(), "record_only must not write strategy_records");

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn nan_and_inf_floats_are_sanitized_to_zero_and_detail_json_has_9_keys() {
        let (root, db) = temp_db();
        let bus = EventBus::new(16);
        let inst = sample_instance(false);

        let out = finalize_and_record_rotation_close(
            &db,
            &bus,
            &inst,
            RotationCloseRecordInput {
                symbol: "BTC",
                plan: "多A空B",
                close_reason: "funding_flip",
                urgent: false,
                opened_at_ms: Some(1_700_000_000_000),
                closed_at_ms: 1_700_000_060_000,
                notional_usd: f64::NAN,
                fee_cost: f64::INFINITY,
                realized_pnl: f64::NEG_INFINITY,
                funding_pnl: f64::NAN,
                close_source: CloseSource::Auto,
            },
        );

        assert!(out.cycle_recorded);
        assert!(out.record_saved);
        assert_eq!(out.net_pnl, 0.0);
        assert_eq!(out.return_pct, 0.0);

        let val: serde_json::Value = serde_json::from_str(&out.detail_json).unwrap();
        let obj = val.as_object().unwrap();
        let expected_keys = [
            "realizedPnl",
            "fundingPnl",
            "feeCost",
            "netPnl",
            "closeReason",
            "elapsedSec",
            "openedAtMs",
            "closedAtMs",
            "closeSource",
        ];
        assert_eq!(obj.len(), expected_keys.len(), "detail_json must have exactly 9 keys: {obj:?}");
        for k in expected_keys {
            assert!(obj.contains_key(k), "missing key {k} in {obj:?}");
        }
        assert_eq!(obj["realizedPnl"].as_f64(), Some(0.0));
        assert_eq!(obj["fundingPnl"].as_f64(), Some(0.0));
        assert_eq!(obj["feeCost"].as_f64(), Some(0.0));
        assert_eq!(obj["netPnl"].as_f64(), Some(0.0));
        assert_eq!(obj["elapsedSec"].as_f64(), Some(60.0));
        assert_eq!(obj["closeSource"].as_str(), Some("auto"));

        let recs = db.list_strategy_records(10).unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].strategy_kind, "rotation");
        assert_eq!(recs[0].net_pnl_usd, 0.0);

        let _ = std::fs::remove_dir_all(&root);
    }
}
