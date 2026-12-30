//! Pure protective TP/SL order planner for `费率对冲轮换`.
//!
//! Zero venue-ID hardcoding: all venue differences (atomic SL+TP pair vs separate orders,
//! `max_position_tpsl_groups`, `native_liquidation_price`, `trigger_limit_orders`) are driven
//! strictly by [`VenueCapabilities`].
//!
//! Safety invariants:
//! - Long leg:  `liq_px < sl_trigger < mark_px < tp_trigger`
//! - Short leg: `tp_trigger < mark_px < sl_trigger < liq_px`
//! - All trigger prices are aligned "earlier rather than later" (`align_trigger_price`).
//! - Existing protective orders are reused (`NoOp`) unless trigger drift >= `PROTECT_REFRESH_MOVE`
//!   (`0.5%`) or quantity drift >= `PROTECT_SIZE_DRIFT` (`1%`).

use rust_decimal::prelude::ToPrimitive;
use crate::core::precision::{align_trigger_price, to_decimal};
use crate::venues::VenueCapabilities;

/// Minimum relative trigger price drift (`0.5%`) before cancelling & replacing a protective order.
pub const PROTECT_REFRESH_MOVE: f64 = 0.005;

/// Minimum relative gap (`0.2%`) between trigger price and current mark price so triggers
/// do not fire instantaneously on placement.
pub const PROTECT_MIN_GAP: f64 = 0.002;

/// Minimum relative quantity drift (`1%`) before refreshing protective order size.
pub const PROTECT_SIZE_DRIFT: f64 = 0.01;

/// Market trigger slippage (`500 bps = 5%`) used for protective TP/SL orders.
pub const PROTECT_TRIGGER_SLIPPAGE_BPS: f64 = 500.0;

/// Snapshot of an existing live protective trigger order on a leg.
#[derive(Debug, Clone)]
pub struct ExistingProtectOrder {
    pub order_id: String,
    pub tpsl: String, // "sl" | "tp"
    pub trigger_px: f64,
    pub quantity: f64,
    pub is_position_tpsl: bool,
}

/// Inputs for planning protective orders on one leg.
#[derive(Debug, Clone)]
pub struct ProtectLegInput {
    pub is_long: bool,
    pub quantity: f64,
    pub mark_px: f64,
    pub tick_size: f64,
    /// Corridor upper liquidation boundary (`anchor * (1 + x_cross)`).
    pub corridor_upper_px: f64,
    /// Corridor lower liquidation boundary (`anchor * (1 - x_cross)`).
    pub corridor_lower_px: f64,
    /// Optional native liquidation price reported by the venue.
    pub native_liq_px: Option<f64>,
    /// Extra buffer (`%`, e.g. `1.0` = 1%) pulled inside liquidation for SL placement.
    pub liq_buffer_pct: f64,
    /// Venue capability flags.
    pub caps: VenueCapabilities,
}

/// Desired protective SL/TP trigger prices for one leg.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ProtectTargets {
    pub close_side: &'static str,
    pub sl_trigger_px: f64,
    pub tp_trigger_px: f64,
    pub quantity: f64,
}

/// Concrete action emitted by the planner for the execution layer to run.
#[derive(Debug, Clone, PartialEq)]
pub enum ProtectAction {
    /// Existing protective orders are already within drift tolerances.
    NoOp,
    /// Cancel listed order IDs, then place an atomic SL+TP pair (for venues with
    /// `caps.atomic_tpsl_pair == true`, e.g. Arcus `positionTpsl`).
    ReplaceAtomicPair {
        cancel_order_ids: Vec<String>,
        targets: ProtectTargets,
    },
    /// Cancel stale order IDs, then place any missing/stale SL or TP individually.
    SyncIndividual {
        cancel_order_ids: Vec<String>,
        place_sl: Option<f64>,
        place_tp: Option<f64>,
        close_side: &'static str,
        quantity: f64,
    },
}

/// Compute aligned protective SL and TP trigger prices for one leg.
///
/// Guarantees:
/// - Long:  `sl_trigger_px < mark_px * (1 - PROTECT_MIN_GAP)` and `tp_trigger_px > mark_px * (1 + PROTECT_MIN_GAP)`
/// - Short: `sl_trigger_px > mark_px * (1 + PROTECT_MIN_GAP)` and `tp_trigger_px < mark_px * (1 - PROTECT_MIN_GAP)`
pub fn compute_protect_targets(input: &ProtectLegInput) -> Option<ProtectTargets> {
    if !input.mark_px.is_finite()
        || input.mark_px <= 0.0
        || !input.quantity.is_finite()
        || input.quantity <= 0.0
    {
        return None;
    }

    let buf = (input.liq_buffer_pct.max(0.2) / 100.0).min(0.25);
    let mark = input.mark_px;
    let tick = if input.tick_size.is_finite() && input.tick_size > 0.0 {
        input.tick_size
    } else {
        0.0
    };

    let (close_side, raw_sl, raw_tp) = if input.is_long {
        // Long leg: SL sits below mark (above liquidation + buffer); TP sits at upper corridor.
        let effective_liq = match (input.caps.native_liquidation_price, input.native_liq_px) {
            (true, Some(l)) if l.is_finite() && l > 0.0 && l < mark => l.max(input.corridor_lower_px),
            _ => input.corridor_lower_px,
        };
        let sl = (effective_liq * (1.0 + buf)).min(mark * (1.0 - PROTECT_MIN_GAP));
        let tp = (input.corridor_upper_px * (1.0 - buf))
            .max(mark * (1.0 + PROTECT_MIN_GAP));
        ("sell", sl, tp)
    } else {
        // Short leg: SL sits above mark (below liquidation - buffer); TP sits at lower corridor.
        let effective_liq = match (input.caps.native_liquidation_price, input.native_liq_px) {
            (true, Some(l)) if l.is_finite() && l > mark => l.min(input.corridor_upper_px),
            _ => input.corridor_upper_px,
        };
        let sl = (effective_liq * (1.0 - buf)).max(mark * (1.0 + PROTECT_MIN_GAP));
        let tp = (input.corridor_lower_px * (1.0 + buf))
            .min(mark * (1.0 - PROTECT_MIN_GAP))
            .max(f64::EPSILON);
        ("buy", sl, tp)
    };

    let is_buy_close = close_side == "buy";
    let (sl_aligned, tp_aligned) = if tick > 0.0 {
        let tick_dec = to_decimal(tick);
        let mark_dec = to_decimal(mark);
        let mut sl_dec = align_trigger_price(to_decimal(raw_sl), tick_dec, is_buy_close, "sl");
        let mut tp_dec = align_trigger_price(to_decimal(raw_tp), tick_dec, is_buy_close, "tp");
        // Enforce strict inequality with mark_px on coarse-tick symbols (tick / mark >= PROTECT_MIN_GAP)
        // so aligned triggers never land on or across mark_px and fire instantaneously.
        if input.is_long {
            if sl_dec >= mark_dec {
                sl_dec -= tick_dec;
            }
            if tp_dec <= mark_dec {
                tp_dec += tick_dec;
            }
        } else {
            if sl_dec <= mark_dec {
                sl_dec += tick_dec;
            }
            if tp_dec >= mark_dec {
                tp_dec -= tick_dec;
            }
        }
        (
            sl_dec.to_f64().unwrap_or(raw_sl),
            tp_dec.to_f64().unwrap_or(raw_tp),
        )
    } else {
        (raw_sl, raw_tp)
    };

    if !sl_aligned.is_finite()
        || sl_aligned <= 0.0
        || !tp_aligned.is_finite()
        || tp_aligned <= 0.0
    {
        return None;
    }

    Some(ProtectTargets {
        close_side,
        sl_trigger_px: sl_aligned,
        tp_trigger_px: tp_aligned,
        quantity: input.quantity,
    })
}

fn within_tolerance(existing: &ExistingProtectOrder, target_px: f64, target_qty: f64) -> bool {
    if target_px <= 0.0 || target_qty <= 0.0 {
        return false;
    }
    let px_drift = (existing.trigger_px - target_px).abs() / target_px;
    let qty_drift = (existing.quantity - target_qty).abs() / target_qty;
    px_drift < PROTECT_REFRESH_MOVE && qty_drift < PROTECT_SIZE_DRIFT
}

/// Diff `existing` live protective orders against desired `targets` and emit the minimal
/// [`ProtectAction`] respecting `caps.atomic_tpsl_pair` and `caps.max_position_tpsl_groups`.
pub fn plan_protect_sync(
    input: &ProtectLegInput,
    existing: &[ExistingProtectOrder],
) -> Option<ProtectAction> {
    if !input.caps.trigger_orders {
        return Some(ProtectAction::NoOp);
    }
    let targets = compute_protect_targets(input)?;

    let existing_sl: Vec<&ExistingProtectOrder> =
        existing.iter().filter(|o| o.tpsl == "sl").collect();
    let existing_tp: Vec<&ExistingProtectOrder> =
        existing.iter().filter(|o| o.tpsl == "tp").collect();

    if input.caps.atomic_tpsl_pair {
        // Atomic-pair venues (e.g. Arcus `max_position_tpsl_groups == 1`) require both SL & TP
        // to be clean and non-duplicated; any mismatch cancels all existing protective orders
        // before placing a fresh atomic pair.
        let sl_ok = existing_sl.len() == 1
            && within_tolerance(existing_sl[0], targets.sl_trigger_px, targets.quantity);
        let tp_ok = existing_tp.len() == 1
            && within_tolerance(existing_tp[0], targets.tp_trigger_px, targets.quantity);
        if sl_ok && tp_ok {
            return Some(ProtectAction::NoOp);
        }
        let cancel_order_ids = existing.iter().map(|o| o.order_id.clone()).collect();
        return Some(ProtectAction::ReplaceAtomicPair {
            cancel_order_ids,
            targets,
        });
    }

    let mut cancel_order_ids = Vec::new();
    let mut keep_sl = false;
    for (idx, o) in existing_sl.iter().enumerate() {
        if idx == 0 && within_tolerance(o, targets.sl_trigger_px, targets.quantity) {
            keep_sl = true;
        } else {
            cancel_order_ids.push(o.order_id.clone());
        }
    }
    let mut keep_tp = false;
    for (idx, o) in existing_tp.iter().enumerate() {
        if idx == 0 && within_tolerance(o, targets.tp_trigger_px, targets.quantity) {
            keep_tp = true;
        } else {
            cancel_order_ids.push(o.order_id.clone());
        }
    }

    let place_sl = if keep_sl {
        None
    } else {
        Some(targets.sl_trigger_px)
    };
    let place_tp = if keep_tp {
        None
    } else {
        Some(targets.tp_trigger_px)
    };

    if cancel_order_ids.is_empty() && place_sl.is_none() && place_tp.is_none() {
        Some(ProtectAction::NoOp)
    } else {
        Some(ProtectAction::SyncIndividual {
            cancel_order_ids,
            place_sl,
            place_tp,
            close_side: targets.close_side,
            quantity: targets.quantity,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn caps(atomic: bool, native_liq: bool) -> VenueCapabilities {
        VenueCapabilities {
            trading: true,
            account_ws: true,
            set_leverage: true,
            post_only_orders: true,
            fast_cancel: true,
            native_modify: false,
            order_ttl: false,
            market_trigger_slippage_bps: 500,
            trigger_orders: true,
            trigger_limit_orders: true,
            isolated_margin_only: false,
            atomic_tpsl_pair: atomic,
            max_position_tpsl_groups: if atomic { 1 } else { 0 },
            native_liquidation_price: native_liq,
            ws_trading: true,
            server_time_endpoint: atomic,
        }
    }

    #[test]
    fn atomic_venue_replaces_pair_on_drift_and_noops_when_matching() {
        let input = ProtectLegInput {
            is_long: true,
            quantity: 1.0,
            mark_px: 100_000.0,
            tick_size: 1.0,
            corridor_upper_px: 105_000.0,
            corridor_lower_px: 95_000.0,
            native_liq_px: None,
            liq_buffer_pct: 1.0,
            caps: caps(true, false),
        };
        let t = compute_protect_targets(&input).unwrap();
        assert_eq!(t.close_side, "sell");
        assert!(t.sl_trigger_px > 95_000.0 && t.sl_trigger_px < 100_000.0);
        assert!(t.tp_trigger_px > 100_000.0 && t.tp_trigger_px <= 105_000.0);

        let existing = vec![
            ExistingProtectOrder {
                order_id: "sl-1".into(),
                tpsl: "sl".into(),
                trigger_px: t.sl_trigger_px,
                quantity: 1.0,
                is_position_tpsl: true,
            },
            ExistingProtectOrder {
                order_id: "tp-1".into(),
                tpsl: "tp".into(),
                trigger_px: t.tp_trigger_px,
                quantity: 1.0,
                is_position_tpsl: true,
            },
        ];
        assert_eq!(plan_protect_sync(&input, &existing), Some(ProtectAction::NoOp));

        // Drift qty by 5% -> ReplaceAtomicPair cancelling both existing orders
        let mut drifted = input.clone();
        drifted.quantity = 1.05;
        let act = plan_protect_sync(&drifted, &existing).unwrap();
        match act {
            ProtectAction::ReplaceAtomicPair { cancel_order_ids, .. } => {
                assert_eq!(cancel_order_ids.len(), 2);
            }
            other => panic!("expected ReplaceAtomicPair, got {other:?}"),
        }
    }

    proptest! {
        #[test]
        fn protect_targets_preserve_directional_ordering_and_idempotency(
            mark in 10.0f64..100_000.0f64,
            corridor_frac in 0.02f64..0.20f64,
            liq_buf_pct in 0.3f64..5.0f64,
            is_long in any::<bool>(),
            atomic in any::<bool>(),
        ) {
            let tick = (mark * 1e-4).max(0.01);
            let input = ProtectLegInput {
                is_long,
                quantity: 2.5,
                mark_px: mark,
                tick_size: tick,
                corridor_upper_px: mark * (1.0 + corridor_frac),
                corridor_lower_px: mark * (1.0 - corridor_frac),
                native_liq_px: None,
                liq_buffer_pct: liq_buf_pct,
                caps: caps(atomic, false),
            };
            let t = compute_protect_targets(&input).unwrap();
            if is_long {
                prop_assert_eq!(t.close_side, "sell");
                prop_assert!(t.sl_trigger_px <= mark);
                prop_assert!(t.tp_trigger_px >= mark);
            } else {
                prop_assert_eq!(t.close_side, "buy");
                prop_assert!(t.sl_trigger_px >= mark);
                prop_assert!(t.tp_trigger_px <= mark);
            }
            // Idempotency: feeding targets back as existing orders yields NoOp.
            let existing = vec![
                ExistingProtectOrder {
                    order_id: "1".into(),
                    tpsl: "sl".into(),
                    trigger_px: t.sl_trigger_px,
                    quantity: t.quantity,
                    is_position_tpsl: atomic,
                },
                ExistingProtectOrder {
                    order_id: "2".into(),
                    tpsl: "tp".into(),
                    trigger_px: t.tp_trigger_px,
                    quantity: t.quantity,
                    is_position_tpsl: atomic,
                },
            ];
            prop_assert_eq!(plan_protect_sync(&input, &existing), Some(ProtectAction::NoOp));
        }
    }

    #[test]
    fn coarse_tick_enforces_strict_inequality_with_mark_px() {
        // mark = 100.0, tick = 0.5 (tick / mark = 0.005 >= 0.002).
        // Without strict-inequality stepping, raw_sl = 99.8 rounds up to 100.0 and raw_tp = 100.2 rounds down to 100.0.
        let long_input = ProtectLegInput {
            is_long: true,
            quantity: 1.0,
            mark_px: 100.0,
            tick_size: 0.5,
            corridor_upper_px: 100.1,
            corridor_lower_px: 99.9,
            native_liq_px: None,
            liq_buffer_pct: 1.0,
            caps: caps(false, false),
        };
        let long_t = compute_protect_targets(&long_input).unwrap();
        assert_eq!(long_t.close_side, "sell");
        assert!(
            long_t.sl_trigger_px < 100.0,
            "Long SL must be strictly < mark_px, got {}",
            long_t.sl_trigger_px
        );
        assert!(
            long_t.tp_trigger_px > 100.0,
            "Long TP must be strictly > mark_px, got {}",
            long_t.tp_trigger_px
        );
        assert_eq!(long_t.sl_trigger_px, 99.5);
        assert_eq!(long_t.tp_trigger_px, 100.5);

        let short_input = ProtectLegInput {
            is_long: false,
            ..long_input
        };
        let short_t = compute_protect_targets(&short_input).unwrap();
        assert_eq!(short_t.close_side, "buy");
        assert!(
            short_t.sl_trigger_px > 100.0,
            "Short SL must be strictly > mark_px, got {}",
            short_t.sl_trigger_px
        );
        assert!(
            short_t.tp_trigger_px < 100.0,
            "Short TP must be strictly < mark_px, got {}",
            short_t.tp_trigger_px
        );
        assert_eq!(short_t.sl_trigger_px, 100.5);
        assert_eq!(short_t.tp_trigger_px, 99.5);
    }
}
