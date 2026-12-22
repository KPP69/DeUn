//! Parameter-blind, guardrail-enforced helpers for dual-leg and protective
//! TP/SL order placement.
//!
//! All validators in this module are pure and venue-agnostic: they reject
//! non-finite or non-positive quantities/prices, mismatched pair metadata, and
//! inverted directional TP/SL trigger ordering before any venue adapter is
//! touched.

use super::{validate_pre_trade_notional, PlaceIntent};

/// Validate directional ordering of protective TP/SL trigger prices relative
/// to position side (`is_long`) and an optional entry/mark `reference_px`.
///
/// Invariants enforced:
/// - Every provided price (`sl_trigger_px`, `tp_trigger_px`, `reference_px`)
///   must be strictly finite and `> 0.0`.
/// - Long position (`is_long == true`, closed by `"sell"`):
///   - `sl < reference_px` (when both provided)
///   - `reference_px < tp` (when both provided)
///   - `sl < tp` (when both provided)
/// - Short position (`is_long == false`, closed by `"buy"`):
///   - `tp < reference_px` (when both provided)
///   - `reference_px < sl` (when both provided)
///   - `tp < sl` (when both provided)
pub fn validate_tpsl_ordering(
    is_long: bool,
    sl_trigger_px: Option<f64>,
    tp_trigger_px: Option<f64>,
    reference_px: Option<f64>,
) -> Result<(), String> {
    if let Some(ref_px) = reference_px {
        if !ref_px.is_finite() || ref_px <= 0.0 {
            return Err("参考价（开仓价/标记价）必须为有限正数".to_string());
        }
    }
    if let Some(sl) = sl_trigger_px {
        if !sl.is_finite() || sl <= 0.0 {
            return Err("止损触发价必须为有限正数".to_string());
        }
    }
    if let Some(tp) = tp_trigger_px {
        if !tp.is_finite() || tp <= 0.0 {
            return Err("止盈触发价必须为有限正数".to_string());
        }
    }

    if is_long {
        if let (Some(sl), Some(ref_px)) = (sl_trigger_px, reference_px) {
            if sl.partial_cmp(&ref_px) != Some(std::cmp::Ordering::Less) {
                return Err(format!(
                    "多仓止损触发价 ({sl}) 必须严格低于参考价 ({ref_px})"
                ));
            }
        }
        if let (Some(tp), Some(ref_px)) = (tp_trigger_px, reference_px) {
            if ref_px.partial_cmp(&tp) != Some(std::cmp::Ordering::Less) {
                return Err(format!(
                    "多仓止盈触发价 ({tp}) 必须严格高于参考价 ({ref_px})"
                ));
            }
        }
        if let (Some(sl), Some(tp)) = (sl_trigger_px, tp_trigger_px) {
            if sl.partial_cmp(&tp) != Some(std::cmp::Ordering::Less) {
                return Err(format!(
                    "多仓止损触发价 ({sl}) 必须严格低于止盈触发价 ({tp})"
                ));
            }
        }
    } else {
        if let (Some(tp), Some(ref_px)) = (tp_trigger_px, reference_px) {
            if tp.partial_cmp(&ref_px) != Some(std::cmp::Ordering::Less) {
                return Err(format!(
                    "空仓止盈触发价 ({tp}) 必须严格低于参考价 ({ref_px})"
                ));
            }
        }
        if let (Some(sl), Some(ref_px)) = (sl_trigger_px, reference_px) {
            if ref_px.partial_cmp(&sl) != Some(std::cmp::Ordering::Less) {
                return Err(format!(
                    "空仓止损触发价 ({sl}) 必须严格高于参考价 ({ref_px})"
                ));
            }
        }
        if let (Some(sl), Some(tp)) = (sl_trigger_px, tp_trigger_px) {
            if tp.partial_cmp(&sl) != Some(std::cmp::Ordering::Less) {
                return Err(format!(
                    "空仓止盈触发价 ({tp}) 必须严格低于止损触发价 ({sl})"
                ));
            }
        }
    }

    Ok(())
}

/// Guardrail validation for a paired protective `(SL, TP)` bracket before
/// routing to any venue adapter (atomic pair or fallback dual `place_order`).
///
/// The closing order `side` determines position direction:
/// - `"sell"` closes a **long** position (`sl < [ref <] tp`).
/// - `"buy"` closes a **short** position (`tp < [ref <] sl`).
pub fn validate_tpsl_pair_guardrails(
    sl_intent: &PlaceIntent,
    tp_intent: &PlaceIntent,
    reference_px: Option<f64>,
) -> Result<(), String> {
    if sl_intent.account_id.trim().is_empty() || tp_intent.account_id.trim().is_empty() {
        return Err("止盈止损配对订单必须指定有效账户".to_string());
    }
    if sl_intent.account_id != tp_intent.account_id {
        return Err("止盈止损配对订单必须属于同一账户".to_string());
    }

    let sl_sym = sl_intent.symbol.trim();
    let tp_sym = tp_intent.symbol.trim();
    if sl_sym.is_empty() || tp_sym.is_empty() {
        return Err("止盈止损配对订单必须指定有效标的".to_string());
    }
    if !sl_sym.eq_ignore_ascii_case(tp_sym) {
        return Err("止盈止损配对订单必须针对同一标的".to_string());
    }

    if sl_intent.side != "buy" && sl_intent.side != "sell" {
        return Err("下单方向只能是 buy 或 sell".to_string());
    }
    if sl_intent.side != tp_intent.side {
        return Err("止盈止损配对订单的平仓方向必须一致".to_string());
    }

    if !sl_intent.reduce_only || !tp_intent.reduce_only {
        return Err("止盈止损配对订单必须为只减仓（reduce_only）".to_string());
    }

    if !matches!(sl_intent.tpsl.as_deref(), None | Some("sl")) {
        return Err("止损腿的 tpsl 字段必须为 sl 或空".to_string());
    }
    if !matches!(tp_intent.tpsl.as_deref(), None | Some("tp")) {
        return Err("止盈腿的 tpsl 字段必须为 tp 或空".to_string());
    }

    if !sl_intent.quantity.is_finite() || sl_intent.quantity <= 0.0 {
        return Err("止损订单数量必须为有限正数".to_string());
    }
    if !tp_intent.quantity.is_finite() || tp_intent.quantity <= 0.0 {
        return Err("止盈订单数量必须为有限正数".to_string());
    }
    if !sl_intent.price.is_finite() || sl_intent.price <= 0.0 {
        return Err("止损订单委托价必须为有限正数".to_string());
    }
    if !tp_intent.price.is_finite() || tp_intent.price <= 0.0 {
        return Err("止盈订单委托价必须为有限正数".to_string());
    }

    let sl_trigger = sl_intent
        .trigger_px
        .ok_or_else(|| "止损腿缺少触发价 trigger_px".to_string())?;
    let tp_trigger = tp_intent
        .trigger_px
        .ok_or_else(|| "止盈腿缺少触发价 trigger_px".to_string())?;

    // Closing side `"sell"` protects a long position; `"buy"` protects a short position.
    let is_long = sl_intent.side == "sell";
    validate_tpsl_ordering(is_long, Some(sl_trigger), Some(tp_trigger), reference_px)
}

/// Parameter-blind guardrail validation for a single hedge or protective leg
/// order input.
///
/// Enforces:
/// - `side` is strictly `"buy"` or `"sell"`.
/// - `quantity` and `price` are strictly finite and `> 0.0`.
/// - Pre-trade notional ceiling via `validate_pre_trade_notional` (bypassed for
///   `reduce_only` closes).
/// - Trigger price & `tpsl` tag consistency, plus directional ordering against
///   `reference_px` when both are provided.
pub fn validate_hedge_order_inputs(
    side: &str,
    quantity: f64,
    price: f64,
    reduce_only: bool,
    trigger_px: Option<f64>,
    tpsl: Option<&str>,
    reference_px: Option<f64>,
) -> Result<(), String> {
    if side != "buy" && side != "sell" {
        return Err("下单方向只能是 buy 或 sell".to_string());
    }
    if !quantity.is_finite() || quantity <= 0.0 {
        return Err("订单数量必须为有限正数".to_string());
    }
    if !price.is_finite() || price <= 0.0 {
        return Err("订单价格必须为有限正数".to_string());
    }
    validate_pre_trade_notional(quantity, Some(price), reduce_only)?;

    match (trigger_px, tpsl) {
        (Some(trig), Some("sl")) => {
            let is_long = side == "sell";
            validate_tpsl_ordering(is_long, Some(trig), None, reference_px)?;
        }
        (Some(trig), Some("tp")) => {
            let is_long = side == "sell";
            validate_tpsl_ordering(is_long, None, Some(trig), reference_px)?;
        }
        (Some(_), _) => {
            return Err("触发单必须指定 tpsl 为 tp 或 sl".to_string());
        }
        (None, Some(_)) => {
            return Err("tpsl 需要配合 triggerPx 使用".to_string());
        }
        (None, None) => {}
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::MAX_SINGLE_ORDER_NOTIONAL_USD;
    use proptest::prelude::*;

    fn mk_intent(
        account_id: &str,
        symbol: &str,
        side: &str,
        quantity: f64,
        price: f64,
        trigger_px: Option<f64>,
        tpsl: Option<&str>,
    ) -> PlaceIntent {
        PlaceIntent {
            account_id: account_id.to_string(),
            symbol: symbol.to_string(),
            side: side.to_string(),
            order_type: "market".to_string(),
            quantity,
            price,
            reduce_only: true,
            trigger_px,
            tpsl: tpsl.map(str::to_string),
            is_market: Some(true),
            trigger_is_market: Some(true),
            origin: "protect:test".to_string(),
            client_order_id: None,
            trigger_slippage_bps: Some(500),
        }
    }

    #[test]
    fn valid_long_and_short_tpsl_pairs_pass() {
        // Long position -> closing side "sell": sl (90) < ref (100) < tp (120)
        let long_sl = mk_intent("acc-1", "BTC", "sell", 0.5, 90.0, Some(90.0), Some("sl"));
        let long_tp = mk_intent("acc-1", "BTC", "sell", 0.5, 120.0, Some(120.0), Some("tp"));
        assert!(validate_tpsl_pair_guardrails(&long_sl, &long_tp, Some(100.0)).is_ok());
        assert!(validate_tpsl_pair_guardrails(&long_sl, &long_tp, None).is_ok());

        // Short position -> closing side "buy": tp (80) < ref (100) < sl (110)
        let short_sl = mk_intent("acc-1", "ETH", "buy", 2.0, 110.0, Some(110.0), Some("sl"));
        let short_tp = mk_intent("acc-1", "ETH", "buy", 2.0, 80.0, Some(80.0), Some("tp"));
        assert!(validate_tpsl_pair_guardrails(&short_sl, &short_tp, Some(100.0)).is_ok());
        assert!(validate_tpsl_pair_guardrails(&short_sl, &short_tp, None).is_ok());
    }

    #[test]
    fn inverted_or_equal_tpsl_ordering_is_rejected() {
        // Long with sl >= tp
        let sl = mk_intent("acc-1", "BTC", "sell", 1.0, 110.0, Some(110.0), Some("sl"));
        let tp = mk_intent("acc-1", "BTC", "sell", 1.0, 105.0, Some(105.0), Some("tp"));
        assert!(validate_tpsl_pair_guardrails(&sl, &tp, None).is_err());
        assert!(validate_tpsl_pair_guardrails(&sl, &tp, Some(100.0)).is_err());

        // Long with sl < tp, but ref <= sl (SL above mark)
        let sl2 = mk_intent("acc-1", "BTC", "sell", 1.0, 105.0, Some(105.0), Some("sl"));
        let tp2 = mk_intent("acc-1", "BTC", "sell", 1.0, 120.0, Some(120.0), Some("tp"));
        assert!(validate_tpsl_pair_guardrails(&sl2, &tp2, Some(100.0)).is_err());

        // Short with tp >= sl
        let s_sl = mk_intent("acc-1", "BTC", "buy", 1.0, 95.0, Some(95.0), Some("sl"));
        let s_tp = mk_intent("acc-1", "BTC", "buy", 1.0, 105.0, Some(105.0), Some("tp"));
        assert!(validate_tpsl_pair_guardrails(&s_sl, &s_tp, None).is_err());
        assert!(validate_tpsl_pair_guardrails(&s_sl, &s_tp, Some(100.0)).is_err());

        // Equal trigger prices rejected for both sides
        let eq_sl = mk_intent("acc-1", "BTC", "sell", 1.0, 100.0, Some(100.0), Some("sl"));
        let eq_tp = mk_intent("acc-1", "BTC", "sell", 1.0, 100.0, Some(100.0), Some("tp"));
        assert!(validate_tpsl_pair_guardrails(&eq_sl, &eq_tp, None).is_err());
    }

    #[test]
    fn non_finite_non_positive_and_mismatched_pair_inputs_rejected() {
        let base_sl = mk_intent("acc-1", "BTC", "sell", 1.0, 90.0, Some(90.0), Some("sl"));
        let base_tp = mk_intent("acc-1", "BTC", "sell", 1.0, 110.0, Some(110.0), Some("tp"));

        for bad in [0.0, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut sl = mk_intent("acc-1", "BTC", "sell", bad, 90.0, Some(90.0), Some("sl"));
            assert!(validate_tpsl_pair_guardrails(&sl, &base_tp, Some(100.0)).is_err());

            sl.quantity = 1.0;
            sl.trigger_px = Some(bad);
            assert!(validate_tpsl_pair_guardrails(&sl, &base_tp, Some(100.0)).is_err());

            assert!(validate_tpsl_pair_guardrails(&base_sl, &base_tp, Some(bad)).is_err());
        }

        // Mismatched account / symbol / side
        let diff_acct = mk_intent("acc-2", "BTC", "sell", 1.0, 110.0, Some(110.0), Some("tp"));
        assert!(validate_tpsl_pair_guardrails(&base_sl, &diff_acct, None).is_err());

        let diff_sym = mk_intent("acc-1", "ETH", "sell", 1.0, 110.0, Some(110.0), Some("tp"));
        assert!(validate_tpsl_pair_guardrails(&base_sl, &diff_sym, None).is_err());

        let diff_side = mk_intent("acc-1", "BTC", "buy", 1.0, 110.0, Some(110.0), Some("tp"));
        assert!(validate_tpsl_pair_guardrails(&base_sl, &diff_side, None).is_err());

        // Missing trigger_px or swapped tpsl tags
        let no_trig = mk_intent("acc-1", "BTC", "sell", 1.0, 90.0, None, Some("sl"));
        assert!(validate_tpsl_pair_guardrails(&no_trig, &base_tp, None).is_err());

        let bad_tag = mk_intent("acc-1", "BTC", "sell", 1.0, 90.0, Some(90.0), Some("tp"));
        assert!(validate_tpsl_pair_guardrails(&bad_tag, &base_tp, None).is_err());

        // Non-reduce-only SL or TP must be rejected if called directly
        let mut non_ro_sl = mk_intent("acc-1", "BTC", "sell", 1.0, 90.0, Some(90.0), Some("sl"));
        non_ro_sl.reduce_only = false;
        assert!(validate_tpsl_pair_guardrails(&non_ro_sl, &base_tp, None).is_err());

        let mut non_ro_tp = mk_intent("acc-1", "BTC", "sell", 1.0, 110.0, Some(110.0), Some("tp"));
        non_ro_tp.reduce_only = false;
        assert!(validate_tpsl_pair_guardrails(&base_sl, &non_ro_tp, None).is_err());
    }

    #[test]
    fn hedge_order_inputs_enforces_notional_and_trigger_rules() {
        assert!(validate_hedge_order_inputs("buy", 1.0, 50_000.0, false, None, None, None).is_ok());
        assert!(validate_hedge_order_inputs("long", 1.0, 50_000.0, false, None, None, None).is_err());
        // Notional ceiling blocks non-reduce-only, permits reduce-only
        let over_qty = (MAX_SINGLE_ORDER_NOTIONAL_USD / 100.0) + 1.0;
        assert!(validate_hedge_order_inputs("buy", over_qty, 100.0, false, None, None, None).is_err());
        assert!(validate_hedge_order_inputs("sell", over_qty, 100.0, true, None, None, None).is_ok());
        // Trigger without tpsl or tpsl without trigger
        assert!(validate_hedge_order_inputs("sell", 1.0, 90.0, true, Some(90.0), None, None).is_err());
        assert!(validate_hedge_order_inputs("sell", 1.0, 90.0, true, None, Some("sl"), None).is_err());
        // Directional check with reference_px
        assert!(
            validate_hedge_order_inputs("sell", 1.0, 90.0, true, Some(90.0), Some("sl"), Some(100.0))
                .is_ok()
        );
        assert!(
            validate_hedge_order_inputs("sell", 1.0, 110.0, true, Some(110.0), Some("sl"), Some(100.0))
                .is_err()
        );
    }

    proptest! {
        #[test]
        fn prop_long_tpsl_pair_ordering(
            sl in 0.01f64..1_000_000.0,
            ref_px in 0.01f64..1_000_000.0,
            tp in 0.01f64..1_000_000.0,
            qty in 0.0001f64..1_000.0,
        ) {
            let sl_intent = mk_intent("acc-p", "BTC", "sell", qty, sl, Some(sl), Some("sl"));
            let tp_intent = mk_intent("acc-p", "BTC", "sell", qty, tp, Some(tp), Some("tp"));
            let res_with_ref = validate_tpsl_pair_guardrails(&sl_intent, &tp_intent, Some(ref_px));
            prop_assert_eq!(res_with_ref.is_ok(), sl < ref_px && ref_px < tp);

            let res_no_ref = validate_tpsl_pair_guardrails(&sl_intent, &tp_intent, None);
            prop_assert_eq!(res_no_ref.is_ok(), sl < tp);
        }

        #[test]
        fn prop_short_tpsl_pair_ordering(
            tp in 0.01f64..1_000_000.0,
            ref_px in 0.01f64..1_000_000.0,
            sl in 0.01f64..1_000_000.0,
            qty in 0.0001f64..1_000.0,
        ) {
            let sl_intent = mk_intent("acc-p", "BTC", "buy", qty, sl, Some(sl), Some("sl"));
            let tp_intent = mk_intent("acc-p", "BTC", "buy", qty, tp, Some(tp), Some("tp"));
            let res_with_ref = validate_tpsl_pair_guardrails(&sl_intent, &tp_intent, Some(ref_px));
            prop_assert_eq!(res_with_ref.is_ok(), tp < ref_px && ref_px < sl);

            let res_no_ref = validate_tpsl_pair_guardrails(&sl_intent, &tp_intent, None);
            prop_assert_eq!(res_no_ref.is_ok(), tp < sl);
        }

        #[test]
        fn prop_non_positive_qty_or_trigger_always_rejected(
            bad in -1_000_000.0f64..=0.0,
            good in 1.0f64..1_000.0,
        ) {
            let sl_bad_qty = mk_intent("acc-p", "BTC", "sell", bad, good, Some(good), Some("sl"));
            let tp_good = mk_intent("acc-p", "BTC", "sell", 1.0, good + 10.0, Some(good + 10.0), Some("tp"));
            prop_assert!(validate_tpsl_pair_guardrails(&sl_bad_qty, &tp_good, None).is_err());

            let sl_bad_trig = mk_intent("acc-p", "BTC", "sell", 1.0, good, Some(bad), Some("sl"));
            prop_assert!(validate_tpsl_pair_guardrails(&sl_bad_trig, &tp_good, None).is_err());

            prop_assert!(validate_hedge_order_inputs("buy", bad, good, false, None, None, None).is_err());
            prop_assert!(validate_hedge_order_inputs("buy", good, bad, false, None, None, None).is_err());
        }

        #[test]
        fn prop_hedge_order_inputs_notional_and_trigger_invariants(
            is_buy in any::<bool>(),
            reduce_only in any::<bool>(),
            qty in 0.01f64..100_000.0,
            price in 0.01f64..100_000.0,
            trig in 0.01f64..100_000.0,
            ref_px in 0.01f64..100_000.0,
            is_tp in any::<bool>(),
        ) {
            let side = if is_buy { "buy" } else { "sell" };
            let tpsl = if is_tp { "tp" } else { "sl" };
            let res = validate_hedge_order_inputs(
                side,
                qty,
                price,
                reduce_only,
                Some(trig),
                Some(tpsl),
                Some(ref_px),
            );
            let notional_ok = reduce_only || (qty * price <= MAX_SINGLE_ORDER_NOTIONAL_USD);
            let dir_ok = match (is_buy, is_tp) {
                (false, false) => trig < ref_px, // long SL
                (false, true) => ref_px < trig,  // long TP
                (true, true) => trig < ref_px,   // short TP
                (true, false) => ref_px < trig,  // short SL
            };
            prop_assert_eq!(res.is_ok(), notional_ok && dir_ok);
        }
    }
}
