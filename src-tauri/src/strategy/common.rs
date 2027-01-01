//! Shared strategy primitives used by both `strategy/spread/` and `strategy/rotation/`.
//!
//! Architectural boundary: `strategy/spread/` and `strategy/rotation/` MUST NOT
//! import each other directly; any shared fail-closed symbol resolution, lease
//! flat-release, live health observation, or tranche accounting lives here.

use crate::core::types::AccountLive;
use crate::market::catalog::MarketCatalog;
use crate::strategy::arbiter::{verify_confirmed_flat, FlatCheckInput};
use crate::strategy::runtime::RunnerDeps;
use crate::strategy::{resolve_flat_check_symbols_and_steps, StrategyInstance};

/// Snapshot of one leg's live account health and position observation.
#[derive(Clone, Debug)]
pub struct LegLiveSnapshot {
    pub live: Option<AccountLive>,
    pub healthy: bool,
}

/// Fail-closed check for whether a leg's live account snapshot is connected and non-degraded.
pub fn is_live_snapshot_healthy(live: Option<&AccountLive>) -> bool {
    live.is_some_and(|l| l.status == "connected" && !l.degraded && l.ts > 0)
}

/// Resolve a single leg's venue-native symbol from `catalog` by matching `base_symbol`
/// (case-insensitive) for `exchange_id`. Returns `None` if missing or ambiguous.
pub fn lookup_venue_native_symbol(
    catalog: &MarketCatalog,
    exchange_id: &str,
    base_symbol: &str,
) -> Option<String> {
    let base = base_symbol.trim();
    if base.is_empty() {
        return None;
    }
    let matches: Vec<String> = catalog
        .list_exchange(exchange_id)
        .into_iter()
        .filter(|m| m.base_symbol.eq_ignore_ascii_case(base))
        .map(|m| m.symbol)
        .collect();
    if matches.len() == 1 {
        matches.into_iter().next()
    } else {
        None
    }
}

/// Resolve `(leg_a_symbol, leg_b_symbol)` and backfill `leg_a_opt` / `leg_b_opt` from
/// `inst.leg_*.symbol` or `catalog` when missing. Fails closed with `Err(reason)` if a leg
/// has no persisted/instance symbol and cannot be uniquely resolved from `catalog`.
pub fn resolve_pair_leg_symbols(
    catalog: &MarketCatalog,
    leg_a_opt: &mut Option<String>,
    leg_b_opt: &mut Option<String>,
    inst: &StrategyInstance,
    base_symbol: &str,
) -> Result<(String, String), String> {
    let resolve_one = |current: &mut Option<String>,
                       inst_sym: &str,
                       exchange_id: &str,
                       label: &str|
     -> Result<String, String> {
        if let Some(s) = current.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            return Ok(s.to_string());
        }
        let base = base_symbol.trim();
        let inst_trimmed = inst_sym.trim();
        if !inst_trimmed.is_empty()
            && catalog.list_exchange(exchange_id).into_iter().any(|m| {
                m.symbol.eq_ignore_ascii_case(inst_trimmed)
                    && m.base_symbol.eq_ignore_ascii_case(base)
            })
        {
            *current = Some(inst_trimmed.to_string());
            return Ok(inst_trimmed.to_string());
        }
        if let Some(native) = lookup_venue_native_symbol(catalog, exchange_id, base) {
            *current = Some(native.clone());
            return Ok(native);
        }
        Err(format!(
            "{label} ({exchange_id}) 缺失原生交易对且无法从目录唯一解析 {base}，已暂停保护"
        ))
    };

    let sym_a = resolve_one(leg_a_opt, &inst.leg_a.symbol, &inst.leg_a.exchange_id, "A 腿")?;
    let sym_b = resolve_one(leg_b_opt, &inst.leg_b.symbol, &inst.leg_b.exchange_id, "B 腿")?;
    Ok((sym_a, sym_b))
}

/// Attempt to release `inst`'s pair lease if and only if both legs are confirmed flat
/// with no in-flight or unresolved orders for `strategy:{id}`.
pub fn try_release_lease_if_confirmed_flat(deps: &RunnerDeps, inst: &StrategyInstance) {
    let live_a = deps.exec.sync.get_live(&inst.leg_a.account_id);
    let live_b = deps.exec.sync.get_live(&inst.leg_b.account_id);
    let origin = format!("strategy:{}", inst.id);
    let has_inflight = deps.exec.orders.has_active_for_origin(&origin);
    let has_unresolved = deps.exec.orders.has_any_unresolved_for_origin(&origin);
    let fallback = inst.active_symbol.as_deref().unwrap_or("");
    let (sym_a, sym_b, step_a, step_b) =
        resolve_flat_check_symbols_and_steps(&deps.db, &deps.exec.catalog, inst, fallback);
    if let Some(proof) = verify_confirmed_flat(FlatCheckInput {
        acc_a: &inst.leg_a.account_id,
        acc_b: &inst.leg_b.account_id,
        strategy_id: &inst.id,
        sym_a: &sym_a,
        sym_b: &sym_b,
        live_a: live_a.as_ref(),
        live_b: live_b.as_ref(),
        step_a,
        step_b,
        has_inflight_order: has_inflight,
        has_unresolved_for_origin: has_unresolved,
    }) {
        deps.pair_leases.release_to_settling_if_confirmed_flat(proof, crate::core::util::now_ms());
    }
}

/// Resolve per-leg native symbols and step sizes for an arbitrary `(acc_a, acc_b)` lease
/// using live exchange IDs and catalog metadata (handles deleted strategies or account-changed
/// strategies where `inst.leg_a/leg_b` no longer match the lease key).
pub fn resolve_lease_symbols_and_steps_by_accounts(
    catalog: &crate::market::catalog::MarketCatalog,
    live_a: Option<&crate::core::types::AccountLive>,
    live_b: Option<&crate::core::types::AccountLive>,
    base_symbol: &str,
) -> (String, String, f64, f64) {
    let base = base_symbol.trim();
    let resolve_leg = |live: Option<&crate::core::types::AccountLive>| -> (String, f64) {
        let Some(lv) = live else {
            return (base.to_string(), 0.0);
        };
        if base.is_empty() {
            return (String::new(), 0.0);
        }
        let ex = lv.adapter_id.as_str();
        let norm_base = crate::core::symbol::normalize_base_symbol(base);
        let sym = if let Some(inst) = catalog.get_exact(ex, base) {
            inst.symbol
        } else if let Some(native) = lookup_venue_native_symbol(catalog, ex, &norm_base) {
            native
        } else if let Some(prefix) = crate::venues::by_id(ex).and_then(|v| v.symbol_prefix()) {
            let trimmed = norm_base.trim();
            if trimmed.to_ascii_lowercase().starts_with(&prefix.to_ascii_lowercase()) {
                trimmed.to_string()
            } else {
                format!("{prefix}{trimmed}")
            }
        } else {
            base_symbol.trim().to_string()
        };
        let step = catalog
            .get_exact(ex, &sym)
            .and_then(|i| i.step_size)
            .filter(|s| s.is_finite() && *s > 0.0)
            .unwrap_or(0.0);
        (sym, step)
    };
    let (sym_a, step_a) = resolve_leg(live_a);
    let (sym_b, step_b) = resolve_leg(live_b);
    (sym_a, sym_b, step_a, step_b)
}

/// Safe fail-closed lease release for strategy delete / leg-change / dry-run / manual close.
/// Never bypasses `verify_confirmed_flat`: if either leg still holds a position, has in-flight
/// or unresolved orders, or is degraded/disconnected, retains the lease for background reconciliation.
pub fn try_release_strategy_lease_if_flat(
    db: &crate::data_engine::DataEngine,
    exec: &crate::execution::ExecDeps,
    pair_leases: &crate::strategy::arbiter::PairLeaseManager,
    inst_opt: Option<&StrategyInstance>,
    strategy_id: &str,
) -> bool {
    let Some((key, lease)) = pair_leases.find_lease_for_strategy(strategy_id) else {
        return true;
    };
    let Some((acc_a, acc_b)) = key.split_once('|') else {
        return false;
    };
    let live_a = exec.sync.get_live(acc_a);
    let live_b = exec.sync.get_live(acc_b);
    let origin = format!("strategy:{strategy_id}");
    let has_inflight = exec.orders.has_active_for_origin(&origin);
    let has_unresolved = exec.orders.has_any_unresolved_for_origin(&origin);
    let (sym_a, sym_b, step_a, step_b) = match inst_opt {
        Some(inst)
            if crate::strategy::pairs::canonical_pair_key(
                &inst.leg_a.account_id,
                &inst.leg_b.account_id,
            ) == key =>
        {
            let (sa, sb, sta, stb) =
                resolve_flat_check_symbols_and_steps(db, &exec.catalog, inst, &lease.symbol);
            if inst.leg_a.account_id == acc_a {
                (sa, sb, sta, stb)
            } else {
                (sb, sa, stb, sta)
            }
        }
        _ => resolve_lease_symbols_and_steps_by_accounts(
            &exec.catalog,
            live_a.as_ref(),
            live_b.as_ref(),
            &lease.symbol,
        ),
    };
    if let Some(proof) = verify_confirmed_flat(FlatCheckInput {
        acc_a,
        acc_b,
        strategy_id,
        sym_a: &sym_a,
        sym_b: &sym_b,
        live_a: live_a.as_ref(),
        live_b: live_b.as_ref(),
        step_a,
        step_b,
        has_inflight_order: has_inflight,
        has_unresolved_for_origin: has_unresolved,
    }) {
        pair_leases.release_if_confirmed_flat(proof)
    } else {
        tracing::warn!(
            strategy_id = %strategy_id,
            pair_key = %key,
            symbol = %lease.symbol,
            "策略租约核销暂缓：账户降级、存在持仓或在途未决订单，保留租约交后台对账确认空仓后自动释放"
        );
        false
    }
}
