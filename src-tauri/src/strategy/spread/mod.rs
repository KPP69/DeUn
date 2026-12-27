//! Strategy 1 (`spread` — mean reversion): completely self-contained module
//! owning its signal evaluator, 24h premium recorder, auto-mode pool & ranking,
//! readiness gate, execution loop, and rescue slippage policy.
//!
//! Self-contained mean-reversion spread strategy (`spread`).

pub mod auto_pool;
pub mod engine;
pub mod premium;
pub mod rate_guard;
pub mod signal;
#[cfg(test)]
mod tests;

pub use signal::*;

use crate::strategy::arbiter::{strategy_kind_label, PairAccess};
use crate::strategy::rescue;
use crate::strategy::runtime::{self, RunnerDeps};
use crate::strategy::StrategyInstance;

/// Starting slippage (bps) for Strategy 1 exposure rescue & manual flatten.
pub fn hedge_slippage_bps(inst: &StrategyInstance) -> f64 {
    inst.params.effective_hedge_slippage_bps()
}

/// Strategy 1 rescue policy passed explicitly to parameter-blind `rescue` helpers.
pub fn rescue_policy(inst: &StrategyInstance) -> rescue::RescuePolicy {
    rescue::RescuePolicy {
        base_slippage_bps: hedge_slippage_bps(inst),
        leverage_a: inst.params.leverage_a,
        leverage_b: inst.params.leverage_b,
    }
}

/// Run one evaluation/execution tick for a Strategy 1 (`spread`) instance.
pub async fn run_tick(
    deps: &RunnerDeps,
    base: &StrategyInstance,
    now: i64,
    acquire_lease: bool,
    master_on: bool,
) {
    // Plane 1: 24x7 read-only ring hydration runs regardless of sibling lease state.
    auto_pool::prewarm_auto_rings_async(deps, base).await;

    // Hard multi-strategy entry gate: when a sibling strategy in the same AB pair
    // holds the exclusive position lease, this strategy MUST stay strictly read-only
    // (no leverage writes, no orphan rescue, no auto recovery hijack, no orders).
    if let PairAccess::BlockedBySibling(lease) = deps.pair_leases.check_access_at(
        &base.leg_a.account_id,
        &base.leg_b.account_id,
        &base.id,
        now,
    ) {
        deps.pair_leases.clear_bid(
            &base.leg_a.account_id,
            &base.leg_b.account_id,
            &base.id,
        );
        auto_pool::sample_readonly_while_blocked(deps, base, now);
        let note = format!(
            "锁仓暂停：同组{}持仓 {} 中（只读采样）",
            strategy_kind_label(&lease.owner_kind),
            lease.symbol
        );
        runtime::set_status_phase(deps, &base.id, "waiting");
        runtime::set_status_note(deps, &base.id, Some(note));
        return;
    }

    let Some(resolved) = auto_pool::resolve_auto_with_master(deps, base, now, master_on) else {
        return;
    };
    let effective = resolved.inst;
    let _auto_lease = if resolved.lease.is_some() {
        resolved.lease
    } else if acquire_lease
        && effective.mode == "auto"
        && (base.active_symbol.is_none() || base.active_symbol != effective.active_symbol)
    {
        match runtime::try_acquire_auto_lease(deps, &effective) {
            Some(g) => Some(g),
            None => return,
        }
    } else {
        None
    };
    if rescue::check_holding_orphan(
        deps,
        &effective,
        &effective.leg_a,
        &effective.leg_b,
        rescue_policy(&effective),
    )
    .await
    {
        return;
    }
    engine::execute(deps, &effective, now, master_on, resolved.precomputed).await;
}
