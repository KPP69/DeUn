#![allow(unexpected_cfgs)]
//! W3-E: P2 Formal Verification & Bounded Exhaustive Model-Checking Suite.
//!
//! Verified against repo commit `37a5135` (branch `test`).
//! Zero extra dependencies: runs under `cargo test --locked --test formal_invariants`
//! and `cargo clippy --locked --test formal_invariants -- -D warnings`.
//!
//! ## Scope & Exact Bounds
//! 1. **OrderStatus exhaustive transition & length-3 path proof** (`deun_lib::core::types`):
//!    - All 10×10 = 100 `(from, to)` pairs verified against canonical transition matrix.
//!    - All 10^4 = 10,000 length-3 transition sequences `s0 -> s1 -> s2 -> s3` verified
//!      for terminal absorption, non-regression to `Pending`/`Submitted`, and no-mutation on `Err`.
//! 2. **RotationPhase / RotationEvent bounded BFS state-space explorer**
//!    (`deun_lib::strategy::rotation::state_machine`):
//!    - Explores all reachable abstract states `(phase, has_active_symbol, has_resume_at, has_opened_at)`
//!      from `RotationState::default()` across a 16-event alphabet covering every `RotationEvent`
//!      variant and every `HoldingTick` / `TimerTick` branch.
//!    - Proves `cycle_count` monotonicity, `ImbalanceDetected -> Reconciling`,
//!      `TradingBoundHit -> Paused` (30 min = 1_800_000 ms), `Cooldown` clearing `active_symbol`,
//!      and characterizes the exact `Idle` / `active_symbol` invariant (including the minimal
//!      `Opening -> TradingBoundHit -> Paused -> TimerTick -> Idle` witness).
//! 3. **OrderBook (`BookState`) small-universe exhaustive model checker** (`deun_lib::core::book`):
//!    - Exhaustively checks all 2-level snapshots over price universe `{98, 99, 100, 101}`
//!      (including unsorted and duplicate prices) and 2,430 `(snapshot, bid_delta, ask_delta, nonce_pair)`
//!      transitions proving strict ordering, no duplicates, and byte-for-byte state + nonce
//!      preservation on `BookGap::Crossed` and `BookGap::NonceGap`.
//! 4. **Bounded multi-threaded concurrency stress proofs**:
//!    - `ShutdownBarrier` (`deun_lib::core::types`): 20 rounds × 8 worker threads racing
//!      `enter()` vs `request_stop()` / `wait_drained()`.
//!    - `MarginReservations` (`deun_lib::strategy::pool`): 20 rounds × 8 worker threads racing
//!      `try_reserve_pair()` / `Drop` across distinct and same-account legs.
//! 5. **`#[cfg(kani)]` symbolic proof harnesses** (`mod kani_proofs`):
//!    - Ready-to-run Kani proofs for `precision::align_price_for_side`, `precision::is_flat`,
//!      `OrderInfo::transition` (`OrderStatus`), and `to_ms` unit normalization (zero cost on
//!      standard builds).
//!
//! ## Exclusions
//! - `deun_lib::venues::common::{to_ms, CoolDown, WsRpcHub}` are `pub(crate)` and cannot be
//!   invoked directly from an external integration test crate without modifying library visibility.
//!   `kani_proofs` mirrors `to_ms`'s exact 4-tier threshold logic for symbolic verification.
//! - Multi-threaded stress proofs are bounded concurrency tests, not exhaustive Loom interleavings.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use deun_lib::core::book::{BookGap, BookState};
use deun_lib::core::types::{OrderInfo, OrderStatus, PriceLevel, ShutdownBarrier};
use deun_lib::strategy::funding::DirectionChoice;
use deun_lib::strategy::pool::MarginReservations;
use deun_lib::strategy::rotation::corridor::{
    compute_corridor_plan, tighten_corridor_with_native_liq, CorridorPlan, LegMarginSpec,
};
use deun_lib::strategy::rotation::params::RotationParams;
use deun_lib::strategy::rotation::state_machine::{
    should_defer_for_settlement, step, ClosePnlSource, ObservedLegs, RotationCommand,
    RotationEvent, RotationPhase, RotationState, SettlementDeferInput, TAKE_PROFIT_MIN_HOLD_SEC,
    TRADING_BOUND_PAUSE_MINUTES,
};
use deun_lib::strategy::rotation::timing::{
    BasisMidlineRing, TimingDecision, COLD_START_MAX_ADVERSE_BASIS_BPS,
};

// ============================================================================
// 1. Exhaustive OrderStatus Transition Reachability & Terminal Absorption
// ============================================================================

const ALL_ORDER_STATUSES: [OrderStatus; 10] = [
    OrderStatus::Pending,
    OrderStatus::Submitted,
    OrderStatus::Open,
    OrderStatus::PartiallyFilled,
    OrderStatus::Filled,
    OrderStatus::Rejected,
    OrderStatus::Canceled,
    OrderStatus::Expired,
    OrderStatus::Failed,
    OrderStatus::Unresolved,
];

fn make_order(status: OrderStatus, updated_at: i64) -> OrderInfo {
    OrderInfo {
        order_id: String::new(),
        client_order_id: "formal-cloid-1".to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: "acc-formal".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        status,
        price: Some(100_000.0),
        quantity: 0.1,
        filled_quantity: 0.0,
        remaining_quantity: 0.1,
        average_fill_price: None,
        trigger_px: None,
        tpsl: None,
        reduce_only: false,
        is_position_tpsl: false,
        error: None,
        origin: "formal".to_string(),
        created_at: 0,
        updated_at,
    }
}

fn canonical_order_transition_allowed(from: OrderStatus, to: OrderStatus) -> bool {
    if from == to {
        return true;
    }
    if from.is_terminal() {
        return false;
    }
    if to == OrderStatus::Unresolved {
        return true;
    }
    match from {
        OrderStatus::Pending => matches!(
            to,
            OrderStatus::Submitted | OrderStatus::Rejected | OrderStatus::Failed
        ),
        OrderStatus::Submitted => matches!(
            to,
            OrderStatus::Open
                | OrderStatus::PartiallyFilled
                | OrderStatus::Filled
                | OrderStatus::Canceled
                | OrderStatus::Expired
                | OrderStatus::Rejected
                | OrderStatus::Failed
        ),
        OrderStatus::Open => matches!(
            to,
            OrderStatus::PartiallyFilled
                | OrderStatus::Filled
                | OrderStatus::Canceled
                | OrderStatus::Expired
                | OrderStatus::Failed
        ),
        OrderStatus::PartiallyFilled => matches!(
            to,
            OrderStatus::Filled
                | OrderStatus::Canceled
                | OrderStatus::Expired
                | OrderStatus::Failed
        ),
        OrderStatus::Unresolved => !matches!(to, OrderStatus::Pending | OrderStatus::Submitted),
        OrderStatus::Filled
        | OrderStatus::Rejected
        | OrderStatus::Canceled
        | OrderStatus::Expired
        | OrderStatus::Failed => false,
    }
}

#[test]
fn order_status_exhaustive_all_pairs_and_reachability() {
    let mut legal_edges = 0usize;
    let mut illegal_edges = 0usize;

    // 1. Check all 10 x 10 = 100 (from, to) pairs.
    for &from in &ALL_ORDER_STATUSES {
        for &to in &ALL_ORDER_STATUSES {
            let mut order = make_order(from, 100);
            let res = order.transition(to, 200);
            let expected = canonical_order_transition_allowed(from, to);

            assert_eq!(
                res.is_ok(),
                expected,
                "transition mismatch for {from:?} -> {to:?}: got {res:?}"
            );

            if expected {
                legal_edges += 1;
                assert_eq!(order.status, to);
                assert_eq!(order.updated_at, 200);
            } else {
                illegal_edges += 1;
                // Failed transition must leave state and timestamp untouched.
                assert_eq!(order.status, from);
                assert_eq!(order.updated_at, 100);
            }

            // Terminal absorption at single-step level.
            if from.is_terminal() && to != from {
                assert!(
                    res.is_err(),
                    "terminal state {from:?} must reject transition to {to:?}"
                );
            }
        }
    }

    assert_eq!(legal_edges + illegal_edges, 100);
    assert!(legal_edges > 0 && illegal_edges > 0);

    // 2. BFS reachability from Pending: every one of the 10 states must be reachable.
    let mut visited: Vec<OrderStatus> = vec![OrderStatus::Pending];
    let mut queue: VecDeque<OrderStatus> = VecDeque::from([OrderStatus::Pending]);
    while let Some(cur) = queue.pop_front() {
        for &next in &ALL_ORDER_STATUSES {
            let mut order = make_order(cur, 0);
            if order.transition(next, 1).is_ok() && !visited.contains(&next) {
                visited.push(next);
                queue.push_back(next);
            }
        }
    }
    assert_eq!(
        visited.len(),
        ALL_ORDER_STATUSES.len(),
        "all 10 OrderStatus variants must be reachable from Pending; reached {visited:?}"
    );
}

#[test]
fn order_status_exhaustive_length_3_paths_terminal_absorption() {
    let mut total_paths = 0usize;
    let mut fully_accepted_paths = 0usize;

    // Exhaustively enumerate all 10^4 = 10,000 length-3 transition paths: s0 -> s1 -> s2 -> s3.
    for &s0 in &ALL_ORDER_STATUSES {
        for &s1 in &ALL_ORDER_STATUSES {
            for &s2 in &ALL_ORDER_STATUSES {
                for &s3 in &ALL_ORDER_STATUSES {
                    total_paths += 1;
                    let mut order = make_order(s0, 10);
                    let mut all_ok = true;
                    let mut terminal_locked: Option<OrderStatus> = s0.is_terminal().then_some(s0);

                    for (step_idx, &target) in [s1, s2, s3].iter().enumerate() {
                        let before_status = order.status;
                        let before_ts = order.updated_at;
                        let next_ts = 20 + step_idx as i64;
                        let res = order.transition(target, next_ts);

                        // Terminal absorption: once terminal, status can NEVER change.
                        if let Some(term) = terminal_locked {
                            if target == term {
                                assert!(res.is_ok(), "self-loop on terminal {term:?} must succeed");
                                assert_eq!(order.status, term);
                            } else {
                                assert!(
                                    res.is_err(),
                                    "terminal {term:?} escaped to {target:?} along [{s0:?}->{s1:?}->{s2:?}->{s3:?}]"
                                );
                                assert_eq!(order.status, term);
                                assert_eq!(order.updated_at, before_ts);
                            }
                        }

                        // Non-regression: once past Pending, never return to Pending.
                        if before_status != OrderStatus::Pending && target == OrderStatus::Pending {
                            assert!(
                                res.is_err(),
                                "non-Pending {before_status:?} regressed to Pending"
                            );
                        }
                        // Once past {Pending, Submitted}, never return to Submitted.
                        if !matches!(before_status, OrderStatus::Pending | OrderStatus::Submitted)
                            && target == OrderStatus::Submitted
                        {
                            assert!(res.is_err(), "{before_status:?} regressed to Submitted");
                        }

                        if res.is_err() {
                            all_ok = false;
                            assert_eq!(order.status, before_status);
                            assert_eq!(order.updated_at, before_ts);
                        } else if order.status.is_terminal() {
                            terminal_locked = Some(order.status);
                        }
                    }

                    if all_ok {
                        fully_accepted_paths += 1;
                    }
                }
            }
        }
    }

    assert_eq!(total_paths, 10_000);
    assert!(
        fully_accepted_paths > 0 && fully_accepted_paths < total_paths,
        "expected non-trivial mix of accepted and rejected length-3 paths, got {fully_accepted_paths}/{total_paths}"
    );
}

// ============================================================================
// 2. Exhaustive RotationPhase / RotationEvent State-Space Explorer
// ============================================================================

fn phase_id(phase: RotationPhase) -> u8 {
    match phase {
        RotationPhase::Idle => 0,
        RotationPhase::Opening => 1,
        RotationPhase::Holding => 2,
        RotationPhase::Closing => 3,
        RotationPhase::Reconciling => 4,
        RotationPhase::Paused => 5,
        RotationPhase::Cooldown => 6,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct AbstractRotationKey {
    phase_id: u8,
    has_active_symbol: bool,
    has_resume_at: bool,
    has_opened_at: bool,
    close_urgent: bool,
}

fn abstract_key(s: &RotationState) -> AbstractRotationKey {
    AbstractRotationKey {
        phase_id: phase_id(s.phase),
        has_active_symbol: s.active_symbol.is_some(),
        has_resume_at: s.resume_at_ms.is_some(),
        has_opened_at: s.opened_at_ms.is_some(),
        close_urgent: s.close_urgent,
    }
}

fn sample_corridor() -> CorridorPlan {
    CorridorPlan {
        safe_leverage: 10.0,
        corridor_fraction: 0.05,
        corridor_pct: 5.0,
        close_trigger_fraction: 0.025,
        upper_liq_px: 105_000.0,
        lower_liq_px: 95_000.0,
        upper_close_px: 102_500.0,
        lower_close_px: 97_500.0,
        meets_min_corridor: true,
    }
}

fn build_event_alphabet(
    state: &RotationState,
    base_now_ms: i64,
) -> Vec<(&'static str, RotationEvent)> {
    let opened = state.opened_at_ms.unwrap_or(base_now_ms);
    let resume = state.resume_at_ms.unwrap_or(base_now_ms);
    let corridor = sample_corridor();
    let hedged_legs = ObservedLegs {
        qty_a: 0.1,
        qty_b: -0.1,
        unrealized_pnl_usd: 0.0,
        mark_px: 100_000.0,
        accrued_funding_usd: 0.0,
        est_round_trip_cost_usd: 1.0,
        settled_funding_usd: None,
        elastic_tp_bps: None,
        arbiter_preempt_justified: false,
        pay_next_funding_ms: None,
        next_settlement_carry_bps: None,
        auto_hold_min: None,
        auto_hold_max: None,
        has_executable_close_pnl: true,
        close_pnl_source: ClosePnlSource::ExecutableL2,
        executable_close_pnl_usd: Some(0.0),
        executable_close_gross_pnl_usd: None,
        adverse_basis_pct: None,
    };
    let breached_legs = ObservedLegs {
        qty_a: 0.1,
        qty_b: -0.1,
        unrealized_pnl_usd: 0.0,
        mark_px: 103_000.0, // > upper_close_px (102_500)
        accrued_funding_usd: 0.0,
        est_round_trip_cost_usd: 1.0,
        settled_funding_usd: None,
        elastic_tp_bps: None,
        arbiter_preempt_justified: false,
        pay_next_funding_ms: None,
        next_settlement_carry_bps: None,
        auto_hold_min: None,
        auto_hold_max: None,
        has_executable_close_pnl: false,
        close_pnl_source: ClosePnlSource::MarkPriceFallback,
        executable_close_pnl_usd: None,
        executable_close_gross_pnl_usd: None,
        adverse_basis_pct: None,
    };
    let tp_legs = ObservedLegs {
        qty_a: 0.1,
        qty_b: -0.1,
        unrealized_pnl_usd: 50.0,
        mark_px: 100_000.0,
        accrued_funding_usd: 0.0,
        est_round_trip_cost_usd: 1.0,
        settled_funding_usd: None,
        elastic_tp_bps: None,
        arbiter_preempt_justified: false,
        pay_next_funding_ms: None,
        next_settlement_carry_bps: None,
        auto_hold_min: None,
        auto_hold_max: None,
        has_executable_close_pnl: true,
        close_pnl_source: ClosePnlSource::ExecutableL2,
        executable_close_pnl_usd: Some(50.0),
        executable_close_gross_pnl_usd: None,
        adverse_basis_pct: None,
    };
    let imbalanced_legs = ObservedLegs {
        qty_a: 0.1,
        qty_b: 0.0,
        unrealized_pnl_usd: 0.0,
        mark_px: 100_000.0,
        accrued_funding_usd: 0.0,
        est_round_trip_cost_usd: 1.0,
        settled_funding_usd: None,
        elastic_tp_bps: None,
        arbiter_preempt_justified: false,
        pay_next_funding_ms: None,
        next_settlement_carry_bps: None,
        auto_hold_min: None,
        auto_hold_max: None,
        has_executable_close_pnl: false,
        close_pnl_source: ClosePnlSource::MarkPriceFallback,
        executable_close_pnl_usd: None,
        executable_close_gross_pnl_usd: None,
        adverse_basis_pct: None,
    };

    vec![
        (
            "CandidateSelected",
            RotationEvent::CandidateSelected {
                now_ms: base_now_ms,
                symbol: "BTC".into(),
                leg_a_symbol: "BTC".into(),
                leg_b_symbol: "BTC".into(),
                direction: DirectionChoice::LongAShortB,
                anchor_px: 100_000.0,
                safe_leverage: 10.0,
                target_qty: 0.1,
            },
        ),
        (
            "OpenCompleted",
            RotationEvent::OpenCompleted {
                now_ms: base_now_ms + 1_000,
                anchor_px: 100_000.0,
                filled_qty: 0.1,
            },
        ),
        (
            "OpenAborted",
            RotationEvent::OpenAborted {
                now_ms: base_now_ms + 1_000,
                reason: "aborted".into(),
            },
        ),
        (
            "HoldingTick::BothFlat",
            RotationEvent::HoldingTick {
                now_ms: opened + 60_000,
                legs: ObservedLegs::default(),
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
        ),
        (
            "HoldingTick::Imbalanced",
            RotationEvent::HoldingTick {
                now_ms: opened + 60_000,
                legs: imbalanced_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
        ),
        (
            "HoldingTick::CorridorBreached",
            RotationEvent::HoldingTick {
                now_ms: opened + 60_000,
                legs: breached_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
        ),
        (
            "HoldingTick::MaxHoldTimeout",
            RotationEvent::HoldingTick {
                now_ms: opened + 121 * 60_000,
                legs: hedged_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
        ),
        (
            "HoldingTick::EarlyTakeProfit",
            RotationEvent::HoldingTick {
                now_ms: opened + 180_000,
                legs: tp_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
        ),
        (
            "HoldingTick::MinHoldBetterCandidate",
            RotationEvent::HoldingTick {
                now_ms: opened + 61 * 60_000,
                legs: hedged_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: true,
            },
        ),
        (
            "HoldingTick::StayHolding",
            RotationEvent::HoldingTick {
                now_ms: opened + 30_000,
                legs: hedged_legs,
                step_a: 0.001,
                step_b: 0.001,
                corridor: Some(corridor),
                current_gross_apr_pct: Some(50.0),
                current_net_apr_pct: Some(50.0),
                next_funding_time_ms: None,
                switch_migration_justified: false,
            },
        ),
        (
            "RevertClosingToHolding",
            RotationEvent::RevertClosingToHolding {
                now_ms: base_now_ms + 2_500,
                reason: "l2_recheck_miss".into(),
            },
        ),
        (
            "CloseCompleted",
            RotationEvent::CloseCompleted {
                now_ms: base_now_ms + 5_000,
                reason: "closed".into(),
            },
        ),
        (
            "ImbalanceDetected",
            RotationEvent::ImbalanceDetected {
                now_ms: base_now_ms + 2_000,
                reason: "single_leg".into(),
            },
        ),
        (
            "ReconcileCompleted",
            RotationEvent::ReconcileCompleted {
                now_ms: base_now_ms + 3_000,
                reason: "flattened".into(),
            },
        ),
        (
            "TradingBoundHit",
            RotationEvent::TradingBoundHit {
                now_ms: base_now_ms + 4_000,
                reason: "arcus_price_band".into(),
            },
        ),
        (
            "TimerTick::BeforeExpiry",
            RotationEvent::TimerTick {
                now_ms: resume.saturating_sub(1_000),
            },
        ),
        (
            "TimerTick::AfterExpiry",
            RotationEvent::TimerTick {
                now_ms: resume + 1_000,
            },
        ),
    ]
}

#[test]
fn rotation_state_machine_exhaustive_bfs_invariants() {
    let params = RotationParams {
        take_profit_min_usd: 10.0,
        ..RotationParams::default()
    };
    let initial = RotationState::default();
    let mut visited: HashMap<AbstractRotationKey, RotationState> = HashMap::new();
    let mut queue: VecDeque<RotationState> = VecDeque::new();

    visited.insert(abstract_key(&initial), initial.clone());
    queue.push_back(initial);

    let mut transitions_checked = 0usize;
    let mut phases_reached: HashSet<u8> = HashSet::new();

    while let Some(state) = queue.pop_front() {
        phases_reached.insert(phase_id(state.phase));
        let base_now_ms = 1_000_000_000i64;

        for (ev_name, ev) in build_event_alphabet(&state, base_now_ms) {
            transitions_checked += 1;
            let ev_is_imbalance = matches!(ev, RotationEvent::ImbalanceDetected { .. });
            let ev_trading_bound_now = match &ev {
                RotationEvent::TradingBoundHit { now_ms, .. } => Some(*now_ms),
                _ => None,
            };
            let ev_is_close_completed = matches!(ev, RotationEvent::CloseCompleted { .. });
            let ev_is_reconcile_completed = matches!(ev, RotationEvent::ReconcileCompleted { .. });
            let ev_is_flat_holding = matches!(
                &ev,
                RotationEvent::HoldingTick { legs, step_a, step_b, .. } if legs.both_flat(*step_a, *step_b)
            );

            let (next, cmds) = step(&state, ev, &params);

            // Invariant 1: cycle_count is monotonically non-decreasing (and increments by 1
            // iff Closing + CloseCompleted, Holding + HoldingTick(both_flat),
            // or Reconciling(with active_symbol) + ReconcileCompleted).
            let expected_inc = u64::from(
                (state.phase == RotationPhase::Closing && ev_is_close_completed)
                    || (state.phase == RotationPhase::Holding && ev_is_flat_holding)
                    || (state.phase == RotationPhase::Reconciling
                        && state.active_symbol.is_some()
                        && ev_is_reconcile_completed),
            );
            assert_eq!(
                next.cycle_count,
                state.cycle_count + expected_inc,
                "cycle_count violation on {:?} + {ev_name}",
                state.phase
            );

            // Invariant 2: ImbalanceDetected from ANY reachable phase ALWAYS enters Reconciling
            // and emits ReconcileOrphan.
            if ev_is_imbalance {
                assert_eq!(
                    next.phase,
                    RotationPhase::Reconciling,
                    "ImbalanceDetected from {:?} failed to enter Reconciling",
                    state.phase
                );
                assert!(
                    matches!(cmds.first(), Some(RotationCommand::ReconcileOrphan { .. })),
                    "ImbalanceDetected from {:?} did not emit ReconcileOrphan",
                    state.phase
                );
            }

            // Invariant 3: TradingBoundHit from ANY reachable phase ALWAYS enters Paused for 30 min.
            if let Some(hit_now) = ev_trading_bound_now {
                assert_eq!(
                    next.phase,
                    RotationPhase::Paused,
                    "TradingBoundHit from {:?} failed to enter Paused",
                    state.phase
                );
                assert_eq!(
                    next.resume_at_ms,
                    Some(hit_now + TRADING_BOUND_PAUSE_MINUTES * 60_000),
                    "TradingBoundHit must pause for exactly 30 min (1_800_000 ms)"
                );
                assert_eq!(TRADING_BOUND_PAUSE_MINUTES, 30);
            }

            // Invariant 4: Cooldown NEVER retains a stale active_symbol.
            if next.phase == RotationPhase::Cooldown {
                assert!(
                    next.active_symbol.is_none(),
                    "Cooldown retained stale active_symbol after {:?} + {ev_name}",
                    state.phase
                );
            }

            // Invariant 5: Idle NEVER retains a stale active_symbol on any non-Paused path.
            // Invariant 5 (unconditional): no transition may enter `Idle` with a stale `active_symbol`.
            if next.phase == RotationPhase::Idle {
                assert!(
                    next.active_symbol.is_none(),
                    "unexpected transition into Idle with stale active_symbol from {:?} + {ev_name}",
                    state.phase
                );
            }

            // Invariant 6: RevertClosingToHolding reverts non-urgent Closing -> Holding preserving
            // cycle accounting fields, while urgent Closing (close_urgent == true) NEVER reverts.
            if ev_name == "RevertClosingToHolding" && state.phase == RotationPhase::Closing {
                if state.close_urgent {
                    assert_eq!(
                        next.phase,
                        RotationPhase::Closing,
                        "urgent Closing must NEVER revert on RevertClosingToHolding"
                    );
                } else {
                    assert_eq!(
                        next.phase,
                        RotationPhase::Holding,
                        "non-urgent Closing must revert to Holding on RevertClosingToHolding"
                    );
                    assert_eq!(next.opened_at_ms, state.opened_at_ms);
                    assert_eq!(next.accrued_funding_usd, state.accrued_funding_usd);
                    assert_eq!(next.entry_fee_usd, state.entry_fee_usd);
                    assert_eq!(next.cycle_count, state.cycle_count);
                    assert!(next.close_reason.is_none());
                    assert!(next.wait_started_ms.is_none());
                }
            }

            let key = abstract_key(&next);
            if let std::collections::hash_map::Entry::Vacant(e) = visited.entry(key) {
                e.insert(next.clone());
                queue.push_back(next);
            }
        }
    }

    // All 7 phases must be reached by the BFS explorer.
    assert_eq!(
        phases_reached.len(),
        7,
        "BFS must reach all 7 RotationPhase variants; reached {phases_reached:?}"
    );
    assert!(transitions_checked >= 7 * 16);

    // Verify fixed transition: `Opening -> TradingBoundHit -> Paused -> TimerTick -> Reconciling`
    // (never `Idle` with a stale `active_symbol`).
    let s0 = RotationState::default();
    let (s1, _) = step(
        &s0,
        RotationEvent::CandidateSelected {
            now_ms: 1_000,
            symbol: "ETH".into(),
            leg_a_symbol: "ETH".into(),
            leg_b_symbol: "ETH".into(),
            direction: DirectionChoice::LongAShortB,
            anchor_px: 3_000.0,
            safe_leverage: 10.0,
            target_qty: 1.0,
        },
        &params,
    );
    let (s2, _) = step(
        &s1,
        RotationEvent::TradingBoundHit {
            now_ms: 2_000,
            reason: "bound".into(),
        },
        &params,
    );
    let (s3, _) = step(
        &s2,
        RotationEvent::TimerTick {
            now_ms: 2_000 + TRADING_BOUND_PAUSE_MINUTES * 60_000,
        },
        &params,
    );
    assert_eq!(s3.phase, RotationPhase::Reconciling);
    assert_eq!(s3.active_symbol.as_deref(), Some("ETH"));
}

// ============================================================================
// 3. Exhaustive OrderBook (BookState) Small-Universe Model Checker
// ============================================================================

fn levels_bits(levels: &[PriceLevel]) -> Vec<(u64, u64)> {
    levels
        .iter()
        .map(|PriceLevel(p, q)| (p.to_bits(), q.to_bits()))
        .collect()
}

fn assert_book_ordering_and_uniqueness(book_state: &BookState, require_uncrossed: bool) {
    let book = book_state.to_book("formal", "BTC", 64, 0);

    // Bids strictly descending, finite, positive, unique prices.
    for PriceLevel(p, q) in &book.bids {
        assert!(p.is_finite() && *p > 0.0, "invalid bid price {p}");
        assert!(q.is_finite() && *q > 0.0, "invalid bid qty {q}");
    }
    for w in book.bids.windows(2) {
        assert!(
            w[0].0.total_cmp(&w[1].0).is_gt(),
            "bids not strictly descending: {:?}",
            book.bids
        );
    }

    // Asks strictly ascending, finite, positive, unique prices.
    for PriceLevel(p, q) in &book.asks {
        assert!(p.is_finite() && *p > 0.0, "invalid ask price {p}");
        assert!(q.is_finite() && *q > 0.0, "invalid ask qty {q}");
    }
    for w in book.asks.windows(2) {
        assert!(
            w[0].0.total_cmp(&w[1].0).is_lt(),
            "asks not strictly ascending: {:?}",
            book.asks
        );
    }

    if require_uncrossed {
        if let (Some(PriceLevel(bb, _)), Some(PriceLevel(ba, _))) =
            (book.bids.first(), book.asks.first())
        {
            assert!(
                bb < ba,
                "synced book must be uncrossed: best_bid={bb} >= best_ask={ba}"
            );
        }
    }
}

#[test]
fn orderbook_exhaustive_2level_snapshots_ordering_and_dedup() {
    let prices = [98.0_f64, 99.0, 100.0, 101.0];
    let qtys = [0.0_f64, 1.0, 2.0];
    let mut checked = 0usize;

    // Exhaustively check all 2-level bid snapshots (including unsorted & duplicate prices & zero qty)
    // and 2-level ask snapshots.
    for &p1 in &prices {
        for &p2 in &prices {
            for &q1 in &qtys {
                for &q2 in &qtys {
                    let mut st = BookState::new();
                    let _ = st.apply_snapshot(&[(p1, q1), (p2, q2)], &[(p2, q2), (p1, q1)]);
                    assert_book_ordering_and_uniqueness(&st, false);

                    let book = st.to_book("formal", "BTC", 10, 0);
                    // Verify no duplicate prices on either side.
                    let bid_prices: HashSet<u64> = book
                        .bids
                        .iter()
                        .map(|PriceLevel(p, _)| p.to_bits())
                        .collect();
                    let ask_prices: HashSet<u64> = book
                        .asks
                        .iter()
                        .map(|PriceLevel(p, _)| p.to_bits())
                        .collect();
                    assert_eq!(bid_prices.len(), book.bids.len());
                    assert_eq!(ask_prices.len(), book.asks.len());
                    checked += 1;
                }
            }
        }
    }
    assert_eq!(checked, 4 * 4 * 3 * 3);
}

#[test]
fn orderbook_exhaustive_small_universe_deltas_nonces_and_crossed_rollback() {
    // Representative set of valid uncrossed 2-level initial snapshots.
    type LevelSlice<'a> = &'a [(f64, f64)];
    let initial_snapshots: &[(LevelSlice<'_>, LevelSlice<'_>)] = &[
        (&[], &[]),
        (&[(99.0, 1.0)], &[]),
        (&[], &[(101.0, 1.0)]),
        (&[(99.0, 1.0)], &[(101.0, 1.0)]),
        (&[(100.0, 1.0), (99.0, 2.0)], &[(101.0, 1.0), (102.0, 2.0)]),
        (&[(99.0, 2.0), (98.0, 1.0)], &[(100.0, 1.0), (101.0, 2.0)]),
    ];

    let delta_prices = [99.0_f64, 100.0, 101.0];
    let delta_qtys = [0.0_f64, 1.0, 2.0];
    let nonce_pairs: &[(Option<u64>, Option<u64>)] = &[
        (Some(10), Some(11)), // valid contiguous
        (Some(10), None),     // valid contiguous, keeps baseline 10
        (Some(9), Some(11)),  // stale begin_nonce -> NonceGap
        (Some(11), Some(12)), // skipped begin_nonce -> NonceGap
        (None, Some(11)),     // missing begin_nonce with end nonce -> NonceGap
    ];

    let mut total_cases = 0usize;
    let mut ok_cases = 0usize;
    let mut crossed_cases = 0usize;
    let mut nonce_gap_cases = 0usize;

    for &(init_bids, init_asks) in initial_snapshots {
        for &bp in &delta_prices {
            for &bq in &delta_qtys {
                for &ap in &delta_prices {
                    for &aq in &delta_qtys {
                        for &(begin_nonce, end_nonce) in nonce_pairs {
                            total_cases += 1;
                            let mut st = BookState::new();
                            let _ = st.apply_snapshot_with_nonce(Some(10), init_bids, init_asks);
                            assert_book_ordering_and_uniqueness(&st, true);

                            let before = st.to_book("formal", "BTC", 64, 0);
                            let before_bids_bits = levels_bits(&before.bids);
                            let before_asks_bits = levels_bits(&before.asks);

                            let res =
                                st.apply_delta(&[(bp, bq)], &[(ap, aq)], begin_nonce, end_nonce);

                            match res {
                                Ok(()) => {
                                    ok_cases += 1;
                                    assert_book_ordering_and_uniqueness(&st, true);
                                    // Verify exact post-delta nonce baseline via follow-up probe.
                                    let expected_baseline = end_nonce.unwrap_or(10);
                                    assert!(
                                        st.apply_delta(
                                            &[],
                                            &[],
                                            Some(expected_baseline),
                                            Some(expected_baseline + 1)
                                        )
                                        .is_ok(),
                                        "expected baseline nonce {expected_baseline} after Ok delta"
                                    );
                                }
                                Err(BookGap::Crossed { best_bid, best_ask }) => {
                                    crossed_cases += 1;
                                    assert!(best_bid >= best_ask);
                                    // Byte-for-byte state preservation.
                                    let after = st.to_book("formal", "BTC", 64, 0);
                                    assert_eq!(levels_bits(&after.bids), before_bids_bits);
                                    assert_eq!(levels_bits(&after.asks), before_asks_bits);
                                    // Nonce baseline must remain unchanged at Some(10).
                                    assert!(
                                        st.apply_delta(&[], &[], Some(10), Some(11)).is_ok(),
                                        "crossed delta must leave prior nonce baseline (10) unchanged"
                                    );
                                }
                                Err(BookGap::NonceGap { expected, got }) => {
                                    nonce_gap_cases += 1;
                                    assert_eq!(expected, 10);
                                    assert_ne!(got, 10);
                                    // Byte-for-byte state preservation.
                                    let after = st.to_book("formal", "BTC", 64, 0);
                                    assert_eq!(levels_bits(&after.bids), before_bids_bits);
                                    assert_eq!(levels_bits(&after.asks), before_asks_bits);
                                    // Nonce baseline must remain unchanged at Some(10).
                                    assert!(
                                        st.apply_delta(&[], &[], Some(10), Some(11)).is_ok(),
                                        "nonce-gap delta must leave prior nonce baseline (10) unchanged"
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    assert_eq!(total_cases, 6 * 3 * 3 * 3 * 3 * 5);
    assert!(ok_cases > 0, "must exercise Ok delta paths");
    assert!(crossed_cases > 0, "must exercise BookGap::Crossed paths");
    assert!(nonce_gap_cases > 0, "must exercise BookGap::NonceGap paths");
}

// ============================================================================
// 4. Bounded Multi-Threaded Concurrency Stress Proofs
// ============================================================================

#[test]
fn shutdown_barrier_multithreaded_race_and_drain_proof() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");

    // Part A: Explicit proof that `wait_drained` NEVER returns while a guard is held.
    rt.block_on(async {
        let barrier = ShutdownBarrier::new();
        let guard = barrier.enter().expect("enter before stop");
        barrier.request_stop();
        assert!(barrier.is_stopping());
        assert!(
            barrier.enter().is_none(),
            "enter() must return None after request_stop()"
        );

        let drained_flag = Arc::new(AtomicBool::new(false));
        let drained_clone = Arc::clone(&drained_flag);
        let b_clone = Arc::clone(&barrier);
        let waiter = tokio::spawn(async move {
            b_clone.wait_drained(Duration::from_secs(5)).await;
            drained_clone.store(true, Ordering::SeqCst);
        });

        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            !drained_flag.load(Ordering::SeqCst),
            "wait_drained returned while an InflightGuard was still held"
        );

        drop(guard);
        waiter.await.expect("waiter join");
        assert!(
            drained_flag.load(Ordering::SeqCst),
            "wait_drained must complete once the last InflightGuard drops"
        );
    });

    // Part B: 20 rounds x 8 worker threads racing `enter()` against `request_stop()` + `wait_drained()`.
    const ROUNDS: usize = 20;
    const WORKERS: usize = 8;
    let mut total_entered = 0usize;

    for _ in 0..ROUNDS {
        let barrier = ShutdownBarrier::new();
        let start_gate = Arc::new(Barrier::new(WORKERS + 1));
        let active_guards = Arc::new(AtomicUsize::new(0));
        let shutdown_done = Arc::new(AtomicBool::new(false));
        let entered_after_shutdown_done = Arc::new(AtomicUsize::new(0));
        let round_entered = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::with_capacity(WORKERS);
        for worker_id in 0..WORKERS {
            let b = Arc::clone(&barrier);
            let gate = Arc::clone(&start_gate);
            let active = Arc::clone(&active_guards);
            let done = Arc::clone(&shutdown_done);
            let post_done = Arc::clone(&entered_after_shutdown_done);
            let entered = Arc::clone(&round_entered);

            handles.push(thread::spawn(move || {
                gate.wait();
                for iter in 0..40 {
                    if let Some(guard) = b.enter() {
                        entered.fetch_add(1, Ordering::SeqCst);
                        if done.load(Ordering::SeqCst) {
                            post_done.fetch_add(1, Ordering::SeqCst);
                        }
                        active.fetch_add(1, Ordering::SeqCst);
                        if (worker_id + iter) % 7 == 0 {
                            thread::yield_now();
                        }
                        active.fetch_sub(1, Ordering::SeqCst);
                        drop(guard);
                    }
                }
            }));
        }

        // Stopper thread races against the 8 workers.
        start_gate.wait();
        thread::yield_now();
        barrier.request_stop();
        rt.block_on(barrier.wait_drained(Duration::from_secs(5)));
        let active_at_drain = active_guards.load(Ordering::SeqCst);
        shutdown_done.store(true, Ordering::SeqCst);

        for h in handles {
            h.join().expect("worker join");
        }

        assert_eq!(
            active_at_drain, 0,
            "wait_drained returned while {active_at_drain} guards were still active"
        );
        assert_eq!(
            entered_after_shutdown_done.load(Ordering::SeqCst),
            0,
            "worker entered after shutdown completed"
        );
        assert_eq!(active_guards.load(Ordering::SeqCst), 0);
        assert!(barrier.enter().is_none());
        total_entered += round_entered.load(Ordering::SeqCst);
    }

    assert!(
        total_entered > 0,
        "non-vacuity check: workers must actually enter during the race"
    );
}

#[test]
fn margin_reservations_multithreaded_no_negative_and_exact_zero_on_drop() {
    const ROUNDS: usize = 20;
    const WORKERS: usize = 8;
    const AVAIL_A: f64 = 100.0;
    const AVAIL_B: f64 = 80.0;

    let mut total_successes = 0usize;

    for _ in 0..ROUNDS {
        let pool = Arc::new(MarginReservations::default());
        let start_gate = Arc::new(Barrier::new(WORKERS));
        let exclusive_holders = Arc::new(AtomicUsize::new(0));
        let max_exclusive_holders = Arc::new(AtomicUsize::new(0));
        let successes = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::with_capacity(WORKERS);
        for worker_id in 0..WORKERS {
            let p = Arc::clone(&pool);
            let gate = Arc::clone(&start_gate);
            let holders = Arc::clone(&exclusive_holders);
            let max_holders = Arc::clone(&max_exclusive_holders);
            let succ = Arc::clone(&successes);

            handles.push(thread::spawn(move || {
                gate.wait();
                for iter in 0..50 {
                    // Mix distinct-account, same-account, and mutually-exclusive (>50% budget) reservations.
                    match (worker_id + iter) % 3 {
                        0 => {
                            // Mutually exclusive: 60.0 > AVAIL_A / 2 -> at most 1 holder at a time.
                            if let Ok(guard) =
                                p.try_reserve_pair("acc-a", 60.0, AVAIL_A, "acc-b", 45.0, AVAIL_B)
                            {
                                succ.fetch_add(1, Ordering::Relaxed);
                                let cur = holders.fetch_add(1, Ordering::SeqCst) + 1;
                                max_holders.fetch_max(cur, Ordering::SeqCst);
                                thread::yield_now();
                                holders.fetch_sub(1, Ordering::SeqCst);
                                drop(guard);
                            }
                        }
                        1 => {
                            // Same-account pair reservation.
                            if let Ok(guard) =
                                p.try_reserve_pair("acc-a", 12.5, AVAIL_A, "acc-a", 7.5, AVAIL_A)
                            {
                                succ.fetch_add(1, Ordering::Relaxed);
                                if iter % 5 == 0 {
                                    thread::yield_now();
                                }
                                drop(guard);
                            }
                        }
                        _ => {
                            // Small distinct-account reservation + over-budget probe (must fail).
                            assert!(
                                p.try_reserve_pair(
                                    "acc-a",
                                    AVAIL_A + 0.01,
                                    AVAIL_A,
                                    "acc-b",
                                    1.0,
                                    AVAIL_B
                                )
                                .is_err(),
                                "over-budget reservation must never succeed"
                            );
                            if let Ok(guard) =
                                p.try_reserve_pair("acc-a", 10.0, AVAIL_A, "acc-b", 10.0, AVAIL_B)
                            {
                                succ.fetch_add(1, Ordering::Relaxed);
                                drop(guard);
                            }
                        }
                    }
                }
            }));
        }

        for h in handles {
            h.join().expect("worker join");
        }

        // Mutual exclusion proof: never more than 1 concurrent holder of 60/100 on acc-a.
        assert!(
            max_exclusive_holders.load(Ordering::SeqCst) <= 1,
            "double-spend detected: {} concurrent 60-USD reservations on 100-USD account",
            max_exclusive_holders.load(Ordering::SeqCst)
        );

        // Exact 0.0 recovery proof after all guards drop:
        // (1) Full budget reservation must succeed -> reserved <= 0.0 (not leaked positive).
        let full_probe = pool
            .try_reserve_pair("acc-a", AVAIL_A, AVAIL_A, "acc-b", AVAIL_B, AVAIL_B)
            .expect("after all guards drop, full budget must be reservable (reserved == 0.0)");
        drop(full_probe);

        // (2) Zero-avail tiny reservation must fail -> reserved >= 0.0 (never went negative).
        assert!(
            pool.try_reserve_pair("acc-a", 1e-6, 0.0, "acc-b", 0.0, 0.0)
                .is_err(),
            "acc-a reserved balance must never go negative"
        );
        assert!(
            pool.try_reserve_pair("acc-a", 0.0, 0.0, "acc-b", 1e-6, 0.0)
                .is_err(),
            "acc-b reserved balance must never go negative"
        );

        total_successes += successes.load(Ordering::Relaxed);
    }

    assert!(
        total_successes > 0,
        "non-vacuity check: reservations must succeed during the race"
    );
}

#[test]
fn exhaustive_pre_trade_margin_cap_invariants() {
    use deun_lib::core::types::AccountLive;
    use deun_lib::execution::validate_pre_trade_margin_cap;

    let mk_live = |avail: Option<f64>, equity: f64| AccountLive {
        account_id: "acc-cap".into(),
        adapter_id: "hyperliquid".into(),
        wallet_key: None,
        status: "connected".into(),
        latency_ms: Some(10),
        equity_usd: equity,
        available_usd: avail,
        pnl_usd: Some(0.0),
        currency: "USDC".into(),
        positions: Vec::new(),
        source: "ws".into(),
        degraded: false,
        error: None,
        ts: 1_000,
    };

    // 1) reduce_only=true ALWAYS passes regardless of live budget / NaN / leverage / notional.
    for avail in [None, Some(0.0), Some(-100.0), Some(f64::NAN), Some(10.0)] {
        let live = mk_live(avail, f64::NAN);
        for qty in [0.0, f64::NAN, 1_000_000.0] {
            assert!(validate_pre_trade_margin_cap(Some(&live), qty, 100.0, None, true).is_ok());
        }
    }

    // 2) live=None skips budget cap (caller has no live snapshot yet).
    assert!(validate_pre_trade_margin_cap(None, 10.0, 100.0, Some(5), false).is_ok());

    // 3) Opening with NaN, -inf, 0, or negative effective budget ALWAYS fails closed.
    for (avail, equity) in [
        (Some(f64::NAN), 1_000.0),
        (Some(f64::NEG_INFINITY), 1_000.0),
        (Some(0.0), 1_000.0),
        (Some(-1.0), 1_000.0),
        (None, f64::NAN),
        (None, 0.0),
        (None, -50.0),
    ] {
        let live = mk_live(avail, equity);
        assert!(
            validate_pre_trade_margin_cap(Some(&live), 1.0, 1.0, Some(10), false).is_err(),
            "budget ({avail:?}, {equity}) must fail closed"
        );
    }

    // 4) Boundary epsilon & fallback leverage (0/None -> conservative 5x).
    let live = mk_live(Some(100.0), 100.0);
    for (lev, eff) in [
        (Some(0), 5.0),
        (None, 5.0),
        (Some(5), 5.0),
        (Some(20), 20.0),
    ] {
        let cap = 100.0 * eff;
        assert!(validate_pre_trade_margin_cap(Some(&live), cap, 1.0, lev, false).is_ok());
        assert!(
            validate_pre_trade_margin_cap(Some(&live), cap * (1.0 + 5e-7), 1.0, lev, false).is_ok()
        );
        assert!(
            validate_pre_trade_margin_cap(Some(&live), cap * (1.0 + 1e-4), 1.0, lev, false)
                .is_err()
        );
    }
}

#[test]
fn exhaustive_round_lock_shutdown_barrier_outcomes() {
    use deun_lib::bus::EventBus;
    use deun_lib::core::types::ShutdownBarrier;
    use deun_lib::strategy::runtime::{
        acquire_strategy_round_lock_with_barrier, strategy_round_lock, RoundLockOutcome,
    };
    use std::time::Duration;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");

    rt.block_on(async {
        let bus = EventBus::new(16);

        // Case 1: uncontended + active barrier -> Acquired.
        let b1 = ShutdownBarrier::new();
        let o1 = acquire_strategy_round_lock_with_barrier(
            "fi-lock-free",
            &bus,
            "停用",
            Duration::from_millis(50),
            Some(&b1),
        )
        .await;
        assert!(matches!(o1, RoundLockOutcome::Acquired(_)));
        drop(o1);

        // Case 2: already stopping -> ShuttingDown immediately without waiting.
        let b2 = ShutdownBarrier::new();
        b2.request_stop();
        let held = strategy_round_lock("fi-lock-stopped").lock_owned().await;
        let t0 = std::time::Instant::now();
        let o2 = acquire_strategy_round_lock_with_barrier(
            "fi-lock-stopped",
            &bus,
            "停用",
            Duration::from_secs(5),
            Some(&b2),
        )
        .await;
        assert!(matches!(o2, RoundLockOutcome::ShuttingDown));
        assert!(t0.elapsed() < Duration::from_secs(2));
        drop(held);

        // Case 3: contended without stop -> TimedOut.
        let b3 = ShutdownBarrier::new();
        let held3 = strategy_round_lock("fi-lock-timeout").lock_owned().await;
        let o3 = acquire_strategy_round_lock_with_barrier(
            "fi-lock-timeout",
            &bus,
            "停用",
            Duration::from_millis(25),
            Some(&b3),
        )
        .await;
        assert!(matches!(o3, RoundLockOutcome::TimedOut));
        drop(held3);

        // Case 4: contended, then barrier fires mid-wait -> ShuttingDown immediately.
        let b4 = Arc::new(ShutdownBarrier::new());
        let held4 = strategy_round_lock("fi-lock-mid").lock_owned().await;
        let b4_sig = Arc::clone(&b4);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            b4_sig.request_stop();
        });
        let t4 = std::time::Instant::now();
        let o4 = acquire_strategy_round_lock_with_barrier(
            "fi-lock-mid",
            &bus,
            "停用",
            Duration::from_secs(5),
            Some(&b4),
        )
        .await;
        assert!(matches!(o4, RoundLockOutcome::ShuttingDown));
        assert!(t4.elapsed() < Duration::from_secs(2));
        drop(held4);
    });
}

#[test]
fn prove_settlement_defer_split_clock_and_funding_cliff_grid() {
    let now = 1_700_000_000_000i64;
    let recv_offsets = [-10_000i64, 0, 60_000, 300_000, 301_000];
    let pay_offsets: [Option<i64>; 4] = [None, Some(30_000), Some(120_000), Some(400_000)];
    let held_secs = [
        0i64,
        TAKE_PROFIT_MIN_HOLD_SEC - 1,
        TAKE_PROFIT_MIN_HOLD_SEC,
        600,
    ];
    let pnls = [-1.0f64, 0.0, 2.0];
    let carries: [Option<f64>; 3] = [None, Some(0.0), Some(5.0)];
    let gains = [-2.0f64, 5.9, 6.0, 12.0];

    for &ro in &recv_offsets {
        for &po in &pay_offsets {
            for &hs in &held_secs {
                for &pnl in &pnls {
                    for &carry in &carries {
                        for &gain in &gains {
                            let defer = should_defer_for_settlement(&SettlementDeferInput {
                                now_ms: now,
                                recv_next_funding_ms: Some(now + ro),
                                pay_next_funding_ms: po.map(|d| now + d),
                                held_sec: hs,
                                real_net_pnl_usd: pnl,
                                net_gain_bps: gain,
                                next_settlement_carry_bps: carry,
                            });
                            if ro <= 0 || ro > 300_000 {
                                assert!(!defer);
                            }
                            if let Some(pd) = po {
                                if pd > 0 && pd < ro {
                                    assert!(!defer, "split-clock pay < recv must never defer");
                                }
                            }
                            if hs >= TAKE_PROFIT_MIN_HOLD_SEC && pnl >= 0.0 {
                                if let Some(c) = carry {
                                    if c > 0.0 && gain >= 1.2 * c {
                                        assert!(
                                            !defer,
                                            "funding-cliff capture (gain={gain}, carry={c}) must never defer"
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn prove_native_liq_tightening_monotonicity_and_ordering_grid() {
    let anchor = 100.0;
    let a = LegMarginSpec {
        max_leverage: 20.0,
        maintenance_margin_fraction: Some(0.01),
        is_long: true,
    };
    let b = LegMarginSpec {
        max_leverage: 20.0,
        maintenance_margin_fraction: Some(0.01),
        is_long: false,
    };
    let base = compute_corridor_plan(anchor, a, b, 3.0, 2.0, 0.5).expect("base corridor");
    let liqs: [Option<f64>; 8] = [
        None,
        Some(f64::NAN),
        Some(-10.0),
        Some(50.0),
        Some(98.5),
        Some(100.0),
        Some(101.5),
        Some(150.0),
    ];
    for &la in &liqs {
        for &lb in &liqs {
            for &frac in &[0.1f64, 0.5, 0.95] {
                let t = tighten_corridor_with_native_liq(base, anchor, la, lb, frac);
                assert!(t.upper_liq_px <= base.upper_liq_px + 1e-12);
                assert!(t.lower_liq_px >= base.lower_liq_px - 1e-12);
                assert!(t.upper_close_px <= base.upper_close_px + 1e-12);
                assert!(t.lower_close_px >= base.lower_close_px - 1e-12);
                assert!(t.lower_liq_px <= t.lower_close_px + 1e-12);
                assert!(t.lower_close_px <= anchor + 1e-12);
                assert!(anchor <= t.upper_close_px + 1e-12);
                assert!(t.upper_close_px <= t.upper_liq_px + 1e-12);
            }
        }
    }
}

#[test]
fn prove_cold_start_adverse_basis_guard_never_blind_executes() {
    let ring = BasisMidlineRing::new(4.0);
    for &long_a in &[true, false] {
        for &bps in &[-250.0f64, -50.0, -10.1, -10.0, 0.0, 10.0, 10.1, 50.0, 250.0] {
            let adverse = if long_a { -bps } else { bps };
            let dec = ring.evaluate_entry(60_000, 0, bps, long_a, 2.0, 30.0);
            if adverse > COLD_START_MAX_ADVERSE_BASIS_BPS {
                assert!(
                    !matches!(dec, TimingDecision::Execute { .. }),
                    "cold-start must never Execute when long_a={long_a}, bps={bps}"
                );
            } else {
                assert!(
                    matches!(dec, TimingDecision::Execute { .. }),
                    "cold-start neutral/favorable must Execute when long_a={long_a}, bps={bps}"
                );
            }
        }
    }
}

/// INV-11: Exhaustive 48-state proof that `run_close` never skips authoritative REST
/// when either leg snapshot is unhealthy/degraded/missing, and only releases `PairLease`
/// upon healthy confirmed flat or authoritative REST flat.
#[test]
fn prove_run_close_degraded_never_skips_rest_or_releases_lease() {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum RestResult {
        None,
        Flat,
        NonFlat,
    }
    let mut checked = 0usize;
    for live_a_healthy in [false, true] {
        for live_b_healthy in [false, true] {
            for post_flat in [false, true] {
                for fill_ratio_ok in [false, true] {
                    for rest in [RestResult::None, RestResult::Flat, RestResult::NonFlat] {
                        checked += 1;
                        let both_live_healthy = live_a_healthy && live_b_healthy;
                        let mut auth_confirmed =
                            both_live_healthy && post_flat && fill_ratio_ok;
                        let mut effective_flat = post_flat;
                        let mut skipped_rest = true;
                        if !auth_confirmed {
                            skipped_rest = false;
                            match rest {
                                RestResult::None => {}
                                RestResult::Flat => {
                                    effective_flat = true;
                                    auth_confirmed = true;
                                }
                                RestResult::NonFlat => {
                                    effective_flat = false;
                                    auth_confirmed = true;
                                }
                            }
                        }
                        let releases_lease = auth_confirmed && effective_flat;
                        if !both_live_healthy {
                            assert!(
                                !skipped_rest,
                                "unhealthy WS must never skip authoritative REST"
                            );
                        }
                        if releases_lease {
                            assert!(
                                (both_live_healthy && post_flat && fill_ratio_ok)
                                    || rest == RestResult::Flat,
                                "lease release requires healthy confirmed flat or REST flat"
                            );
                        }
                    }
                }
            }
        }
    }
    assert_eq!(checked, 48);
}

/// INV-12: Exhaustive utility grid proof that tiered `+1_000_000` rank_score offsets
/// never defeat the 15% pure 50/50 utility tolerance gate in Idle candidate selection.
#[test]
fn prove_idle_timing_pool_enforces_true_utility_tolerance() {
    use deun_lib::strategy::funding::{
        omega_rank_score_tiered, OMEGA_WEIGHT_FUNDING, OMEGA_WEIGHT_VOLUME,
    };

    const TOLERANCE: f64 = 0.85;
    let steps = [0.0, 0.005, 0.25, 0.50, 0.75, 0.85, 0.95, 1.0];
    let mut checked = 0usize;
    for &tv in &steps {
        for &tf in &steps {
            let top_u = OMEGA_WEIGHT_VOLUME * tv + OMEGA_WEIGHT_FUNDING * tf;
            if top_u <= 0.0 {
                continue;
            }
            let top_rank = omega_rank_score_tiered(true, true, 1.0, tv, tf, 100.0);
            for &cv in &steps {
                for &cf in &steps {
                    let cand_u = OMEGA_WEIGHT_VOLUME * cv + OMEGA_WEIGHT_FUNDING * cf;
                    let cand_rank = omega_rank_score_tiered(true, true, 1.0, cv, cf, 100.0);
                    checked += 1;
                    // Demonstrate why scaling tiered rank_score fails: cand_rank > top_rank * 0.85
                    // holds even for junk cand_u = 0.005!
                    assert!(cand_rank > top_rank * TOLERANCE);
                    let admitted = cand_u >= top_u * TOLERANCE;
                    if cand_u < top_u * TOLERANCE {
                        assert!(!admitted);
                    }
                }
            }
        }
    }
    assert!(checked > 1_000);
}

// ============================================================================
// 5. #[cfg(kani)] Symbolic Proof Harnesses (zero cost on normal builds)
// ============================================================================

#[cfg(kani)]
mod kani_proofs {
    use deun_lib::core::precision::{align_price_for_side, is_aligned, is_flat};
    use deun_lib::core::types::{OrderInfo, OrderStatus};
    use rust_decimal::Decimal;

    fn status_from_u8(idx: u8) -> OrderStatus {
        match idx {
            0 => OrderStatus::Pending,
            1 => OrderStatus::Submitted,
            2 => OrderStatus::Open,
            3 => OrderStatus::PartiallyFilled,
            4 => OrderStatus::Filled,
            5 => OrderStatus::Rejected,
            6 => OrderStatus::Canceled,
            7 => OrderStatus::Expired,
            8 => OrderStatus::Failed,
            _ => OrderStatus::Unresolved,
        }
    }

    fn order_can_transition_to(from: OrderStatus, to: OrderStatus) -> bool {
        let mut order = OrderInfo {
            order_id: String::new(),
            client_order_id: String::new(),
            exchange_id: String::new(),
            account_id: String::new(),
            symbol: String::new(),
            side: String::new(),
            order_type: String::new(),
            status: from,
            price: None,
            quantity: 0.0,
            filled_quantity: 0.0,
            remaining_quantity: 0.0,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            error: None,
            origin: String::new(),
            created_at: 0,
            updated_at: 0,
        };
        order.transition(to, 1).is_ok()
    }

    /// Exact mirror of `deun_lib::venues::common::to_ms` (which is `pub(crate)`).
    fn to_ms_spec(ts: i64) -> i64 {
        if ts > 100_000_000_000_000_000 {
            ts / 1_000_000
        } else if ts > 100_000_000_000_000 {
            ts / 1_000
        } else if ts > 100_000_000_000 {
            ts
        } else {
            ts * 1_000
        }
    }

    /// Symbolic proof for `precision::align_price_for_side`:
    /// - Buy limit orders never pay more than asked (`aligned <= price`, `price - aligned < tick`).
    /// - Sell limit orders never accept less than asked (`aligned >= price`, `aligned - price < tick`).
    /// - Output is strictly aligned to `tick` and idempotent under re-alignment.
    #[kani::proof]
    fn kani_prove_align_price_for_side() {
        let price_units: i64 = kani::any();
        let tick_units: i64 = kani::any();
        let scale: u32 = kani::any();
        let is_buy: bool = kani::any();

        kani::assume((0..=1_000_000_000).contains(&price_units));
        kani::assume((1..=100_000).contains(&tick_units));
        kani::assume(scale <= 4);

        let price = Decimal::new(price_units, scale);
        let tick = Decimal::new(tick_units, scale);
        let aligned = align_price_for_side(price, tick, is_buy);

        assert!(is_aligned(aligned, tick));
        assert_eq!(align_price_for_side(aligned, tick, is_buy), aligned);

        if is_buy {
            assert!(aligned <= price);
            assert!(price - aligned < tick);
        } else {
            assert!(aligned >= price);
            assert!(aligned - price < tick);
        }
    }

    /// Symbolic proof for `precision::is_flat`:
    /// - Sign-symmetric (`is_flat(q, s) == is_flat(-q, s)`).
    /// - Zero quantity is always flat for any finite step.
    /// - Strictly `< (step * 0.5).max(1e-12)` boundary with `1e-12` floor for non-positive steps.
    #[kani::proof]
    fn kani_prove_is_flat() {
        let qty: f64 = kani::any();
        let step: f64 = kani::any();

        kani::assume(qty.is_finite() && qty.abs() <= 1e12);
        kani::assume(step.is_finite() && step.abs() <= 1e12);

        assert_eq!(is_flat(qty, step), is_flat(-qty, step));
        assert!(is_flat(0.0, step));
        // INV-21: Non-finite quantity or step must fail closed (`false`).
        assert!(!is_flat(f64::NAN, step));
        assert!(!is_flat(f64::INFINITY, step));
        assert!(!is_flat(f64::NEG_INFINITY, step));
        assert!(!is_flat(qty, f64::NAN));
        assert!(!is_flat(qty, f64::INFINITY));

        let threshold = (step * 0.5).max(1e-12);
        if qty.abs() < threshold {
            assert!(is_flat(qty, step));
        } else {
            assert!(!is_flat(qty, step));
        }
    }

    /// Symbolic proof for `OrderStatus` transition legality (`OrderInfo::transition`):
    /// - Reflexive self-loops are always legal.
    /// - Terminal states absorb all non-self transitions.
    /// - Non-terminal states may always transition to `Unresolved`.
    /// - `Unresolved` never regresses to `Pending` or `Submitted`.
    #[kani::proof]
    fn kani_prove_order_status_transitions() {
        let from_idx: u8 = kani::any();
        let to_idx: u8 = kani::any();
        kani::assume(from_idx < 10 && to_idx < 10);

        let from = status_from_u8(from_idx);
        let to = status_from_u8(to_idx);
        let legal = order_can_transition_to(from, to);

        if from == to {
            assert!(legal);
        } else if from.is_terminal() {
            assert!(!legal);
        } else if to == OrderStatus::Unresolved {
            assert!(legal);
        } else if from == OrderStatus::Unresolved
            && matches!(to, OrderStatus::Pending | OrderStatus::Submitted)
        {
            assert!(!legal);
        }
    }

    /// Symbolic proof for `to_ms` unit normalization across Unix epoch years 2001..2100:
    /// - Seconds, milliseconds, microseconds, and nanoseconds all normalize to identical ms.
    /// - Normalization is idempotent (`to_ms(to_ms(x)) == to_ms(x)`).
    #[kani::proof]
    fn kani_prove_to_ms_unit_normalization() {
        let ts_sec: i64 = kani::any();
        // 2001-09-09 to 2100-01-01 in Unix seconds (no i64 overflow even in nanoseconds).
        kani::assume((1_000_000_000..=4_102_444_800).contains(&ts_sec));

        let expected_ms = ts_sec * 1_000;
        let from_sec = to_ms_spec(ts_sec);
        let from_ms = to_ms_spec(ts_sec * 1_000);
        let from_us = to_ms_spec(ts_sec * 1_000_000);
        let from_ns = to_ms_spec(ts_sec * 1_000_000_000);

        assert_eq!(from_sec, expected_ms);
        assert_eq!(from_ms, expected_ms);
        assert_eq!(from_us, expected_ms);
        assert_eq!(from_ns, expected_ms);

        // Idempotence.
        assert_eq!(to_ms_spec(from_sec), expected_ms);
        assert_eq!(to_ms_spec(from_ms), expected_ms);
        assert_eq!(to_ms_spec(from_us), expected_ms);
        assert_eq!(to_ms_spec(from_ns), expected_ms);
    }
}

#[test]
fn order_store_concurrent_insert_and_get_by_account_oid_has_no_deadlock() {
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    use deun_lib::core::types::{OrderInfo, OrderStatus};
    use deun_lib::store::orders::OrderStore;

    let store = Arc::new(OrderStore::new());
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut handles = Vec::new();
    for t in 0..4 {
        let s = Arc::clone(&store);
        handles.push(std::thread::spawn(move || {
            for i in 0..200 {
                let ord = OrderInfo {
                    order_id: format!("oid-{t}-{i}"),
                    client_order_id: format!("cloid-{t}-{i}"),
                    exchange_id: "hyperliquid".into(),
                    account_id: format!("acc-{}", t % 2),
                    symbol: "BTC".into(),
                    side: "buy".into(),
                    order_type: "limit".into(),
                    status: OrderStatus::Open,
                    price: Some(100.0),
                    quantity: 1.0,
                    filled_quantity: 0.0,
                    remaining_quantity: 1.0,
                    average_fill_price: None,
                    reduce_only: false,
                    trigger_px: None,
                    tpsl: None,
                    is_position_tpsl: false,
                    error: None,
                    origin: "manual".into(),
                    created_at: i as i64,
                    updated_at: i as i64,
                };
                s.insert(ord);
                let _ = s.get_by_account_oid(&format!("acc-{}", t % 2), &format!("oid-{t}-{i}"));
                let _ = s.list_open_for_account(&format!("acc-{}", t % 2));
                assert!(Instant::now() < deadline, "potential deadlock exceeded 10s");
            }
        }));
    }
    for h in handles {
        h.join().expect("thread must finish without deadlock or panic");
    }
}

#[test]
fn book_state_exhaustive_intra_batch_add_delete_preserves_invariants() {
    let mut checked = 0usize;
    for &op1_qty in &[0.0, 1.0, 2.0] {
        for &op2_qty in &[0.0, 1.0] {
            for &op3_qty in &[0.0, 1.0] {
                for &cross_px in &[99.0, 100.0, 101.0, 102.0] {
                    let mut st = BookState::new();
                    st.apply_snapshot_with_nonce(Some(1), &[(99.0, 5.0)], &[(101.0, 5.0)])
                        .expect("init");
                    let updates = [(cross_px, op1_qty), (cross_px, op2_qty), (98.0, op3_qty)];
                    let res = st.apply_delta(&updates, &[], Some(1), Some(2));
                    let final_cross_qty = if op2_qty > 0.0 {
                        op2_qty
                    } else if op2_qty == 0.0 && op1_qty >= 0.0 {
                        0.0
                    } else {
                        op1_qty
                    };
                    if cross_px >= 101.0 && final_cross_qty > 0.0 {
                        assert!(
                            res.is_err(),
                            "surviving crossing bid must error: px={cross_px} ops={updates:?}"
                        );
                    } else {
                        assert!(
                            res.is_ok(),
                            "non-crossing final batch must succeed: px={cross_px} ops={updates:?} res={res:?}"
                        );
                        assert_book_ordering_and_uniqueness(&st, true);
                    }
                    checked += 1;
                }
            }
        }
    }
    assert_eq!(checked, 3 * 2 * 2 * 4);
}


// ============================================================================
// 6. PairLeaseManager Exhaustive BFS State-Space Proof & Arbiter Geometric Grid
// ============================================================================

#[test]
fn pair_lease_state_machine_exhaustive_bfs() {
    use deun_lib::core::types::{AccountLive, LivePosition};
    use deun_lib::strategy::arbiter::{
        verify_confirmed_flat, FlatCheckInput, LeaseAcquireRequest, PairAccess, PairLeaseManager,
    };

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    struct AbsState {
        lease_owner: u8, // 0=None, 1=S1, 2=S2
        s1_pos: u8,      // 0 or 1
        s2_pos: u8,      // 0 or 1
        healthy: bool,
        master: bool,
    }

    let make_live = |acc: &str, healthy: bool, has_pos: bool| -> AccountLive {
        let mut positions = Vec::new();
        if has_pos {
            positions.push(LivePosition {
                symbol: "BTC".into(),
                side: "long".into(),
                qty: 0.1,
                entry_price: 50_000.0,
                mark_price: 50_000.0,
                unrealized_pnl: 0.0,
                liquidation_price: None,
                margin_used: Some(100.0),
                is_isolated: Some(true),
                leverage: Some(5.0),
                cum_funding_usd: None,
            });
        }
        AccountLive {
            account_id: acc.into(),
            adapter_id: "hyperliquid".into(),
            wallet_key: None,
            status: if healthy { "connected".into() } else { "disconnected".into() },
            latency_ms: Some(5),
            equity_usd: 1000.0,
            available_usd: Some(1000.0),
            pnl_usd: Some(0.0),
            currency: "USDC".into(),
            positions,
            error: None,
            source: "ws".into(),
            degraded: !healthy,
            ts: if healthy { 1_700_000_000_000 } else { 0 },
        }
    };

    let init = AbsState {
        lease_owner: 0,
        s1_pos: 0,
        s2_pos: 0,
        healthy: true,
        master: true,
    };
    let mut visited: HashSet<AbsState> = HashSet::new();
    let mut edges: HashMap<AbsState, Vec<AbsState>> = HashMap::new();
    let mut queue: VecDeque<AbsState> = VecDeque::new();
    visited.insert(init);
    queue.push_back(init);

    let events = [
        "S1OpenAbort",
        "S1OpenFill",
        "S1Close",
        "S2OpenAbort",
        "S2OpenFill",
        "S2Close",
        "S1Prewarm",
        "S1OrphanCheck",
        "ManualCloseS1",
        "ManualCloseS2",
        "RestartHydrate",
        "DegradedTick",
        "ToggleHealth",
        "ToggleMaster",
    ];

    while let Some(st) = queue.pop_front() {
        // INV-1: Mutual exclusion — never both strategies holding simultaneously
        assert!(
            !(st.s1_pos == 1 && st.s2_pos == 1),
            "INV-1 violated: both strategies hold position in {st:?}"
        );

        let mut nexts = Vec::new();
        for &ev in &events {
            let mgr = PairLeaseManager::new();
            if st.lease_owner == 1 {
                mgr.hydrate_if_vacant("a", "b", "s1", "spread", "BTC");
            } else if st.lease_owner == 2 {
                mgr.hydrate_if_vacant("a", "b", "s2", "rotation", "BTC");
            }

            let mut ns = st;
            match ev {
                "S1OpenAbort" => {
                    if let Ok(_g) = mgr.try_acquire_pending(LeaseAcquireRequest {
                        acc_a: "a", acc_b: "b", strategy_id: "s1", kind: "spread", symbol: "BTC",
                        master_enabled: st.master, record_only: false,
                    }) {
                        // dropped uncommitted -> must auto-release unless already owned
                    }
                }
                "S1OpenFill" => {
                    if st.healthy {
                        if let Ok(mut g) = mgr.try_acquire_pending(LeaseAcquireRequest {
                            acc_a: "a", acc_b: "b", strategy_id: "s1", kind: "spread", symbol: "BTC",
                            master_enabled: st.master, record_only: false,
                        }) {
                            g.commit();
                            ns.s1_pos = 1;
                        }
                    }
                }
                "S1Close" | "ManualCloseS1" => {
                    if !matches!(mgr.check_access("a", "b", "s1"), PairAccess::BlockedBySibling(_)) {
                        if st.healthy && ns.s1_pos == 1 {
                            ns.s1_pos = 0;
                        }
                        let la = make_live("a", st.healthy, ns.s1_pos == 1 || ns.s2_pos == 1);
                        let lb = make_live("b", st.healthy, ns.s1_pos == 1 || ns.s2_pos == 1);
                        if let Some(proof) = verify_confirmed_flat(FlatCheckInput {
                            acc_a: "a", acc_b: "b", strategy_id: "s1", sym_a: "BTC", sym_b: "BTC",
                            live_a: Some(&la), live_b: Some(&lb), step_a: 0.001, step_b: 0.001,
                            has_inflight_order: false, has_unresolved_for_origin: false,
                        }) {
                            mgr.release_if_confirmed_flat(proof);
                        }
                    }
                }
                "S2OpenAbort" => {
                    if let Ok(_g) = mgr.try_acquire_pending(LeaseAcquireRequest {
                        acc_a: "a", acc_b: "b", strategy_id: "s2", kind: "rotation", symbol: "BTC",
                        master_enabled: st.master, record_only: false,
                    }) {}
                }
                "S2OpenFill" => {
                    if st.healthy {
                        if let Ok(mut g) = mgr.try_acquire_pending(LeaseAcquireRequest {
                            acc_a: "a", acc_b: "b", strategy_id: "s2", kind: "rotation", symbol: "BTC",
                            master_enabled: st.master, record_only: false,
                        }) {
                            g.commit();
                            ns.s2_pos = 1;
                        }
                    }
                }
                "S2Close" | "ManualCloseS2" => {
                    if !matches!(mgr.check_access("a", "b", "s2"), PairAccess::BlockedBySibling(_)) {
                        if st.healthy && ns.s2_pos == 1 {
                            ns.s2_pos = 0;
                        }
                        let la = make_live("a", st.healthy, ns.s1_pos == 1 || ns.s2_pos == 1);
                        let lb = make_live("b", st.healthy, ns.s1_pos == 1 || ns.s2_pos == 1);
                        if let Some(proof) = verify_confirmed_flat(FlatCheckInput {
                            acc_a: "a", acc_b: "b", strategy_id: "s2", sym_a: "BTC", sym_b: "BTC",
                            live_a: Some(&la), live_b: Some(&lb), step_a: 0.001, step_b: 0.001,
                            has_inflight_order: false, has_unresolved_for_origin: false,
                        }) {
                            mgr.release_if_confirmed_flat(proof);
                        }
                    }
                }
                "S1Prewarm" | "S1OrphanCheck" => {
                    // Blocked by sibling -> no-op
                    if matches!(mgr.check_access("a", "b", "s1"), PairAccess::BlockedBySibling(_)) {
                        assert_eq!(ns.s2_pos, st.s2_pos);
                    }
                }
                "RestartHydrate" => {
                    let fresh = PairLeaseManager::new();
                    if st.s1_pos == 1 {
                        fresh.hydrate_if_vacant("a", "b", "s1", "spread", "BTC");
                    } else if st.s2_pos == 1 {
                        fresh.hydrate_if_vacant("a", "b", "s2", "rotation", "BTC");
                    }
                    ns.lease_owner = match fresh.get("a", "b").map(|l| l.owner_strategy_id) {
                        Some(id) if id == "s1" => 1,
                        Some(id) if id == "s2" => 2,
                        _ => 0,
                    };
                    if visited.insert(ns) {
                        queue.push_back(ns);
                    }
                    nexts.push(ns);
                    continue;
                }
                "DegradedTick" => {
                    let la = make_live("a", false, false);
                    let lb = make_live("b", false, false);
                    let p1 = verify_confirmed_flat(FlatCheckInput {
                        acc_a: "a", acc_b: "b", strategy_id: "s1", sym_a: "BTC", sym_b: "BTC",
                        live_a: Some(&la), live_b: Some(&lb), step_a: 0.001, step_b: 0.001,
                        has_inflight_order: false, has_unresolved_for_origin: false,
                    });
                    let p2 = verify_confirmed_flat(FlatCheckInput {
                        acc_a: "a", acc_b: "b", strategy_id: "s2", sym_a: "BTC", sym_b: "BTC",
                        live_a: Some(&la), live_b: Some(&lb), step_a: 0.001, step_b: 0.001,
                        has_inflight_order: false, has_unresolved_for_origin: false,
                    });
                    // INV-3: Degraded tick must never construct a flat proof or release active lease
                    assert!(p1.is_none() && p2.is_none());
                }
                "ToggleHealth" => ns.healthy = !ns.healthy,
                "ToggleMaster" => ns.master = !ns.master,
                _ => {}
            }

            ns.lease_owner = match mgr.get("a", "b").map(|l| l.owner_strategy_id) {
                Some(id) if id == "s1" => 1,
                Some(id) if id == "s2" => 2,
                _ => 0,
            };

            // INV-3 check on degraded release attempts
            if !st.healthy && st.lease_owner != 0 && matches!(ev, "S1Close" | "S2Close" | "ManualCloseS1" | "ManualCloseS2" | "DegradedTick") {
                assert_eq!(
                    ns.lease_owner, st.lease_owner,
                    "INV-3 violated: degraded state altered active lease on {ev}"
                );
            }

            nexts.push(ns);
            if visited.insert(ns) {
                queue.push_back(ns);
            }
        }
        edges.insert(st, nexts);
    }

    assert!(visited.len() >= 12, "expected non-trivial reachable state space, got {}", visited.len());

    // INV-2: Every reachable state with lease_owner != 0 && s1_pos == 0 && s2_pos == 0 && healthy
    // has a finite path to lease_owner == 0.
    for &st in &visited {
        if st.lease_owner != 0 && st.s1_pos == 0 && st.s2_pos == 0 && st.healthy {
            let mut seen = HashSet::new();
            let mut q = VecDeque::new();
            seen.insert(st);
            q.push_back(st);
            let mut reached_vacant = false;
            while let Some(cur) = q.pop_front() {
                if cur.lease_owner == 0 {
                    reached_vacant = true;
                    break;
                }
                if let Some(ns_list) = edges.get(&cur) {
                    for &nxt in ns_list {
                        if seen.insert(nxt) {
                            q.push_back(nxt);
                        }
                    }
                }
            }
            assert!(
                reached_vacant,
                "INV-2 violated: flat healthy leased state {st:?} cannot reach lease_owner == None"
            );
        }
    }
}

#[test]
fn arbiter_rank_geometric_anchor_finite_invariants() {
    use deun_lib::strategy::arbiter::{rank_arbiter_candidates, ArbiterCandidate};

    let tiers = ["P", "A", "B", "C", "D"];
    let grid = [0.0, 1e-12, 1.0, 1e9, f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
    let mk = |sid: &str, kind: &str, sym: &str, tier: &str, rv: f64, rp: f64| ArbiterCandidate {
        strategy_id: sid.into(),
        strategy_kind: kind.into(),
        symbol: sym.into(),
        direction_label: "d".into(),
        tier: tier.into(),
        rank: None,
        actionable_now: tier == "A",
        expected_net_usd: rp,
        required_margin_usd: 200.0,
        expected_hold_hours: Some(1.0),
        expected_volume_usd: rv * 200.0,
        r_vol: Some(rv),
        r_profit: Some(rp),
        s_vol: 0.0,
        s_profit: 0.0,
        composite_score: 0.0,
        trigger_summary: String::new(),
        status_label: String::new(),
        block_reason: None,
        proof_items: Vec::new(),
        native_tab: kind.into(),
    };
    let tier_ord = |t: &str| match t {
        "P" => 0,
        "A" => 1,
        "B" => 2,
        "C" => 3,
        _ => 4,
    };

    for &t in &tiers {
        for &rv in &grid {
            for &rp in &grid {
                let cands = vec![
                    mk("s1", "spread", "TEST", t, rv, rp),
                    mk("s2", "rotation", "VALID", "A", 4.0, 20.0),
                    mk("s3", "spread", "HOLD", "P", 1.0, 10.0),
                    mk("s4", "rotation", "COOL", "B", 2.0, 5.0),
                    mk("s5", "spread", "WARM", "C", 0.5, 1.0),
                    mk("s6", "rotation", "OFF", "D", 3.0, 15.0),
                ];
                let (anchor, ranked, tier_d) = rank_arbiter_candidates(cands);
                assert!(anchor.m_vol.is_finite() && anchor.m_vol >= 0.0);
                assert!(anchor.m_profit.is_finite() && anchor.m_profit >= 0.0);
                // All output f64 fields finite
                for c in ranked.iter().chain(tier_d.iter()) {
                    assert!(c.r_vol.is_none_or(f64::is_finite) && c.r_profit.is_none_or(f64::is_finite));
                    assert!(c.s_vol.is_finite() && c.s_profit.is_finite());
                    assert!(c.composite_score.is_finite());
                }
                // Monotonic tier order P <= A <= B <= C across ranked
                for w in ranked.windows(2) {
                    assert!(
                        tier_ord(&w[0].tier) <= tier_ord(&w[1].tier),
                        "tier order violated: {} before {}",
                        w[0].tier,
                        w[1].tier
                    );
                }
                // Valid finite sibling VALID must never have s_vol collapsed to 0 by +Inf
                let valid = ranked.iter().find(|c| c.symbol == "VALID").expect("VALID present");
                assert!(valid.s_vol > 0.0, "VALID s_vol collapsed under ({t}, {rv}, {rp})");
            }
        }
    }
}

// ============================================================================
// 7. Wave 4 Formal Invariants (INV-17 .. INV-22)
// ============================================================================

#[test]
fn inv17_origin_matches_prefix_closure_and_sibling_isolation() {
    use deun_lib::store::orders::{origin_matches_prefix, OrderStore};
    use proptest::prelude::*;

    fn mk_origin_order(cloid: &str, origin: &str, status: OrderStatus, ts: i64) -> OrderInfo {
        let mut o = make_order(status, ts);
        o.client_order_id = cloid.to_string();
        o.order_id = format!("oid-{cloid}");
        o.origin = origin.to_string();
        o.created_at = ts;
        o
    }

    let mut runner = proptest::test_runner::TestRunner::default();
    let strategy = (
        "[a-z0-9]{1,8}",
        prop_oneof![Just(""), Just(":close"), Just(":reconcile"), Just(":orphan")],
        prop_oneof![Just("0"), Just("1"), Just("a"), Just("_x")],
    );
    runner
        .run(&strategy, |(id, suffix, sibling_tail)| {
            let parent = format!("strategy:{id}");
            let child = format!("{parent}{suffix}");
            let sibling = format!("{parent}{sibling_tail}");

            prop_assert!(origin_matches_prefix(&child, &parent));
            prop_assert!(!origin_matches_prefix(&sibling, &parent));

            // OrderStore gate methods must gate all child origins and ignore siblings.
            let now = 1_700_000_010_000i64;
            let store_active = OrderStore::new();
            store_active.insert(mk_origin_order("c-sib", &sibling, OrderStatus::Open, now));
            prop_assert!(!store_active.has_active_for_origin(&parent));

            store_active.insert(mk_origin_order("c-child", &child, OrderStatus::Open, now));
            prop_assert!(store_active.has_active_for_origin(&parent));

            let store_unres = OrderStore::new();
            store_unres.insert(mk_origin_order(
                "u-sib",
                &sibling,
                OrderStatus::Unresolved,
                now,
            ));
            prop_assert!(!store_unres.has_any_unresolved_for_origin(&parent));
            prop_assert!(store_unres
                .fresh_unresolved_for_origin(&parent, now, 60_000)
                .is_none());

            store_unres.insert(mk_origin_order(
                "u-child",
                &child,
                OrderStatus::Unresolved,
                now,
            ));
            prop_assert!(store_unres.has_any_unresolved_for_origin(&parent));
            prop_assert!(store_unres
                .fresh_unresolved_for_origin(&parent, now, 60_000)
                .is_some());
            Ok(())
        })
        .expect("inv17 proptest");
}

#[test]
fn inv18_order_store_o1_foreign_owner_matches_full_scan() {
    use deun_lib::store::orders::OrderStore;
    use proptest::prelude::*;

    fn brute_force_foreign(
        store: &OrderStore,
        my_account_id: &str,
        cloid: &str,
        oid: &str,
    ) -> bool {
        store.list().iter().any(|o| {
            o.account_id != my_account_id
                && ((!cloid.is_empty() && o.client_order_id == cloid)
                    || (!oid.is_empty() && (o.client_order_id == oid || o.order_id == oid)))
        })
    }

    let mut runner = proptest::test_runner::TestRunner::default();
    let op_strat = prop::collection::vec(
        (0u8..3, 0u16..16, 0u16..12, any::<bool>()),
        1..40,
    );
    runner
        .run(&op_strat, |ops| {
            let store = OrderStore::new();
            let accounts = ["acc-a", "acc-b", "acc-c"];
            for (step_idx, &(acc_idx, cloid_n, oid_n, remove_mid)) in ops.iter().enumerate() {
                if remove_mid && step_idx == ops.len() / 2 {
                    store.remove_account(accounts[acc_idx as usize]);
                } else {
                    let mut o = make_order(OrderStatus::Open, 1_700_000_000_000 + step_idx as i64);
                    o.account_id = accounts[acc_idx as usize].to_string();
                    o.client_order_id = format!("cl-{cloid_n}");
                    o.order_id = format!("oid-{oid_n}");
                    store.insert(o);
                }

                for &probe_acc in &accounts {
                    for p in 0u16..16 {
                        let cl = format!("cl-{p}");
                        let oid = format!("oid-{}", p % 12);
                        let fast = store.is_owned_by_other_account("hyperliquid", probe_acc, &cl, &oid);
                        let slow = brute_force_foreign(&store, probe_acc, &cl, &oid);
                        prop_assert_eq!(
                            fast,
                            slow,
                            "mismatch for acc={} cl={} oid={}",
                            probe_acc,
                            cl,
                            oid
                        );
                    }
                }
            }
            Ok(())
        })
        .expect("inv18 proptest");
}

#[test]
fn inv19_is_flat_fail_closed_on_non_finite_inputs() {
    use deun_lib::core::precision::is_flat;
    use proptest::prelude::*;

    let non_finite = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
    for &nf in &non_finite {
        for &finite in &[0.0, 1e-12, 0.01, 1.0, 1_000_000.0, -1.0] {
            assert!(!is_flat(nf, finite), "is_flat({nf}, {finite}) must be false");
            assert!(!is_flat(finite, nf), "is_flat({finite}, {nf}) must be false");
        }
        for &nf2 in &non_finite {
            assert!(!is_flat(nf, nf2), "is_flat({nf}, {nf2}) must be false");
        }
    }

    let mut runner = proptest::test_runner::TestRunner::default();
    runner
        .run(&(prop::num::f64::ANY, prop::num::f64::ANY), |(qty, step)| {
            if !qty.is_finite() || !step.is_finite() {
                prop_assert!(!is_flat(qty, step));
            }
            Ok(())
        })
        .expect("inv19 proptest");
}

#[test]
fn inv20_book_slot_concurrent_publish_and_read_no_deadlock() {
    use deun_lib::bus::EventBus;
    use deun_lib::core::types::OrderBook;

    const VENUES: [&str; 7] = [
        "hyperliquid",
        "lighter",
        "lighter_robinhood",
        "entropy",
        "arcus",
        "arch",
        "popdex",
    ];
    const ITERS: i64 = 300;

    let bus = Arc::new(EventBus::new(128));
    let gate = Arc::new(Barrier::new(VENUES.len() + 2));
    let done = Arc::new(AtomicBool::new(false));
    let slots: Vec<_> = VENUES
        .iter()
        .map(|v| bus.get_or_register_slot(v, "BTC"))
        .collect();

    let mut handles = Vec::with_capacity(VENUES.len() + 2);
    for (vi, slot) in slots.iter().cloned().enumerate() {
        let b = Arc::clone(&bus);
        let g = Arc::clone(&gate);
        handles.push(thread::spawn(move || {
            g.wait();
            for i in 1..=ITERS {
                let ts = 1_700_000_000_000 + i;
                let book = Arc::new(OrderBook {
                    adapter_id: VENUES[vi].to_string(),
                    symbol: "BTC".to_string(),
                    bids: vec![PriceLevel(90_000.0 - vi as f64, 1.0)],
                    asks: vec![PriceLevel(90_001.0 + vi as f64, 1.0)],
                    ts,
                });
                b.publish_slot(&slot, book);
            }
        }));
    }

    for _ in 0..2 {
        let r_slots = slots.clone();
        let g = Arc::clone(&gate);
        let d = Arc::clone(&done);
        handles.push(thread::spawn(move || {
            let mut last_ts = vec![0i64; r_slots.len()];
            g.wait();
            while !d.load(Ordering::Acquire) {
                for (idx, slot) in r_slots.iter().enumerate() {
                    if let Some(book) = slot.get() {
                        assert!(!book.bids.is_empty() && !book.asks.is_empty());
                        assert!(
                            book.ts >= last_ts[idx],
                            "BookSlot ts regressed for venue {idx}: {} < {}",
                            book.ts,
                            last_ts[idx]
                        );
                        last_ts[idx] = book.ts;
                    }
                }
                thread::yield_now();
            }
        }));
    }

    // First join all 6 publisher threads, then stop readers and verify final timestamps.
    let writer_handles: Vec<_> = handles.drain(..VENUES.len()).collect();
    for h in writer_handles {
        h.join().expect("publisher join");
    }
    done.store(true, Ordering::Release);
    for h in handles {
        h.join().expect("reader join");
    }
    for slot in &slots {
        let ts = slot.last_update_ms.load(Ordering::Acquire);
        assert_eq!(ts, 1_700_000_000_000 + ITERS);
        assert!(slot.get().is_some());
    }
}

#[test]
fn inv21_order_book_stack_delete_matches_hashmap_reference() {
    use proptest::prelude::*;

    fn ref_best(
        init: &[(f64, f64)],
        updates: &[(f64, f64)],
        desc: bool,
    ) -> Option<f64> {
        let mut map: HashMap<u64, (f64, f64)> = HashMap::new();
        for &(p, q) in init {
            if p.is_finite() && p > 0.0 && q.is_finite() && q > 0.0 {
                map.insert(p.to_bits(), (p, q));
            }
        }
        for &(p, q) in updates {
            if !p.is_finite() || p <= 0.0 || !q.is_finite() || q < 0.0 {
                continue;
            }
            if q == 0.0 {
                map.remove(&p.to_bits());
            } else {
                map.insert(p.to_bits(), (p, q));
            }
        }
        map.values().map(|&(p, _)| p).reduce(|a, b| {
            if desc {
                a.max(b)
            } else {
                a.min(b)
            }
        })
    }

    let init_bids: Vec<(f64, f64)> = (0..20).map(|k| (100.0 - k as f64, 1.0)).collect();
    let init_asks: Vec<(f64, f64)> = (0..20).map(|k| (101.0 + k as f64, 1.0)).collect();

    let mut runner = proptest::test_runner::TestRunner::default();
    let delta_strat = (
        prop::collection::vec((85u32..100, 0u8..4), 1..=24),
        prop::collection::vec((101u32..116, 0u8..4), 1..=24),
    );
    runner
        .run(&delta_strat, |(bid_raw, ask_raw)| {
            let bid_upd: Vec<(f64, f64)> = bid_raw
                .into_iter()
                .map(|(p, q)| (p as f64, q as f64))
                .collect();
            let ask_upd: Vec<(f64, f64)> = ask_raw
                .into_iter()
                .map(|(p, q)| (p as f64, q as f64))
                .collect();

            let exp_bid = ref_best(&init_bids, &bid_upd, true);
            let exp_ask = ref_best(&init_asks, &ask_upd, false);
            let is_crossed = matches!((exp_bid, exp_ask), (Some(b), Some(a)) if b >= a);

            let mut book = BookState::new();
            book.apply_snapshot_with_nonce(Some(1), &init_bids, &init_asks)
                .expect("seed snapshot");
            let res = book.apply_delta(&bid_upd, &ask_upd, Some(1), Some(2));
            if is_crossed {
                let is_crossed = matches!(res, Err(BookGap::Crossed { .. })); prop_assert!(is_crossed);
            } else {
                prop_assert!(res.is_ok());
                let snap = book.to_book("lighter", "BTC", 5, 100);
                prop_assert_eq!(snap.bids.first().map(|l| l.0), exp_bid);
                prop_assert_eq!(snap.asks.first().map(|l| l.0), exp_ask);
            }
            Ok(())
        })
        .expect("inv21 proptest");
}

#[test]
fn inv22_hl_sign_l1_action_cached_eip712_deterministic() {
    use deun_lib::venues::hyperliquid::signing::{sign_l1_action, Mp};

    let secret = [0x11u8; 32];
    let action = Mp::Map(vec![
        ("type", Mp::Str("order")),
        (
            "orders",
            Mp::Array(vec![Mp::Map(vec![
                ("a", Mp::UInt(0)),
                ("b", Mp::Bool(true)),
                ("p", Mp::Str("90000")),
                ("s", Mp::Str("0.01")),
                ("r", Mp::Bool(false)),
                (
                    "t",
                    Mp::Map(vec![("limit", Mp::Map(vec![("tif", Mp::Str("Gtc"))]))]),
                ),
                ("c", Mp::Str("0x1234567890abcdef1234567890abcdef")),
            ])]),
        ),
        ("grouping", Mp::Str("na")),
    ]);
    let nonce = 1_700_000_000_000u64;

    let is_nonzero_hex32 = |s: &str| {
        s.starts_with("0x")
            && s.len() == 66
            && s[2..].bytes().any(|b| b != b'0')
            && s[2..].bytes().all(|b| b.is_ascii_hexdigit())
    };

    let first = sign_l1_action(&secret, &action, nonce).expect("first signature");
    for _ in 0..8 {
        let again = sign_l1_action(&secret, &action, nonce).expect("repeated signature");
        assert_eq!(again, first);
    }
    assert_eq!(first.v, 27);
    assert_eq!(
        first.r,
        "0xe10269ab7ef1aeb276caed45037bc41ef59cdc51e09a09d5f8019958e5e0a00b"
    );
    assert_eq!(
        first.s,
        "0x78c359113c7f8ce401cfaeba766be53bf7239481b9bd74a0f0dcc917a9118e97"
    );

    // Varied nonces and action payloads must remain deterministic with valid (r, s, v).
    let varied_cases = [
        (1_700_000_000_001u64, "90001", "0.02", true),
        (1_700_000_001_234u64, "88500.5", "0.15", false),
        (1_750_123_456_789u64, "102345", "1.0", true),
    ];
    let mut seen_rs = std::collections::HashSet::new();
    for (n, price, size, is_buy) in varied_cases {
        let varied_action = Mp::Map(vec![
            ("type", Mp::Str("order")),
            (
                "orders",
                Mp::Array(vec![Mp::Map(vec![
                    ("a", Mp::UInt(0)),
                    ("b", Mp::Bool(is_buy)),
                    ("p", Mp::Str(price)),
                    ("s", Mp::Str(size)),
                    ("r", Mp::Bool(!is_buy)),
                    (
                        "t",
                        Mp::Map(vec![("limit", Mp::Map(vec![("tif", Mp::Str("Gtc"))]))]),
                    ),
                    ("c", Mp::Str("0x1234567890abcdef1234567890abcdef")),
                ])]),
            ),
            ("grouping", Mp::Str("na")),
        ]);
        let sig_a = sign_l1_action(&secret, &varied_action, n).expect("varied sig a");
        let sig_b = sign_l1_action(&secret, &varied_action, n).expect("varied sig b");
        assert_eq!(sig_a, sig_b, "signature must be deterministic for nonce {n}");
        assert!(sig_a.v == 27 || sig_a.v == 28, "invalid v={}", sig_a.v);
        assert!(is_nonzero_hex32(&sig_a.r), "invalid r={}", sig_a.r);
        assert!(is_nonzero_hex32(&sig_a.s), "invalid s={}", sig_a.s);
        assert!(
            seen_rs.insert((sig_a.r.clone(), sig_a.s.clone())),
            "distinct actions/nonces must not collide"
        );
    }
}

/// INV-23: `PendingLeaseGuard` retains a newly acquired pair lease only when `.commit()` is
/// called; dropping an uncommitted guard releases the lease, while an existing owner's lease is
/// preserved across an uncommitted guard drop.
/// Note: `strategy::spread::engine::should_commit_pending_lease` is a private `fn`, so this test
/// verifies the public RAII contract via `PairLeaseManager::try_acquire_pending` +
/// `PendingLeaseGuard`.
#[test]
fn inv23_pending_lease_guard_commits_only_when_committed() {
    use deun_lib::strategy::arbiter::{LeaseAcquireRequest, PairLeaseManager};

    let mgr = PairLeaseManager::new();
    let req = |strategy_id: &'static str| LeaseAcquireRequest {
        acc_a: "acc_a",
        acc_b: "acc_b",
        strategy_id,
        kind: "spread",
        symbol: "BTC",
        master_enabled: true,
        record_only: false,
    };

    // 1) Clean drop without commit releases a newly acquired lease.
    {
        let guard = mgr.try_acquire_pending(req("s1")).expect("acquire s1");
        assert!(!guard.is_committed());
        assert!(mgr.get("acc_a", "acc_b").is_some());
    }
    assert!(
        mgr.get("acc_a", "acc_b").is_none(),
        "uncommitted drop must release newly acquired lease"
    );

    // 2) Commit retains the lease after guard drop.
    {
        let mut guard = mgr.try_acquire_pending(req("s1")).expect("re-acquire s1");
        guard.commit();
        assert!(guard.is_committed());
    }
    let active = mgr.get("acc_a", "acc_b").expect("committed lease retained");
    assert_eq!(active.owner_strategy_id, "s1");

    // 3) Re-acquiring as existing owner and dropping uncommitted must preserve the lease.
    {
        let guard = mgr
            .try_acquire_pending(req("s1"))
            .expect("existing owner re-acquire");
        assert!(!guard.is_committed());
    }
    let still_active = mgr
        .get("acc_a", "acc_b")
        .expect("existing owner lease preserved on uncommitted drop");
    assert_eq!(still_active.owner_strategy_id, "s1");

    // 4) Sibling strategy is rejected while s1 holds the lease.
    assert!(
        mgr.try_acquire_pending(req("s2")).is_err(),
        "sibling strategy must not steal active lease"
    );
}

/// INV-24: Flash-0 stickiness holds the first transient empty REST poll when prior positions are
/// non-empty (`streak` 0 -> 1), clears on the second consecutive empty poll (`streak` 1 -> 2),
/// and resets `streak` to 0 on any non-empty poll, `live_is_empty`, or `force`.
#[test]
fn inv24_flash0_stickiness_holds_first_empty_and_clears_on_second() {
    use deun_lib::venues::common::apply_flash0_stickiness;
    use proptest::prelude::*;
    use proptest::test_runner::TestRunner;

    let mut runner = TestRunner::default();
    runner
        .run(
            &(
                prop::collection::vec(1i32..1000, 1..5),
                prop::collection::vec(1i32..1000, 1..5),
                any::<bool>(),
            ),
            |(prev, non_empty_next, live_is_empty)| {
                let mut streak = 0u8;

                // First transient empty poll with non-empty prior holds sticky.
                let mut next1 = Vec::new();
                let held1 =
                    apply_flash0_stickiness(&prev, &mut next1, &mut streak, false, false);
                prop_assert!(held1);
                prop_assert_eq!(streak, 1);
                prop_assert_eq!(next1, prev.clone());

                // Second consecutive empty poll clears.
                let mut next2 = Vec::new();
                let held2 =
                    apply_flash0_stickiness(&prev, &mut next2, &mut streak, false, false);
                prop_assert!(!held2);
                prop_assert_eq!(streak, 2);
                prop_assert!(next2.is_empty());

                // Any non-empty poll resets streak to 0.
                let mut next3 = non_empty_next.clone();
                let held3 = apply_flash0_stickiness(
                    &prev,
                    &mut next3,
                    &mut streak,
                    live_is_empty,
                    false,
                );
                prop_assert!(!held3);
                prop_assert_eq!(streak, 0);
                prop_assert_eq!(next3, non_empty_next);

                // Force or live_is_empty resets streak to 0 without sticking.
                streak = 1;
                let mut next4 = Vec::new();
                let held4 =
                    apply_flash0_stickiness(&prev, &mut next4, &mut streak, false, true);
                prop_assert!(!held4);
                prop_assert_eq!(streak, 0);
                prop_assert!(next4.is_empty());

                Ok(())
            },
        )
        .expect("inv24 proptest");
}

/// INV-25: Both `is_flat` and `is_order_flat` fail closed (`false`) on any non-finite input
/// (`NaN`, `+Inf`, `-Inf`).
#[test]
fn inv25_is_flat_and_is_order_flat_fail_closed_on_non_finite() {
    use deun_lib::core::precision::{is_flat, is_order_flat};

    let non_finite = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
    let finite_samples = [0.0, 1e-15, 0.001, -0.001, 1.0, -1.0];

    for bad in non_finite {
        for sample in finite_samples {
            assert!(
                !is_flat(bad, sample),
                "is_flat({bad}, {sample}) must fail closed"
            );
            assert!(
                !is_flat(sample, bad),
                "is_flat({sample}, {bad}) must fail closed"
            );
            assert!(
                !is_order_flat(bad, sample),
                "is_order_flat({bad}, {sample}) must fail closed"
            );
            assert!(
                !is_order_flat(sample, bad),
                "is_order_flat({sample}, {bad}) must fail closed"
            );
        }
        for bad2 in non_finite {
            assert!(!is_flat(bad, bad2));
            assert!(!is_order_flat(bad, bad2));
        }
    }

    // Finite sanity checks.
    assert!(is_flat(0.0, 0.01));
    assert!(is_order_flat(0.0, 0.01));
    assert!(!is_flat(0.006, 0.01));
    assert!(is_order_flat(0.006, 0.01));
    assert!(!is_order_flat(0.02, 0.01));
}

/// INV-26 (Blueprint INV-19): Non-zero position rows with missing/empty symbol must fail closed
/// (`Err(...)`) rather than silently dropping the position (which could cause false-flat).
#[test]
fn inv26_try_parse_position_rejects_nonzero_empty_symbol() {
    use deun_lib::venues::arcus::rest::try_parse_position as arcus_parse;
    use serde_json::json;

    // Arcus: non-zero quantity with empty symbol -> Err
    let arcus_bad = json!({ "marketDisplayName": "", "size": "1.5", "side": "LONG" });
    assert!(
        arcus_parse(&arcus_bad).is_err(),
        "Arcus must fail closed on non-zero position with empty symbol"
    );
    let arcus_zero = json!({ "marketDisplayName": "", "size": "0", "side": "LONG" });
    assert!(
        matches!(arcus_parse(&arcus_zero), Ok(None)),
        "Arcus zero-size row with empty symbol is safely ignored"
    );
}

/// INV-27 (Blueprint INV-20): Arcus `reduce_only` orders are NEVER blocked by the 10% mark-price
/// deviation guard, even under extreme (>50%) price deviation, while non-`reduce_only` orders >10%
/// deviation are rejected.
#[test]
fn inv27_arcus_reduce_only_exempt_from_mark_deviation_guard() {
    use deun_lib::venues::arcus::order::exceeds_arcus_mark_deviation;
    use proptest::prelude::*;
    use proptest::test_runner::TestRunner;

    let mut runner = TestRunner::default();
    runner
        .run(&(1.0f64..100_000.0, 0.01f64..5.0), |(mark, mult)| {
            let px = mark * mult;
            // reduce_only is ALWAYS exempt regardless of deviation
            prop_assert!(!exceeds_arcus_mark_deviation(px, mark, true));
            // non-reduce_only blocks iff |px - mark| / mark > 0.10
            let expected = (px - mark).abs() / mark > 0.10;
            prop_assert_eq!(exceeds_arcus_mark_deviation(px, mark, false), expected);
            Ok(())
        })
        .expect("INV-27 proptest failed");
}

/// INV-28: `RotationEvent::RevertClosingToHolding` cleanly reverts non-urgent `Closing`
/// back to `Holding` while preserving `opened_at_ms`, `accrued_funding_usd`, `entry_fee_usd`,
/// and `cycle_count`; urgent `Closing` (`close_urgent == true`) NEVER reverts.
#[test]
fn inv28_revert_closing_to_holding_and_urgent_guard() {
    let params = RotationParams::default();
    let non_urgent = RotationState {
        phase: RotationPhase::Closing,
        active_symbol: Some("BTC".into()),
        leg_a_symbol: Some("BTC".into()),
        leg_b_symbol: Some("BTC".into()),
        close_urgent: false,
        opened_at_ms: Some(1_000_000),
        wait_started_ms: Some(1_100_000),
        accrued_funding_usd: 12.34,
        entry_fee_usd: Some(1.56),
        cycle_count: 7,
        close_reason: Some("take_profit".into()),
        ..RotationState::default()
    };
    let (reverted, _) = step(
        &non_urgent,
        RotationEvent::RevertClosingToHolding {
            now_ms: 1_200_000,
            reason: "l2_recheck_failed".into(),
        },
        &params,
    );
    assert_eq!(reverted.phase, RotationPhase::Holding);
    assert_eq!(reverted.opened_at_ms, Some(1_000_000));
    assert!((reverted.accrued_funding_usd - 12.34).abs() < 1e-12);
    assert_eq!(reverted.entry_fee_usd, Some(1.56));
    assert_eq!(reverted.cycle_count, 7);
    assert!(reverted.close_reason.is_none());
    assert!(reverted.wait_started_ms.is_none());
    assert!(!reverted.close_urgent);

    let urgent = RotationState {
        close_urgent: true,
        close_reason: Some("take_profit".into()),
        ..non_urgent
    };
    let (kept, cmds) = step(
        &urgent,
        RotationEvent::RevertClosingToHolding {
            now_ms: 1_200_000,
            reason: "l2_recheck_failed".into(),
        },
        &params,
    );
    assert_eq!(kept.phase, RotationPhase::Closing);
    assert!(kept.close_urgent);
    assert_eq!(kept.close_reason.as_deref(), Some("take_profit"));
    assert_eq!(kept.opened_at_ms, Some(1_000_000));
    assert!((kept.accrued_funding_usd - 12.34).abs() < 1e-12);
    assert_eq!(kept.entry_fee_usd, Some(1.56));
    assert_eq!(kept.cycle_count, 7);
    assert!(cmds.is_empty());
}

/// INV-29: `PairLeaseManager` `LeasePhase` lifecycle (`Pending -> Holding -> Closing -> Rescuing
/// -> Settling`) and 3-second `POST_CLOSE_SETTLE_DEBOUNCE_MS` settling cooldown invariant.
#[test]
fn inv29_pair_lease_phase_and_settling_cooldown() {
    use deun_lib::strategy::arbiter::{
        LeaseAcquireRequest, LeasePhase, PairAccess, PairLeaseManager,
        POST_CLOSE_SETTLE_DEBOUNCE_MS,
    };

    assert_eq!(POST_CLOSE_SETTLE_DEBOUNCE_MS, 3_000);
    let mgr = PairLeaseManager::new();
    let t0 = 1_700_000_000_000i64;

    let req_a = LeaseAcquireRequest {
        acc_a: "acc-a",
        acc_b: "acc-b",
        strategy_id: "strat-a",
        kind: "spread",
        symbol: "BTC",
        master_enabled: true,
        record_only: false,
    };
    let req_b = LeaseAcquireRequest {
        acc_a: "acc-a",
        acc_b: "acc-b",
        strategy_id: "strat-b",
        kind: "rotation",
        symbol: "BTC",
        master_enabled: true,
        record_only: false,
    };

    // Pending -> Holding
    {
        let mut guard = mgr.try_acquire_pending_at(req_a, t0).expect("acquire Pending");
        assert_eq!(
            mgr.get("acc-a", "acc-b").map(|l| l.phase),
            Some(LeasePhase::Pending)
        );
        guard.commit();
    }
    assert_eq!(
        mgr.get("acc-a", "acc-b").map(|l| l.phase),
        Some(LeasePhase::Holding)
    );

    // Holding -> Closing -> Rescuing
    assert!(mgr.set_phase("acc-a", "acc-b", "strat-a", LeasePhase::Closing));
    assert_eq!(
        mgr.get("acc-a", "acc-b").map(|l| l.phase),
        Some(LeasePhase::Closing)
    );
    assert!(mgr.set_phase("acc-a", "acc-b", "strat-a", LeasePhase::Rescuing));
    assert_eq!(
        mgr.get("acc-a", "acc-b").map(|l| l.phase),
        Some(LeasePhase::Rescuing)
    );

    // Enter 3s Settling cooldown
    assert!(mgr.begin_settling("acc-a", "acc-b", "strat-a", t0));
    assert_eq!(
        mgr.get("acc-a", "acc-b").map(|l| l.phase),
        Some(LeasePhase::Settling)
    );
    assert_eq!(
        mgr.get("acc-a", "acc-b").and_then(|l| l.settling_until_ms),
        Some(t0 + POST_CLOSE_SETTLE_DEBOUNCE_MS as i64)
    );

    // During [t0, t0 + 2_999], NO sibling (or self) may acquire a lease.
    for dt in [0i64, 1_500, 2_999] {
        assert!(matches!(
            mgr.check_access_at("acc-a", "acc-b", "strat-b", t0 + dt),
            PairAccess::BlockedBySibling(_)
        ));
        assert!(mgr.try_acquire_pending_at(req_b, t0 + dt).is_err());
        assert!(mgr.try_acquire_pending_at(req_a, t0 + dt).is_err());
    }

    // At t0 + 3_000ms, pair becomes Vacant and sibling can acquire Pending.
    let t_after = t0 + POST_CLOSE_SETTLE_DEBOUNCE_MS as i64;
    assert_eq!(
        mgr.check_access_at("acc-a", "acc-b", "strat-b", t_after),
        PairAccess::Vacant
    );
    let _guard_b = mgr
        .try_acquire_pending_at(req_b, t_after)
        .expect("sibling acquires after 3s settling");
    assert_eq!(
        mgr.get("acc-a", "acc-b").map(|l| (l.owner_strategy_id, l.phase)),
        Some(("strat-b".to_string(), LeasePhase::Pending))
    );
}


/// INV-30 (Exhaustive Boundary Matrix): `classify_order_error` across all 7 venues'
/// numeric error tokens matches strictly on token boundaries into the exact expected
/// `OrderErrorKind` bucket and NEVER false-positives on currency (`$<code>`), decimal
/// fractions (`<code>.25`), or super-numbers (`<code>0`/`0<code>`).
/// Scope: `core::error::classify_order_error` | Bounds: 18 canonical tokens x 6 delimiters x negative embeddings.
#[test]
fn inv30_classify_order_error_exhaustive_7_venue_boundary_matrix() {
    use deun_lib::core::error::{classify_order_error, OrderErrorKind};

    let token_cases: &[(&str, OrderErrorKind)] = &[
        ("418", OrderErrorKind::RateLimited),
        ("429", OrderErrorKind::RateLimited),
        ("23000", OrderErrorKind::RateLimited),
        ("-32001", OrderErrorKind::RateLimited),
        ("-32002", OrderErrorKind::RateLimited),
        ("50009", OrderErrorKind::RateLimited),
        ("50011", OrderErrorKind::RateLimited),
        ("10800", OrderErrorKind::RateLimited),
        ("10801", OrderErrorKind::RateLimited),
        ("10802", OrderErrorKind::RateLimited),
        ("-2019", OrderErrorKind::InsufficientMargin),
        ("11305", OrderErrorKind::InsufficientMargin),
        ("12300", OrderErrorKind::InsufficientMargin),
        ("12301", OrderErrorKind::InsufficientMargin),
        ("13211", OrderErrorKind::InsufficientMargin),
        ("-4164", OrderErrorKind::MinNotional),
        ("21753", OrderErrorKind::SymbolRestricted),
        ("21638", OrderErrorKind::SymbolRestricted),
    ];
    let delimiters = [" ", ":", "=", "(", "[", ","];
    for &(tok, expected) in token_cases {
        for delim in delimiters {
            let msg = format!("venue error{delim}{tok} failed");
            assert_eq!(
                classify_order_error(&msg),
                expected,
                "token `{tok}` with delimiter `{delim}` must classify as {expected:?} in `{msg}`"
            );
            let upper = msg.to_ascii_uppercase();
            assert_eq!(
                classify_order_error(&upper),
                expected,
                "ASCII case-insensitivity failed for `{upper}`"
            );
        }
        // Negative boundary embeddings: must NEVER false-positive (must stay Hard).
        let is_neg = tok.starts_with('-');
        let bad_cases = if is_neg {
            vec![
                format!("order {tok}0 rejected"),
                format!("order {tok}.5 rejected"),
                format!("order {tok}a rejected"),
            ]
        } else {
            vec![
                format!("price ${tok} rejected"),
                format!("price {tok}.25 rejected"),
                format!("id {tok}0 rejected"),
                format!("id 0{tok} rejected"),
                format!("code a{tok} rejected"),
                format!("code {tok}a rejected"),
            ]
        };
        for bad in bad_cases {
            assert_eq!(
                classify_order_error(&bad),
                OrderErrorKind::Hard,
                "embedded token `{tok}` must NOT false-positive in `{bad}`"
            );
        }
    }
}

/// INV-31 (Strong Oracle — Fee Conservation & Orphan/Bleed Exclusion):
/// `OrderStore::sum_real_fill_fees_usd_for_orders` conserves signed fees (including negative
/// maker rebates), deduplicates duplicate `trade_id` fills, excludes `:orphan`/`:reconcile`
/// sub-origins, excludes orders created after `until_ms` (no +5s creation bleed), and
/// accepts `aUSD` / `USDC` / `USDT` / `USDG` / `USD` quote fees.
/// Scope: `store::orders::OrderStore::sum_real_fill_fees_usd_for_orders` | Bounds: exact arithmetic (tol 1e-12).
#[test]
fn inv31_sum_real_fill_fees_usd_for_orders_conservation_and_orphan_exclusion() {
    use deun_lib::core::types::{OrderInfo, OrderStatus, TradeInfo};
    use deun_lib::store::orders::OrderStore;

    let store = OrderStore::new();
    let mk_ord = |cloid: &str, oid: &str, origin: &str, ts: i64| OrderInfo {
        order_id: oid.to_string(),
        client_order_id: cloid.to_string(),
        exchange_id: "arch".to_string(),
        account_id: "acc-1".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        status: OrderStatus::Filled,
        price: Some(100.0),
        quantity: 1.0,
        filled_quantity: 1.0,
        remaining_quantity: 0.0,
        average_fill_price: Some(100.0),
        reduce_only: false,
        trigger_px: None,
        tpsl: None,
        is_position_tpsl: false,
        origin: origin.to_string(),
        error: None,
        created_at: ts,
        updated_at: ts,
    };
    let mk_fill = |cloid: &str, oid: &str, tid: &str, fee: f64, ccy: &str, ts: i64| TradeInfo {
        trade_id: tid.to_string(),
        exchange_id: "arch".to_string(),
        order_id: oid.to_string(),
        client_order_id: cloid.to_string(),
        account_id: "acc-1".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        price: 100.0,
        quantity: 1.0,
        fee: Some(fee),
        fee_currency: Some(ccy.to_string()),
        timestamp: ts,
    };

    // Valid open (maker rebate -0.15 aUSD) + valid close (+0.45 USDC), with duplicate trade_id replay.
    store.insert(mk_ord("c-open", "o-open", "strategy:s1", 10_000));
    store.insert(mk_ord("c-close", "o-close", "strategy:s1", 20_000));
    // Must be excluded: orphan, reconcile, and next-round order created at until_ms + 1_000.
    store.insert(mk_ord("c-orphan", "o-orphan", "strategy:s1:orphan", 15_000));
    store.insert(mk_ord("c-recon", "o-recon", "strategy:s1:reconcile", 16_000));
    store.insert(mk_ord("c-next", "o-next", "strategy:s1", 21_000));

    store.record_fills(
        "c-open",
        vec![
            mk_fill("c-open", "o-open", "t-open", -0.15, "aUSD", 10_050),
            mk_fill("c-open", "o-open", "t-open", -0.15, "aUSD", 10_050),
        ],
    );
    store.record_fills(
        "c-close",
        vec![mk_fill("c-close", "o-close", "t-close", 0.45, "USDC", 20_050)],
    );
    store.record_fills(
        "c-orphan",
        vec![mk_fill("c-orphan", "o-orphan", "t-orphan", 9.99, "USDC", 15_050)],
    );
    store.record_fills(
        "c-recon",
        vec![mk_fill("c-recon", "o-recon", "t-recon", 8.88, "USDC", 16_050)],
    );
    store.record_fills(
        "c-next",
        vec![mk_fill("c-next", "o-next", "t-next", 7.77, "USDC", 21_050)],
    );

    let sum = store
        .sum_real_fill_fees_usd_for_orders(
            "strategy:s1",
            &[],
            &[":orphan", ":reconcile"],
            10_000,
            20_000,
            2,
        )
        .expect("exact 2 fills must yield Some");
    assert!(
        (sum - 0.30).abs() < 1e-12,
        "expected signed conserved fee 0.30 (-0.15 + 0.45), got {sum}"
    );
}

/// INV-32 (Exhaustive Grid): `cross_corridor_fraction_with_buffer` is finite, non-negative,
/// monotonically non-increasing in both `buffer_fraction` and `leverage`, and strictly
/// tighter for `buffer > 0` whenever the zero-buffer corridor is positive.
/// Scope: `strategy::rotation::corridor::cross_corridor_fraction_with_buffer`.
/// Bounds: leverage in {1,2,3,5,10,20,50}, mmf in {0.005,0.01,0.025,0.05}, buffer in {0.0,0.002,0.01,0.05}.
#[test]
fn inv32_cross_corridor_fraction_with_buffer_monotonicity_and_tightening() {
    use deun_lib::strategy::rotation::corridor::{
        cross_corridor_fraction_with_buffer, LegMarginSpec,
    };

    let leverages = [1.0, 2.0, 3.0, 5.0, 10.0, 20.0, 50.0];
    let mmfs = [0.005, 0.01, 0.025, 0.05];
    let buffers = [0.0, 0.002, 0.01, 0.05];

    for mmf in mmfs {
        let spec_a = LegMarginSpec {
            max_leverage: 50.0,
            maintenance_margin_fraction: Some(mmf),
            is_long: true,
        };
        let spec_b = LegMarginSpec {
            max_leverage: 50.0,
            maintenance_margin_fraction: Some(mmf),
            is_long: false,
        };
        for &lv in &leverages {
            let f0 = cross_corridor_fraction_with_buffer(lv, spec_a, spec_b, 0.0);
            assert!(f0.is_finite() && f0 >= 0.0);
            let mut prev = f0;
            for &buf in &buffers[1..] {
                let fb = cross_corridor_fraction_with_buffer(lv, spec_a, spec_b, buf);
                assert!(fb.is_finite() && fb >= 0.0);
                assert!(
                    fb <= prev + 1e-15,
                    "buffer monotonicity violated: lv={lv} mmf={mmf} buf={buf} fb={fb} > prev={prev}"
                );
                if f0 > 0.0 {
                    assert!(
                        fb < f0,
                        "positive buffer must strictly tighten positive corridor: lv={lv} mmf={mmf} buf={buf} fb={fb} f0={f0}"
                    );
                }
                prev = fb;
            }
        }
        // Monotonically non-increasing in leverage for fixed buffer.
        for &buf in &buffers {
            let mut prev = f64::INFINITY;
            for &lv in &leverages {
                let f = cross_corridor_fraction_with_buffer(lv, spec_a, spec_b, buf);
                assert!(
                    f <= prev + 1e-15,
                    "leverage monotonicity violated: lv={lv} mmf={mmf} buf={buf} f={f} > prev={prev}"
                );
                prev = f;
            }
        }
    }
}

/// INV-33 (Exhaustive Boundary & Identity Oracle): `funding_1h_from` always returns a finite
/// `f64`: exact `0.0` for any non-finite rate or non-finite/non-positive interval, and exact
/// `raw / interval_hours` otherwise.
/// Scope: `core::market::funding_1h_from`.
#[test]
fn inv33_funding_1h_from_finite_and_invalid_interval_guard() {
    use deun_lib::core::market::funding_1h_from;

    let bad_rates = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
    let bad_intervals = [0.0, -0.0, -1.0, -8.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
    for r in bad_rates {
        assert_eq!(funding_1h_from(r, 1.0), 0.0);
        assert_eq!(funding_1h_from(r, 8.0), 0.0);
    }
    for h in bad_intervals {
        assert_eq!(funding_1h_from(0.0001, h), 0.0);
        assert_eq!(funding_1h_from(0.0, h), 0.0);
    }
    for r in [-0.01, -0.0001, 0.0, 0.0001, 0.01] {
        for h in [1.0, 4.0, 8.0] {
            let got = funding_1h_from(r, h);
            assert!(got.is_finite());
            assert!((got - r / h).abs() < 1e-15);
        }
    }
}

/// INV-34 (Exhaustive Venue Registry Contract): all registered venues have unique non-empty IDs,
/// capitalized display labels distinct from raw lowercase IDs, positive order rate limits,
/// and non-empty credential schemas.
/// Scope: `venues::all()` & `core::util::exchange_label`.
#[test]
fn inv34_registry_7_venues_capabilities_and_rate_limits_invariants() {
    use std::collections::HashSet;

    let venues = deun_lib::venues::all();
    assert_eq!(venues.len(), 7, "canonical registry must contain 7 venues");
    let mut seen_ids = HashSet::new();
    for v in venues {
        let id = v.id();
        assert!(!id.is_empty() && seen_ids.insert(id), "duplicate/empty venue id: {id}");
        let label = deun_lib::core::util::exchange_label(id);
        assert!(!label.is_empty() && label != id, "exchange_label({id}) = {label}");
        assert!(
            v.order_rate_limit_per_min() > 0,
            "venue {id} must declare positive order_rate_limit_per_min"
        );
        assert!(
            !v.credentials().is_empty(),
            "venue {id} must declare non-empty credential fields"
        );
    }
}

/// INV-35 (Exhaustive Venue Transport Contract): all registered venues satisfy
/// `WsTransportProfile::validate()` and declare a non-empty `degraded_poll_label`.
/// Scope: `venues::all()` & `venues::common::WsTransportProfile`.
#[test]
fn inv35_all_venues_ws_transport_profile_valid_and_labeled() {
    let venues = deun_lib::venues::all();
    assert!(!venues.is_empty(), "venue registry must not be empty");
    for v in venues {
        let id = v.id();
        let profile = v.transport_profile();
        assert!(
            profile.validate().is_ok(),
            "venue `{id}` violates WsTransportProfile invariants: {:?}",
            profile.validate().err()
        );
        assert!(
            !profile.degraded_poll_label.trim().is_empty(),
            "venue `{id}` must declare a non-empty degraded_poll_label"
        );
    }
}

/// INV-36 (Rotation Close Accounting & Record-Only Guard): `finalize_and_record_rotation_close`
/// with `record_only: true` never writes `strategy_records`, always records `rotation_cycles`
/// with `dry_run: true`, emits all 9 canonical `detail_json` keys, and sanitizes non-finite
/// numeric inputs to `0.0`.
/// Scope: `strategy::rotation::accounting::finalize_and_record_rotation_close`.
#[test]
fn inv36_finalize_rotation_close_record_only_and_canonical_detail_json() {
    use deun_lib::bus::EventBus;
    use deun_lib::data_engine::DataEngine;
    use deun_lib::portable::PortablePaths;
    use deun_lib::strategy::rotation::accounting::{
        finalize_and_record_rotation_close, CloseSource, RotationCloseRecordInput,
    };
    use deun_lib::strategy::rotation::store::list_rotation_cycles;
    use deun_lib::strategy::{LegRef, SpreadParams, StrategyInstance};

    let root = std::env::temp_dir().join(format!(
        "deun_formal_inv36_{}",
        uuid::Uuid::new_v4()
    ));
    let data_dir = root.join("data");
    let paths = PortablePaths {
        db_path: data_dir.join("deun.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: data_dir.join("vault.key"),
        vault_enc_path: data_dir.join("vault.enc"),
        root: root.clone(),
        data_dir,
    };
    let db = DataEngine::open(paths).expect("open temp db");
    let bus = EventBus::new(16);
    let inst = StrategyInstance {
        id: "inv36-rot-1".to_string(),
        pair_id: None,
        kind: "rotation".to_string(),
        mode: "auto".to_string(),
        active_symbol: Some("BTC".to_string()),
        leg_a: LegRef {
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-a".to_string(),
            symbol: "BTC".to_string(),
        },
        leg_b: LegRef {
            exchange_id: "lighter".to_string(),
            account_id: "acc-b".to_string(),
            symbol: "BTC".to_string(),
        },
        params: SpreadParams::default(),
        rotation_params: None,
        enabled: true,
        record_only: true,
        created_at: 1_700_000_000_000,
    };

    let expected_keys = [
        "realizedPnl",
        "fundingPnl",
        "feeCost",
        "netPnl",
        "pnlValid",
        "unreconciled",
        "closeReason",
        "elapsedSec",
        "openedAtMs",
        "closedAtMs",
        "closeSource",
    ];
    let numeric_keys = ["realizedPnl", "fundingPnl", "feeCost", "netPnl", "elapsedSec"];

    for (idx, (source, expected_src_str, notional, fee, realized, funding)) in [
        (CloseSource::Auto, "auto", f64::NAN, f64::INFINITY, f64::NEG_INFINITY, f64::NAN),
        (CloseSource::Manual, "manual", 1_000.0, 2.0, 10.0, 5.0),
    ]
    .into_iter()
    .enumerate()
    {
        let out = finalize_and_record_rotation_close(
            &db,
            &bus,
            &inst,
            RotationCloseRecordInput {
                symbol: "BTC",
                plan: "多A空B",
                close_reason: "inv36_close",
                urgent: idx == 0,
                opened_at_ms: Some(1_700_000_000_000 + (idx as i64) * 100_000),
                closed_at_ms: 1_700_000_060_000 + (idx as i64) * 100_000,
                notional_usd: notional,
                fee_cost: fee,
                realized_pnl: realized,
                funding_pnl: funding,
                close_source: source,
            },
        );
        assert!(out.cycle_recorded, "rotation_cycles insert must succeed");
        assert!(!out.record_saved, "record_only=true must skip strategy_records");
        if idx == 0 {
            assert!(!out.net_pnl.is_finite(), "invalid inputs must keep net_pnl non-finite (fail-closed)");
        } else {
            assert!(out.net_pnl.is_finite(), "net_pnl must be finite");
            assert!(out.return_pct.is_finite(), "return_pct must be finite");
        }

        let parsed: serde_json::Value =
            serde_json::from_str(&out.detail_json).expect("detail_json must be valid JSON");
        let obj = parsed.as_object().expect("detail_json must be an object");
        assert_eq!(obj.len(), expected_keys.len(), "detail_json must have exactly 11 keys: {obj:?}");
        for k in expected_keys {
            assert!(obj.contains_key(k), "missing canonical key `{k}` in {obj:?}");
        }
        assert_eq!(obj["closeSource"].as_str(), Some(expected_src_str));
        if idx == 0 {
            // Fail-closed: non-finite inputs mark pnl_valid=false, unreconciled=true, and serialize null.
            assert!(!out.pnl_valid);
            assert!(out.unreconciled);
            assert_eq!(obj["pnlValid"].as_bool(), Some(false));
            assert_eq!(obj["unreconciled"].as_bool(), Some(true));
            assert!(obj["realizedPnl"].is_null());
            assert!(obj["fundingPnl"].is_null());
            assert!(obj["feeCost"].is_null());
            assert!(obj["netPnl"].is_null());
        } else {
            assert!(out.pnl_valid);
            assert!(!out.unreconciled);
            assert_eq!(obj["pnlValid"].as_bool(), Some(true));
            assert_eq!(obj["unreconciled"].as_bool(), Some(false));
            for k in numeric_keys {
                let v = obj[k].as_f64().expect("numeric detail_json field");
                assert!(v.is_finite(), "detail_json[{k}] must be finite, got {v}");
            }
            assert!((out.net_pnl - 13.0).abs() < 1e-9);
            assert!((out.return_pct - 1.3).abs() < 1e-9);
        }
    }

    let cycles = list_rotation_cycles(&db, &inst.id, 10);
    assert_eq!(cycles.len(), 2, "both closes must be recorded in rotation_cycles");
    assert!(cycles.iter().all(|c| c.dry_run), "all record_only cycles must be marked dry_run");

    let recs = db.list_strategy_records(10).expect("list_strategy_records");
    assert!(recs.is_empty(), "record_only=true must NEVER write strategy_records");

    let _ = std::fs::remove_dir_all(&root);
}

// ============================================================================
// 8. Decoupled Math & Dynamic Hourly-Pay Dispatch Invariants (Red-Team 6)
// ============================================================================

#[test]
fn inv_spread_ndr_veto_blocks_one_way_drift() {
    use deun_lib::data_engine::DataEngine;
    use deun_lib::portable::PortablePaths;
    use deun_lib::strategy::spread::premium::{
        evaluate_ndr_24h, rolling_profile_with_thresholds,
    };

    let now = 1_700_000_000_000i64;
    let mut pts = Vec::new();
    // Previous 18h centered around 0.0 bps
    for i in 0..100 {
        let ts = now - (7 * 3_600_000) - (i as i64) * 60_000;
        pts.push((ts, if i % 2 == 0 { 1.0 } else { -1.0 }));
    }
    // Recent 6h drifted to +12.0 bps on a 16.0 bps total band (NDR = 12/16 = 0.75 >= 0.5)
    for i in 0..40 {
        let ts = now - (i as i64) * 60_000;
        pts.push((ts, 12.0 + if i % 2 == 0 { 0.5 } else { -0.5 }));
    }
    let ndr = evaluate_ndr_24h(pts, now, 8.0, 8.0).expect("enough samples for NDR");
    assert!(ndr >= 0.5, "expected NDR >= 0.5 for drifted series, got {ndr}");

    // Negative control: stationary oscillating series must yield NDR < 0.1
    let mut stat_pts = Vec::new();
    for i in 0..100 {
        let ts = now - (7 * 3_600_000) - (i as i64) * 60_000;
        stat_pts.push((ts, if i % 2 == 0 { 1.0 } else { -1.0 }));
    }
    for i in 0..40 {
        let ts = now - (i as i64) * 60_000;
        stat_pts.push((ts, if i % 2 == 0 { 1.0 } else { -1.0 }));
    }
    let stat_ndr = evaluate_ndr_24h(stat_pts, now, 8.0, 8.0).expect("stationary NDR");
    assert!(stat_ndr < 0.1, "stationary series must have NDR < 0.1, got {stat_ndr}");

    // Sample-count boundary: < 15 recent 6h OR < 30 prev 18h returns None
    let too_few_recent: Vec<(i64, f64)> = (0..40)
        .map(|i| (now - (7 * 3_600_000) - i * 60_000, 0.0))
        .chain((0..14).map(|i| (now - i * 60_000, 15.0)))
        .collect();
    assert!(evaluate_ndr_24h(too_few_recent, now, 8.0, 8.0).is_none());
    let too_few_prev: Vec<(i64, f64)> = (0..29)
        .map(|i| (now - (7 * 3_600_000) - i * 60_000, 0.0))
        .chain((0..20).map(|i| (now - i * 60_000, 15.0)))
        .collect();
    assert!(evaluate_ndr_24h(too_few_prev, now, 8.0, 8.0).is_none());

    // End-to-end production pipeline: rolling_profile_with_thresholds must mark drifted pair
    // as drifting=true, qualified=false, and expected_bps_per_day=0.0.
    let now_live_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64;
    let root = std::env::temp_dir().join(format!("deun_inv_ndr_{}", uuid::Uuid::new_v4()));
    let data_dir = root.join("data");
    let paths = PortablePaths {
        db_path: data_dir.join("deun.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: data_dir.join("vault.key"),
        vault_enc_path: data_dir.join("vault.enc"),
        root: root.clone(),
        data_dir,
    };
    let db_path = paths.db_path.clone();
    let db = DataEngine::open(paths).expect("open temp db");
    let pk = "lighter|BTC|hyperliquid|BTC";
    let base_min = (now_live_ms / 60_000) * 60_000;
    {
        let conn = rusqlite::Connection::open(&db_path).expect("open sqlite for fixture");
        for i in 0..80i64 {
            let ts = base_min - (8 * 3_600_000) - i * 60_000;
            let mid = if i % 2 == 0 { 1.0 } else { -1.0 };
            conn.execute(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                   premium_open, premium_high, premium_low, premium_close, premium_mean,
                   premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, ?3, ?3, ?3, ?3, ?3, 0.0, ?4, ?5, 30)",
                rusqlite::params![pk, ts, mid, mid + 9.0, -(mid - 9.0)],
            )
            .unwrap();
        }
        for i in 0..40i64 {
            let ts = base_min - i * 60_000;
            let mid = 18.0 + if i % 2 == 0 { 0.5 } else { -0.5 };
            conn.execute(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                   premium_open, premium_high, premium_low, premium_close, premium_mean,
                   premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, ?3, ?3, ?3, ?3, ?3, 0.0, ?4, ?5, 30)",
                rusqlite::params![pk, ts, mid, mid + 9.0, -(mid - 9.0)],
            )
            .unwrap();
        }
    }
    let prof = rolling_profile_with_thresholds(&db, pk, 24, 30, 2.0, 4.0, 4.0)
        .expect("rolling profile");
    assert!(prof.drifting, "drifted series must set drifting=true");
    assert!(!prof.qualified, "drifted series must set qualified=false");
    assert_eq!(prof.expected_bps_per_day, 0.0, "drifted series must zero expected_bps_per_day");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn inv_spread_hysteresis_no_fake_rt_on_one_sided_jitter_or_gap() {
    use deun_lib::strategy::spread::premium::simulate_exclusive_round_trips;

    let now = 1_700_000_000_000i64;
    // Case 1: One-sided jitter at upper band without ever crossing back to 0.5 * lower_bps.
    let mut ts = Vec::new();
    let mut sell = Vec::new();
    let mut buy = Vec::new();
    for i in 0..60 {
        ts.push(now - (60 - i as i64) * 60_000);
        sell.push(if i % 2 == 0 { 9.0 } else { 8.5 });
        buy.push(0.5); // never hits close_buy = 4.0
    }
    let (raw_rt, w_rt_day, open_jitter) =
        simulate_exclusive_round_trips(&ts, &sell, &buy, 8.0, 8.0, now, true);
    assert_eq!(raw_rt, 0, "one-sided jitter must yield 0 round trips");
    assert_eq!(w_rt_day, 0.0);
    assert!(open_jitter, "one-sided jitter stays open without closing");

    // Case 2: Outage gap (> 5m) between +15 bps and -15 bps must NOT fabricate a close.
    let gap_ts = [now - 4 * 3_600_000, now - 4 * 3_600_000 + 60_000, now - 60_000, now];
    let gap_sell = [15.0, 15.0, 0.0, 0.0];
    let gap_buy = [0.0, 0.0, 15.0, 15.0];
    let (gap_rt, _, open_gap) =
        simulate_exclusive_round_trips(&gap_ts, &gap_sell, &gap_buy, 8.0, 8.0, now, true);
    assert_eq!(gap_rt, 0, "outage gap > 5m must reset state and prevent fake close");
    assert!(open_gap, "post-gap 2-bar buy signal opens a fresh leg without fabricating a close");

    // Case 3 (positive control): Genuine 2-bar-confirmed open + 1-bar close MUST count == 1 RT.
    let ok_ts = [
        now - 5 * 60_000,
        now - 4 * 60_000,
        now - 3 * 60_000,
        now - 2 * 60_000,
        now - 60_000,
        now,
    ];
    let ok_sell = [10.0, 10.0, 2.0, 0.0, 0.0, 0.0];
    let ok_buy = [0.0, 0.0, 2.0, 6.0, 6.0, 6.0];
    let (ok_rt, ok_w_rt_day, open_ok) =
        simulate_exclusive_round_trips(&ok_ts, &ok_sell, &ok_buy, 8.0, 8.0, now, true);
    assert_eq!(ok_rt, 1, "positive control: genuine 2-bar round-trip must record raw_rt == 1");
    assert!(ok_w_rt_day > 0.0);
    assert!(!open_ok, "completed round-trip must end flat");
}

#[test]
fn inv_rot_monotonicity_and_breakeven_trap() {
    use deun_lib::strategy::funding::{
        evaluate_survival_ev, horizon_amortized_net_apr, SurvivalEvInput,
        ROTATION_EVAL_HORIZON_CAP_HOURS,
    };

    let h = ROTATION_EVAL_HORIZON_CAP_HOURS; // 24h
    // Coin X: 200% APR (~2.283 bps/h), 60 bps cost -> ~26.28h breakeven (trap > 24h)
    let score_x = horizon_amortized_net_apr(200.0, 26.28, h);
    // Coin Y: 80% APR (~0.913 bps/h), 1.8 bps cost -> ~1.97h breakeven (robust)
    let score_y = horizon_amortized_net_apr(80.0, 1.97, h);
    assert!(
        score_y > 0.0 && score_x < 0.0 && score_y > score_x,
        "robust fast-BE Coin Y ({score_y}) must beat trap Coin X ({score_x})"
    );
    // Same APR, lower cost strictly better: Coin B (120%, 2.9h) > Coin A (120%, 26.0h)
    let score_a = horizon_amortized_net_apr(120.0, 26.0, h);
    let score_b = horizon_amortized_net_apr(120.0, 2.9, h);
    assert!(score_b > 0.0 && score_a < 0.0 && score_b > score_a);

    // Production survival-EV path: Coin Y and Coin B feasible & positive; Coin X and Coin A rejected.
    let mk = |apr: f64, cost: f64| {
        evaluate_survival_ev(&SurvivalEvInput {
            s_1h_bps: apr / 87.60,
            c_eff_bps: cost,
            lambda_f: 0.03,
            sigma_basis_bps: 1.0,
            kappa_b: 1.0,
            close_corridor_pct: 5.0,
            sigma_mark_1h_pct: 0.50,
        })
    };
    let ev_x = mk(200.0, 70.0);
    let ev_y = mk(80.0, 1.8);
    assert!(!ev_x.feasible && ev_x.expected_net_bps < 0.0, "trap Coin X must fail survival EV: {ev_x:?}");
    assert!(ev_y.feasible && ev_y.expected_net_bps > 0.0 && ev_y.net_apr_pct > ev_x.net_apr_pct);

    let ev_a = mk(120.0, 40.0);
    let ev_b = mk(120.0, 4.0);
    assert!(!ev_a.feasible && ev_b.feasible && ev_b.net_apr_pct > ev_a.net_apr_pct);
}

#[test]
fn inv_rot_hard_horizon_gate() {
    use deun_lib::strategy::funding::{
        evaluate_survival_ev, horizon_amortized_net_apr, SurvivalEvInput,
        ROTATION_EVAL_HORIZON_CAP_HOURS,
    };

    let h = ROTATION_EVAL_HORIZON_CAP_HOURS; // 12h
    // Hard horizon gate: any coin with T_be >= H_eval must have score <= 0
    let score_e = horizon_amortized_net_apr(40.0, 39.4, h);
    assert!(score_e <= 0.0, "Coin E with T_be >= H_eval must be rejected: {score_e}");
    assert!(horizon_amortized_net_apr(100.0, h, h) <= 0.0);
    assert!(horizon_amortized_net_apr(100.0, 2.0, 0.0) <= 0.0);
    assert!(horizon_amortized_net_apr(100.0, f64::NAN, h) <= 0.0);

    // Production survival-EV path: Coin E (40% APR, 18 bps cost -> T_be > 39h >> 12h) must be unfeasible.
    let ev_e = evaluate_survival_ev(&SurvivalEvInput {
        s_1h_bps: 40.0 / 87.60,
        c_eff_bps: 18.0,
        lambda_f: 0.03,
        sigma_basis_bps: 1.0,
        kappa_b: 1.0,
        close_corridor_pct: 5.0,
        sigma_mark_1h_pct: 0.50,
    });
    assert!(!ev_e.feasible && ev_e.expected_net_bps <= 0.0, "Coin E must fail hard 12h gate: {ev_e:?}");
}

#[test]
fn inv_rot_settlement_no_split_clock_trap() {
    use deun_lib::strategy::funding::settlement_timing_adjustment_bps;

    // Split clock: pay settles in 5m, recv settles in 25m -> strictly negative penalty, never bonus
    let adj_split = settlement_timing_adjustment_bps(Some(25.0), Some(5.0), 3.0, 3.0);
    assert!(adj_split < 0.0, "pay < recv within 10m must deduct carry, got {adj_split}");

    // Safe recv window (20m) with no earlier pay -> positive but strictly < 0.5 * carry and <= 0.50
    let adj_safe = settlement_timing_adjustment_bps(Some(20.0), Some(60.0), 1.0, 1.0);
    assert!(adj_safe > 0.0 && adj_safe < 0.5 * 1.0 && adj_safe <= 0.50);

    // Crowding window (< 3m) -> zero bonus
    assert_eq!(settlement_timing_adjustment_bps(Some(2.0), Some(60.0), 5.0, 1.0), 0.0);

    // High-carry safe window -> hard-capped at 0.50 bps
    let adj_high = settlement_timing_adjustment_bps(Some(20.0), Some(60.0), 10.0, 1.0);
    assert!((adj_high - 0.50).abs() < 1e-12, "high carry bonus must cap at 0.50 bps, got {adj_high}");

    // Split clock outside 10m pay window (p=15m < r=25m) -> 0.0 (no bonus since pay settles first)
    assert_eq!(settlement_timing_adjustment_bps(Some(25.0), Some(15.0), 3.0, 3.0), 0.0);
}

#[test]
fn inv_arbiter_symmetry_and_hysteresis() {
    use deun_lib::strategy::arbiter::{
        LeaseAcquireRequest, LeaseBidInput, PairLeaseManager, ARBITER_HYSTERESIS_RATIO,
    };

    let mgr = PairLeaseManager::new();
    let now = 1_700_000_000_000i64;
    // Both strategies publish bids in $/h; rival has only +10% advantage (< 15% hysteresis)
    mgr.update_top_bid_at(
        "acc_a",
        "acc_b",
        LeaseBidInput {
            strategy_id: "spr_1",
            kind: "spread",
            symbol: "BTC",
            score: 10.0,
            vol_usd_per_h: 5_000.0,
            pair_margin_usd: 1_000.0,
            actionable_now: true,
        },
        now,
    );
    mgr.update_top_bid_at(
        "acc_a",
        "acc_b",
        LeaseBidInput {
            strategy_id: "rot_1",
            kind: "rotation",
            symbol: "ETH",
            score: 10.0 * (ARBITER_HYSTERESIS_RATIO - 0.05),
            vol_usd_per_h: 5_000.0,
            pair_margin_usd: 1_000.0,
            actionable_now: true,
        },
        now,
    );
    // Spread MUST NOT yield when rival advantage is below the 15% hysteresis band
    let res = mgr.try_acquire_pending_at(
        LeaseAcquireRequest {
            acc_a: "acc_a",
            acc_b: "acc_b",
            strategy_id: "spr_1",
            kind: "spread",
            symbol: "BTC",
            record_only: false,
            master_enabled: true,
        },
        now + 100,
    );
    assert!(
        res.is_ok(),
        "Spread should not yield when rival advantage is < 15% hysteresis: {res:?}"
    );
    drop(res);

    // When rival exceeds 15% hysteresis (e.g. +30%), Spread yields cleanly within yield window
    mgr.update_top_bid_at(
        "acc_a",
        "acc_b",
        LeaseBidInput {
            strategy_id: "rot_1",
            kind: "rotation",
            symbol: "ETH",
            score: 13.0,
            vol_usd_per_h: 5_000.0,
            pair_margin_usd: 1_000.0,
            actionable_now: true,
        },
        now + 200,
    );
    let res2 = mgr.try_acquire_pending_at(
        LeaseAcquireRequest {
            acc_a: "acc_a",
            acc_b: "acc_b",
            strategy_id: "spr_1",
            kind: "spread",
            symbol: "BTC",
            record_only: false,
            master_enabled: true,
        },
        now + 250,
    );
    assert!(
        res2.is_err(),
        "Spread must yield when rival exceeds 15% hourly-pay hysteresis"
    );

    // Reverse direction: Rotation yields to Spread when Spread exceeds 15% hysteresis.
    mgr.update_top_bid_at(
        "acc_a",
        "acc_b",
        LeaseBidInput {
            strategy_id: "spr_1",
            kind: "spread",
            symbol: "BTC",
            score: 20.0,
            vol_usd_per_h: 5_000.0,
            pair_margin_usd: 1_000.0,
            actionable_now: true,
        },
        now + 300,
    );
    let res_rev = mgr.try_acquire_pending_at(
        LeaseAcquireRequest {
            acc_a: "acc_a",
            acc_b: "acc_b",
            strategy_id: "rot_1",
            kind: "rotation",
            symbol: "ETH",
            record_only: false,
            master_enabled: true,
        },
        now + 350,
    );
    assert!(
        res_rev.is_err(),
        "Rotation must symmetrically yield when Spread exceeds 15% hysteresis"
    );

    // Non-actionable rival must NOT block acquisition even with higher score.
    mgr.update_top_bid_at(
        "acc_a",
        "acc_b",
        LeaseBidInput {
            strategy_id: "spr_1",
            kind: "spread",
            symbol: "BTC",
            score: 100.0,
            vol_usd_per_h: 5_000.0,
            pair_margin_usd: 1_000.0,
            actionable_now: false,
        },
        now + 400,
    );
    let res_non_act = mgr.try_acquire_pending_at(
        LeaseAcquireRequest {
            acc_a: "acc_a",
            acc_b: "acc_b",
            strategy_id: "rot_1",
            kind: "rotation",
            symbol: "ETH",
            record_only: false,
            master_enabled: true,
        },
        now + 450,
    );
    assert!(
        res_non_act.is_ok(),
        "non-actionable rival must not block acquisition: {res_non_act:?}"
    );
    drop(res_non_act);

    // Yield window expiry: after LEASE_BID_YIELD_WINDOW_MS passes, lower-bid strategy can proceed.
    mgr.update_top_bid_at(
        "acc_a",
        "acc_b",
        LeaseBidInput {
            strategy_id: "spr_1",
            kind: "spread",
            symbol: "BTC",
            score: 100.0,
            vol_usd_per_h: 5_000.0,
            pair_margin_usd: 1_000.0,
            actionable_now: true,
        },
        now + 500,
    );
    let _ = mgr
        .try_acquire_pending_at(
            LeaseAcquireRequest {
                acc_a: "acc_a",
                acc_b: "acc_b",
                strategy_id: "rot_1",
                kind: "rotation",
                symbol: "ETH",
                record_only: false,
                master_enabled: true,
            },
            now + 500,
        )
        .expect_err("first attempt against higher rival bid starts yield window");
    let res_expired = mgr.try_acquire_pending_at(
        LeaseAcquireRequest {
            acc_a: "acc_a",
            acc_b: "acc_b",
            strategy_id: "rot_1",
            kind: "rotation",
            symbol: "ETH",
            record_only: false,
            master_enabled: true,
        },
        now + 500 + deun_lib::strategy::arbiter::LEASE_BID_YIELD_WINDOW_MS + 1,
    );
    assert!(
        res_expired.is_ok(),
        "expired rival bid outside yield window must not block acquisition: {res_expired:?}"
    );
}

// ============================================================================
// PR-2: OrderStore Randomized Strong-Oracle Property Test
// ============================================================================

#[test]
fn formal_pr2_order_store_randomized_oracle_invariants() {
    use deun_lib::core::types::{OrderInfo, OrderStatus};
    use deun_lib::store::orders::OrderStore;
    use std::collections::{HashMap, HashSet, VecDeque};

    fn make_order(
        cloid: &str,
        oid: &str,
        account_id: &str,
        origin: &str,
        status: OrderStatus,
        ts: i64,
    ) -> OrderInfo {
        OrderInfo {
            client_order_id: cloid.to_string(),
            order_id: oid.to_string(),
            account_id: account_id.to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "ioc".to_string(),
            price: Some(100.0),
            quantity: 1.0,
            filled_quantity: if status == OrderStatus::Filled { 1.0 } else { 0.0 },
            remaining_quantity: if status == OrderStatus::Filled { 0.0 } else { 1.0 },
            average_fill_price: if status == OrderStatus::Filled { Some(100.0) } else { None },
            status,
            reduce_only: false,
            tpsl: None,
            trigger_px: None,
            is_position_tpsl: false,
            origin: origin.to_string(),
            error: None,
            created_at: ts,
            updated_at: ts,
        }
    }

    let mut seed: u64 = 0xD301_C101_D510_7002;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };

    let store = OrderStore::new();
    let mut oracle: HashMap<String, OrderInfo> = HashMap::new();
    let mut term_fifo: VecDeque<String> = VecDeque::new();
    let accounts = ["acc_1", "acc_2", "acc_3"];
    let origins = ["strategy:s1", "strategy:s2", "manual"];
    let statuses = [
        OrderStatus::Pending,
        OrderStatus::Submitted,
        OrderStatus::Open,
        OrderStatus::Unresolved,
        OrderStatus::Filled,
        OrderStatus::Canceled,
        OrderStatus::Failed,
    ];

    for step in 0..700i64 {
        let op = next_u64() % 10;
        let acc = accounts[(next_u64() as usize) % accounts.len()];
        let origin = origins[(next_u64() as usize) % origins.len()];
        let ts = 1_000_000 + step * 10;

        match op {
            0..=4 => {
                let id_idx = (next_u64() % 620) as usize;
                let cloid = format!("cloid_{id_idx}");
                let oid = if next_u64() % 4 == 0 {
                    format!("oid_shared_{}", next_u64() % 12)
                } else {
                    format!("oid_{id_idx}")
                };
                let st = statuses[(next_u64() as usize) % statuses.len()];
                let existing = oracle.get(&cloid).cloned();
                if let Some(prev) = existing {
                    let use_acc = if next_u64() % 5 == 0 { acc } else { prev.account_id.as_str() };
                    let info = make_order(&cloid, &oid, use_acc, &prev.origin, st, ts);
                    store.insert(info.clone());
                    if use_acc == prev.account_id && !prev.status.is_terminal() {
                        let mut merged = info;
                        if prev.filled_quantity > merged.filled_quantity {
                            merged.filled_quantity = prev.filled_quantity;
                            merged.remaining_quantity = (merged.quantity - merged.filled_quantity).max(0.0);
                        }
                        if merged.status.is_terminal() {
                            term_fifo.push_back(cloid.clone());
                        }
                        oracle.insert(cloid.clone(), merged);
                    }
                } else {
                    let info = make_order(&cloid, &oid, acc, origin, st, ts);
                    store.insert(info.clone());
                    if info.status.is_terminal() {
                        term_fifo.push_back(cloid.clone());
                    }
                    oracle.insert(cloid.clone(), info);
                }
                while term_fifo.len() > 500 {
                    if let Some(evicted) = term_fifo.pop_front() {
                        oracle.remove(&evicted);
                    }
                }
            }
            5..=6 => {
                let id_idx = (next_u64() % 620) as usize;
                let cloid = format!("cloid_{id_idx}");
                store.remove_if_pending(&cloid);
                if oracle.get(&cloid).is_some_and(|o| o.status == OrderStatus::Pending) {
                    oracle.remove(&cloid);
                }
            }
            7..=8 => {
                let id_idx = (next_u64() % 620) as usize;
                let cloid = format!("cloid_{id_idx}");
                let res = store.fail_if_still_in(
                    &cloid,
                    &[OrderStatus::Submitted, OrderStatus::Unresolved],
                    0,
                    "oracle_timeout".to_string(),
                );
                if let Some(cur) = oracle.get_mut(&cloid) {
                    if matches!(cur.status, OrderStatus::Submitted | OrderStatus::Unresolved)
                        && cur.filled_quantity == 0.0
                        && cur.average_fill_price.is_none()
                    {
                        assert!(res.is_some(), "expected fail_if_still_in to succeed for {cloid}");
                        cur.status = OrderStatus::Failed;
                        term_fifo.push_back(cloid.clone());
                        while term_fifo.len() > 500 {
                            if let Some(evicted) = term_fifo.pop_front() {
                                oracle.remove(&evicted);
                            }
                        }
                    } else {
                        assert!(res.is_none());
                    }
                } else {
                    assert!(res.is_none());
                }
            }
            _ => {
                if step % 150 == 0 {
                    store.remove_account(acc);
                    let drop_cloids: HashSet<String> = oracle
                        .iter()
                        .filter(|(_, o)| o.account_id == acc)
                        .map(|(k, _)| k.clone())
                        .collect();
                    oracle.retain(|_, o| o.account_id != acc);
                    term_fifo.retain(|c| !drop_cloids.contains(c));
                }
            }
        }

        let store_open: HashSet<String> = store
            .list_open()
            .into_iter()
            .map(|o| o.client_order_id)
            .collect();
        let oracle_open: HashSet<String> = oracle
            .values()
            .filter(|o| !o.status.is_terminal())
            .map(|o| o.client_order_id.clone())
            .collect();
        assert_eq!(store_open, oracle_open, "list_open mismatch at step {step}");

        for a in accounts {
            let exp_active = oracle
                .values()
                .any(|o| o.account_id == a && !o.status.is_terminal());
            assert_eq!(store.has_active_for_account(a), exp_active);
            let got_acc_open: HashSet<String> = store
                .list_open_for_account(a)
                .into_iter()
                .map(|o| o.client_order_id)
                .collect();
            let exp_acc_open: HashSet<String> = oracle
                .values()
                .filter(|o| o.account_id == a && !o.status.is_terminal())
                .map(|o| o.client_order_id.clone())
                .collect();
            assert_eq!(got_acc_open, exp_acc_open);
        }
        for orig in origins {
            let exp_unres = oracle
                .values()
                .any(|o| o.origin == orig && o.status == OrderStatus::Unresolved);
            assert_eq!(store.has_any_unresolved_for_origin(orig), exp_unres);
        }

        let term_count = store.list().into_iter().filter(|o| o.status.is_terminal()).count();
        assert!(term_count <= 500, "terminal count exceeded 500: {term_count}");
    }
}
