//! Strategy runtime & actor supervisor (strategy-agnostic platform layer).
//!
//! Owns `RunnerDeps`, per-strategy event-driven Actor scheduling, `run_round`,
//! in-memory Auto symbol leases, consecutive-failure tracking, isolated-margin
//! top-ups, first-order coin verification, and manual strategy flatten.
//!
//! Contains ZERO strategy-specific business rules: dispatches strictly to
//! `super::spread::run_tick`.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;


use crate::core::types::ShutdownBarrier;
use crate::core::util::now_ms;
use crate::data_engine::{DataEngine, StrategyRecord};
use crate::execution::ExecDeps;

pub mod data_plane;

use super::guard::{live_of, spec_for};
use super::rescue;
use super::spread::premium::RecorderState;
use super::spread::SpreadState;
use super::{
    load_strategies, set_strategy_enabled, update_active_symbol, StrategyInstance,
    StrategyStatsMap,
};

/// Warm-up: an exchange with no successful runner request inside
/// this window gets one light read before any order is placed.
const ROUND_MS: u64 = 200;

/// Rotation actor tick interval (1s, woken early on config change / shutdown).
const ROTATION_TICK_MS: u64 = 1000;

type StrategyCacheMap = HashMap<PathBuf, (u64, Option<Vec<StrategyInstance>>)>;

/// Per-DB in-memory strategy list cache (B5) with monotonic generation guard:
/// avoids SQLite reads on the event-driven hot path while preventing stale DB
/// reads from poisoning the cache after a concurrent invalidation.
static STRATEGY_CACHE: OnceLock<RwLock<StrategyCacheMap>> = OnceLock::new();
static STRATEGY_CFG_NOTIFY: OnceLock<Arc<tokio::sync::Notify>> = OnceLock::new();
static STRATEGY_ROUND_LOCKS: OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
    OnceLock::new();
struct StrategyControlEntry {
    cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    epoch: u64,
    cancel_waiters: usize,
    pending_remove: bool,
}

static STRATEGY_CONTROL_STATE: OnceLock<Mutex<HashMap<String, StrategyControlEntry>>> =
    OnceLock::new();
static STRATEGY_CONTROL_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
static GLOBAL_CONTROL_EPOCH: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(1);

fn strategy_control_state() -> &'static Mutex<HashMap<String, StrategyControlEntry>> {
    STRATEGY_CONTROL_STATE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Process-level sync mutex serializing strategy enable/disable/delete/save
/// DB writes together with their atomic `(control_epoch, cancel_flag)` updates.
/// MUST NOT be held across `.await`.
pub fn strategy_control_lock() -> std::sync::MutexGuard<'static, ()> {
    crate::core::util::lock_recover(STRATEGY_CONTROL_LOCK.get_or_init(|| Mutex::new(())))
}

fn with_control_entry<R>(
    strategy_id: &str,
    f: impl FnOnce(&mut StrategyControlEntry) -> R,
) -> R {
    let mut map = crate::core::util::lock_recover(strategy_control_state());
    let entry = map.entry(strategy_id.to_string()).or_insert(StrategyControlEntry {
        cancel: None,
        epoch: 0,
        cancel_waiters: 0,
        pending_remove: false,
    });
    entry.pending_remove = false;
    f(entry)
}

#[inline]
fn next_control_epoch() -> u64 {
    GLOBAL_CONTROL_EPOCH.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1
}

/// Advance the per-strategy control mutation epoch (called on enable/disable/save/fault-stop).
pub fn bump_strategy_control_epoch(strategy_id: &str) -> u64 {
    let next = next_control_epoch();
    with_control_entry(strategy_id, |entry| {
        entry.epoch = next;
        next
    })
}

/// Atomically advance the per-strategy control epoch AND set `cancel_flag = true`.
pub fn bump_epoch_and_signal_cancel(strategy_id: &str) -> u64 {
    let next = next_control_epoch();
    with_control_entry(strategy_id, |entry| {
        entry.epoch = next;
        let flag = entry
            .cancel
            .get_or_insert_with(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));
        flag.store(true, std::sync::atomic::Ordering::Release);
        next
    })
}

/// Atomically advance the per-strategy control epoch AND clear `cancel_flag = false`
/// when no active cancel waiter holds a reference.
pub fn bump_epoch_and_clear_cancel(strategy_id: &str) -> u64 {
    let next = next_control_epoch();
    with_control_entry(strategy_id, |entry| {
        entry.epoch = next;
        if entry.cancel_waiters == 0 {
            if let Some(flag) = &entry.cancel {
                flag.store(false, std::sync::atomic::Ordering::Release);
            }
        }
        next
    })
}

/// Current control mutation epoch for `strategy_id` (0 if never bumped).
pub fn strategy_control_epoch(strategy_id: &str) -> u64 {
    crate::core::util::lock_recover(strategy_control_state())
        .get(strategy_id)
        .map(|e| e.epoch)
        .unwrap_or(0)
}

/// Clean up the control mutation epoch entry after a strategy is deleted.
pub fn clear_strategy_control_epoch(strategy_id: &str) {
    let mut map = crate::core::util::lock_recover(strategy_control_state());
    if let Some(entry) = map.get_mut(strategy_id) {
        entry.epoch = 0;
        if entry.cancel.is_none() && entry.cancel_waiters == 0 {
            map.remove(strategy_id);
        }
    }
}

/// Get or create the cooperative cancellation flag for a strategy instance.
pub fn get_or_create_cancel_flag(strategy_id: &str) -> Arc<std::sync::atomic::AtomicBool> {
    with_control_entry(strategy_id, |entry| {
        entry
            .cancel
            .get_or_insert_with(|| Arc::new(std::sync::atomic::AtomicBool::new(false)))
            .clone()
    })
}

/// Signal a strategy's cooperative cancellation flag so in-flight Maker polls abort promptly.
/// Does NOT increment `cancel_waiters`; callers holding a temporary cancel guard must pair
/// `signal_strategy_cancel_with_epoch` with `release_strategy_cancel_waiter`.
pub fn signal_strategy_cancel(strategy_id: &str) {
    with_control_entry(strategy_id, |entry| {
        let flag = entry
            .cancel
            .get_or_insert_with(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));
        flag.store(true, std::sync::atomic::Ordering::Release);
    });
}

/// W2-4: Signal cooperative cancellation across ALL tracked strategies simultaneously
/// (invoked on application exit so in-flight Maker loops abort and cancel resting orders
/// well within the 7s shutdown drain window).
pub fn signal_all_strategies_cancel() {
    let map = crate::core::util::lock_recover(strategy_control_state());
    for entry in map.values() {
        if let Some(flag) = &entry.cancel {
            flag.store(true, std::sync::atomic::Ordering::Release);
        }
    }
}

/// Atomically increment `cancel_waiters`, signal `cancel_flag = true`, AND return
/// the current control epoch under the same lock. Must be paired with
/// `release_strategy_cancel_waiter`.
pub fn signal_strategy_cancel_with_epoch(strategy_id: &str) -> u64 {
    with_control_entry(strategy_id, |entry| {
        entry.cancel_waiters = entry.cancel_waiters.saturating_add(1);
        let flag = entry
            .cancel
            .get_or_insert_with(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));
        flag.store(true, std::sync::atomic::Ordering::Release);
        entry.epoch
    })
}

/// Release one reference-counted cancel waiter acquired via `signal_strategy_cancel_with_epoch`.
///
/// Always decrements `cancel_waiters` (saturating at 0). Clears `cancel_flag = false`
/// ONLY when `allow_clear` (caller verified DB `enabled == true` under
/// `strategy_control_lock()`) AND `cancel_waiters == 0`. Returns `true` when the
/// cancel flag was cleared.
///
/// Intentionally does not reject when `entry.epoch` advanced concurrently: if a
/// `disable -> enable` occurred while this waiter was active, `enable` deferred
/// clearing `cancel_flag` while `cancel_waiters > 0`, so the last waiter seeing
/// DB `enabled == true` under `strategy_control_lock()` must clear it to avoid
/// leaving the strategy permanently canceled.
pub fn release_strategy_cancel_waiter(strategy_id: &str, allow_clear: bool) -> bool {
    let mut map = crate::core::util::lock_recover(strategy_control_state());
    let Some(entry) = map.get_mut(strategy_id) else {
        return false;
    };
    entry.cancel_waiters = entry.cancel_waiters.saturating_sub(1);
    let mut cleared = false;
    if allow_clear && entry.cancel_waiters == 0 {
        if let Some(flag) = &entry.cancel {
            flag.store(false, std::sync::atomic::Ordering::Release);
        }
        cleared = true;
    }
    if entry.pending_remove && entry.cancel_waiters == 0 {
        entry.cancel = None;
        map.remove(strategy_id);
    }
    cleared
}

/// Clear a strategy's cooperative cancellation flag (called on enable or delete cleanup).
pub fn clear_strategy_cancel(strategy_id: &str) {
    let map = crate::core::util::lock_recover(strategy_control_state());
    if let Some(entry) = map.get(strategy_id) {
        if entry.cancel_waiters == 0 {
            if let Some(flag) = entry.cancel.as_ref() {
                flag.store(false, std::sync::atomic::Ordering::Release);
            }
        }
    }
}

/// Atomically clear `cancel_flag = false` ONLY if the current control epoch matches
/// `expected_epoch`. Returns `true` when the epoch matched (whether or not a flag existed).
pub fn clear_strategy_cancel_if_epoch(strategy_id: &str, expected_epoch: u64) -> bool {
    let map = crate::core::util::lock_recover(strategy_control_state());
    let cur_epoch = map.get(strategy_id).map(|e| e.epoch).unwrap_or(0);
    if cur_epoch != expected_epoch {
        return false;
    }
    if let Some(entry) = map.get(strategy_id) {
        if entry.cancel_waiters == 0 {
            if let Some(flag) = entry.cancel.as_ref() {
                flag.store(false, std::sync::atomic::Ordering::Release);
            }
        }
    }
    true
}

fn strategy_cache() -> &'static RwLock<StrategyCacheMap> {
    STRATEGY_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

fn strategy_cfg_notify() -> &'static Arc<tokio::sync::Notify> {
    STRATEGY_CFG_NOTIFY.get_or_init(|| Arc::new(tokio::sync::Notify::new()))
}

/// Wake the runtime Supervisor immediately (<1ms) after any strategy config write.
pub fn notify_strategy_config_changed() {
    strategy_cfg_notify().notify_waiters();
}

/// Per-strategy execution exclusion lock: serializes `run_one_instance`,
/// `close_strategy_positions_with_rounds`, and `disable_all_strategies` for the same
/// strategy so emergency stop / manual close never race an in-flight tick.
pub fn strategy_round_lock(strategy_id: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut map = STRATEGY_ROUND_LOCKS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    map.entry(strategy_id.to_string())
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

/// Explicit outcome of waiting on a strategy's per-instance round lock.
pub enum RoundLockOutcome {
    Acquired(tokio::sync::OwnedMutexGuard<()>),
    TimedOut,
    ShuttingDown,
}

impl RoundLockOutcome {
    pub fn into_guard(self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        match self {
            Self::Acquired(g) => Some(g),
            Self::TimedOut | Self::ShuttingDown => None,
        }
    }
}

/// Acquire the per-strategy round lock with a bounded timeout and optional
/// `ShutdownBarrier` abort so callers never hang behind a stuck round during
/// graceful shutdown.
pub async fn acquire_strategy_round_lock_with_barrier(
    strategy_id: &str,
    bus: &crate::bus::EventBus,
    action: &str,
    timeout: std::time::Duration,
    barrier: Option<&crate::core::types::ShutdownBarrier>,
) -> RoundLockOutcome {
    if barrier.is_some_and(|b| b.is_stopping()) {
        bus.log(
            "warn",
            "策略",
            format!("[{action}] 策略 {strategy_id} 正在停机退出，拒绝等待在途轮次锁"),
        );
        return RoundLockOutcome::ShuttingDown;
    }
    let lock = strategy_round_lock(strategy_id);
    if let Some(b) = barrier {
        tokio::select! {
            biased;
            _ = b.wait_stopping() => {
                bus.log(
                    "warn",
                    "策略",
                    format!("[{action}] 策略 {strategy_id} 收到停机信号，中止等待在途轮次锁"),
                );
                RoundLockOutcome::ShuttingDown
            }
            res = tokio::time::timeout(timeout, lock.lock_owned()) => match res {
                Ok(guard) => RoundLockOutcome::Acquired(guard),
                Err(_) => {
                    bus.log(
                        "warn",
                        "策略",
                        format!(
                            "[{action}] 策略 {strategy_id} 等待在途轮次锁超时（{}s），已中止后续操作",
                            timeout.as_secs()
                        ),
                    );
                    RoundLockOutcome::TimedOut
                }
            },
        }
    } else {
        match tokio::time::timeout(timeout, lock.lock_owned()).await {
            Ok(guard) => RoundLockOutcome::Acquired(guard),
            Err(_) => {
                bus.log(
                    "warn",
                    "策略",
                    format!(
                        "[{action}] 策略 {strategy_id} 等待在途轮次锁超时（{}s），已中止后续操作",
                        timeout.as_secs()
                    ),
                );
                RoundLockOutcome::TimedOut
            }
        }
    }
}

/// Acquire the per-strategy round lock with a bounded timeout so callers
/// hold the `OwnedMutexGuard` across their entire critical section. Logs a
/// warning on `bus` if the timeout elapses instead of silently dropping the lock.
pub async fn acquire_strategy_round_lock(
    strategy_id: &str,
    bus: &crate::bus::EventBus,
    action: &str,
    timeout: std::time::Duration,
) -> Option<tokio::sync::OwnedMutexGuard<()>> {
    acquire_strategy_round_lock_with_barrier(strategy_id, bus, action, timeout, None)
        .await
        .into_guard()
}

fn remove_cancel_entry(strategy_id: &str) {
    if let Some(state) = STRATEGY_CONTROL_STATE.get() {
        let mut map = crate::core::util::lock_recover(state);
        if let Some(entry) = map.get_mut(strategy_id) {
            if entry.cancel_waiters == 0 {
                entry.cancel = None;
                if entry.epoch == 0 {
                    map.remove(strategy_id);
                }
            } else if entry.epoch == 0 {
                entry.pending_remove = true;
            }
        }
    }
}

/// Remove the cancel flag and reset the control epoch for `strategy_id`.
/// Callers must hold `strategy_control_lock()` and verify the strategy is
/// still absent from the DB before calling.
pub fn clear_strategy_control_and_cancel(strategy_id: &str) {
    if let Some(state) = STRATEGY_CONTROL_STATE.get() {
        let mut map = crate::core::util::lock_recover(state);
        if let Some(entry) = map.get_mut(strategy_id) {
            entry.epoch = 0;
            if entry.cancel_waiters == 0 {
                entry.cancel = None;
                map.remove(strategy_id);
            } else {
                entry.pending_remove = true;
            }
        }
    }
}

/// Remove the per-strategy round lock entry only when no other task holds a
/// strong reference (`Arc::strong_count == 1`), preventing orphan-lock forks.
/// Does not touch `STRATEGY_CONTROL_STATE`.
pub fn remove_strategy_round_lock_only(strategy_id: &str) -> bool {
    if let Some(locks) = STRATEGY_ROUND_LOCKS.get() {
        let mut map = locks.lock().unwrap_or_else(|e| {
            tracing::warn!("[strategy_round_locks] mutex poisoned; recovering");
            e.into_inner()
        });
        if let Some(arc) = map.get(strategy_id) {
            if Arc::strong_count(arc) == 1 {
                map.remove(strategy_id);
                return true;
            }
            return false;
        }
    }
    true
}

/// Remove the per-strategy round lock entry only when no other task holds a
/// strong reference (`Arc::strong_count == 1`), preventing orphan-lock forks.
pub fn remove_strategy_round_lock(strategy_id: &str) -> bool {
    let removed = remove_strategy_round_lock_only(strategy_id);
    if removed {
        remove_cancel_entry(strategy_id);
    }
    removed
}

/// Invalidate the cached strategy list for `db` after any mutation
/// (`save_strategy`, `set_strategy_enabled`, `delete_strategy`,
/// `disable_all_strategies`, `disable_instance`, `update_active_symbol`)
/// and wake the Supervisor immediately.
pub fn invalidate_strategy_cache(db: &DataEngine) {
    {
        let mut map = crate::core::util::write_recover(strategy_cache());
        let entry = map.entry(db.paths.db_path.clone()).or_insert((0, None));
        entry.0 = entry.0.wrapping_add(1);
        entry.1 = None;
    }
    notify_strategy_config_changed();
}

pub(crate) fn cached_strategies(db: &DataEngine) -> Result<Vec<StrategyInstance>, String> {
    let read_gen = {
        let map = crate::core::util::read_recover(strategy_cache());
        match map.get(&db.paths.db_path) {
            Some((_, Some(list))) => return Ok(list.clone()),
            Some((gen, None)) => *gen,
            None => 0,
        }
    };
    let list = load_strategies(db)?;
    let mut map = crate::core::util::write_recover(strategy_cache());
    let entry = map.entry(db.paths.db_path.clone()).or_insert((0, None));
    if entry.0 == read_gen {
        entry.1 = Some(list.clone());
    }
    Ok(list)
}

pub use super::pool::{AutoPoolCacheEntry, MarginReservationGuard, MarginReservations};
pub(crate) use super::pool::isolated_margin_top_up_usd;
pub use super::round_tracker::OpenRound;

type AutoLeasePair = [(String, String); 2];
type AutoLeaseMap = HashMap<String, AutoLeasePair>;

/// Step 5 single-shot guard map: `(strategy_id, account_id, symbol_upper) -> max_tried_qty_abs`.
pub type DustBumpTriedMap = Arc<Mutex<HashMap<(String, String, String), f64>>>;

pub struct RunnerDeps {
    pub exec: ExecDeps,
    pub db: Arc<DataEngine>,
    pub stats: StrategyStatsMap,
    /// Armed spread state per instance (memory only, restart resets).
    pub states: Arc<Mutex<HashMap<String, SpreadState>>>,
    /// Cold-path spread preempt probe states (`strategy_id -> (pair_key -> PreemptProbeState)`),
    /// isolated from live `states` so blocked read-only probing never pollutes active execution.
    pub preempt_probes: Arc<Mutex<HashMap<String, HashMap<String, super::spread::auto_pool::PreemptProbeState>>>>,
    /// Premium recorder (calibration): per-pair minute aggregations.
    pub recorder: RecorderState,
    /// Active open trade rounds for `strategy_records` PnL tracking.
    pub open_rounds: Arc<Mutex<HashMap<String, OpenRound>>>,
    /// Graceful shutdown barrier (drained on `RunEvent::Exit`).
    pub shutdown: Arc<ShutdownBarrier>,
    /// Stable auto-mode recording candidate pool per strategy id (N34/N35).
    pub auto_pools: Arc<Mutex<HashMap<String, Vec<String>>>>,
    /// I6: 15s TTL cache of `(ts_ms, extra_pair, top5)` per strategy so hot-path
    /// book ticks never re-rank the full market catalog or re-query SQLite.
    pub auto_pool_cache: Arc<Mutex<HashMap<String, AutoPoolCacheEntry>>>,
    /// I4: atomic per-account margin reservation pool preventing concurrent
    /// strategies from double-spending `available_usd`.
    pub margin_res: Arc<MarginReservations>,
    /// H10: in-memory RAII leases of `strategy_id -> [(acc_a, sym_a), (acc_b, sym_b)]`
    /// preventing two concurrent Auto strategies sharing an account from simultaneously
    /// selecting and entering the same symbol before `active_symbol` persists.
    pub auto_leases: Arc<Mutex<AutoLeaseMap>>,
    /// Holding-period dust imbalance exemptions (`strategy_id -> (symbol, excess)`):
    /// populated only after both Step 1 (heavy-leg reduce) and Step 2 (lighter-leg top-up)
    /// fail due to exchange minimum-notional limits, preventing infinite retry loops.
    pub dust_exempt: Arc<Mutex<HashMap<String, (String, f64)>>>,
    /// Step 5 single-shot guard (`(strategy_id, account_id, symbol_upper) -> max_tried_qty_abs`)
    /// for naked dust bump-and-flatten.
    pub dust_bump_tried: DustBumpTriedMap,
    /// Strategy 1 (`spread`) rate-budget, 429/margin 10s pause, and 3-strike symbol cooldown.
    pub spread_guard: Arc<Mutex<super::spread::rate_guard::SpreadGuard>>,
    /// Strategy 2 (`rotation`) shared in-memory state/ring/persistence-dedup cache.
    pub rotation_cache: Arc<super::rotation::exec::RotationRuntimeCache>,
    /// Exclusive AB-leg position lease manager coordinated by the Pull-Based Pair Arbiter.
    pub pair_leases: Arc<super::arbiter::PairLeaseManager>,
    /// Plane 1: 24x7 read-only pair data plane coordinator (ring hydration & sampling).
    pub data_plane: Arc<data_plane::PairDataPlane>,
}

impl RunnerDeps {
    pub fn new(exec: ExecDeps, db: Arc<DataEngine>, stats: StrategyStatsMap) -> Self {
        Self {
            exec,
            db,
            stats,
            states: Default::default(),
            preempt_probes: Default::default(),
            recorder: Default::default(),
            open_rounds: Default::default(),
            shutdown: ShutdownBarrier::new(),
            auto_pools: Default::default(),
            auto_pool_cache: Default::default(),
            margin_res: Default::default(),
            auto_leases: Default::default(),
            dust_exempt: Default::default(),
            dust_bump_tried: Default::default(),
            spread_guard: Default::default(),
            rotation_cache: super::rotation::RotationRuntimeCache::new(),
            pair_leases: super::arbiter::PairLeaseManager::new(),
            data_plane: data_plane::PairDataPlane::new(),
        }
    }

    pub fn get_or_create_cancel_flag(&self, id: &str) -> Arc<std::sync::atomic::AtomicBool> {
        get_or_create_cancel_flag(id)
    }
}

/// Clear both in-memory dust caches for `strategy_id` (called when both legs
/// return flat or when the strategy is disabled / its actor exits).
pub(crate) fn clear_dust_state(deps: &RunnerDeps, strategy_id: &str) {
    crate::core::util::lock_recover(&deps.dust_exempt).remove(strategy_id);
    crate::core::util::lock_recover(&deps.dust_bump_tried)
        .retain(|(id, _, _), _| id != strategy_id);
}

/// Clear cold-path spread preempt probe states for `strategy_id` (called when
/// unblocked, disabled, errored, or when the strategy actor exits).
pub(crate) fn clear_preempt_probes(deps: &RunnerDeps, strategy_id: &str) {
    crate::core::util::lock_recover(&deps.preempt_probes).remove(strategy_id);
}

pub(crate) struct AutoLeaseGuard {
    leases: Arc<Mutex<AutoLeaseMap>>,
    id: String,
}

impl Drop for AutoLeaseGuard {
    fn drop(&mut self) {
        let mut map = self.leases.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(&self.id);
    }
}

pub(crate) fn try_acquire_auto_lease(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
) -> Option<AutoLeaseGuard> {
    let pair = [
        (
            inst.leg_a.account_id.clone(),
            crate::core::symbol::normalize_base_symbol(&inst.leg_a.symbol),
        ),
        (
            inst.leg_b.account_id.clone(),
            crate::core::symbol::normalize_base_symbol(&inst.leg_b.symbol),
        ),
    ];
    let mut map = deps.auto_leases.lock().unwrap_or_else(|e| e.into_inner());
    let conflict = map.iter().any(|(other_id, other_pair)| {
        other_id != &inst.id
            && (other_pair.contains(&pair[0]) || other_pair.contains(&pair[1]))
    });
    if conflict {
        return None;
    }
    map.insert(inst.id.clone(), pair);
    Some(AutoLeaseGuard {
        leases: deps.auto_leases.clone(),
        id: inst.id.clone(),
    })
}

pub(crate) fn log(deps: &RunnerDeps, level: &str, message: String) {
    deps.exec.bus.log(level, "策略", message);
}

/// Resolve the auto-mode effective leverage for an existing locked symbol pair.
pub(crate) fn auto_leverage_for_pair(deps: &RunnerDeps, locked: &StrategyInstance) -> f64 {
    let lev_a = deps
        .exec
        .catalog
        .get_exact(&locked.leg_a.exchange_id, &locked.leg_a.symbol)
        .and_then(|r| r.max_leverage);
    let lev_b = deps
        .exec
        .catalog
        .get_exact(&locked.leg_b.exchange_id, &locked.leg_b.symbol)
        .and_then(|r| r.max_leverage);
    match (lev_a, lev_b) {
        (Some(a), Some(b)) => a.min(b).max(1.0),
        // Fail safe to 1x when either venue's max_leverage is unknown so we never
        // adopt the other venue's higher leverage on a lower-capped market.
        (Some(_), None) | (None, Some(_)) | (None, None) => 1.0,
    }
}

/// Collect `(account_id, symbol)` pairs currently claimed by other strategies
/// (enabled OR disabled-holding, rotation_state active symbols, in-flight Auto leases,
/// and active `PairLeaseManager` entries).
pub(crate) fn claimed_account_symbols(
    deps: &RunnerDeps,
    self_id: &str,
) -> HashSet<(String, String)> {
    let mut claimed: HashSet<(String, String)> = HashSet::new();
    let mut insert_pair = |acc: &str, sym: &str| {
        if !acc.is_empty() && !sym.is_empty() {
            claimed.insert((acc.to_string(), sym.to_string()));
            claimed.insert((acc.to_string(), sym.to_uppercase()));
            let norm = crate::core::symbol::normalize_base_symbol(sym);
            if !norm.is_empty() {
                claimed.insert((acc.to_string(), norm));
            }
        }
    };
    let all_strats = cached_strategies(&deps.db).unwrap_or_default();
    for s in &all_strats {
        if s.id == self_id {
            continue;
        }
        let has_active = s
            .active_symbol
            .as_deref()
            .is_some_and(|x| !x.trim().is_empty());
        if has_active || (s.enabled && s.mode != "auto") {
            insert_pair(&s.leg_a.account_id, &s.leg_a.symbol);
            insert_pair(&s.leg_b.account_id, &s.leg_b.symbol);
            if let Some(sym) = s.active_symbol.as_deref().filter(|x| !x.trim().is_empty()) {
                insert_pair(&s.leg_a.account_id, sym);
                insert_pair(&s.leg_b.account_id, sym);
            }
        }
        if s.kind == "rotation" {
            let rot = deps.rotation_cache.get_state(&s.id)
            .unwrap_or_else(|| super::rotation::store::load_rotation_state(&deps.db, &s.id));
            if let Some(sym) = rot.active_symbol.as_deref().filter(|x| !x.trim().is_empty()) {
                insert_pair(&s.leg_a.account_id, sym);
                insert_pair(&s.leg_b.account_id, sym);
            }
            if let Some(sym) = rot.leg_a_symbol.as_deref().filter(|x| !x.trim().is_empty()) {
                insert_pair(&s.leg_a.account_id, sym);
            }
            if let Some(sym) = rot.leg_b_symbol.as_deref().filter(|x| !x.trim().is_empty()) {
                insert_pair(&s.leg_b.account_id, sym);
            }
        }
    }
    let leases = crate::core::util::lock_recover(&deps.auto_leases);
    for (other_id, pair) in leases.iter() {
        if other_id != self_id {
            insert_pair(&pair[0].0, &pair[0].1);
            insert_pair(&pair[1].0, &pair[1].1);
        }
    }
    for (acc, syms) in deps.pair_leases.active_symbols_by_account() {
        for sym in syms {
            insert_pair(&acc, &sym);
        }
    }
    claimed
}

/// Override strategy fee parameters from the accounts' configured Maker/Taker
/// fee percentages (`1% = 100 bps`).
fn apply_account_fees(db: &DataEngine, inst: &mut StrategyInstance) {
    let fees_a = db.cached_account_fees(&inst.leg_a.account_id);
    let fees_b = db.cached_account_fees(&inst.leg_b.account_id);
    if let Some((_, taker_pct)) = fees_a {
        inst.params.fee_bps_a = taker_pct * 100.0;
    }
    if let Some((_, taker_pct)) = fees_b {
        inst.params.fee_bps_b = taker_pct * 100.0;
    }
}

async fn run_one_instance(deps: &RunnerDeps, inst: &StrategyInstance, now: i64) {
    let Some(_inflight) = deps.shutdown.enter() else {
        return;
    };
    let round_lock = strategy_round_lock(&inst.id);
    let _round_guard = round_lock.lock().await;
    // Re-check enabled status after acquiring the round lock so a concurrent
    // disable / emergency stop never starts a new trade cycle.
    let Some(fresh) = cached_strategies(&deps.db)
        .ok()
        .and_then(|list| list.into_iter().find(|s| s.id == inst.id))
        .filter(|s| s.enabled)
    else {
        return;
    };
    let master_on = super::pairs::is_master_enabled_for_instance(&deps.db, &fresh);
    if fresh.kind == "rotation" {
        super::rotation::tick_rotation_strategy(deps, &deps.rotation_cache, &fresh, master_on).await;
    } else {
        let mut base = fresh;
        if !master_on {
            base.params.close_only = true;
        }
        apply_account_fees(&deps.db, &mut base);
        if base.mode != "auto"
            && base.params.leverage_a == 0.0
            && base.params.leverage_b == 0.0
        {
            let auto_lev = auto_leverage_for_pair(deps, &base);
            base.params.leverage_a = auto_lev;
            base.params.leverage_b = auto_lev;
        }
        super::spread::run_tick(deps, &base, now, true, master_on).await;
    }
}

/// Per-strategy event-driven Actor (v4.0): wakes in `<1ms` on either leg's
/// orderbook update via `EventBus::book_notify`, with a `ROUND_MS` fallback.
/// Lifecycle is owned strictly by `run()` via `cfg_rx`; exit cleanup runs only
/// if this actor still holds the latest generation (`my_gen`) for `inst_id`.
async fn run_strategy_actor(
    deps: Arc<RunnerDeps>,
    inst_id: String,
    my_gen: u64,
    actor_gen: Arc<Mutex<HashMap<String, u64>>>,
    mut cfg_rx: tokio::sync::watch::Receiver<Option<StrategyInstance>>,
) {
    const AUTO_MIN_EVAL_INTERVAL: Duration = Duration::from_millis(8);
    let mut fallback = tokio::time::interval(Duration::from_millis(ROUND_MS));
    fallback.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    fallback.tick().await;
    let mut rotation_tick = tokio::time::interval(Duration::from_millis(ROTATION_TICK_MS));
    rotation_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    rotation_tick.tick().await;
    let mut last_auto_eval: Option<std::time::Instant> = None;
    loop {
        if deps.shutdown.is_stopping() {
            break;
        }
        let Some(inst) = cfg_rx.borrow().clone() else {
            break;
        };
        if !inst.enabled {
            break;
        }
        if inst.kind == "rotation" {
            const ROTATION_BOOK_MIN_INTERVAL: Duration = Duration::from_millis(200);
            let tick_started = std::time::Instant::now();
            run_one_instance(&deps, &inst, now_ms()).await;
            let notify_a = (!inst.leg_a.exchange_id.is_empty())
                .then(|| deps.exec.bus.exchange_book_notify(&inst.leg_a.exchange_id));
            let notify_b = (!inst.leg_b.exchange_id.is_empty())
                .then(|| deps.exec.bus.exchange_book_notify(&inst.leg_b.exchange_id));
            let mut book_woke = false;
            tokio::select! {
                biased;
                _ = deps.shutdown.wait_stopping() => break,
                changed = cfg_rx.changed() => {
                    if changed.is_err() || cfg_rx.borrow().is_none() {
                        break;
                    }
                }
                _ = rotation_tick.tick() => {}
                _ = async {
                    match (&notify_a, &notify_b) {
                        (Some(na), Some(nb)) => {
                            tokio::select! {
                                _ = na.notified() => {}
                                _ = nb.notified() => {}
                            }
                        }
                        (Some(na), None) => na.notified().await,
                        (None, Some(nb)) => nb.notified().await,
                        (None, None) => std::future::pending::<()>().await,
                    }
                } => {
                    book_woke = true;
                }
            }
            if book_woke {
                let elapsed = tick_started.elapsed();
                if elapsed < ROTATION_BOOK_MIN_INTERVAL {
                    let wait = ROTATION_BOOK_MIN_INTERVAL - elapsed;
                    tokio::select! {
                        biased;
                        _ = deps.shutdown.wait_stopping() => break,
                        changed = cfg_rx.changed() => {
                            if changed.is_err() || cfg_rx.borrow().is_none() {
                                break;
                            }
                        }
                        _ = tokio::time::sleep(wait) => {}
                    }
                }
            }
            continue;
        }
        let is_auto = inst.mode == "auto";
        let is_auto_flat =
            is_auto && inst.leg_a.symbol.is_empty() && inst.leg_b.symbol.is_empty();
        if is_auto_flat {
            if let Some(prev) = last_auto_eval {
                let elapsed = prev.elapsed();
                if elapsed < AUTO_MIN_EVAL_INTERVAL {
                    let wait = AUTO_MIN_EVAL_INTERVAL - elapsed;
                    tokio::select! {
                        changed = cfg_rx.changed() => {
                            if changed.is_err() || cfg_rx.borrow().is_none() {
                                break;
                            }
                            continue;
                        }
                        _ = tokio::time::sleep(wait) => {}
                    }
                }
            }
        }
        let notify_a = if !inst.leg_a.symbol.is_empty() {
            Some(
                deps.exec
                    .bus
                    .book_notify(&inst.leg_a.exchange_id, &inst.leg_a.symbol),
            )
        } else if is_auto && !inst.leg_a.exchange_id.is_empty() {
            Some(deps.exec.bus.exchange_book_notify(&inst.leg_a.exchange_id))
        } else {
            None
        };
        let notify_b = if !inst.leg_b.symbol.is_empty() {
            Some(
                deps.exec
                    .bus
                    .book_notify(&inst.leg_b.exchange_id, &inst.leg_b.symbol),
            )
        } else if is_auto && !inst.leg_b.exchange_id.is_empty() {
            Some(deps.exec.bus.exchange_book_notify(&inst.leg_b.exchange_id))
        } else {
            None
        };
        // Arm & enable `notified` BEFORE `run_one_instance` so
        // any orderbook update arriving during execution is queued rather than lost.
        let mut armed_a = notify_a.as_ref().map(|n| Box::pin(n.notified()));
        if let Some(ref mut f) = armed_a {
            f.as_mut().enable();
        }
        let mut armed_b = notify_b.as_ref().map(|n| Box::pin(n.notified()));
        if let Some(ref mut f) = armed_b {
            f.as_mut().enable();
        }

        run_one_instance(&deps, &inst, now_ms()).await;
        if is_auto_flat {
            last_auto_eval = Some(std::time::Instant::now());
        }

        let fut_a = async {
            if let Some(f) = armed_a {
                f.await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        let fut_b = async {
            if let Some(f) = armed_b {
                f.await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            changed = cfg_rx.changed() => {
                if changed.is_err() || cfg_rx.borrow().is_none() {
                    break;
                }
            }
            _ = fut_a => {}
            _ = fut_b => {}
            _ = fallback.tick() => {}
        }
    }
    {
        let mut gm = actor_gen.lock().unwrap_or_else(|e| e.into_inner());
        if gm.get(&inst_id).copied() == Some(my_gen) {
            gm.remove(&inst_id);
            clear_dust_state(&deps, &inst_id);
            clear_preempt_probes(&deps, &inst_id);
            deps.rotation_cache.evict(&inst_id);
            deps.exec
                .streams
                .release_all_for(&format!("strategy:{inst_id}"), "自动池切换/暂停");
        }
    }
}

fn allocate_actor_gen(
    actor_gen: &std::sync::Mutex<HashMap<String, u64>>,
    id: &str,
) -> u64 {
    static NEXT_ACTOR_GEN: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(1);
    let g = NEXT_ACTOR_GEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut gm = actor_gen.lock().unwrap_or_else(|e| e.into_inner());
    gm.insert(id.to_string(), g);
    g
}

/// Production Supervisor (v4.0): manages one independent event-driven Actor
/// per enabled strategy.
/// Cold-start lease hydration: preserve ownership for any non-dry-run strategy with
/// a persisted open symbol (`active_symbol`, `rotation_state`, or manual `open_rounds`).
pub fn hydrate_leases_on_startup(deps: &RunnerDeps) {
    let Ok(initial) = cached_strategies(&deps.db) else {
        return;
    };
    let rounds_snapshot: HashMap<String, OpenRound> =
        crate::core::util::lock_recover(&deps.open_rounds).clone();
    for inst in &initial {
        if inst.record_only {
            continue;
        }
        if let Some(sym) = inst.active_symbol.as_deref().filter(|s| !s.trim().is_empty()) {
            deps.pair_leases.hydrate_if_vacant(
                &inst.leg_a.account_id,
                &inst.leg_b.account_id,
                &inst.id,
                &inst.kind,
                sym,
            );
            continue;
        }
        if inst.kind == "rotation" {
            let rot = super::rotation::store::load_rotation_state(&deps.db, &inst.id);
            if let Some(sym) = rot.active_symbol.as_deref().filter(|s| !s.trim().is_empty()) {
                deps.pair_leases.hydrate_if_vacant(
                    &inst.leg_a.account_id,
                    &inst.leg_b.account_id,
                    &inst.id,
                    &inst.kind,
                    sym,
                );
                continue;
            }
        }
        if let Some(r) = rounds_snapshot.get(&inst.id) {
            if r.has_remaining_qty() {
                let sym = if !inst.leg_a.symbol.is_empty() {
                    inst.leg_a.symbol.as_str()
                } else {
                    inst.leg_b.symbol.as_str()
                };
                deps.pair_leases.hydrate_if_vacant(
                    &inst.leg_a.account_id,
                    &inst.leg_b.account_id,
                    &inst.id,
                    &inst.kind,
                    sym,
                );
            }
        }
    }
}

/// Periodically reconcile leases held by disabled or deleted strategies so an
/// externally-flattened disabled holder never deadlocks its enabled sibling.
/// Fails closed: only releases when `verify_confirmed_flat` succeeds on both healthy legs.
pub fn reconcile_disabled_lease_holders(deps: &RunnerDeps, instances: &[StrategyInstance]) {
    let active_leases = deps.pair_leases.all_leases();
    if active_leases.is_empty() {
        return;
    }
    for (key, lease) in active_leases {
        if matches!(
            lease.phase,
            super::arbiter::LeasePhase::Pending | super::arbiter::LeasePhase::Settling
        ) {
            continue;
        }
        let round_lock = strategy_round_lock(&lease.owner_strategy_id);
        let Ok(_round_guard) = round_lock.try_lock() else {
            continue;
        };
        let Some((acc_a, acc_b)) = key.split_once('|') else {
            continue;
        };
        let Some(inst) = instances.iter().find(|s| s.id == lease.owner_strategy_id) else {
            // Deleted/removed config MUST still fail closed and pass verify_confirmed_flat
            // before releasing a held lease so an orphan position can never deadlock or double-open.
            let live_a = deps.exec.sync.get_live(acc_a);
            let live_b = deps.exec.sync.get_live(acc_b);
            let (sym_a, sym_b, step_a, step_b) =
                super::common::resolve_lease_symbols_and_steps_by_accounts(
                    &deps.exec.catalog,
                    live_a.as_ref(),
                    live_b.as_ref(),
                    &lease.symbol,
                );
            let origin = format!("strategy:{}", lease.owner_strategy_id);
            let has_inflight = deps.exec.orders.has_active_for_origin(&origin);
            let has_unresolved = deps.exec.orders.has_any_unresolved_for_origin(&origin);
            if let Some(proof) = super::arbiter::verify_confirmed_flat(
                super::arbiter::FlatCheckInput {
                    acc_a,
                    acc_b,
                    strategy_id: &lease.owner_strategy_id,
                    sym_a: &sym_a,
                    sym_b: &sym_b,
                    live_a: live_a.as_ref(),
                    live_b: live_b.as_ref(),
                    step_a,
                    step_b,
                    has_inflight_order: has_inflight,
                    has_unresolved_for_origin: has_unresolved,
                },
            ) {
                deps.pair_leases.release_if_confirmed_flat(proof);
            }
            continue;
        };
        let pair_matches =
            super::pairs::canonical_pair_key(&inst.leg_a.account_id, &inst.leg_b.account_id) == key;
        if inst.enabled && !inst.record_only && pair_matches {
            continue;
        }
        let live_a = deps.exec.sync.get_live(acc_a);
        let live_b = deps.exec.sync.get_live(acc_b);
        let (sym_a, sym_b, step_a, step_b) = if pair_matches {
            let (sa, sb, sta, stb) = super::resolve_flat_check_symbols_and_steps(
                &deps.db,
                &deps.exec.catalog,
                inst,
                &lease.symbol,
            );
            if inst.leg_a.account_id == acc_a {
                (sa, sb, sta, stb)
            } else {
                (sb, sa, stb, sta)
            }
        } else {
            super::common::resolve_lease_symbols_and_steps_by_accounts(
                &deps.exec.catalog,
                live_a.as_ref(),
                live_b.as_ref(),
                &lease.symbol,
            )
        };
        let origin = format!("strategy:{}", inst.id);
        let has_inflight = deps.exec.orders.has_active_for_origin(&origin);
        let has_unresolved = deps.exec.orders.has_any_unresolved_for_origin(&origin);
        if let Some(proof) = super::arbiter::verify_confirmed_flat(
            super::arbiter::FlatCheckInput {
                acc_a,
                acc_b,
                strategy_id: &inst.id,
                sym_a: &sym_a,
                sym_b: &sym_b,
                live_a: live_a.as_ref(),
                live_b: live_b.as_ref(),
                step_a,
                step_b,
                has_inflight_order: has_inflight,
                has_unresolved_for_origin: has_unresolved,
            },
        ) {
            if !pair_matches {
                // Rebound strategy: only release the old account pair's lease without touching
                // open_rounds / rotation_state / active_symbol belonging to the newly bound pair.
                deps.pair_leases.release_if_confirmed_flat(proof);
                continue;
            }
            let now = crate::core::util::now_ms();
            if let (Some(la), Some(lb)) = (live_a.as_ref(), live_b.as_ref()) {
                let (leg_live_a, leg_live_b) = if inst.leg_a.account_id == acc_a {
                    (la, lb)
                } else {
                    (lb, la)
                };
                super::round_tracker::close_open_round_if_external_flat(
                    deps,
                    inst,
                    leg_live_a,
                    leg_live_b,
                    "external_flat",
                    now,
                    "reconcile_disabled_lease_holders",
                );
            }
            if inst.kind == "rotation" {
                let mut rot_state = super::rotation::store::load_rotation_state(&deps.db, &inst.id);
                if rot_state.active_symbol.is_some()
                    || rot_state.phase != super::rotation::state_machine::RotationPhase::Idle
                {
                    rot_state.phase = super::rotation::state_machine::RotationPhase::Idle;
                    rot_state.active_symbol = None;
                    rot_state.leg_a_symbol = None;
                    rot_state.leg_b_symbol = None;
                    rot_state.wait_started_ms = None;
                    rot_state.reset_cycle_fields();
                    if let Err(e) = super::rotation::store::save_rotation_state(
                        &deps.db,
                        &inst.id,
                        &rot_state,
                        inst.record_only,
                        now,
                    ) {
                        tracing::error!(
                            "[strategy/runtime] failed to persist Idle rotation_state for {}: {e}",
                            inst.id
                        );
                    }
                    deps.rotation_cache.evict(&inst.id);
                }
            }
            if inst.active_symbol.is_some() {
                if let Err(e) = super::update_active_symbol(
                    &deps.db,
                    &inst.id,
                    None,
                    None,
                    None,
                ) {
                    tracing::error!(
                        "[strategy/runtime] failed to clear active_symbol for {}: {e}",
                        inst.id
                    );
                }
                invalidate_strategy_cache(&deps.db);
            }
            deps.pair_leases.release_if_confirmed_flat(proof);
        }
    }
}

pub async fn run(deps: RunnerDeps) {
    let deps = Arc::new(deps);
    if super::enforce_startup_account_exclusivity(&deps.db, &deps.exec.bus) > 0 {
        invalidate_strategy_cache(&deps.db);
    }
    hydrate_leases_on_startup(&deps);
    let mut actors: HashMap<String, tokio::sync::watch::Sender<Option<StrategyInstance>>> =
        HashMap::new();
    let actor_gen: Arc<Mutex<HashMap<String, u64>>> = Arc::new(Mutex::new(HashMap::new()));
    let mut sync_tick = tokio::time::interval(Duration::from_millis(500));
    sync_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_lease_reconcile_ms: i64 = 0;
    let cfg_notify = strategy_cfg_notify().clone();
    loop {
        if deps.shutdown.is_stopping() {
            break;
        }
        let cfg_notified = cfg_notify.notified();
        tokio::pin!(cfg_notified);
        cfg_notified.as_mut().enable();
        tokio::select! {
            _ = deps.shutdown.wait_stopping() => break,
            _ = cfg_notified => {}
            _ = sync_tick.tick() => {}
        }
        if deps.shutdown.is_stopping() {
            break;
        }
        let instances = match cached_strategies(&deps.db) {
            Ok(v) => v,
            Err(e) => {
                log(&deps, "error", format!("[策略配置异常] 策略配置读取失败：{e}"));
                continue;
            }
        };
        let now_loop = now_ms();
        if now_loop.saturating_sub(last_lease_reconcile_ms) >= 5_000 {
            last_lease_reconcile_ms = now_loop;
            reconcile_disabled_lease_holders(&deps, &instances);
        }
        let mut active_ids = HashSet::new();
        for inst in instances {
            if !inst.enabled || (inst.kind != "spread" && inst.kind != "rotation") {
                continue;
            }
            active_ids.insert(inst.id.clone());
            let alive = actors.get(&inst.id).is_some_and(|tx| !tx.is_closed());
            if alive {
                if let Some(tx) = actors.get(&inst.id) {
                    tx.send_if_modified(|cur| {
                        let changed = cur.as_ref().map(|prev| prev != &inst).unwrap_or(true);
                        if changed {
                            *cur = Some(inst);
                        }
                        changed
                    });
                }
            } else {
                let id = inst.id.clone();
                let next_gen = allocate_actor_gen(&actor_gen, &id);
                let (tx, rx) = tokio::sync::watch::channel(Some(inst));
                let deps_c = Arc::clone(&deps);
                let id_c = id.clone();
                let gen_c = Arc::clone(&actor_gen);
                tauri::async_runtime::spawn(async move {
                    run_strategy_actor(deps_c, id_c, next_gen, gen_c, rx).await;
                });
                actors.insert(id, tx);
            }
        }
        actors.retain(|id, tx| {
            if active_ids.contains(id) {
                true
            } else {
                let _ = tx.send(None);
                false
            }
        });
    }
    for (_, tx) in actors.drain() {
        let _ = tx.send(None);
    }
}

#[inline]
fn with_stats<R>(deps: &RunnerDeps, inst_id: &str, f: impl FnOnce(&mut crate::strategy::StrategyStats) -> R) -> R {
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    f(stats.entry(inst_id.to_string()).or_default())
}

pub(crate) fn set_status_note(deps: &RunnerDeps, inst_id: &str, note: Option<String>) {
    with_stats(deps, inst_id, |entry| entry.status_note = note);
}

pub(crate) fn set_status_phase(deps: &RunnerDeps, inst_id: &str, phase: &str) {
    with_stats(deps, inst_id, |entry| {
        entry.status_phase = Some(phase.to_string());
    });
}

pub(crate) fn log_auto_pool_ready(
    deps: &RunnerDeps,
    base_inst: &StrategyInstance,
    sel: &StrategyInstance,
    pool_count: usize,
    now: i64,
) {
    let new_sym = sel.active_symbol.as_deref();
    let new_note = new_sym.map(|sym| format!("自动优选：{sym}"));
    let should_log = with_stats(deps, &sel.id, |entry| {
        entry.status_phase = Some("monitoring".to_string());
        entry.status_note = new_note;
        if new_sym.is_some()
            && entry
                .last_ready_log_ms
                .is_none_or(|ts| now.saturating_sub(ts) >= 60_000)
        {
            entry.last_ready_log_ms = Some(now);
            true
        } else {
            false
        }
    });
    if should_log {
        log(
            deps,
            "info",
            format!(
                "[监控中] 策略 {} 实时监控中（{} 个标的）",
                base_inst.display_tag(),
                pool_count.max(1)
            ),
        );
    }
}

pub(crate) fn record_strategy_outcome(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    success: bool,
    reason: &str,
) {
    let tripped = with_stats(deps, &inst.id, |entry| {
        if success {
            entry.consecutive_failures = 0;
            false
        } else {
            entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
            let limit = inst.params.max_consecutive_failures;
            limit > 0 && entry.consecutive_failures >= limit
        }
    });
    if tripped {
        disable_instance(
            deps,
            inst,
            &format!(
                "连续 {} 次下单失败自动停用（最近错误：{reason}）",
                inst.params.max_consecutive_failures
            ),
        );
    }
}

pub(crate) struct IsolatedTopUpCtx<'a> {
    pub(crate) side_a: &'a str,
    pub(crate) side_b: &'a str,
    pub(crate) new_abs_qty: f64,
    pub(crate) filled_qty: f64,
    pub(crate) px_a: f64,
    pub(crate) px_b: f64,
    pub(crate) avail_reflects_fill: bool,
}

fn isolated_leg_remaining_pairs_and_consumed(
    max_pos_usd: f64,
    new_abs_qty: f64,
    filled_qty: f64,
    px: f64,
    lev: f64,
    fallback_slice_usd: f64,
    avail_reflects_fill: bool,
) -> (f64, f64) {
    let used_frac = if max_pos_usd > 0.0 && px > 0.0 {
        (new_abs_qty * px / max_pos_usd).min(1.0)
    } else {
        1.0
    };
    let remaining_pairs = (1.0 - used_frac).max(0.0);
    let consumed_this_fill_usd = if avail_reflects_fill {
        0.0
    } else if filled_qty > 0.0 && px > 0.0 {
        filled_qty * px / lev.max(1.0)
    } else {
        fallback_slice_usd
    };
    (remaining_pairs, consumed_this_fill_usd)
}

pub(crate) async fn top_up_isolated_legs_after_open(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    ctx: &IsolatedTopUpCtx<'_>,
) {
    let IsolatedTopUpCtx {
        side_a,
        side_b,
        new_abs_qty,
        filled_qty,
        px_a,
        px_b,
        avail_reflects_fill,
    } = *ctx;
    let max_pos_usd = inst.params.spread_max_pos_usd();
    let auto_lev = if inst.mode == "auto"
        || (inst.params.leverage_a == 0.0 && inst.params.leverage_b == 0.0)
    {
        auto_leverage_for_pair(deps, inst)
    } else {
        1.0
    };
    let lev_a = if inst.params.leverage_a >= 1.0 {
        inst.params.leverage_a
    } else {
        auto_lev
    };
    let lev_b = if inst.params.leverage_b >= 1.0 {
        inst.params.leverage_b
    } else {
        auto_lev
    };
    for (leg, side, px, lev) in [
        (&inst.leg_a, side_a, px_a, lev_a),
        (&inst.leg_b, side_b, px_b, lev_b),
    ] {
        let Some(adapter) = deps.exec.sync.adapter(&leg.account_id) else {
            continue;
        };
        if !adapter.is_isolated_symbol(&leg.symbol).await {
            continue;
        }
        let Some((raw_avail_usd, margin_key)) = crate::core::util::read_recover(&deps.exec.sync.live_map())
            .get(&leg.account_id)
            .and_then(|s| s.available_usd.map(|a| (a, crate::strategy::pool::effective_margin_key(s))))
        else {
            continue;
        };
        let avail_usd = (raw_avail_usd - deps.margin_res.reserved_for(&margin_key)).max(0.0);
        let (remaining_pairs, consumed_this_fill_usd) = isolated_leg_remaining_pairs_and_consumed(
            max_pos_usd,
            new_abs_qty,
            filled_qty,
            px,
            lev,
            inst.params.margin_per_leg_usd * inst.params.effective_order_slice_frac(),
            avail_reflects_fill,
        );
        let top_up = isolated_margin_top_up_usd(
            avail_usd,
            remaining_pairs,
            inst.params.margin_per_leg_usd,
            consumed_this_fill_usd,
        );
        if top_up < 1.0 {
            continue;
        }
        let is_buy = side == "buy";
        if let Err(e) = adapter
            .update_isolated_margin(&leg.symbol, is_buy, top_up)
            .await
        {
            log(
                deps,
                "warn",
                format!(
                    "[逐仓补保证金] 策略 {} {} 逐仓补足保证金 ${top_up:.2} 失败：{e}",
                    inst.display_tag(),
                    leg.symbol
                ),
            );
        } else {
            log(
                deps,
                "info",
                format!(
                    "[逐仓补保证金] 策略 {} {} 逐仓自动补足保证金 ${top_up:.2}（剩余可加 {remaining_pairs:.1} 组）",
                    inst.display_tag(),
                    leg.symbol
                ),
            );
        }
    }
}

pub(crate) fn skip(deps: &RunnerDeps, inst: &StrategyInstance, reason: &str) {
    let is_recording = reason.starts_with("预热 ") || reason.starts_with("录制中");
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    let entry = stats.entry(inst.id.clone()).or_default();
    entry.status_phase = Some(if is_recording { "recording" } else { "paused" }.to_string());
    if !is_recording {
        entry.status_note = Some(reason.to_string());
    }
    if entry.last_skip.as_deref() != Some(reason) {
        entry.last_skip = Some(reason.to_string());
        drop(stats);
        let tag = if is_recording { "[录制中]" } else { "[暂停]" };
        log(deps, "info", format!("{tag} 策略 {} 跳过本轮：{reason}", inst.display_tag()));
    }
}

pub(crate) fn clear_skip(deps: &RunnerDeps, inst: &StrategyInstance) {
    let prev = {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        stats.get_mut(&inst.id).and_then(|entry| {
            if matches!(entry.status_phase.as_deref(), Some("paused" | "recording")) {
                entry.status_phase = Some("monitoring".to_string());
            }
            entry.last_skip.take()
        })
    };
    if let Some(prev_reason) = prev {
        if !(prev_reason.starts_with("预热 ") || prev_reason.starts_with("录制中")) {
            log(
                deps,
                "info",
                format!(
                    "[监控中] 策略 {} 已恢复正常监控（此前：{prev_reason}）",
                    inst.display_tag()
                ),
            );
        }
    }
}

pub(crate) fn disable_instance(deps: &RunnerDeps, inst: &StrategyInstance, reason: &str) {
    if let Some(w) =
        super::residual_position_warn_with_db(&deps.db, &deps.exec.sync, &deps.exec.catalog, inst)
    {
        log(deps, "warn", w);
    }
    let disable_epoch = {
        let _ctl = strategy_control_lock();
        if let Err(e) = set_strategy_enabled(&deps.db, &inst.id, false) {
            drop(_ctl);
            log(
                deps,
                "error",
                format!("[策略停用失败] 策略 {} 停用失败（{}）：{e}", inst.display_tag(), reason),
            );
            return;
        }
        let epoch = bump_epoch_and_signal_cancel(&inst.id);
        invalidate_strategy_cache(&deps.db);
        epoch
    };
    if crate::commands::strategy::is_strategy_still_disabled(&deps.db, &inst.id, disable_epoch) {
        clear_dust_state(deps, &inst.id);
        clear_preempt_probes(deps, &inst.id);
        deps.exec
            .streams
            .release_all_for(&format!("strategy:{}", inst.id), "策略异常停用");
    }
    let exec_cancel = deps.exec.clone();
    let db_cancel = deps.db.clone();
    let id_cancel = inst.id.clone();
    let origin_cancel = format!("strategy:{}", inst.id);
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            let backoffs = [
                std::time::Duration::from_millis(500),
                std::time::Duration::from_millis(1500),
            ];
            let mut remaining = 0usize;
            for attempt in 0..3usize {
                if !crate::commands::strategy::is_strategy_still_disabled(
                    &db_cancel,
                    &id_cancel,
                    disable_epoch,
                ) {
                    return;
                }
                let _ = crate::commands::strategy::cancel_open_orders_for_origin(
                    &exec_cancel,
                    Some(&origin_cancel),
                )
                .await;
                remaining = crate::commands::strategy::count_open_orders_for_origin(
                    &exec_cancel,
                    Some(&origin_cancel),
                );
                if remaining == 0 {
                    if attempt == 0 {
                        let round_lock = strategy_round_lock(&id_cancel);
                        if round_lock.try_lock().is_err() {
                            let _round_guard = tokio::time::timeout(
                                std::time::Duration::from_secs(3),
                                round_lock.lock(),
                            )
                            .await
                            .ok();
                            if !crate::commands::strategy::is_strategy_still_disabled(
                                &db_cancel,
                                &id_cancel,
                                disable_epoch,
                            ) {
                                return;
                            }
                            let _ = crate::commands::strategy::cancel_open_orders_for_origin(
                                &exec_cancel,
                                Some(&origin_cancel),
                            )
                            .await;
                            remaining = crate::commands::strategy::count_open_orders_for_origin(
                                &exec_cancel,
                                Some(&origin_cancel),
                            );
                            if remaining == 0 {
                                return;
                            }
                        } else {
                            return;
                        }
                    } else {
                        return;
                    }
                }
                if let Some(delay) = backoffs.get(attempt) {
                    tokio::time::sleep(*delay).await;
                }
            }
            if remaining > 0 {
                exec_cancel.bus.log(
                    "warn",
                    "策略",
                    format!(
                        "[策略停用撤单未完成] 策略 {id_cancel} 自动撤单重试 3 次后仍有 {remaining} 笔活跃委托未撤完"
                    ),
                );
            }
        });
    }
    {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let entry = stats.entry(inst.id.clone()).or_default();
        entry.last_error = Some(reason.to_string());
    }
    log(deps, "error", format!("[策略异常停用] 策略 {} 已停用：{reason}", inst.display_tag()));
}

/// Manually flatten both legs of a strategy instance via the escalating
/// IOC rescue ladder (`reduce_only = true`), clearing any auto-mode lock
/// and saving a `StrategyRecord` with `close_reason = "manual_strategy_close"`.
pub async fn close_strategy_positions_with_rounds(
    exec: &ExecDeps,
    db: &DataEngine,
    strategy_id: &str,
    open_rounds: Option<&Arc<Mutex<HashMap<String, OpenRound>>>>,
) -> Result<String, String> {
    close_strategy_positions_with_context(exec, db, strategy_id, open_rounds, None, None, None).await
}

struct ClearCancelIfEnabledOnDrop<'a> {
    db: &'a DataEngine,
    strategy_id: &'a str,
}

impl Drop for ClearCancelIfEnabledOnDrop<'_> {
    fn drop(&mut self) {
        let _ctl = strategy_control_lock();
        let still_enabled = load_strategies(self.db)
            .ok()
            .and_then(|list| list.into_iter().find(|s| s.id == self.strategy_id))
            .map(|s| s.enabled)
            .unwrap_or(false);
        release_strategy_cancel_waiter(self.strategy_id, still_enabled);
    }
}

pub async fn close_strategy_positions_with_context(
    exec: &ExecDeps,
    db: &DataEngine,
    strategy_id: &str,
    open_rounds: Option<&Arc<Mutex<HashMap<String, OpenRound>>>>,
    rotation_cache: Option<&super::rotation::exec::RotationRuntimeCache>,
    post_close_cleanup: Option<Box<dyn FnOnce() + Send>>,
    pair_leases: Option<&super::arbiter::PairLeaseManager>,
) -> Result<String, String> {
    let _ = signal_strategy_cancel_with_epoch(strategy_id);
    let _cancel_guard = ClearCancelIfEnabledOnDrop {
        db,
        strategy_id,
    };
    let Some(_round_guard) = acquire_strategy_round_lock(
        strategy_id,
        &exec.bus,
        "手动平仓",
        Duration::from_secs(5),
    )
    .await
    else {
        return Err("策略正在执行当前轮次，请稍后重试手动平仓".to_string());
    };

    let list = load_strategies(db)?;
    let inst = list
        .into_iter()
        .find(|s| s.id == strategy_id)
        .ok_or_else(|| format!("策略不存在：{strategy_id}"))?;

    if let Some(leases) = pair_leases {
        if let super::arbiter::PairAccess::BlockedBySibling(lease) = leases.check_access(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            &inst.id,
        ) {
            return Err(format!(
                "无法平仓：当前账户对租约由同组{}（{}）持有，请对该策略执行平仓",
                super::arbiter::strategy_kind_label(&lease.owner_kind),
                lease.symbol
            ));
        }
    }

    let is_rotation = inst.kind == "rotation";
    let mut rot_state = if is_rotation {
        Some(super::rotation::store::load_rotation_state(db, strategy_id))
    } else {
        None
    };

    let mut leg_a_owned = inst.leg_a.clone();
    let mut leg_b_owned = inst.leg_b.clone();
    if is_rotation {
        let base_sym = rot_state
            .as_ref()
            .and_then(|s| s.active_symbol.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                inst.active_symbol
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            });
        // P0-4: Never fall back to bare `base_sym` (e.g. "BTC") when comparing
        // against venue-native symbols ("BTC-USD" / "io:BTC"). Resolve via
        // `MarketCatalog` and fail-closed on ambiguity or missing metadata.
        leg_a_owned.symbol = resolve_native_leg_symbol_fail_closed(
            &exec.catalog,
            &inst.leg_a.exchange_id,
            rot_state.as_ref().and_then(|s| s.leg_a_symbol.as_deref()),
            &inst.leg_a.symbol,
            base_sym,
            "A 腿",
        )?;
        leg_b_owned.symbol = resolve_native_leg_symbol_fail_closed(
            &exec.catalog,
            &inst.leg_b.exchange_id,
            rot_state.as_ref().and_then(|s| s.leg_b_symbol.as_deref()),
            &inst.leg_b.symbol,
            base_sym,
            "B 腿",
        )?;
    }
    let _ = crate::commands::strategy::cancel_open_orders_for_origin(
        exec,
        Some(&format!("strategy:{strategy_id}")),
    )
    .await;
    if !leg_a_owned.symbol.trim().is_empty() {
        let _ = crate::execution::cancel_open_orders_for_leg(
            exec,
            &leg_a_owned.account_id,
            &leg_a_owned.symbol,
        )
        .await;
    }
    if !leg_b_owned.symbol.trim().is_empty() {
        let _ = crate::execution::cancel_open_orders_for_leg(
            exec,
            &leg_b_owned.account_id,
            &leg_b_owned.symbol,
        )
        .await;
    }

    let leg_a = &leg_a_owned;
    let leg_b = &leg_b_owned;
    let base_slip = if is_rotation {
        inst.rotation_params
            .as_ref()
            .map(|p| p.order_slippage_bps)
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(10.0)
    } else {
        super::spread::hedge_slippage_bps(&inst)
    };

    let live_a = live_of(exec, &leg_a.account_id);
    let live_b = live_of(exec, &leg_b.account_id);
    let step_a = spec_for(exec, leg_a).map(|s| s.step_size).unwrap_or(0.0);
    let step_b = spec_for(exec, leg_b).map(|s| s.step_size).unwrap_or(0.0);

    let signed_from_slice = |positions: &[crate::core::types::LivePosition], sym: &str| -> f64 {
        positions
            .iter()
            .filter(|p| p.symbol.eq_ignore_ascii_case(sym))
            .map(|p| if p.side == "long" { p.qty } else { -p.qty })
            .sum()
    };
    let auth_pos = match (
        exec.sync.adapter(&leg_a.account_id),
        exec.sync.adapter(&leg_b.account_id),
    ) {
        (Some(adapter_a), Some(adapter_b)) => {
            crate::reconcile::fetch_pair_positions_authoritative(&adapter_a, &adapter_b).await
        }
        _ => None,
    };
    let Some((pa, pb, _)) = auth_pos else {
        return Err("查仓失败，请稍后重试手动平仓".to_string());
    };
    let (net_a, net_b) = (
        signed_from_slice(&pa, &leg_a.symbol),
        signed_from_slice(&pb, &leg_b.symbol),
    );

    let open_a = !crate::core::precision::is_order_flat(net_a, step_a);
    let open_b = !crate::core::precision::is_order_flat(net_b, step_b);
    if !open_a && !open_b {
        reset_post_close_state(exec, db, &inst, leg_a, leg_b, rot_state.as_ref(), rotation_cache).await;
        if let Some(map) = open_rounds {
            if let Some(removed) =
                crate::strategy::round_tracker::mutate_and_persist_open_rounds(
                    db,
                    map,
                    |rounds| rounds.remove(strategy_id),
                )
            {
                tracing::warn!(
                    strategy_id = %strategy_id,
                    symbol = %removed.symbol,
                    "[manual_close] cleared stale open_rounds entry while positions were already flat"
                );
            }
        }
        if let Some(cleanup) = post_close_cleanup {
            cleanup();
        }
        return Ok("当前无持仓需要平仓".to_string());
    }

    let (mark_a, upnl_a, entry_a) = leg_position_metrics(exec, &pa, &live_a, leg_a);
    let (mark_b, upnl_b, entry_b) = leg_position_metrics(exec, &pb, &live_b, leg_b);
    let origin = format!("strategy:{strategy_id}");

    let fut_a = async {
        if open_a {
            let side = if net_a > 0.0 { "buy" } else { "sell" };
            Some(
                rescue::rescue_orphan_with_base(
                    exec,
                    leg_a,
                    side,
                    net_a.abs(),
                    mark_a,
                    &origin,
                    base_slip,
                )
                .await,
            )
        } else {
            None
        }
    };
    let fut_b = async {
        if open_b {
            let side = if net_b > 0.0 { "buy" } else { "sell" };
            Some(
                rescue::rescue_orphan_with_base(
                    exec,
                    leg_b,
                    side,
                    net_b.abs(),
                    mark_b,
                    &origin,
                    base_slip,
                )
                .await,
            )
        } else {
            None
        }
    };
    let (ra, rb) = tokio::join!(fut_a, fut_b);

    let mut closed_legs = 0usize;
    let mut errors: Vec<String> = Vec::new();
    let mut notional_usd = 0.0_f64;
    let mut exit_fee_usd = 0.0_f64;
    let mut realized_pnl = 0.0_f64;
    let mut exit_px_a = mark_a;
    let mut exit_px_b = mark_b;
    let fee_rate_a = db
        .cached_account_fees(&leg_a.account_id)
        .map(|(_, t)| t / 100.0)
        .unwrap_or_else(|| inst.params.effective_fee_a() / 10_000.0);
    let fee_rate_b = db
        .cached_account_fees(&leg_b.account_id)
        .map(|(_, t)| t / 100.0)
        .unwrap_or_else(|| inst.params.effective_fee_b() / 10_000.0);

    let mut succeeded_leg: Option<(crate::strategy::round_tracker::ClosedLeg, f64, f64)> = None;
    let mut manual_close_cloids: Vec<String> = Vec::new();
    for (res, which, label, sym, mark, net, fee_rate, entry, upnl, exit_px_slot) in [
        (ra, crate::strategy::round_tracker::ClosedLeg::LegA, "A", &leg_a.symbol, mark_a, net_a, fee_rate_a, entry_a, upnl_a, &mut exit_px_a),
        (rb, crate::strategy::round_tracker::ClosedLeg::LegB, "B", &leg_b.symbol, mark_b, net_b, fee_rate_b, entry_b, upnl_b, &mut exit_px_b),
    ] {
        let Some(res) = res else { continue };
        match res {
            Ok(info) => {
                closed_legs += 1;
                if !info.client_order_id.is_empty()
                    && !manual_close_cloids.contains(&info.client_order_id)
                {
                    manual_close_cloids.push(info.client_order_id.clone());
                }
                let px = info
                    .average_fill_price
                    .filter(|p| p.is_finite() && *p > 0.0)
                    .or_else(|| info.price.filter(|p| p.is_finite() && *p > 0.0))
                    .unwrap_or(mark);
                *exit_px_slot = px;
                let qty = if info.filled_quantity.is_finite() && info.filled_quantity > 0.0 { info.filled_quantity } else { net.abs() };
                succeeded_leg = Some((which, px, qty));
                notional_usd += qty * px;
                exit_fee_usd += qty * px * fee_rate;
                realized_pnl += match (entry, info.average_fill_price.filter(|p| p.is_finite() && *p > 0.0)) {
                    (Some(ep), Some(fp)) => net.signum() * qty * (fp - ep),
                    _ => upnl,
                };
            }
            Err(e) => errors.push(format!("{label} 腿（{sym}）平仓失败：{e}")),
        }
    }

    if errors.is_empty() {
        reset_post_close_state(exec, db, &inst, leg_a, leg_b, rot_state.as_ref(), rotation_cache).await;
    }

    if !errors.is_empty() {
        // Persist the single succeeded leg's slice before returning Err so retrying
        // the failed leg settles only the remaining leg with zero PnL/fee loss or double-counting.
        if closed_legs == 1 {
            if is_rotation {
                if let Some(ref mut rs) = rot_state {
                    record_partial_rotation_manual_close_leg(
                        rs,
                        notional_usd,
                        exit_fee_usd,
                        realized_pnl,
                    );
                    for cid in &manual_close_cloids {
                        if !rs.close_cloids.contains(cid) {
                            rs.close_cloids.push(cid.clone());
                        }
                    }
                    if let Err(e) = super::rotation::store::save_rotation_state(
                        db,
                        strategy_id,
                        rs,
                        inst.record_only,
                        now_ms(),
                    ) {
                        tracing::warn!(
                            "[manual_close] save partial rotation_state failed for {strategy_id}: {e}"
                        );
                    }
                    if let Some(cache) = rotation_cache {
                        cache.evict(strategy_id);
                    }
                }
            } else if let (Some(map), Some((leg, exit_px, closed_qty))) =
                (open_rounds, succeeded_leg)
            {
                crate::strategy::round_tracker::record_partial_manual_close_leg(
                    crate::strategy::round_tracker::PartialManualCloseInput {
                        db,
                        open_rounds: map,
                        strategy_id: &inst.id,
                        leg,
                        exit_px,
                        closed_qty,
                        fee_rate_a,
                        fee_rate_b,
                    },
                );
            }
        }
        let msg = errors.join("；");
        exec.bus.log(
            "error",
            "策略",
            format!("[手动平仓] 策略 {} 失败：{msg}", inst.display_tag()),
        );
        return Err(msg);
    }

    let open_round: Option<OpenRound> = open_rounds.and_then(|map| {
        crate::strategy::round_tracker::mutate_and_persist_open_rounds(db, map, |rounds| {
            rounds.remove(strategy_id)
        })
    });

    if closed_legs > 0 {
        let now = now_ms();
        let has_prior_rot_tranche = is_rotation
            && rot_state
                .as_ref()
                .is_some_and(|s| s.closed_tranche_notional_usd > 0.0);
        let fallback_notional = manual_close_leg_notional(
            closed_legs,
            notional_usd,
            has_prior_rot_tranche,
        );
        let mut rot_settled_detail: Option<(f64, f64)> = None;
        let (opened_at, rec_symbol, rec_notional, rec_fee, net_pnl_usd) =
            if let Some(open) = open_round {
                let settled = open.settle_manual_close(crate::strategy::round_tracker::ManualCloseInput {
                    open_a,
                    open_b,
                    exit_px_a,
                    exit_px_b,
                    fee_rate_a,
                    fee_rate_b,
                    fallback_notional,
                    now,
                });
                (
                    settled.opened_at,
                    settled.symbol,
                    settled.notional_usd,
                    settled.total_fee_usd,
                    settled.net_pnl_usd,
                )
            } else if is_rotation {
                if let Some(ref mut rs) = rot_state {
                    let _ = super::rotation::exec::reconcile_real_funding_payments_with_sync(
                        &exec.sync,
                        &inst,
                        rs,
                        &leg_a.symbol,
                        &leg_b.symbol,
                    )
                    .await;
                }
                let fallback_sym = inst
                    .active_symbol
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(leg_a.symbol.as_str());
                let settled = super::rotation::state_machine::RotationState::settle_manual_close(
                    rot_state.as_ref(),
                    fallback_notional,
                    exit_fee_usd,
                    realized_pnl,
                    inst.created_at,
                    fallback_sym,
                    now,
                );
                let existing_close_cloids: &[String] = rot_state
                    .as_ref()
                    .map(|s| s.close_cloids.as_slice())
                    .unwrap_or(&[]);
                let recorded_entry_fee = rot_state
                    .as_ref()
                    .and_then(|s| s.entry_fee_usd)
                    .filter(|v| v.is_finite());
                let final_fee = resolve_rotation_manual_close_fee(ManualCloseFeeInput {
                    orders: &exec.orders,
                    origin: &origin,
                    existing_close_cloids,
                    manual_close_cloids: &manual_close_cloids,
                    closed_legs,
                    recorded_entry_fee,
                    opened_at: settled.opened_at,
                    now,
                    fallback_fee_usd: settled.fee_usd,
                });
                let final_net_pnl =
                    settled.price_pnl_usd + settled.accrued_funding_usd - final_fee;
                rot_settled_detail = Some((settled.price_pnl_usd, settled.accrued_funding_usd));
                (
                    settled.opened_at,
                    settled.symbol,
                    settled.notional_usd,
                    final_fee,
                    final_net_pnl,
                )
            } else {
                let symbol = inst
                    .active_symbol
                    .clone()
                    .unwrap_or_else(|| leg_a.symbol.clone());
                let entry_fee_est = (if open_a {
                    entry_a.unwrap_or(exit_px_a) * net_a.abs() * fee_rate_a
                } else {
                    0.0
                }) + (if open_b {
                    entry_b.unwrap_or(exit_px_b) * net_b.abs() * fee_rate_b
                } else {
                    0.0
                });
                let total_fee_est = entry_fee_est + exit_fee_usd;
                (
                    inst.created_at.min(now),
                    symbol,
                    fallback_notional,
                    total_fee_est,
                    realized_pnl - total_fee_est,
                )
            };
        let return_pct = if rec_notional > 0.0 {
            net_pnl_usd / rec_notional * 100.0
        } else {
            0.0
        };
        if is_rotation {
            let rot_plan = rot_state
                .as_ref()
                .and_then(|s| s.direction)
                .map(|d| d.label_cn())
                .unwrap_or("-");
            let (rot_price_pnl, rot_funding) = rot_settled_detail.unwrap_or_else(|| {
                let f = rot_state
                    .as_ref()
                    .map(|s| s.accrued_funding_usd)
                    .filter(|v| v.is_finite())
                    .unwrap_or(0.0);
                (realized_pnl, f)
            });
            super::rotation::accounting::finalize_and_record_rotation_close(
                db,
                &exec.bus,
                &inst,
                super::rotation::accounting::RotationCloseRecordInput {
                    symbol: &rec_symbol,
                    plan: rot_plan,
                    close_reason: "manual_strategy_close",
                    urgent: true,
                    opened_at_ms: Some(opened_at),
                    closed_at_ms: now,
                    notional_usd: rec_notional,
                    fee_cost: rec_fee,
                    realized_pnl: rot_price_pnl,
                    funding_pnl: rot_funding,
                    close_source: super::rotation::accounting::CloseSource::Manual,
                },
            );
        } else {
            let rec = StrategyRecord {
                id: uuid::Uuid::new_v4().to_string(),
                strategy_id: inst.id.clone(),
                strategy_kind: inst.kind.clone(),
                symbol: rec_symbol,
                exchange_a: leg_a.exchange_id.clone(),
                exchange_b: leg_b.exchange_id.clone(),
                opened_at,
                closed_at: now,
                notional_usd: rec_notional,
                fee_usd: rec_fee,
                net_pnl_usd,
                return_pct,
                close_reason: "manual_strategy_close".to_string(),
            };
            if let Err(e) = db.save_strategy_record(&rec) {
                tracing::error!("[strategy_record] failed to save manual close record for {}: {e}", inst.id);
                exec.bus.log("error", "策略", format!("[记录落库失败] 策略 {}：{e}", inst.display_tag()));
            }
        }
    }

    let summary = format!("已平仓 {closed_legs} 条腿");
    exec.bus.log(
        "info",
        "策略",
        format!("[手动平仓] 策略 {} 完成：{summary}", inst.display_tag()),
    );
    if let Some(cleanup) = post_close_cleanup {
        cleanup();
    }
    Ok(summary)
}


async fn reset_post_close_state(
    exec: &ExecDeps,
    db: &DataEngine,
    inst: &StrategyInstance,
    leg_a: &super::LegRef,
    leg_b: &super::LegRef,
    rot_state: Option<&super::rotation::state_machine::RotationState>,
    rotation_cache: Option<&super::rotation::exec::RotationRuntimeCache>,
) {
    for leg in [leg_a, leg_b] {
        if !leg.symbol.trim().is_empty() {
            let _ = crate::execution::cancel_open_orders_for_leg_with_protect(
                exec,
                &leg.account_id,
                &leg.symbol,
                true,
            )
            .await;
        }
    }
    if inst.kind == "rotation" {
        let idle = super::rotation::state_machine::RotationState {
            phase: super::rotation::state_machine::RotationPhase::Idle,
            cycle_count: rot_state.map(|s| s.cycle_count).unwrap_or(0),
            symbol_cooldowns: rot_state.map(|s| s.symbol_cooldowns.clone()).unwrap_or_default(),
            ..Default::default()
        };
        if let Err(e) = super::rotation::store::save_rotation_state(db, &inst.id, &idle, inst.record_only, now_ms()) {
            tracing::warn!("[manual_close] reset rotation_state failed for {}: {e}", inst.id);
            exec.bus.log("warn", "策略", format!("[手动平仓] 重置轮换状态失败：{e}"));
        }
        if let Some(cache) = rotation_cache {
            cache.evict(&inst.id);
        }
        if inst.active_symbol.is_some() {
            if let Err(e) = update_active_symbol(db, &inst.id, None, None, None) {
                tracing::warn!("[manual_close] clear active_symbol failed for {}: {e}", inst.id);
                exec.bus.log("warn", "策略", format!("[手动平仓] 清理活跃标的失败：{e}"));
            }
        }
        invalidate_strategy_cache(db);
    } else if inst.mode == "auto" && inst.active_symbol.is_some() {
        if let Err(e) = update_active_symbol(db, &inst.id, None, None, None) {
            tracing::warn!("[manual_close] clear active_symbol failed for {}: {e}", inst.id);
            exec.bus.log("warn", "策略", format!("[手动平仓] 清理自动模式活跃标的失败：{e}"));
        }
        invalidate_strategy_cache(db);
    }
}

fn leg_position_metrics(
    exec: &ExecDeps,
    auth: &[crate::core::types::LivePosition],
    live: &Option<crate::core::types::AccountLive>,
    leg: &super::LegRef,
) -> (f64, f64, Option<f64>) {
    let find_auth = auth.iter().find(|p| p.symbol.eq_ignore_ascii_case(&leg.symbol));
    let find_live = live
        .as_ref()
        .and_then(|l| l.positions.iter().find(|p| p.symbol.eq_ignore_ascii_case(&leg.symbol)));
    let mark = find_auth
        .map(|p| p.mark_price)
        .filter(|px| px.is_finite() && *px > 0.0)
        .unwrap_or_else(|| rescue::fallback_px_for(exec, live.as_ref(), &leg.exchange_id, &leg.symbol));
    let upnl = find_auth.or(find_live).map(|p| p.unrealized_pnl).unwrap_or(0.0);
    let entry = find_auth
        .map(|p| p.entry_price)
        .filter(|px| px.is_finite() && *px > 0.0)
        .or_else(|| find_live.map(|p| p.entry_price).filter(|px| px.is_finite() && *px > 0.0));
    (mark, upnl, entry)
}

/// P0-4: Resolve a venue-native symbol for manual close without ever falling back
/// to a bare `base_symbol` (e.g. "BTC") that could falsely compare flat against
/// native symbols ("BTC-USD" / "io:BTC"). Fails closed (`Err`) when unresolvable
/// or ambiguous in `MarketCatalog`.
fn resolve_native_leg_symbol_fail_closed(
    catalog: &crate::market::catalog::MarketCatalog,
    exchange_id: &str,
    persisted: Option<&str>,
    configured: &str,
    base_sym: Option<&str>,
    label: &str,
) -> Result<String, String> {
    if let Some(s) = persisted.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(s.to_string());
    }
    let cfg = configured.trim();
    if !cfg.is_empty() {
        let exchange_markets = catalog.list_exchange(exchange_id);
        let matches_base = exchange_markets.is_empty()
            || base_sym.is_none_or(|base| {
                exchange_markets.iter().any(|m| {
                    m.symbol.eq_ignore_ascii_case(cfg) && m.base_symbol.eq_ignore_ascii_case(base)
                })
            });
        if matches_base {
            return Ok(cfg.to_string());
        }
    }
    if let Some(base) = base_sym.map(str::trim).filter(|s| !s.is_empty()) {
        let matches: Vec<_> = catalog
            .list_exchange(exchange_id)
            .into_iter()
            .filter(|m| m.base_symbol.eq_ignore_ascii_case(base))
            .collect();
        if matches.len() == 1 {
            return Ok(matches[0].symbol.clone());
        }
        if let Some(exact) = matches.iter().find(|m| m.symbol.eq_ignore_ascii_case(base)) {
            return Ok(exact.symbol.clone());
        }
        return Err(format!(
            "{label} ({exchange_id}) 缺失原生交易对且无法从目录唯一解析 {base}，已拒绝按裸币名判空仓"
        ));
    }
    Err(format!(
        "{label} ({exchange_id}) 缺失原生交易对且无活跃标的，已拒绝手动平仓判定"
    ))
}

/// P1-4: Compute the per-close fallback notional so two-step manual close retries
/// never double-count the paired position notional (step 1 saves `0.5x`, step 2
/// contributes `0.5x`, summing to `1.0x`).
struct ManualCloseFeeInput<'a> {
    orders: &'a crate::store::orders::OrderStore,
    origin: &'a str,
    existing_close_cloids: &'a [String],
    manual_close_cloids: &'a [String],
    closed_legs: usize,
    recorded_entry_fee: Option<f64>,
    opened_at: i64,
    now: i64,
    fallback_fee_usd: f64,
}

fn resolve_rotation_manual_close_fee(input: ManualCloseFeeInput<'_>) -> f64 {
    // Only restrict fee aggregation to explicit close cloids when every newly
    // closed manual leg yielded a cloid; otherwise a stale partial-close list
    // would silently drop the manual-close exit fees.
    let combined_cloids: Option<Vec<String>> = if input.manual_close_cloids.len() >= input.closed_legs
        && (!input.existing_close_cloids.is_empty() || !input.manual_close_cloids.is_empty())
    {
        let mut merged: Vec<String> = input.existing_close_cloids.to_vec();
        for cid in input.manual_close_cloids {
            if !cid.is_empty() && !merged.contains(cid) {
                merged.push(cid.clone());
            }
        }
        (!merged.is_empty()).then_some(merged)
    } else {
        None
    };

    if let Some(cloids) = combined_cloids {
        input
            .orders
            .sum_real_fill_fees_usd_for_orders(
                input.origin,
                &cloids,
                &[":orphan", ":reconcile"],
                input.opened_at,
                input.now,
                2,
            )
            .map(|real_exit_fee| match input.recorded_entry_fee {
                Some(ef) => ef + real_exit_fee,
                None => real_exit_fee * 2.0,
            })
            .unwrap_or(input.fallback_fee_usd)
    } else {
        input
            .orders
            .sum_real_fill_fees_usd_for_orders(
                input.origin,
                &[],
                &[":orphan", ":reconcile"],
                input.opened_at,
                input.now,
                2,
            )
            .unwrap_or(input.fallback_fee_usd)
    }
}

/// Persist a single succeeded leg from a partially failed rotation manual close into
/// `closed_tranche_*`, including its proportional share of `entry_fee_usd` so a retry
/// closing the remaining leg conserves 100% of entry + exit fees in `settle_manual_close`.
pub fn record_partial_rotation_manual_close_leg(
    rs: &mut super::rotation::state_machine::RotationState,
    leg_notional_usd: f64,
    exit_fee_usd: f64,
    realized_pnl: f64,
) {
    let pre_tranche_notional = if rs.closed_tranche_notional_usd.is_finite()
        && rs.closed_tranche_notional_usd > 0.0
    {
        rs.closed_tranche_notional_usd
    } else {
        0.0
    };
    let leg_notional_share = if leg_notional_usd.is_finite() && leg_notional_usd > 0.0 {
        // Each leg contributes half of the paired position notional (matching
        // `closed_legs == 2 => notional_usd * 0.5`).
        leg_notional_usd * 0.5
    } else {
        0.0
    };
    if leg_notional_share > 0.0 {
        rs.closed_tranche_notional_usd += leg_notional_share;
    }
    let mut tranche_fee_add = if exit_fee_usd.is_finite() && exit_fee_usd > 0.0 {
        exit_fee_usd
    } else {
        0.0
    };
    if let Some(ef) = rs.entry_fee_usd.filter(|v| v.is_finite() && *v >= 0.0) {
        if ef > 0.0 {
            let est_total_notional = pre_tranche_notional + leg_notional_usd;
            let entry_share = if leg_notional_share > 0.0 && est_total_notional > 0.0 {
                ef * (leg_notional_share / est_total_notional).clamp(0.0, 1.0)
            } else {
                ef * 0.5
            };
            tranche_fee_add += entry_share;
        }
    } else if exit_fee_usd.is_finite() && exit_fee_usd > 0.0 {
        // Mirror `settle_manual_close` (`None => exit_fee_usd * 2.0`) so a 2-step
        // manual close without recorded `entry_fee_usd` does not drop Leg A's entry fee.
        tranche_fee_add += exit_fee_usd;
    }
    if tranche_fee_add > 0.0 {
        rs.closed_tranche_fee_usd += tranche_fee_add;
    }
    if realized_pnl.is_finite() {
        rs.closed_tranche_pnl_usd += realized_pnl;
    }
}

fn manual_close_leg_notional(
    closed_legs: usize,
    notional_usd: f64,
    has_prior_tranche: bool,
) -> f64 {
    if closed_legs == 2 || (closed_legs == 1 && has_prior_tranche) {
        notional_usd * 0.5
    } else {
        notional_usd
    }
}

/// One deterministic round over all enabled strategy instances (used by tests).
#[cfg(test)]
pub async fn run_round(deps: &RunnerDeps, now: i64) {
    use futures_util::future::join_all;
    if deps.shutdown.is_stopping() {
        return;
    }
    let instances = match cached_strategies(&deps.db) {
        Ok(v) => v,
        Err(e) => {
            log(deps, "error", format!("[策略配置异常] 策略配置读取失败：{e}"));
            return;
        }
    };
    let enabled: Vec<StrategyInstance> = instances
        .into_iter()
        .filter(|s| s.enabled && (s.kind == "spread" || s.kind == "rotation"))
        .collect();
    join_all(enabled.into_iter().map(|inst| async move {
        let Some(_inflight) = deps.shutdown.enter() else {
            return;
        };
        let master_on = super::pairs::is_master_enabled_for_instance(&deps.db, &inst);
        if inst.kind == "rotation" {
            super::rotation::tick_rotation_strategy(deps, &deps.rotation_cache, &inst, master_on).await;
            return;
        }
        let mut base = inst.clone();
        if !master_on {
            base.params.close_only = true;
        }
        apply_account_fees(&deps.db, &mut base);
        super::spread::run_tick(deps, &base, now, false, master_on).await;
    }))
    .await;
}

#[cfg(test)]
mod cache_tests {
    use super::*;
    use crate::strategy::testkit;

    #[test]
    fn strategy_cache_generation_guard_prevents_stale_read_poisoning() {
        let env = testkit::pair_env(1_000, testkit::input());
        let db = &env.db;
        let id = env.instance.id.clone();

        // Warm cache with initial enabled=true state.
        invalidate_strategy_cache(db);
        let initial = cached_strategies(db).expect("initial load");
        assert!(initial.iter().any(|s| s.id == id && s.enabled));

        // Simulate concurrent invalidation between a reader capturing `read_gen` and writing back.
        invalidate_strategy_cache(db);
        let stale_gen = {
            let map = crate::core::util::read_recover(strategy_cache());
            map.get(&db.paths.db_path).map(|(g, _)| *g).unwrap_or(0)
        };
        let stale_snapshot = initial.clone();

        // Writer mutates SQLite (enabled=false) and bumps cache generation.
        set_strategy_enabled(db, &id, false).expect("disable in db");
        invalidate_strategy_cache(db);

        // Stale reader attempts generation-guarded writeback using `stale_gen`.
        {
            let mut map = crate::core::util::write_recover(strategy_cache());
            let entry = map.entry(db.paths.db_path.clone()).or_insert((0, None));
            if entry.0 == stale_gen {
                entry.1 = Some(stale_snapshot);
            }
            assert!(
                entry.1.is_none(),
                "stale reader must not populate cache after concurrent invalidation"
            );
        }

        // Subsequent read must observe the fresh disabled state from SQLite.
        let fresh = cached_strategies(db).expect("fresh load");
        assert!(fresh.iter().any(|s| s.id == id && !s.enabled));
    }

    #[tokio::test]
    async fn close_rotation_positions_preserves_venue_native_leg_symbol() {
        let (db, _dir) = testkit::temp_db();
        let now = 1_700_000_000_000_i64;
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let fake_a = Arc::new(testkit::FakeStrategyAdapter::new("hyperliquid"));
        let fake_b = Arc::new(testkit::FakeStrategyAdapter::new("entropy"));
        db.insert_account(&testkit::account_row("acc-a", "hyperliquid"))
            .expect("insert acc-a");
        db.insert_account(&testkit::account_row("acc-b", "entropy"))
            .expect("insert acc-b");
        sync.insert("acc-a".to_string(), fake_a.clone());
        sync.insert("acc-b".to_string(), fake_b.clone());
        testkit::seed_instrument(&db, "hyperliquid", "BTC-USD", now);
        testkit::seed_instrument(&db, "entropy", "io:BTC", now);

        let saved = crate::strategy::save_rotation_strategy(
            &db,
            &sync,
            crate::strategy::rotation::SaveRotationStrategyInput {
                id: None,
            pair_id: None,
                leg_a: crate::strategy::LegRef {
                    account_id: "acc-a".to_string(),
                    exchange_id: "hyperliquid".to_string(),
                    symbol: String::new(),
                },
                leg_b: crate::strategy::LegRef {
                    account_id: "acc-b".to_string(),
                    exchange_id: "entropy".to_string(),
                    symbol: String::new(),
                },
                params: crate::strategy::rotation::RotationParams::default(),
                enabled: true,
                record_only: false,
            },
        )
        .expect("save rotation strategy");
        let strategy_id = saved.instance.id.clone();
        assert!(saved.instance.leg_a.symbol.is_empty());

        let rot_state = crate::strategy::rotation::state_machine::RotationState {
            phase: crate::strategy::rotation::state_machine::RotationPhase::Holding,
            active_symbol: Some("BTC".to_string()),
            leg_a_symbol: Some("BTC-USD".to_string()),
            leg_b_symbol: Some("io:BTC".to_string()),
            ..Default::default()
        };
        crate::strategy::rotation::store::save_rotation_state(
            &db,
            &strategy_id,
            &rot_state,
            false,
            now,
        )
        .expect("save rotation state");

        let pos_a = crate::core::types::LivePosition {
            symbol: "BTC-USD".to_string(),
            side: "long".to_string(),
            qty: 0.05,
            entry_price: 90_000.0,
            mark_price: 90_000.0,
            unrealized_pnl: 0.0,
            liquidation_price: None,
            margin_used: None,
            is_isolated: None,
            leverage: None,
            cum_funding_usd: None,
        };
        fake_a
            .fill_fraction
            .lock()
            .expect("fill_fraction lock")
            .insert("acc-a".to_string(), 1.0);
        *fake_a.rest_positions.lock().expect("rest_positions a") = Some(Ok(vec![pos_a.clone()]));
        *fake_b.rest_positions.lock().expect("rest_positions b") = Some(Ok(vec![]));

        let bus = crate::bus::EventBus::new(16);
        let catalog = Arc::new(crate::market::catalog::MarketCatalog::with_db(
            bus.clone(),
            db.clone(),
        ));
        let streams = Arc::new(crate::data_engine::realtime::RealtimeEngine::new(
            bus.clone(),
            catalog.clone(),
            None,
        ));
        {
            let map = sync.live_map();
            let mut m = map.write().expect("live_map write");
            m.insert(
                "acc-a".to_string(),
                testkit::live_account("acc-a", "hyperliquid", vec![pos_a], now),
            );
            m.insert(
                "acc-b".to_string(),
                testkit::live_account("acc-b", "entropy", vec![], now),
            );
        }
        streams.inject_book(
            &("hyperliquid".to_string(), "BTC-USD".to_string()),
            testkit::order_book(
                "hyperliquid",
                "BTC-USD",
                &[(90_000.0, 1.0)],
                &[(90_010.0, 1.0)],
                now,
            ),
        );

        let exec = ExecDeps {
            orders: Arc::new(crate::store::orders::OrderStore::new()),
            sync,
            streams,
            catalog,
            bus,
        };
        let cache = crate::strategy::rotation::exec::RotationRuntimeCache::new();
        let summary = close_strategy_positions_with_context(
            &exec,
            &db,
            &strategy_id,
            None,
            Some(&cache),
            None,
            None,
        )
        .await
        .expect("manual close should flatten BTC-USD position");

        assert!(
            summary.contains("已平仓 1 条腿"),
            "must close leg A instead of falsely reporting flat; got: {summary}"
        );
        let placed = fake_a.placed.lock().expect("placed lock").clone();
        assert!(!placed.is_empty(), "expected reduce-only close order on leg A");
        assert_eq!(placed[0].symbol, "BTC-USD");
        assert_eq!(placed[0].side, "sell");
        assert!(placed[0].reduce_only);
        assert_eq!(
            crate::strategy::rotation::store::load_rotation_state(&db, &strategy_id).phase,
            crate::strategy::rotation::state_machine::RotationPhase::Idle
        );
        assert!(remove_strategy_round_lock(&strategy_id));
    }

    #[tokio::test]
    async fn close_strategy_positions_cancels_protective_tpsl_orders_when_flat_and_after_flatten() {
        let now = now_ms();
        let (db, _dir) = testkit::temp_db();
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let fake_a = Arc::new(testkit::FakeStrategyAdapter::new("hyperliquid"));
        let fake_b = Arc::new(testkit::FakeStrategyAdapter::new("entropy"));
        db.insert_account(&testkit::account_row("acc-a", "hyperliquid"))
            .expect("insert acc-a");
        db.insert_account(&testkit::account_row("acc-b", "entropy"))
            .expect("insert acc-b");
        sync.insert("acc-a".to_string(), fake_a.clone());
        sync.insert("acc-b".to_string(), fake_b.clone());

        let saved = crate::strategy::save_rotation_strategy(
            &db,
            &sync,
            crate::strategy::rotation::SaveRotationStrategyInput {
                id: None,
            pair_id: None,
                leg_a: crate::strategy::LegRef {
                    account_id: "acc-a".to_string(),
                    exchange_id: "hyperliquid".to_string(),
                    symbol: String::new(),
                },
                leg_b: crate::strategy::LegRef {
                    account_id: "acc-b".to_string(),
                    exchange_id: "entropy".to_string(),
                    symbol: String::new(),
                },
                params: crate::strategy::rotation::RotationParams::default(),
                enabled: true,
                record_only: false,
            },
        )
        .expect("save rotation strategy");
        let strategy_id = saved.instance.id.clone();
        let rot_state = crate::strategy::rotation::state_machine::RotationState {
            phase: crate::strategy::rotation::state_machine::RotationPhase::Holding,
            active_symbol: Some("BTC".to_string()),
            leg_a_symbol: Some("BTC-USD".to_string()),
            leg_b_symbol: Some("io:BTC".to_string()),
            ..Default::default()
        };
        crate::strategy::rotation::store::save_rotation_state(
            &db,
            &strategy_id,
            &rot_state,
            false,
            now,
        )
        .expect("save rotation state");

        *fake_a.rest_positions.lock().expect("rest_positions a") = Some(Ok(vec![]));
        *fake_b.rest_positions.lock().expect("rest_positions b") = Some(Ok(vec![]));
        {
            let map = sync.live_map();
            let mut m = map.write().expect("live_map write");
            m.insert(
                "acc-a".to_string(),
                testkit::live_account("acc-a", "hyperliquid", vec![], now),
            );
            m.insert(
                "acc-b".to_string(),
                testkit::live_account("acc-b", "entropy", vec![], now),
            );
        }

        let orders = Arc::new(crate::store::orders::OrderStore::new());
        let mk_protect = |cid: &str, acc: &str, ex: &str, sym: &str, tpsl: &str| {
            crate::core::types::OrderInfo {
                order_id: format!("oid-{cid}"),
                client_order_id: cid.to_string(),
                account_id: acc.to_string(),
                exchange_id: ex.to_string(),
                symbol: sym.to_string(),
                side: "sell".to_string(),
                order_type: "limit".to_string(),
                quantity: 0.05,
                price: Some(85_000.0),
                filled_quantity: 0.0,
                remaining_quantity: 0.05,
                average_fill_price: None,
                status: crate::core::types::OrderStatus::Open,
                reduce_only: true,
                trigger_px: Some(85_000.0),
                tpsl: Some(tpsl.to_string()),
                is_position_tpsl: true,
                error: None,
                created_at: now,
                updated_at: now,
                origin: format!("protect:{strategy_id}:{tpsl}"),
            }
        };
        orders.insert(mk_protect("p-a", "acc-a", "hyperliquid", "BTC-USD", "sl"));
        orders.insert(mk_protect("p-b", "acc-b", "entropy", "io:BTC", "tp"));

        let bus = crate::bus::EventBus::new(16);
        let catalog = Arc::new(crate::market::catalog::MarketCatalog::with_db(
            bus.clone(),
            db.clone(),
        ));
        let streams = Arc::new(crate::data_engine::realtime::RealtimeEngine::new(
            bus.clone(),
            catalog.clone(),
            None,
        ));
        let exec = ExecDeps {
            orders: orders.clone(),
            sync,
            streams,
            catalog,
            bus,
        };
        let cache = crate::strategy::rotation::exec::RotationRuntimeCache::new();
        let summary = close_strategy_positions_with_context(
            &exec,
            &db,
            &strategy_id,
            None,
            Some(&cache),
            None,
            None,
        )
        .await
        .expect("manual close on flat rotation strategy should succeed");
        assert!(summary.contains("无持仓"), "got: {summary}");
        let cancels_a = fake_a.cancels.lock().expect("cancels a").clone();
        let cancels_b = fake_b.cancels.lock().expect("cancels b").clone();
        assert!(
            cancels_a.iter().any(|(id, sym)| id == "p-a" && sym == "BTC-USD"),
            "protective SL order on leg A must be canceled; got {cancels_a:?}"
        );
        assert!(
            cancels_b.iter().any(|(id, sym)| id == "p-b" && sym == "io:BTC"),
            "protective TP order on leg B must be canceled; got {cancels_b:?}"
        );
        assert!(remove_strategy_round_lock(&strategy_id));
    }

    #[test]
    fn clear_cancel_if_enabled_on_drop_respects_control_epoch_and_db_state() {
        let env = testkit::pair_env(1000, testkit::input());
        let id = env.instance.id.clone();
        let flag = get_or_create_cancel_flag(&id);

        // Case 1: DB enabled and last waiter exits => Drop clears cancel flag.
        let _ = signal_strategy_cancel_with_epoch(&id);
        {
            let _guard = super::ClearCancelIfEnabledOnDrop {
                db: &env.db,
                strategy_id: &id,
            };
        }
        assert!(
            !flag.load(std::sync::atomic::Ordering::Acquire),
            "guard must clear cancel flag when DB enabled and last waiter drops"
        );

        // Case 2: concurrent disable -> enable while waiter is held => enable keeps
        // cancel=true while waiter > 0; dropping the waiter clears cancel=false (no stuck canceled).
        let _ = signal_strategy_cancel_with_epoch(&id);
        {
            let _guard = super::ClearCancelIfEnabledOnDrop {
                db: &env.db,
                strategy_id: &id,
            };
            {
                let _ctl = strategy_control_lock();
                set_strategy_enabled(&env.db, &id, false).expect("disable in db");
                bump_epoch_and_signal_cancel(&id);
            }
            {
                let _ctl = strategy_control_lock();
                set_strategy_enabled(&env.db, &id, true).expect("re-enable in db");
                bump_epoch_and_clear_cancel(&id);
            }
            assert!(
                flag.load(std::sync::atomic::Ordering::Acquire),
                "re-enable must NOT clear cancel flag while a cancel waiter is still held"
            );
        }
        assert!(
            !flag.load(std::sync::atomic::Ordering::Acquire),
            "dropping last waiter after disable->enable must clear cancel flag (no stuck canceled)"
        );

        // Case 3: DB concurrently disabled => Drop must NOT clear cancel flag.
        let _ = signal_strategy_cancel_with_epoch(&id);
        set_strategy_enabled(&env.db, &id, false).expect("disable in db");
        {
            let _guard = super::ClearCancelIfEnabledOnDrop {
                db: &env.db,
                strategy_id: &id,
            };
        }
        assert!(
            flag.load(std::sync::atomic::Ordering::Acquire),
            "guard must NOT clear cancel flag when SQLite reports enabled == false"
        );

        clear_strategy_control_epoch(&id);
        let _ = remove_strategy_round_lock(&id);
    }

    #[test]
    fn concurrent_cancel_waiters_only_clear_on_last_exit() {
        let env = testkit::pair_env(1000, testkit::input());
        let id = env.instance.id.clone();
        let flag = get_or_create_cancel_flag(&id);

        let e1 = signal_strategy_cancel_with_epoch(&id);
        let g1 = super::ClearCancelIfEnabledOnDrop {
            db: &env.db,
            strategy_id: &id,
        };
        let e2 = signal_strategy_cancel_with_epoch(&id);
        let g2 = super::ClearCancelIfEnabledOnDrop {
            db: &env.db,
            strategy_id: &id,
        };
        assert_eq!(e1, e2);
        assert!(flag.load(std::sync::atomic::Ordering::Acquire));

        // First waiter exits: cancel MUST remain true because g2 is still active.
        drop(g1);
        assert!(
            flag.load(std::sync::atomic::Ordering::Acquire),
            "first waiter exit must NOT clear cancel flag while second waiter is held"
        );

        // Second (last) waiter exits with DB enabled: cancel MUST now clear.
        drop(g2);
        assert!(
            !flag.load(std::sync::atomic::Ordering::Acquire),
            "last waiter exit must clear cancel flag when DB enabled"
        );

        clear_strategy_control_epoch(&id);
        let _ = remove_strategy_round_lock(&id);
    }

    #[test]
    fn signal_and_clear_cancel_with_epoch_are_atomic() {
        let id = format!("test-atomic-ctrl-{}", uuid::Uuid::new_v4());
        let flag = get_or_create_cancel_flag(&id);
        assert!(!flag.load(std::sync::atomic::Ordering::Acquire));

        let e0 = signal_strategy_cancel_with_epoch(&id);
        assert_eq!(e0, 0);
        assert!(flag.load(std::sync::atomic::Ordering::Acquire));

        // Wrong epoch must not clear cancel flag.
        assert!(!clear_strategy_cancel_if_epoch(&id, e0.wrapping_add(1)));
        assert!(flag.load(std::sync::atomic::Ordering::Acquire));

        // Releasing waiter with allow_clear=true clears cancel flag when last waiter exits.
        assert!(release_strategy_cancel_waiter(&id, true));
        assert!(!flag.load(std::sync::atomic::Ordering::Acquire));

        // bump_epoch_and_signal_cancel advances epoch strictly and sets cancel=true.
        let e1 = bump_epoch_and_signal_cancel(&id);
        assert!(e1 > e0);
        assert_eq!(strategy_control_epoch(&id), e1);
        assert!(flag.load(std::sync::atomic::Ordering::Acquire));

        // Stale epoch e0 must not clear after bump.
        assert!(!clear_strategy_cancel_if_epoch(&id, e0));
        assert!(flag.load(std::sync::atomic::Ordering::Acquire));

        // bump_epoch_and_clear_cancel advances epoch strictly and sets cancel=false when waiters==0.
        let e2 = bump_epoch_and_clear_cancel(&id);
        assert!(e2 > e1);
        assert_eq!(strategy_control_epoch(&id), e2);
        assert!(!flag.load(std::sync::atomic::Ordering::Acquire));

        // Re-signal returns e2 atomically and keeps cancel=true while waiter is held.
        let e2_sig = signal_strategy_cancel_with_epoch(&id);
        assert_eq!(e2_sig, e2);
        assert!(flag.load(std::sync::atomic::Ordering::Acquire));
        let e3 = bump_epoch_and_clear_cancel(&id);
        assert!(e3 > e2);
        assert!(
            flag.load(std::sync::atomic::Ordering::Acquire),
            "bump_epoch_and_clear_cancel must keep cancel=true while waiter is held"
        );
        assert!(release_strategy_cancel_waiter(&id, true));
        assert!(!flag.load(std::sync::atomic::Ordering::Acquire));

        clear_strategy_control_epoch(&id);
        let _ = remove_strategy_round_lock(&id);
    }

    #[test]
    fn resolve_native_leg_symbol_fail_closed_blocks_bare_fallback() {
        use crate::bus::EventBus;
        use crate::core::market::Instrument;
        use crate::data_engine::DataEngine;
        use crate::market::catalog::MarketCatalog;
        use crate::portable::PortablePaths;
        use std::sync::Arc;

        let root = std::env::temp_dir().join(format!(
            "deun_rt_sym_test_{}",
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
        let engine = Arc::new(DataEngine::open(paths).expect("open temp db"));
        let empty_catalog = MarketCatalog::with_db(EventBus::new(16), Arc::clone(&engine));

        // Empty catalog with missing leg_*_symbol -> MUST fail closed (Err), never return bare "BTC".
        let err = resolve_native_leg_symbol_fail_closed(
            &empty_catalog,
            "venue-x",
            None,
            "",
            Some("BTC"),
            "A 腿",
        );
        assert!(err.is_err(), "unresolvable symbol must fail closed");

        // Cold-start empty catalog with non-empty configured symbol -> trust configured symbol.
        let cold_cfg = resolve_native_leg_symbol_fail_closed(
            &empty_catalog,
            "venue-x",
            None,
            "BTC-USD",
            Some("BTC"),
            "A 腿",
        )
        .expect("configured symbol allowed on empty cold-start catalog");
        assert_eq!(cold_cfg, "BTC-USD");

        // Persisted native symbol always wins.
        let persisted = resolve_native_leg_symbol_fail_closed(
            &empty_catalog,
            "venue-x",
            Some("BTC-USD"),
            "",
            Some("BTC"),
            "A 腿",
        )
        .expect("persisted native symbol");
        assert_eq!(persisted, "BTC-USD");

        // Unique catalog match resolves to venue-native symbol.
        engine
            .replace_instruments(
                "venue-x",
                &[Instrument {
                    exchange_id: "venue-x".into(),
                    symbol: "BTC-USD".into(),
                    tick_size: Some(0.1),
                    step_size: Some(0.001),
                    min_notional: Some(10.0),
                    max_leverage: Some(20.0),
                    maintenance_margin_fraction: None,
                    funding_interval_h: Some(1.0),
                    settlement_currency: "USD".into(),
                    market_id: None,
                    status: "trading".into(),
                    updated_at: 1_000,
                }],
            )
            .expect("seed venue-x instrument");
        let catalog = MarketCatalog::with_db(EventBus::new(16), engine);
        let resolved = resolve_native_leg_symbol_fail_closed(
            &catalog,
            "venue-x",
            None,
            "",
            Some("BTC"),
            "A 腿",
        )
        .expect("unique catalog native symbol");
        assert_eq!(resolved, "BTC-USD");
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn manual_close_leg_notional_prevents_two_step_double_count() {
        // Both legs closed together: 1000 + 1000 = 2000 -> 1000.0.
        assert!((manual_close_leg_notional(2, 2_000.0, false) - 1_000.0).abs() < 1e-9);
        // Single leg closed with no prior tranche (e.g. one-sided residual): stays 1000.0.
        assert!((manual_close_leg_notional(1, 1_000.0, false) - 1_000.0).abs() < 1e-9);
        // Two-step retry: step 1 saved 0.5 * 1000 = 500, step 2 returns 0.5 * 1000 = 500 -> sum = 1000.0.
        let step1_saved = 1_000.0 * 0.5;
        let step2_fallback = manual_close_leg_notional(1, 1_000.0, true);
        assert!((step1_saved + step2_fallback - 1_000.0).abs() < 1e-9);
    }

    #[test]
    fn isolated_leg_top_up_calc_uses_per_leg_px_and_skips_double_deduct_when_avail_reflects_fill() {
        let max_pos_usd = 10_000.0;
        let new_abs_qty = 0.05;
        let filled_qty = 0.05;
        let px_a = 80_000.0; // notional 4,000 => used 0.4, remaining 0.6
        let px_b = 120_000.0; // notional 6,000 => used 0.6, remaining 0.4
        let lev = 10.0;
        let margin_per_leg = 1_000.0;
        let slice_frac = 0.5;

        let (rem_a_reflected, cons_a_reflected) = isolated_leg_remaining_pairs_and_consumed(
            max_pos_usd,
            new_abs_qty,
            filled_qty,
            px_a,
            lev,
            (margin_per_leg) * (slice_frac),
            true,
        );
        let (rem_b_reflected, cons_b_reflected) = isolated_leg_remaining_pairs_and_consumed(
            max_pos_usd,
            new_abs_qty,
            filled_qty,
            px_b,
            lev,
            (margin_per_leg) * (slice_frac),
            true,
        );
        assert!((rem_a_reflected - 0.6).abs() < 1e-12);
        assert!((rem_b_reflected - 0.4).abs() < 1e-12);
        assert_eq!(cons_a_reflected, 0.0);
        assert_eq!(cons_b_reflected, 0.0);

        let (rem_b_stale, cons_b_stale) = isolated_leg_remaining_pairs_and_consumed(
            max_pos_usd,
            new_abs_qty,
            filled_qty,
            px_b,
            lev,
            (margin_per_leg) * (slice_frac),
            false,
        );
        assert!((rem_b_stale - 0.4).abs() < 1e-12);
        assert!((cons_b_stale - 600.0).abs() < 1e-12);
    }

    #[test]
    fn manual_close_fee_includes_manual_cloids_alongside_prior_partial_close_cloids() {
        use crate::core::types::{OrderInfo, OrderStatus, TradeInfo};
        use crate::store::orders::OrderStore;

        let orders = OrderStore::new();
        let origin = "strategy:rot-1";
        let mk_order = |cid: &str, qty: f64| OrderInfo {
            account_id: "acc-1".to_string(),
            exchange_id: "hyperliquid".to_string(),
            client_order_id: cid.to_string(),
            order_id: format!("oid-{cid}"),
            symbol: "BTC".to_string(),
            side: "sell".to_string(),
            order_type: "market".to_string(),
            price: Some(100.0),
            quantity: qty,
            filled_quantity: qty,
            remaining_quantity: 0.0,
            average_fill_price: Some(100.0),
            status: OrderStatus::Filled,
            reduce_only: true,
            created_at: 1_000,
            updated_at: 2_000,
            origin: origin.to_string(),
            error: None,
            trigger_px: None,
            tpsl: None,
            is_position_tpsl: false,
        };
        let mk_fill = |tid: &str, cid: &str, qty: f64, fee: f64, ts: i64| TradeInfo {
            trade_id: tid.to_string(),
            order_id: format!("oid-{cid}"),
            client_order_id: cid.to_string(),
            account_id: "acc-1".to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            side: "sell".to_string(),
            price: 100.0,
            quantity: qty,
            fee: Some(fee),
            fee_currency: Some("USDC".to_string()),
            timestamp: ts,
        };

        // Prior partial close (10%) had 2 fills totaling $0.50 fee.
        orders.apply_query(&mk_order("partial-1", 1.0));
        orders.append_fills(
            "partial-1",
            vec![
                mk_fill("t1", "partial-1", 0.5, 0.25, 1_500),
                mk_fill("t2", "partial-1", 0.5, 0.25, 1_600),
            ],
        );
        // Manual close (90%) submitted two legs totaling $4.50 fee.
        orders.apply_query(&mk_order("manual-a", 4.5));
        orders.apply_query(&mk_order("manual-b", 4.5));
        orders.append_fills("manual-a", vec![mk_fill("t3", "manual-a", 4.5, 2.25, 1_800)]);
        orders.append_fills("manual-b", vec![mk_fill("t4", "manual-b", 4.5, 2.25, 1_900)]);

        let fee = resolve_rotation_manual_close_fee(ManualCloseFeeInput {
            orders: &orders,
            origin,
            existing_close_cloids: &["partial-1".to_string()],
            manual_close_cloids: &["manual-a".to_string(), "manual-b".to_string()],
            closed_legs: 2,
            recorded_entry_fee: Some(5.0),
            opened_at: 1_000,
            now: 2_500,
            fallback_fee_usd: 99.0,
        });
        // entry (5.0) + partial (0.50) + manual (4.50) = 10.00 (not 5.50!)
        assert!((fee - 10.0).abs() < 1e-9, "expected 10.0, got {fee}");

        // If manual close returned fewer cloids than closed_legs, do NOT restrict to stale partial list.
        let fee_missing_cid = resolve_rotation_manual_close_fee(ManualCloseFeeInput {
            orders: &orders,
            origin,
            existing_close_cloids: &["partial-1".to_string()],
            manual_close_cloids: &[],
            closed_legs: 2,
            recorded_entry_fee: Some(5.0),
            opened_at: 1_000,
            now: 2_500,
            fallback_fee_usd: 99.0,
        });
        assert!(
            (fee_missing_cid - 5.0).abs() < 1e-9,
            "expected full-window sum 5.0 rather than stale partial subset 5.5, got {fee_missing_cid}"
        );
    }

    #[test]
    fn actor_gen_is_strictly_monotonic_across_remove_and_readd() {
        let map = std::sync::Mutex::new(HashMap::new());
        let g1 = allocate_actor_gen(&map, "strat-1");
        map.lock().unwrap().remove("strat-1");
        let g2 = allocate_actor_gen(&map, "strat-1");
        assert!(g2 > g1, "re-added actor generation must strictly exceed previous generation ({g2} <= {g1})");
    }
}

#[cfg(test)]
pub(crate) mod tests;
