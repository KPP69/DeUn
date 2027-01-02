//! Strategy 1 (`spread`) Auto-mode pool recording, drift/volatility veto,
//! and expected-daily-yield (`expected_bps_per_day`) deterministic candidate ranking.

use std::collections::{HashMap, HashSet};

use crate::strategy::guard::{self, find_book, live_of, net_qty, spec_for, BookSnapshot};
use crate::strategy::pool::AutoPoolCacheEntry;
use crate::strategy::runtime::{
    self, invalidate_strategy_cache, log, log_auto_pool_ready, set_status_note, set_status_phase,
    skip, RunnerDeps,
};
use crate::strategy::{update_active_symbol, LegRef, SpreadLiveSummary, StrategyInstance};

use super::{premium, signal};

const AUTO_POOL_CACHE_TTL_MS: i64 = 15_000;
const AUTO_POOL_SAMPLE_INTERVAL_MS: i64 = 1_000;
const CLAIMED_SYMBOLS_CACHE_TTL_MS: i64 = 1_000;

pub(crate) fn set_stats_spread_live(
    deps: &RunnerDeps,
    strategy_id: &str,
    live: Option<SpreadLiveSummary>,
) {
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    let entry = stats.entry(strategy_id.to_string()).or_default();
    entry.spread_live = live;
}

fn should_sample_sec(map: &mut HashMap<String, i64>, key: String, now_ms: i64) -> bool {
    let sample_sec = now_ms.div_euclid(AUTO_POOL_SAMPLE_INTERVAL_MS);
    if map.get(&key).copied() == Some(sample_sec) {
        return false;
    }
    if map.len() > 256 {
        map.retain(|_, &mut s| (sample_sec - s).abs() <= 60);
    }
    map.insert(key, sample_sec);
    true
}

fn live_lease_snapshot(deps: &RunnerDeps, self_id: &str) -> Vec<(String, String)> {
    let mut keys: Vec<(String, String)> = Vec::new();
    {
        let leases = crate::core::util::lock_recover(&deps.auto_leases);
        for (other_id, pair) in leases.iter() {
            if other_id != self_id {
                keys.push((pair[0].0.clone(), pair[0].1.clone()));
                keys.push((pair[1].0.clone(), pair[1].1.clone()));
            }
        }
    }
    for (acc, syms) in deps.pair_leases.active_symbols_by_account() {
        for sym in syms {
            keys.push((acc.clone(), sym));
        }
    }
    keys.sort();
    keys.dedup();
    keys
}

struct ClaimedCacheEntry {
    ts_ms: i64,
    lease_keys: Vec<(String, String)>,
    claimed: HashSet<(String, String)>,
}

fn cached_claimed_account_symbols(
    deps: &RunnerDeps,
    self_id: &str,
    now_ms: i64,
) -> HashSet<(String, String)> {
    type ClaimedCacheMap = HashMap<(u64, String), ClaimedCacheEntry>;
    static CLAIMED_CACHE: std::sync::OnceLock<std::sync::Mutex<ClaimedCacheMap>> =
        std::sync::OnceLock::new();
    let cache_key = (deps.db.instance_id(), self_id.to_string());
    let lease_keys = live_lease_snapshot(deps, self_id);
    let lock = CLAIMED_CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    if let Some(entry) = crate::core::util::lock_recover(lock).get(&cache_key) {
        if now_ms >= entry.ts_ms
            && now_ms.saturating_sub(entry.ts_ms) < CLAIMED_SYMBOLS_CACHE_TTL_MS
            && entry.lease_keys == lease_keys
        {
            return entry.claimed.clone();
        }
    }
    let claimed = runtime::claimed_account_symbols(deps, self_id);
    let mut map = crate::core::util::lock_recover(lock);
    if map.len() > 256 {
        map.retain(|_, e| now_ms.saturating_sub(e.ts_ms) < CLAIMED_SYMBOLS_CACHE_TTL_MS * 10);
    }
    map.insert(
        cache_key,
        ClaimedCacheEntry {
            ts_ms: now_ms,
            lease_keys,
            claimed: claimed.clone(),
        },
    );
    claimed
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ReadyRankCacheKey {
    minute_bucket: i64,
    catalog_version: u64,
    account_a: String,
    account_b: String,
    exchange_a: String,
    exchange_b: String,
    auto_pool_size: usize,
    max_price_diff_bits: u64,
    fees_bps_bits: u64,
    min_upper_bits: u64,
    min_lower_bits: u64,
    pool_len: usize,
    pool_hash: u64,
}

#[derive(Clone)]
struct CachedReadyEntry {
    cand: crate::market::catalog::CommonSymbolRank,
    la: LegRef,
    lb: LegRef,
    pk: String,
    prof: premium::RollingProfile,
    total_score: f64,
}

fn get_or_build_ready_list(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    pool: &[crate::market::catalog::CommonSymbolRank],
    rank_key: &ReadyRankCacheKey,
    fees_bps: f64,
    min_upper: f64,
    min_lower: f64,
) -> Vec<CachedReadyEntry> {
    type ReadyCacheMap = HashMap<(u64, String), (ReadyRankCacheKey, Vec<CachedReadyEntry>)>;
    static READY_CACHE: std::sync::OnceLock<std::sync::Mutex<ReadyCacheMap>> =
        std::sync::OnceLock::new();
    let cache_key = (deps.db.instance_id(), inst.id.clone());
    let lock = READY_CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    if let Some((cached_key, cached_items)) = crate::core::util::lock_recover(lock).get(&cache_key)
    {
        if cached_key == rank_key {
            return cached_items.clone();
        }
    }
    let mut ready_list: Vec<CachedReadyEntry> = Vec::with_capacity(pool.len());
    for cand in pool {
        let la = LegRef {
            account_id: inst.leg_a.account_id.clone(),
            exchange_id: inst.leg_a.exchange_id.clone(),
            symbol: cand.symbol_a.clone(),
        };
        let lb = LegRef {
            account_id: inst.leg_b.account_id.clone(),
            exchange_id: inst.leg_b.exchange_id.clone(),
            symbol: cand.symbol_b.clone(),
        };
        let pk = premium::pair_key(&la, &lb);
        let Some(prof) = premium::rolling_profile_with_thresholds(
            &deps.db,
            &pk,
            24,
            30,
            fees_bps,
            min_upper,
            min_lower,
        ) else {
            continue;
        };
        ready_list.push(CachedReadyEntry {
            cand: cand.clone(),
            la,
            lb,
            pk,
            prof,
            total_score: 0.0,
        });
    }
    let rank_inputs: Vec<(f64, f64, f64, &str)> = ready_list
        .iter()
        .map(|r| {
            (
                r.prof.expected_bps_per_day,
                premium::conservative_single_trip_bps(r.prof.upper_bps, r.prof.lower_bps),
                r.prof.rt_per_day,
                r.cand.base_symbol.as_str(),
            )
        })
        .collect();
    let ranked_scores = premium::rank_pool_by_expected_yield(&rank_inputs);
    for &(idx, _, _, tot) in &ranked_scores {
        ready_list[idx].total_score = tot;
    }
    let mut ranked_ready = Vec::with_capacity(ready_list.len());
    let mut slots: Vec<Option<CachedReadyEntry>> = ready_list.into_iter().map(Some).collect();
    for (idx, _, _, _) in ranked_scores {
        if let Some(item) = slots[idx].take() {
            ranked_ready.push(item);
        }
    }
    let mut map = crate::core::util::lock_recover(lock);
    if map.len() > 256 {
        map.retain(|_, (k, _)| (rank_key.minute_bucket - k.minute_bucket).abs() <= 5);
    }
    map.insert(cache_key, (rank_key.clone(), ranked_ready.clone()));
    ranked_ready
}

pub(crate) struct ResolvedSpreadAuto {
    pub inst: StrategyInstance,
    pub precomputed: Option<Vec<signal::PlaceIntent>>,
    pub lease: Option<runtime::AutoLeaseGuard>,
}

pub(crate) fn spread_state_key(inst_id: &str, pair_key: &str) -> String {
    format!("{inst_id}|{pair_key}")
}

fn origin_matches_strategy(order_origin: &str, inst_id: &str) -> bool {
    let prefix = format!("strategy:{inst_id}");
    crate::store::orders::origin_matches_prefix(order_origin, &prefix)
}

/// Decide whether an unlocked Auto-mode candidate pair with existing account
/// positions should be recovered and locked by this strategy instance.
///
/// - Never lock a candidate if either `(account_id, symbol)` is already claimed
///   by another enabled strategy or in-flight Auto lease.
/// - Both legs non-flat (`!flat_a && !flat_b`): allow recovery lock.
/// - Only one leg non-flat (`!flat_a ^ !flat_b`): allow recovery lock ONLY when
///   `has_strategy_order(open_account, open_symbol)` confirms this strategy
///   owns an order/record on that leg, preventing hijacking of manual positions.
struct AutoRecoveryCandidate<'a> {
    account_a: &'a str,
    symbol_a: &'a str,
    flat_a: bool,
    account_b: &'a str,
    symbol_b: &'a str,
    flat_b: bool,
}

fn should_recover_auto_candidate<F>(
    claimed: &HashSet<(String, String)>,
    cand: &AutoRecoveryCandidate<'_>,
    mut has_strategy_order: F,
) -> bool
where
    F: FnMut(&str, &str) -> bool,
{
    let AutoRecoveryCandidate {
        account_a,
        symbol_a,
        flat_a,
        account_b,
        symbol_b,
        flat_b,
    } = *cand;
    let norm_a = crate::core::symbol::normalize_base_symbol(symbol_a);
    let norm_b = crate::core::symbol::normalize_base_symbol(symbol_b);
    if claimed.contains(&(account_a.to_string(), symbol_a.to_string()))
        || claimed.contains(&(account_b.to_string(), symbol_b.to_string()))
        || claimed.contains(&(account_a.to_string(), norm_a))
        || claimed.contains(&(account_b.to_string(), norm_b))
    {
        return false;
    }
    if flat_a && flat_b {
        return false;
    }
    if !flat_a && !flat_b {
        return has_strategy_order(account_a, symbol_a) || has_strategy_order(account_b, symbol_b);
    }
    let (open_account, open_symbol) = if !flat_a {
        (account_a, symbol_a)
    } else {
        (account_b, symbol_b)
    };
    has_strategy_order(open_account, open_symbol)
}

fn strategy_owns_leg_order(
    deps: &RunnerDeps,
    inst_id: &str,
    account_id: &str,
    symbol: &str,
    base_symbol: &str,
) -> bool {
    if crate::core::util::lock_recover(&deps.open_rounds)
        .get(inst_id)
        .is_some_and(|r| {
            r.symbol.eq_ignore_ascii_case(symbol) || r.symbol.eq_ignore_ascii_case(base_symbol)
        })
    {
        return true;
    }
    let origin_prefix = format!("strategy:{inst_id}");
    if deps
        .exec
        .orders
        .has_origin_for_account_symbol(&origin_prefix, account_id, symbol)
    {
        return true;
    }
    // Memoize cold SQLite ownership checks for 15s per (inst_id, account_id, symbol)
    // so a flat Auto-mode strategy next to a manual position never hammers SQLite at 125 Hz.
    type NegOwnCacheMap = HashMap<(u64, String, String, String), (bool, std::time::Instant)>;
    static NEG_OWN_CACHE: std::sync::OnceLock<std::sync::Mutex<NegOwnCacheMap>> =
        std::sync::OnceLock::new();
    const CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(15);
    let key = (
        deps.db.instance_id(),
        inst_id.to_string(),
        account_id.to_string(),
        symbol.to_ascii_uppercase(),
    );
    let cache = NEG_OWN_CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    if let Some(&(owned, at)) = crate::core::util::lock_recover(cache).get(&key) {
        if at.elapsed() < CACHE_TTL {
            return owned;
        }
    }
    let query_db = || {
        deps.db.load_order_history_no_flush(200).iter().any(|o| {
            !o.status.is_terminal()
                && o.account_id == account_id
                && o.symbol.eq_ignore_ascii_case(symbol)
                && origin_matches_strategy(&o.origin, inst_id)
        })
    };
    let db_owned = match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(query_db)
        }
        _ => query_db(),
    };
    let mut map = crate::core::util::lock_recover(cache);
    if map.len() > 256 {
        map.retain(|_, (_, at)| at.elapsed() < CACHE_TTL);
    }
    map.insert(key, (db_owned, std::time::Instant::now()));
    db_owned
}

fn cached_auto_pool_hit(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    extra_owned: &Option<(String, String)>,
    now: i64,
) -> Option<Vec<crate::market::catalog::CommonSymbolRank>> {
    let eff_pool_size = inst.params.effective_auto_pool_size();
    let eff_max_diff_bits = inst.params.effective_max_price_diff_bps().to_bits();
    let cache = deps
        .auto_pool_cache
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    cache.get(&inst.id).and_then(|e| {
        if now.saturating_sub(e.ts_ms) < AUTO_POOL_CACHE_TTL_MS
            && e.exchange_a == inst.leg_a.exchange_id
            && e.exchange_b == inst.leg_b.exchange_id
            && &e.extra_pair == extra_owned
            && e.auto_pool_size == eff_pool_size
            && e.max_price_diff_bps_bits == eff_max_diff_bits
            && !e.top5.is_empty()
        {
            Some(e.top5.clone())
        } else {
            None
        }
    })
}

/// Maintain the permanent full-recording auto-mode pool (cached for 15s to keep
/// hot-path book ticks O(1) — I6), keep all pooled WS streams (plus an optional
/// locked holding pair) subscribed, and sample 1m premium history for every
/// pair with fresh books.
fn sync_auto_spread_pool_and_sample(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    ranked_opt: Option<&[crate::market::catalog::CommonSymbolRank]>,
    extra_pair: Option<(&str, &str)>,
    now: i64,
) -> Vec<crate::market::catalog::CommonSymbolRank> {
    let extra_owned = extra_pair.map(|(a, b)| (a.to_string(), b.to_string()));
    let eff_pool_size = inst.params.effective_auto_pool_size();
    let eff_max_diff_bits = inst.params.effective_max_price_diff_bps().to_bits();
    let cached_hit = cached_auto_pool_hit(deps, inst, &extra_owned, now);
    let top5 = if let Some(hit) = cached_hit {
        hit
    } else {
        let owned_ranked;
        let ranked: &[crate::market::catalog::CommonSymbolRank] = match ranked_opt {
            Some(r) => r,
            None => {
                owned_ranked = deps.exec.catalog.rank_common_symbols_with_max_diff(
                    &inst.leg_a.exchange_id,
                    &inst.leg_b.exchange_id,
                    &inst.kind,
                    inst.params.effective_max_price_diff_bps(),
                );
                &owned_ranked
            }
        };
        if ranked.is_empty() {
            let owner = format!("strategy:{}", inst.id);
            let keep = match extra_pair {
                Some((sa, sb)) => {
                    let ka = (inst.leg_a.exchange_id.clone(), sa.to_string());
                    let kb = (inst.leg_b.exchange_id.clone(), sb.to_string());
                    if ka == kb {
                        vec![ka]
                    } else {
                        vec![ka, kb]
                    }
                }
                None => Vec::new(),
            };
            deps.exec.streams.replace_wanted_for(&owner, keep);
            return Vec::new();
        }
        let ranked_by_base: HashMap<&str, _> = ranked
            .iter()
            .map(|c| (c.base_symbol.as_str(), c))
            .collect();
        let ranked_bases: Vec<String> = ranked.iter().map(|c| c.base_symbol.clone()).collect();
        let pair_keys: Vec<String> = ranked
            .iter()
            .map(|cand| {
                format!(
                    "{}|{}|{}|{}",
                    inst.leg_a.exchange_id, cand.symbol_a, inst.leg_b.exchange_id, cand.symbol_b
                )
            })
            .collect();
        if let Err(e) = premium::hydrate_rings_batch(&deps.db, &pair_keys, 24) {
            tracing::warn!("[spread] hydrate_rings_batch failed for {}: {e}", inst.id);
        }
        let pool_bases = {
            let mut pools = deps.auto_pools.lock().unwrap_or_else(|e| e.into_inner());
            let pool = pools.entry(inst.id.clone()).or_default();
            crate::strategy::pool::update_auto_recording_pool_simple(
                pool,
                &ranked_bases,
                inst.params.effective_auto_pool_size(),
            );
            pool.clone()
        };
        let fresh: Vec<crate::market::catalog::CommonSymbolRank> = pool_bases
            .iter()
            .filter_map(|b| ranked_by_base.get(b.as_str()).map(|c| (*c).clone()))
            .collect();
        let owner = format!("strategy:{}", inst.id);
        let mut wanted_keys = Vec::with_capacity(fresh.len() * 2 + 2);
        for cand in &fresh {
            wanted_keys.push((inst.leg_a.exchange_id.clone(), cand.symbol_a.clone()));
            wanted_keys.push((inst.leg_b.exchange_id.clone(), cand.symbol_b.clone()));
        }
        if let Some((sym_a, sym_b)) = extra_pair {
            let ka = (inst.leg_a.exchange_id.clone(), sym_a.to_string());
            let kb = (inst.leg_b.exchange_id.clone(), sym_b.to_string());
            if !wanted_keys.contains(&ka) {
                wanted_keys.push(ka);
            }
            if !wanted_keys.contains(&kb) {
                wanted_keys.push(kb);
            }
        }
        if !wanted_keys.is_empty() {
            deps.exec.streams.replace_wanted_for(&owner, wanted_keys);
        }
        {
            let mut cache = deps
                .auto_pool_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache.insert(
                inst.id.clone(),
                AutoPoolCacheEntry {
                    ts_ms: now,
                    exchange_a: inst.leg_a.exchange_id.clone(),
                    exchange_b: inst.leg_b.exchange_id.clone(),
                    extra_pair: extra_owned,
                    auto_pool_size: eff_pool_size,
                    max_price_diff_bps_bits: eff_max_diff_bits,
                    top5: fresh.clone(),
                },
            );
        }
        fresh
    };
    type LastSampleMap = HashMap<String, i64>;
    static LAST_SAMPLE_SEC: std::sync::OnceLock<std::sync::Mutex<LastSampleMap>> =
        std::sync::OnceLock::new();
    let sample_key = format!("{}:{}", std::sync::Arc::as_ptr(&deps.db) as usize, inst.id);
    let sample_sec = now.div_euclid(1_000);
    let should_sample = {
        let lock = LAST_SAMPLE_SEC.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
        let map = crate::core::util::lock_recover(lock);
        map.get(&sample_key).copied() != Some(sample_sec)
    };
    let mut finished_batch = Vec::new();
    let mut sampled_any = false;
    if should_sample {
        let mut rec = crate::core::util::lock_recover(&deps.recorder);
        for cand in &top5 {
            let la = LegRef {
                account_id: inst.leg_a.account_id.clone(),
                exchange_id: inst.leg_a.exchange_id.clone(),
                symbol: cand.symbol_a.clone(),
            };
            let lb = LegRef {
                account_id: inst.leg_b.account_id.clone(),
                exchange_id: inst.leg_b.exchange_id.clone(),
                symbol: cand.symbol_b.clone(),
            };
            let pk = premium::pair_key(&la, &lb);
            if let (Some(ba), Some(bb)) = (find_book(&deps.exec, &la), find_book(&deps.exec, &lb)) {
                if guard::book_is_fresh(&deps.exec, &la, &ba, now)
                    && guard::book_is_fresh(&deps.exec, &lb, &bb, now)
                {
                    sampled_any = true;
                    if let Some(done) = rec.sample_collect_finished(&pk, &ba, &bb, now) {
                        finished_batch.push(done);
                    }
                }
            }
        }
    }
    if sampled_any {
        let lock = LAST_SAMPLE_SEC.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
        let mut map = crate::core::util::lock_recover(lock);
        if map.len() > 256 {
            map.retain(|_, &mut sec| sample_sec.saturating_sub(sec) <= 60);
        }
        let _ = should_sample_sec(&mut map, sample_key, now);
    }
    flush_finished_minutes(&deps.db, finished_batch);
    top5
}

fn flush_finished_minutes(
    db: &std::sync::Arc<crate::data_engine::DataEngine>,
    finished_batch: Vec<(String, premium::MinuteAgg)>,
) {
    if finished_batch.is_empty() {
        return;
    }
    let db = db.clone();
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn_blocking(move || {
            if let Err(e) = premium::insert_minutes_batch(&db, &finished_batch) {
                tracing::warn!("[spread/auto_pool] insert_minutes_batch failed: {e}");
            }
        });
    } else if let Err(e) = premium::insert_minutes_batch(&db, &finished_batch) {
        tracing::warn!("[spread/auto_pool] insert_minutes_batch failed: {e}");
    }
}

/// Offload cold-start SQLite ring hydration off Tokio worker threads before
/// entering synchronous `resolve_auto`. Runs 24x7 via Plane 1 `PairDataPlane`
/// regardless of sibling lease state. Hot path is 100% RAM-only.
pub(crate) async fn prewarm_auto_rings_async(deps: &RunnerDeps, inst: &StrategyInstance) {
    if inst.mode != "auto" || inst.active_symbol.is_some() {
        return;
    }
    let now = crate::core::util::now_ms();
    if cached_auto_pool_hit(deps, inst, &None, now).is_some() {
        return;
    }
    let ranked = deps.exec.catalog.rank_common_symbols_with_max_diff(
        &inst.leg_a.exchange_id,
        &inst.leg_b.exchange_id,
        "spread",
        inst.params.effective_max_price_diff_bps(),
    );
    if ranked.is_empty() {
        return;
    }
    let pair_keys: Vec<String> = ranked
        .iter()
        .map(|cand| {
            format!(
                "{}|{}|{}|{}",
                inst.leg_a.exchange_id, cand.symbol_a, inst.leg_b.exchange_id, cand.symbol_b
            )
        })
        .collect();
    let pkey = runtime::data_plane::PairDataPlane::pair_key(
        &inst.leg_a.account_id,
        &inst.leg_b.account_id,
    );
    deps.data_plane
        .hydrate_pair_rings_async(deps.db.clone(), &pkey, pair_keys, 24, now)
        .await;
}

/// Strictly read-only 1m premium sampling executed when a sibling strategy in
/// the same AB pair holds the position lease.
///
/// Works for BOTH pinned manual legs AND flat auto mode (where `leg_a.symbol`
/// and `leg_b.symbol` are empty) by reading the active auto-pool cache (15s TTL).
/// Never claims symbols, never places orders, and never performs leverage writes.
/// Cold-path read-only preempt probe state for one `(strategy_id, pair_key)`.
/// Uses monotonic `Instant` to reject stale gaps while allowing `persist_sec` to
/// accumulate across consecutive book ticks without polluting `deps.states`.
#[derive(Clone, Debug)]
pub struct PreemptProbeState {
    pub spread: signal::SpreadState,
    pub last_seen: std::time::Instant,
    pub sample_count: u32,
}

/// Minimum consecutive in-gap samples required before publishing a read-only preempt bid.
pub(crate) const PREEMPT_PROBE_MIN_SAMPLES: u32 = 3;

/// Maximum monotonic gap (ms) allowed between consecutive preempt probe ticks:
/// `((persist_ms * 0.25).min(STALE_MS / 2)).clamp(100, 1500)`.
pub(crate) fn preempt_probe_max_gap_ms(persist_sec: f64) -> u64 {
    let persist_ms = if persist_sec.is_finite() && persist_sec > 0.0 {
        persist_sec * 1000.0
    } else {
        0.0
    };
    let half_stale = (signal::STALE_MS as f64) * 0.5;
    (persist_ms * 0.25).min(half_stale).clamp(100.0, 1500.0) as u64
}

/// Advance a single pair's `PreemptProbeState` on one tick.
/// Returns `Some(detail)` ONLY when the signal fires AND `sample_count >= PREEMPT_PROBE_MIN_SAMPLES`.
pub(crate) fn step_preempt_probe(
    probe: &mut Option<PreemptProbeState>,
    leg_a: signal::LegMarket<'_>,
    leg_b: signal::LegMarket<'_>,
    params: &crate::strategy::SpreadParams,
    now_ms: i64,
    mono_now: std::time::Instant,
    caps: signal::VenuePairCaps,
) -> Option<signal::EvaluateDetail> {
    let max_gap_ms = preempt_probe_max_gap_ms(params.persist_sec);
    let state = match probe {
        Some(existing) => {
            let gap_ms = mono_now.saturating_duration_since(existing.last_seen).as_millis();
            if gap_ms > u128::from(max_gap_ms) {
                existing.spread.clear();
                existing.sample_count = 0;
            }
            existing
        }
        None => probe.insert(PreemptProbeState {
            spread: signal::SpreadState::default(),
            last_seen: mono_now,
            sample_count: 0,
        }),
    };
    let prev_spread = state.spread.clone();
    let detail = signal::evaluate_detailed_with_venue_caps(
        leg_a,
        leg_b,
        params,
        &mut state.spread,
        0.0,
        now_ms,
        caps,
    );
    state.last_seen = mono_now;
    match detail {
        Some(d) => {
            state.sample_count = state.sample_count.saturating_add(1);
            // Keep armed state alive while blocked so subsequent ticks continue
            // passing `persist_sec` without resetting the sibling's 12s dominance timer.
            if params.persist_sec > 0.0
                && prev_spread.armed_at_ms.is_some()
                && prev_spread.armed_side.is_some()
            {
                state.spread = prev_spread;
            }
            if state.sample_count >= PREEMPT_PROBE_MIN_SAMPLES {
                Some(d)
            } else {
                None
            }
        }
        None => {
            if state.spread.armed_at_ms.is_some() {
                if state.spread.armed_side != prev_spread.armed_side
                    || prev_spread.armed_at_ms.is_none()
                {
                    state.sample_count = 1;
                } else {
                    state.sample_count = state.sample_count.saturating_add(1);
                }
            } else {
                state.sample_count = 0;
            }
            None
        }
    }
}

pub(super) fn sample_readonly_while_blocked(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
    master_on: bool,
) {
    sample_readonly_while_blocked_at(deps, inst, now, std::time::Instant::now(), master_on);
}

pub(crate) fn sample_readonly_while_blocked_at(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
    mono_now: std::time::Instant,
    master_on: bool,
) {
    let sample_key = format!(
        "ro:{}:{}",
        std::sync::Arc::as_ptr(&deps.db) as usize,
        inst.id
    );
    let needs_1m_sample = deps.data_plane.peek_needs_sample(&sample_key, now);

    let cached_pool_pairs: Vec<(String, String)> = if inst.mode == "auto" {
        if let Some(hit) = cached_auto_pool_hit(deps, inst, &None, now) {
            hit.into_iter().map(|c| (c.symbol_a, c.symbol_b)).collect()
        } else {
            // Cold/expired cache: refresh the read-only pool snapshot (15s TTL)
            // without claiming symbols, placing orders, or touching leverage.
            let ranked = deps.exec.catalog.rank_common_symbols_with_max_diff(
                &inst.leg_a.exchange_id,
                &inst.leg_b.exchange_id,
                &inst.kind,
                inst.params.effective_max_price_diff_bps(),
            );
            if ranked.is_empty() {
                Vec::new()
            } else {
                let ranked_by_base: HashMap<&str, _> = ranked
                    .iter()
                    .map(|c| (c.base_symbol.as_str(), c))
                    .collect();
                let ranked_bases: Vec<String> =
                    ranked.iter().map(|c| c.base_symbol.clone()).collect();
                let pool_bases = {
                    let mut pools = deps.auto_pools.lock().unwrap_or_else(|e| e.into_inner());
                    let pool = pools.entry(inst.id.clone()).or_default();
                    crate::strategy::pool::update_auto_recording_pool_simple(
                        pool,
                        &ranked_bases,
                        inst.params.effective_auto_pool_size(),
                    );
                    pool.clone()
                };
                let fresh: Vec<crate::market::catalog::CommonSymbolRank> = pool_bases
                    .iter()
                    .filter_map(|b| ranked_by_base.get(b.as_str()).map(|c| (*c).clone()))
                    .collect();
                let owner = format!("strategy:{}", inst.id);
                let mut wanted_keys = Vec::with_capacity(fresh.len() * 2);
                for cand in &fresh {
                    wanted_keys.push((inst.leg_a.exchange_id.clone(), cand.symbol_a.clone()));
                    wanted_keys.push((inst.leg_b.exchange_id.clone(), cand.symbol_b.clone()));
                }
                if !inst.leg_a.symbol.is_empty() && !inst.leg_b.symbol.is_empty() {
                    wanted_keys.push((inst.leg_a.exchange_id.clone(), inst.leg_a.symbol.clone()));
                    wanted_keys.push((inst.leg_b.exchange_id.clone(), inst.leg_b.symbol.clone()));
                }
                if !wanted_keys.is_empty() {
                    deps.exec.streams.replace_wanted_for(&owner, wanted_keys);
                }
                let pairs: Vec<(String, String)> = fresh
                    .iter()
                    .map(|c| (c.symbol_a.clone(), c.symbol_b.clone()))
                    .collect();
                let mut cache = deps
                    .auto_pool_cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                cache.insert(
                    inst.id.clone(),
                    AutoPoolCacheEntry {
                        ts_ms: now,
                        exchange_a: inst.leg_a.exchange_id.clone(),
                        exchange_b: inst.leg_b.exchange_id.clone(),
                        extra_pair: None,
                        auto_pool_size: inst.params.effective_auto_pool_size(),
                        max_price_diff_bps_bits: inst
                            .params
                            .effective_max_price_diff_bps()
                            .to_bits(),
                        top5: fresh,
                    },
                );
                pairs
            }
        }
    } else {
        Vec::new()
    };

    let pairs_to_sample =
        runtime::data_plane::PairDataPlane::resolve_readonly_pairs(inst, &cached_pool_pairs);
    if pairs_to_sample.is_empty() {
        runtime::clear_preempt_probes(deps, &inst.id);
        return;
    }

    if needs_1m_sample {
        let mut finished_batch = Vec::new();
        let mut sampled_any = false;
        {
            let mut rec = crate::core::util::lock_recover(&deps.recorder);
            for (sym_a, sym_b) in &pairs_to_sample {
                let la = LegRef {
                    account_id: inst.leg_a.account_id.clone(),
                    exchange_id: inst.leg_a.exchange_id.clone(),
                    symbol: sym_a.clone(),
                };
                let lb = LegRef {
                    account_id: inst.leg_b.account_id.clone(),
                    exchange_id: inst.leg_b.exchange_id.clone(),
                    symbol: sym_b.clone(),
                };
                if let (Some(ba), Some(bb)) = (find_book(&deps.exec, &la), find_book(&deps.exec, &lb)) {
                    if guard::book_is_fresh(&deps.exec, &la, &ba, now)
                        && guard::book_is_fresh(&deps.exec, &lb, &bb, now)
                    {
                        sampled_any = true;
                        let pk = premium::pair_key(&la, &lb);
                        if let Some(done) = rec.sample_collect_finished(&pk, &ba, &bb, now) {
                            finished_batch.push(done);
                        }
                    }
                }
            }
        }
        if sampled_any {
            let _ = deps.data_plane.should_sample_sec(&sample_key, now);
        }
        flush_finished_minutes(&deps.db, finished_batch);
    }

    // Read-only bid publication so the holding sibling's arbiter_preempt check can see
    // genuine actionable spread opportunities without placing orders or claiming symbols.
    let clear_my_bid = || {
        runtime::clear_preempt_probes(deps, &inst.id);
        deps.pair_leases.clear_bid(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            &inst.id,
        );
    };
    if !master_on || inst.record_only || inst.params.close_only {
        clear_my_bid();
        return;
    }
    let (Some(live_a), Some(live_b)) = (
        deps.exec.sync.get_live(&inst.leg_a.account_id),
        deps.exec.sync.get_live(&inst.leg_b.account_id),
    ) else {
        clear_my_bid();
        return;
    };
    if !is_live_healthy(&live_a, &live_b)
        || super::engine::check_opening_rate_gates(deps, inst, Some(&live_a), Some(&live_b), now)
            .is_some()
    {
        clear_my_bid();
        return;
    }
    let claimed = cached_claimed_account_symbols(deps, &inst.id, now);
    let fees_bps = inst.params.effective_fee_a() + inst.params.effective_fee_b();
    let min_upper = inst.params.effective_auto_min_upper_bps();
    let min_lower = inst.params.effective_auto_min_lower_bps();
    let max_diff_bps = inst.params.effective_max_price_diff_bps();
    let margin_per_leg = inst.params.margin_per_leg_usd.max(1.0);
    let mut active_pks: HashSet<String> = HashSet::with_capacity(pairs_to_sample.len());
    for (sym_a, sym_b) in &pairs_to_sample {
        let la = LegRef {
            account_id: inst.leg_a.account_id.clone(),
            exchange_id: inst.leg_a.exchange_id.clone(),
            symbol: sym_a.clone(),
        };
        let lb = LegRef {
            account_id: inst.leg_b.account_id.clone(),
            exchange_id: inst.leg_b.exchange_id.clone(),
            symbol: sym_b.clone(),
        };
        active_pks.insert(premium::pair_key(&la, &lb));
    }
    {
        let mut all_probes = crate::core::util::lock_recover(&deps.preempt_probes);
        if let Some(inst_probes) = all_probes.get_mut(&inst.id) {
            inst_probes.retain(|pk, _| active_pks.contains(pk));
        }
    }
    let mut best_bid: Option<(String, f64, f64)> = None;
    for (sym_a, sym_b) in &pairs_to_sample {
        let la = LegRef {
            account_id: inst.leg_a.account_id.clone(),
            exchange_id: inst.leg_a.exchange_id.clone(),
            symbol: sym_a.clone(),
        };
        let lb = LegRef {
            account_id: inst.leg_b.account_id.clone(),
            exchange_id: inst.leg_b.exchange_id.clone(),
            symbol: sym_b.clone(),
        };
        let base_sym = crate::core::symbol::normalize_base_symbol(sym_a);
        let base_sym_b = crate::core::symbol::normalize_base_symbol(sym_b);
        if claimed.contains(&(inst.leg_a.account_id.clone(), sym_a.clone()))
            || claimed.contains(&(inst.leg_b.account_id.clone(), sym_b.clone()))
            || claimed.contains(&(inst.leg_a.account_id.clone(), base_sym.clone()))
            || claimed.contains(&(inst.leg_b.account_id.clone(), base_sym_b))
        {
            continue;
        }
        if deps
            .spread_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .symbol_cooldown_remaining_ms(&inst.id, &base_sym, now)
            .is_some()
        {
            continue;
        }
        let (Some(ba), Some(bb)) = (find_book(&deps.exec, &la), find_book(&deps.exec, &lb)) else {
            continue;
        };
        if !guard::book_is_fresh_for_entry(&deps.exec, &la, &ba, now)
            || !guard::book_is_fresh_for_entry(&deps.exec, &lb, &bb, now)
        {
            continue;
        }
        let sa = BookSnapshot::from_order_book_with_ts(
            &ba,
            guard::effective_book_ts(&deps.exec, &la, &ba),
        );
        let sb = BookSnapshot::from_order_book_with_ts(
            &bb,
            guard::effective_book_ts(&deps.exec, &lb, &bb),
        );
        if max_diff_bps.is_finite() && max_diff_bps > 0.0 {
            if let (Some(ma), Some(mb)) = (sa.mid(), sb.mid()) {
                if let Some(dev_bps) =
                    crate::market::catalog::MarketCatalog::price_deviation_bps(ma, mb)
                {
                    if dev_bps > max_diff_bps {
                        continue;
                    }
                }
            }
        }
        let pk = premium::pair_key(&la, &lb);
        let Some(prof) = premium::rolling_profile_with_thresholds(
            &deps.db, &pk, 24, 30, fees_bps, min_upper, min_lower,
        ) else {
            continue;
        };
        if !prof.qualified || prof.drifting {
            continue;
        }
        let single_trip_bps = premium::conservative_single_trip_bps(prof.upper_bps, prof.lower_bps);
        if single_trip_bps < 0.0 || !prof.expected_bps_per_day.is_finite() || prof.expected_bps_per_day <= 0.0 {
            continue;
        }
        let (Some(spec_a), Some(spec_b)) = (spec_for(&deps.exec, &la), spec_for(&deps.exec, &lb)) else {
            continue;
        };
        let cat_lev = deps
            .exec
            .catalog
            .get_exact(&la.exchange_id, &la.symbol)
            .and_then(|i| i.max_leverage)
            .zip(
                deps.exec
                    .catalog
                    .get_exact(&lb.exchange_id, &lb.symbol)
                    .and_then(|i| i.max_leverage),
            )
            .map(|(a, b)| a.min(b).max(1.0))
            .unwrap_or(1.0);
        let eff_lev = if inst.params.leverage_a >= 1.0 && inst.params.leverage_b >= 1.0 {
            inst.params.leverage_a.min(inst.params.leverage_b)
        } else {
            cat_lev
        };
        let eff_lev = if eff_lev.is_finite() { eff_lev.max(1.0) } else { 1.0 };
        let mut probe_params = inst.params.clone();
        probe_params.midline_bps = prof.midline_bps;
        probe_params.upper_bps = prof.upper_bps;
        probe_params.lower_bps = prof.lower_bps;
        if probe_params.leverage_a < 1.0 {
            probe_params.leverage_a = eff_lev;
        }
        if probe_params.leverage_b < 1.0 {
            probe_params.leverage_b = eff_lev;
        }
        let mut probe_opt = {
            let all_probes = crate::core::util::lock_recover(&deps.preempt_probes);
            all_probes.get(&inst.id).and_then(|m| m.get(&pk).cloned())
        };
        let detail_opt = step_preempt_probe(
            &mut probe_opt,
            signal::LegMarket { book: &sa, spec: &spec_a },
            signal::LegMarket { book: &sb, spec: &spec_b },
            &probe_params,
            now,
            mono_now,
            signal::VenuePairCaps {
                bbo_only: (
                    signal::is_bbo_only_venue(&la.exchange_id),
                    signal::is_bbo_only_venue(&lb.exchange_id),
                ),
                fast_cancel: (
                    signal::is_fast_cancel_venue(&la.exchange_id),
                    signal::is_fast_cancel_venue(&lb.exchange_id),
                ),
            },
        );
        {
            let mut all_probes = crate::core::util::lock_recover(&deps.preempt_probes);
            let inst_probes = all_probes.entry(inst.id.clone()).or_default();
            if let Some(updated) = probe_opt {
                inst_probes.insert(pk.clone(), updated);
            } else {
                inst_probes.remove(&pk);
            }
        }
        let Some(detail) = detail_opt else {
            continue;
        };
        let ia = &detail.intents[0];
        let ib = &detail.intents[1];
        let margin_a = ia.quantity * ia.price / probe_params.leverage_a.max(1.0);
        let margin_b = ib.quantity * ib.price / probe_params.leverage_b.max(1.0);
        if insufficient_margin_with_reservations(&deps.margin_res, &live_a, margin_a, &live_b, margin_b) {
            continue;
        }
        let notional_per_leg = (margin_per_leg * eff_lev).max(0.0);
        let spr_usd_per_h = (prof.expected_bps_per_day / 10_000.0) * notional_per_leg / 24.0;
        let rt_per_day = if prof.min_freq_per_day.is_finite() {
            prof.min_freq_per_day.max(0.0)
        } else {
            0.0
        };
        let vol_usd_per_h = if rt_per_day > 0.0 {
            let hold_h = (24.0 / rt_per_day.max(0.5)).clamp(0.08, 24.0);
            (4.0 * notional_per_leg) / hold_h
        } else {
            0.0
        };
        if best_bid.as_ref().is_none_or(|(_, s, _)| spr_usd_per_h > *s) {
            best_bid = Some((base_sym, spr_usd_per_h, vol_usd_per_h));
        }
    }
    if let Some((sym, score, vol_usd_per_h)) = best_bid {
        deps.pair_leases.update_top_bid_at(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            crate::strategy::arbiter::LeaseBidInput {
                strategy_id: &inst.id,
                kind: &inst.kind,
                symbol: &sym,
                score,
                vol_usd_per_h,
                pair_margin_usd: 2.0 * margin_per_leg,
                actionable_now: true,
            },
            now,
        );
    } else {
        deps.pair_leases.clear_bid(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            &inst.id,
        );
    }
}

#[inline]
fn is_live_healthy(a: &crate::core::types::AccountLive, b: &crate::core::types::AccountLive) -> bool {
    a.status == "connected" && b.status == "connected" && !a.degraded && !b.degraded && a.ts > 0 && b.ts > 0
}

#[inline]
fn has_active_or_unresolved(deps: &RunnerDeps, inst_id: &str, now: i64) -> bool {
    let origin = format!("strategy:{inst_id}");
    guard::has_inflight_order(&deps.exec, inst_id)
        || guard::fresh_unresolved(&deps.exec, inst_id, now).is_some()
        || deps.exec.orders.has_any_unresolved_for_origin(&origin)
}

#[inline]
fn ensure_auto_leverage(deps: &RunnerDeps, out: &mut StrategyInstance) {
    if !out.params.leverage_a.is_finite()
        || !out.params.leverage_b.is_finite()
        || out.params.leverage_a <= 0.0
        || out.params.leverage_b <= 0.0
    {
        let auto_lev = runtime::auto_leverage_for_pair(deps, out);
        out.params.leverage_a = auto_lev;
        out.params.leverage_b = auto_lev;
    }
}

fn apply_holding_profile(
    deps: &RunnerDeps,
    pk: &str,
    out: &mut StrategyInstance,
    prof_opt: Option<premium::RollingProfile>,
    min_upper: f64,
    min_lower: f64,
) {
    if let Some(prof) = prof_opt {
        out.params.midline_bps = prof.midline_bps;
        let target_upper = prof.upper_bps.max(min_upper);
        let target_lower = prof.lower_bps.max(min_lower);
        let seed_upper = if out.params.upper_bps.is_finite() && out.params.upper_bps > 0.0 {
            out.params.upper_bps.min(target_upper)
        } else {
            target_upper
        };
        let seed_lower = if out.params.lower_bps.is_finite() && out.params.lower_bps > 0.0 {
            out.params.lower_bps.min(target_lower)
        } else {
            target_lower
        };
        let (ratchet_u, ratchet_l) = crate::core::util::lock_recover(&deps.spread_guard)
            .ratchet_holding_bands(&out.id, pk, seed_upper, seed_lower);
        out.params.upper_bps = ratchet_u;
        out.params.lower_bps = ratchet_l;
        out.params.close_only |= prof.drifting || !prof.qualified;
        out.params.midline_unready = false;
    } else {
        if let Some((mid, _)) = premium::rolling_midline(&deps.db, pk, 24, 30) {
            out.params.midline_bps = mid;
            out.params.midline_unready = false;
        } else {
            out.params.midline_unready = true;
        }
        if !(out.params.upper_bps.is_finite() && out.params.upper_bps > 0.0) {
            out.params.upper_bps = min_upper;
        }
        if !(out.params.lower_bps.is_finite() && out.params.lower_bps > 0.0) {
            out.params.lower_bps = min_lower;
        }
        out.params.close_only = true;
    }
}

fn persist_active_symbol(
    deps: &RunnerDeps,
    inst_id: &str,
    active: Option<String>,
    sym_a: String,
    sym_b: String,
) {
    if let Err(e) = update_active_symbol(&deps.db, inst_id, active, Some(sym_a), Some(sym_b)) {
        tracing::warn!("[spread/auto_pool] update_active_symbol failed for {inst_id}: {e}");
    }
    invalidate_strategy_cache(&deps.db);
}

#[cfg(test)]
pub(crate) fn resolve_auto(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
) -> Option<ResolvedSpreadAuto> {
    resolve_auto_with_master(deps, inst, now, true)
}

pub(crate) fn resolve_auto_with_master(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
    master_on: bool,
) -> Option<ResolvedSpreadAuto> {
    if inst.mode != "auto" {
        // Ensure both manual legs are pinned on public WS streams BEFORE
        // sampling or returning early during warmup/threshold gating;
        // otherwise `engine::check_ready` would never run to pin them!
        if !inst.leg_a.symbol.is_empty() && !inst.leg_b.symbol.is_empty() {
            let owner = format!("strategy:{}", inst.id);
            let mut missing = Vec::new();
            for leg in [&inst.leg_a, &inst.leg_b] {
                let key = (leg.exchange_id.clone(), leg.symbol.clone());
                if !deps.exec.streams.is_wanted_by(&owner, &key) {
                    missing.push(key);
                }
            }
            if !missing.is_empty() {
                deps.exec.streams.ensure_wanted_for(&owner, missing);
            }
            if let (Some(ba), Some(bb)) = (
                find_book(&deps.exec, &inst.leg_a),
                find_book(&deps.exec, &inst.leg_b),
            ) {
                if guard::book_is_fresh(&deps.exec, &inst.leg_a, &ba, now)
                    && guard::book_is_fresh(&deps.exec, &inst.leg_b, &bb, now)
                {
                    let pk = premium::pair_key(&inst.leg_a, &inst.leg_b);
                    premium::sample_nonblocking(&deps.recorder, &deps.db, &pk, &ba, &bb, now);
                }
            }
        }
        // Unified auto-calibrated manual mode (`upper_bps == 0 || lower_bps == 0`):
        // calibrate midline & p90 bands from 24h history and gate flat entries
        // by per-strategy `auto_min_upper_bps` / `auto_min_lower_bps`.
        if !inst.params.upper_bps.is_finite()
            || !inst.params.lower_bps.is_finite()
            || inst.params.upper_bps <= 0.0
            || inst.params.lower_bps <= 0.0
        {
            let fees_bps = inst.params.effective_fee_a() + inst.params.effective_fee_b();
            let min_upper_bps = inst.params.effective_auto_min_upper_bps();
            let min_lower_bps = inst.params.effective_auto_min_lower_bps();
            let pk = premium::pair_key(&inst.leg_a, &inst.leg_b);
            let prof_opt = premium::rolling_profile_with_thresholds(
                &deps.db,
                &pk,
                24,
                30,
                fees_bps,
                min_upper_bps,
                min_lower_bps,
            );
            let live_pair = match (
                live_of(&deps.exec, &inst.leg_a.account_id),
                live_of(&deps.exec, &inst.leg_b.account_id),
            ) {
                (Some(la), Some(lb)) => Some((la, lb)),
                _ => None,
            };
            let holding = match &live_pair {
                Some((la, lb)) => {
                    let step_a = spec_for(&deps.exec, &inst.leg_a)
                        .map(|s| s.step_size)
                        .unwrap_or(0.0);
                    let step_b = spec_for(&deps.exec, &inst.leg_b)
                        .map(|s| s.step_size)
                        .unwrap_or(0.0);
                    !super::signal::is_flat_pos(net_qty(la, &inst.leg_a.symbol), step_a)
                        || !super::signal::is_flat_pos(net_qty(lb, &inst.leg_b.symbol), step_b)
                }
                None => false,
            };
            if holding {
                if !inst.record_only {
                    deps.pair_leases.hydrate_if_vacant(
                        &inst.leg_a.account_id,
                        &inst.leg_b.account_id,
                        &inst.id,
                        &inst.kind,
                        &inst.leg_a.symbol,
                    );
                }
                let mut out = inst.clone();
                ensure_auto_leverage(deps, &mut out);
                apply_holding_profile(deps, &pk, &mut out, prof_opt, min_upper_bps, min_lower_bps);
                set_status_phase(deps, &inst.id, "holding");
                set_stats_spread_live(
                    deps,
                    &inst.id,
                    Some(SpreadLiveSummary {
                        phase: "holding".to_string(),
                        midline_bps: (!out.params.midline_unready).then_some(out.params.midline_bps),
                        upper_bps: Some(out.params.upper_bps),
                        lower_bps: Some(out.params.lower_bps),
                        close_only: out.params.close_only,
                    }),
                );
                let hold_note = if out.params.midline_unready {
                    "预热中：等待中线就绪".to_string()
                } else if prof_opt.is_some_and(|p| p.drifting) {
                    format!("持仓止加（漂移）：中 {:.1} bps", out.params.midline_bps)
                } else {
                    format!("持仓监控：中 {:.1} bps", out.params.midline_bps)
                };
                set_status_note(deps, &inst.id, Some(hold_note));
                return Some(ResolvedSpreadAuto {
                    inst: out,
                    precomputed: None,
                    lease: None,
                });
            }
            if let Some((live_a, live_b)) = &live_pair {
                if is_live_healthy(live_a, live_b) && !has_active_or_unresolved(deps, &inst.id, now) {
                    crate::strategy::round_tracker::close_open_round_if_external_flat(
                        deps, inst, live_a, live_b, "external_flat", now, "auto_pool",
                    );
                }
            }
            crate::core::util::lock_recover(&deps.spread_guard)
                .clear_holding_bands(&inst.id, &pk);
            let Some(prof) = prof_opt else {
                deps.pair_leases
                    .clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
                let mins = premium::recent_minute_count(&deps.db, &pk, 24);
                set_status_phase(deps, &inst.id, "recording");
                set_stats_spread_live(deps, &inst.id, None);
                set_status_note(deps, &inst.id, Some(format!("预热 {mins}/30m")));
                skip(deps, inst, &format!("预热 {mins}/30m"));
                return None;
            };
            if !prof.qualified {
                deps.pair_leases
                    .clear_bid(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id);
                set_status_phase(deps, &inst.id, "monitoring");
                set_stats_spread_live(
                    deps,
                    &inst.id,
                    Some(SpreadLiveSummary {
                        phase: "monitoring".to_string(),
                        midline_bps: Some(prof.midline_bps),
                        upper_bps: Some(prof.upper_bps),
                        lower_bps: Some(prof.lower_bps),
                        close_only: false,
                    }),
                );
                if prof.drifting {
                    set_status_note(
                        deps,
                        &inst.id,
                        Some(format!("中枢漂移 {:.1}bps", prof.drift_bps)),
                    );
                    let mid2h_str = prof
                        .midline_2h_bps
                        .map(|m| format!("{m:.1}"))
                        .unwrap_or_else(|| "-".to_string());
                    skip(
                        deps,
                        inst,
                        &format!(
                            "中枢漂移，暂不开新仓（2h 中线 {mid2h_str} / 24h 中线 {:.1} / 偏离 {:.1} bps）",
                            prof.midline_bps, prof.drift_bps
                        ),
                    );
                } else {
                    set_status_note(deps, &inst.id, Some("未达门槛".to_string()));
                    skip(
                        deps,
                        inst,
                        &format!(
                            "未达门槛（测得 上 {:.1}/下 {:.1}，要求上轨 ≥ {:.1} / 下轨 ≥ {:.1} bps）",
                            prof.upper_bps, prof.lower_bps, min_upper_bps, min_lower_bps
                        ),
                    );
                }
                return None;
            }
            let step_a = spec_for(&deps.exec, &inst.leg_a).map(|s| s.step_size).unwrap_or(0.0);
            let step_b = spec_for(&deps.exec, &inst.leg_b).map(|s| s.step_size).unwrap_or(0.0);
            let has_unresolved = has_active_or_unresolved(deps, &inst.id, now);
            let has_inflight = guard::has_inflight_order(&deps.exec, &inst.id);
            if let Some(proof) = crate::strategy::arbiter::verify_confirmed_flat(
                crate::strategy::arbiter::FlatCheckInput {
                    acc_a: &inst.leg_a.account_id,
                    acc_b: &inst.leg_b.account_id,
                    strategy_id: &inst.id,
                    sym_a: &inst.leg_a.symbol,
                    sym_b: &inst.leg_b.symbol,
                    live_a: live_pair.as_ref().map(|(la, _)| la),
                    live_b: live_pair.as_ref().map(|(_, lb)| lb),
                    step_a,
                    step_b,
                    has_inflight_order: has_inflight,
                    has_unresolved_for_origin: has_unresolved,
                },
            ) {
                deps.pair_leases.release_to_settling_if_confirmed_flat(proof, crate::core::util::now_ms());
            }
            let mut out = inst.clone();
            ensure_auto_leverage(deps, &mut out);
            out.params.midline_bps = prof.midline_bps;
            out.params.upper_bps = prof.upper_bps;
            out.params.lower_bps = prof.lower_bps;
            set_status_phase(deps, &inst.id, "monitoring");
            set_stats_spread_live(
                deps,
                &inst.id,
                Some(SpreadLiveSummary {
                    phase: "monitoring".to_string(),
                    midline_bps: Some(prof.midline_bps),
                    upper_bps: Some(prof.upper_bps),
                    lower_bps: Some(prof.lower_bps),
                    close_only: out.params.close_only,
                }),
            );
            set_status_note(
                deps,
                &inst.id,
                Some(format!(
                    "轨 {:.1}/+{:.1}/-{:.1}",
                    prof.midline_bps, prof.upper_bps, prof.lower_bps
                )),
            );
            return Some(ResolvedSpreadAuto {
                inst: out,
                precomputed: None,
                lease: None,
            });
        }
        let mut out = inst.clone();
        ensure_auto_leverage(deps, &mut out);
        return Some(ResolvedSpreadAuto {
            inst: out,
            precomputed: None,
            lease: None,
        });
    }
    let fees_bps = inst.params.effective_fee_a() + inst.params.effective_fee_b();
    // Check whether an existing auto-locked symbol still holds a position.
    // Never treat unreadable / disconnected / degraded / stale accounts as flat!
    if inst.active_symbol.is_some()
        && !inst.leg_a.symbol.is_empty()
        && !inst.leg_b.symbol.is_empty()
    {
        deps.pair_leases.clear_bid(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            &inst.id,
        );
        let (Some(live_a), Some(live_b)) = (
            live_of(&deps.exec, &inst.leg_a.account_id),
            live_of(&deps.exec, &inst.leg_b.account_id),
        ) else {
            skip(deps, inst, "自动模式：账户快照不可读，保持标的锁定");
            return None;
        };
        if !is_live_healthy(&live_a, &live_b) {
            skip(deps, inst, "自动模式：账户未就绪或持仓陈旧，保持标的锁定");
            return None;
        }
        let step_a = spec_for(&deps.exec, &inst.leg_a)
            .map(|s| s.step_size)
            .unwrap_or(0.0);
        let step_b = spec_for(&deps.exec, &inst.leg_b)
            .map(|s| s.step_size)
            .unwrap_or(0.0);
        let holding_a = !super::signal::is_flat_pos(net_qty(&live_a, &inst.leg_a.symbol), step_a);
        let holding_b = !super::signal::is_flat_pos(net_qty(&live_b, &inst.leg_b.symbol), step_b);
        if holding_a || holding_b {
            if !inst.record_only {
                let lease_sym = inst
                    .active_symbol
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&inst.leg_a.symbol);
                deps.pair_leases.hydrate_if_vacant(
                    &inst.leg_a.account_id,
                    &inst.leg_b.account_id,
                    &inst.id,
                    &inst.kind,
                    lease_sym,
                );
            }
            let mut locked = inst.clone();
            let auto_lev = runtime::auto_leverage_for_pair(deps, &locked);
            locked.params.leverage_a = auto_lev;
            locked.params.leverage_b = auto_lev;
            let _ = sync_auto_spread_pool_and_sample(
                deps,
                &locked,
                None,
                Some((&locked.leg_a.symbol, &locked.leg_b.symbol)),
                now,
            );
            let pk = premium::pair_key(&locked.leg_a, &locked.leg_b);
            let min_upper_bps = locked.params.effective_auto_min_upper_bps();
            let min_lower_bps = locked.params.effective_auto_min_lower_bps();
            let prof_opt = premium::rolling_profile_with_thresholds(
                &deps.db,
                &pk,
                24,
                30,
                fees_bps,
                min_upper_bps,
                min_lower_bps,
            );
            apply_holding_profile(deps, &pk, &mut locked, prof_opt, min_upper_bps, min_lower_bps);
            set_status_note(
                deps,
                &inst.id,
                locked.active_symbol.as_ref().map(|s| {
                    if locked.params.midline_unready {
                        format!("预热中：{s}（等待中线就绪）")
                    } else {
                        format!("持仓锁定：{s}")
                    }
                }),
            );
            set_status_phase(deps, &inst.id, "holding");
            set_stats_spread_live(
                deps,
                &inst.id,
                Some(SpreadLiveSummary {
                    phase: "holding".to_string(),
                    midline_bps: (!locked.params.midline_unready).then_some(locked.params.midline_bps),
                    upper_bps: Some(locked.params.upper_bps),
                    lower_bps: Some(locked.params.lower_bps),
                    close_only: locked.params.close_only,
                }),
            );
            let should_log_hold = {
                let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
                let entry = stats.entry(inst.id.clone()).or_default();
                let due = entry
                    .last_ready_log_ms
                    .is_none_or(|t| now.saturating_sub(t) >= 60_000);
                if due {
                    entry.last_ready_log_ms = Some(now);
                }
                due
            };
            if should_log_hold {
                let sym_label = locked
                    .active_symbol
                    .as_deref()
                    .unwrap_or(locked.leg_a.symbol.as_str());
                let hold_msg = if locked.params.midline_unready {
                    format!(
                        "[持仓中] 策略 {} 预热中（锁定 {}，等待中线就绪）",
                        locked.display_tag(),
                        sym_label,
                    )
                } else {
                    format!(
                        "[持仓中] 策略 {} 持仓监控中（锁定 {}，等待回归 50% 对侧轨（中线 {:.1} bps））",
                        locked.display_tag(),
                        sym_label,
                        locked.params.midline_bps,
                    )
                };
                log(deps, "info", hold_msg);
            }
            return Some(ResolvedSpreadAuto {
                inst: locked,
                precomputed: None,
                lease: None,
            });
        }
        // Do NOT clear dust state, open_rounds, or active_symbol while an order is
        // still in-flight or unresolved (age-unbounded) — keep the current symbol locked.
        if has_active_or_unresolved(deps, &inst.id, now) {
            skip(deps, inst, "存在在途或未决订单，保持当前标的等待对账");
            return None;
        }
        // Confirmed flat on both healthy legs with no inflight/unresolved orders:
        // require a verified ConfirmedFlatProof before releasing lock or clearing active_symbol.
        let Some(proof) = crate::strategy::arbiter::verify_confirmed_flat(
            crate::strategy::arbiter::FlatCheckInput {
                acc_a: &inst.leg_a.account_id,
                acc_b: &inst.leg_b.account_id,
                strategy_id: &inst.id,
                sym_a: &inst.leg_a.symbol,
                sym_b: &inst.leg_b.symbol,
                live_a: Some(&live_a),
                live_b: Some(&live_b),
                step_a,
                step_b,
                has_inflight_order: false,
                has_unresolved_for_origin: false,
            },
        ) else {
            skip(deps, inst, "账户快照未确认健康空仓，保持当前标的与租约");
            return None;
        };
        crate::strategy::runtime::clear_dust_state(deps, &inst.id);
        crate::core::util::lock_recover(&deps.spread_guard)
            .clear_holding_bands(&inst.id, &premium::pair_key(&inst.leg_a, &inst.leg_b));
        deps.pair_leases.release_to_settling_if_confirmed_flat(proof, crate::core::util::now_ms());
        crate::strategy::round_tracker::close_open_round_if_external_flat(
            deps,
            inst,
            &live_a,
            &live_b,
            "auto_flat_reconcile",
            now,
            "auto_pool",
        );
        persist_active_symbol(deps, &inst.id, None, String::new(), String::new());
        return None;
    }

    let apply_candidate = |base: &StrategyInstance,
                           cand: &crate::market::catalog::CommonSymbolRank,
                           profile: Option<premium::RollingProfile>| {
        let mut out = base.clone();
        out.active_symbol = Some(cand.base_symbol.clone());
        out.leg_a.symbol = cand.symbol_a.clone();
        out.leg_b.symbol = cand.symbol_b.clone();
        let min_upper = base.params.effective_auto_min_upper_bps();
        let min_lower = base.params.effective_auto_min_lower_bps();
        if let Some(prof) = profile {
            out.params.midline_bps = prof.midline_bps;
            out.params.upper_bps = prof.upper_bps.max(min_upper);
            out.params.lower_bps = prof.lower_bps.max(min_lower);
        } else {
            out.params.upper_bps = out.params.upper_bps.max(min_upper);
            out.params.lower_bps = out.params.lower_bps.max(min_lower);
        }
        let auto_lev = cand.max_leverage.unwrap_or(1).max(1) as f64;
        out.params.leverage_a = auto_lev;
        out.params.leverage_b = auto_lev;
        out
    };

    // Guard against async `Unresolved` fills escaping the auto lock.
    // Only rank the full catalog when either account actually holds a non-zero
    // position so flat hot-path ticks stay O(1) via the 15s `auto_pool_cache`.
    let claimed = cached_claimed_account_symbols(deps, &inst.id, now);
    let live_a_opt = live_of(&deps.exec, &inst.leg_a.account_id);
    let live_b_opt = live_of(&deps.exec, &inst.leg_b.account_id);
    let mut ranked_for_pool: Option<Vec<crate::market::catalog::CommonSymbolRank>> = None;
    let sibling_blocked = matches!(
        deps.pair_leases.check_access_at(&inst.leg_a.account_id, &inst.leg_b.account_id, &inst.id, now),
        crate::strategy::arbiter::PairAccess::BlockedBySibling(_)
    );
    if !sibling_blocked {
    if let (Some(live_a), Some(live_b)) = (&live_a_opt, &live_b_opt) {
        let has_any_pos = is_live_healthy(live_a, live_b)
            && (live_a.positions.iter().any(|p| p.qty.abs() > 0.0)
            || live_b.positions.iter().any(|p| p.qty.abs() > 0.0));
        if has_any_pos {
            // Only inspect symbols actually present in live positions instead of running
            // full catalog ranking at up to 125 Hz next to an unrelated manual position.
            let mut held_bases = std::collections::HashSet::new();
            for p in live_a.positions.iter().chain(&live_b.positions) {
                if p.qty.abs() > 0.0 {
                    let b = crate::core::symbol::normalize_base_symbol(&p.symbol);
                    if !b.is_empty() {
                        held_bases.insert(b);
                    }
                }
            }
            let ranked = if held_bases.is_empty() {
                Vec::new()
            } else {
                deps.exec.catalog.rank_common_symbols_with_max_diff(
                    &inst.leg_a.exchange_id,
                    &inst.leg_b.exchange_id,
                    &inst.kind,
                    inst.params.effective_max_price_diff_bps(),
                )
            };
            if let Some(existing) = ranked
                .iter()
                .filter(|cand| held_bases.contains(&cand.base_symbol))
                .find(|cand| {
                let step_a = deps
                    .exec
                    .catalog
                    .get_exact(&inst.leg_a.exchange_id, &cand.symbol_a)
                    .and_then(|i| i.step_size)
                    .unwrap_or(0.0);
                let step_b = deps
                    .exec
                    .catalog
                    .get_exact(&inst.leg_b.exchange_id, &cand.symbol_b)
                    .and_then(|i| i.step_size)
                    .unwrap_or(0.0);
                let flat_a = super::signal::is_flat_pos(net_qty(live_a, &cand.symbol_a), step_a);
                let flat_b = super::signal::is_flat_pos(net_qty(live_b, &cand.symbol_b), step_b);
                should_recover_auto_candidate(
                    &claimed,
                    &AutoRecoveryCandidate {
                        account_a: &inst.leg_a.account_id,
                        symbol_a: &cand.symbol_a,
                        flat_a,
                        account_b: &inst.leg_b.account_id,
                        symbol_b: &cand.symbol_b,
                        flat_b,
                    },
                    |acc, sym| strategy_owns_leg_order(deps, &inst.id, acc, sym, &cand.base_symbol),
                )
            }) {
                let pk = format!(
                    "{}|{}|{}|{}",
                    inst.leg_a.exchange_id, existing.symbol_a, inst.leg_b.exchange_id, existing.symbol_b
                );
                let min_upper = inst.params.effective_auto_min_upper_bps();
                let min_lower = inst.params.effective_auto_min_lower_bps();
                let prof = premium::rolling_profile_with_thresholds(
                    &deps.db,
                    &pk,
                    24,
                    30,
                    fees_bps,
                    min_upper,
                    min_lower,
                );
                let mut locked = apply_candidate(inst, existing, None);
                apply_holding_profile(deps, &pk, &mut locked, prof, min_upper, min_lower);
                deps.pair_leases.clear_bid(
                    &inst.leg_a.account_id,
                    &inst.leg_b.account_id,
                    &inst.id,
                );
                let lease = runtime::try_acquire_auto_lease(deps, &locked)?;
                if !locked.record_only
                    && !deps.pair_leases.hydrate_if_vacant(
                        &locked.leg_a.account_id,
                        &locked.leg_b.account_id,
                        &locked.id,
                        &locked.kind,
                        &existing.base_symbol,
                    )
                {
                    return None;
                }
                persist_active_symbol(
                    deps,
                    &inst.id,
                    locked.active_symbol.clone(),
                    locked.leg_a.symbol.clone(),
                    locked.leg_b.symbol.clone(),
                );
                set_status_note(
                    deps,
                    &inst.id,
                    Some(if locked.params.midline_unready {
                        format!("预热中：{}（等待中线就绪）", existing.base_symbol)
                    } else {
                        format!("持仓锁定：{}", existing.base_symbol)
                    }),
                );
                set_status_phase(deps, &inst.id, "holding");
                set_stats_spread_live(
                    deps,
                    &inst.id,
                    Some(SpreadLiveSummary {
                        phase: "holding".to_string(),
                        midline_bps: (!locked.params.midline_unready).then_some(locked.params.midline_bps),
                        upper_bps: Some(locked.params.upper_bps),
                        lower_bps: Some(locked.params.lower_bps),
                        close_only: locked.params.close_only,
                    }),
                );
                return Some(ResolvedSpreadAuto {
                    inst: locked,
                    precomputed: None,
                    lease: Some(lease),
                });
            }
            ranked_for_pool = Some(ranked);
        }
    }
    }

    let pool = sync_auto_spread_pool_and_sample(
        deps,
        inst,
        ranked_for_pool.as_deref(),
        None,
        now,
    );
    if pool.is_empty() {
        deps.pair_leases.clear_bid(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            &inst.id,
        );
        set_status_note(deps, &inst.id, Some("暂无共同标的".to_string()));
        skip(deps, inst, "自动模式：双边交易所暂无共同标的");
        return None;
    }

    if let Some(reason) = super::engine::check_opening_rate_gates(
        deps,
        inst,
        live_a_opt.as_ref(),
        live_b_opt.as_ref(),
        now,
    ) {
        deps.pair_leases.clear_bid(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            &inst.id,
        );
        skip(deps, inst, &reason);
        return None;
    }

    let max_diff = inst.params.effective_max_price_diff_bps();
    let min_upper = inst.params.effective_auto_min_upper_bps();
    let min_lower = inst.params.effective_auto_min_lower_bps();

    // Step 1: Reuse minute- and version-keyed ranked ready_list so we avoid
    // re-scoring and re-sorting 200 symbols at 125 Hz; filter claimed/cooldown live.
    let pool_hash = {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        for c in &pool {
            c.symbol_a.hash(&mut h);
            c.symbol_b.hash(&mut h);
        }
        h.finish()
    };
    let current_rank_key = ReadyRankCacheKey {
        minute_bucket: now.div_euclid(60_000),
        catalog_version: deps.exec.catalog.catalog_version(),
        account_a: inst.leg_a.account_id.clone(),
        account_b: inst.leg_b.account_id.clone(),
        exchange_a: inst.leg_a.exchange_id.clone(),
        exchange_b: inst.leg_b.exchange_id.clone(),
        auto_pool_size: inst.params.effective_auto_pool_size(),
        max_price_diff_bits: max_diff.to_bits(),
        fees_bps_bits: fees_bps.to_bits(),
        min_upper_bits: min_upper.to_bits(),
        min_lower_bits: min_lower.to_bits(),
        pool_len: pool.len(),
        pool_hash,
    };
    let ready_list = get_or_build_ready_list(
        deps,
        inst,
        &pool,
        &current_rank_key,
        fees_bps,
        min_upper,
        min_lower,
    );

    // Step 2: Walk the ranked pool top-to-bottom matching `upper >= min_upper && lower >= min_lower`.
    // Only publish an actionable $/h lease bid when a symbol passes live claimed/cooldown/fresh-book/band-touch/margin checks.
    let mut ready_count = 0usize;
    let mut margin_blocked_count = 0usize;
    let mut best_idle: Option<StrategyInstance> = None;

    let mut best_ready: Option<(f64, CachedReadyEntry, StrategyInstance, signal::EvaluateDetail, String)> = None;
    for item in ready_list {
        let base_a = crate::core::symbol::normalize_base_symbol(&item.cand.symbol_a);
        let base_b = crate::core::symbol::normalize_base_symbol(&item.cand.symbol_b);
        if claimed.contains(&(inst.leg_a.account_id.clone(), item.cand.symbol_a.clone()))
            || claimed.contains(&(inst.leg_a.account_id.clone(), base_a))
            || claimed.contains(&(inst.leg_b.account_id.clone(), item.cand.symbol_b.clone()))
            || claimed.contains(&(inst.leg_b.account_id.clone(), base_b))
        {
            continue;
        }
        let cooled_down = crate::core::util::lock_recover(&deps.spread_guard)
            .symbol_cooldown_remaining_ms(&inst.id, &item.cand.base_symbol, now)
            .is_some();
        if cooled_down {
            continue;
        }
        ready_count += 1;
        if !item.prof.qualified {
            continue;
        }
        let candidate_inst = apply_candidate(inst, &item.cand, Some(item.prof));

        let (Some(ba), Some(bb)) = (
            find_book(&deps.exec, &item.la),
            find_book(&deps.exec, &item.lb),
        ) else {
            continue;
        };
        if !guard::book_is_fresh_for_entry(&deps.exec, &item.la, &ba, now)
            || !guard::book_is_fresh_for_entry(&deps.exec, &item.lb, &bb, now)
        {
            continue;
        }
        if let Some((ts_a, ts_b)) = deps
            .spread_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_send_book_ts(&inst.id, &item.pk)
        {
            if ba.ts <= ts_a && bb.ts <= ts_b {
                continue;
            }
        }
        let (Some(spec_a), Some(spec_b)) = (
            spec_for(&deps.exec, &item.la),
            spec_for(&deps.exec, &item.lb),
        ) else {
            continue;
        };
        let sa = BookSnapshot::from_order_book_with_ts(
            &ba,
            guard::effective_book_ts(&deps.exec, &item.la, &ba),
        );
        let sb = BookSnapshot::from_order_book_with_ts(
            &bb,
            guard::effective_book_ts(&deps.exec, &item.lb, &bb),
        );
        if let (Some(ma), Some(mb)) = (sa.mid(), sb.mid()) {
            if let Some(dev_bps) = crate::market::catalog::MarketCatalog::price_deviation_bps(ma, mb)
            {
                if dev_bps > max_diff {
                    continue;
                }
            }
        }
        let skey = spread_state_key(&inst.id, &item.pk);
        let mut st_probe = {
            let states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
            states.get(&skey).cloned().unwrap_or_default()
        };
        let Some(detail) = signal::evaluate_detailed_with_venue_caps(
            signal::LegMarket { book: &sa, spec: &spec_a },
            signal::LegMarket { book: &sb, spec: &spec_b },
            &candidate_inst.params,
            &mut st_probe,
            0.0,
            now,
            signal::VenuePairCaps {
                bbo_only: (
                    signal::is_bbo_only_venue(&candidate_inst.leg_a.exchange_id),
                    signal::is_bbo_only_venue(&candidate_inst.leg_b.exchange_id),
                ),
                fast_cancel: (
                    signal::is_fast_cancel_venue(&candidate_inst.leg_a.exchange_id),
                    signal::is_fast_cancel_venue(&candidate_inst.leg_b.exchange_id),
                ),
            },
        ) else {
            if best_idle.is_none() {
                best_idle = Some(candidate_inst.clone());
            }
            let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
            states.insert(skey, st_probe);
            continue;
        };
        match (&live_a_opt, &live_b_opt) {
            (Some(live_a), Some(live_b)) => {
                let ia = &detail.intents[0];
                let ib = &detail.intents[1];
                let margin_a = ia.quantity * ia.price / candidate_inst.params.leverage_a.max(1.0);
                let margin_b = ib.quantity * ib.price / candidate_inst.params.leverage_b.max(1.0);
                if insufficient_margin_with_reservations(&deps.margin_res, live_a, margin_a, live_b, margin_b) {
                    margin_blocked_count += 1;
                    st_probe.clear();
                    let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
                    states.insert(skey, st_probe);
                    continue;
                }
            }
            _ => {
                // Fail closed when either account's live margin snapshot is unavailable.
                st_probe.clear();
                let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
                states.insert(skey, st_probe);
                continue;
            }
        }
        if best_idle.is_none() {
            best_idle = Some(candidate_inst.clone());
        }
        let is_better = match &best_ready {
            None => true,
            Some((best_net, best_item, _, _, _)) => {
                detail.exec_net_bps > *best_net
                    || ((detail.exec_net_bps - *best_net).abs() < 1e-9
                        && (item.total_score > best_item.total_score
                            || ((item.total_score - best_item.total_score).abs() < 1e-9
                                && item.cand.base_symbol < best_item.cand.base_symbol)))
            }
        };
        if is_better {
            best_ready = Some((detail.exec_net_bps, item, candidate_inst, detail, skey));
        }
    }

    if let Some((_net, item, candidate_inst, detail, win_skey)) = best_ready {
        {
            let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(st) = states.get_mut(&win_skey) {
                st.clear();
            }
        }
        log_auto_pool_ready(deps, inst, &candidate_inst, pool.len(), now);
        set_stats_spread_live(
            deps,
            &inst.id,
            Some(SpreadLiveSummary {
                phase: "monitoring".to_string(),
                midline_bps: Some(item.prof.midline_bps),
                upper_bps: Some(item.prof.upper_bps),
                lower_bps: Some(item.prof.lower_bps),
                close_only: candidate_inst.params.close_only,
            }),
        );
        set_status_note(
            deps,
            &inst.id,
            candidate_inst.active_symbol.as_ref().map(|sym| {
                format!(
                    "自动执行：{sym}（净 {:.1}bps | 轨 {:.1}/+{:.1}/-{:.1} | 预期 {:.1}bp/天）",
                    detail.exec_net_bps,
                    item.prof.midline_bps,
                    item.prof.upper_bps,
                    item.prof.lower_bps,
                    item.total_score
                )
            }),
        );
        let eff_lev = if candidate_inst.params.leverage_a >= 1.0
            && candidate_inst.params.leverage_b >= 1.0
        {
            candidate_inst
                .params
                .leverage_a
                .min(candidate_inst.params.leverage_b)
        } else {
            item.cand.max_leverage.unwrap_or(1).max(1) as f64
        };
        let eff_lev = if eff_lev.is_finite() { eff_lev.max(1.0) } else { 1.0 };
        let margin_per_leg = candidate_inst.params.margin_per_leg_usd.max(1.0);
        let notional_per_leg = (margin_per_leg * eff_lev).max(0.0);
        let exp_bps_day = if item.prof.expected_bps_per_day.is_finite() {
            item.prof.expected_bps_per_day.max(0.0)
        } else {
            0.0
        };
        let single_trip_bps = premium::conservative_single_trip_bps(
            item.prof.upper_bps,
            item.prof.lower_bps,
        );
        let spr_usd_per_h = if single_trip_bps >= 0.0 {
            (exp_bps_day / 10_000.0) * notional_per_leg / 24.0
        } else {
            0.0
        };
        let rt_per_day = if item.prof.min_freq_per_day.is_finite() && single_trip_bps >= 0.0 {
            item.prof.min_freq_per_day.max(0.0)
        } else {
            0.0
        };
        let vol_usd_per_h = if rt_per_day > 0.0 {
            let hold_h = (24.0 / rt_per_day.max(0.5)).clamp(0.08, 24.0);
            (4.0 * notional_per_leg) / hold_h
        } else {
            0.0
        };
        deps.pair_leases.update_top_bid_at(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            crate::strategy::arbiter::LeaseBidInput {
                strategy_id: &inst.id,
                kind: &inst.kind,
                symbol: &item.cand.base_symbol,
                score: spr_usd_per_h,
                vol_usd_per_h,
                pair_margin_usd: 2.0 * margin_per_leg,
                actionable_now: master_on && !inst.record_only && !sibling_blocked,
            },
            now,
        );
        return Some(ResolvedSpreadAuto {
            inst: candidate_inst,
            precomputed: Some(detail.intents),
            lease: None,
        });
    }

    deps.pair_leases.clear_bid(
        &inst.leg_a.account_id,
        &inst.leg_b.account_id,
        &inst.id,
    );

    if let Some(sel) = best_idle {
        log_auto_pool_ready(deps, inst, &sel, pool.len(), now);
        set_stats_spread_live(
            deps,
            &inst.id,
            Some(SpreadLiveSummary {
                phase: "monitoring".to_string(),
                midline_bps: Some(sel.params.midline_bps),
                upper_bps: Some(sel.params.upper_bps),
                lower_bps: Some(sel.params.lower_bps),
                close_only: sel.params.close_only,
            }),
        );
        return Some(ResolvedSpreadAuto {
            inst: sel,
            precomputed: None,
            lease: None,
        });
    }

    if ready_count > 0 {
        let note = if margin_blocked_count > 0 {
            format!("保证金不足（{margin_blocked_count} 个达标候选受限）")
        } else {
            format!("监控中（{ready_count} 个已录，0 个达标）")
        };
        let should_log = {
            let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
            let entry = stats.entry(inst.id.clone()).or_default();
            entry.status_phase = Some("monitoring".to_string());
            entry.status_note = Some(note.clone());
            if entry
                .last_ready_log_ms
                .is_none_or(|ts| now.saturating_sub(ts) >= 300_000)
            {
                entry.last_ready_log_ms = Some(now);
                true
            } else {
                false
            }
        };
        if should_log {
            log(
                deps,
                "info",
                format!("[监控中] 策略 {} {}", inst.display_tag(), note),
            );
        }
        return None;
    }

    let (best_sym, best_mins) = pool
        .iter()
        .enumerate()
        .map(|(idx, cand)| {
            let pk = format!(
                "{}|{}|{}|{}",
                inst.leg_a.exchange_id, cand.symbol_a, inst.leg_b.exchange_id, cand.symbol_b
            );
            (
                idx,
                cand.base_symbol.as_str(),
                premium::recent_minute_count(&deps.db, &pk, 24),
            )
        })
        .max_by(|(idx_a, _, mins_a), (idx_b, _, mins_b)| {
            mins_a.cmp(mins_b).then_with(|| idx_b.cmp(idx_a))
        })
        .map(|(_, sym, mins)| (sym, mins))
        .unwrap_or_else(|| (pool.first().map(|c| c.base_symbol.as_str()).unwrap_or(""), 0));
    let _ = best_sym;
    let note = format!("预热 {best_mins}/30m");
    {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let entry = stats.entry(inst.id.clone()).or_default();
        entry.status_phase = Some("recording".to_string());
        entry.status_note = Some(note.clone());
        entry.spread_live = None;
    }
    skip(deps, inst, &note);
    None
}

/// Check whether a candidate pair's required margin exceeds available USD after
/// subtracting active `MarginReservations` keyed by `effective_margin_key`.
/// When both legs share a wallet key, combines `margin_a + margin_b` against
/// `min(avail_a, avail_b) - reserved`.
pub(crate) fn insufficient_margin_with_reservations(
    margin_res: &crate::strategy::pool::MarginReservations,
    live_a: &crate::core::types::AccountLive,
    margin_a: f64,
    live_b: &crate::core::types::AccountLive,
    margin_b: f64,
) -> bool {
    if !margin_a.is_finite() || !margin_b.is_finite() || margin_a < 0.0 || margin_b < 0.0 {
        return true;
    }
    if live_a.available_usd.is_some_and(|v| !v.is_finite())
        || live_b.available_usd.is_some_and(|v| !v.is_finite())
    {
        return true;
    }
    let key_a = crate::strategy::pool::effective_margin_key(live_a);
    let key_b = crate::strategy::pool::effective_margin_key(live_b);
    if key_a == key_b {
        let reserved = margin_res.reserved_for(&key_a);
        match (live_a.available_usd, live_b.available_usd) {
            (Some(avail_a), Some(avail_b)) => {
                margin_a + margin_b > (avail_a.min(avail_b) - reserved).max(0.0) + 1e-9
            }
            (Some(avail_a), None) => margin_a + margin_b > (avail_a - reserved).max(0.0) + 1e-9,
            (None, Some(avail_b)) => margin_a + margin_b > (avail_b - reserved).max(0.0) + 1e-9,
            (None, None) => true,
        }
    } else {
        let res_a = margin_res.reserved_for(&key_a);
        let res_b = margin_res.reserved_for(&key_b);
        let insuff_a = live_a
            .available_usd
            .is_none_or(|avail_a| margin_a > (avail_a - res_a).max(0.0) + 1e-9);
        let insuff_b = live_b
            .available_usd
            .is_none_or(|avail_b| margin_b > (avail_b - res_b).max(0.0) + 1e-9);
        insuff_a || insuff_b
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_skips_symbol_claimed_by_other_strategy() {
        let mut claimed_a = HashSet::new();
        claimed_a.insert(("acc-a".to_string(), "BTC".to_string()));
        assert!(!should_recover_auto_candidate(&claimed_a, &AutoRecoveryCandidate { account_a: "acc-a", symbol_a: "BTC", flat_a: false, account_b: "acc-b", symbol_b: "io:BTC", flat_b: false }, |_, _| true));

        let mut claimed_b = HashSet::new();
        claimed_b.insert(("acc-b".to_string(), "io:BTC".to_string()));
        assert!(!should_recover_auto_candidate(&claimed_b, &AutoRecoveryCandidate { account_a: "acc-a", symbol_a: "BTC", flat_a: false, account_b: "acc-b", symbol_b: "io:BTC", flat_b: true }, |_, _| true));
    }

    #[test]
    fn recovery_skips_manual_single_leg_position_without_strategy_order() {
        let claimed = HashSet::new();
        assert!(!should_recover_auto_candidate(&claimed, &AutoRecoveryCandidate { account_a: "acc-a", symbol_a: "BTC", flat_a: false, account_b: "acc-b", symbol_b: "io:BTC", flat_b: true }, |_, _| false));
        assert!(!should_recover_auto_candidate(&claimed, &AutoRecoveryCandidate { account_a: "acc-a", symbol_a: "BTC", flat_a: true, account_b: "acc-b", symbol_b: "io:BTC", flat_b: false }, |_, _| false));
        assert!(!origin_matches_strategy("manual", "strat-1"));
        assert!(!origin_matches_strategy("strategy:strat-10", "strat-1"));
    }

    #[test]
    fn recovery_allows_dual_leg_and_strategy_owned_single_leg_positions() {
        let claimed = HashSet::new();
        // Both legs flat -> nothing to recover.
        assert!(!should_recover_auto_candidate(&claimed, &AutoRecoveryCandidate { account_a: "acc-a", symbol_a: "BTC", flat_a: true, account_b: "acc-b", symbol_b: "io:BTC", flat_b: true }, |_, _| true));
        // Both legs non-flat -> recover without needing order lookup.
        assert!(!should_recover_auto_candidate(&claimed, &AutoRecoveryCandidate { account_a: "acc-a", symbol_a: "BTC", flat_a: false, account_b: "acc-b", symbol_b: "io:BTC", flat_b: false }, |_, _| false));
        assert!(should_recover_auto_candidate(&claimed, &AutoRecoveryCandidate { account_a: "acc-a", symbol_a: "BTC", flat_a: false, account_b: "acc-b", symbol_b: "io:BTC", flat_b: false }, |acc, sym| acc == "acc-b" && sym == "io:BTC"));
        // Single-leg non-flat on leg A owned by strategy -> recover.
        assert!(should_recover_auto_candidate(&claimed, &AutoRecoveryCandidate { account_a: "acc-a", symbol_a: "BTC", flat_a: false, account_b: "acc-b", symbol_b: "io:BTC", flat_b: true }, |acc, sym| acc == "acc-a" && sym == "BTC"));
        // Single-leg non-flat on leg B owned by strategy -> recover.
        assert!(should_recover_auto_candidate(&claimed, &AutoRecoveryCandidate { account_a: "acc-a", symbol_a: "BTC", flat_a: true, account_b: "acc-b", symbol_b: "io:BTC", flat_b: false }, |acc, sym| acc == "acc-b" && sym == "io:BTC"));
        assert!(origin_matches_strategy("strategy:strat-1", "strat-1"));
        assert!(origin_matches_strategy("strategy:strat-1:rescue", "strat-1"));
    }

    #[test]
    fn cached_auto_pool_hit_misses_when_exchanges_change() {
        let now = crate::core::util::now_ms();
        let env = crate::strategy::testkit::pair_env(now, crate::strategy::testkit::input());
        let deps = RunnerDeps::new(
            env.exec.clone(),
            std::sync::Arc::clone(&env.db),
            Default::default(),
        );
        let mut inst = env.instance.clone();
        inst.leg_a.exchange_id = "hyperliquid".into();
        inst.leg_b.exchange_id = "entropy".into();
        let rank = crate::market::catalog::CommonSymbolRank {
            base_symbol: "BTC".into(),
            symbol_a: "BTC".into(),
            symbol_b: "io:BTC".into(),
            spread_bps: 10.0,
            max_leverage_a: Some(20),
            max_leverage_b: Some(20),
            max_leverage: Some(20),
            price_a: Some(90_000.0),
            price_b: Some(90_000.0),
            volume_24h_usd: Some(1_000_000.0),
        };
        deps.auto_pool_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                inst.id.clone(),
                AutoPoolCacheEntry {
                    ts_ms: now,
                    exchange_a: "hyperliquid".into(),
                    exchange_b: "entropy".into(),
                    extra_pair: None,
                    auto_pool_size: inst.params.effective_auto_pool_size(),
                    max_price_diff_bps_bits: inst.params.effective_max_price_diff_bps().to_bits(),
                    top5: vec![rank],
                },
            );
        assert!(cached_auto_pool_hit(&deps, &inst, &None, now + 1_000).is_some());
        inst.leg_b.exchange_id = "lighter".into();
        assert!(cached_auto_pool_hit(&deps, &inst, &None, now + 1_000).is_none());
    }

    #[test]
    fn sub_step_dust_between_half_and_full_step_unlocks_instead_of_holding() {
        let now = crate::core::util::now_ms();
        let mut inp = crate::strategy::testkit::input();
        inp.mode = "auto".to_string();
        // `pair_env` seeds both instruments with `step_size = 0.001`.
        let env = crate::strategy::testkit::pair_env(now, inp);
        // Lock active_symbol = Some("BTC") in DB and reload instance so leg symbols match DB.
        let mut inst = env.instance.clone();
        inst.active_symbol = Some("BTC".to_string());
        inst.leg_a.symbol = "BTC".to_string();
        inst.leg_b.symbol = "io:BTC".to_string();
        update_active_symbol(
            &env.db,
            &inst.id,
            Some("BTC".to_string()),
            Some("BTC".to_string()),
            Some("io:BTC".to_string()),
        )
        .unwrap();

        // Place sub-1-step dust (0.0007 in [0.5*step, 1.0*step) = [0.0005, 0.001)) on both legs:
        // old `is_flat` (0.5*step) would falsely lock `holding`; unified `is_flat_pos` (1.0*step)
        // must treat it as flat and release the `active_symbol` lock cleanly.
        let dust_pos = |sym: &str, side: &str| crate::core::types::LivePosition {
            symbol: sym.to_string(),
            side: side.to_string(),
            qty: 0.0007,
            entry_price: 90_000.0,
            mark_price: 90_000.0,
            unrealized_pnl: 0.0,
            liquidation_price: None,
            margin_used: None,
            is_isolated: None,
            leverage: None,
            cum_funding_usd: None,
        };
        {
            let map = env.exec.sync.live_map();
            let mut m = map.write().unwrap_or_else(|e| e.into_inner());
            m.insert(
                "acc-a".to_string(),
                crate::strategy::testkit::live_account(
                    "acc-a",
                    "hyperliquid",
                    vec![dust_pos("BTC", "long")],
                    now,
                ),
            );
            m.insert(
                "acc-b".to_string(),
                crate::strategy::testkit::live_account(
                    "acc-b",
                    "entropy",
                    vec![dust_pos("io:BTC", "short")],
                    now,
                ),
            );
        }

        let deps = RunnerDeps::new(
            env.exec.clone(),
            std::sync::Arc::clone(&env.db),
            Default::default(),
        );
        let _ = resolve_auto(&deps, &inst, now);

        let phase = deps
            .stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&inst.id)
            .and_then(|s| s.status_phase.clone());
        assert_ne!(
            phase.as_deref(),
            Some("holding"),
            "[0.5*step, 1.0*step) dust must not lock holding phase"
        );
        let reloaded = crate::strategy::load_strategies(&env.db)
            .expect("reload strategies")
            .into_iter()
            .find(|s| s.id == inst.id)
            .expect("instance exists");
        assert!(
            reloaded.active_symbol.is_none(),
            "[0.5*step, 1.0*step) dust must unlock active_symbol in DB"
        );
    }

    #[test]
    fn manual_mode_pins_strategy_owner_even_when_page_data_pins_same_key() {
        let now = crate::core::util::now_ms();
        let mut inp = crate::strategy::testkit::input();
        inp.mode = "manual".to_string();
        let env = crate::strategy::testkit::pair_env(now, inp);
        let inst = env.instance.clone();
        let key_a = (inst.leg_a.exchange_id.clone(), inst.leg_a.symbol.clone());
        let key_b = (inst.leg_b.exchange_id.clone(), inst.leg_b.symbol.clone());
        env.exec
            .streams
            .ensure_wanted_for("page:data", vec![key_a.clone(), key_b.clone()]);
        let owner = format!("strategy:{}", inst.id);
        assert!(!env.exec.streams.is_wanted_by(&owner, &key_a));
        assert!(!env.exec.streams.is_wanted_by(&owner, &key_b));

        let deps = RunnerDeps::new(
            env.exec.clone(),
            std::sync::Arc::clone(&env.db),
            Default::default(),
        );
        let _ = resolve_auto(&deps, &inst, now);

        assert!(
            env.exec.streams.is_wanted_by(&owner, &key_a),
            "manual mode must hold its own strategy owner pin on leg A"
        );
        assert!(
            env.exec.streams.is_wanted_by(&owner, &key_b),
            "manual mode must hold its own strategy owner pin on leg B"
        );
    }

    #[test]
    fn flat_unlock_clears_stale_open_rounds() {
        let now = crate::core::util::now_ms();
        let mut inp = crate::strategy::testkit::input();
        inp.mode = "auto".to_string();
        let env = crate::strategy::testkit::pair_env(now, inp);
        let mut inst = env.instance.clone();
        inst.active_symbol = Some("BTC".to_string());
        inst.leg_a.symbol = "BTC".to_string();
        inst.leg_b.symbol = "io:BTC".to_string();
        update_active_symbol(
            &env.db,
            &inst.id,
            Some("BTC".to_string()),
            Some("BTC".to_string()),
            Some("io:BTC".to_string()),
        )
        .expect("lock active symbol");

        let deps = RunnerDeps::new(
            env.exec.clone(),
            std::sync::Arc::clone(&env.db),
            Default::default(),
        );
        crate::strategy::round_tracker::mutate_and_persist_open_rounds(
            &deps.db,
            &deps.open_rounds,
            |rounds| {
                rounds.insert(
                    inst.id.clone(),
                    crate::strategy::round_tracker::OpenRound {
                        opened_at: now - 60_000,
                        symbol: "BTC".to_string(),
                        exchange_a: inst.leg_a.exchange_id.clone(),
                        exchange_b: inst.leg_b.exchange_id.clone(),
                        entry_px_a: 90_000.0,
                        entry_px_b: 90_010.0,
                        qty: 0.01,
                        side_a: "sell".to_string(),
                        notional_usd: 900.0,
                        entry_fee_usd: 0.5,
                        partial_closed: false,
                        qty_a: None,
                        qty_b: None,
                        closed_tranche_notional_usd: 0.0,
                        closed_tranche_fee_usd: 0.0,
                        closed_tranche_pnl_usd: 0.0,
                    },
                );
            },
        );
        let _ = resolve_auto(&deps, &inst, now);

        assert!(
            !deps
                .open_rounds
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&inst.id),
            "flat unlock must remove stale open_rounds from memory"
        );
        assert!(
            !crate::strategy::round_tracker::load_open_rounds(&env.db).contains_key(&inst.id),
            "flat unlock must persist stale open_rounds removal to DB"
        );
    }

    #[test]
    fn empty_ranked_preserves_extra_pair_ws_pins() {
        let now = crate::core::util::now_ms();
        let mut inp = crate::strategy::testkit::input();
        inp.mode = "auto".to_string();
        let env = crate::strategy::testkit::pair_env(now, inp);
        let inst = env.instance.clone();
        let owner = format!("strategy:{}", inst.id);
        let key_a = (inst.leg_a.exchange_id.clone(), "BTC".to_string());
        let key_b = (inst.leg_b.exchange_id.clone(), "io:BTC".to_string());
        let stale_key = (inst.leg_a.exchange_id.clone(), "ETH".to_string());
        env.exec.streams.replace_wanted_for(
            &owner,
            vec![key_a.clone(), key_b.clone(), stale_key.clone()],
        );

        let deps = RunnerDeps::new(
            env.exec.clone(),
            std::sync::Arc::clone(&env.db),
            Default::default(),
        );
        let res = sync_auto_spread_pool_and_sample(
            &deps,
            &inst,
            Some(&[]),
            Some(("BTC", "io:BTC")),
            now,
        );
        assert!(res.is_empty());
        assert!(
            env.exec.streams.is_wanted_by(&owner, &key_a),
            "empty ranked with extra_pair must preserve leg A WS pin"
        );
        assert!(
            env.exec.streams.is_wanted_by(&owner, &key_b),
            "empty ranked with extra_pair must preserve leg B WS pin"
        );
        assert!(
            !env.exec.streams.is_wanted_by(&owner, &stale_key),
            "empty ranked with extra_pair must drop non-holding stale pins"
        );

        let res_none = sync_auto_spread_pool_and_sample(&deps, &inst, Some(&[]), None, now);
        assert!(res_none.is_empty());
        assert!(!env.exec.streams.is_wanted_by(&owner, &key_a));
        assert!(!env.exec.streams.is_wanted_by(&owner, &key_b));
    }

    #[test]
    fn recovery_acquires_lease_before_persisting_active_symbol() {
        let now = crate::core::util::now_ms();
        let mut inp = crate::strategy::testkit::input();
        inp.mode = "auto".to_string();
        let env = crate::strategy::testkit::pair_env(now, inp);
        let mut inst = env.instance.clone();
        inst.active_symbol = None;
        update_active_symbol(
            &env.db,
            &inst.id,
            None,
            Some(String::new()),
            Some(String::new()),
        )
        .expect("ensure unlocked in DB");

        let open_pos = |sym: &str, side: &str| crate::core::types::LivePosition {
            symbol: sym.to_string(),
            side: side.to_string(),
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
        {
            let map = env.exec.sync.live_map();
            let mut m = map.write().unwrap_or_else(|e| e.into_inner());
            m.insert(
                "acc-a".to_string(),
                crate::strategy::testkit::live_account(
                    "acc-a",
                    "hyperliquid",
                    vec![open_pos("BTC", "long")],
                    now,
                ),
            );
            m.insert(
                "acc-b".to_string(),
                crate::strategy::testkit::live_account(
                    "acc-b",
                    "entropy",
                    vec![open_pos("io:BTC", "short")],
                    now,
                ),
            );
        }

        let deps = RunnerDeps::new(
            env.exec.clone(),
            std::sync::Arc::clone(&env.db),
            Default::default(),
        );

        crate::strategy::round_tracker::mutate_and_persist_open_rounds(
            &deps.db,
            &deps.open_rounds,
            |map| {
                map.insert(
                    inst.id.clone(),
                    crate::strategy::round_tracker::OpenRound {
                        opened_at: now - 60_000,
                        symbol: "BTC".into(),
                        exchange_a: inst.leg_a.exchange_id.clone(),
                        exchange_b: inst.leg_b.exchange_id.clone(),
                        entry_px_a: 90000.0,
                        entry_px_b: 90000.0,
                        qty: 1.0,
                        side_a: "buy".into(),
                        notional_usd: 90000.0,
                        entry_fee_usd: 0.0,
                        partial_closed: false,
                        qty_a: Some(1.0),
                        qty_b: Some(1.0),
                        closed_tranche_notional_usd: 0.0,
                        closed_tranche_fee_usd: 0.0,
                        closed_tranche_pnl_usd: 0.0,
                    },
                );
            },
        );

        // 1) With a competing lease already held on the same (account, symbol) pair,
        //    resolve_auto must NOT persist active_symbol in SQLite and must return None.
        let mut rival = inst.clone();
        rival.id = "rival-inst".to_string();
        rival.leg_a.symbol = "BTC".to_string();
        rival.leg_b.symbol = "io:BTC".to_string();
        let rival_lease = runtime::try_acquire_auto_lease(&deps, &rival)
            .expect("rival should acquire initial lease");
        assert!(resolve_auto(&deps, &inst, now).is_none());
        let saved_while_contested = crate::strategy::load_strategies(&env.db)
            .expect("load strategies")
            .into_iter()
            .find(|s| s.id == inst.id)
            .expect("strategy exists");
        assert_eq!(
            saved_while_contested.active_symbol, None,
            "lease loser must never persist active_symbol to DB"
        );

        // 2) Once the competing lease is released, resolve_auto acquires the lease
        //    before persisting active_symbol, hands it back in ResolvedSpreadAuto::lease,
        //    and blocks rival from re-acquiring while the guard is alive.
        drop(rival_lease);
        let resolved = resolve_auto(&deps, &inst, now).expect("recovery must succeed once free");
        assert_eq!(resolved.inst.active_symbol.as_deref(), Some("BTC"));
        assert!(
            resolved.lease.is_some(),
            "recovery must return the acquired AutoLeaseGuard for the tick"
        );
        assert!(
            runtime::try_acquire_auto_lease(&deps, &rival).is_none(),
            "held recovery lease must exclude rival instances on the same pair"
        );
        let saved_after_win = crate::strategy::load_strategies(&env.db)
            .expect("load strategies")
            .into_iter()
            .find(|s| s.id == inst.id)
            .expect("strategy exists");
        assert_eq!(saved_after_win.active_symbol.as_deref(), Some("BTC"));
        drop(resolved);
    }

    #[test]
    fn auto_lock_holding_hydrates_vacant_pair_lease() {
        let now = crate::core::util::now_ms();
        let mut inp = crate::strategy::testkit::input();
        inp.mode = "auto".to_string();
        let env = crate::strategy::testkit::pair_env(now, inp);
        let mut inst = env.instance.clone();
        inst.active_symbol = Some("BTC".to_string());
        inst.leg_a.symbol = "BTC".to_string();
        inst.leg_b.symbol = "io:BTC".to_string();
        inst.record_only = false;
        let open_pos = |sym: &str, side: &str| crate::core::types::LivePosition {
            symbol: sym.to_string(),
            side: side.to_string(),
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
        {
            let map = env.exec.sync.live_map();
            let mut m = map.write().unwrap_or_else(|e| e.into_inner());
            m.insert(
                "acc-a".to_string(),
                crate::strategy::testkit::live_account(
                    "acc-a",
                    "hyperliquid",
                    vec![open_pos("BTC", "long")],
                    now,
                ),
            );
            m.insert(
                "acc-b".to_string(),
                crate::strategy::testkit::live_account(
                    "acc-b",
                    "entropy",
                    vec![open_pos("io:BTC", "short")],
                    now,
                ),
            );
        }
        let deps = RunnerDeps::new(
            env.exec.clone(),
            std::sync::Arc::clone(&env.db),
            Default::default(),
        );
        // Simulate post-restart vacant lease manager.
        assert!(deps
            .pair_leases
            .get(&inst.leg_a.account_id, &inst.leg_b.account_id)
            .is_none());
        let resolved = resolve_auto(&deps, &inst, now).expect("holding auto-lock resolves");
        assert_eq!(resolved.inst.active_symbol.as_deref(), Some("BTC"));
        let owner = deps
            .pair_leases
            .get(&inst.leg_a.account_id, &inst.leg_b.account_id)
            .expect("auto-lock holding must hydrate vacant pair lease");
        assert_eq!(owner.owner_strategy_id, inst.id);
    }

    #[test]
    fn insufficient_margin_with_reservations_combines_shared_wallet_and_subtracts_reserved() {
        let pool = std::sync::Arc::new(crate::strategy::pool::MarginReservations::default());
        let make_live = |account_id: &str, wallet_key: Option<&str>, avail: f64| {
            crate::core::types::AccountLive {
                account_id: account_id.to_string(),
                adapter_id: "hyperliquid".to_string(),
                wallet_key: wallet_key.map(|s| s.to_string()),
                status: "connected".to_string(),
                latency_ms: None,
                equity_usd: 1_000.0,
                available_usd: Some(avail),
                pnl_usd: Some(0.0),
                currency: "USDC".to_string(),
                positions: Vec::new(),
                error: None,
                source: "ws".to_string(),
                degraded: false,
                ts: 1_000,
            }
        };

        // Shared wallet: avail_min = 100, reserved = 60 -> eff = 40.
        // 25 + 20 = 45 > 40 => insufficient; 20 + 20 = 40 <= 40 => sufficient.
        let hl = make_live("hl-1", Some("0xshared"), 100.0);
        let entropy = make_live("entropy-1", Some("0xshared"), 120.0);
        let g = pool
            .try_reserve_pair("0xshared", 60.0, 100.0, "other", 0.0, 100.0)
            .expect("reserve 60 on shared wallet");
        assert!(insufficient_margin_with_reservations(&pool, &hl, 25.0, &entropy, 20.0));
        assert!(!insufficient_margin_with_reservations(&pool, &hl, 20.0, &entropy, 20.0));

        // Distinct accounts: leg A has 100 - 60 = 40, leg B has 50 - 0 = 50.
        let lighter = make_live("lighter-1", Some("0xlighter"), 50.0);
        assert!(insufficient_margin_with_reservations(&pool, &hl, 41.0, &lighter, 10.0));
        assert!(!insufficient_margin_with_reservations(&pool, &hl, 40.0, &lighter, 50.0));
        // Non-finite or negative margins / non-finite availability must fail closed (insufficient).
        assert!(insufficient_margin_with_reservations(&pool, &hl, f64::NAN, &lighter, 10.0));
        assert!(insufficient_margin_with_reservations(&pool, &hl, -1.0, &lighter, 10.0));
        assert!(insufficient_margin_with_reservations(&pool, &hl, f64::INFINITY, &lighter, 10.0));
        let nan_live = make_live("nan-1", Some("0xnan"), f64::NAN);
        assert!(insufficient_margin_with_reservations(&pool, &nan_live, 10.0, &lighter, 10.0));
        drop(g);
    }

    #[test]
    fn should_sample_sec_gates_within_same_second_and_fires_on_next() {
        let mut map = HashMap::new();
        assert!(should_sample_sec(&mut map, "db:s1".to_string(), 10_000));
        assert!(!should_sample_sec(&mut map, "db:s1".to_string(), 10_008));
        assert!(!should_sample_sec(&mut map, "db:s1".to_string(), 10_999));
        assert!(should_sample_sec(&mut map, "db:s1".to_string(), 11_000));
        assert!(should_sample_sec(&mut map, "db:s2".to_string(), 11_000));
    }

    #[test]
    fn ready_rank_cache_key_invalidates_on_minute_or_version_change() {
        let k1 = ReadyRankCacheKey {
            minute_bucket: 100,
            catalog_version: 5,
            account_a: "acc-a".to_string(),
            account_b: "acc-b".to_string(),
            exchange_a: "hyperliquid".to_string(),
            exchange_b: "lighter".to_string(),
            auto_pool_size: 200,
            max_price_diff_bits: 50.0_f64.to_bits(),
            fees_bps_bits: 4.0_f64.to_bits(),
            min_upper_bits: 10.0_f64.to_bits(),
            min_lower_bits: 10.0_f64.to_bits(),
            pool_len: 100,
            pool_hash: 42,
        };
        let mut k2 = k1.clone();
        assert_eq!(k1, k2);
        k2.minute_bucket = 101;
        assert_ne!(k1, k2);
        let mut k3 = k1.clone();
        k3.catalog_version = 6;
        assert_ne!(k1, k3);
        let mut k4 = k1.clone();
        k4.pool_len = 99;
        assert_ne!(k1, k4);
    }

    #[test]
    fn cached_claimed_account_symbols_invalidates_on_lease_change() {
        let now = crate::core::util::now_ms();
        let inp = crate::strategy::testkit::input();
        let env = crate::strategy::testkit::pair_env(now, inp);
        let deps = RunnerDeps::new(
            env.exec.clone(),
            std::sync::Arc::clone(&env.db),
            Default::default(),
        );
        let mut rival = env.instance.clone();
        rival.id = "rival-cache-test".to_string();
        rival.leg_a.symbol = "ETH".to_string();
        rival.leg_b.symbol = "io:ETH".to_string();

        let empty = cached_claimed_account_symbols(&deps, &env.instance.id, now);
        assert!(!empty.contains(&(rival.leg_a.account_id.clone(), "ETH".to_string())));

        let guard = runtime::try_acquire_auto_lease(&deps, &rival)
            .expect("rival should acquire auto lease");
        let with_lease = cached_claimed_account_symbols(&deps, &env.instance.id, now + 10);
        assert!(with_lease.contains(&(rival.leg_a.account_id.clone(), "ETH".to_string())));

        drop(guard);
        let after_drop = cached_claimed_account_symbols(&deps, &env.instance.id, now + 20);
        assert!(!after_drop.contains(&(rival.leg_a.account_id.clone(), "ETH".to_string())));
    }

    #[test]
    fn h1_3_closed_strategy_record_does_not_grant_ownership_while_open_round_does() {
        let now = crate::core::util::now_ms();
        let mut inp = crate::strategy::testkit::input();
        inp.mode = "auto".to_string();
        let env = crate::strategy::testkit::pair_env(now, inp);
        let inst = env.instance.clone();
        let deps = RunnerDeps::new(
            env.exec.clone(),
            std::sync::Arc::clone(&env.db),
            Default::default(),
        );
        env.db
            .save_strategy_record(&crate::data_engine::StrategyRecord {
                id: "rec-old-nvda".into(),
                strategy_id: inst.id.clone(),
                strategy_kind: "spread".into(),
                symbol: "NVDA".into(),
                exchange_a: inst.leg_a.exchange_id.clone(),
                exchange_b: inst.leg_b.exchange_id.clone(),
                opened_at: now - 3_600_000,
                closed_at: now - 1_800_000,
                notional_usd: 100.0,
                fee_usd: 0.05,
                net_pnl_usd: 0.10,
                return_pct: 0.10,
                close_reason: "signal_close".into(),
            })
            .expect("save historical record");
        assert!(
            !strategy_owns_leg_order(&deps, &inst.id, &inst.leg_a.account_id, "NVDA-USD", "NVDA"),
            "closed strategy_records must not cause false-positive ownership adoption"
        );
        // Even a closed/filled historical order in order_history must NOT grant ownership of a new manual position.
        let closed_ord = crate::core::types::OrderInfo {
            order_id: "hist-oid-1".into(),
            client_order_id: "hist-cloid-1".into(),
            exchange_id: inst.leg_a.exchange_id.clone(),
            account_id: inst.leg_a.account_id.clone(),
            symbol: "NVDA-USD".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            quantity: 1.0,
            price: Some(100.0),
            status: crate::core::types::OrderStatus::Filled,
            filled_quantity: 1.0,
            remaining_quantity: 0.0,
            average_fill_price: Some(100.0),
            error: None,
            origin: format!("strategy:{}", inst.id),
            created_at: now - 60_000,
            updated_at: now - 59_000,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
        };
        deps.db.save_order_history(&closed_ord);
        deps.db.flush_order_history().expect("flush historical order");
        assert!(
            !strategy_owns_leg_order(&deps, &inst.id, &inst.leg_a.account_id, "NVDA-USD", "NVDA"),
            "closed terminal order in order_history must not cause false-positive ownership adoption"
        );
        crate::strategy::round_tracker::mutate_and_persist_open_rounds(
            &deps.db,
            &deps.open_rounds,
            |map| {
                map.insert(
                    inst.id.clone(),
                    crate::strategy::round_tracker::OpenRound {
                        opened_at: now - 60_000,
                        symbol: "NVDA".into(),
                        exchange_a: inst.leg_a.exchange_id.clone(),
                        exchange_b: inst.leg_b.exchange_id.clone(),
                        entry_px_a: 135.0,
                        entry_px_b: 135.1,
                        qty: 1.0,
                        side_a: "sell".into(),
                        notional_usd: 135.05,
                        entry_fee_usd: 0.04,
                        partial_closed: false,
                        qty_a: Some(1.0),
                        qty_b: Some(1.0),
                        closed_tranche_notional_usd: 0.0,
                        closed_tranche_fee_usd: 0.0,
                        closed_tranche_pnl_usd: 0.0,
                    },
                );
            },
        );
        assert!(
            strategy_owns_leg_order(&deps, &inst.id, &inst.leg_a.account_id, "NVDA-USD", "NVDA"),
            "active open_rounds entry must immediately confirm ownership"
        );
    }
}

#[cfg(test)]
mod pr1_preempt_probe_tests {
    use super::*;
    use std::time::{Duration, Instant};
    use crate::strategy::guard::{BookSnapshot, MarketSpec};
    use crate::strategy::SpreadParams;

    fn make_book(bid: f64, ask: f64, ts: i64) -> BookSnapshot {
        BookSnapshot {
            bids: vec![(bid, 100.0)],
            asks: vec![(ask, 100.0)],
            last_update_ms: ts,
        }
    }

    fn make_spec() -> MarketSpec {
        MarketSpec {
            step_size: 0.001,
            tick_size: 0.01,
            min_notional: Some(5.0),
        }
    }

    fn make_params(persist_sec: f64) -> SpreadParams {
        SpreadParams {
            midline_bps: 0.0,
            upper_bps: 10.0,
            lower_bps: 10.0,
            fee_bps_a: 1.0,
            fee_bps_b: 1.0,
            persist_sec,
            margin_per_leg_usd: 100.0,
            leverage_a: 5.0,
            leverage_b: 5.0,
            take_fraction: 0.5,
            ..Default::default()
        }
    }

    fn caps() -> signal::VenuePairCaps {
        signal::VenuePairCaps {
            bbo_only: (false, false),
            fast_cancel: (false, false),
        }
    }

    #[test]
    fn pr1_max_gap_clamps_to_100_1500_and_quarter_persist() {
        assert_eq!(preempt_probe_max_gap_ms(0.0), 100);
        assert_eq!(preempt_probe_max_gap_ms(-5.0), 100);
        assert_eq!(preempt_probe_max_gap_ms(f64::NAN), 100);
        assert_eq!(preempt_probe_max_gap_ms(2.0), 500);
        assert_eq!(preempt_probe_max_gap_ms(4.0), 1000);
        assert_eq!(preempt_probe_max_gap_ms(10.0), 1500);
        assert_eq!(preempt_probe_max_gap_ms(100.0), 1500);
    }

    #[test]
    fn pr1_probe_requires_three_samples_and_persists_across_ticks() {
        let p = make_params(0.6); // persist_ms=600, max_gap=150ms
        let spec = make_spec();
        let t0 = Instant::now();
        let mut probe: Option<PreemptProbeState> = None;

        // Strong sell-A edge: bid_a=100.50 vs ask_b=100.00 (+50 bps > 12 bps)
        let eval_at = |probe: &mut Option<PreemptProbeState>, dt_ms: u64| {
            let now_ms = 10_000 + dt_ms as i64;
            let a = make_book(100.50, 100.55, now_ms);
            let b = make_book(99.95, 100.00, now_ms);
            step_preempt_probe(
                probe,
                signal::LegMarket { book: &a, spec: &spec },
                signal::LegMarket { book: &b, spec: &spec },
                &p,
                now_ms,
                t0 + Duration::from_millis(dt_ms),
                caps(),
            )
        };

        assert!(eval_at(&mut probe, 0).is_none());
        assert_eq!(probe.as_ref().unwrap().sample_count, 1);

        assert!(eval_at(&mut probe, 100).is_none());
        assert_eq!(probe.as_ref().unwrap().sample_count, 2);

        // Still below 600ms persist window even with >= 3 samples
        assert!(eval_at(&mut probe, 200).is_none());
        assert_eq!(probe.as_ref().unwrap().sample_count, 3);

        for dt in [300, 400, 500] {
            assert!(eval_at(&mut probe, dt).is_none());
        }
        // At 600ms, persist satisfied AND sample_count >= 3 -> fires!
        assert!(eval_at(&mut probe, 600).is_some());
        // Next tick at 700ms stays armed and continues firing (no 12s dominance reset)
        assert!(eval_at(&mut probe, 700).is_some());
    }

    #[test]
    fn pr1_probe_zero_persist_still_requires_three_consecutive_samples() {
        let p = make_params(0.0); // max_gap=100ms
        let spec = make_spec();
        let t0 = Instant::now();
        let mut probe: Option<PreemptProbeState> = None;

        for (i, dt) in [0u64, 50, 100].into_iter().enumerate() {
            let now_ms = 20_000 + dt as i64;
            let a = make_book(100.50, 100.55, now_ms);
            let b = make_book(99.95, 100.00, now_ms);
            let res = step_preempt_probe(
                &mut probe,
                signal::LegMarket { book: &a, spec: &spec },
                signal::LegMarket { book: &b, spec: &spec },
                &p,
                now_ms,
                t0 + Duration::from_millis(dt),
                caps(),
            );
            if i < 2 {
                assert!(res.is_none(), "sample {} must not fire before 3 samples", i + 1);
            } else {
                assert!(res.is_some(), "3rd consecutive sample must fire");
            }
        }
    }

    #[test]
    fn pr1_probe_resets_when_monotonic_gap_exceeds_max_gap_or_edge_vanishes() {
        let p = make_params(0.8); // persist_ms=800, max_gap=200ms
        let spec = make_spec();
        let t0 = Instant::now();
        let mut probe: Option<PreemptProbeState> = None;

        let a1 = make_book(100.50, 100.55, 30_000);
        let b1 = make_book(99.95, 100.00, 30_000);
        assert!(step_preempt_probe(
            &mut probe,
            signal::LegMarket { book: &a1, spec: &spec },
            signal::LegMarket { book: &b1, spec: &spec },
            &p,
            30_000,
            t0,
            caps(),
        ).is_none());
        assert_eq!(probe.as_ref().unwrap().sample_count, 1);

        // Gap = 250ms > max_gap(200ms): must reset arming timer & sample_count back to 1
        let a2 = make_book(100.50, 100.55, 30_250);
        let b2 = make_book(99.95, 100.00, 30_250);
        assert!(step_preempt_probe(
            &mut probe,
            signal::LegMarket { book: &a2, spec: &spec },
            signal::LegMarket { book: &b2, spec: &spec },
            &p,
            30_250,
            t0 + Duration::from_millis(250),
            caps(),
        ).is_none());
        let st = probe.as_ref().unwrap();
        assert_eq!(st.sample_count, 1);
        assert_eq!(st.spread.armed_at_ms, Some(30_250));

        // Edge vanishes: must clear armed state and reset sample_count to 0
        let a3 = make_book(100.00, 100.05, 30_350);
        let b3 = make_book(99.98, 100.02, 30_350);
        assert!(step_preempt_probe(
            &mut probe,
            signal::LegMarket { book: &a3, spec: &spec },
            signal::LegMarket { book: &b3, spec: &spec },
            &p,
            30_350,
            t0 + Duration::from_millis(350),
            caps(),
        ).is_none());
        let st = probe.as_ref().unwrap();
        assert_eq!(st.sample_count, 0);
        assert_eq!(st.spread.armed_at_ms, None);
    }

    #[test]
    fn pr1_nested_probe_map_retains_active_pairs_and_clears_by_strategy() {
        let map: std::sync::Arc<std::sync::Mutex<HashMap<String, HashMap<String, PreemptProbeState>>>> =
            Default::default();
        let now = Instant::now();
        {
            let mut g = map.lock().unwrap();
            let s1 = g.entry("s1".to_string()).or_default();
            s1.insert("pair_active".to_string(), PreemptProbeState {
                spread: signal::SpreadState::default(),
                last_seen: now,
                sample_count: 2,
            });
            s1.insert("pair_dropped".to_string(), PreemptProbeState {
                spread: signal::SpreadState::default(),
                last_seen: now,
                sample_count: 4,
            });
            let s2 = g.entry("s2".to_string()).or_default();
            s2.insert("pair_other".to_string(), PreemptProbeState {
                spread: signal::SpreadState::default(),
                last_seen: now,
                sample_count: 3,
            });
        }
        // Retain only active pairs for s1
        let active: HashSet<String> = ["pair_active".to_string()].into_iter().collect();
        {
            let mut g = map.lock().unwrap();
            if let Some(m) = g.get_mut("s1") {
                m.retain(|k, _| active.contains(k));
            }
            assert!(g["s1"].contains_key("pair_active"));
            assert!(!g["s1"].contains_key("pair_dropped"));
            assert!(g["s2"].contains_key("pair_other"));
            // Clearing s1 leaves s2 untouched
            g.remove("s1");
            assert!(!g.contains_key("s1"));
            assert!(g.contains_key("s2"));
        }
    }
}
