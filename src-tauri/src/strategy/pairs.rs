//! AB-leg multi-strategy pair containers (`StrategyPair`).
//!
//! Persisted in SQLite `settings` under key `"strategy_pairs"` (JSON array)
//! with a generation-tracked in-memory cache (`PAIRS_CACHE`) so hot-path
//! `is_master_enabled_for_instance` calls execute in O(1) without touching SQLite.
//!
//! Lock hierarchy invariant: whenever both strategy config and pair config locks
//! are acquired, callers MUST acquire `STRATEGY_CFG_LOCK` before `PAIRS_CFG_LOCK`.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, RwLock};

use serde::{Deserialize, Serialize};

use crate::core::types::LegRef;
use crate::core::util::{now_ms, read_recover, write_recover};
use crate::data_engine::DataEngine;
use crate::market::sync::SyncManager;

use super::{StrategyInstance, StrategyView};

const PAIRS_SETTINGS_KEY: &str = "strategy_pairs";

static PAIRS_CFG_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
static PAIRS_CACHE_GEN: AtomicU64 = AtomicU64::new(1);

type PairsCacheMap = HashMap<PathBuf, (u64, Vec<StrategyPair>)>;
static PAIRS_CACHE: OnceLock<RwLock<PairsCacheMap>> = OnceLock::new();

pub(crate) fn pairs_cfg_lock() -> std::sync::MutexGuard<'static, ()> {
    PAIRS_CFG_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

fn pairs_cache() -> &'static RwLock<PairsCacheMap> {
    PAIRS_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Invalidate the cached pair list for `db` (or all DBs when testing).
pub fn invalidate_pairs_cache(db: &DataEngine) {
    PAIRS_CACHE_GEN.fetch_add(1, Ordering::AcqRel);
    let mut map = write_recover(pairs_cache());
    map.remove(&db.paths.db_path);
}

fn update_pairs_cache_unlocked(db: &DataEngine, pairs: &[StrategyPair]) {
    let gen = PAIRS_CACHE_GEN.fetch_add(1, Ordering::AcqRel) + 1;
    let mut map = write_recover(pairs_cache());
    map.insert(db.paths.db_path.clone(), (gen, pairs.to_vec()));
}

/// Canonical, order-independent key for an AB account pair.
pub fn canonical_pair_key(acc_a: &str, acc_b: &str) -> String {
    let a = acc_a.trim();
    let b = acc_b.trim();
    if a <= b {
        format!("{a}|{b}")
    } else {
        format!("{b}|{a}")
    }
}

/// Persisted AB-leg container holding 0..N sub-strategies (at most 1 per `kind`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct StrategyPair {
    pub id: String,
    pub leg_a: LegRef,
    pub leg_b: LegRef,
    #[serde(default = "default_master_enabled")]
    pub master_enabled: bool,
    #[cfg_attr(test, ts(type = "number"))]
    pub created_at: i64,
}

fn default_master_enabled() -> bool {
    true
}

impl StrategyPair {
    pub fn pair_key(&self) -> String {
        canonical_pair_key(&self.leg_a.account_id, &self.leg_b.account_id)
    }

    pub fn display_tag(&self) -> String {
        let ex_a = crate::core::util::exchange_label(&self.leg_a.exchange_id);
        let ex_b = crate::core::util::exchange_label(&self.leg_b.exchange_id);
        format!("{ex_a} ↔ {ex_b}")
    }
}

/// Frontend view of an AB-leg container with its child strategies and live lease info.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyPairView {
    pub id: String,
    pub leg_a: LegRef,
    pub leg_b: LegRef,
    pub master_enabled: bool,
    pub created_at: i64,
    pub lease_owner_strategy_id: Option<String>,
    pub lease_owner_kind: Option<String>,
    pub lease_symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub persisted_active_symbol: Option<String>,
    pub strategies: Vec<StrategyView>,
}

pub(crate) fn load_pairs_unlocked(db: &DataEngine) -> Result<Vec<StrategyPair>, String> {
    match db.get_setting(PAIRS_SETTINGS_KEY)? {
        None => Ok(Vec::new()),
        Some(raw) => serde_json::from_str(&raw)
            .map_err(|e| format!("AB 腿策略组配置损坏，无法解析：{e}")),
    }
}

fn store_pairs_unlocked(db: &DataEngine, list: &[StrategyPair]) -> Result<(), String> {
    let raw = serde_json::to_string(list)
        .map_err(|e| format!("AB 腿策略组配置序列化失败：{e}"))?;
    db.set_setting(PAIRS_SETTINGS_KEY, &raw)?;
    update_pairs_cache_unlocked(db, list);
    Ok(())
}

/// One-time startup migration: group any legacy `StrategyInstance` records lacking
/// a valid `pair_id` into AB-leg containers under the strict lock order
/// `STRATEGY_CFG_LOCK -> PAIRS_CFG_LOCK`.
///
/// Never mutates `master_enabled` of an already existing `StrategyPair`.
pub fn migrate_legacy_pairs_on_startup(db: &DataEngine) -> Result<Vec<StrategyPair>, String> {
    let _strat_guard = super::strategy_cfg_lock();
    let _pairs_guard = pairs_cfg_lock();
    let strategies = super::load_strategies_unlocked(db)?;
    let mut pairs = load_pairs_unlocked(db)?;
    let mut pairs_changed = false;

    let mut by_key: HashMap<String, usize> = pairs
        .iter()
        .enumerate()
        .map(|(idx, p)| (p.pair_key(), idx))
        .collect();
    let mut by_id: HashMap<String, usize> = pairs
        .iter()
        .enumerate()
        .map(|(idx, p)| (p.id.clone(), idx))
        .collect();

    let mut strategy_pair_updates: Vec<(String, String)> = Vec::new();
    for inst in &strategies {
        let key = canonical_pair_key(&inst.leg_a.account_id, &inst.leg_b.account_id);
        let valid_existing = inst
            .pair_id
            .as_deref()
            .and_then(|pid| by_id.get(pid).copied())
            .filter(|&idx| pairs[idx].pair_key() == key);
        if valid_existing.is_some() {
            continue;
        }
        let pair_id = if let Some(&idx) = by_key.get(&key) {
            pairs[idx].id.clone()
        } else {
            let new_id = uuid::Uuid::new_v4().to_string();
            let pair = StrategyPair {
                id: new_id.clone(),
                leg_a: LegRef {
                    account_id: inst.leg_a.account_id.clone(),
                    exchange_id: inst.leg_a.exchange_id.clone(),
                    symbol: String::new(),
                },
                leg_b: LegRef {
                    account_id: inst.leg_b.account_id.clone(),
                    exchange_id: inst.leg_b.exchange_id.clone(),
                    symbol: String::new(),
                },
                master_enabled: inst.enabled,
                created_at: inst.created_at,
            };
            let idx = pairs.len();
            pairs.push(pair);
            by_key.insert(key, idx);
            by_id.insert(new_id.clone(), idx);
            pairs_changed = true;
            new_id
        };
        strategy_pair_updates.push((inst.id.clone(), pair_id));
    }

    if pairs_changed {
        store_pairs_unlocked(db, &pairs)?;
    } else {
        update_pairs_cache_unlocked(db, &pairs);
    }

    if !strategy_pair_updates.is_empty() {
        super::assign_strategy_pair_ids_locked(db, &strategy_pair_updates)?;
    }

    Ok(pairs)
}

/// Pure read-only cached lookup of persisted pairs (zero SQLite I/O on cache hit).
pub fn load_pairs_cached(db: &DataEngine) -> Result<Vec<StrategyPair>, String> {
    let gen_before = PAIRS_CACHE_GEN.load(Ordering::Acquire);
    {
        let map = read_recover(pairs_cache());
        if let Some((cached_gen, list)) = map.get(&db.paths.db_path) {
            if *cached_gen == gen_before {
                return Ok(list.clone());
            }
        }
    }
    let _guard = pairs_cfg_lock();
    let gen_locked = PAIRS_CACHE_GEN.load(Ordering::Acquire);
    let pairs = load_pairs_unlocked(db)?;
    let mut map = write_recover(pairs_cache());
    if PAIRS_CACHE_GEN.load(Ordering::Acquire) == gen_locked {
        map.insert(db.paths.db_path.clone(), (gen_locked, pairs.clone()));
    }
    Ok(pairs)
}

/// Fast pure read of persisted pairs without any migration writes.
pub fn load_pairs(db: &DataEngine) -> Result<Vec<StrategyPair>, String> {
    load_pairs_cached(db)
}

/// Check whether `pair_id` (or canonical account pair) has `master_enabled == true`.
///
/// **Fail-closed**: if the pair configuration cannot be read or is corrupted,
/// returns `false` so new openings are paused rather than silently bypassing the breaker.
pub fn is_master_enabled_for_instance(db: &DataEngine, inst: &StrategyInstance) -> bool {
    let pairs = match load_pairs_cached(db) {
        Ok(list) => list,
        Err(e) => {
            tracing::error!("读取策略组总闸失败，fail-closed 暂停新开仓: {e}");
            return false;
        }
    };
    if let Some(pid) = inst.pair_id.as_deref() {
        if let Some(p) = pairs.iter().find(|p| p.id == pid) {
            return p.master_enabled;
        }
        // Fail-closed: a strategy explicitly bound to a pair_id whose record is missing
        // must never silently bypass the master breaker.
        tracing::warn!("策略 {} 绑定的策略组 {} 不存在，fail-closed 暂停新开仓", inst.id, pid);
        return false;
    }
    let key = canonical_pair_key(&inst.leg_a.account_id, &inst.leg_b.account_id);
    pairs
        .iter()
        .find(|p| p.pair_key() == key)
        .map(|p| p.master_enabled)
        .unwrap_or(true)
}

/// Create a new AB-leg container after validating both accounts and checking
/// cross-container account exclusivity under `STRATEGY_CFG_LOCK -> PAIRS_CFG_LOCK`.
pub fn create_pair(
    db: &DataEngine,
    sync: &SyncManager,
    mut leg_a: LegRef,
    mut leg_b: LegRef,
) -> Result<StrategyPair, String> {
    leg_a.symbol.clear();
    leg_b.symbol.clear();
    super::validate_legs_public(sync, db, &leg_a, &leg_b)?;

    let _strat_guard = super::strategy_cfg_lock();
    let _pairs_guard = pairs_cfg_lock();

    // Re-verify both accounts still exist in SQLite under the config lock (closes delete_account TOCTOU).
    if db.get_account(&leg_a.account_id)?.is_none() {
        return Err("A 腿账户不存在或已被删除".to_string());
    }
    if db.get_account(&leg_b.account_id)?.is_none() {
        return Err("B 腿账户不存在或已被删除".to_string());
    }

    let mut pairs = load_pairs_unlocked(db)?;
    let mut used_accounts: HashSet<String> = HashSet::new();
    for p in &pairs {
        used_accounts.insert(p.leg_a.account_id.clone());
        used_accounts.insert(p.leg_b.account_id.clone());
    }
    if used_accounts.contains(&leg_a.account_id) {
        return Err("账户冲突：A 腿账户已被其他 AB 腿策略组占用".to_string());
    }
    if used_accounts.contains(&leg_b.account_id) {
        return Err("账户冲突：B 腿账户已被其他 AB 腿策略组占用".to_string());
    }

    let pair = StrategyPair {
        id: uuid::Uuid::new_v4().to_string(),
        leg_a,
        leg_b,
        master_enabled: true,
        created_at: now_ms(),
    };
    pairs.push(pair.clone());
    store_pairs_unlocked(db, &pairs)?;
    Ok(pair)
}

/// Ensure a pair container exists for `(leg_a, leg_b)` while caller already holds
/// `STRATEGY_CFG_LOCK`.
///
/// Enforces:
/// 1. If `requested_pair_id` is supplied, that pair must exist AND match `canonical_pair_key(leg_a, leg_b)`.
/// 2. Creating an implicit pair enforces cross-pair account exclusivity and DB account existence.
///
/// Atomically validate target legs (optionally ignoring an orphaned previous pair
/// that belongs solely to the strategy being edited) and commit pair changes in a
/// single `PAIRS_CFG_LOCK` write. Any validation error performs ZERO SQLite writes.
pub(crate) fn rebind_or_ensure_pair_for_legs_locked(
    db: &DataEngine,
    requested_pair_id: Option<&str>,
    leg_a: &LegRef,
    leg_b: &LegRef,
    default_master: bool,
    orphan_prev_pair_id: Option<&str>,
) -> Result<String, String> {
    let _pairs_guard = pairs_cfg_lock();
    let pairs = load_pairs_unlocked(db)?;
    let mut next_pairs = pairs.clone();
    let mut dirty = false;
    if let Some(old_pid) = orphan_prev_pair_id.filter(|s| !s.trim().is_empty()) {
        let before = next_pairs.len();
        next_pairs.retain(|p| p.id != old_pid);
        if next_pairs.len() < before {
            dirty = true;
        }
    }
    let key = canonical_pair_key(&leg_a.account_id, &leg_b.account_id);

    if let Some(pid) = requested_pair_id.filter(|s| !s.trim().is_empty()) {
        let Some(p) = next_pairs.iter().find(|p| p.id == pid) else {
            return Err(format!("指定的策略组不存在或已被删除：{pid}"));
        };
        if p.pair_key() != key {
            return Err("策略组与策略账户腿不匹配，请重新选择策略组".to_string());
        }
        let resolved = p.id.clone();
        if dirty {
            store_pairs_unlocked(db, &next_pairs)?;
        }
        return Ok(resolved);
    }

    if let Some(p) = next_pairs.iter().find(|p| p.pair_key() == key) {
        let resolved = p.id.clone();
        if dirty {
            store_pairs_unlocked(db, &next_pairs)?;
        }
        return Ok(resolved);
    }

    for p in &next_pairs {
        if p.leg_a.account_id == leg_a.account_id
            || p.leg_b.account_id == leg_a.account_id
            || p.leg_a.account_id == leg_b.account_id
            || p.leg_b.account_id == leg_b.account_id
        {
            return Err(format!(
                "账户已被策略组 {} 占用，无法跨组复用",
                p.display_tag()
            ));
        }
    }

    if db.get_account(&leg_a.account_id)?.is_none() {
        return Err("A 腿账户不存在或已被删除".to_string());
    }
    if db.get_account(&leg_b.account_id)?.is_none() {
        return Err("B 腿账户不存在或已被删除".to_string());
    }

    let new_id = uuid::Uuid::new_v4().to_string();
    let pair = StrategyPair {
        id: new_id.clone(),
        leg_a: LegRef {
            account_id: leg_a.account_id.clone(),
            exchange_id: leg_a.exchange_id.clone(),
            symbol: String::new(),
        },
        leg_b: LegRef {
            account_id: leg_b.account_id.clone(),
            exchange_id: leg_b.exchange_id.clone(),
            symbol: String::new(),
        },
        master_enabled: default_master,
        created_at: now_ms(),
    };
    next_pairs.push(pair);
    store_pairs_unlocked(db, &next_pairs)?;
    Ok(new_id)
}

#[cfg(test)]
pub(crate) fn ensure_pair_for_legs_locked(
    db: &DataEngine,
    requested_pair_id: Option<&str>,
    leg_a: &LegRef,
    leg_b: &LegRef,
    default_master: bool,
) -> Result<String, String> {
    rebind_or_ensure_pair_for_legs_locked(db, requested_pair_id, leg_a, leg_b, default_master, None)
}

/// Flip the master breaker of one AB-leg container without touching child
/// strategies' remembered `enabled` flags.
pub fn set_pair_enabled(
    db: &DataEngine,
    pair_id: &str,
    enabled: bool,
) -> Result<StrategyPair, String> {
    let _guard = pairs_cfg_lock();
    let mut pairs = load_pairs_unlocked(db)?;
    let Some(slot) = pairs.iter_mut().find(|p| p.id == pair_id) else {
        return Err(format!("策略组不存在：{pair_id}"));
    };
    slot.master_enabled = enabled;
    let out = slot.clone();
    store_pairs_unlocked(db, &pairs)?;
    Ok(out)
}

/// Disable master breaker on all pairs (called by `disable_all_strategies`).
pub fn disable_all_pairs_db_only(db: &DataEngine) -> Result<usize, String> {
    let _guard = pairs_cfg_lock();
    let mut pairs = load_pairs_unlocked(db)?;
    let mut changed = 0usize;
    for p in &mut pairs {
        if p.master_enabled {
            p.master_enabled = false;
            changed += 1;
        }
    }
    if changed > 0 {
        store_pairs_unlocked(db, &pairs)?;
    }
    Ok(changed)
}

/// Atomically disable all strategy pairs and all enabled child strategies in one
/// SQLite transaction under strict lock order `STRATEGY_CFG_LOCK -> PAIRS_CFG_LOCK`.
pub(crate) fn disable_all_pairs_and_strategies_atomic(
    db: &DataEngine,
) -> Result<Vec<String>, String> {
    let _cfg_guard = super::strategy_cfg_lock();
    let _pairs_guard = pairs_cfg_lock();
    let mut strategies = super::load_strategies_unlocked(db)?;
    let mut pairs = load_pairs_unlocked(db)?;
    let mut disabled_ids = Vec::new();
    for inst in &mut strategies {
        if inst.enabled {
            inst.enabled = false;
            disabled_ids.push(inst.id.clone());
        }
    }
    let mut pairs_changed = 0usize;
    for p in &mut pairs {
        if p.master_enabled {
            p.master_enabled = false;
            pairs_changed += 1;
        }
    }
    if disabled_ids.is_empty() && pairs_changed == 0 {
        return Ok(disabled_ids);
    }
    let strats_raw = serde_json::to_string(&strategies)
        .map_err(|e| format!("策略配置序列化失败：{e}"))?;
    let pairs_raw = serde_json::to_string(&pairs)
        .map_err(|e| format!("AB 腿策略组配置序列化失败：{e}"))?;
    db.set_settings_atomic(&[
        (super::SETTINGS_KEY, &strats_raw),
        (PAIRS_SETTINGS_KEY, &pairs_raw),
    ])?;
    update_pairs_cache_unlocked(db, &pairs);
    Ok(disabled_ids)
}

/// Atomically persist remaining strategies and delete the pair record in one SQLite
/// transaction while caller already holds `STRATEGY_CFG_LOCK -> PAIRS_CFG_LOCK`.
pub(crate) fn delete_pair_and_strategies_atomic_unlocked(
    db: &DataEngine,
    pair_id: &str,
    remaining_strategies: &[StrategyInstance],
) -> Result<StrategyPair, String> {
    let mut pairs = load_pairs_unlocked(db)?;
    let Some(pos) = pairs.iter().position(|p| p.id == pair_id) else {
        return Err(format!("策略组不存在：{pair_id}"));
    };
    let removed = pairs.remove(pos);
    let strats_raw = serde_json::to_string(remaining_strategies)
        .map_err(|e| format!("策略配置序列化失败：{e}"))?;
    let pairs_raw = serde_json::to_string(&pairs)
        .map_err(|e| format!("AB 腿策略组配置序列化失败：{e}"))?;
    db.set_settings_atomic(&[
        (super::SETTINGS_KEY, &strats_raw),
        (PAIRS_SETTINGS_KEY, &pairs_raw),
    ])?;
    update_pairs_cache_unlocked(db, &pairs);
    Ok(removed)
}

/// Remove a pair container record from SQLite while caller already holds `PAIRS_CFG_LOCK`.
pub(crate) fn delete_pair_record_unlocked(
    db: &DataEngine,
    pair_id: &str,
) -> Result<StrategyPair, String> {
    let mut pairs = load_pairs_unlocked(db)?;
    let Some(pos) = pairs.iter().position(|p| p.id == pair_id) else {
        return Err(format!("策略组不存在：{pair_id}"));
    };
    let removed = pairs.remove(pos);
    store_pairs_unlocked(db, &pairs)?;
    Ok(removed)
}

/// Remove a pair container record from SQLite (caller deletes child strategies first).
pub fn delete_pair_record(db: &DataEngine, pair_id: &str) -> Result<StrategyPair, String> {
    let _guard = pairs_cfg_lock();
    delete_pair_record_unlocked(db, pair_id)
}

/// Return the display tag of the first pair container referencing `account_id`
/// while caller already holds `PAIRS_CFG_LOCK`.
pub(crate) fn pair_referencing_account_unlocked(
    db: &DataEngine,
    account_id: &str,
) -> Result<Option<String>, String> {
    let pairs = load_pairs_unlocked(db)?;
    Ok(pairs
        .iter()
        .find(|p| p.leg_a.account_id == account_id || p.leg_b.account_id == account_id)
        .map(|p| p.display_tag()))
}

/// Return the display tag of the first pair container referencing `account_id`.
pub fn pair_referencing_account(
    db: &DataEngine,
    account_id: &str,
) -> Result<Option<String>, String> {
    let pairs = load_pairs_cached(db)?;
    Ok(pairs
        .iter()
        .find(|p| p.leg_a.account_id == account_id || p.leg_b.account_id == account_id)
        .map(|p| p.display_tag()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_pair_key_is_order_independent() {
        assert_eq!(
            canonical_pair_key("acc-a", "acc-b"),
            canonical_pair_key("acc-b", "acc-a")
        );
    }

    fn make_test_db() -> (std::path::PathBuf, DataEngine) {
        let root = std::env::temp_dir().join(format!("deun_pairs_prop_{}", uuid::Uuid::new_v4()));
        let data_dir = root.join("data");
        let paths = crate::portable::PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root.clone(),
            data_dir,
        };
        let db = DataEngine::open(paths).unwrap();
        for i in 0..6 {
            let acc = crate::store::accounts::AccountRow {
                id: format!("acc-{i}"),
                label: format!("Acc {i}"),
                exchange_id: "hyperliquid".into(),
                masked_identifier: format!("0x{i}"),
                created_at: 1,
                updated_at: 1,
                status: "connected".into(),
                credential_configured: true,
                maker_fee_pct: 0.015,
                taker_fee_pct: 0.045,
            };
            db.insert_account(&acc).unwrap();
        }
        (root, db)
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(32))]
        #[test]
        fn prop_pair_operations_preserve_account_disjointness_and_fail_closed(
            ops in proptest::collection::vec((0u8..5, 0usize..6, 0usize..6), 1..20)
        ) {
            let (root, db) = make_test_db();
            let mut created_ids: Vec<String> = Vec::new();
            let mut deleted_ids: std::collections::HashSet<String> = std::collections::HashSet::new();

            for (op, a_idx, b_idx) in ops {
                let acc_a = format!("acc-{a_idx}");
                let acc_b = format!("acc-{b_idx}");
                let leg_a = LegRef { account_id: acc_a.clone(), exchange_id: "hyperliquid".into(), symbol: String::new() };
                let leg_b = LegRef { account_id: acc_b.clone(), exchange_id: "hyperliquid".into(), symbol: String::new() };
                match op {
                    0 => {
                        if acc_a != acc_b {
                            if let Ok(pid) = ensure_pair_for_legs_locked(&db, None, &leg_a, &leg_b, true) {
                                if !created_ids.contains(&pid) {
                                    created_ids.push(pid);
                                }
                            }
                        }
                    }
                    1 => {
                        if let Some(pid) = created_ids.last().cloned() {
                            if delete_pair_record(&db, &pid).is_ok() {
                                deleted_ids.insert(pid);
                            }
                        }
                    }
                    2 => {
                        // Mismatched pair_id must always be rejected
                        if let Some(pid) = created_ids.first() {
                            let pairs_now = load_pairs(&db).unwrap();
                            if let Some(existing) = pairs_now.iter().find(|p| p.id == *pid) {
                                let req_key = canonical_pair_key(&acc_a, &acc_b);
                                let res = ensure_pair_for_legs_locked(&db, Some(pid), &leg_a, &leg_b, true);
                                if existing.pair_key() != req_key {
                                    proptest::prop_assert!(res.is_err());
                                }
                            }
                        }
                    }
                    3 => {
                        if let Some(pid) = created_ids.first() {
                            let _ = set_pair_enabled(&db, pid, a_idx % 2 == 0);
                        }
                    }
                    _ => {
                        let _ = disable_all_pairs_db_only(&db);
                    }
                }

                // Invariant 1: all pairs have strictly disjoint accounts & deleted never resurrect
                let all_pairs = load_pairs(&db).unwrap();
                let mut used_accs = std::collections::HashSet::new();
                for p in &all_pairs {
                    proptest::prop_assert!(!deleted_ids.contains(&p.id));
                    proptest::prop_assert_ne!(&p.leg_a.account_id, &p.leg_b.account_id);
                    proptest::prop_assert!(used_accs.insert(p.leg_a.account_id.clone()));
                    proptest::prop_assert!(used_accs.insert(p.leg_b.account_id.clone()));
                }
            }

            // Invariant 2: corrupt JSON in settings["strategy_pairs"] must fail-closed -> false
            db.set_setting(PAIRS_SETTINGS_KEY, "{not valid json").unwrap();
            invalidate_pairs_cache(&db);
            let inst = StrategyInstance {
                id: "s-corrupt".into(),
                mode: "manual".into(),
                kind: "spread".into(),
                pair_id: created_ids.first().cloned(),
                enabled: true,
                record_only: false,
                leg_a: LegRef { account_id: "acc-0".into(), exchange_id: "hyperliquid".into(), symbol: "BTC".into() },
                leg_b: LegRef { account_id: "acc-1".into(), exchange_id: "hyperliquid".into(), symbol: "BTC".into() },
                params: crate::strategy::SpreadParams::default(),
                rotation_params: None,
                active_symbol: None,
                created_at: 1,
            };
            proptest::prop_assert!(!is_master_enabled_for_instance(&db, &inst));
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    #[test]
    fn rebind_or_ensure_pair_preserves_original_pair_when_validation_fails() {
        let (root, db) = make_test_db();
        let leg0 = LegRef { account_id: "acc-0".into(), exchange_id: "hyperliquid".into(), symbol: String::new() };
        let leg1 = LegRef { account_id: "acc-1".into(), exchange_id: "hyperliquid".into(), symbol: String::new() };
        let leg2 = LegRef { account_id: "acc-2".into(), exchange_id: "hyperliquid".into(), symbol: String::new() };
        let leg3 = LegRef { account_id: "acc-3".into(), exchange_id: "hyperliquid".into(), symbol: String::new() };

        // Create two existing pairs: p1 = (acc-0, acc-1), p2 = (acc-2, acc-3)
        let p1 = ensure_pair_for_legs_locked(&db, None, &leg0, &leg1, true).unwrap();
        let p2 = ensure_pair_for_legs_locked(&db, None, &leg2, &leg3, true).unwrap();

        // Case 1: Rebind from p1 (orphaned) to (acc-0, acc-2) -> acc-2 is occupied by p2 -> Err, p1 MUST survive intact
        let err1 = rebind_or_ensure_pair_for_legs_locked(
            &db,
            None,
            &leg0,
            &leg2,
            true,
            Some(&p1),
        );
        assert!(err1.is_err(), "expected account conflict error");
        let after1 = load_pairs(&db).unwrap();
        assert!(after1.iter().any(|p| p.id == p1), "original pair p1 must not be deleted on conflict");
        assert!(after1.iter().any(|p| p.id == p2), "other pair p2 must remain intact");

        // Case 2: Rebind from p1 (orphaned) with mismatched requested_pair_id = Some(&p2) -> Err, p1 MUST survive intact
        let leg4 = LegRef { account_id: "acc-4".into(), exchange_id: "hyperliquid".into(), symbol: String::new() };
        let err2 = rebind_or_ensure_pair_for_legs_locked(
            &db,
            Some(&p2),
            &leg0,
            &leg4,
            true,
            Some(&p1),
        );
        assert!(err2.is_err(), "expected mismatched pair_id error");
        let after2 = load_pairs(&db).unwrap();
        assert!(after2.iter().any(|p| p.id == p1), "original pair p1 must not be deleted on pair_id mismatch");

        // Case 3: Valid rebind from p1 (orphaned) to (acc-0, acc-4) -> Ok(new_p), p1 pruned atomically
        let new_p = rebind_or_ensure_pair_for_legs_locked(
            &db,
            None,
            &leg0,
            &leg4,
            true,
            Some(&p1),
        ).unwrap();
        let after3 = load_pairs(&db).unwrap();
        assert!(!after3.iter().any(|p| p.id == p1), "orphaned p1 should be pruned on successful rebind");
        assert!(after3.iter().any(|p| p.id == new_p && p.leg_a.account_id == "acc-0" && p.leg_b.account_id == "acc-4"));

        let _ = std::fs::remove_dir_all(&root);
    }
}
