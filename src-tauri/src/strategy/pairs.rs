//! AB-leg multi-strategy pair containers (`StrategyPair`).
//!
//! Persisted in SQLite `settings` under key `"strategy_pairs"` (JSON array).
//! Existing standalone `StrategyInstance` records without a `pair_id` are
//! seamlessly migrated into containers grouped by their canonical `(acc_a, acc_b)`
//! account pair so upgrades never lose user configuration.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::core::types::LegRef;
use crate::core::util::now_ms;
use crate::data_engine::DataEngine;
use crate::market::sync::SyncManager;

use super::{StrategyInstance, StrategyView};

const PAIRS_SETTINGS_KEY: &str = "strategy_pairs";

static PAIRS_CFG_LOCK: std::sync::OnceLock<Mutex<()>> = std::sync::OnceLock::new();

fn pairs_cfg_lock() -> std::sync::MutexGuard<'static, ()> {
    PAIRS_CFG_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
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
pub struct StrategyPair {
    pub id: String,
    pub leg_a: LegRef,
    pub leg_b: LegRef,
    #[serde(default = "default_master_enabled")]
    pub master_enabled: bool,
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
    pub strategies: Vec<StrategyView>,
}

fn load_pairs_unlocked(db: &DataEngine) -> Result<Vec<StrategyPair>, String> {
    match db.get_setting(PAIRS_SETTINGS_KEY)? {
        None => Ok(Vec::new()),
        Some(raw) => serde_json::from_str(&raw)
            .map_err(|e| format!("AB 腿策略组配置损坏，无法解析：{e}")),
    }
}

fn store_pairs_unlocked(db: &DataEngine, list: &[StrategyPair]) -> Result<(), String> {
    let raw = serde_json::to_string(list)
        .map_err(|e| format!("AB 腿策略组配置序列化失败：{e}"))?;
    db.set_setting(PAIRS_SETTINGS_KEY, &raw)
}

/// Load all persisted AB-leg pairs, automatically migrating any legacy
/// `StrategyInstance` records that do not yet belong to a container.
pub fn load_pairs_with_migration(db: &DataEngine) -> Result<Vec<StrategyPair>, String> {
    let strategies = super::load_strategies(db)?;
    let _guard = pairs_cfg_lock();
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
        let valid_existing = inst
            .pair_id
            .as_deref()
            .filter(|pid| by_id.contains_key(*pid))
            .map(str::to_string);
        if valid_existing.is_some() {
            continue;
        }
        let key = canonical_pair_key(&inst.leg_a.account_id, &inst.leg_b.account_id);
        let pair_id = if let Some(&idx) = by_key.get(&key) {
            if inst.enabled && !pairs[idx].master_enabled {
                pairs[idx].master_enabled = true;
                pairs_changed = true;
            }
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
    }
    drop(_guard);

    if !strategy_pair_updates.is_empty() {
        let _ = super::assign_strategy_pair_ids(db, &strategy_pair_updates);
    }

    Ok(pairs)
}

/// Fast read of persisted pairs without running migration writes.
pub fn load_pairs(db: &DataEngine) -> Result<Vec<StrategyPair>, String> {
    let _guard = pairs_cfg_lock();
    load_pairs_unlocked(db)
}

/// Check whether `pair_id` (or canonical account pair) has `master_enabled == true`.
/// Defaults to `true` when no pair record exists yet (preserving standalone test compatibility).
pub fn is_master_enabled_for_instance(db: &DataEngine, inst: &StrategyInstance) -> bool {
    let Ok(pairs) = load_pairs(db) else {
        return true;
    };
    if let Some(pid) = inst.pair_id.as_deref() {
        if let Some(p) = pairs.iter().find(|p| p.id == pid) {
            return p.master_enabled;
        }
    }
    let key = canonical_pair_key(&inst.leg_a.account_id, &inst.leg_b.account_id);
    pairs
        .iter()
        .find(|p| p.pair_key() == key)
        .map(|p| p.master_enabled)
        .unwrap_or(true)
}

/// Create a new AB-leg container after validating both accounts and checking
/// cross-container account exclusivity.
pub fn create_pair(
    db: &DataEngine,
    sync: &SyncManager,
    mut leg_a: LegRef,
    mut leg_b: LegRef,
) -> Result<StrategyPair, String> {
    leg_a.symbol.clear();
    leg_b.symbol.clear();
    super::validate_legs_public(sync, db, &leg_a, &leg_b)?;

    let existing_pairs = load_pairs_with_migration(db)?;
    let _guard = pairs_cfg_lock();
    let mut pairs = load_pairs_unlocked(db)?;
    if pairs.is_empty() && !existing_pairs.is_empty() {
        pairs = existing_pairs;
    }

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

/// Ensure a pair container exists for `(leg_a, leg_b)` when saving a strategy
/// directly (e.g. legacy API call or unit tests), returning its `pair_id`.
pub fn ensure_pair_for_legs(
    db: &DataEngine,
    requested_pair_id: Option<&str>,
    leg_a: &LegRef,
    leg_b: &LegRef,
    default_master: bool,
) -> Result<String, String> {
    let _guard = pairs_cfg_lock();
    let mut pairs = load_pairs_unlocked(db)?;
    if let Some(pid) = requested_pair_id.filter(|s| !s.trim().is_empty()) {
        if let Some(p) = pairs.iter().find(|p| p.id == pid) {
            return Ok(p.id.clone());
        }
    }
    let key = canonical_pair_key(&leg_a.account_id, &leg_b.account_id);
    if let Some(p) = pairs.iter().find(|p| p.pair_key() == key) {
        return Ok(p.id.clone());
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
    pairs.push(pair);
    store_pairs_unlocked(db, &pairs)?;
    Ok(new_id)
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

/// Remove a pair container record from SQLite (caller deletes child strategies first).
pub fn delete_pair_record(db: &DataEngine, pair_id: &str) -> Result<StrategyPair, String> {
    let _guard = pairs_cfg_lock();
    let mut pairs = load_pairs_unlocked(db)?;
    let Some(pos) = pairs.iter().position(|p| p.id == pair_id) else {
        return Err(format!("策略组不存在：{pair_id}"));
    };
    let removed = pairs.remove(pos);
    store_pairs_unlocked(db, &pairs)?;
    Ok(removed)
}

/// Return the display tag of the first pair container referencing `account_id`.
pub fn pair_referencing_account(
    db: &DataEngine,
    account_id: &str,
) -> Result<Option<String>, String> {
    let pairs = load_pairs(db)?;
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
}
