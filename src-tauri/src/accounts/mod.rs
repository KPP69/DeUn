//! Account service layer: metadata in SQLite, credentials in the vault.
//!
//! Rules enforced here (not just in the frontend):
//! - An account's `exchange_id` is locked at creation; `update_account`
//!   re-reads the stored value and rejects any change.
//! - Credentials are validated per exchange before anything is persisted.
//! - Empty/absent credential input on update means "keep the old ones".
//! - Create/update/delete keep SQLite and the vault consistent: if the
//!   second write fails, the first one is rolled back.
//! - Nothing returned from this module ever contains a full credential.

use serde::Serialize;
use serde_json::{Map, Value};

use crate::data_engine::DataEngine;
use crate::store::accounts::AccountRow;
use crate::vault::{VaultError, VaultStore};

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct AccountView {
    pub id: String,
    pub label: String,
    pub exchange_id: String,
    pub masked_identifier: String,
    #[cfg_attr(test, ts(type = "number"))]
    pub created_at: i64,
    #[cfg_attr(test, ts(type = "number"))]
    pub updated_at: i64,
    pub status: String,
    pub credential_configured: bool,
    pub maker_fee_pct: f64,
    pub taker_fee_pct: f64,
}

impl From<&AccountRow> for AccountView {
    fn from(row: &AccountRow) -> Self {
        Self {
            id: row.id.clone(),
            label: row.label.clone(),
            exchange_id: row.exchange_id.clone(),
            masked_identifier: row.masked_identifier.clone(),
            created_at: row.created_at,
            updated_at: row.updated_at,
            status: row.status.clone(),
            credential_configured: row.credential_configured,
            maker_fee_pct: row.maker_fee_pct,
            taker_fee_pct: row.taker_fee_pct,
        }
    }
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub(crate) fn field_str<'a>(creds: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    creds
        .get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
}

pub(crate) fn require_str(
    creds: &Map<String, Value>,
    key: &str,
    label: &str,
) -> Result<String, String> {
    field_str(creds, key)
        .map(|s| s.to_string())
        .ok_or_else(|| format!("缺少必填项：{label}"))
}

/// Index fields may arrive as JSON numbers or numeric strings.
fn field_index(creds: &Map<String, Value>, key: &str) -> Option<i64> {
    match creds.get(key) {
        Some(Value::Number(n)) => n.as_i64(),
        Some(Value::String(s)) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

pub(crate) fn require_index(
    creds: &Map<String, Value>,
    key: &str,
    label: &str,
) -> Result<i64, String> {
    field_index(creds, key).ok_or_else(|| format!("字段缺失或无效：{label}"))
}

pub(crate) fn mask_address(addr: &str) -> String {
    let chars: Vec<char> = addr.chars().collect();
    if chars.len() > 10 {
        let head: String = chars.iter().take(6).collect();
        let tail: String = chars.iter().skip(chars.len() - 4).collect();
        format!("{head}…{tail}")
    } else {
        "••••••".to_string()
    }
}

/// Validate a full credential set for `exchange_id` and derive the masked
/// identifier stored in SQLite. Error messages name fields, never values.
/// Every venue validates its own credentials; an unregistered id is unsupported.
pub fn validate_credentials(
    exchange_id: &str,
    creds: &Map<String, Value>,
) -> Result<String, String> {
    let Some(v) = crate::venues::all().iter().find(|v| v.id() == exchange_id) else {
        return Err(format!("不支持的交易所：{exchange_id}"));
    };
    v.validate_credentials(creds)
}

fn validate_fee_pct(value: f64, field_label: &str, allow_rebate: bool) -> Result<f64, String> {
    let min_pct = if allow_rebate { -0.5 } else { 0.0 };
    if !value.is_finite() || value < min_pct || value > 10.0 {
        return Err(if allow_rebate {
            format!("{field_label} 必须在 -0.5% 到 10% 之间")
        } else {
            format!("{field_label} 必须在 0% 到 10% 之间")
        });
    }
    Ok(value)
}

fn validate_label(label: &str) -> Result<String, String> {
    let label = label.trim();
    if label.is_empty() {
        return Err("账户名不能为空".to_string());
    }
    if label.chars().count() > 64 {
        return Err("账户名过长（最多 64 个字符）".to_string());
    }
    Ok(label.to_string())
}

/// True when the map carries at least one non-empty credential value,
/// i.e. the user actually typed new credentials in the edit form.
pub(crate) fn has_new_credentials(creds: &Map<String, Value>) -> bool {
    creds.values().any(|v| match v {
        Value::String(s) => !s.trim().is_empty(),
        Value::Number(n) => n.as_i64().is_some() || n.as_f64().is_some(),
        _ => false,
    })
}

/// Combine a primary failure with a rollback outcome. A failed rollback is
/// never swallowed: the caller gets both errors in one message so a
/// SQLite/vault divergence is visible to the user instead of silent.
fn with_rollback_error(main_err: String, rollback: Result<(), VaultError>) -> String {
    match rollback {
        Ok(()) => main_err,
        Err(rb) => format!("{main_err} （回滚也失败：{rb}）"),
    }
}

/// RAII guard that recursively zeroizes any remaining secret strings inside a
/// `serde_json::Value` when dropped (covering all early-return error paths).
struct ZeroizeValueGuard(Option<Value>);

impl ZeroizeValueGuard {
    fn from_map(m: Map<String, Value>) -> Self {
        Self(Some(Value::Object(m)))
    }

    fn from_opt_map(m: Option<Map<String, Value>>) -> Self {
        Self(m.map(Value::Object))
    }

    fn from_opt(v: Option<Value>) -> Self {
        Self(v)
    }

    fn as_object(&self) -> Option<&Map<String, Value>> {
        self.0.as_ref().and_then(Value::as_object)
    }

    fn take(&mut self) -> Option<Value> {
        self.0.take()
    }
}

impl Drop for ZeroizeValueGuard {
    fn drop(&mut self) {
        if let Some(mut v) = self.0.take() {
            crate::vault::zeroize_json_value(&mut v);
        }
    }
}

pub fn list_accounts(db: &DataEngine) -> Result<Vec<AccountView>, String> {
    Ok(db.list_accounts()?.iter().map(AccountView::from).collect())
}

/// Serializes concurrent Vault <-> SQLite account mutations (create/update/delete)
/// so interleaved edits cannot race or corrupt rollback state.
static ACCOUNT_MUTATION_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub fn create_account(
    db: &DataEngine,
    vault: &VaultStore,
    label: &str,
    exchange_id: &str,
    credentials: Map<String, Value>,
    maker_fee_pct: Option<f64>,
    taker_fee_pct: Option<f64>,
) -> Result<AccountView, String> {
    let _mutation_guard = crate::core::util::lock_recover(&ACCOUNT_MUTATION_LOCK);
    let mut creds_guard = ZeroizeValueGuard::from_map(credentials);
    let label = validate_label(label)?;
    let maker_fee_pct = validate_fee_pct(maker_fee_pct.unwrap_or(0.0), "Maker 费率", true)?;
    let taker_fee_pct = validate_fee_pct(taker_fee_pct.unwrap_or(0.0), "Taker 费率", false)?;
    if !crate::venues::all().iter().any(|v| v.id() == exchange_id) {
        return Err(format!("不支持的交易所：{exchange_id}"));
    }
    let creds_map = creds_guard
        .as_object()
        .ok_or_else(|| "凭证不能为空".to_string())?;
    let masked = validate_credentials(exchange_id, creds_map)?;
    let id = uuid::Uuid::new_v4().to_string();
    let now = now_ms();
    // Vault first: if the DB insert then fails, the vault entry is removed
    // again so the two stores never disagree.
    let creds_val = creds_guard
        .take()
        .ok_or_else(|| "凭证不能为空".to_string())?;
    vault
        .set(&id, creds_val)
        .map_err(|e| format!("保存凭证失败：{e}"))?;
    let row = AccountRow {
        id: id.clone(),
        label,
        exchange_id: exchange_id.to_string(),
        masked_identifier: masked,
        created_at: now,
        updated_at: now,
        status: "configured".to_string(),
        credential_configured: true,
        maker_fee_pct,
        taker_fee_pct,
    };
    if let Err(e) = db.insert_account(&row) {
        return Err(with_rollback_error(
            e,
            vault.remove_and_zeroize(&id).map(|_| ()),
        ));
    }
    Ok(AccountView::from(&row))
}

/// Input fields for [`update_account`].
pub struct AccountUpdateInput<'a> {
    pub id: &'a str,
    pub label: &'a str,
    pub exchange_id: &'a str,
    pub credentials: Option<Map<String, Value>>,
    pub maker_fee_pct: Option<f64>,
    pub taker_fee_pct: Option<f64>,
}

pub fn update_account(
    db: &DataEngine,
    vault: &VaultStore,
    input: AccountUpdateInput<'_>,
) -> Result<AccountView, String> {
    let _mutation_guard = crate::core::util::lock_recover(&ACCOUNT_MUTATION_LOCK);
    let mut creds_guard = ZeroizeValueGuard::from_opt_map(input.credentials);
    let existing = db
        .get_account(input.id)?
        .ok_or_else(|| "找不到该账户".to_string())?;
    // Exchange lock, enforced on the server side: the requested exchange
    // must match what is already stored, no matter what the caller sends.
    if input.exchange_id != existing.exchange_id {
        return Err("已有账户不支持修改交易所，请删除后重新添加".to_string());
    }
    let label = validate_label(input.label)?;
    let maker_fee_pct = validate_fee_pct(
        input.maker_fee_pct.unwrap_or(existing.maker_fee_pct),
        "Maker 费率",
        true,
    )?;
    let taker_fee_pct = validate_fee_pct(
        input.taker_fee_pct.unwrap_or(existing.taker_fee_pct),
        "Taker 费率",
        false,
    )?;
    let now = now_ms();

    let replacing = creds_guard
        .as_object()
        .map(has_new_credentials)
        .unwrap_or(false);

    if replacing {
        let creds_map = creds_guard
            .as_object()
            .ok_or_else(|| "凭证不能为空".to_string())?;
        let masked = validate_credentials(&existing.exchange_id, creds_map)?;
        let mut old_creds_guard = ZeroizeValueGuard::from_opt(vault.get(input.id));
        let creds_val = creds_guard
            .take()
            .ok_or_else(|| "凭证不能为空".to_string())?;
        vault
            .set(input.id, creds_val)
            .map_err(|e| format!("保存凭证失败：{e}"))?;
        if let Err(e) = db.update_account_meta(crate::store::accounts::AccountMetaUpdate {
            id: input.id,
            label: &label,
            masked_identifier: &masked,
            credential_configured: true,
            maker_fee_pct,
            taker_fee_pct,
            updated_at: now,
        }) {
            // Roll the vault back to the previous credentials.
            let rollback = match old_creds_guard.take() {
                Some(old) => vault.set(input.id, old),
                None => vault.remove_and_zeroize(input.id).map(|_| ()),
            };
            return Err(with_rollback_error(e, rollback));
        }
        drop(old_creds_guard);
        let mut view = AccountView::from(&existing);
        view.label = label;
        view.masked_identifier = masked;
        view.credential_configured = true;
        view.maker_fee_pct = maker_fee_pct;
        view.taker_fee_pct = taker_fee_pct;
        view.updated_at = now;
        Ok(view)
    } else {
        drop(creds_guard);
        // Empty credential fields mean: keep the stored credentials as-is.
        db.update_account_meta(crate::store::accounts::AccountMetaUpdate {
            id: input.id,
            label: &label,
            masked_identifier: &existing.masked_identifier,
            credential_configured: existing.credential_configured,
            maker_fee_pct,
            taker_fee_pct,
            updated_at: now,
        })?;
        let mut view = AccountView::from(&existing);
        view.label = label;
        view.maker_fee_pct = maker_fee_pct;
        view.taker_fee_pct = taker_fee_pct;
        view.updated_at = now;
        Ok(view)
    }
}

pub fn delete_account(db: &DataEngine, vault: &VaultStore, id: &str) -> Result<(), String> {
    let _mutation_guard = crate::core::util::lock_recover(&ACCOUNT_MUTATION_LOCK);
    let existing = db
        .get_account(id)?
        .ok_or_else(|| "找不到该账户".to_string())?;
    // Delete the DB row first, then remove and immediately zeroize the vault
    // entry without holding decrypted secrets in memory; if vault removal fails,
    // restore the DB row so SQLite and vault stay consistent.
    db.delete_account(id)?;
    if let Err(e) = vault.remove_and_zeroize(id) {
        let msg = format!("删除凭证失败：{e}");
        return Err(match db.insert_account(&existing) {
            Ok(()) => msg,
            Err(rb) => format!("{msg} （回滚也失败：{rb}）"),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::portable::PortablePaths;

    fn temp_paths(tag: &str) -> PortablePaths {
        let root = std::env::temp_dir().join(format!(
            "deun-accounts-test-{}-{}",
            std::process::id(),
            tag
        ));
        let _ = std::fs::remove_dir_all(&root);
        let data_dir = root.join("data");
        PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root,
            data_dir,
        }
    }

    fn hl_creds() -> Map<String, Value> {
        serde_json::json!({
            "wallet_address": "0x1234567890abcdef1234567890abcdef12345678",
            "agent_private_key": "0xdeadbeef00000000000000000000000000000000000000000000000000000001"
        })
        .as_object()
        .unwrap()
        .clone()
    }

    fn setup(tag: &str) -> (DataEngine, VaultStore) {
        let paths = temp_paths(tag);
        let db = DataEngine::open(paths.clone()).expect("db");
        let vault = VaultStore::open(&paths).expect("vault");
        (db, vault)
    }

    #[test]
    fn create_list_and_reopen_roundtrip() {
        let paths = temp_paths("crud");
        let db = DataEngine::open(paths.clone()).expect("db");
        let vault = VaultStore::open(&paths).expect("vault");
        let view =
            create_account(&db, &vault, "Main HL", "hyperliquid", hl_creds(), Some(0.01), Some(0.025)).expect("create");
        assert!(view.credential_configured);
        assert!(view.masked_identifier.contains('…'));
        assert!(!view.masked_identifier.contains("deadbeef"));
        drop(db);
        drop(vault);
        // Restart: metadata and credentials are both recovered.
        let db2 = DataEngine::open(paths.clone()).expect("db2");
        let vault2 = VaultStore::open(&paths).expect("vault2");
        let list = list_accounts(&db2).expect("list");
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].id, view.id);
        assert!(vault2.has(&view.id));
    }

    #[test]
    fn exchange_change_is_rejected_by_the_backend() {
        let (db, vault) = setup("lock");
        let view = create_account(&db, &vault, "A", "hyperliquid", hl_creds(), None, None).expect("create");
        let err = update_account(
            &db,
            &vault,
            AccountUpdateInput {
                id: &view.id,
                label: "A",
                exchange_id: "lighter",
                credentials: None,
                maker_fee_pct: None,
                taker_fee_pct: None,
            },
        )
            .expect_err("must reject exchange change");
        assert!(err.contains("不支持修改交易所"));
        // And the stored row is untouched.
        let row = db.get_account(&view.id).unwrap().unwrap();
        assert_eq!(row.exchange_id, "hyperliquid");
    }

    #[test]
    fn empty_credentials_on_update_keep_the_old_ones() {
        let (db, vault) = setup("keep");
        let view = create_account(&db, &vault, "A", "hyperliquid", hl_creds(), None, None).expect("create");
        let before = vault.get(&view.id);
        let empty = serde_json::json!({"wallet_address": "", "agent_private_key": ""})
            .as_object()
            .unwrap()
            .clone();
        update_account(
            &db,
            &vault,
            AccountUpdateInput {
                id: &view.id,
                label: "Renamed",
                exchange_id: "hyperliquid",
                credentials: Some(empty),
                maker_fee_pct: Some(0.02),
                taker_fee_pct: Some(0.05),
            },
        )
            .expect("update");
        assert_eq!(vault.get(&view.id), before);
        let row = db.get_account(&view.id).unwrap().unwrap();
        assert_eq!(row.label, "Renamed");
    }

    #[test]
    fn new_credentials_replace_the_old_ones() {
        let (db, vault) = setup("replace");
        let view = create_account(&db, &vault, "A", "hyperliquid", hl_creds(), None, None).expect("create");
        let mut new_creds = hl_creds();
        new_creds.insert(
            "agent_private_key".to_string(),
            Value::String("0xfeedface00000000000000000000000000000000000000000000000000000002".to_string()),
        );
        update_account(
            &db,
            &vault,
            AccountUpdateInput {
                id: &view.id,
                label: "A",
                exchange_id: "hyperliquid",
                credentials: Some(new_creds),
                maker_fee_pct: None,
                taker_fee_pct: None,
            },
        ).expect("update");
        let stored = vault.get(&view.id).unwrap();
        assert_eq!(
            stored["agent_private_key"],
            Value::String("0xfeedface00000000000000000000000000000000000000000000000000000002".to_string())
        );
    }

    #[test]
    fn delete_removes_db_row_and_vault_entry() {
        let paths = temp_paths("delete");
        let db = DataEngine::open(paths.clone()).expect("db");
        let vault = VaultStore::open(&paths).expect("vault");
        let view = create_account(&db, &vault, "A", "hyperliquid", hl_creds(), None, None).expect("create");
        delete_account(&db, &vault, &view.id).expect("delete");
        assert!(db.get_account(&view.id).unwrap().is_none());
        assert!(!vault.has(&view.id));
        drop(db);
        drop(vault);
        let db2 = DataEngine::open(paths.clone()).expect("db2");
        let vault2 = VaultStore::open(&paths).expect("vault2");
        assert_eq!(list_accounts(&db2).unwrap().len(), 0);
        assert!(!vault2.has(&view.id));
    }

    #[test]
    fn lighter_robinhood_rejects_reserved_index_157() {
        let creds = serde_json::json!({
            "account_index": 1, "api_key_index": 157, "api_key_private_key": "0xkey"
        })
        .as_object()
        .unwrap()
        .clone();
        let err = validate_credentials("lighter_robinhood", &creds).expect_err("157 reserved");
        assert!(err.contains("157"));
        let ok = serde_json::json!({
            "account_index": 1, "api_key_index": 158, "api_key_private_key": "0xkey"
        })
        .as_object()
        .unwrap()
        .clone();
        assert!(validate_credentials("lighter_robinhood", &ok).is_ok());
    }

    #[test]
    fn missing_required_fields_are_rejected() {
        let creds = serde_json::json!({"wallet_address": "0x1234567890abcdef"})
            .as_object()
            .unwrap()
            .clone();
        assert!(validate_credentials("hyperliquid", &creds).is_err());
        assert!(validate_credentials("unknown-exchange", &creds).is_err());
    }

    #[test]
    fn sqlite_never_contains_secrets() {
        let paths = temp_paths("no-secrets");
        let db = DataEngine::open(paths.clone()).expect("db");
        let vault = VaultStore::open(&paths).expect("vault");
        create_account(&db, &vault, "A", "hyperliquid", hl_creds(), None, None).expect("create");
        drop(db);
        let raw = std::fs::read(&paths.db_path).unwrap();
        let text = String::from_utf8_lossy(&raw);
        assert!(!text.contains("deadbeef"), "private key leaked into SQLite");
        let key_bytes = std::fs::read(&paths.vault_key_path).unwrap();
        assert_ne!(key_bytes.len(), 0);
    }

    #[test]
    fn rollback_error_keeps_main_error_when_rollback_succeeds() {
        let msg = with_rollback_error("db insert failed".to_string(), Ok(()));
        assert_eq!(msg, "db insert failed");
    }

    #[test]
    fn rollback_error_reports_failed_rollback() {
        let msg = with_rollback_error(
            "db insert failed".to_string(),
            Err(VaultError::MissingKeyWithData),
        );
        assert!(msg.contains("db insert failed"));
        assert!(msg.contains("回滚也失败"));
        assert!(msg.contains("vault.key 缺失"));
    }
}
