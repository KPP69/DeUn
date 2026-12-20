//! The `accounts` table: metadata rows only — credentials live
//! in the encrypted vault, keyed by `id`, never in SQLite.

use std::collections::HashMap;

use rusqlite::params;

use crate::data_engine::DataEngine;

/// One row of the `accounts` table. Metadata only — credentials live in the
/// encrypted vault, keyed by `id`, never in SQLite.
#[derive(Clone, Debug)]
pub struct AccountRow {
    pub id: String,
    pub label: String,
    pub exchange_id: String,
    pub masked_identifier: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub status: String,
    pub credential_configured: bool,
    pub maker_fee_pct: f64,
    pub taker_fee_pct: f64,
}

/// Fields written by [`DataEngine::update_account_meta`].
pub struct AccountMetaUpdate<'a> {
    pub id: &'a str,
    pub label: &'a str,
    pub masked_identifier: &'a str,
    pub credential_configured: bool,
    pub maker_fee_pct: f64,
    pub taker_fee_pct: f64,
    pub updated_at: i64,
}

impl DataEngine {
    pub(crate) fn invalidate_account_fees_cache(&self) {
        let mut guard = crate::core::util::lock_recover(&self.account_fees_cache);
        guard.0 = guard.0.wrapping_add(1);
        guard.1 = None;
    }

    /// Cached `(maker_fee_pct, taker_fee_pct)` lookup for hot-path strategy
    /// evaluation (avoids hitting SQLite on every orderbook tick).
    pub fn cached_account_fees(&self, account_id: &str) -> Option<(f64, f64)> {
        self.cached_account_fees_with_hook(account_id, || {})
    }

    fn cached_account_fees_with_hook(
        &self,
        account_id: &str,
        after_db_read: impl FnOnce(),
    ) -> Option<(f64, f64)> {
        let epoch = {
            let guard = crate::core::util::lock_recover(&self.account_fees_cache);
            if let Some(map) = guard.1.as_ref() {
                return map.get(account_id).copied();
            }
            guard.0
        };
        let rows = self.list_accounts().ok()?;
        after_db_read();
        let map: HashMap<String, (f64, f64)> = rows
            .into_iter()
            .map(|r| (r.id, (r.maker_fee_pct, r.taker_fee_pct)))
            .collect();
        let res = map.get(account_id).copied();
        let mut guard = crate::core::util::lock_recover(&self.account_fees_cache);
        if guard.0 == epoch {
            guard.1 = Some(map);
        }
        res
    }

    pub fn insert_account(&self, row: &AccountRow) -> Result<(), String> {
        let conn = self.lock();
        conn.execute(
            "INSERT INTO accounts(id, label, exchange_id, masked_identifier, created_at, updated_at, status, credential_configured, maker_fee_pct, taker_fee_pct)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                row.id,
                row.label,
                row.exchange_id,
                row.masked_identifier,
                row.created_at,
                row.updated_at,
                row.status,
                row.credential_configured as i64,
                row.maker_fee_pct,
                row.taker_fee_pct
            ],
        )
        .map_err(|e| format!("写入账户失败：{e}"))?;
        drop(conn);
        self.invalidate_account_fees_cache();
        Ok(())
    }

    pub fn get_account(&self, id: &str) -> Result<Option<AccountRow>, String> {
        let conn = self.lock();
        let mut stmt = conn
            .prepare(
                "SELECT id, label, exchange_id, masked_identifier, created_at, updated_at, status, credential_configured, maker_fee_pct, taker_fee_pct
                 FROM accounts WHERE id = ?1",
            )
            .map_err(|e| format!("准备账户查询失败：{e}"))?;
        let mut rows = stmt
            .query_map(params![id], map_account_row)
            .map_err(|e| format!("查询账户失败：{e}"))?;
        match rows.next() {
            Some(row) => Ok(Some(row.map_err(|e| format!("读取账户失败：{e}"))?)),
            None => Ok(None),
        }
    }

    pub fn list_accounts(&self) -> Result<Vec<AccountRow>, String> {
        let conn = self.lock();
        let mut stmt = conn
            .prepare(
                "SELECT id, label, exchange_id, masked_identifier, created_at, updated_at, status, credential_configured, maker_fee_pct, taker_fee_pct
                 FROM accounts ORDER BY created_at ASC, label ASC",
            )
            .map_err(|e| format!("准备账户列表查询失败：{e}"))?;
        let rows = stmt
            .query_map([], map_account_row)
            .map_err(|e| format!("列出账户失败：{e}"))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("读取账户失败：{e}"))?);
        }
        Ok(out)
    }

    pub fn update_account_meta(&self, u: AccountMetaUpdate<'_>) -> Result<(), String> {
        let conn = self.lock();
        let changed = conn
            .execute(
                "UPDATE accounts SET label = ?2, masked_identifier = ?3, credential_configured = ?4, maker_fee_pct = ?5, taker_fee_pct = ?6, updated_at = ?7 WHERE id = ?1",
                params![
                    u.id,
                    u.label,
                    u.masked_identifier,
                    u.credential_configured as i64,
                    u.maker_fee_pct,
                    u.taker_fee_pct,
                    u.updated_at
                ],
            )
            .map_err(|e| format!("更新账户失败：{e}"))?;
        drop(conn);
        if changed == 0 {
            return Err("找不到该账户".to_string());
        }
        self.invalidate_account_fees_cache();
        Ok(())
    }

    pub fn delete_account(&self, id: &str) -> Result<(), String> {
        let conn = self.lock();
        let changed = conn
            .execute("DELETE FROM accounts WHERE id = ?1", params![id])
            .map_err(|e| format!("删除账户失败：{e}"))?;
        drop(conn);
        if changed == 0 {
            return Err("找不到该账户".to_string());
        }
        self.invalidate_account_fees_cache();
        Ok(())
    }
}

fn map_account_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AccountRow> {
    Ok(AccountRow {
        id: row.get(0)?,
        label: row.get(1)?,
        exchange_id: row.get(2)?,
        masked_identifier: row.get(3)?,
        created_at: row.get(4)?,
        updated_at: row.get(5)?,
        status: row.get(6)?,
        credential_configured: row.get::<_, i64>(7)? != 0,
        maker_fee_pct: row.get(8)?,
        taker_fee_pct: row.get(9)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::portable::PortablePaths;

    fn temp_engine() -> (DataEngine, std::path::PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "deun-accounts-cache-{}",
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
        let db = DataEngine::open(paths).expect("open db");
        (db, root)
    }

    #[test]
    fn concurrent_invalidation_cannot_be_overwritten_by_stale_read() {
        let (db, root) = temp_engine();
        db.insert_account(&AccountRow {
            id: "acc-1".into(),
            label: "Primary".into(),
            exchange_id: "hyperliquid".into(),
            masked_identifier: "0x1234".into(),
            created_at: 1,
            updated_at: 1,
            status: "configured".into(),
            credential_configured: true,
            maker_fee_pct: 0.01,
            taker_fee_pct: 0.05,
        })
        .expect("insert account");

        // Simulate a stale read that fetched old fees before a concurrent update
        // invalidated the cache and bumped the epoch.
        let first = db.cached_account_fees_with_hook("acc-1", || {
            db.update_account_meta(AccountMetaUpdate {
                id: "acc-1",
                label: "Primary",
                masked_identifier: "0x1234",
                credential_configured: true,
                maker_fee_pct: 0.02,
                taker_fee_pct: 0.08,
                updated_at: 2,
            })
                .expect("update account meta");
        });
        assert_eq!(first, Some((0.01, 0.05)));

        // Because epoch advanced while the stale read was in flight, the cache must
        // remain empty rather than storing the stale snapshot.
        {
            let guard = crate::core::util::lock_recover(&db.account_fees_cache);
            assert!(guard.1.is_none(), "stale read must not populate cache after invalidation");
        }

        // Next lookup re-reads SQLite and caches the fresh fees.
        assert_eq!(db.cached_account_fees("acc-1"), Some((0.02, 0.08)));
        {
            let guard = crate::core::util::lock_recover(&db.account_fees_cache);
            assert!(guard.1.is_some(), "fresh read populates cache");
        }

        drop(db);
        let _ = std::fs::remove_dir_all(&root);
    }
}
