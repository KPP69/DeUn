//! Local SQLite persistence + AES-256-GCM credential vault + `proxy.json`.
//!
//! Keeps all persistence strictly inside the `src-tauri` desktop shell so the
//! 5 core crates stay pure, testable, and storage-agnostic.
//!
//! Fixes P1-3:
//! - Adds `premium_minutes` table for 24h 1-minute bucket persistence across restarts,
//!   pruning records older than 90 days on startup.
//! - Implements `deun_strategy::PremiumStore` for [`Storage`].
//! - Offloads high-frequency writes (`upsert_minute`, fills, strategy records,
//!   order snapshots) onto a dedicated bounded background writer thread so sync
//!   SQLite locks never block Tokio async workers.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, SyncSender};
use std::sync::Mutex;
use std::thread;

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use deun_core::{Instrument, TradeInfo};
use deun_execution::OrderSnapshot;
use deun_strategy::{ActiveRound, PremiumMinuteRow, PremiumStore, RoundStore, StrategyInstance, StrategyRecord};
use deun_venues::common::now_ms;
use rand::RngCore;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

/// Retention window for `premium_minutes` rows (90 days).
pub const PREMIUM_RETENTION_MS: i64 = 90 * 86_400_000;
const WRITE_QUEUE_CAPACITY: usize = 2048;

/// Public account metadata returned to the frontend (never contains secrets).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountView {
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

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredInstrument {
    exchange_id: String,
    symbol: String,
    tick_size: Option<f64>,
    step_size: Option<f64>,
    min_notional: Option<f64>,
    max_leverage: Option<f64>,
    funding_interval_h: Option<f64>,
    settlement_currency: String,
    market_id: Option<u64>,
    status: String,
    updated_at: i64,
}

impl From<&Instrument> for StoredInstrument {
    fn from(i: &Instrument) -> Self {
        Self {
            exchange_id: i.exchange_id.clone(),
            symbol: i.symbol.clone(),
            tick_size: i.tick_size,
            step_size: i.step_size,
            min_notional: i.min_notional,
            max_leverage: i.max_leverage,
            funding_interval_h: i.funding_interval_h,
            settlement_currency: i.settlement_currency.clone(),
            market_id: i.market_id,
            status: i.status.clone(),
            updated_at: i.updated_at,
        }
    }
}

impl From<StoredInstrument> for Instrument {
    fn from(s: StoredInstrument) -> Self {
        Self {
            exchange_id: s.exchange_id,
            symbol: s.symbol,
            tick_size: s.tick_size,
            step_size: s.step_size,
            min_notional: s.min_notional,
            max_leverage: s.max_leverage,
            funding_interval_h: s.funding_interval_h,
            settlement_currency: s.settlement_currency,
            market_id: s.market_id,
            status: s.status,
            updated_at: s.updated_at,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct ProxyFile {
    url: Option<String>,
}

enum DbWriteOp {
    SetSetting { key: String, value: String },
    UpsertPremiumMinute(PremiumMinuteRow),
    Flush(mpsc::Sender<()>),
}

/// Thread-safe SQLite + AES-256-GCM vault wrapper with a dedicated async writer thread.
pub struct Storage {
    conn: Mutex<Connection>,
    write_tx: SyncSender<DbWriteOp>,
    vault_key: Zeroizing<[u8; 32]>,
    vault_status: Option<String>,
    data_dir: PathBuf,
    db_path: PathBuf,
}

impl Storage {
    pub fn open(data_dir: &Path) -> Result<Self, String> {
        fs::create_dir_all(data_dir).map_err(|e| format!("创建数据目录失败：{e}"))?;
        let db_path = data_dir.join("deun.db");
        let conn = Connection::open(&db_path).map_err(|e| format!("打开数据库失败：{e}"))?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA busy_timeout = 5000;
             CREATE TABLE IF NOT EXISTS accounts (
                 id TEXT PRIMARY KEY,
                 label TEXT NOT NULL,
                 exchange_id TEXT NOT NULL,
                 masked_identifier TEXT NOT NULL,
                 creds_enc TEXT NOT NULL,
                 maker_fee_pct REAL NOT NULL DEFAULT 0.0,
                 taker_fee_pct REAL NOT NULL DEFAULT 0.0,
                 created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS instruments (
                 exchange_id TEXT NOT NULL,
                 symbol TEXT NOT NULL,
                 payload TEXT NOT NULL,
                 updated_at INTEGER NOT NULL,
                 PRIMARY KEY (exchange_id, symbol)
             );
             CREATE TABLE IF NOT EXISTS settings (
                 key TEXT PRIMARY KEY,
                 value TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS premium_minutes (
                 pair_key TEXT NOT NULL,
                 minute_ts INTEGER NOT NULL,
                 mid_bps REAL NOT NULL,
                 sell_a_buy_b_bps REAL NOT NULL,
                 buy_a_sell_b_bps REAL NOT NULL,
                 PRIMARY KEY (pair_key, minute_ts)
             );
             CREATE INDEX IF NOT EXISTS idx_premium_minutes_ts
                 ON premium_minutes(minute_ts);",
        )
        .map_err(|e| format!("初始化数据库表失败：{e}"))?;

        // Prune premium_minutes older than 90 days on startup (P1-3).
        let cutoff = now_ms() - PREMIUM_RETENTION_MS;
        let _ = conn.execute(
            "DELETE FROM premium_minutes WHERE minute_ts < ?1",
            params![cutoff],
        );

        let (write_tx, write_rx) = mpsc::sync_channel::<DbWriteOp>(WRITE_QUEUE_CAPACITY);
        let writer_db_path = db_path.clone();
        let _ = thread::Builder::new()
            .name("deun-sqlite-writer".to_string())
            .spawn(move || {
                let Ok(wconn) = Connection::open(&writer_db_path) else {
                    return;
                };
                let _ = wconn.execute_batch(
                    "PRAGMA journal_mode = WAL;
                     PRAGMA synchronous = NORMAL;
                     PRAGMA busy_timeout = 5000;",
                );
                while let Ok(op) = write_rx.recv() {
                    match op {
                        DbWriteOp::SetSetting { key, value } => {
                            let _ = wconn.execute(
                                "INSERT OR REPLACE INTO settings (key, value) VALUES (?1, ?2)",
                                params![key, value],
                            );
                        }
                        DbWriteOp::UpsertPremiumMinute(row) => {
                            let _ = wconn.execute(
                                "INSERT OR REPLACE INTO premium_minutes
                                 (pair_key, minute_ts, mid_bps, sell_a_buy_b_bps, buy_a_sell_b_bps)
                                 VALUES (?1, ?2, ?3, ?4, ?5)",
                                params![
                                    row.pair_key,
                                    row.minute_ts,
                                    row.mid_bps,
                                    row.sell_a_buy_b_bps,
                                    row.buy_a_sell_b_bps
                                ],
                            );
                        }
                        DbWriteOp::Flush(ack) => {
                            let _ = ack.send(());
                        }
                    }
                }
            });

        let (vault_key, vault_status) = load_or_create_vault_key(data_dir)?;

        Ok(Self {
            conn: Mutex::new(conn),
            write_tx,
            vault_key,
            vault_status,
            data_dir: data_dir.to_path_buf(),
            db_path,
        })
    }

    /// Wait until all queued background writes have been flushed to SQLite.
    pub fn flush_writes(&self) {
        let (tx, rx) = mpsc::channel();
        if self.write_tx.send(DbWriteOp::Flush(tx)).is_ok() {
            let _ = rx.recv_timeout(std::time::Duration::from_secs(2));
        }
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    pub fn vault_status(&self) -> Option<String> {
        self.vault_status.clone()
    }

    fn encrypt_json(&self, val: &serde_json::Value) -> Result<String, String> {
        let plain = serde_json::to_vec(val).map_err(|e| format!("序列化凭证失败：{e}"))?;
        let cipher = Aes256Gcm::new_from_slice(self.vault_key.as_ref())
            .map_err(|e| format!("初始化加密器失败：{e}"))?;
        let mut nonce_bytes = [0u8; 12];
        rand::thread_rng().fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ct = cipher
            .encrypt(nonce, plain.as_ref())
            .map_err(|e| format!("加密凭证失败：{e}"))?;
        let mut combined = Vec::with_capacity(12 + ct.len());
        combined.extend_from_slice(&nonce_bytes);
        combined.extend_from_slice(&ct);
        Ok(B64.encode(combined))
    }

    fn decrypt_json(&self, enc: &str) -> Result<serde_json::Value, String> {
        let raw = B64
            .decode(enc)
            .map_err(|e| format!("解码密文凭证失败：{e}"))?;
        if raw.len() < 13 {
            return Err("密文凭证格式无效".to_string());
        }
        let (nonce_bytes, ct) = raw.split_at(12);
        let cipher = Aes256Gcm::new_from_slice(self.vault_key.as_ref())
            .map_err(|e| format!("初始化解密器失败：{e}"))?;
        let plain = cipher
            .decrypt(Nonce::from_slice(nonce_bytes), ct)
            .map_err(|_| "解密账户凭证失败：主密钥不匹配或密文已损坏".to_string())?;
        serde_json::from_slice(&plain).map_err(|e| format!("解析凭证 JSON 失败：{e}"))
    }

    pub fn list_accounts(&self) -> Result<Vec<AccountView>, String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(
                "SELECT id, label, exchange_id, masked_identifier, creds_enc, maker_fee_pct, taker_fee_pct, created_at, updated_at
                 FROM accounts ORDER BY created_at ASC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |row| {
                let creds_enc: String = row.get(4)?;
                Ok(AccountView {
                    id: row.get(0)?,
                    label: row.get(1)?,
                    exchange_id: row.get(2)?,
                    masked_identifier: row.get(3)?,
                    credential_configured: !creds_enc.is_empty(),
                    maker_fee_pct: row.get(5)?,
                    taker_fee_pct: row.get(6)?,
                    created_at: row.get(7)?,
                    updated_at: row.get(8)?,
                    status: "disconnected".to_string(),
                })
            })
            .map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| e.to_string())?);
        }
        Ok(out)
    }

    pub fn get_account(&self, id: &str) -> Result<Option<AccountView>, String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            "SELECT id, label, exchange_id, masked_identifier, creds_enc, maker_fee_pct, taker_fee_pct, created_at, updated_at
             FROM accounts WHERE id = ?1",
            params![id],
            |row| {
                let creds_enc: String = row.get(4)?;
                Ok(AccountView {
                    id: row.get(0)?,
                    label: row.get(1)?,
                    exchange_id: row.get(2)?,
                    masked_identifier: row.get(3)?,
                    credential_configured: !creds_enc.is_empty(),
                    maker_fee_pct: row.get(5)?,
                    taker_fee_pct: row.get(6)?,
                    created_at: row.get(7)?,
                    updated_at: row.get(8)?,
                    status: "disconnected".to_string(),
                })
            },
        )
        .optional()
        .map_err(|e| e.to_string())
    }

    pub fn decrypt_account_credentials(&self, id: &str) -> Result<(String, serde_json::Value), String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let row: Option<(String, String)> = conn
            .query_row(
                "SELECT exchange_id, creds_enc FROM accounts WHERE id = ?1",
                params![id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        let (exchange_id, creds_enc) = row.ok_or_else(|| format!("未找到账户：{id}"))?;
        let creds = self.decrypt_json(&creds_enc)?;
        Ok((exchange_id, creds))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_account(
        &self,
        id: String,
        label: String,
        exchange_id: String,
        masked_identifier: String,
        credentials: &serde_json::Value,
        maker_fee_pct: f64,
        taker_fee_pct: f64,
    ) -> Result<AccountView, String> {
        let creds_enc = self.encrypt_json(credentials)?;
        let now = now_ms();
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "INSERT INTO accounts (id, label, exchange_id, masked_identifier, creds_enc, maker_fee_pct, taker_fee_pct, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                id,
                label,
                exchange_id,
                masked_identifier,
                creds_enc,
                maker_fee_pct,
                taker_fee_pct,
                now,
                now
            ],
        )
        .map_err(|e| format!("保存账户失败：{e}"))?;
        Ok(AccountView {
            id,
            label,
            exchange_id,
            masked_identifier,
            created_at: now,
            updated_at: now,
            status: "disconnected".to_string(),
            credential_configured: true,
            maker_fee_pct,
            taker_fee_pct,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn update_account(
        &self,
        id: &str,
        label: String,
        exchange_id: String,
        masked_identifier: Option<String>,
        credentials: Option<&serde_json::Value>,
        maker_fee_pct: Option<f64>,
        taker_fee_pct: Option<f64>,
    ) -> Result<AccountView, String> {
        let existing = self
            .get_account(id)?
            .ok_or_else(|| format!("未找到账户：{id}"))?;
        let now = now_ms();
        let new_maker = maker_fee_pct.unwrap_or(existing.maker_fee_pct);
        let new_taker = taker_fee_pct.unwrap_or(existing.taker_fee_pct);
        let new_masked = masked_identifier.unwrap_or(existing.masked_identifier);

        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(creds) = credentials {
            let creds_enc = self.encrypt_json(creds)?;
            conn.execute(
                "UPDATE accounts SET label = ?1, exchange_id = ?2, masked_identifier = ?3, creds_enc = ?4, maker_fee_pct = ?5, taker_fee_pct = ?6, updated_at = ?7
                 WHERE id = ?8",
                params![
                    label,
                    exchange_id,
                    new_masked,
                    creds_enc,
                    new_maker,
                    new_taker,
                    now,
                    id
                ],
            )
            .map_err(|e| format!("更新账户失败：{e}"))?;
        } else {
            conn.execute(
                "UPDATE accounts SET label = ?1, exchange_id = ?2, masked_identifier = ?3, maker_fee_pct = ?4, taker_fee_pct = ?5, updated_at = ?6
                 WHERE id = ?7",
                params![label, exchange_id, new_masked, new_maker, new_taker, now, id],
            )
            .map_err(|e| format!("更新账户失败：{e}"))?;
        }
        Ok(AccountView {
            id: id.to_string(),
            label,
            exchange_id,
            masked_identifier: new_masked,
            created_at: existing.created_at,
            updated_at: now,
            status: existing.status,
            credential_configured: true,
            maker_fee_pct: new_maker,
            taker_fee_pct: new_taker,
        })
    }

    pub fn delete_account(&self, id: &str) -> Result<(), String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let raw_strategies: Option<String> = conn
            .query_row(
                "SELECT value FROM settings WHERE key = 'strategies'",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| format!("检查策略引用失败：{e}"))?;
        if let Some(json) = raw_strategies
            && let Ok(list) = serde_json::from_str::<Vec<StrategyInstance>>(&json)
        {
            for inst in list {
                if inst.leg_a.account_id == id || inst.leg_b.account_id == id {
                    return Err(format!(
                        "账户正被策略（{}）引用，请先删除或修改对应策略后再删除账户",
                        inst.display_tag()
                    ));
                }
            }
        }
        conn.execute("DELETE FROM accounts WHERE id = ?1", params![id])
            .map_err(|e| format!("删除账户失败：{e}"))?;
        Ok(())
    }

    pub fn load_instruments(&self) -> Vec<Instrument> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let Ok(mut stmt) = conn.prepare("SELECT payload FROM instruments") else {
            return vec![];
        };
        let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) else {
            return vec![];
        };
        let mut out = Vec::new();
        for payload in rows.flatten() {
            if let Ok(stored) = serde_json::from_str::<StoredInstrument>(&payload) {
                out.push(Instrument::from(stored));
            }
        }
        out
    }

    pub fn save_instruments(&self, instruments: &[Instrument]) {
        if instruments.is_empty() {
            return;
        }
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let Ok(tx) = conn.transaction() else {
            return;
        };
        {
            let Ok(mut stmt) = tx.prepare(
                "INSERT OR REPLACE INTO instruments (exchange_id, symbol, payload, updated_at)
                 VALUES (?1, ?2, ?3, ?4)",
            ) else {
                return;
            };
            for ins in instruments {
                let stored = StoredInstrument::from(ins);
                if let Ok(json) = serde_json::to_string(&stored) {
                    let _ = stmt.execute(params![ins.exchange_id, ins.symbol, json, ins.updated_at]);
                }
            }
        }
        let _ = tx.commit();
    }

    fn get_setting(&self, key: &str) -> Option<String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row(
            "SELECT value FROM settings WHERE key = ?1",
            params![key],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .ok()
        .flatten()
    }

    fn set_setting(&self, key: &str, value: &str) -> Result<(), String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "INSERT OR REPLACE INTO settings (key, value) VALUES (?1, ?2)",
            params![key, value],
        )
        .map_err(|e| format!("保存配置 {key} 失败：{e}"))?;
        Ok(())
    }

    fn enqueue_setting(&self, key: &str, value: String) {
        let _ = self.write_tx.try_send(DbWriteOp::SetSetting {
            key: key.to_string(),
            value,
        });
    }

    pub fn load_strategies(&self) -> Vec<StrategyInstance> {
        self.get_setting("strategies")
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default()
    }

    pub fn save_strategies(&self, items: &[StrategyInstance]) -> Result<(), String> {
        let json = serde_json::to_string(items).map_err(|e| e.to_string())?;
        self.set_setting("strategies", &json)
    }

    pub fn load_orders_snapshot(&self) -> OrderSnapshot {
        self.get_setting("orders_snapshot")
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default()
    }

    pub fn save_orders_snapshot(&self, snap: &OrderSnapshot) {
        if let Ok(json) = serde_json::to_string(snap) {
            self.enqueue_setting("orders_snapshot", json);
        }
    }

    pub fn load_strategy_records(&self) -> Vec<StrategyRecord> {
        self.get_setting("strategy_records")
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default()
    }

    pub fn save_strategy_records(&self, records: &[StrategyRecord]) {
        if let Ok(json) = serde_json::to_string(records) {
            self.enqueue_setting("strategy_records", json);
        }
    }

    pub fn load_fills(&self) -> Vec<TradeInfo> {
        self.get_setting("order_fills")
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default()
    }

    pub fn save_fills(&self, fills: &[TradeInfo]) {
        if let Ok(json) = serde_json::to_string(fills) {
            self.enqueue_setting("order_fills", json);
        }
    }

    /// Read optional custom proxy URL from `proxy.json`.
    pub fn load_proxy_url(&self) -> Option<String> {
        let path = self.data_dir.join("proxy.json");
        let raw = fs::read_to_string(path).ok()?;
        let parsed: ProxyFile = serde_json::from_str(&raw).ok()?;
        parsed
            .url
            .map(|u| u.trim().to_string())
            .filter(|u| !u.is_empty())
    }

    /// Save or clear custom proxy URL in `proxy.json`.
    pub fn save_proxy_url(&self, url: Option<&str>) -> Result<(), String> {
        let path = self.data_dir.join("proxy.json");
        let payload = ProxyFile {
            url: url.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()),
        };
        let json = serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?;
        fs::write(path, json).map_err(|e| format!("写入 proxy.json 失败：{e}"))
    }
}

impl PremiumStore for Storage {
    fn load_recent_minutes(&self, since_ms: i64) -> Result<Vec<PremiumMinuteRow>, String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn
            .prepare(
                "SELECT pair_key, minute_ts, mid_bps, sell_a_buy_b_bps, buy_a_sell_b_bps
                 FROM premium_minutes
                 WHERE minute_ts >= ?1
                 ORDER BY minute_ts ASC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(params![since_ms], |r| {
                Ok(PremiumMinuteRow {
                    pair_key: r.get(0)?,
                    minute_ts: r.get(1)?,
                    mid_bps: r.get(2)?,
                    sell_a_buy_b_bps: r.get(3)?,
                    buy_a_sell_b_bps: r.get(4)?,
                })
            })
            .map_err(|e| e.to_string())?;
        Ok(rows.flatten().collect())
    }

    fn upsert_minute(&self, row: PremiumMinuteRow) {
        let _ = self.write_tx.try_send(DbWriteOp::UpsertPremiumMinute(row));
    }

    fn prune_older_than(&self, cutoff_ms: i64) -> Result<usize, String> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "DELETE FROM premium_minutes WHERE minute_ts < ?1",
            params![cutoff_ms],
        )
        .map_err(|e| e.to_string())
    }
}

impl RoundStore for Storage {
    fn load_open_rounds(&self) -> Result<HashMap<String, ActiveRound>, String> {
        let Some(raw) = self.get_setting("open_rounds") else {
            return Ok(HashMap::new());
        };
        serde_json::from_str(&raw).map_err(|e| format!("解析 open_rounds 失败：{e}"))
    }

    fn save_open_rounds(&self, rounds: &HashMap<String, ActiveRound>) -> Result<(), String> {
        let json =
            serde_json::to_string(rounds).map_err(|e| format!("序列化 open_rounds 失败：{e}"))?;
        self.enqueue_setting("open_rounds", json);
        Ok(())
    }
}

fn load_or_create_vault_key(data_dir: &Path) -> Result<(Zeroizing<[u8; 32]>, Option<String>), String> {
    let key_path = data_dir.join("vault.key");
    if key_path.exists() {
        let raw = fs::read_to_string(&key_path).map_err(|e| format!("读取密钥文件失败：{e}"))?;
        let bytes = B64
            .decode(raw.trim())
            .map_err(|e| format!("解析密钥文件失败：{e}"))?;
        if bytes.len() != 32 {
            return Err("密钥文件长度无效（应为 32 字节）".to_string());
        }
        let mut key = Zeroizing::new([0u8; 32]);
        key.copy_from_slice(&bytes);
        return Ok((key, None));
    }

    let mut key = Zeroizing::new([0u8; 32]);
    rand::thread_rng().fill_bytes(key.as_mut());
    fs::write(&key_path, B64.encode(key.as_ref())).map_err(|e| format!("创建密钥文件失败：{e}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600));
    }
    Ok((key, None))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vault_round_trip_and_proxy_file_work() {
        let dir = std::env::temp_dir().join(format!("deun-storage-test-{}", uuid::Uuid::new_v4()));
        let storage = Storage::open(&dir).expect("open storage");

        let creds = serde_json::json!({"wallet": "0xabc", "apiKey": "secret123"});
        let view = storage
            .create_account(
                "acc-1".into(),
                "Main".into(),
                "hyperliquid".into(),
                "0xabc...123".into(),
                &creds,
                0.01,
                0.035,
            )
            .expect("create");
        assert_eq!(view.id, "acc-1");
        assert!(view.credential_configured);

        let (ex, dec) = storage.decrypt_account_credentials("acc-1").expect("decrypt");
        assert_eq!(ex, "hyperliquid");
        assert_eq!(dec["apiKey"], "secret123");

        storage
            .save_proxy_url(Some("http://127.0.0.1:7897"))
            .expect("save proxy");
        assert_eq!(
            storage.load_proxy_url().as_deref(),
            Some("http://127.0.0.1:7897")
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// Test 7 (P1-3): `premium_minutes` persists across restarts and prunes > 90 days on open.
    #[test]
    fn premium_minutes_persists_reloads_and_prunes_older_than_90_days() {
        let dir =
            std::env::temp_dir().join(format!("deun-premium-store-test-{}", uuid::Uuid::new_v4()));
        let now = now_ms();
        let fresh_ts = (now / 60_000) * 60_000 - 120_000;
        let stale_ts = now - PREMIUM_RETENTION_MS - 3_600_000; // > 90 days old

        {
            let storage = Storage::open(&dir).expect("open storage 1");
            storage.upsert_minute(PremiumMinuteRow {
                pair_key: "hyperliquid:BTC|lighter:BTC".into(),
                minute_ts: fresh_ts,
                mid_bps: 3.2,
                sell_a_buy_b_bps: 5.5,
                buy_a_sell_b_bps: -4.1,
            });
            storage.upsert_minute(PremiumMinuteRow {
                pair_key: "hyperliquid:BTC|lighter:BTC".into(),
                minute_ts: stale_ts,
                mid_bps: 1.0,
                sell_a_buy_b_bps: 2.0,
                buy_a_sell_b_bps: -2.0,
            });
            storage.flush_writes();
        }

        // Reopen simulates app restart: >90d row must be pruned, fresh row must reload.
        let storage2 = Storage::open(&dir).expect("open storage 2");
        let rows = storage2.load_recent_minutes(0).expect("load recent");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].minute_ts, fresh_ts);
        assert!((rows[0].mid_bps - 3.2).abs() < 1e-9);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn open_rounds_persists_and_reloads_across_restart() {
        let dir =
            std::env::temp_dir().join(format!("deun-open-rounds-test-{}", uuid::Uuid::new_v4()));
        {
            let storage = Storage::open(&dir).expect("open storage 1");
            let mut map = HashMap::new();
            map.insert(
                "s-1".to_string(),
                ActiveRound {
                    strategy_id: "s-1".into(),
                    strategy_kind: "spread".into(),
                    symbol: "BTC".into(),
                    exchange_a: "hyperliquid".into(),
                    exchange_b: "lighter".into(),
                    opened_at: 123_456,
                    signed_qty_a: 0.5,
                    avg_entry_a: 90_000.0,
                    avg_entry_b: 90_100.0,
                    total_fee_usd: 4.5,
                    realized_pnl_usd: 0.0,
                    peak_notional_usd: 45_025.0,
                },
            );
            storage.save_open_rounds(&map).expect("save open_rounds");
            storage.flush_writes();
        }
        let storage2 = Storage::open(&dir).expect("open storage 2");
        let reloaded = storage2.load_open_rounds().expect("load open_rounds");
        assert_eq!(reloaded.len(), 1);
        let r = reloaded.get("s-1").expect("s-1 round");
        assert_eq!(r.opened_at, 123_456);
        assert!((r.signed_qty_a - 0.5).abs() < 1e-9);
        assert!((r.avg_entry_a - 90_000.0).abs() < 1e-9);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn zero_plaintext_secret_bytes_on_disk_across_db_and_wal() {
        let dir =
            std::env::temp_dir().join(format!("deun-zero-plaintext-test-{}", uuid::Uuid::new_v4()));
        let secret_marker = "0x9f8e7d6c5b4a39281716151413121110deadbeefcafebabe0011223344556677";
        {
            let storage = Storage::open(&dir).expect("open storage");
            let creds = serde_json::json!({
                "wallet_address": "0x000000000000000000000000000000000000beef",
                "api_private_key": secret_marker
            });
            storage
                .create_account(
                    "acc-sec".into(),
                    "SecretTest".into(),
                    "hyperliquid".into(),
                    "0x0000...beef".into(),
                    &creds,
                    0.01,
                    0.035,
                )
                .expect("create account");
            storage.flush_writes();
        }

        let needle = secret_marker.as_bytes();
        let mut checked_files = 0usize;
        for entry in fs::read_dir(&dir).expect("read_dir").flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if name == "vault.key" {
                continue;
            }
            let raw = fs::read(&path).expect("read db/wal file");
            checked_files += 1;
            let found = raw.windows(needle.len()).any(|w| w == needle);
            assert!(
                !found,
                "plaintext secret bytes leaked into disk file: {}",
                path.display()
            );
        }
        assert!(checked_files >= 1, "expected at least one sqlite file on disk");
        let _ = fs::remove_dir_all(&dir);
    }
}
