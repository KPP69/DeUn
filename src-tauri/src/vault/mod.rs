//! Portable local credential vault (phase 2).
//!
//! Layout — everything lives in the exe-adjacent `./data` directory:
//! - `vault.key`: 32 random bytes, generated once on first start (0600 on Unix).
//! - `vault.enc`: `nonce(12) || AES-256-GCM ciphertext`, where the plaintext is
//!   a JSON object mapping account id -> credential object.
//!
//! The key and the ciphertext sit in the same folder by design (portable,
//! copy-the-folder-and-it-works). This protects against plaintext exposure,
//! not against an attacker who obtains both files — an accepted trade-off.
//!
//! Safety rules enforced here:
//! - If `vault.enc` exists but `vault.key` is missing, refuse to start the
//!   vault (never generate a new key and orphan existing data).
//! - If decryption fails, return an error and leave the file untouched
//!   (never silently rebuild or overwrite).
//! - Every encryption uses a fresh CSPRNG nonce.
//! - Writes go to a temp file and are atomically renamed over the target.
//! - Key material never appears in logs, errors, SQLite or the frontend.

use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;

use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM};
use rand::rngs::OsRng;
use rand::RngCore;
use serde_json::Value;

use crate::portable::PortablePaths;

const KEY_LEN: usize = 32;
const NONCE_LEN: usize = 12;
/// Smallest valid vault.enc: nonce + GCM tag (16) with empty plaintext.
const MIN_ENC_LEN: usize = NONCE_LEN + 16;

#[derive(Debug, thiserror::Error)]
pub enum VaultError {
    #[error("vault.key 缺失，但 vault.enc 存在；拒绝生成新密钥，否则已有加密凭证将无法恢复")]
    MissingKeyWithData,
    #[error("vault.key 长度不正确（{0} 字节，应为 32 字节），文件可能已损坏")]
    InvalidKeyLength(usize),
    #[error("vault.enc 解密失败，文件可能已损坏或与 vault.key 不匹配，原文件未做任何修改")]
    DecryptFailed,
    #[error("vault.enc 格式错误（太短，不含随机数与认证标签）")]
    MalformedVault,
    #[error("加密凭证失败")]
    EncryptFailed,
    #[error("vault 文件读写失败：{0}")]
    Io(#[from] std::io::Error),
    #[error("vault 数据序列化失败：{0}")]
    Serde(#[from] serde_json::Error),
}

pub type VaultResult<T> = Result<T, VaultError>;

fn cipher(key: &[u8; KEY_LEN]) -> VaultResult<LessSafeKey> {
    let unbound = UnboundKey::new(&AES_256_GCM, key).map_err(|_| VaultError::EncryptFailed)?;
    Ok(LessSafeKey::new(unbound))
}

fn encrypt_bytes(key: &[u8; KEY_LEN], plaintext: &[u8]) -> VaultResult<Vec<u8>> {
    let mut nonce = [0u8; NONCE_LEN];
    OsRng.fill_bytes(&mut nonce);
    let mut in_out = plaintext.to_vec();
    cipher(key)?
        .seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::empty(),
            &mut in_out,
        )
        .map_err(|_| VaultError::EncryptFailed)?;
    let mut out = Vec::with_capacity(NONCE_LEN + in_out.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&in_out);
    Ok(out)
}

fn decrypt_bytes(key: &[u8; KEY_LEN], data: &[u8]) -> VaultResult<Vec<u8>> {
    if data.len() < MIN_ENC_LEN {
        return Err(VaultError::MalformedVault);
    }
    let (nonce_bytes, ciphertext) = data.split_at(NONCE_LEN);
    let nonce = Nonce::try_assume_unique_for_key(nonce_bytes)
        .map_err(|_| VaultError::DecryptFailed)?;
    let mut in_out = ciphertext.to_vec();
    let plain_len = cipher(key)
        .map_err(|_| VaultError::DecryptFailed)?
        .open_in_place(nonce, Aad::empty(), &mut in_out)
        .map_err(|_| VaultError::DecryptFailed)?
        .len();
    in_out.truncate(plain_len);
    Ok(in_out)
}

/// Create the temp file for an atomic write. On Unix the file is created
/// with mode 0600 in the same open() call, so sensitive material (the vault
/// key) never exists on disk with looser permissions — no create-then-chmod
/// window. Windows keeps the default permissions.
use crate::portable::create_tmp_file;

/// Zeroize sensitive bytes in memory via `zeroize` (volatile wipe + fence, zero `unsafe`).
fn zeroize_bytes(buf: &mut [u8]) {
    zeroize::Zeroize::zeroize(buf);
}

/// Recursively zeroize decrypted secret `String`s inside a `serde_json::Value`.
pub(crate) fn zeroize_json_value(v: &mut Value) {
    match v {
        Value::String(s) => zeroize::Zeroize::zeroize(s),
        Value::Array(arr) => {
            for item in arr.iter_mut() {
                zeroize_json_value(item);
            }
        }
        Value::Object(map) => {
            for val in map.values_mut() {
                zeroize_json_value(val);
            }
        }
        _ => {}
    }
}

/// Write `bytes` to `path` via a distinct temp file (`<path>.tmp`) + atomic
/// rename, so a crash mid-write can never corrupt the previous good file and
/// `vault.key` / `vault.enc` never share the same temp filename.
fn atomic_write(path: &Path, bytes: &[u8]) -> VaultResult<()> {
    static TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let pid = std::process::id();
    let nonce_suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(format!(".tmp.{pid}.{seq}.{nonce_suffix}"));
    let tmp = std::path::PathBuf::from(tmp_os);
    let write_res: VaultResult<()> = (|| {
        let mut f = create_tmp_file(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    if let Err(e) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.into());
    }
    // Best-effort parent directory fsync so the rename metadata survives power
    // loss; ignore errors on filesystems / platforms where dir fsync is unsupported.
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        if let Ok(dir) = std::fs::File::open(parent) {
            let _ = dir.sync_all();
        }
    }
    Ok(())
}

fn write_key_file(path: &Path, key: &[u8; KEY_LEN]) -> VaultResult<()> {
    atomic_write(path, key)
}

fn read_regular_file_checked(
    path: &Path,
    tighten_0600: bool,
    label: &str,
) -> VaultResult<zeroize::Zeroizing<Vec<u8>>> {
    use std::io::Read;
    #[cfg(unix)]
    {
        if let Ok(meta) = std::fs::symlink_metadata(path) {
            if meta.file_type().is_symlink() {
                return Err(VaultError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("refusing to read {label} through symlink"),
                )));
            }
            if !meta.file_type().is_file() {
                return Err(VaultError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("refusing to read non-regular {label} file"),
                )));
            }
        }
    }
    let mut open_opts = std::fs::OpenOptions::new();
    open_opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        #[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "x86")))]
        const O_NOFOLLOW: i32 = 0x20000;
        #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
        const O_NOFOLLOW: i32 = 0x10000;
        #[cfg(target_os = "macos")]
        const O_NOFOLLOW: i32 = 0x0100;
        #[cfg(any(
            all(target_os = "linux", any(target_arch = "x86_64", target_arch = "x86", target_arch = "aarch64")),
            target_os = "macos"
        ))]
        open_opts.custom_flags(O_NOFOLLOW);
    }
    let mut file = open_opts.open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(VaultError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("refusing to read non-regular {label} file"),
        )));
    }
    #[cfg(unix)]
    if tighten_0600 {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            if let Err(e) = file.set_permissions(std::fs::Permissions::from_mode(0o600)) {
                tracing::warn!("[vault] failed to tighten {label} permissions to 0600: {e}");
            }
        }
    }
    #[cfg(not(unix))]
    let _ = tighten_0600;
    let mut bytes = zeroize::Zeroizing::new(Vec::new());
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn read_key_file(path: &Path) -> VaultResult<zeroize::Zeroizing<[u8; KEY_LEN]>> {
    let bytes = read_regular_file_checked(path, true, "vault key")?;
    if bytes.len() != KEY_LEN {
        return Err(VaultError::InvalidKeyLength(bytes.len()));
    }
    let mut key = zeroize::Zeroizing::new([0u8; KEY_LEN]);
    key.copy_from_slice(&bytes);
    Ok(key)
}

fn generate_key() -> zeroize::Zeroizing<[u8; KEY_LEN]> {
    let mut key = zeroize::Zeroizing::new([0u8; KEY_LEN]);
    OsRng.fill_bytes(&mut *key);
    key
}

/// Encrypted credential store keyed by account id.
pub struct VaultStore {
    paths: PortablePaths,
    key: zeroize::Zeroizing<[u8; KEY_LEN]>,
    store: Mutex<HashMap<String, Value>>,
}

impl Drop for VaultStore {
    fn drop(&mut self) {
        zeroize_bytes(&mut *self.key);
        let map = match self.store.get_mut() {
            Ok(m) => m,
            Err(e) => e.into_inner(),
        };
        for val in map.values_mut() {
            zeroize_json_value(val);
        }
        map.clear();
    }
}

impl VaultStore {
    /// Open (or first-time initialize) the vault under `paths.data_dir`.
    ///
    /// State machine:
    /// - no key, no enc  -> generate key, create empty vault
    /// - key, no enc     -> load key, create empty vault
    /// - key + enc       -> load key, decrypt (error propagates, file untouched)
    /// - enc, no key     -> hard error, nothing is created or overwritten
    pub fn open(paths: &PortablePaths) -> VaultResult<Self> {
        paths.ensure_dirs()?;
        let key_exists = paths.vault_key_path.try_exists()?;
        let enc_exists = paths.vault_enc_path.try_exists()?;
        match (key_exists, enc_exists) {
            (false, true) => Err(VaultError::MissingKeyWithData),
            (false, false) => {
                let key = generate_key();
                // A failure here must abort: never continue with an
                // unpersisted key.
                write_key_file(&paths.vault_key_path, &key)?;
                let store = Self {
                    paths: paths.clone(),
                    key,
                    store: Mutex::new(HashMap::new()),
                };
                store.persist_locked(&HashMap::new())?;
                Ok(store)
            }
            (true, _) => {
                let key = read_key_file(&paths.vault_key_path)?;
                let map = if enc_exists {
                    let raw = read_regular_file_checked(&paths.vault_enc_path, false, "vault data")?;
                    let mut plain = decrypt_bytes(&key, &raw)?;
                    let parsed = serde_json::from_slice::<HashMap<String, Value>>(&plain)
                        .map_err(|_| VaultError::DecryptFailed);
                    zeroize_bytes(&mut plain);
                    parsed?
                } else {
                    HashMap::new()
                };
                let store = Self {
                    paths: paths.clone(),
                    key,
                    store: Mutex::new(map),
                };
                if !enc_exists {
                    let snapshot = store.snapshot();
                    store.persist_locked(&snapshot)?;
                }
                Ok(store)
            }
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Value>> {
        self.store.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn snapshot(&self) -> HashMap<String, Value> {
        self.lock().clone()
    }

    fn persist_locked(&self, map: &HashMap<String, Value>) -> VaultResult<()> {
        let mut plain = serde_json::to_vec(map)?;
        let sealed = encrypt_bytes(&self.key, &plain);
        zeroize_bytes(&mut plain);
        atomic_write(&self.paths.vault_enc_path, &sealed?)
    }

    pub fn has(&self, account_id: &str) -> bool {
        self.lock().contains_key(account_id)
    }

    pub fn get(&self, account_id: &str) -> Option<Value> {
        self.lock().get(account_id).cloned()
    }

    /// Insert or replace the credentials for `account_id`. If persisting
    /// fails, the in-memory change is rolled back.
    pub fn set(&self, account_id: &str, credentials: Value) -> VaultResult<()> {
        let mut map = self.lock();
        let old = map.insert(account_id.to_string(), credentials);
        if let Err(e) = self.persist_locked(&map) {
            let rejected = match old {
                Some(v) => map.insert(account_id.to_string(), v),
                None => map.remove(account_id),
            };
            if let Some(mut v) = rejected {
                zeroize_json_value(&mut v);
            }
            return Err(e);
        }
        if let Some(mut prev) = old {
            zeroize_json_value(&mut prev);
        }
        Ok(())
    }

    /// Remove the credentials for `account_id`, returning the previous value
    /// (so callers can restore it if a later step fails; callers that discard
    /// the returned value can wipe it with `zeroize_json_value`). If persisting
    /// fails, the in-memory change is rolled back.
    pub fn remove(&self, account_id: &str) -> VaultResult<Option<Value>> {
        let mut map = self.lock();
        let Some((mut key_owned, old)) = map.remove_entry(account_id) else {
            return Ok(None);
        };
        match self.persist_locked(&map) {
            Ok(()) => {
                zeroize::Zeroize::zeroize(&mut key_owned);
                Ok(Some(old))
            }
            Err(e) => {
                map.insert(key_owned, old);
                Err(e)
            }
        }
    }

    /// Remove and immediately zeroize the credentials for `account_id`.
    /// Returns `Ok(true)` if an entry existed and was wiped.
    pub fn remove_and_zeroize(&self, account_id: &str) -> VaultResult<bool> {
        match self.remove(account_id)? {
            Some(mut prev) => {
                zeroize_json_value(&mut prev);
                Ok(true)
            }
            None => Ok(false),
        }
    }
}

/// App-facing handle: a vault that failed to initialize (corrupt file,
/// missing key) must surface a clear error to the account commands without
/// taking down the whole app or touching the original files.
pub struct VaultHandle {
    result: Result<VaultStore, String>,
}

impl VaultHandle {
    pub fn open(paths: &PortablePaths) -> Self {
        match VaultStore::open(paths) {
            Ok(store) => Self { result: Ok(store) },
            Err(e) => {
                // Error text never contains key material or credentials.
                eprintln!("[vault] initialization failed: {e}");
                Self {
                    result: Err(e.to_string()),
                }
            }
        }
    }

    pub fn store(&self) -> Result<&VaultStore, String> {
        self.result.as_ref().map_err(|e| e.clone())
    }

    pub fn init_error(&self) -> Option<&str> {
        self.result.as_ref().err().map(|e| e.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_paths(tag: &str) -> PortablePaths {
        let root = std::env::temp_dir().join(format!(
            "deun-vault-test-{}-{}",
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

    fn creds() -> Value {
        serde_json::json!({"wallet_address": "0xabc", "agent_private_key": "0xsecret"})
    }

    #[test]
    fn first_init_creates_key_and_empty_vault_then_roundtrips() {
        let paths = temp_paths("init");
        let store = VaultStore::open(&paths).expect("open");
        assert!(paths.vault_key_path.exists());
        assert!(paths.vault_enc_path.exists());
        store.set("acc-1", creds()).expect("set");
        drop(store);
        let reopened = VaultStore::open(&paths).expect("reopen");
        assert_eq!(reopened.get("acc-1"), Some(creds()));
    }

    #[test]
    fn missing_key_with_existing_vault_is_an_error_and_creates_nothing() {
        let paths = temp_paths("missing-key");
        let store = VaultStore::open(&paths).expect("open");
        store.set("acc-1", creds()).expect("set");
        drop(store);
        std::fs::remove_file(&paths.vault_key_path).unwrap();
        let enc_before = std::fs::read(&paths.vault_enc_path).unwrap();
        assert!(VaultStore::open(&paths).is_err());
        assert!(!paths.vault_key_path.exists(), "must not regenerate a key");
        assert_eq!(std::fs::read(&paths.vault_enc_path).unwrap(), enc_before);
    }

    #[test]
    fn corrupted_vault_is_an_error_and_file_is_untouched() {
        let paths = temp_paths("corrupt");
        let store = VaultStore::open(&paths).expect("open");
        store.set("acc-1", creds()).expect("set");
        drop(store);
        let mut raw = std::fs::read(&paths.vault_enc_path).unwrap();
        let last = raw.len() - 1;
        raw[last] ^= 0xff;
        std::fs::write(&paths.vault_enc_path, &raw).unwrap();
        assert!(VaultStore::open(&paths).is_err());
        assert_eq!(std::fs::read(&paths.vault_enc_path).unwrap(), raw);
    }

    #[test]
    fn every_encryption_uses_a_fresh_nonce() {
        let paths = temp_paths("nonce");
        let store = VaultStore::open(&paths).expect("open");
        store.set("acc-1", creds()).expect("set");
        let first = std::fs::read(&paths.vault_enc_path).unwrap();
        store.set("acc-1", creds()).expect("set again");
        let second = std::fs::read(&paths.vault_enc_path).unwrap();
        assert_ne!(first, second, "same plaintext must seal differently");
        assert_ne!(&first[..NONCE_LEN], &second[..NONCE_LEN]);
    }

    #[test]
    fn remove_persists_across_reopen() {
        let paths = temp_paths("remove");
        let store = VaultStore::open(&paths).expect("open");
        store.set("acc-1", creds()).expect("set");
        assert_eq!(store.remove("acc-1").expect("remove"), Some(creds()));
        drop(store);
        let reopened = VaultStore::open(&paths).expect("reopen");
        assert_eq!(reopened.get("acc-1"), None);
        assert!(!reopened.has("acc-1"));
    }

    #[test]
    fn key_only_state_creates_empty_vault() {
        let paths = temp_paths("key-only");
        let store = VaultStore::open(&paths).expect("open");
        drop(store);
        std::fs::remove_file(&paths.vault_enc_path).unwrap();
        let reopened = VaultStore::open(&paths).expect("reopen with key only");
        assert_eq!(reopened.get("acc-1"), None);
        assert!(paths.vault_enc_path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn key_file_has_0600_permissions_on_unix() {
        use std::os::unix::fs::PermissionsExt;
        let paths = temp_paths("perms");
        let _ = VaultStore::open(&paths).expect("open");
        let mode = std::fs::metadata(&paths.vault_key_path)
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn paths_point_into_data_dir() {
        let paths = temp_paths("layout");
        assert!(paths.vault_key_path.starts_with(&paths.data_dir));
        assert!(paths.vault_enc_path.starts_with(&paths.data_dir));
    }

    #[test]
    fn zeroize_json_value_wipes_nested_secrets() {
        let mut v = serde_json::json!({
            "wallet_address": "0xabc123",
            "agent_private_key": "0xsupersecretkey",
            "nested": {
                "api_secret": "top-secret-token",
                "keys": ["k1-secret", "k2-secret", 42, true, null],
                "count": 7
            }
        });
        zeroize_json_value(&mut v);
        assert_eq!(v["wallet_address"], Value::String(String::new()));
        assert_eq!(v["agent_private_key"], Value::String(String::new()));
        assert_eq!(v["nested"]["api_secret"], Value::String(String::new()));
        assert_eq!(v["nested"]["keys"][0], Value::String(String::new()));
        assert_eq!(v["nested"]["keys"][1], Value::String(String::new()));
        assert_eq!(v["nested"]["keys"][2], serde_json::json!(42));
        assert_eq!(v["nested"]["keys"][3], serde_json::json!(true));
        assert_eq!(v["nested"]["keys"][4], Value::Null);
        assert_eq!(v["nested"]["count"], serde_json::json!(7));
    }
}
