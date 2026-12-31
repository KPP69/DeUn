use std::path::PathBuf;

/// Portable root: directory of the executable. All persistence lives in ./data next to the exe.
/// In dev (cargo run) current_exe is target/debug/deun(.exe) — data still sits next to that exe, never in OS config dirs.
#[derive(Clone, Debug)]
pub struct PortablePaths {
    pub root: PathBuf,
    pub data_dir: PathBuf,
    pub db_path: PathBuf,
    pub log_dir: PathBuf,
    pub vault_key_path: PathBuf,
    pub vault_enc_path: PathBuf,
}

impl PortablePaths {
    pub fn resolve() -> Self {
        let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("."));
        let root = exe
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."));
        let data_dir = root.join("data");
        let log_dir = data_dir.join("logs");
        let db_path = data_dir.join("deun.db");
        let vault_key_path = data_dir.join("vault.key");
        let vault_enc_path = data_dir.join("vault.enc");
        Self {
            root,
            data_dir,
            db_path,
            log_dir,
            vault_key_path,
            vault_enc_path,
        }
    }

    pub fn ensure_dirs(&self) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.data_dir)?;
        std::fs::create_dir_all(&self.log_dir)?;
        Ok(())
    }
}

/// Exe-adjacent `./data` directory (the folder itself is created by
/// `PortablePaths::ensure_dirs`; subdirectories such as `webview` are
/// created on demand by their owners, e.g. WebView2).
pub fn data_dir() -> PathBuf {
    PortablePaths::resolve().data_dir
}

const MAX_CRASH_LOG_BYTES: u64 = 2 * 1024 * 1024;
static CRASH_LOG_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Open a log file for append with owner-only (`0600`) permissions on Unix.
pub(crate) fn open_append_private(path: &std::path::Path) -> std::io::Result<std::fs::File> {
    #[cfg(unix)]
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "refusing to open symlink log file",
            ));
        }
        if !meta.file_type().is_file() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "refusing to open non-regular log file",
            ));
        }
    }
    let mut opts = std::fs::OpenOptions::new();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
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
        opts.custom_flags(O_NOFOLLOW);
    }
    let file = opts.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = file.set_permissions(std::fs::Permissions::from_mode(0o600));
    }
    Ok(file)
}

fn rotate_and_append_crash_log(
    crash_log: &std::path::Path,
    crash_log_prev: &std::path::Path,
    msg: &str,
    max_bytes: u64,
) {
    // Non-blocking lock inside panic hook so a panicked holder never deadlocks.
    let _guard = match CRASH_LOG_LOCK.try_lock() {
        Ok(g) => Some(g),
        Err(std::sync::TryLockError::Poisoned(p)) => Some(p.into_inner()),
        Err(std::sync::TryLockError::WouldBlock) => None,
    };
    if _guard.is_some()
        && std::fs::metadata(crash_log)
            .map(|m| m.len() >= max_bytes)
            .unwrap_or(false)
    {
        let _ = std::fs::remove_file(crash_log_prev);
        let _ = std::fs::rename(crash_log, crash_log_prev);
    }
    if let Ok(mut f) = open_append_private(crash_log) {
        use std::io::Write;
        let _ = f.write_all(msg.as_bytes());
    }
}

/// Install a panic hook that appends every panic (message, location and
/// backtrace) to ./data/logs/crash.log next to the exe, so a release build
/// with the Windows GUI subsystem never dies silently. Call this as the
/// very first thing in main()/run(), before any code that can panic.
pub fn install_panic_hook() {
    let paths = PortablePaths::resolve();
    let _ = paths.ensure_dirs();
    let crash_log = paths.log_dir.join("crash.log");
    let crash_log_prev = paths.log_dir.join("crash.log.1");
    std::panic::set_hook(Box::new(move |info| {
        let ts = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ");
        let backtrace = std::backtrace::Backtrace::force_capture();
        let raw_info = format!("{info}");
        let safe_info = crate::net::redact_url_query(&raw_info);
        let msg = format!("[{ts}] PANIC {safe_info}\nbacktrace:\n{backtrace}\n---\n");
        eprint!("{msg}");
        rotate_and_append_crash_log(&crash_log, &crash_log_prev, &msg, MAX_CRASH_LOG_BYTES);
    }));
}

/// Create a new temporary file for an atomic write. On Unix the file is created
/// with mode `0600` in the same `open()` call (no create-then-chmod window).
#[cfg(unix)]
pub(crate) fn create_tmp_file(tmp: &std::path::Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(tmp)
}

#[cfg(not(unix))]
pub(crate) fn create_tmp_file(tmp: &std::path::Path) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(tmp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rotate_and_append_crash_log_rotates_at_threshold_and_preserves_0600() {
        let dir = std::env::temp_dir().join(format!("deun-crash-rot-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let log = dir.join("crash.log");
        let prev = dir.join("crash.log.1");

        // Write first entry above tiny threshold (16 bytes).
        rotate_and_append_crash_log(&log, &prev, "0123456789abcdef
", 16);
        assert!(log.exists());
        assert!(!prev.exists());

        // Second write triggers rotation to crash.log.1 and starts fresh crash.log.
        rotate_and_append_crash_log(&log, &prev, "second-panic
", 16);
        assert_eq!(
            std::fs::read_to_string(&prev).expect("read prev"),
            "0123456789abcdef
"
        );
        assert_eq!(
            std::fs::read_to_string(&log).expect("read current"),
            "second-panic
"
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&log).expect("meta").permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "crash.log must be created with mode 0600");
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
