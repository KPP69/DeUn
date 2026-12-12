//! Thread-safe 5 MiB size-rolling runtime log file writer (`<data_dir>/logs/deun.log`).
//!
//! Rotates `deun.log` -> `deun.log.1` -> `deun.log.2` -> `deun.log.3` whenever
//! writing the next chunk would exceed `max_bytes` (default 5 MiB), keeping at
//! most 3 historical backup files so portable deployments never exhaust disk.
//!
//! Implements both [`std::io::Write`] and [`tracing_subscriber::fmt::MakeWriter`]
//! so both `tracing` events and [`crate::state::AppState::push_log`] lines land
//! in the same bounded rolling file.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use tracing_subscriber::fmt::MakeWriter;

/// Default maximum size per log file before rotation (5 MiB).
pub const MAX_LOG_FILE_BYTES: u64 = 5 * 1024 * 1024;
/// Default maximum number of rotated backup files kept (`deun.log.1` .. `deun.log.3`).
pub const MAX_LOG_BACKUPS: usize = 3;

struct RollingInner {
    log_dir: PathBuf,
    file_name: String,
    max_bytes: u64,
    max_backups: usize,
    file: Option<File>,
    current_size: u64,
}

impl RollingInner {
    fn primary_path(&self) -> PathBuf {
        self.log_dir.join(&self.file_name)
    }

    fn backup_path(&self, idx: usize) -> PathBuf {
        self.log_dir.join(format!("{}.{idx}", self.file_name))
    }

    fn ensure_open(&mut self) -> io::Result<()> {
        if self.file.is_some() {
            return Ok(());
        }
        fs::create_dir_all(&self.log_dir)?;
        let path = self.primary_path();
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let size = file.metadata().map(|m| m.len()).unwrap_or(0);
        self.file = Some(file);
        self.current_size = size;
        Ok(())
    }

    fn rotate(&mut self) -> io::Result<()> {
        if let Some(mut f) = self.file.take() {
            let _ = f.flush();
        }
        fs::create_dir_all(&self.log_dir)?;

        if self.max_backups > 0 {
            let oldest = self.backup_path(self.max_backups);
            if oldest.exists() {
                let _ = fs::remove_file(&oldest);
            }
            for idx in (2..=self.max_backups).rev() {
                let src = self.backup_path(idx - 1);
                let dst = self.backup_path(idx);
                if src.exists() {
                    let _ = fs::rename(&src, &dst);
                }
            }
            let primary = self.primary_path();
            if primary.exists() {
                let _ = fs::rename(&primary, self.backup_path(1));
            }
        } else {
            let primary = self.primary_path();
            if primary.exists() {
                let _ = fs::remove_file(&primary);
            }
        }

        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(self.primary_path())?;
        self.file = Some(file);
        self.current_size = 0;
        Ok(())
    }

    fn write_bytes(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        self.ensure_open()?;
        let incoming = buf.len() as u64;
        if self.max_bytes > 0
            && self.current_size > 0
            && self.current_size.saturating_add(incoming) > self.max_bytes
        {
            self.rotate()?;
        }
        if let Some(ref mut f) = self.file {
            f.write_all(buf)?;
            self.current_size = self.current_size.saturating_add(incoming);
        }
        Ok(buf.len())
    }

    fn flush_file(&mut self) -> io::Result<()> {
        if let Some(ref mut f) = self.file {
            f.flush()?;
        }
        Ok(())
    }
}

/// Cloneable, thread-safe rolling file writer backed by `<log_dir>/deun.log`.
#[derive(Clone)]
pub struct RollingFileWriter {
    inner: Arc<Mutex<RollingInner>>,
}

impl RollingFileWriter {
    /// Create a rolling writer for `<log_dir>/deun.log` with 5 MiB cap and 3 backups.
    pub fn new(log_dir: PathBuf) -> Self {
        Self::with_limits(log_dir, MAX_LOG_FILE_BYTES, MAX_LOG_BACKUPS)
    }

    /// Create a rolling writer with custom byte limit and backup count (used in tests).
    pub fn with_limits(log_dir: PathBuf, max_bytes: u64, max_backups: usize) -> Self {
        let _ = fs::create_dir_all(&log_dir);
        Self {
            inner: Arc::new(Mutex::new(RollingInner {
                log_dir,
                file_name: "deun.log".to_string(),
                max_bytes,
                max_backups,
                file: None,
                current_size: 0,
            })),
        }
    }

    /// Path to the active primary log file (`<log_dir>/deun.log`).
    pub fn primary_path(&self) -> PathBuf {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .primary_path()
    }

    /// Append a single line (automatically terminated with `\n`), ignoring I/O errors
    /// so logging never disrupts trading or UI threads.
    pub fn append_line(&self, line: &str) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut payload = String::with_capacity(line.len() + 1);
        payload.push_str(line);
        if !payload.ends_with('\n') {
            payload.push('\n');
        }
        let _ = g.write_bytes(payload.as_bytes());
        let _ = g.flush_file();
    }
}

impl Write for RollingFileWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.write_bytes(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.flush_file()
    }
}

impl<'a> MakeWriter<'a> for RollingFileWriter {
    type Writer = RollingFileWriter;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rolling_writer_rotates_and_caps_backups_at_three() {
        let dir = std::env::temp_dir().join(format!("deun-rolling-log-{}", uuid::Uuid::new_v4()));
        let writer = RollingFileWriter::with_limits(dir.clone(), 120, 3);

        // Write 10 lines of ~50 bytes each (~500 bytes total -> multiple rotations).
        for i in 0..10 {
            writer.append_line(&format!(
                "[line-{i:02}] 0123456789abcdefghijklmnopqrstuvwxyz"
            ));
        }

        let primary = dir.join("deun.log");
        let b1 = dir.join("deun.log.1");
        let b2 = dir.join("deun.log.2");
        let b3 = dir.join("deun.log.3");
        let b4 = dir.join("deun.log.4");

        assert!(primary.exists(), "primary deun.log must exist");
        assert!(b1.exists(), "deun.log.1 must exist");
        assert!(b2.exists(), "deun.log.2 must exist");
        assert!(b3.exists(), "deun.log.3 must exist");
        assert!(!b4.exists(), "must never exceed 3 backup files");

        let latest = fs::read_to_string(&primary).expect("read primary");
        assert!(latest.contains("[line-09]"), "primary must hold newest log line");
        assert!(
            fs::metadata(&primary).unwrap().len() <= 120,
            "primary file size must stay within limit"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
