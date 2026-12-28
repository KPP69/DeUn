//! File logging: `./data/logs/app.log`, 5 MB x 2 rolling, via the
//! existing `tracing` + `tracing-subscriber` (no new dependency).
//!
//! Levels: warn/error are always written; info only for the lines the
//! codebase emits deliberately (network / order / risk / strategy —
//! search, catalog and refresh instrumentation). There is no stdout
//! sink: the Windows GUI build has no console, and the in-app console
//! drawer already exists via the bus.
//!
//! The writer is best-effort: if the log file cannot be opened, lines
//! are discarded (with one `eprintln!`) and the app keeps running.

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{sync_channel, SyncSender};

/// One log file holds at most this many bytes before rotation.
const MAX_BYTES: u64 = 5 * 1024 * 1024;
/// Bounded queue depth for async log writes; excess lines are dropped on
/// `TrySendError::Full` so Tokio workers never stall on disk I/O or rotation.
const LOG_CHANNEL_CAPACITY: usize = 4096;

/// Append-only writer that rotates `app.log` to `app.log.1` (keeping
/// only the previous file) once it passes [`MAX_BYTES`].
struct RollingWriter {
    dir: PathBuf,
    file: Option<File>,
    written: u64,
}

impl RollingWriter {
    fn new(dir: &Path) -> Self {
        let path = dir.join("app.log");
        let written = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let file = OpenOptions::new().create(true).append(true).open(&path);
        let file = match file {
            Ok(f) => Some(f),
            Err(e) => {
                eprintln!("[logging] cannot open {path:?}: {e}");
                None
            }
        };
        Self {
            dir: dir.to_path_buf(),
            file,
            written,
        }
    }

    fn rotate(&mut self) {
        // Close the open handle before renaming; on Windows, renaming an
        // open file handle fails with ERROR_SHARING_VIOLATION.
        self.file = None;
        let cur = self.dir.join("app.log");
        let prev = self.dir.join("app.log.1");
        let _ = std::fs::remove_file(&prev);
        let rotated = match std::fs::rename(&cur, &prev) {
            Ok(()) => true,
            Err(e) => {
                eprintln!("[logging] rotate rename {cur:?} -> {prev:?} failed: {e}");
                false
            }
        };
        self.file = OpenOptions::new().create(true).append(true).open(&cur).ok();
        self.written = if rotated {
            0
        } else {
            std::fs::metadata(&cur).map(|m| m.len()).unwrap_or(0)
        };
    }
}

impl Write for RollingWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let Some(f) = self.file.as_mut() else {
            return Ok(buf.len());
        };
        if self.written + buf.len() as u64 > MAX_BYTES {
            self.rotate();
            let Some(f) = self.file.as_mut() else {
                return Ok(buf.len());
            };
            let n = f.write(buf)?;
            self.written += n as u64;
            return Ok(n);
        }
        let n = f.write(buf)?;
        self.written += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        match self.file.as_mut() {
            Some(f) => f.flush(),
            None => Ok(()),
        }
    }
}

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Clone)]
struct AsyncLogMaker {
    tx: SyncSender<Vec<u8>>,
    dropped: Arc<AtomicU64>,
}

struct AsyncLogWriter {
    tx: SyncSender<Vec<u8>>,
    dropped: Arc<AtomicU64>,
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for AsyncLogMaker {
    type Writer = AsyncLogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        AsyncLogWriter {
            tx: self.tx.clone(),
            dropped: Arc::clone(&self.dropped),
        }
    }
}

impl Write for AsyncLogWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if !buf.is_empty() {
            let pending_drops = self.dropped.swap(0, Ordering::Relaxed);
            let payload = if pending_drops > 0 {
                let notice = format!("[logger] dropped {pending_drops} log chunks\n");
                let mut combined = Vec::with_capacity(notice.len() + buf.len());
                combined.extend_from_slice(notice.as_bytes());
                combined.extend_from_slice(buf);
                combined
            } else {
                buf.to_vec()
            };
            if self.tx.try_send(payload).is_err() {
                self.dropped
                    .fetch_add(pending_drops.saturating_add(1), Ordering::Relaxed);
            }
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Install the global tracing subscriber writing to `./data/logs/app.log` via
/// a dedicated non-blocking background thread (`deun-logger`). Safe to call
/// once at startup; a second call is a no-op. Never panics.
pub fn init(log_dir: &Path) {
    let (tx, rx) = sync_channel::<Vec<u8>>(LOG_CHANNEL_CAPACITY);
    let dropped = Arc::new(AtomicU64::new(0));
    let dir = log_dir.to_path_buf();
    let _ = std::thread::Builder::new()
        .name("deun-logger".into())
        .spawn(move || {
            let mut writer = RollingWriter::new(&dir);
            while let Ok(chunk) = rx.recv() {
                let _ = writer.write_all(&chunk);
                while let Ok(next) = rx.try_recv() {
                    let _ = writer.write_all(&next);
                }
                let _ = writer.flush();
            }
        });
    let _ = tracing_subscriber::fmt()
        .with_writer(AsyncLogMaker { tx, dropped })
        .with_ansi(false)
        .with_env_filter("warn,deun_lib=info")
        .try_init();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn async_log_writer_counts_dropped_chunks_and_reports_on_recovery() {
        let (tx, rx) = sync_channel::<Vec<u8>>(1);
        let dropped = Arc::new(AtomicU64::new(0));
        let mut writer = AsyncLogWriter {
            tx,
            dropped: Arc::clone(&dropped),
        };

        writer.write_all(b"first\n").unwrap();
        // Channel full: these two chunks must be dropped and counted.
        writer.write_all(b"second\n").unwrap();
        writer.write_all(b"third\n").unwrap();
        assert_eq!(dropped.load(Ordering::Relaxed), 2);

        // Drain the first chunk to free space.
        assert_eq!(rx.recv().unwrap(), b"first\n");

        // Next write must prepend the dropped notice and reset counter to 0.
        writer.write_all(b"fourth\n").unwrap();
        assert_eq!(dropped.load(Ordering::Relaxed), 0);
        let recovered = String::from_utf8(rx.recv().unwrap()).unwrap();
        assert_eq!(recovered, "[logger] dropped 2 log chunks\nfourth\n");
    }
}
