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

use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{sync_channel, SyncSender};
use std::time::{Duration, Instant};

/// One log file holds at most this many bytes before rotation.
const MAX_BYTES: u64 = 5 * 1024 * 1024;
/// Backoff interval after a failed log rename (e.g. Windows sharing violation)
/// so the logger thread does not enter a tight retry storm on every log line.
const ROTATE_RETRY_COOLDOWN: Duration = Duration::from_secs(30);
/// Bounded queue depth for async log writes; excess lines are dropped on
/// `TrySendError::Full` so Tokio workers never stall on disk I/O or rotation.
const LOG_CHANNEL_CAPACITY: usize = 4096;

/// Append-only writer that rotates `app.log` to `app.log.1` (keeping
/// only the previous file) once it passes [`MAX_BYTES`].
struct RollingWriter {
    dir: PathBuf,
    file: Option<File>,
    written: u64,
    next_rotate_after: Option<Instant>,
}

impl RollingWriter {
    fn new(dir: &Path) -> Self {
        let path = dir.join("app.log");
        let written = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let file = crate::portable::open_append_private(&path);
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
            next_rotate_after: None,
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
        match crate::portable::open_append_private(&cur) {
            Ok(f) => {
                self.file = Some(f);
                if rotated {
                    self.written = 0;
                    self.next_rotate_after = None;
                } else {
                    self.written = std::fs::metadata(&cur).map(|m| m.len()).unwrap_or(0);
                    self.next_rotate_after = Some(Instant::now() + ROTATE_RETRY_COOLDOWN);
                }
            }
            Err(e) => {
                eprintln!("[logging] reopen {cur:?} after rotate failed: {e}");
                self.file = None;
                self.next_rotate_after = Some(Instant::now() + ROTATE_RETRY_COOLDOWN);
            }
        }
    }

    fn try_reopen_if_needed(&mut self) {
        if self.file.is_some() {
            return;
        }
        let can_retry = self
            .next_rotate_after
            .is_none_or(|deadline| Instant::now() >= deadline);
        if !can_retry {
            return;
        }
        let cur = self.dir.join("app.log");
        match crate::portable::open_append_private(&cur) {
            Ok(f) => {
                self.written = std::fs::metadata(&cur).map(|m| m.len()).unwrap_or(0);
                self.file = Some(f);
                self.next_rotate_after = None;
            }
            Err(e) => {
                eprintln!("[logging] retry open {cur:?} failed: {e}");
                self.next_rotate_after = Some(Instant::now() + ROTATE_RETRY_COOLDOWN);
            }
        }
    }
}

impl Write for RollingWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.try_reopen_if_needed();
        let Some(f) = self.file.as_mut() else {
            return Ok(buf.len());
        };
        let can_rotate = self
            .next_rotate_after
            .is_none_or(|deadline| Instant::now() >= deadline);
        if can_rotate && self.written + buf.len() as u64 > MAX_BYTES {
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

enum LogMsg {
    Chunk(Vec<u8>),
    Flush(SyncSender<()>),
}

static LOG_TX: std::sync::OnceLock<SyncSender<LogMsg>> = std::sync::OnceLock::new();

#[derive(Clone)]
struct AsyncLogMaker {
    tx: SyncSender<LogMsg>,
    dropped: Arc<AtomicU64>,
}

struct AsyncLogWriter {
    tx: SyncSender<LogMsg>,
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
            if self.tx.try_send(LogMsg::Chunk(payload)).is_err() {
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
    if LOG_TX.get().is_some() {
        return;
    }
    let (tx, rx) = sync_channel::<LogMsg>(LOG_CHANNEL_CAPACITY);
    let dropped = Arc::new(AtomicU64::new(0));
    if tracing_subscriber::fmt()
        .with_writer(AsyncLogMaker {
            tx: tx.clone(),
            dropped,
        })
        .with_ansi(false)
        .with_env_filter("warn,deun_lib=info")
        .try_init()
        .is_err()
    {
        return;
    }
    let _ = LOG_TX.set(tx);
    let dir = log_dir.to_path_buf();
    let _ = std::thread::Builder::new()
        .name("deun-logger".into())
        .spawn(move || {
            let mut writer = RollingWriter::new(&dir);
            while let Ok(msg) = rx.recv() {
                match msg {
                    LogMsg::Chunk(chunk) => {
                        let _ = writer.write_all(&chunk);
                    }
                    LogMsg::Flush(ack) => {
                        let _ = writer.flush();
                        let _ = ack.send(());
                        continue;
                    }
                }
                let mut pending_acks: Vec<SyncSender<()>> = Vec::new();
                while let Ok(next) = rx.try_recv() {
                    match next {
                        LogMsg::Chunk(chunk) => {
                            let _ = writer.write_all(&chunk);
                        }
                        LogMsg::Flush(ack) => pending_acks.push(ack),
                    }
                }
                let _ = writer.flush();
                for ack in pending_acks {
                    let _ = ack.send(());
                }
            }
        });
}

fn flush_sender_best_effort(tx: &SyncSender<LogMsg>, timeout: std::time::Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    let (ack_tx, ack_rx) = sync_channel::<()>(1);
    let mut msg = LogMsg::Flush(ack_tx);
    loop {
        match tx.try_send(msg) {
            Ok(()) => break,
            Err(std::sync::mpsc::TrySendError::Full(returned)) => {
                let now = std::time::Instant::now();
                if now >= deadline {
                    return false;
                }
                msg = returned;
                std::thread::sleep(std::time::Duration::from_millis(1).min(deadline - now));
            }
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => return false,
        }
    }
    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
    ack_rx.recv_timeout(remaining).is_ok()
}

/// Best-effort bounded flush of queued async log chunks before process exit.
/// No-op if `init()` was never called; never panics or blocks past `timeout`.
pub fn flush_best_effort(timeout: std::time::Duration) {
    let Some(tx) = LOG_TX.get() else {
        return;
    };
    let _ = flush_sender_best_effort(tx, timeout);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flush_sender_best_effort_waits_for_full_channel_within_budget() {
        let (tx, rx) = sync_channel::<LogMsg>(1);
        tx.try_send(LogMsg::Chunk(b"queued".to_vec())).unwrap();
        let consumer = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(15));
            let first = rx.recv().unwrap();
            assert!(matches!(first, LogMsg::Chunk(_)));
            match rx.recv().unwrap() {
                LogMsg::Flush(ack) => {
                    let _ = ack.send(());
                }
                other => panic!("expected Flush, got {:?}", std::mem::discriminant(&other)),
            }
        });
        assert!(flush_sender_best_effort(
            &tx,
            std::time::Duration::from_millis(250)
        ));
        consumer.join().unwrap();
    }

    #[test]
    fn async_log_writer_counts_dropped_chunks_and_reports_on_recovery() {
        let (tx, rx) = sync_channel::<LogMsg>(1);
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
        match rx.recv().unwrap() {
            LogMsg::Chunk(bytes) => assert_eq!(bytes, b"first\n"),
            LogMsg::Flush(_) => panic!("expected chunk"),
        }

        // Next write must prepend the dropped notice and reset counter to 0.
        writer.write_all(b"fourth\n").unwrap();
        assert_eq!(dropped.load(Ordering::Relaxed), 0);
        let recovered = match rx.recv().unwrap() {
            LogMsg::Chunk(bytes) => String::from_utf8(bytes).unwrap(),
            LogMsg::Flush(_) => panic!("expected chunk"),
        };
        assert_eq!(recovered, "[logger] dropped 2 log chunks\nfourth\n");
    }

    #[test]
    fn rolling_writer_sets_cooldown_when_rotate_rename_fails() {
        let dir = std::env::temp_dir().join(format!(
            "deun-log-rot-fail-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        // Create a non-empty directory at `app.log.1` so `rename(app.log, app.log.1)` fails.
        let blocker = dir.join("app.log.1");
        std::fs::create_dir_all(&blocker).unwrap();
        std::fs::write(blocker.join("keep"), b"x").unwrap();

        let mut w = RollingWriter::new(&dir);
        w.written = MAX_BYTES;
        w.write_all(b"trigger-rotate\n").unwrap();
        assert!(
            w.next_rotate_after.is_some(),
            "failed rotation must arm a retry cooldown to prevent a retry storm"
        );
        let first_deadline = w.next_rotate_after.unwrap();
        // Subsequent write during cooldown must NOT re-invoke rotate().
        w.write_all(b"during-cooldown\n").unwrap();
        assert_eq!(w.next_rotate_after, Some(first_deadline));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
