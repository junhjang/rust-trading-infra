//! The order journal. Each line is one state change. Applying all lines from the start
//! gives the [`Book`](crate::Book).

use serde::{Deserialize, Serialize};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tp_schema::{Fill, Funding, NewOrder, OrderId, OrderStatus, Qty, Refusal, StrategyId, Symbol, TsNs};

/// One line of the order journal. Replaying the lines restores the state of the engine.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LogLine {
    /// About to send. If no line follows this one, the order may or may not have been sent.
    Intent {
        ts: TsNs,
        strategy: StrategyId,
        order: NewOrder,
        expires_at: TsNs,
    },
    Confirmed {
        ts: TsNs,
        id: OrderId,
    },
    CancelWanted {
        ts: TsNs,
        id: OrderId,
    },
    /// `outside` marks fills of orders that this engine did not place.
    Filled {
        ts: TsNs,
        fill: Fill,
        outside: bool,
    },
    Closed {
        ts: TsNs,
        id: OrderId,
        status: OrderStatus,
        reason: Option<String>,
    },
    /// The engine refused an order. Does not change the state.
    Refused {
        ts: TsNs,
        strategy: StrategyId,
        id: OrderId,
        why: Refusal,
    },
    /// All fills up to this time have been received, and the state is reconciled with the exchange.
    Reconciled {
        ts: TsNs,
        as_of: TsNs,
    },
    /// The operator assigned this difference to the position outside the strategies.
    Adopted {
        ts: TsNs,
        symbol: Symbol,
        qty: Qty,
    },
    Halted {
        ts: TsNs,
        on: bool,
    },
    /// A funding payment of the exchange. Every strategy with a position in the symbol pays its share.
    Funded {
        ts: TsNs,
        funding: Funding,
    },
}

/// Why the journal could not be read or written.
#[derive(Debug)]
pub enum LogError {
    Io(io::Error),
    /// A line other than the last is damaged. Returned as an error, not cut off.
    Damaged {
        line: usize,
        error: serde_json::Error,
    },
}

impl fmt::Display for LogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LogError::Io(e) => write!(f, "order journal: {e}"),
            LogError::Damaged { line, error } => write!(f, "order journal line {line} is damaged: {error}"),
        }
    }
}

impl std::error::Error for LogError {}

impl From<io::Error> for LogError {
    fn from(error: io::Error) -> Self {
        LogError::Io(error)
    }
}

/// How long the flush thread collects lines before it calls `sync_data`. A write to the file can wait while `sync_data`
/// runs: on macOS about 4 ms, and on Linux it depends on the file system. So a longer time means fewer delayed orders
/// and more lines at risk.
const FLUSH_EVERY: Duration = Duration::from_millis(100);

/// The journal file, with one JSON object per line.
///
/// A line is written to the file at once, so a crash of the process loses nothing. Another thread calls
/// `sync_data` at most ten times per second. If the machine itself fails, the lines since the last call that was
/// completed can be lost. The directory of a new file is not flushed, so such a file can be lost as a whole.
pub struct OrderLog {
    file: File,
    path: PathBuf,
    wake: Option<Sender<()>>,
    failed: Receiver<io::Error>,
    syncer: Option<JoinHandle<()>>,
}

impl OrderLog {
    /// Returns all existing lines and prepares to append. A last part without a newline is cut off.
    pub fn open(path: &Path) -> Result<(OrderLog, Vec<LogLine>), LogError> {
        let mut file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let (lines, whole) = parse(&bytes)?;
        file.set_len(whole as u64)?;
        file.seek(SeekFrom::End(0))?;
        let log = OrderLog::on(file, path)?;
        if whole != bytes.len() {
            log.wake();
        }
        Ok((log, lines))
    }

    fn on(file: File, path: &Path) -> Result<OrderLog, LogError> {
        let synced = file.try_clone()?;
        OrderLog::start(file, path, FLUSH_EVERY, move || synced.sync_data())
    }

    /// Starts the thread that calls `sync` after lines were written.
    fn start(
        file: File,
        path: &Path,
        every: Duration,
        mut sync: impl FnMut() -> io::Result<()> + Send + 'static,
    ) -> Result<OrderLog, LogError> {
        let (wake, woken) = mpsc::channel::<()>();
        let (fail, failed) = mpsc::channel();
        let syncer = tp_threads::spawn_shared("order-journal-sync", move || {
            while woken.recv().is_ok() {
                // Lines that are written until then go along with this sync.
                let until = Instant::now() + every;
                while let Some(left) = until.checked_duration_since(Instant::now()) {
                    if woken.recv_timeout(left).is_err() {
                        break;
                    }
                }
                while woken.try_recv().is_ok() {}
                if let Err(error) = sync() {
                    let _ = fail.send(error);
                }
            }
        })?;
        Ok(OrderLog { file, path: path.into(), wake: Some(wake), failed, syncer: Some(syncer) })
    }

    fn wake(&self) {
        if let Some(wake) = &self.wake {
            let _ = wake.send(());
        }
    }

    /// Returns the lines without changing the file.
    pub fn read(path: &Path) -> Result<Vec<LogLine>, LogError> {
        Ok(parse(&std::fs::read(path)?)?.0)
    }

    /// Writes a line to the file and asks the other thread to sync it. Only a halt or its end waits for the disk
    /// itself. Returns the error of an earlier sync.
    pub fn append(&mut self, line: &LogLine) -> Result<(), LogError> {
        if let Ok(error) = self.failed.try_recv() {
            return Err(error.into());
        }
        let mut bytes = serde_json::to_vec(line).map_err(io::Error::from)?;
        bytes.push(b'\n');
        self.file.write_all(&bytes)?;
        if let LogLine::Halted { .. } = line {
            // Trading must not go on after a power failure because this line is gone.
            self.file.sync_data()?;
        }
        self.wake();
        Ok(())
    }

    /// Waits until every line is on disk. Returns the first error of a sync that nobody has seen yet.
    pub fn finish(mut self) -> Result<(), LogError> {
        self.stop();
        self.failed.try_recv().map_or(Ok(()), |error| Err(error.into()))
    }

    fn stop(&mut self) {
        self.wake = None;
        if let Some(syncer) = self.syncer.take() {
            let _ = syncer.join();
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Waits for the lines to reach the disk.
impl Drop for OrderLog {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The complete lines and their size in bytes.
fn parse(bytes: &[u8]) -> Result<(Vec<LogLine>, usize), LogError> {
    let whole = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
    let mut lines = Vec::new();
    for (index, line) in bytes[..whole].split_inclusive(|b| *b == b'\n').enumerate() {
        let parsed = serde_json::from_slice(line);
        lines.push(parsed.map_err(|error| LogError::Damaged { line: index + 1, error })?);
    }
    Ok((lines, whole))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::OwnedFd;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn halted(ts: i64) -> LogLine {
        LogLine::Halted { ts: TsNs(ts), on: true }
    }

    #[test]
    fn a_torn_tail_is_cut_and_writing_continues_after_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let (mut log, lines) = OrderLog::open(&path).unwrap();
        assert!(lines.is_empty());
        log.append(&halted(1)).unwrap();
        log.append(&halted(2)).unwrap();
        log.finish().unwrap();
        let bytes = std::fs::read(&path).unwrap();
        std::fs::write(&path, &bytes[..bytes.len() - 5]).unwrap();

        let (mut log, lines) = OrderLog::open(&path).unwrap();
        assert_eq!(lines, [halted(1)]);
        log.append(&halted(3)).unwrap();
        assert_eq!(OrderLog::open(&path).unwrap().1, [halted(1), halted(3)]);
    }

    /// A log whose syncs are counted, and fail if `fail` is set.
    fn counting(path: &Path, fail: bool, every: Duration) -> (OrderLog, Arc<AtomicUsize>) {
        let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path).unwrap();
        let syncs = Arc::new(AtomicUsize::new(0));
        let counter = syncs.clone();
        let log = OrderLog::start(file, path, every, move || {
            // Slow enough that a drop that does not wait would be seen.
            (0..10_000).for_each(|_| std::thread::yield_now());
            counter.fetch_add(1, Ordering::SeqCst);
            if fail { Err(io::Error::other("disk full")) } else { Ok(()) }
        })
        .unwrap();
        (log, syncs)
    }

    #[test]
    fn a_line_is_in_the_file_when_append_returns() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let (mut log, _) = counting(&path, false, Duration::ZERO);
        log.append(&halted(1)).unwrap();
        assert_eq!(OrderLog::read(&path).unwrap(), [halted(1)]);
    }

    #[test]
    fn a_failed_sync_is_returned_by_a_later_append() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = counting(&dir.path().join("orders.jsonl"), true, Duration::ZERO);
        // The syncs run on another thread, so keep appending until the failure is seen.
        let error = (0..10_000_000)
            .find_map(|n| {
                std::thread::yield_now();
                log.append(&reconciled(n)).err()
            })
            .expect("the failed sync was never reported");
        assert!(error.to_string().contains("disk full"), "{error}");
    }

    #[test]
    fn a_failed_sync_is_returned_when_finishing() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = counting(&dir.path().join("orders.jsonl"), true, Duration::ZERO);
        log.append(&halted(1)).unwrap();
        let error = log.finish().unwrap_err();
        assert!(error.to_string().contains("disk full"), "{error}");
    }

    #[test]
    fn dropping_the_log_waits_for_the_sync_of_the_last_line() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, syncs) = counting(&dir.path().join("orders.jsonl"), false, Duration::ZERO);
        log.append(&halted(1)).unwrap();
        drop(log);
        assert!(syncs.load(Ordering::SeqCst) >= 1);
    }

    /// A log on a pipe, which can be written but not synced. So the error shows that it was, and when.
    fn on_a_pipe() -> OrderLog {
        let (mut reader, writer) = io::pipe().unwrap();
        std::thread::spawn(move || io::copy(&mut reader, &mut io::sink()));
        OrderLog::on(File::from(OwnedFd::from(writer)), Path::new("pipe")).unwrap()
    }

    fn reconciled(ts: i64) -> LogLine {
        LogLine::Reconciled { ts: TsNs(ts), as_of: TsNs(ts) }
    }

    /// It should take 0.1 seconds. The limit is far above that, for slow machines.
    #[test]
    fn lines_reach_the_disk_while_the_log_is_in_use() {
        let mut log = on_a_pipe();
        let started = Instant::now();
        while log.append(&reconciled(1)).is_ok() {
            assert!(started.elapsed() < Duration::from_secs(20), "nothing was synced");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_halt_is_on_disk_when_append_returns() {
        assert!(on_a_pipe().append(&reconciled(1)).is_ok());
        assert!(on_a_pipe().append(&halted(1)).is_err());
    }

    #[test]
    fn lines_that_are_written_together_share_a_sync() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, syncs) = counting(&dir.path().join("orders.jsonl"), false, FLUSH_EVERY);
        (0..1_000).for_each(|n| log.append(&reconciled(n)).unwrap());
        log.finish().unwrap();
        let syncs = syncs.load(Ordering::SeqCst);
        assert!((1..=100).contains(&syncs), "{syncs}");
    }

    #[test]
    fn a_broken_line_in_the_middle_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        std::fs::write(&path, "{\"kind\":\"halted\",\"ts\":1,\"on\":true}\n{oops}\n").unwrap();
        assert!(matches!(OrderLog::open(&path), Err(LogError::Damaged { line: 2, .. })));
    }
}
