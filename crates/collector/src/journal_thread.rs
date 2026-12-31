//! Compresses and writes the journal on a different thread from the one that receives.
//!
//! When the buffer is full it waits instead of dropping entries.
//! [`JournalThread::full_waits`] counts the waits.
//!
//! Files that an earlier process has left are hashed only while nothing waits to be written. If the thread stops
//! before that is done, the next process does it.
//!
//! A [`Tap`] passes the written entries on to whoever watches them. It never waits.

use crate::ports::{Clock, SystemClock};
use std::sync::mpsc::{RecvTimeoutError, SyncSender, TrySendError, sync_channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tp_journal::{JournalError, JournalWriter};
use tp_schema::{JournalEntry, TsNs};

/// What a [`Tap`] passes on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Tapped {
    Entry(JournalEntry),
    /// Nothing else had arrived by this time.
    Quiet(TsNs),
    /// Something was left out here, because the queue was full.
    Missed,
}

/// Passes on the entries of one journal through a queue that several journals can share.
///
/// If the queue is full, entries are left out: waiting would hold up the journal, and then the connection. If
/// nobody reads the queue any more, nothing happens.
pub struct Tap {
    id: usize,
    queue: SyncSender<(usize, Tapped)>,
    missed: bool,
}

impl Tap {
    /// `id` tells the reader which journal it is.
    pub fn new(id: usize, queue: SyncSender<(usize, Tapped)>) -> Self {
        Tap { id, queue, missed: false }
    }

    fn pass(&mut self, tapped: Tapped) {
        if self.missed && self.queue.try_send((self.id, Tapped::Missed)).is_err() {
            return;
        }
        self.missed = matches!(self.queue.try_send((self.id, tapped)), Err(TrySendError::Full(_)));
    }
}

pub struct JournalThread {
    sender: Option<SyncSender<JournalEntry>>,
    worker: Option<JoinHandle<Result<(), JournalError>>>,
    full_waits: u64,
}

impl JournalThread {
    /// If nothing arrives for `idle`, the entries so far are written, so that a crash in a quiet market loses no
    /// more than in a busy one.
    pub fn spawn(writer: JournalWriter, capacity: usize, idle: Duration) -> std::io::Result<Self> {
        Self::start(writer, capacity, idle, None)
    }

    /// Passes each entry on to `tap` once the writer has it, and tells it after each `idle` without one.
    pub fn spawn_tapped(
        writer: JournalWriter,
        capacity: usize,
        idle: Duration,
        tap: Tap,
    ) -> std::io::Result<Self> {
        Self::start(writer, capacity, idle, Some(tap))
    }

    fn start(
        mut writer: JournalWriter,
        capacity: usize,
        idle: Duration,
        mut tap: Option<Tap>,
    ) -> std::io::Result<Self> {
        let (sender, receiver) = sync_channel::<JournalEntry>(capacity);
        let worker = std::thread::Builder::new().name("journal".into()).spawn(move || {
            let mut quiet_since = Instant::now();
            loop {
                let wait = if writer.is_sealing() { Duration::ZERO } else { idle };
                match receiver.recv_timeout(wait) {
                    Ok(entry) => {
                        writer.append_before_sealing(&entry)?;
                        if let Some(tap) = &mut tap {
                            tap.pass(Tapped::Entry(entry));
                        }
                        quiet_since = Instant::now();
                    }
                    Err(RecvTimeoutError::Timeout) if writer.is_sealing() && quiet_since.elapsed() < idle => {
                        writer.seal_some()?;
                    }
                    Err(RecvTimeoutError::Timeout) => {
                        // Before the flush, because more can arrive while the disk is slow.
                        let now = SystemClock.now();
                        writer.flush()?;
                        if let Some(tap) = &mut tap {
                            tap.pass(Tapped::Quiet(now));
                        }
                        quiet_since = Instant::now();
                    }
                    Err(RecvTimeoutError::Disconnected) => return writer.flush(),
                }
            }
        })?;
        Ok(JournalThread { sender: Some(sender), worker: Some(worker), full_waits: 0 })
    }

    /// Returns the cause if the writer thread has already failed.
    pub fn push(&mut self, entry: JournalEntry) -> Result<(), JournalError> {
        let Some(sender) = &self.sender else {
            return Err(JournalError::Encode("the journal thread has already stopped".into()));
        };
        let sent = match sender.try_send(entry) {
            Ok(()) => true,
            Err(TrySendError::Full(entry)) => {
                self.full_waits += 1;
                sender.send(entry).is_ok()
            }
            Err(TrySendError::Disconnected(_)) => false,
        };
        if sent {
            Ok(())
        } else {
            self.finish().and(Err(JournalError::Encode("the journal thread is gone".into())))
        }
    }

    pub fn full_waits(&self) -> u64 {
        self.full_waits
    }

    /// Writes the remaining entries and stops.
    pub fn finish(&mut self) -> Result<(), JournalError> {
        drop(self.sender.take());
        match self.worker.take().map(JoinHandle::join) {
            Some(Ok(result)) => result,
            Some(Err(_)) => Err(JournalError::Encode("the journal thread panicked".into())),
            None => Ok(()),
        }
    }
}

impl Drop for JournalThread {
    fn drop(&mut self) {
        if let Err(e) = self.finish() {
            eprintln!("journal thread error: {e}");
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use tp_journal::{DayFiles, JournalConfig, SegmentReader};
    use tp_schema::{Signal, SignalKind};

    fn entry(n: i64) -> JournalEntry {
        JournalEntry::Signal(Signal { ts_recv: TsNs(n), kind: SignalKind::Alive { conn: 1 } })
    }

    #[test]
    fn the_reader_of_a_full_queue_learns_where_something_is_missing() {
        let (queue, reader) = sync_channel(3);
        let mut tap = Tap::new(7, queue);
        let read = |n| reader.iter().take(n).collect::<Vec<_>>();
        let there = |n| (7, Tapped::Entry(entry(n)));
        (1..=5).for_each(|n| tap.pass(Tapped::Entry(entry(n))));
        assert_eq!(read(2), [there(1), there(2)]);
        tap.pass(Tapped::Entry(entry(6)));
        tap.pass(Tapped::Entry(entry(7)));
        assert_eq!(read(3), [there(3), (7, Tapped::Missed), there(6)]);
        tap.pass(Tapped::Entry(entry(8)));
        assert_eq!(read(2), [(7, Tapped::Missed), there(8)]);
    }

    /// Hashing 16 GB takes many times longer than everything else here.
    #[test]
    fn neither_new_entries_nor_the_end_wait_until_an_earlier_day_is_sealed() {
        let root = tempfile::tempdir().unwrap();
        let earlier = DayFiles::new(root.path(), "okx_ws", TsNs(0).day());
        std::fs::create_dir_all(earlier.dir()).unwrap();
        let large = std::fs::File::create(earlier.dir().join("0000_000000.journal.zst")).unwrap();
        large.set_len(16 << 30).unwrap();
        let writer = JournalWriter::new(root.path(), "okx_ws", JournalConfig::default());
        let mut thread = JournalThread::spawn(writer, 500, Duration::MAX).unwrap();
        let today = earlier.day.end().0;
        (0..500).for_each(|n| thread.push(entry(today + n)).unwrap());
        thread.finish().unwrap();
        assert!(earlier.seal().unwrap().is_none());
        let files = DayFiles::new(root.path(), "okx_ws", TsNs(today).day()).segments().unwrap();
        let written = files.iter().flat_map(|file| SegmentReader::open(file).unwrap()).map(Result::unwrap);
        assert!(written.eq((0..500).map(|n| entry(today + n))));
    }

    /// Whoever reads the queue is stuck in the first half, and gone in the second.
    #[test]
    fn a_tap_that_nobody_reads_does_not_hold_up_the_journal() {
        let root = tempfile::tempdir().unwrap();
        let writer = JournalWriter::new(root.path(), "okx_ws", JournalConfig::default());
        let (queue, reader) = sync_channel(4);
        let mut thread = JournalThread::spawn_tapped(writer, 2, Duration::MAX, Tap::new(0, queue)).unwrap();
        (0..500).for_each(|n| thread.push(entry(n)).unwrap());
        drop(reader);
        (500..1_000).for_each(|n| thread.push(entry(n)).unwrap());
        thread.finish().unwrap();
        let files = DayFiles::new(root.path(), "okx_ws", TsNs(0).day()).segments().unwrap();
        let written = files.iter().flat_map(|file| SegmentReader::open(file).unwrap()).map(Result::unwrap);
        assert!(written.eq((0..1_000).map(entry)));
    }
}
