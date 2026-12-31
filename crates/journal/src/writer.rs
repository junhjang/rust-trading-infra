use crate::day::{DayFiles, SEGMENT_SUFFIX, SealedFile, Sealing, name_of};
use crate::error::JournalError;
use crate::files::hex;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use tp_schema::{JournalEntry, TsNs, UtcDay};

#[derive(Clone, Copy, Debug)]
pub struct JournalConfig {
    /// Entries are written as one zstd frame once this many bytes are buffered.
    pub chunk_bytes: usize,
    /// Buffered entries are written with the first entry after this long, even if the frame is small. Together
    /// with a call to [`JournalWriter::flush`] when nothing arrives, this bounds what a crash can lose.
    pub chunk_span_ns: i64,
    /// Maximum size of one file. The reader loads a whole file into memory.
    pub segment_bytes: u64,
    pub zstd_level: i32,
}

impl Default for JournalConfig {
    fn default() -> Self {
        JournalConfig {
            chunk_bytes: 256 << 10,
            chunk_span_ns: 1_000_000_000,
            segment_bytes: 64 << 20,
            zstd_level: 3,
        }
    }
}

struct Segment {
    day: UtcDay,
    path: PathBuf,
    file: File,
    written: u64,
    hasher: Sha256,
}

pub struct JournalWriter {
    root: PathBuf,
    endpoint: String,
    config: JournalConfig,
    segment: Option<Segment>,
    /// The files of the open day that this writer has closed.
    closed: Vec<SealedFile>,
    sealing: VecDeque<Sealing>,
    buffer: Vec<u8>,
    buffer_since: Option<TsNs>,
}

impl JournalWriter {
    pub fn new(root: &Path, endpoint: &str, config: JournalConfig) -> Self {
        JournalWriter {
            root: root.to_path_buf(),
            endpoint: endpoint.into(),
            config,
            segment: None,
            closed: Vec::new(),
            sealing: VecDeque::new(),
            buffer: Vec::new(),
            buffer_since: None,
        }
    }

    /// The first entry of a day also seals the days before it.
    pub fn append(&mut self, entry: &JournalEntry) -> Result<(), JournalError> {
        self.append_before_sealing(entry)?;
        while self.is_sealing() {
            self.seal_some()?;
        }
        Ok(())
    }

    /// Like [`append`](Self::append), but files that another process has written are not hashed yet, which can
    /// take a minute for a large day. As long as [`is_sealing`](Self::is_sealing) returns true, call
    /// [`seal_some`](Self::seal_some) whenever there is time.
    pub fn append_before_sealing(&mut self, entry: &JournalEntry) -> Result<(), JournalError> {
        let ts = entry.ts_recv();
        if self.segment.as_ref().is_none_or(|s| s.day != ts.day()) {
            self.finish_day(ts.day())?;
            self.open_segment(ts)?;
        }
        rmp_serde::encode::write(&mut self.buffer, entry).map_err(|e| JournalError::Encode(e.to_string()))?;
        let since = *self.buffer_since.get_or_insert(ts);
        if self.buffer.len() >= self.config.chunk_bytes || ts.since(since) >= self.config.chunk_span_ns {
            self.flush()?;
        }
        if self.segment.as_ref().is_some_and(|s| s.written >= self.config.segment_bytes) {
            self.close_segment()?;
            self.open_segment(ts)?;
        }
        Ok(())
    }

    /// Whether an earlier day has no seal yet.
    pub fn is_sealing(&self) -> bool {
        !self.sealing.is_empty()
    }

    /// Goes on with sealing for a few milliseconds.
    pub fn seal_some(&mut self) -> Result<(), JournalError> {
        if let Some(day) = self.sealing.front_mut()
            && day.step()?
        {
            self.sealing.pop_front();
        }
        Ok(())
    }

    /// How much would be lost in a crash.
    pub fn buffered_bytes(&self) -> usize {
        self.buffer.len()
    }

    /// Writes the buffered entries as one frame.
    pub fn flush(&mut self) -> Result<(), JournalError> {
        self.buffer_since = None;
        if self.buffer.is_empty() {
            return Ok(());
        }
        let Some(segment) = self.segment.as_mut() else { return Ok(()) };
        let packed = zstd::bulk::compress(&self.buffer, self.config.zstd_level)
            .map_err(JournalError::io(&segment.path))?;
        segment.file.write_all(&packed).map_err(JournalError::io(&segment.path))?;
        segment.hasher.update(&packed);
        segment.written += packed.len() as u64;
        self.buffer.clear();
        Ok(())
    }

    /// Seals the open day and all before it. The first entry of the next day normally triggers this. Call it
    /// directly only when collection stops for good.
    pub fn seal_day(&mut self) -> Result<(), JournalError> {
        let Some(day) = self.segment.as_ref().map(|s| s.day) else { return Ok(()) };
        self.finish_day(day.next())?;
        while self.is_sealing() {
            self.seal_some()?;
        }
        Ok(())
    }

    /// Closes the open day. Seals the days before `end`, except for those with files that have to be read first.
    /// If a process died before midnight, its day is still open. Whoever opens a new day closes it.
    fn finish_day(&mut self, end: UtcDay) -> Result<(), JournalError> {
        let finished = self.segment.as_ref().map(|s| s.day);
        self.close_segment()?;
        let closed = std::mem::take(&mut self.closed);
        if let Some(day) = finished {
            // Somebody else may have sealed it while it was written here.
            DayFiles::new(&self.root, &self.endpoint, day).remove_seal()?;
        }
        self.sealing = Sealing::before(&self.root, &self.endpoint, end)?;
        if let Some(day) = self.sealing.iter_mut().find(|s| Some(s.day.day) == finished) {
            day.know(closed);
        }
        while self.sealing.front().is_some_and(Sealing::is_hashed) {
            self.seal_some()?;
        }
        Ok(())
    }

    fn open_segment(&mut self, ts: TsNs) -> Result<(), JournalError> {
        let files = DayFiles::new(&self.root, &self.endpoint, ts.day());
        fs::create_dir_all(files.dir()).map_err(JournalError::io(files.dir()))?;
        // More data for a day that was already finished, for example after `tp collect` ran twice on one day.
        files.remove_seal()?;
        // The leading number defines the write order, so file names stay ordered even if
        // the system clock goes back.
        let number = files.segments()?.len();
        let (h, m, s) = ts.hms();
        let path = files.dir().join(format!("{number:04}_{h:02}{m:02}{s:02}{SEGMENT_SUFFIX}"));
        let file =
            OpenOptions::new().append(true).create_new(true).open(&path).map_err(JournalError::io(&path))?;
        self.segment = Some(Segment { day: ts.day(), path, file, written: 0, hasher: Sha256::new() });
        Ok(())
    }

    fn close_segment(&mut self) -> Result<(), JournalError> {
        self.flush()?;
        if let Some(segment) = self.segment.take() {
            segment.file.sync_all().map_err(JournalError::io(&segment.path))?;
            let (name, sha256) = (name_of(&segment.path), hex(&segment.hasher.finalize()));
            self.closed.push(SealedFile { name, size: segment.written, sha256 });
        }
        Ok(())
    }
}

impl Drop for JournalWriter {
    /// Writes the buffered entries. A failure is reported on stderr.
    fn drop(&mut self) {
        if let Err(e) = self.close_segment() {
            eprintln!("failed to close the journal: {e}");
        }
    }
}
