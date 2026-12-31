use crate::book::LevelRow;
use crate::catalog::Catalog;
use crate::error::StoreError;
use crate::manifest::{CHANGED_FILES, DAMAGED_BYTES, Dataset, FileEntry, InputFile, Manifest, commit_day};
use crate::parquet_file::TableWriter;
use crate::rows::{Arrived, Row};
use crate::running::Running;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::{fmt, fs};
use tp_journal::{
    DayFiles, JournalError, Seal, SegmentReader, group_and_line, list_days, replace_file, sha256_hex,
};
use tp_normalize::{Break, Normalizer, NormalizerState, NormalizerStats};
use tp_schema::*;

pub struct CloseRequest<'a> {
    pub journal_root: &'a Path,
    pub store_root: &'a Path,
    /// The journals that hold this exchange's market data. More than one if the exchange
    /// splits channels by connection, or if two connections receive the same streams.
    pub endpoints: &'a [&'a str],
    pub venue: Venue,
    pub day: UtcDay,
    /// If the journal has no entry for longer than this, the collector is taken to have been down.
    pub quiet_ns: i64,
}

#[derive(Debug)]
pub enum CloseOutcome {
    Closed(Box<CloseReport>),
    NotReady(NotReady),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotReady {
    /// Still being collected (no seal). Different from "a day without data".
    NotSealed,
    NoJournal,
    /// This day continues from the state at the end of the one before. Close that one first.
    PreviousDayNotClosed(UtcDay),
    /// Raw files that the stored day was made from are gone. The stored day stays as it is.
    RawDeleted,
}

impl fmt::Display for NotReady {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NotReady::NotSealed => f.write_str("it is still being collected"),
            NotReady::NoJournal => f.write_str("there are no raw messages of it"),
            NotReady::PreviousDayNotClosed(day) => write!(f, "it continues from {day}, which is not closed"),
            NotReady::RawDeleted => f.write_str("its raw messages have been deleted"),
        }
    }
}

#[derive(Debug)]
pub struct CloseReport {
    pub manifest: Manifest,
    /// Sums over all journals.
    pub stats: NormalizerStats,
    pub gaps: Vec<Gap>,
    /// What caused each of the gaps. Not stored with them.
    pub breaks: Vec<Break>,
    /// When the collector ran: from the first connection of each process until its last entry.
    pub collected: Vec<(TsNs, TsNs)>,
    /// Symbols that were subscribed on that day, also if only for a part of it.
    pub symbols: BTreeSet<Symbol>,
    /// Streams that were subscribed at the end of the day.
    pub streams: BTreeSet<StreamKey>,
    pub unparsed: Vec<UnparsedGroup>,
    /// Bytes in torn tails left by processes that died.
    pub torn_tail_bytes: u64,
}

/// Raw messages that failed to parse with the same kind of problem, such as `malformed aggTrade`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnparsedGroup {
    pub problem: String,
    pub count: u64,
    pub first: TsNs,
    pub last: TsNs,
    /// The first of the messages.
    pub sample: String,
    /// What exactly is wrong with the sample.
    pub reason: String,
}

/// State at the end of a day, per group of journals with the same streams.
type States = BTreeMap<String, NormalizerState>;

/// Table name of the state file in the manifest.
const STATE: &str = "state";

/// Whether this version made the stored day from the raw journals and the state that are there now, or nobody can
/// make it again because raw files are gone. Does not hash files.
pub fn is_current(request: &CloseRequest) -> Result<bool, StoreError> {
    let CloseRequest { journal_root, store_root, endpoints, venue, day, .. } = *request;
    let Some(stored) = Manifest::load(store_root, Dataset::Market, venue, day)? else { return Ok(false) };
    if raw_deleted(journal_root, &stored) {
        return Ok(true);
    }
    let before = match closed_before(store_root, venue, day)? {
        Some(before) => Manifest::load(store_root, Dataset::Market, venue, before)?,
        None => None,
    };
    let mut inputs: Vec<InputFile> = before.iter().filter_map(state_input).collect();
    for endpoint in endpoints.iter().copied().collect::<BTreeSet<&str>>() {
        let files = DayFiles::new(journal_root, endpoint, day);
        match files.seal()? {
            Some(seal) => inputs.extend(input_files(&seal)),
            None if files.segments()?.is_empty() => {}
            None => return Ok(false),
        }
    }
    Ok(stored.is_this_schema() && stored.inputs == inputs)
}

/// Whether raw files that this day was made from are gone. What is left would give a smaller day.
fn raw_deleted(journal_root: &Path, stored: &Manifest) -> bool {
    let raw = stored.inputs.iter().filter(|i| i.endpoint != STATE);
    raw.map(|i| DayFiles::new(journal_root, &i.endpoint, i.day).dir().join(&i.name)).any(|f| !f.exists())
}

/// The latest closed day before this one. It can be longer ago if there was no collector for some days.
fn closed_before(root: &Path, venue: Venue, day: UtcDay) -> Result<Option<UtcDay>, StoreError> {
    Ok(Catalog::new(root).days(Dataset::Market, venue)?.into_iter().rfind(|d| *d < day))
}

/// Reads the sealed raw journal of a day from the start and writes normalized data and a manifest.
///
/// Journals of two connections for the same streams are read as one: a row is stored when it first arrives, and
/// what neither has is missing. [`Normalizer`] tells which rows come too late for that. Journals of different
/// streams are independent, and their records are merged by receive time.
/// Continues from the state that closing the day before left in the store, also if days without raw data are in
/// between. This finds breaks that cross midnight and duplicates right after it, and records a journal without
/// anything for the day as a gap.
/// The result depends only on the journal bytes and that state. Running it again, or after a crash, gives the
/// same files. How many rows it holds in memory depends on the number of symbols, not on the length of the day.
pub fn close_day(request: &CloseRequest) -> Result<CloseOutcome, StoreError> {
    let CloseRequest { journal_root, store_root, endpoints, venue, day, quiet_ns } = *request;
    // The order in which the caller lists the journals must not matter.
    let endpoints: BTreeSet<&str> = endpoints.iter().copied().collect();
    let stored = Manifest::load(store_root, Dataset::Market, venue, day)?;
    if stored.as_ref().is_some_and(|m| raw_deleted(journal_root, m)) {
        return Ok(CloseOutcome::NotReady(NotReady::RawDeleted));
    }
    let mut seals = Vec::new();
    for endpoint in &endpoints {
        let today = DayFiles::new(journal_root, endpoint, day);
        let seal = match today.verified_seal() {
            // A stored day was made from the files as they were, and stays. Without one, what is there has to do.
            Err(JournalError::SealMismatch { .. }) if stored.is_none() => Some(today.seal_again()?),
            seal => seal?,
        };
        if seal.is_none() && !today.segments()?.is_empty() {
            return Ok(CloseOutcome::NotReady(NotReady::NotSealed));
        }
        seals.extend(seal);
    }
    if seals.is_empty() {
        return Ok(CloseOutcome::NotReady(NotReady::NoJournal));
    }
    let before = closed_before(store_root, venue, day)?;
    for endpoint in &endpoints {
        let between =
            list_days(journal_root, endpoint)?.into_iter().filter(|d| *d < day && Some(*d) > before);
        for open in between {
            if !DayFiles::new(journal_root, endpoint, open).segments()?.is_empty() {
                return Ok(CloseOutcome::NotReady(NotReady::PreviousDayNotClosed(open)));
            }
        }
    }
    let mut inputs = Vec::new();
    let mut states = match before {
        Some(before) => state_after(store_root, venue, before, &mut inputs)?.unwrap_or_default(),
        None => States::new(),
    };
    inputs.extend(seals.iter().flat_map(input_files));
    let mut readers: BTreeMap<&str, GroupReader> = BTreeMap::new();
    for endpoint in &endpoints {
        let (group, line) = group_and_line(endpoint);
        let reader = readers.entry(group).or_insert_with(|| {
            let state = states.remove(group).unwrap_or_default();
            GroupReader::new(Normalizer::resume(venue, state), Running::since(day.start(), quiet_ns))
        });
        reader.lines.push(LineReader::open(&DayFiles::new(journal_root, endpoint, day), line)?);
    }
    let (groups, mut readers): (Vec<&str>, Vec<GroupReader>) = readers.into_iter().unzip();

    let mut rows = DayWriter::new(store_root, venue, day);
    for reader in &readers {
        // A process that starts first thing in the day, or never, means that no book was kept at midnight.
        if reader.first().is_some_and(|entry| !is_start(entry)) {
            reader.normalizer.books(day.start()).into_iter().try_for_each(|book| rows.push(book))?;
        }
    }
    let mut heads = Vec::new();
    for reader in &mut readers {
        heads.push(reader.next()?);
    }
    // Ties in receive time are broken by the name of the group.
    let earliest = |heads: &[Option<Record>]| {
        let times = heads.iter().enumerate().filter_map(|(i, r)| Some((r.as_ref()?.ts_recv(), i)));
        times.min().map(|(_, i)| i)
    };
    while let Some(i) = earliest(&heads) {
        let next = readers[i].next()?;
        if let Some(record) = std::mem::replace(&mut heads[i], next) {
            rows.push(record)?;
        }
    }

    let mut gaps = Vec::new();
    let mut unparsed: BTreeMap<String, UnparsedGroup> = BTreeMap::new();
    let mut stats = NormalizerStats::default();
    let (mut torn_tail_bytes, mut damaged_bytes) = (0, 0);
    let mut running = Vec::new();
    for (reader, group) in readers.into_iter().zip(groups) {
        states.insert(group.to_string(), reader.normalizer.state());
        torn_tail_bytes += reader.lines.iter().map(|l| l.torn_tail_bytes).sum::<u64>();
        damaged_bytes += reader.lines.iter().map(|l| l.damaged_bytes).sum::<u64>();
        stats += reader.normalizer.stats();
        running.push(reader.running);
        gaps.extend(reader.normalizer.open_gaps(day.end(), quiet_ns));
        gaps.extend(reader.gaps);
        for (problem, group) in reader.unparsed {
            match unparsed.entry(problem) {
                Entry::Vacant(slot) => {
                    slot.insert(group);
                }
                Entry::Occupied(mut slot) => slot.get_mut().absorb(group),
            }
        }
    }
    for (gap, _) in &mut gaps {
        gap.from = gap.from.max(day.start());
    }
    // A stream that was subscribed exactly at midnight has no gap.
    gaps.retain(|(gap, _)| gap.from < gap.to || gap.missing.is_some_and(|n| n > 0));
    gaps.sort();
    let (gaps, breaks): (Vec<Gap>, Vec<Break>) = gaps.into_iter().unzip();

    let streams: BTreeSet<StreamKey> = states.values().flat_map(NormalizerState::streams).cloned().collect();
    let subscribed = streams.iter().map(|stream| &stream.symbol);
    // The state no longer has streams that were given up, but they have a gap.
    let symbols = subscribed.chain(gaps.iter().map(|g| &g.stream.symbol)).cloned().collect();

    let mut files = rows.finish()?;
    files.push(write_gaps(store_root, venue, day, &gaps)?);
    files.push(write_state(store_root, venue, day, &states)?);
    let mut counts = BTreeMap::from([
        ("frames".to_string(), stats.frames),
        ("records".to_string(), stats.records),
        ("replayed".to_string(), stats.replayed),
        ("duplicates".to_string(), stats.duplicates),
        ("unparsed".to_string(), stats.unparsed),
        ("torn_tail_bytes".to_string(), torn_tail_bytes),
    ]);
    let changed_files = seals.iter().map(|seal| seal.changed.len() as u64).sum();
    let damage = [(DAMAGED_BYTES, damaged_bytes), (CHANGED_FILES, changed_files)];
    counts.extend(damage.into_iter().filter(|(_, n)| *n > 0).map(|(name, n)| (name.to_string(), n)));
    let books = [("book_breaks", stats.book_breaks), ("stale_snapshots", stats.stale_snapshots)];
    counts.extend(books.into_iter().filter(|(_, n)| *n > 0).map(|(name, n)| (name.to_string(), n)));
    let manifest = commit_day(store_root, Dataset::Market, venue, day, inputs, files, counts)?;
    let unparsed = unparsed.into_values().collect();
    Ok(CloseOutcome::Closed(Box::new(CloseReport {
        manifest,
        stats,
        gaps,
        breaks,
        collected: Running::together(running.into_iter(), day.end()),
        symbols,
        streams,
        unparsed,
        torn_tail_bytes,
    })))
}

/// The state that closing `day` left, or `None` if that day is not closed.
fn state_after(
    root: &Path,
    venue: Venue,
    day: UtcDay,
    inputs: &mut Vec<InputFile>,
) -> Result<Option<States>, StoreError> {
    let Some(manifest) = Manifest::load(root, Dataset::Market, venue, day)? else { return Ok(None) };
    let Some(entry) = state_entry(&manifest) else { return Ok(None) };
    let path = root.join(&entry.path);
    let text = fs::read(&path).map_err(StoreError::io(&path))?;
    let found = sha256_hex(&text);
    if found != entry.sha256 {
        let detail = format!("expected {}, found {found}", entry.sha256);
        return Err(StoreError::Damaged { path, detail });
    }
    inputs.extend(state_input(&manifest));
    serde_json::from_slice(&text)
        .map(Some)
        .map_err(|e| StoreError::BadManifest { path, detail: e.to_string() })
}

fn state_entry(manifest: &Manifest) -> Option<&FileEntry> {
    manifest.files.iter().find(|f| f.table == STATE)
}

/// The state that a day left, as an input of the next day.
fn state_input(manifest: &Manifest) -> Option<InputFile> {
    let entry = state_entry(manifest)?;
    Some(InputFile {
        endpoint: STATE.into(),
        day: manifest.day,
        name: Path::new(&entry.path).file_name()?.to_string_lossy().into_owned(),
        size: entry.bytes,
        sha256: entry.sha256.clone(),
    })
}

fn is_start(entry: &JournalEntry) -> bool {
    matches!(entry, JournalEntry::Signal(Signal { kind: SignalKind::ProcessStart { .. }, .. }))
}

/// Reads one day of the journals that have the same streams, one per connection, from the start and returns the
/// records one by one.
struct GroupReader {
    normalizer: Normalizer,
    lines: Vec<LineReader>,
    ready: std::vec::IntoIter<Record>,
    running: Running,
    gaps: Vec<(Gap, Break)>,
    unparsed: BTreeMap<String, UnparsedGroup>,
}

impl GroupReader {
    fn new(normalizer: Normalizer, running: Running) -> Self {
        GroupReader {
            normalizer,
            lines: Vec::new(),
            ready: Vec::new().into_iter(),
            running,
            gaps: Vec::new(),
            unparsed: BTreeMap::new(),
        }
    }

    /// The line whose entry is next. Of entries with the same receive time, the one of the first connection is.
    fn earliest(&self) -> Option<usize> {
        let times = self.lines.iter().enumerate().filter_map(|(i, l)| Some((l.head.as_ref()?.ts_recv(), i)));
        times.min().map(|(_, i)| i)
    }

    /// The entry that is next.
    fn first(&self) -> Option<&JournalEntry> {
        self.lines[self.earliest()?].head.as_ref()
    }

    fn next(&mut self) -> Result<Option<Record>, StoreError> {
        loop {
            if let Some(record) = self.ready.next() {
                return Ok(Some(record));
            }
            let Some(earliest) = self.earliest() else { return Ok(None) };
            let line = &mut self.lines[earliest];
            let next = line.read()?;
            if let Some(entry) = std::mem::replace(&mut line.head, next) {
                let line = line.line;
                self.feed(line, &entry);
            }
        }
    }

    fn feed(&mut self, line: u8, entry: &JournalEntry) {
        self.running.saw(entry);
        let out = self.normalizer.feed(line, entry);
        self.gaps.extend(out.gaps);
        if let Some(frame) = out.unparsed {
            let group = UnparsedGroup {
                problem: frame.problem.clone(),
                count: 1,
                first: frame.ts_recv,
                last: frame.ts_recv,
                sample: frame.payload,
                reason: frame.reason,
            };
            match self.unparsed.entry(frame.problem) {
                Entry::Vacant(slot) => {
                    slot.insert(group);
                }
                Entry::Occupied(mut slot) => slot.get_mut().absorb(group),
            }
        }
        self.ready = out.records.into_iter();
    }
}

/// Reads one day of one journal entry by entry.
struct LineReader {
    line: u8,
    segments: std::vec::IntoIter<PathBuf>,
    current: Option<SegmentReader>,
    /// The next entry.
    head: Option<JournalEntry>,
    /// Receive time of the last entry. A process that starts with its clock set back does not go below it.
    last_recv: TsNs,
    torn_tail_bytes: u64,
    damaged_bytes: u64,
}

impl LineReader {
    fn open(files: &DayFiles, line: u8) -> Result<Self, StoreError> {
        let mut reader = LineReader {
            line,
            segments: files.segments()?.into_iter(),
            current: None,
            head: None,
            last_recv: files.day.start(),
            torn_tail_bytes: 0,
            damaged_bytes: 0,
        };
        reader.head = reader.read()?;
        Ok(reader)
    }

    /// The entry after `head`.
    fn read(&mut self) -> Result<Option<JournalEntry>, StoreError> {
        loop {
            if let Some(reader) = &mut self.current {
                match reader.next() {
                    Some(Ok(mut entry)) => {
                        let ts_recv = match &mut entry {
                            JournalEntry::Frame(frame) => &mut frame.ts_recv,
                            JournalEntry::Signal(signal) => &mut signal.ts_recv,
                        };
                        *ts_recv = self.last_recv.max(*ts_recv);
                        self.last_recv = *ts_recv;
                        return Ok(Some(entry));
                    }
                    // What the rest of the file held is lost, as if the connection had been gone.
                    Some(Err(damage)) => {
                        self.damaged_bytes += reader.damaged_bytes() as u64;
                        let kind = SignalKind::Disconnected { conn: 0, reason: damage.to_string() };
                        return Ok(Some(JournalEntry::Signal(Signal { ts_recv: self.last_recv, kind })));
                    }
                    None => self.torn_tail_bytes += reader.torn_tail_bytes() as u64,
                }
            }
            let Some(path) = self.segments.next() else { return Ok(None) };
            self.current = Some(SegmentReader::open(&path)?);
        }
    }
}

impl UnparsedGroup {
    /// Merges groups with the same problem. Keeps the sample that arrived first.
    fn absorb(&mut self, other: UnparsedGroup) {
        if other.first < self.first {
            self.first = other.first;
            self.sample = other.sample;
            self.reason = other.reason;
        }
        self.count += other.count;
        self.last = self.last.max(other.last);
    }
}

fn input_files(seal: &Seal) -> Vec<InputFile> {
    let input = |f: &tp_journal::SealedFile| InputFile {
        endpoint: seal.endpoint.clone(),
        day: seal.day,
        name: f.name.clone(),
        size: f.size,
        sha256: f.sha256.clone(),
    };
    seal.files.iter().map(input).collect()
}

/// Writes the records of a day into one file per table and symbol as they come.
struct DayWriter<'a> {
    root: &'a Path,
    arrival_index: u64,
    trades: TableSplit<Arrived<Trade>>,
    quotes: TableSplit<Arrived<Quote>>,
    marks: TableSplit<Arrived<Mark>>,
    depth: TableSplit<LevelRow>,
}

/// One file per symbol.
struct TableSplit<R> {
    dir: PathBuf,
    by_symbol: BTreeMap<Symbol, TableWriter<R>>,
}

impl<'a> DayWriter<'a> {
    fn new(root: &'a Path, venue: Venue, day: UtcDay) -> Self {
        let (trades, quotes) = (TableSplit::new(root, venue, day), TableSplit::new(root, venue, day));
        let (marks, depth) = (TableSplit::new(root, venue, day), TableSplit::new(root, venue, day));
        DayWriter { root, arrival_index: 0, trades, quotes, marks, depth }
    }

    fn push(&mut self, record: Record) -> Result<(), StoreError> {
        let arrival_index = self.arrival_index;
        self.arrival_index += 1;
        match record {
            Record::Trade(row) => self.trades.push(Arrived { arrival_index, row }),
            Record::Quote(row) => self.quotes.push(Arrived { arrival_index, row }),
            Record::Mark(row) => self.marks.push(Arrived { arrival_index, row }),
            Record::Depth(message) => {
                LevelRow::of(arrival_index, &message).into_iter().try_for_each(|row| self.depth.push(row))
            }
        }
    }

    fn finish(self) -> Result<Vec<FileEntry>, StoreError> {
        let mut files = self.trades.finish(self.root)?;
        files.extend(self.quotes.finish(self.root)?);
        files.extend(self.marks.finish(self.root)?);
        files.extend(self.depth.finish(self.root)?);
        Ok(files)
    }
}

impl<R: Row> TableSplit<R> {
    fn new(root: &Path, venue: Venue, day: UtcDay) -> Self {
        let dir = root.join("normalized").join(R::TABLE.name);
        TableSplit {
            dir: dir.join(format!("venue={venue}")).join(format!("date={day}")),
            by_symbol: BTreeMap::new(),
        }
    }

    fn push(&mut self, row: R) -> Result<(), StoreError> {
        let new = || TableWriter::new(&self.dir, row.symbol().as_str());
        self.by_symbol.entry(row.symbol().clone()).or_insert_with(new).push(row)
    }

    fn finish(self, root: &Path) -> Result<Vec<FileEntry>, StoreError> {
        let mut files = Vec::new();
        for (symbol, writer) in self.by_symbol {
            let Some(written) = writer.finish()? else { continue };
            files.push(FileEntry {
                table: R::TABLE.name.into(),
                symbol: Some(symbol),
                path: relative(root, &written.path),
                rows: written.rows,
                bytes: written.bytes,
                sha256: written.sha256,
                first_ts: written.first_ts,
                last_ts: written.last_ts,
            });
        }
        Ok(files)
    }
}

pub(crate) fn relative(root: &Path, path: &Path) -> String {
    path.strip_prefix(root).unwrap_or(path).to_string_lossy().into_owned()
}

/// One file per symbol. Sorts the rows.
pub(crate) fn write_table<R: Row>(
    root: &Path,
    venue: Venue,
    day: UtcDay,
    by_symbol: BTreeMap<Symbol, Vec<R>>,
) -> Result<Vec<FileEntry>, StoreError> {
    let mut table = TableSplit::new(root, venue, day);
    for mut rows in by_symbol.into_values() {
        rows.sort_by_key(Row::sort_key);
        rows.into_iter().try_for_each(|row| table.push(row))?;
    }
    table.finish(root)
}

fn write_gaps(root: &Path, venue: Venue, day: UtcDay, gaps: &[Gap]) -> Result<FileEntry, StoreError> {
    let mut text = Vec::new();
    for gap in gaps {
        serde_json::to_writer(&mut text, gap)
            .map_err(|e| StoreError::BadManifest { path: root.join("gaps"), detail: e.to_string() })?;
        text.push(b'\n');
    }
    let mut entry = write_text(root, "gaps", "jsonl", venue, day, &text)?;
    entry.rows = gaps.len() as u64;
    entry.first_ts = gaps.iter().map(|g| g.from).min();
    entry.last_ts = gaps.iter().map(|g| g.to).max();
    Ok(entry)
}

fn write_state(root: &Path, venue: Venue, day: UtcDay, states: &States) -> Result<FileEntry, StoreError> {
    let text = serde_json::to_vec(states)
        .map_err(|e| StoreError::BadManifest { path: root.join(STATE), detail: e.to_string() })?;
    let mut entry = write_text(root, STATE, "json", venue, day, &text)?;
    entry.rows = states.len() as u64;
    Ok(entry)
}

/// Writes `<table>/venue=<exchange>/date=<day>-<first 12 of sha256>.<extension>`.
fn write_text(
    root: &Path,
    table: &str,
    extension: &str,
    venue: Venue,
    day: UtcDay,
    text: &[u8],
) -> Result<FileEntry, StoreError> {
    let sha256 = sha256_hex(text);
    let dir = root.join(table).join(format!("venue={venue}"));
    let path = dir.join(format!("date={day}-{}.{extension}", &sha256[..12]));
    replace_file(&path, text).map_err(StoreError::io(&path))?;
    Ok(FileEntry {
        table: table.into(),
        symbol: None,
        path: relative(root, &path),
        rows: 0,
        bytes: text.len() as u64,
        sha256,
        first_ts: None,
        last_ts: None,
    })
}
