use crate::book::{BookState, Change, Snapshot};
use crate::codec::{DecodeError, Decoded, Position, VenueCodec, codec_for};
use crate::contracts::ContractSizes;
use crate::sequence::{Sequence, SequenceOutcome};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ops::{AddAssign, Range};
use tp_schema::*;

/// The result of one journal entry.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Normalized {
    pub records: Vec<Record>,
    pub gaps: Vec<(Gap, Break)>,
    pub unparsed: Option<UnparsedFrame>,
    /// This stream has a new quote with one side of the book empty. Until the next quote there is no valid one.
    pub empty_side: Option<StreamKey>,
    /// The exchange restarted the numbering of these streams. The first row with a new number is in `records`, unless
    /// it is a quote with an empty side.
    pub restarts: Vec<Restart>,
}

/// Where the numbering of a stream restarted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Restart {
    pub stream: StreamKey,
    /// By exchange time, the rows with old numbers go up to this one, and those with new numbers come after it.
    pub before: TsNs,
}

/// What caused a gap, and when nothing was received.
///
/// The gap is longer, because it goes from the last row before to the first one after. A quiet symbol can have
/// minutes between two rows although the connection was gone for a second.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Break {
    pub cause: GapCause,
    /// When the last message arrived on any line. `TsNs(i64::MIN)` if the stream was not subscribed before.
    pub from: TsNs,
    /// When a line was up again.
    pub to: TsNs,
    /// Earlier than `from` if the stream broke more than once without a row in between: `from` of the first time.
    pub since: TsNs,
}

/// A raw message that could not be parsed, and why. The raw message itself stays in the journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnparsedFrame {
    pub ts_recv: TsNs,
    /// See [`DecodeError::problem`].
    pub problem: String,
    pub reason: String,
    pub payload: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NormalizerStats {
    pub frames: u64,
    pub records: u64,
    /// Rows that the exchange sent again on the same line.
    pub replayed: u64,
    /// Rows dropped because the other line was first, or because their number is from before a restart.
    pub duplicates: u64,
    /// Messages that could not be parsed. One that arrives on both lines counts twice.
    pub unparsed: u64,
    /// How often a line that was up broke.
    pub line_breaks: u64,
    /// How often a line was disconnected while the other one was up for every stream.
    pub covered_breaks: u64,
    /// Quotes with one side of the book empty that were not a repeat.
    pub empty_sides: u64,
    /// Trade IDs in the stored trades. One row can cover several.
    pub trade_ids: u64,
    /// How often the order book broke because a part of it was received on no line.
    pub book_breaks: u64,
    /// Snapshots of the order book that were older than the messages that waited for one.
    pub stale_snapshots: u64,
}

impl AddAssign for NormalizerStats {
    fn add_assign(&mut self, other: Self) {
        let NormalizerStats {
            frames,
            records,
            replayed,
            duplicates,
            unparsed,
            line_breaks,
            covered_breaks,
            empty_sides,
            trade_ids,
            book_breaks,
            stale_snapshots,
        } = other;
        self.frames += frames;
        self.records += records;
        self.replayed += replayed;
        self.duplicates += duplicates;
        self.unparsed += unparsed;
        self.line_breaks += line_breaks;
        self.covered_breaks += covered_breaks;
        self.empty_sides += empty_sides;
        self.trade_ids += trade_ids;
        self.book_breaks += book_breaks;
        self.stale_snapshots += stale_snapshots;
    }
}

/// How far one line has got in a stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    /// Highest number stored from either line.
    pub stored: u64,
    /// Highest number that this line delivered. A line delivers numbers in order, so it will not deliver lower
    /// ones any more. Both start over when the exchange restarts its numbering.
    pub delivered: Option<u64>,
    /// Receive time of the last stored row.
    pub last_recv: TsNs,
}

/// What one line delivered of a stream.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Line {
    /// Connected or delivered something since it last broke.
    up: bool,
    /// Highest number since the numbering restarted.
    last: Option<u64>,
}

/// Numbers that one line skipped and the other one can still deliver.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Hole {
    /// The line that can still deliver them.
    line: usize,
    ids: Range<u64>,
    from: TsNs,
    to: TsNs,
    why: Break,
}

/// Above this, a jump comes from the exchange numbering anew and not from missing messages. Within the 3 months for
/// which an exchange keeps trades at most, this many would be 125 a second in one symbol, day and night.
const MAX_MISSING: u64 = 1_000_000_000;

impl Hole {
    /// The gap that these numbers leave. `None` if there are none, or if they are below every number
    /// received: nobody knows whether those exist.
    fn gap(&self, stream: &StreamKey, ids: Range<u64>) -> Option<(Gap, Break)> {
        if ids.start == 0 || ids.is_empty() {
            return None;
        }
        let missing = Some(ids.end - ids.start).filter(|n| *n <= MAX_MISSING);
        let first_missing = missing.map(|_| ids.start);
        let (stream, from, to) = (stream.clone(), self.from, self.to);
        Some((Gap { stream, from, to, missing, first_missing }, self.why))
    }

    /// Whether the row after the gap has no flag, because the numbers were skipped while a line was up and the
    /// other one could still deliver them. After an interruption, the first row has it at once.
    fn is_unflagged(&self) -> bool {
        self.why.cause == GapCause::SequenceJump
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct StreamState {
    /// Receive time of the last row. Before the first row, the time since which the stream is subscribed.
    last_recv: TsNs,
    sequence: Sequence,
    /// Why no line was up. Stays until the next row.
    broken: Option<GapCause>,
    /// Only of use while `broken` is set. Not saved, because the next day has its own start.
    #[serde(skip)]
    down: Down,
    lines: Vec<Line>,
    /// A gap was recorded after the last row.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    after_gap: bool,
    /// Recorded as gaps at the end of a day. Not part of the saved state.
    #[serde(skip)]
    holes: Vec<Hole>,
    /// No longer subscribed since the last start of the collector. Not part of the saved state.
    #[serde(skip)]
    given_up: bool,
    /// Only for streams of the order book. Not saved for the others.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    book: Option<BookState>,
}

/// When no line was up. The names are those of [`Break`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Down {
    from: TsNs,
    to: TsNs,
    since: TsNs,
}

impl Down {
    fn at(from: TsNs) -> Self {
        Down { from, to: NOT_YET, since: from }
    }
}

/// The time at which a line that is still down is up again.
const NOT_YET: TsNs = TsNs(i64::MAX);

/// Above all numbers.
const THE_END: Range<u64> = u64::MAX..u64::MAX;

impl StreamState {
    fn is_up(&self) -> bool {
        self.lines.iter().any(|line| line.up)
    }

    /// The break that is over, or was not over at `end`.
    fn why(&self, cause: GapCause, end: TsNs) -> Break {
        let Down { from, to, since } = self.down;
        Break { cause, from, to: to.min(end), since }
    }

    fn up_lines(&self) -> [bool; 2] {
        [0, 1].map(|line| self.lines.get(line).is_some_and(|l| l.up))
    }

    /// The book cannot go on without a snapshot.
    fn break_book(&mut self, cause: GapCause) {
        if self.broken.is_none() {
            self.broken = Some(cause);
            self.down = Down::at(self.last_recv);
        }
    }

    fn line(&mut self, line: usize) -> &mut Line {
        if self.lines.len() <= line {
            self.lines.resize_with(line + 1, Line::default);
        }
        &mut self.lines[line]
    }

    /// The numbering restarted with this row, the first one that any line delivered with a new number.
    fn restarted(&mut self, stream: &StreamKey, line: usize, last: u64, out: &mut Normalized) {
        for (i, one) in self.lines.iter_mut().enumerate() {
            one.last = (i == line).then_some(last);
        }
        let restart = |before| Restart { stream: stream.clone(), before };
        out.restarts.extend(self.sequence.before_restart().map(restart));
    }

    /// This line delivered `ids`, so it will not deliver lower ones any more. Those that were waiting for it are
    /// missing.
    fn passed(&mut self, stream: &StreamKey, line: usize, ids: Range<u64>, gaps: &mut Vec<(Gap, Break)>) {
        self.holes.retain_mut(|hole| {
            if hole.line != line {
                return true;
            }
            let gap = hole.gap(stream, hole.ids.start..hole.ids.end.min(ids.start));
            self.after_gap |= gap.is_some() && hole.is_unflagged();
            gaps.extend(gap);
            hole.ids.start = hole.ids.start.max(ids.end);
            !hole.ids.is_empty()
        });
    }
}

/// What a [`Normalizer`] remembers. Saved at the end of a day so that the next day can start from it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizerState {
    last_entry: Option<TsNs>,
    streams: Vec<(StreamKey, StreamState)>,
    /// Coins in one contract.
    contracts: Vec<(Symbol, Qty)>,
}

impl NormalizerState {
    /// The subscribed streams.
    pub fn streams(&self) -> impl Iterator<Item = &StreamKey> {
        self.streams.iter().map(|(stream, _)| stream)
    }

    /// Symbols of the subscribed streams.
    pub fn symbols(&self) -> impl Iterator<Item = &Symbol> {
        self.streams().map(|stream| &stream.symbol)
    }

    /// Knows nothing but the coins in one contract of these symbols.
    pub fn with_contracts(contracts: Vec<(Symbol, Qty)>) -> Self {
        NormalizerState { contracts, ..Default::default() }
    }
}

/// The rows of one message, decoded without the state of any stream. Each connection can do this in its own thread and
/// outside any lock. Use it again for the next message.
#[derive(Default)]
pub struct Decoding {
    rows: Vec<Decoded>,
    /// `None` if there is no message that was decoded and not fed yet.
    result: Option<Result<(), DecodeError>>,
}

impl Decoding {
    /// Decodes the message of `entry`, if it is one from a WebSocket.
    pub fn of(&mut self, venue: Venue, entry: &JournalEntry) {
        self.result = None;
        if let JournalEntry::Frame(frame) = entry
            && matches!(frame.origin, Origin::Ws { .. })
        {
            self.result = Some(self.message(codec_for(venue), frame));
        }
    }

    fn message(&mut self, codec: &dyn VenueCodec, frame: &RawFrame) -> Result<(), DecodeError> {
        self.rows.clear();
        codec.decode_ws(&frame.payload, frame.ts_recv, &mut self.rows)
    }
}

/// Takes journal entries in order and produces records and gaps. The output depends only on
/// the order of entries.
///
/// The same streams can arrive over two connections ("lines"). A row is stored when it first arrives on either
/// one, and the second copy is dropped. What neither line delivered is missing. A line that was down can still
/// bring some of it when it is back, and a slow one just after the end of the day. Those rows are dropped, and the
/// gap stays as it is. Before a process opens its first connection, it has to write its start for each line.
pub struct Normalizer {
    codec: &'static dyn VenueCodec,
    streams: BTreeMap<StreamKey, StreamState>,
    contracts: ContractSizes,
    last_entry: Option<TsNs>,
    /// Receive time of the last message of the exchange, on any line.
    last_message: TsNs,
    stats: NormalizerStats,
    pub(crate) scratch: Decoding,
}

impl Normalizer {
    pub fn new(venue: Venue) -> Self {
        Normalizer::resume(venue, NormalizerState::default())
    }

    /// Continues where another normalizer stopped. The statistics start at zero.
    pub fn resume(venue: Venue, state: NormalizerState) -> Self {
        let before = state.last_entry.unwrap_or(TsNs(i64::MIN));
        let mut streams: BTreeMap<StreamKey, StreamState> = state.streams.into_iter().collect();
        for stream in streams.values_mut() {
            // A stream that was never subscribed stays one.
            let from = if stream.last_recv == TsNs(i64::MIN) { stream.last_recv } else { before };
            stream.down = Down::at(from);
            if stream.is_up() {
                stream.down.to = before;
            }
        }
        Normalizer {
            codec: codec_for(venue),
            streams,
            contracts: ContractSizes::new(venue, state.contracts),
            last_entry: state.last_entry,
            last_message: before,
            stats: NormalizerStats::default(),
            scratch: Decoding::default(),
        }
    }

    pub fn state(&self) -> NormalizerState {
        let saved = |s: &StreamState| StreamState {
            after_gap: s.after_gap || s.holes.iter().any(|h| h.ids.start > 0 && h.is_unflagged()),
            holes: Vec::new(),
            ..s.clone()
        };
        NormalizerState {
            last_entry: self.last_entry,
            streams: self
                .streams
                .iter()
                .filter(|(_, s)| !s.given_up)
                .map(|(k, s)| (k.clone(), saved(s)))
                .collect(),
            contracts: self.contracts.sizes(),
        }
    }

    pub fn stats(&self) -> NormalizerStats {
        self.stats
    }

    /// How far a line has got in each stream that has rows.
    pub fn progress(&self, line: u8) -> impl Iterator<Item = (&StreamKey, Progress)> {
        self.streams.iter().filter_map(move |(stream, state)| {
            let delivered = state.lines.get(usize::from(line)).and_then(|l| l.last);
            let progress = Progress { stored: state.sequence.last()?, delivered, last_recv: state.last_recv };
            Some((stream, progress))
        })
    }

    /// `line` is the connection that the entry came from, 0 or 1. Entries of both go in by receive time.
    ///
    /// With two lines, a gap can come later than the row that ends it: once the other line has not delivered the
    /// missing rows either.
    pub fn feed(&mut self, line: u8, entry: &JournalEntry) -> Normalized {
        let mut decoding = self.decode(entry);
        let out = self.feed_decoded(line, entry, &mut decoding);
        self.scratch = decoding;
        out
    }

    /// Decodes the entry in `scratch`, which has to be put back after use to keep its memory.
    pub(crate) fn decode(&mut self, entry: &JournalEntry) -> Decoding {
        let mut decoding = std::mem::take(&mut self.scratch);
        decoding.of(self.codec.venue(), entry);
        decoding
    }

    /// Like [`feed`](Self::feed), for an entry that `decoding` has decoded already. What it holds is used up by this. A
    /// message that it has not decoded is decoded here.
    pub fn feed_decoded(&mut self, line: u8, entry: &JournalEntry, decoding: &mut Decoding) -> Normalized {
        let line = usize::from(line);
        let mut out = Normalized::default();
        self.last_entry = Some(entry.ts_recv());
        match entry {
            JournalEntry::Signal(signal) => match &signal.kind {
                SignalKind::ProcessStart { streams } => self.process_started(streams, &mut out),
                SignalKind::Connected { .. } => self.connected(line, signal.ts_recv, &mut out),
                SignalKind::Disconnected { .. } => self.line_broke(line, GapCause::Disconnected, &mut out),
                SignalKind::Alive { .. } => {}
            },
            JournalEntry::Frame(frame) => {
                let result = match &frame.origin {
                    Origin::Ws { .. } => {
                        self.last_message = frame.ts_recv;
                        self.feed_message(line, frame, decoding, &mut out)
                    }
                    Origin::Rest { request } => self.rest(line, request, frame, &mut out),
                };
                if let Err(e) = result {
                    self.stats.unparsed += 1;
                    out.unparsed = Some(UnparsedFrame {
                        ts_recv: frame.ts_recv,
                        problem: e.problem(),
                        reason: e.to_string(),
                        payload: String::from_utf8_lossy(&frame.payload).into_owned(),
                    });
                }
            }
        }
        out
    }

    /// The answer to a request: the order book, or the sizes of contracts.
    fn rest(
        &mut self,
        line: usize,
        request: &str,
        frame: &RawFrame,
        out: &mut Normalized,
    ) -> Result<(), DecodeError> {
        match self.codec.decode_book(request, &frame.payload, frame.ts_recv)? {
            Some(mut book) => {
                self.contracts.to_coins(&mut book.record)?;
                self.depth(line, book, false, out);
                Ok(())
            }
            None => self.contracts.learn(request, &frame.payload),
        }
    }

    /// The lines of a process end with it. The new one may have fewer.
    fn process_started(&mut self, wanted: &[StreamKey], out: &mut Normalized) {
        for line in [0, 1] {
            self.line_broke(line, GapCause::ProcessRestart, out);
        }
        for (stream, state) in &mut self.streams {
            state.given_up = !wanted.contains(stream);
            if state.given_up {
                state.broken = Some(GapCause::CollectorDown);
            }
        }
        for stream in wanted {
            // Nothing is known about a new stream up to now.
            self.streams.entry(stream.clone()).or_insert(StreamState {
                last_recv: TsNs(i64::MIN),
                broken: Some(GapCause::CollectorDown),
                down: Down::at(TsNs(i64::MIN)),
                book: (stream.channel == Channel::Depth).then(BookState::default),
                ..Default::default()
            });
        }
    }

    /// The line is up. Ends the gap of streams that never had a row. From here on, silence means that nothing
    /// happened.
    fn connected(&mut self, line: usize, now: TsNs, out: &mut Normalized) {
        for (stream, state) in self.streams.iter_mut().filter(|(_, s)| !s.given_up) {
            state.line(line).up = true;
            state.down.to = state.down.to.min(now);
            if let Some(book) = &mut state.book {
                book.line_up(line);
            }
            if state.sequence.is_empty()
                && state.book.is_none()
                && state.broken != Some(GapCause::EmptySide)
                && let Some(cause) = state.broken.take()
            {
                let (stream, from) = (stream.clone(), state.last_recv);
                let gap = Gap { stream, from, to: now, missing: None, first_missing: None };
                out.gaps.push((gap, state.why(cause, now)));
                state.last_recv = now;
            }
        }
    }

    /// If any part of a message is broken, none of its rows are used. Only a row that repeats a part of an earlier one
    /// is left out alone.
    fn feed_message(
        &mut self,
        line: usize,
        frame: &RawFrame,
        decoding: &mut Decoding,
        out: &mut Normalized,
    ) -> Result<(), DecodeError> {
        self.stats.frames += 1;
        let result = decoding.result.take().unwrap_or_else(|| decoding.message(self.codec, frame));
        match result {
            Err(DecodeError::EmptySide { stream, update_id, ts_event }) => {
                self.empty_side(line, stream, (update_id, ts_event), frame.ts_recv, out);
                return Ok(());
            }
            other => other?,
        }
        decoding.rows.iter_mut().try_for_each(|d| self.contracts.to_coins(&mut d.record))?;
        let mut result = Ok(());
        for one in decoding.rows.drain(..) {
            if matches!(one.record, Record::Depth(_)) {
                self.depth(line, one, true, out);
            } else {
                result = result.and(self.accept(line, one, out));
            }
        }
        result
    }

    /// A quote with one side empty is numbered like any other quote, and it is not stored. Until the next quote
    /// there is no valid quote, which is a gap.
    fn empty_side(
        &mut self,
        line: usize,
        stream: StreamKey,
        (id, ts_event): (u64, Option<TsNs>),
        ts_recv: TsNs,
        out: &mut Normalized,
    ) {
        let new = StreamState { last_recv: ts_recv, ..Default::default() };
        let state = self.streams.entry(stream.clone()).or_insert(new);
        state.line(line).up = true;
        if state.sequence.is_outdated(id, ts_event) {
            self.stats.duplicates += 1;
            return;
        }
        let this = state.line(line);
        this.last = this.last.max(Some(id));
        match state.sequence.observe(Position::Increasing(id), ts_event) {
            SequenceOutcome::Replayed => {
                self.stats.duplicates += 1;
                return;
            }
            SequenceOutcome::Restarted => state.restarted(&stream, line, id, out),
            _ => {}
        }
        out.empty_side = Some(stream);
        self.stats.empty_sides += 1;
        if state.broken.is_none() {
            state.broken = Some(GapCause::EmptySide);
            state.down = Down::at(ts_recv);
        }
    }

    /// Fails if the row covers numbers of an earlier row and new ones. Its quantity cannot be divided between them, so
    /// it is not used, and the new numbers stay missing until a line delivers them alone.
    fn accept(&mut self, line: usize, decoded: Decoded, out: &mut Normalized) -> Result<(), DecodeError> {
        let Decoded { mut record, position } = decoded;
        let (first, last) = position.ids();
        let stream = record.stream();
        let (ts_recv, ts_event) = (record.ts_recv(), record.ts_event());
        let new = StreamState { last_recv: ts_recv, ..Default::default() };
        let state = self.streams.entry(stream.clone()).or_insert(new);
        state.line(line).up = true;
        if state.sequence.is_outdated(last, ts_event) {
            self.stats.duplicates += 1;
            return Ok(());
        }
        let this = &mut state.lines[line];
        let resent = Some(last) <= this.last;
        this.last = this.last.max(Some(last));

        // Between two numbers that are stored, a row is late whatever its time says. Below all of them, a later
        // time means that the numbering restarted.
        let later = state.sequence.is_later(ts_event);
        let fills = |h: &Hole| h.ids.start <= first && last < h.ids.end && (h.ids.start > 0 || !later);
        let late = state.holes.iter().any(|h| h.line == line && fills(h));
        let outcome = if late {
            state.sequence.late(ts_event);
            SequenceOutcome::Next
        } else {
            state.sequence.observe(position, ts_event)
        };
        match outcome {
            SequenceOutcome::Replayed => {
                state.passed(&stream, line, last + 1..last + 1, &mut out.gaps);
                if resent {
                    self.stats.replayed += 1;
                } else {
                    self.stats.duplicates += 1;
                }
                return Ok(());
            }
            SequenceOutcome::Overlap => {
                state.passed(&stream, line, last + 1..last + 1, &mut out.gaps);
                let detail = format!("the numbers {first} to {last} overlap with those of an earlier row");
                return Err(DecodeError::Malformed { kind: stream.channel.as_str(), detail });
            }
            SequenceOutcome::Restarted => {
                for i in 0..state.lines.len() {
                    state.passed(&stream, i, THE_END, &mut out.gaps);
                }
                state.restarted(&stream, line, last, out);
            }
            _ => state.passed(&stream, line, first..last + 1, &mut out.gaps),
        }

        let contiguous = position.is_contiguous();
        let (skipped, missing, first_missing) = match outcome {
            SequenceOutcome::Jump { first, .. } => (true, None, Some(first)),
            // We cannot know how many more there were before the numbering restarted.
            SequenceOutcome::Restarted => (contiguous, None, None),
            SequenceOutcome::First => (false, None, None),
            // When numbers that increase by one continue right after a break, we know nothing was missed.
            _ => (false, contiguous.then_some(0), None),
        };
        let other = 1 - line;
        let other_is_up = state.lines.get(other).is_some_and(|l| l.up);
        let from = state.last_recv;
        let jump = Break { cause: GapCause::SequenceJump, from, to: ts_recv, since: from };
        let ended = state.broken.take().map(|cause| state.why(cause, ts_recv));
        state.after_gap |= ended.is_some();
        match (ended.or(skipped.then_some(jump)), first_missing) {
            (Some(why), Some(start)) => {
                let hole = Hole { line: other, ids: start..first, from, to: ts_recv, why };
                if other_is_up {
                    state.holes.push(hole);
                } else {
                    out.gaps.extend(hole.gap(&stream, start..first));
                    state.after_gap = true;
                }
            }
            (Some(why), None) => {
                let gap = Gap { stream: stream.clone(), from, to: ts_recv, missing, first_missing };
                out.gaps.push((gap, why));
                state.after_gap = true;
            }
            (None, _) => {}
        }
        // The other line can still deliver what came before the first number.
        let first_row = outcome == SequenceOutcome::First;
        if other_is_up && contiguous && (first_row || outcome == SequenceOutcome::Restarted) {
            state.holes.push(Hole { line: other, ids: 0..first, from, to: ts_recv, why: jump });
        }
        if std::mem::take(&mut state.after_gap) || first_row {
            let flags = record.flags_mut();
            *flags = flags.with(Flags::FIRST_AFTER_GAP);
        }
        state.last_recv = ts_recv;
        self.stats.records += 1;
        self.stats.trade_ids += if contiguous { last + 1 - first } else { 0 };
        out.records.push(record);
        Ok(())
    }

    /// Streams are broken once no line is up.
    fn line_broke(&mut self, line: usize, cause: GapCause, out: &mut Normalized) {
        let (mut was_up, mut covered) = (false, true);
        for (stream, state) in &mut self.streams {
            let before = state.is_up();
            was_up |= state.lines.get_mut(line).is_some_and(|l| std::mem::take(&mut l.up));
            state.passed(stream, line, THE_END, &mut out.gaps);
            if before && !state.is_up() {
                let mut down = Down::at(self.last_message.max(state.last_recv));
                if state.broken.replace(cause).is_some() {
                    down.since = state.down.since;
                }
                state.down = down;
                if let Some(book) = &mut state.book {
                    book.clear();
                }
            } else if before && let Some(book) = &mut state.book {
                // The part that only this line could still have delivered is lost.
                let up = [0, 1].map(|l| state.lines.get(l).is_some_and(|l| l.up));
                if book.line_down(line, up) {
                    self.stats.book_breaks += 1;
                    state.break_book(GapCause::SequenceJump);
                }
            }
            covered &= state.is_up() || state.given_up;
        }
        self.stats.line_breaks += u64::from(was_up);
        self.stats.covered_breaks += u64::from(was_up && covered && cause == GapCause::Disconnected);
    }

    /// The streams that have an order book, and whether it is right at this moment.
    pub fn book_states(&self) -> impl Iterator<Item = (&StreamKey, bool)> {
        let state = |state: &StreamState| {
            state.broken.is_none() && state.book.as_ref().is_some_and(BookState::is_valid)
        };
        self.streams.iter().filter(|(_, s)| s.book.is_some()).map(move |(stream, s)| (stream, state(s)))
    }

    /// The books that are valid now, as messages at `at`. A day starts with them, so that it can be read alone.
    pub fn books(&self, at: TsNs) -> Vec<Record> {
        let ready = self.streams.iter().filter(|(_, s)| s.broken.is_none() && !s.given_up);
        let books = ready.filter_map(|(stream, state)| Some((stream, state.book.as_ref()?.whole()?)));
        let message = |(stream, (book, id, time)): (&StreamKey, (&Book, u64, TsNs))| {
            let like = Depth {
                venue: stream.venue,
                symbol: stream.symbol.clone(),
                ts_event: Some(time),
                ts_recv: at,
                update_id: id,
                bids: Vec::new(),
                asks: Vec::new(),
                flags: Flags::NONE,
            };
            Record::Depth(book.whole(&like))
        };
        books.map(message).collect()
    }

    /// A message or snapshot of an order book. `from_ws` is false for the answer to a request.
    fn depth(&mut self, line: usize, decoded: Decoded, from_ws: bool, out: &mut Normalized) {
        let (Record::Depth(depth), Position::After { prev, .. }) = (decoded.record, decoded.position) else {
            return;
        };
        let stream = StreamKey::new(depth.venue, Channel::Depth, depth.symbol.clone());
        let ts_recv = depth.ts_recv;
        let new = StreamState { last_recv: ts_recv, book: Some(BookState::default()), ..Default::default() };
        let state = self.streams.entry(stream.clone()).or_insert(new);
        if from_ws {
            state.line(line).up = true;
        }
        let up = state.up_lines();
        let book = state.book.get_or_insert_with(BookState::default);
        if depth.flags.has(Flags::SNAPSHOT) {
            match book.snapshot(depth, self.codec.venue() == Venue::Okx) {
                Snapshot::Valid(whole) => {
                    // The book that was valid until the last row has been broken since then.
                    if let Some(why) = state.broken.take().map(|cause| state.why(cause, ts_recv)) {
                        let gap = Gap {
                            stream,
                            from: state.last_recv,
                            to: ts_recv,
                            missing: None,
                            first_missing: None,
                        };
                        out.gaps.push((gap, why));
                    }
                    state.last_recv = ts_recv;
                    self.stats.records += 1;
                    out.records.push(Record::Depth(whole));
                }
                Snapshot::Unneeded => self.stats.duplicates += 1,
                Snapshot::Stale => self.stats.stale_snapshots += 1,
            }
            return;
        }
        match book.change(line, up, prev, depth) {
            Change::Stored(depth) if !depth.bids.is_empty() || !depth.asks.is_empty() => {
                state.last_recv = ts_recv;
                self.stats.records += 1;
                out.records.push(Record::Depth(depth));
            }
            Change::Dropped => self.stats.duplicates += 1,
            Change::Broken => {
                self.stats.book_breaks += 1;
                state.break_book(GapCause::SequenceJump);
            }
            Change::Stored(_) | Change::Waits => {}
        }
    }

    /// Gaps of streams that did not resume before the end of the day, or are no longer subscribed, and numbers
    /// that one line skipped and the other one did not deliver.
    ///
    /// If the journal has no entry for longer than `quiet_ns`, the collector is taken to be
    /// down and every stream broken.
    pub fn open_gaps(&self, day_end: TsNs, quiet_ns: i64) -> Vec<(Gap, Break)> {
        let last = self.last_entry.filter(|last| day_end.since(*last) > quiet_ns);
        let down = last.map(|from| Break { cause: GapCause::CollectorDown, from, to: day_end, since: from });
        let mut gaps = Vec::new();
        for (stream, state) in &self.streams {
            if let Some(why) = state.broken.map(|cause| state.why(cause, day_end)).or(down) {
                let (stream, from) = (stream.clone(), state.last_recv);
                gaps.push((Gap { stream, from, to: day_end, missing: None, first_missing: None }, why));
            }
            gaps.extend(state.holes.iter().filter_map(|h| h.gap(stream, h.ids.clone())));
        }
        gaps
    }
}
