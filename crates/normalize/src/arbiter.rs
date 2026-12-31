use crate::normalizer::{Decoding, Normalized, Normalizer, NormalizerStats, Restart};
use tp_schema::*;

/// Two connections ("lines") deliver the same streams, and no row comes out twice. For a consumer that acts on a row
/// at once, such as a strategy.
///
/// The rules are those of [`Normalizer`]. A quote or mark price comes out when it first arrives on either line, unless a
/// newer one came before it: then it is dropped. A trade that one line skipped comes out when the other line delivers
/// it, so trades can be out of order. A message that cannot be read is left out.
///
/// Connections with different streams need an arbiter for each pair.
pub struct LineArbiter {
    normalizer: Normalizer,
    up: [bool; 2],
    /// Was up at least once.
    seen_up: [bool; 2],
    /// Delivered a row since it is up.
    delivers: [bool; 2],
    lines: [LineCount; 2],
}

/// What one line contributed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LineCount {
    /// Rows that it delivered first. They were passed on.
    pub first: u64,
    /// Those of them that came while the other line was down after it had been up.
    pub alone: u64,
    /// Rows that were dropped, because the other line or this one had already delivered them or a newer one.
    pub second: u64,
    /// How often it was up and then lost.
    pub breaks: u64,
}

/// The result of one journal entry.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Arbitrated {
    /// The rows to pass on, in this order.
    pub records: Vec<Record>,
    /// This entry took down the last line that was up. Nothing is known about the market until one is back.
    pub all_down: bool,
    /// The new quote of this symbol has one side of the book empty. Until the next quote there is no valid one, and the
    /// last one must not be used.
    pub empty_side: Option<Symbol>,
    /// The exchange restarted the numbering of these streams.
    pub restarts: Vec<Restart>,
}

impl LineArbiter {
    /// Both lines are down until their first connection.
    pub fn new(venue: Venue) -> Self {
        LineArbiter {
            normalizer: Normalizer::new(venue),
            up: [false; 2],
            seen_up: [false; 2],
            delivers: [false; 2],
            lines: [LineCount::default(); 2],
        }
    }

    /// Takes one journal entry of `line`, which is 0 or 1, and returns what to pass on. The order of the calls decides which
    /// copy is the first, so feed the entries of both lines in the order in which they arrived. As for
    /// [`Normalizer::feed`], the process start of each line comes before the first connection.
    ///
    /// # Panics
    ///
    /// If `line` is neither 0 nor 1.
    pub fn feed(&mut self, line: u8, entry: &JournalEntry) -> Arbitrated {
        let mut decoding = self.normalizer.decode(entry);
        let passed = self.feed_decoded(line, entry, &mut decoding);
        self.normalizer.scratch = decoding;
        passed
    }

    /// Like [`feed`](Self::feed), for an entry that `decoding` has decoded already, as for
    /// [`Normalizer::feed_decoded`].
    ///
    /// # Panics
    ///
    /// If `line` is neither 0 nor 1.
    pub fn feed_decoded(&mut self, line: u8, entry: &JournalEntry, decoding: &mut Decoding) -> Arbitrated {
        assert!(line < 2, "there are two lines, 0 and 1, and not {line}");
        let before = (self.up, self.normalizer.stats());
        let Normalized { records, empty_side, restarts, .. } =
            self.normalizer.feed_decoded(line, entry, decoding);
        let line = usize::from(line);
        match entry {
            JournalEntry::Signal(signal) => match signal.kind {
                SignalKind::ProcessStart { .. } => self.up = [false; 2],
                SignalKind::Connected { .. } => self.up[line] = true,
                SignalKind::Disconnected { .. } => self.up[line] = false,
                SignalKind::Alive { .. } => {}
            },
            JournalEntry::Frame(frame) => self.up[line] |= matches!(frame.origin, Origin::Ws { .. }),
        }
        let (was_up, stats) = before;
        for (n, count) in self.lines.iter_mut().enumerate() {
            self.seen_up[n] |= self.up[n];
            count.breaks += u64::from(was_up[n] && !self.up[n]);
        }
        let other = 1 - line;
        let (new, now) = (records.len() as u64, self.normalizer.stats());
        let count = &mut self.lines[line];
        count.first += new;
        count.alone += if self.seen_up[other] && !self.up[other] { new } else { 0 };
        let second = now.duplicates + now.replayed - stats.duplicates - stats.replayed;
        count.second += second;
        self.delivers[line] |= new + second > 0;
        self.delivers = [0, 1].map(|n| self.delivers[n] && self.up[n]);
        let all_down = was_up != [false; 2] && self.up == [false; 2];
        Arbitrated { records, all_down, empty_side: empty_side.map(|stream| stream.symbol), restarts }
    }

    /// Whether the other line than this one is up and has delivered a row since it connected. Only then can this one be
    /// closed without a time in which nothing arrives.
    ///
    /// # Panics
    ///
    /// If `line` is neither 0 nor 1.
    pub fn peer_is_up(&self, line: u8) -> bool {
        assert!(line < 2, "there are two lines, 0 and 1, and not {line}");
        self.delivers[usize::from(1 - line)]
    }

    /// What each line contributed so far.
    pub fn lines(&self) -> [LineCount; 2] {
        self.lines
    }

    /// The counts of both lines together.
    pub fn stats(&self) -> NormalizerStats {
        self.normalizer.stats()
    }
}
