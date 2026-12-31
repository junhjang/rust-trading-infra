//! Keeps the order book of one symbol from messages that arrive on two lines.
//!
//! A message holds every change after `prev` up to `last`. It follows the book if it starts where the book ends.
//! A line that delivers a message that does not follow is ahead: it may be that the other line has the part in
//! between. If every line that is up is ahead, that part is lost and the book is broken.

use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use tp_schema::{Book, Depth, Flags, TsNs};

/// Messages that wait for a snapshot. More than this, and the book starts over with the newest.
const MAX_WAITING: usize = 1_000;

/// What became of a change.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Change {
    /// The book is valid and has the change. Without levels, there is nothing to store.
    Stored(Depth),
    /// It waits for a snapshot.
    Waits,
    /// A copy of what the book has, or from a line that is ahead.
    Dropped,
    /// Every line that is up is ahead.
    Broken,
}

/// What became of a snapshot.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Snapshot {
    /// The book is valid from here on. This is the whole book.
    Valid(Depth),
    /// The book is valid already.
    Unneeded,
    /// Older than the messages that wait, or without any level.
    Stale,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BookState {
    /// The last change taken: its number and its time at the exchange.
    chain: Option<(u64, TsNs)>,
    /// A snapshot belongs to the chain, so the book is right.
    valid: bool,
    /// The line delivered a message that does not follow, and nothing has followed since.
    ahead: [bool; 2],
    /// `prev` and message of a chain that has no snapshot yet.
    waiting: VecDeque<(u64, Depth)>,
    book: Book,
}

impl BookState {
    pub fn is_valid(&self) -> bool {
        self.valid
    }

    /// The book, and the number and time of its last change. `None` if it is not valid.
    pub fn whole(&self) -> Option<(&Book, u64, TsNs)> {
        let (id, time) = self.chain.filter(|_| self.valid)?;
        Some((&self.book, id, time))
    }

    /// Nothing is known any more.
    pub fn clear(&mut self) {
        *self = BookState::default();
    }

    /// A line is connected again, and has not delivered anything.
    pub fn line_up(&mut self, line: usize) {
        self.ahead[line] = false;
    }

    /// Whether every line that is up is ahead.
    fn stuck(&self, up: [bool; 2]) -> bool {
        up.iter().any(|up| *up) && up.iter().zip(self.ahead).all(|(up, ahead)| !up || ahead)
    }

    /// A line broke while others are up. The part that only it could have delivered is lost.
    pub fn line_down(&mut self, line: usize, up: [bool; 2]) -> bool {
        self.ahead[line] = false;
        let broken = self.stuck(up);
        if broken {
            self.clear();
        }
        broken
    }

    /// A message from `line`. `up` tells which lines are up, this one too.
    pub fn change(&mut self, line: usize, up: [bool; 2], prev: u64, depth: Depth) -> Change {
        let (last, time) = (depth.update_id, depth.ts_event.unwrap_or(TsNs(i64::MIN)));
        let Some((id, chain_time)) = self.chain else {
            return self.start_chain(prev, depth);
        };
        // The second part is the exchange numbering anew, and a message without changes.
        if (prev <= id && last > id) || (prev == id && time > chain_time) {
            self.ahead = [false; 2];
            self.chain = Some((last, time));
            if self.valid {
                self.book.apply(&depth);
                return Change::Stored(depth);
            }
            if self.waiting.len() >= MAX_WAITING {
                self.waiting.clear();
            }
            self.waiting.push_back((prev, depth));
            return Change::Waits;
        }
        // A message that starts after the end of the book can be from the same millisecond.
        if time < chain_time || (time == chain_time && prev <= id) {
            return Change::Dropped;
        }
        self.ahead[line] = true;
        if self.stuck(up) {
            self.clear();
            self.start_chain(prev, depth);
            return Change::Broken;
        }
        Change::Dropped
    }

    fn start_chain(&mut self, prev: u64, depth: Depth) -> Change {
        self.chain = Some((depth.update_id, depth.ts_event.unwrap_or(TsNs(i64::MIN))));
        self.waiting.push_back((prev, depth));
        Change::Waits
    }

    /// A message with the whole book. `resets` tells whether the exchange can start its numbers over.
    pub fn snapshot(&mut self, snapshot: Depth, resets: bool) -> Snapshot {
        if self.valid {
            return Snapshot::Unneeded;
        }
        if snapshot.bids.is_empty() && snapshot.asks.is_empty() {
            return Snapshot::Stale;
        }
        let (id, time) = (snapshot.update_id, snapshot.ts_event.unwrap_or(TsNs(i64::MIN)));
        let Some((chain_id, chain_time)) = self.chain else {
            return self.begin(snapshot);
        };
        let first = self.waiting.front().map_or(0, |(prev, _)| *prev);
        // Later than every message that waits. They are all in it.
        if (id > chain_id && time >= chain_time) || (resets && time > chain_time) {
            self.waiting.clear();
            return self.begin(snapshot);
        }
        if first <= id && id <= chain_id {
            self.book = Book::default();
            self.book.apply(&snapshot);
            for (_, message) in std::mem::take(&mut self.waiting) {
                if message.update_id > id {
                    self.book.apply(&message);
                }
            }
            self.valid = true;
            self.ahead = [false; 2];
            return Snapshot::Valid(self.whole_of(&snapshot));
        }
        Snapshot::Stale
    }

    fn begin(&mut self, snapshot: Depth) -> Snapshot {
        self.book = Book::default();
        self.book.apply(&snapshot);
        self.chain = Some((snapshot.update_id, snapshot.ts_event.unwrap_or(TsNs(i64::MIN))));
        self.valid = true;
        self.ahead = [false; 2];
        Snapshot::Valid(self.whole_of(&snapshot))
    }

    /// The book as a message that starts it, with the number and time of the chain.
    fn whole_of(&self, snapshot: &Depth) -> Depth {
        let (id, time) = self.chain.unwrap_or_default();
        let like = Depth { update_id: id, ts_event: Some(time), ..snapshot.clone() };
        let mut whole = self.book.whole(&like);
        whole.flags = Flags::SNAPSHOT.with(Flags::FIRST_AFTER_GAP);
        whole
    }
}
