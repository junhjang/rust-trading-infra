//! The order book: messages that change levels, and the book that they build.

use crate::fixed::{Price, Qty};
use crate::record::{Flags, Symbol, Venue};
use crate::time::TsNs;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The quantity at one price. Quantity 0 means that the level is gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Level {
    pub price: Price,
    pub qty: Qty,
}

/// One message about the book: the levels that changed, or, with [`Flags::SNAPSHOT`], the whole book.
///
/// Bids come best first, asks too.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Depth {
    pub venue: Venue,
    pub symbol: Symbol,
    pub ts_event: Option<TsNs>,
    pub ts_recv: TsNs,
    /// The last change that the message holds.
    pub update_id: u64,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub flags: Flags,
}

/// The levels of both sides.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Book {
    pub bids: BTreeMap<Price, Qty>,
    pub asks: BTreeMap<Price, Qty>,
}

impl Book {
    /// A snapshot replaces the book, any other message sets its levels.
    pub fn apply(&mut self, depth: &Depth) {
        if depth.flags.has(Flags::SNAPSHOT) {
            *self = Book::default();
        }
        for (side, levels) in [(&mut self.bids, &depth.bids), (&mut self.asks, &depth.asks)] {
            for level in levels {
                if level.qty.0 == 0 {
                    side.remove(&level.price);
                } else {
                    side.insert(level.price, level.qty);
                }
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }

    /// A snapshot message with this book, and the venue, symbol, times and id of `like`.
    pub fn whole(&self, like: &Depth) -> Depth {
        let level = |(price, qty): (&Price, &Qty)| Level { price: *price, qty: *qty };
        Depth {
            bids: self.bids.iter().rev().map(level).collect(),
            asks: self.asks.iter().map(level).collect(),
            flags: Flags::SNAPSHOT,
            ..like.clone()
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::fixed::Fixed;

    fn depth(flags: Flags, bids: &[(i64, i64)], asks: &[(i64, i64)]) -> Depth {
        let levels = |of: &[(i64, i64)]| -> Vec<Level> {
            of.iter().map(|(p, q)| Level { price: Fixed(*p), qty: Fixed(*q) }).collect()
        };
        Depth {
            venue: Venue::Okx,
            symbol: "X".into(),
            ts_event: None,
            ts_recv: TsNs(0),
            update_id: 1,
            bids: levels(bids),
            asks: levels(asks),
            flags,
        }
    }

    #[test]
    fn a_message_sets_levels_and_a_zero_removes_one() {
        let mut book = Book::default();
        book.apply(&depth(Flags::SNAPSHOT, &[(10, 1), (9, 2)], &[(11, 3)]));
        book.apply(&depth(Flags::NONE, &[(10, 0), (8, 4)], &[(11, 5), (12, 6)]));
        let want = depth(Flags::SNAPSHOT, &[(9, 2), (8, 4)], &[(11, 5), (12, 6)]);
        assert_eq!(book.whole(&want), want);
    }

    #[test]
    fn a_snapshot_replaces_everything_and_may_leave_a_side_empty() {
        let mut book = Book::default();
        book.apply(&depth(Flags::SNAPSHOT, &[(10, 1)], &[(11, 3)]));
        book.apply(&depth(Flags::SNAPSHOT, &[], &[(12, 1)]));
        assert!(book.bids.is_empty() && book.asks.len() == 1);
        book.apply(&depth(Flags::NONE, &[], &[(12, 0)]));
        assert!(book.is_empty());
    }
}
