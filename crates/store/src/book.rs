//! The order book in the store: one row per level that a message changes, and a reader that builds the book.

use crate::catalog::{Catalog, RowIter};
use crate::error::StoreError;
use crate::manifest::Dataset;
use crate::rows::{Columns, Row, ints, nullable_ints, one_symbol, optional, small_ints, texts};
use arrow_array::{ArrayRef, RecordBatch};
use tp_schema::table::DEPTH;
use tp_schema::*;

const BID: &str = "bid";
const ASK: &str = "ask";

/// A level that a message changes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LevelRow {
    /// The same for all rows of a message.
    pub arrival_index: u64,
    pub ts_recv: TsNs,
    pub ts_event: Option<TsNs>,
    pub symbol: Symbol,
    pub update_id: u64,
    pub is_bid: bool,
    pub level: Level,
    pub flags: Flags,
}

impl LevelRow {
    /// The rows of a message, bids first. A snapshot without any level is one row with price and quantity 0, which
    /// says that the book is empty.
    pub fn of(arrival_index: u64, message: &Depth) -> Vec<LevelRow> {
        let bids = message.bids.iter().map(|level| (true, *level));
        let is_empty = message.bids.is_empty() && message.asks.is_empty();
        let nothing = (is_empty && message.flags.has(Flags::SNAPSHOT))
            .then_some((true, Level { price: Fixed(0), qty: Fixed(0) }));
        let levels = bids.chain(message.asks.iter().map(|level| (false, *level))).chain(nothing);
        levels
            .map(|(is_bid, level)| LevelRow {
                arrival_index,
                ts_recv: message.ts_recv,
                ts_event: message.ts_event,
                symbol: message.symbol.clone(),
                update_id: message.update_id,
                is_bid,
                level,
                flags: message.flags,
            })
            .collect()
    }
}

impl Row for LevelRow {
    const TABLE: &'static TableSpec = &DEPTH;
    const DATASET: Dataset = Dataset::Market;

    fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    fn sort_key(&self) -> (i64, i64) {
        (self.ts_recv.0, self.arrival_index as i64)
    }

    fn time(&self) -> Option<TsNs> {
        Some(self.ts_recv)
    }

    fn columns(rows: &[Self]) -> Vec<ArrayRef> {
        vec![
            ints(rows.iter().map(|r| r.ts_recv.0)),
            nullable_ints(rows.iter().map(|r| r.ts_event.map(|t| t.0))),
            texts(rows.iter().map(|r| r.symbol.as_str())),
            ints(rows.iter().map(|r| r.update_id as i64)),
            texts(rows.iter().map(|r| if r.is_bid { BID } else { ASK })),
            ints(rows.iter().map(|r| r.level.price.0)),
            ints(rows.iter().map(|r| r.level.qty.0)),
            small_ints(rows.iter().map(|r| i32::from(r.flags.0))),
            ints(rows.iter().map(|r| r.arrival_index as i64)),
        ]
    }

    fn read(batch: &RecordBatch, _venue: Venue) -> Result<Vec<Self>, String> {
        let c = Columns(batch);
        let (ts_recv, ts_event, ids) = (c.int("ts_recv")?, c.int("ts_event")?, c.int("update_id")?);
        let (side, price, qty) = (c.text("side")?, c.int("price")?, c.int("qty")?);
        let (flags, arrival) = (c.small_int("flags")?, c.int("arrival_index")?);
        let Some(symbol) = one_symbol(c.text("symbol")?) else { return Ok(Vec::new()) };
        (0..batch.num_rows())
            .map(|i| {
                let is_bid = match side.value(i) {
                    BID => true,
                    ASK => false,
                    other => return Err(format!("side '{other}'")),
                };
                Ok(LevelRow {
                    arrival_index: arrival.value(i) as u64,
                    ts_recv: TsNs(ts_recv.value(i)),
                    ts_event: optional(ts_event, i).map(TsNs),
                    symbol: symbol.clone(),
                    update_id: ids.value(i) as u64,
                    is_bid,
                    level: Level { price: Fixed(price.value(i)), qty: Fixed(qty.value(i)) },
                    flags: Flags(flags.value(i) as u8),
                })
            })
            .collect()
    }
}

/// Builds the order book of one symbol on one day, as it was at any time.
///
/// The day starts with a message that has the whole book, if it is known then, so one day is enough. The book is not
/// known inside a gap of the stream: a gap begins with the receive time of the last message before it, and ends with
/// the one of the snapshot that makes the book right again.
pub struct BookReader {
    catalog: Catalog,
    venue: Venue,
    day: UtcDay,
    symbol: Symbol,
    gaps: Vec<Gap>,
    rows: std::iter::Peekable<RowIter<LevelRow>>,
    book: Book,
    /// A snapshot has been read, so `book` is what the exchange had.
    known: bool,
    /// Until when the messages are read, and the message that is being read.
    at: TsNs,
    message: Option<u64>,
}

impl BookReader {
    pub fn open(catalog: &Catalog, venue: Venue, day: UtcDay, symbol: &Symbol) -> Result<Self, StoreError> {
        let stream = StreamKey::new(venue, Channel::Depth, symbol.clone());
        let gaps = catalog.gaps(venue, day)?.unwrap_or_default();
        Ok(BookReader {
            catalog: catalog.clone(),
            venue,
            day,
            symbol: symbol.clone(),
            gaps: gaps.into_iter().filter(|gap| gap.stream == stream).collect(),
            rows: catalog.rows::<LevelRow>(venue, day, symbol)?.peekable(),
            book: Book::default(),
            known: false,
            at: TsNs(i64::MIN),
            message: None,
        })
    }

    /// The book after everything that was received up to `at`. `None` inside a gap, and before the first book of
    /// the day. Going back to an earlier time reads the day again.
    pub fn at(&mut self, at: TsNs) -> Result<Option<&Book>, StoreError> {
        if at < self.at {
            *self = BookReader::open(&self.catalog, self.venue, self.day, &self.symbol)?;
        }
        self.at = at;
        while let Some(row) = self.rows.next_if(|row| row.as_ref().map_or(true, |row| row.ts_recv <= at)) {
            let row = row?;
            let is_snapshot = row.flags.has(Flags::SNAPSHOT);
            if is_snapshot && self.message != Some(row.arrival_index) {
                self.book = Book::default();
                self.known = true;
            }
            self.message = Some(row.arrival_index);
            if !self.known {
                continue;
            }
            let side = if row.is_bid { &mut self.book.bids } else { &mut self.book.asks };
            if row.level.qty.0 == 0 {
                side.remove(&row.level.price);
            } else {
                side.insert(row.level.price, row.level.qty);
            }
        }
        let in_gap = self.gaps.iter().any(|gap| gap.from < at && at < gap.to);
        Ok((self.known && !in_gap).then_some(&self.book))
    }
}
