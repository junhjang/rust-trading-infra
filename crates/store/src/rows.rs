use crate::manifest::Dataset;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use std::sync::Arc;
use tp_schema::table::{BARS_1M, FUNDING, INSTRUMENTS, MARKS, QUOTES, TRADES, TRADES_BACKFILL};
use tp_schema::*;

/// A row of a stored table. [`TableSpec`] defines the column order, this only provides the values.
pub trait Row: Sized {
    const TABLE: &'static TableSpec;
    /// The manifest that lists the files of this table.
    const DATASET: Dataset;

    fn symbol(&self) -> &Symbol;
    /// In the order of the table's `sort_key`.
    fn sort_key(&self) -> (i64, i64);
    /// The manifest has this time of the first and last row of a file.
    fn time(&self) -> Option<TsNs>;
    fn columns(rows: &[Self]) -> Vec<ArrayRef>;
    fn read(batch: &RecordBatch, venue: Venue) -> Result<Vec<Self>, String>;
}

/// A received row and its position among the day's records. The position orders rows
/// received in the same nanosecond.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Arrived<T> {
    pub arrival_index: u64,
    pub row: T,
}

pub(crate) fn ints(values: impl Iterator<Item = i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(values))
}

pub(crate) fn nullable_ints(values: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(Int64Array::from_iter(values))
}

pub(crate) fn small_ints(values: impl Iterator<Item = i32>) -> ArrayRef {
    Arc::new(Int32Array::from_iter_values(values))
}

pub(crate) fn texts<'a>(values: impl Iterator<Item = &'a str>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(values))
}

/// Reads columns by name and type. If one does not match, the error says what is wrong.
pub(crate) struct Columns<'a>(pub(crate) &'a RecordBatch);

impl<'a> Columns<'a> {
    pub(crate) fn get(&self, name: &str) -> Result<&'a dyn Array, String> {
        self.0.column_by_name(name).map(AsRef::as_ref).ok_or_else(|| format!("missing column '{name}'"))
    }

    pub(crate) fn int(&self, name: &str) -> Result<&'a Int64Array, String> {
        self.get(name)?.as_primitive_opt::<Int64Type>().ok_or_else(|| format!("column '{name}' is not Int64"))
    }

    pub(crate) fn small_int(&self, name: &str) -> Result<&'a Int32Array, String> {
        self.get(name)?.as_primitive_opt::<Int32Type>().ok_or_else(|| format!("column '{name}' is not Int32"))
    }

    pub(crate) fn text(&self, name: &str) -> Result<&'a StringArray, String> {
        self.get(name)?.as_string_opt::<i32>().ok_or_else(|| format!("column '{name}' is not a string"))
    }
}

/// A file has one symbol, so the name is created once.
pub(crate) fn one_symbol(column: &StringArray) -> Option<Symbol> {
    (!column.is_empty()).then(|| column.value(0).into())
}

pub(crate) fn optional(column: &Int64Array, i: usize) -> Option<i64> {
    column.is_valid(i).then(|| column.value(i))
}

const fn side_text(side: Side) -> &'static str {
    match side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    }
}

fn read_side(text: &str) -> Result<Side, String> {
    match text {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        other => Err(format!("aggressor '{other}'")),
    }
}

impl Row for Arrived<Trade> {
    const TABLE: &'static TableSpec = &TRADES;
    const DATASET: Dataset = Dataset::Market;

    fn symbol(&self) -> &Symbol {
        &self.row.symbol
    }

    fn sort_key(&self) -> (i64, i64) {
        (self.row.ts_recv.0, self.arrival_index as i64)
    }

    fn time(&self) -> Option<TsNs> {
        Some(self.row.ts_recv)
    }

    fn columns(rows: &[Self]) -> Vec<ArrayRef> {
        vec![
            ints(rows.iter().map(|r| r.row.ts_recv.0)),
            nullable_ints(rows.iter().map(|r| r.row.ts_event.map(|t| t.0))),
            texts(rows.iter().map(|r| r.row.symbol.as_str())),
            ints(rows.iter().map(|r| r.row.first_trade_id as i64)),
            ints(rows.iter().map(|r| r.row.trade_id as i64)),
            ints(rows.iter().map(|r| r.row.price.0)),
            ints(rows.iter().map(|r| r.row.qty.0)),
            texts(rows.iter().map(|r| side_text(r.row.aggressor))),
            small_ints(rows.iter().map(|r| i32::from(r.row.flags.0))),
            ints(rows.iter().map(|r| r.arrival_index as i64)),
        ]
    }

    fn read(batch: &RecordBatch, venue: Venue) -> Result<Vec<Self>, String> {
        let c = Columns(batch);
        let (ts_recv, ts_event, ids) = (c.int("ts_recv")?, c.int("ts_event")?, c.int("trade_id")?);
        let firsts = c.int("first_trade_id")?;
        let (price, qty, arrival) = (c.int("price")?, c.int("qty")?, c.int("arrival_index")?);
        let (side, flags) = (c.text("aggressor")?, c.small_int("flags")?);
        let Some(symbol) = one_symbol(c.text("symbol")?) else { return Ok(Vec::new()) };
        (0..batch.num_rows())
            .map(|i| {
                let row = Trade {
                    venue,
                    symbol: symbol.clone(),
                    ts_event: optional(ts_event, i).map(TsNs),
                    ts_recv: TsNs(ts_recv.value(i)),
                    first_trade_id: firsts.value(i) as u64,
                    trade_id: ids.value(i) as u64,
                    price: Fixed(price.value(i)),
                    qty: Fixed(qty.value(i)),
                    aggressor: read_side(side.value(i))?,
                    flags: Flags(flags.value(i) as u8),
                };
                Ok(Arrived { arrival_index: arrival.value(i) as u64, row })
            })
            .collect()
    }
}

/// A trade that was missing and requested again. `ts_recv` is when the response came, long after the trade.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Backfilled(pub Trade);

impl Row for Backfilled {
    const TABLE: &'static TableSpec = &TRADES_BACKFILL;
    const DATASET: Dataset = Dataset::Backfill;

    fn symbol(&self) -> &Symbol {
        &self.0.symbol
    }

    fn sort_key(&self) -> (i64, i64) {
        (self.0.trade_id as i64, 0)
    }

    fn time(&self) -> Option<TsNs> {
        self.0.ts_event
    }

    fn columns(rows: &[Self]) -> Vec<ArrayRef> {
        vec![
            ints(rows.iter().map(|r| r.0.ts_recv.0)),
            ints(rows.iter().map(|r| r.0.ts_event.unwrap_or(r.0.ts_recv).0)),
            texts(rows.iter().map(|r| r.0.symbol.as_str())),
            ints(rows.iter().map(|r| r.0.first_trade_id as i64)),
            ints(rows.iter().map(|r| r.0.trade_id as i64)),
            ints(rows.iter().map(|r| r.0.price.0)),
            ints(rows.iter().map(|r| r.0.qty.0)),
            texts(rows.iter().map(|r| side_text(r.0.aggressor))),
        ]
    }

    fn read(batch: &RecordBatch, venue: Venue) -> Result<Vec<Self>, String> {
        let c = Columns(batch);
        let (ts_recv, ts_event, ids) = (c.int("ts_recv")?, c.int("ts_event")?, c.int("trade_id")?);
        let firsts = c.int("first_trade_id")?;
        let (price, qty, side) = (c.int("price")?, c.int("qty")?, c.text("aggressor")?);
        let Some(symbol) = one_symbol(c.text("symbol")?) else { return Ok(Vec::new()) };
        let row = |i: usize| {
            Ok(Backfilled(Trade {
                venue,
                symbol: symbol.clone(),
                ts_event: Some(TsNs(ts_event.value(i))),
                ts_recv: TsNs(ts_recv.value(i)),
                first_trade_id: firsts.value(i) as u64,
                trade_id: ids.value(i) as u64,
                price: Fixed(price.value(i)),
                qty: Fixed(qty.value(i)),
                aggressor: read_side(side.value(i))?,
                flags: Flags::NONE,
            }))
        };
        (0..batch.num_rows()).map(row).collect()
    }
}

impl Row for Arrived<Quote> {
    const TABLE: &'static TableSpec = &QUOTES;
    const DATASET: Dataset = Dataset::Market;

    fn symbol(&self) -> &Symbol {
        &self.row.symbol
    }

    fn sort_key(&self) -> (i64, i64) {
        (self.row.ts_recv.0, self.arrival_index as i64)
    }

    fn time(&self) -> Option<TsNs> {
        Some(self.row.ts_recv)
    }

    fn columns(rows: &[Self]) -> Vec<ArrayRef> {
        vec![
            ints(rows.iter().map(|r| r.row.ts_recv.0)),
            nullable_ints(rows.iter().map(|r| r.row.ts_event.map(|t| t.0))),
            texts(rows.iter().map(|r| r.row.symbol.as_str())),
            ints(rows.iter().map(|r| r.row.update_id as i64)),
            ints(rows.iter().map(|r| r.row.bid_price.0)),
            ints(rows.iter().map(|r| r.row.bid_qty.0)),
            ints(rows.iter().map(|r| r.row.ask_price.0)),
            ints(rows.iter().map(|r| r.row.ask_qty.0)),
            small_ints(rows.iter().map(|r| i32::from(r.row.flags.0))),
            ints(rows.iter().map(|r| r.arrival_index as i64)),
        ]
    }

    fn read(batch: &RecordBatch, venue: Venue) -> Result<Vec<Self>, String> {
        let c = Columns(batch);
        let (ts_recv, ts_event, ids) = (c.int("ts_recv")?, c.int("ts_event")?, c.int("update_id")?);
        let (bid_price, bid_qty) = (c.int("bid_price")?, c.int("bid_qty")?);
        let (ask_price, ask_qty) = (c.int("ask_price")?, c.int("ask_qty")?);
        let (flags, arrival) = (c.small_int("flags")?, c.int("arrival_index")?);
        let Some(symbol) = one_symbol(c.text("symbol")?) else { return Ok(Vec::new()) };
        let row = |i: usize| Quote {
            venue,
            symbol: symbol.clone(),
            ts_event: optional(ts_event, i).map(TsNs),
            ts_recv: TsNs(ts_recv.value(i)),
            update_id: ids.value(i) as u64,
            bid_price: Fixed(bid_price.value(i)),
            bid_qty: Fixed(bid_qty.value(i)),
            ask_price: Fixed(ask_price.value(i)),
            ask_qty: Fixed(ask_qty.value(i)),
            flags: Flags(flags.value(i) as u8),
        };
        let rows = 0..batch.num_rows();
        Ok(rows.map(|i| Arrived { arrival_index: arrival.value(i) as u64, row: row(i) }).collect())
    }
}

impl Row for Bar {
    const TABLE: &'static TableSpec = &BARS_1M;
    const DATASET: Dataset = Dataset::Bars;

    fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    fn sort_key(&self) -> (i64, i64) {
        // Same as the string order ("official" < "own"), so that other tools sorting by this column agree.
        (self.ts_open.0, i64::from(self.source == BarSource::Own))
    }

    fn time(&self) -> Option<TsNs> {
        Some(self.ts_open)
    }

    fn columns(rows: &[Self]) -> Vec<ArrayRef> {
        vec![
            ints(rows.iter().map(|b| b.ts_open.0)),
            ints(rows.iter().map(|b| b.ts_recv.0)),
            texts(rows.iter().map(|b| b.symbol.as_str())),
            texts(rows.iter().map(|b| b.source.as_str())),
            ints(rows.iter().map(|b| b.open.0)),
            ints(rows.iter().map(|b| b.high.0)),
            ints(rows.iter().map(|b| b.low.0)),
            ints(rows.iter().map(|b| b.close.0)),
            ints(rows.iter().map(|b| b.volume.0)),
        ]
    }

    fn read(batch: &RecordBatch, venue: Venue) -> Result<Vec<Self>, String> {
        let c = Columns(batch);
        let (ts_open, ts_recv, source) = (c.int("ts_open")?, c.int("ts_recv")?, c.text("source")?);
        let (open, high, low) = (c.int("open")?, c.int("high")?, c.int("low")?);
        let (close, volume) = (c.int("close")?, c.int("volume")?);
        let Some(symbol) = one_symbol(c.text("symbol")?) else { return Ok(Vec::new()) };
        (0..batch.num_rows())
            .map(|i| {
                let source = match source.value(i) {
                    "own" => BarSource::Own,
                    "official" => BarSource::Official,
                    other => return Err(format!("source '{other}'")),
                };
                Ok(Bar {
                    venue,
                    symbol: symbol.clone(),
                    ts_open: TsNs(ts_open.value(i)),
                    ts_recv: TsNs(ts_recv.value(i)),
                    source,
                    open: Fixed(open.value(i)),
                    high: Fixed(high.value(i)),
                    low: Fixed(low.value(i)),
                    close: Fixed(close.value(i)),
                    volume: Fixed(volume.value(i)),
                })
            })
            .collect()
    }
}

impl Row for InstrumentSnapshot {
    const TABLE: &'static TableSpec = &INSTRUMENTS;
    const DATASET: Dataset = Dataset::Reference;

    fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    fn sort_key(&self) -> (i64, i64) {
        (self.ts_recv.0, 0)
    }

    fn time(&self) -> Option<TsNs> {
        Some(self.ts_recv)
    }

    fn columns(rows: &[Self]) -> Vec<ArrayRef> {
        vec![
            ints(rows.iter().map(|r| r.ts_recv.0)),
            texts(rows.iter().map(|r| r.symbol.as_str())),
            texts(rows.iter().map(|r| r.status.as_str())),
            ints(rows.iter().map(|r| r.tick.0)),
            ints(rows.iter().map(|r| r.lot.0)),
            nullable_ints(rows.iter().map(|r| r.min_notional.map(|n| n.0))),
            nullable_ints(rows.iter().map(|r| r.contract_size.map(|n| n.0))),
        ]
    }

    fn read(batch: &RecordBatch, venue: Venue) -> Result<Vec<Self>, String> {
        let c = Columns(batch);
        let (ts_recv, status) = (c.int("ts_recv")?, c.text("status")?);
        let (tick, lot) = (c.int("tick")?, c.int("lot")?);
        let (min_notional, contract_size) = (c.int("min_notional")?, c.int("contract_size")?);
        let Some(symbol) = one_symbol(c.text("symbol")?) else { return Ok(Vec::new()) };
        let row = |i: usize| InstrumentSnapshot {
            ts_recv: TsNs(ts_recv.value(i)),
            venue,
            symbol: symbol.clone(),
            status: status.value(i).into(),
            tick: Fixed(tick.value(i)),
            lot: Fixed(lot.value(i)),
            min_notional: optional(min_notional, i).map(Fixed),
            contract_size: optional(contract_size, i).map(Fixed),
        };
        Ok((0..batch.num_rows()).map(row).collect())
    }
}

fn read_stream(text: &str) -> Result<Channel, String> {
    match text {
        "marks" => Ok(Channel::Marks),
        "funding" => Ok(Channel::Funding),
        other => Err(format!("stream '{other}'")),
    }
}

impl Row for Arrived<Mark> {
    const TABLE: &'static TableSpec = &MARKS;
    const DATASET: Dataset = Dataset::Market;

    fn symbol(&self) -> &Symbol {
        &self.row.symbol
    }

    fn sort_key(&self) -> (i64, i64) {
        (self.row.ts_recv.0, self.arrival_index as i64)
    }

    fn time(&self) -> Option<TsNs> {
        Some(self.row.ts_recv)
    }

    fn columns(rows: &[Self]) -> Vec<ArrayRef> {
        vec![
            ints(rows.iter().map(|r| r.row.ts_recv.0)),
            nullable_ints(rows.iter().map(|r| r.row.ts_event.map(|t| t.0))),
            texts(rows.iter().map(|r| r.row.symbol.as_str())),
            texts(rows.iter().map(|r| r.row.channel.as_str())),
            nullable_ints(rows.iter().map(|r| r.row.mark_price.map(|p| p.0))),
            nullable_ints(rows.iter().map(|r| r.row.index_price.map(|p| p.0))),
            nullable_ints(rows.iter().map(|r| r.row.funding_rate.map(|p| p.0))),
            nullable_ints(rows.iter().map(|r| r.row.funding_time.map(|t| t.0))),
            small_ints(rows.iter().map(|r| i32::from(r.row.flags.0))),
            ints(rows.iter().map(|r| r.arrival_index as i64)),
        ]
    }

    fn read(batch: &RecordBatch, venue: Venue) -> Result<Vec<Self>, String> {
        let c = Columns(batch);
        let (ts_recv, ts_event, stream) = (c.int("ts_recv")?, c.int("ts_event")?, c.text("stream")?);
        let (mark_price, index_price) = (c.int("mark_price")?, c.int("index_price")?);
        let (rate, time) = (c.int("funding_rate")?, c.int("funding_time")?);
        let (flags, arrival) = (c.small_int("flags")?, c.int("arrival_index")?);
        let Some(symbol) = one_symbol(c.text("symbol")?) else { return Ok(Vec::new()) };
        (0..batch.num_rows())
            .map(|i| {
                let row = Mark {
                    venue,
                    symbol: symbol.clone(),
                    channel: read_stream(stream.value(i))?,
                    ts_event: optional(ts_event, i).map(TsNs),
                    ts_recv: TsNs(ts_recv.value(i)),
                    mark_price: optional(mark_price, i).map(Fixed),
                    index_price: optional(index_price, i).map(Fixed),
                    funding_rate: optional(rate, i).map(Fixed),
                    funding_time: optional(time, i).map(TsNs),
                    flags: Flags(flags.value(i) as u8),
                };
                Ok(Arrived { arrival_index: arrival.value(i) as u64, row })
            })
            .collect()
    }
}

impl Row for Settlement {
    const TABLE: &'static TableSpec = &FUNDING;
    const DATASET: Dataset = Dataset::Funding;

    fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    fn sort_key(&self) -> (i64, i64) {
        // Same as the string order ("official" < "stream").
        (self.funding_time.0, i64::from(self.source == SettlementSource::Stream))
    }

    fn time(&self) -> Option<TsNs> {
        Some(self.funding_time)
    }

    fn columns(rows: &[Self]) -> Vec<ArrayRef> {
        vec![
            ints(rows.iter().map(|r| r.funding_time.0)),
            ints(rows.iter().map(|r| r.ts_recv.0)),
            texts(rows.iter().map(|r| r.symbol.as_str())),
            texts(rows.iter().map(|r| r.source.as_str())),
            ints(rows.iter().map(|r| r.rate.0)),
            nullable_ints(rows.iter().map(|r| r.mark_price.map(|p| p.0))),
        ]
    }

    fn read(batch: &RecordBatch, venue: Venue) -> Result<Vec<Self>, String> {
        let c = Columns(batch);
        let (time, ts_recv, source) = (c.int("funding_time")?, c.int("ts_recv")?, c.text("source")?);
        let (rate, mark_price) = (c.int("rate")?, c.int("mark_price")?);
        let Some(symbol) = one_symbol(c.text("symbol")?) else { return Ok(Vec::new()) };
        (0..batch.num_rows())
            .map(|i| {
                let source = match source.value(i) {
                    "official" => SettlementSource::Official,
                    "stream" => SettlementSource::Stream,
                    other => return Err(format!("source '{other}'")),
                };
                Ok(Settlement {
                    venue,
                    symbol: symbol.clone(),
                    funding_time: TsNs(time.value(i)),
                    ts_recv: TsNs(ts_recv.value(i)),
                    source,
                    rate: Fixed(rate.value(i)),
                    mark_price: optional(mark_price, i).map(Fixed),
                })
            })
            .collect()
    }
}
