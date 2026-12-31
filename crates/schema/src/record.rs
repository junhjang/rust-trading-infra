//! Normalized records. Messages that differ between exchanges take one form here.

use crate::book::Depth;
use crate::fixed::{Fixed, Price, Qty, Rate};
use crate::money::Money;
use crate::order::Instrument;
use crate::time::TsNs;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Venue {
    BinanceUsdm,
    Okx,
}

impl Venue {
    pub const ALL: [Venue; 2] = [Venue::BinanceUsdm, Venue::Okx];

    pub const fn as_str(self) -> &'static str {
        match self {
            Venue::BinanceUsdm => "binance_usdm",
            Venue::Okx => "okx",
        }
    }
}

impl fmt::Display for Venue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The symbol exactly as the exchange writes it. Reference counted, so cloning is cheap.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub struct Symbol(Arc<str>);

impl Symbol {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for Symbol {
    fn from(text: &str) -> Self {
        Symbol(text.into())
    }
}

impl From<String> for Symbol {
    fn from(text: String) -> Self {
        Symbol(text.into())
    }
}

impl From<Symbol> for String {
    fn from(symbol: Symbol) -> Self {
        symbol.0.as_ref().into()
    }
}

impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Channel {
    Trades,
    Quotes,
    /// Mark price of a perpetual. On Binance also its index price and funding rate.
    Marks,
    /// Funding rate of a perpetual, where it is a stream of its own.
    Funding,
    /// The levels of the order book.
    Depth,
}

impl Channel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Channel::Trades => "trades",
            Channel::Quotes => "quotes",
            Channel::Marks => "marks",
            Channel::Funding => "funding",
            Channel::Depth => "depth",
        }
    }

    /// The table that its rows are stored in.
    pub const fn table(self) -> &'static str {
        match self {
            Channel::Funding => "marks",
            other => other.as_str(),
        }
    }
}

/// The unit for subscriptions, sequence numbers and gaps.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StreamKey {
    pub venue: Venue,
    pub channel: Channel,
    pub symbol: Symbol,
}

impl StreamKey {
    pub fn new(venue: Venue, channel: Channel, symbol: impl Into<Symbol>) -> Self {
        StreamKey { venue, channel, symbol: symbol.into() }
    }
}

impl fmt::Display for StreamKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}", self.venue, self.channel.as_str(), self.symbol)
    }
}

/// The side of the aggressor (taker).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Buy,
    Sell,
}

/// Flags on each row. Bits may be added, but the meaning of existing bits never changes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Flags(pub u8);

impl Flags {
    pub const NONE: Flags = Flags(0);
    /// First row after this stream was broken. Do not compute across it from the previous row.
    ///
    /// Trades that were skipped while a connection was up are only found a little later, and then a later row has
    /// the flag. The gap records tell where they are missing.
    pub const FIRST_AFTER_GAP: Flags = Flags(1);
    /// The row holds a whole order book and replaces what was known, instead of changing it.
    pub const SNAPSHOT: Flags = Flags(2);

    pub const fn has(self, bit: Flags) -> bool {
        self.0 & bit.0 == bit.0
    }

    #[must_use]
    pub const fn with(self, bit: Flags) -> Flags {
        Flags(self.0 | bit.0)
    }
}

/// One trade.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Trade {
    pub venue: Venue,
    pub symbol: Symbol,
    /// Event time from the exchange. `None` if the exchange does not send one. Never filled
    /// with the receive time.
    pub ts_event: Option<TsNs>,
    /// When the collector received it.
    pub ts_recv: TsNs,
    /// First trade the row combines. Equal to `trade_id` unless the exchange combines several trades.
    pub first_trade_id: u64,
    /// Last trade the row combines.
    pub trade_id: u64,
    pub price: Price,
    pub qty: Qty,
    pub aggressor: Side,
    pub flags: Flags,
}

/// Best bid and best ask.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Quote {
    pub venue: Venue,
    pub symbol: Symbol,
    pub ts_event: Option<TsNs>,
    pub ts_recv: TsNs,
    pub update_id: u64,
    pub bid_price: Price,
    pub bid_qty: Qty,
    pub ask_price: Price,
    pub ask_qty: Qty,
    pub flags: Flags,
}

/// Mark price and funding rate of a perpetual, as far as the message contained them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mark {
    pub venue: Venue,
    pub symbol: Symbol,
    /// The stream it arrived on.
    pub channel: Channel,
    pub ts_event: Option<TsNs>,
    pub ts_recv: TsNs,
    pub mark_price: Option<Price>,
    pub index_price: Option<Price>,
    /// What will be charged at `funding_time`, as far as the exchange knows now.
    pub funding_rate: Option<Rate>,
    pub funding_time: Option<TsNs>,
    pub flags: Flags,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarSource {
    /// Built from the trades we collected.
    Own,
    /// Provided by the exchange.
    Official,
}

impl BarSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            BarSource::Own => "own",
            BarSource::Official => "official",
        }
    }
}

/// A 1-minute bar. Minutes without trades have no bar.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bar {
    pub venue: Venue,
    pub symbol: Symbol,
    pub ts_open: TsNs,
    /// When this bar became known: receive time of its last trade for own bars, of the
    /// response for official bars.
    pub ts_recv: TsNs,
    pub source: BarSource,
    pub open: Price,
    pub high: Price,
    pub low: Price,
    pub close: Price,
    pub volume: Qty,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SettlementSource {
    /// The rate that the exchange settled, from its funding history.
    Official,
    /// The last rate received before the funding time.
    Stream,
}

impl SettlementSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            SettlementSource::Official => "official",
            SettlementSource::Stream => "stream",
        }
    }
}

/// The funding rate of one funding time, once as the exchange settled it and once as it was last streamed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Settlement {
    pub venue: Venue,
    pub symbol: Symbol,
    pub funding_time: TsNs,
    /// When all of this row was known: receive time of the response, or of the later one of the streamed messages with its
    /// rate and its mark price.
    pub ts_recv: TsNs,
    pub source: SettlementSource,
    pub rate: Rate,
    /// The mark price at that time, as far as the source has it.
    pub mark_price: Option<Price>,
}

/// The exchange's rules for a symbol, as they were at `ts_recv`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstrumentSnapshot {
    pub ts_recv: TsNs,
    pub venue: Venue,
    pub symbol: Symbol,
    /// Whether it can be traded, in the words of the exchange, such as `TRADING` or `live`.
    pub status: String,
    /// Prices are multiples of this.
    pub tick: Price,
    /// Quantities are multiples of this. In coins, also if the exchange counts contracts.
    pub lot: Qty,
    /// Minimum value of an order. `None` if the exchange does not name one.
    pub min_notional: Option<Price>,
    /// Coins in one contract. `None` if the exchange counts coins.
    pub contract_size: Option<Qty>,
}

impl InstrumentSnapshot {
    /// The rules that the order engine checks.
    pub fn rules(&self) -> Instrument {
        Instrument {
            venue: self.venue,
            symbol: self.symbol.clone(),
            tick: self.tick,
            lot: self.lot,
            min_notional: Money::of(self.min_notional.unwrap_or_default(), Fixed(Qty::ONE)),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "table", rename_all = "snake_case")]
pub enum Record {
    Trade(Trade),
    Quote(Quote),
    Mark(Mark),
    Depth(Depth),
}

impl Record {
    pub fn stream(&self) -> StreamKey {
        match self {
            Record::Trade(t) => StreamKey::new(t.venue, Channel::Trades, t.symbol.clone()),
            Record::Quote(q) => StreamKey::new(q.venue, Channel::Quotes, q.symbol.clone()),
            Record::Mark(m) => StreamKey::new(m.venue, m.channel, m.symbol.clone()),
            Record::Depth(d) => StreamKey::new(d.venue, Channel::Depth, d.symbol.clone()),
        }
    }

    pub fn ts_recv(&self) -> TsNs {
        match self {
            Record::Trade(t) => t.ts_recv,
            Record::Quote(q) => q.ts_recv,
            Record::Mark(m) => m.ts_recv,
            Record::Depth(d) => d.ts_recv,
        }
    }

    pub fn ts_event(&self) -> Option<TsNs> {
        match self {
            Record::Trade(t) => t.ts_event,
            Record::Quote(q) => q.ts_event,
            Record::Mark(m) => m.ts_event,
            Record::Depth(d) => d.ts_event,
        }
    }

    pub fn symbol(&self) -> &Symbol {
        match self {
            Record::Trade(t) => &t.symbol,
            Record::Quote(q) => &q.symbol,
            Record::Mark(m) => &m.symbol,
            Record::Depth(d) => &d.symbol,
        }
    }

    pub fn flags_mut(&mut self) -> &mut Flags {
        match self {
            Record::Trade(t) => &mut t.flags,
            Record::Quote(q) => &mut q.flags,
            Record::Mark(m) => &mut m.flags,
            Record::Depth(d) => &mut d.flags,
        }
    }
}
