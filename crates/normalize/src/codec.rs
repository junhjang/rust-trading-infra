use std::fmt;
use std::ops::Range;
use tp_schema::{
    Bar, Channel, Fixed, FixedError, InstrumentSnapshot, Price, Qty, Rate, Record, StreamKey, Symbol, Trade,
    TsNs, Venue,
};

/// Position of a message in its stream. The codec knows what the exchange's numbers mean.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Position {
    /// Numbers increase by one. This message covers `first..=last`.
    Contiguous { first: u64, last: u64 },
    /// Numbers only increase. A jump does not tell whether anything is missing.
    ///
    /// A lower number that arrives late is dropped. That is right for messages that replace the one before, such
    /// as quotes. Do not use it for trades whose numbers skip: they would be lost without a trace.
    Increasing(u64),
    /// A message about the order book that holds every change after `prev` up to `last`.
    After { prev: u64, last: u64 },
}

impl Position {
    /// The first and the last number that the message covers.
    pub(crate) fn ids(self) -> (u64, u64) {
        match self {
            Position::Contiguous { first, last } => (first, last),
            Position::Increasing(id) => (id, id),
            Position::After { prev, last } => (prev, last),
        }
    }

    pub(crate) fn is_contiguous(self) -> bool {
        matches!(self, Position::Contiguous { .. })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decoded {
    pub record: Record,
    pub position: Position,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DecodeError {
    NotJson(String),
    /// A message kind we do not know. New messages added by the exchange end up here.
    UnknownKind(String),
    /// A known kind with an unexpected form.
    Malformed {
        kind: &'static str,
        detail: String,
    },
    /// A quote with one side of the book empty. It is no unreadable message: from now on, until the next quote,
    /// there is no valid quote.
    EmptySide {
        stream: StreamKey,
        update_id: u64,
        ts_event: Option<TsNs>,
    },
    /// The exchange rejected a request.
    Rejected(String),
    /// The quantity is a number of contracts, and nothing said how large one contract is.
    UnknownContractSize(Symbol),
}

impl DecodeError {
    pub(crate) fn number(kind: &'static str, field: &'static str) -> impl Fn(FixedError) -> DecodeError {
        move |e| DecodeError::Malformed { kind, detail: format!("{field}: {e}") }
    }

    /// What went wrong, without anything that the message contained. There are only a few of these.
    pub fn problem(&self) -> String {
        match self {
            DecodeError::NotJson(_) => "not JSON".into(),
            DecodeError::UnknownKind(_) => "unknown message kind".into(),
            DecodeError::Malformed { kind, .. } => format!("malformed {kind}"),
            DecodeError::EmptySide { .. } => "one side of the quote is empty".into(),
            DecodeError::Rejected(_) => "rejected by the exchange".into(),
            DecodeError::UnknownContractSize(_) => "unknown contract size".into(),
        }
    }
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DecodeError::NotJson(detail) => write!(f, "not JSON: {detail}"),
            DecodeError::UnknownKind(kind) => write!(f, "unknown message kind '{kind}'"),
            DecodeError::Malformed { kind, detail } => write!(f, "malformed {kind}: {detail}"),
            DecodeError::EmptySide { stream, .. } => {
                write!(f, "one side of the quote of {} is empty", stream.symbol)
            }
            DecodeError::Rejected(detail) => write!(f, "rejected by the exchange: {detail}"),
            DecodeError::UnknownContractSize(symbol) => write!(f, "unknown contract size of {symbol}"),
        }
    }
}

impl std::error::Error for DecodeError {}

/// What an exchange says to a subscribe message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Subscription {
    /// This stream is subscribed.
    Confirmed(StreamKey),
    /// The exchange refuses at least one stream, and this is its message.
    Refused(String),
}

/// One REST request. `cost` is the request weight documented by the exchange.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestRequest {
    pub path: String,
    pub cost: u32,
}

/// The time range covered by the response. A missing bar inside it means "no trades". Outside it, "unknown".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Coverage {
    pub from: TsNs,
    pub to: TsNs,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfficialBars {
    pub symbol: Symbol,
    pub coverage: Coverage,
    pub bars: Vec<Bar>,
}

/// A funding rate that the exchange settled. `mark` is the mark price at that time, if the response has it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settled {
    pub time: TsNs,
    pub rate: Rate,
    pub mark: Option<Price>,
}

pub type InstrumentResult = Result<InstrumentSnapshot, DecodeError>;

/// Knows the message format of one exchange. Implement this trait to add market data from a new exchange.
pub trait VenueCodec: Send + Sync {
    fn venue(&self) -> Venue;

    /// Requests for the contract sizes of these symbols. Messages from before the answers can be read only if the
    /// sizes are known already. Empty if the exchange sends quantities in coins.
    fn contract_requests(&self, _symbols: &[Symbol]) -> Vec<RestRequest> {
        Vec::new()
    }

    /// Decodes the response to a contract request: the coins in one contract of each symbol. Responses to
    /// other requests give nothing.
    fn decode_contracts(&self, _request: &str, _payload: &[u8]) -> Result<Vec<(Symbol, Qty)>, DecodeError> {
        Ok(Vec::new())
    }

    /// Whether this exchange sends the quantities of this symbol as a number of contracts.
    fn counts_contracts(&self, _symbol: &Symbol) -> bool {
        false
    }

    /// Requests for the whole order book of these symbols. Empty if the exchange sends it over the connection.
    fn book_requests(&self, _symbols: &[Symbol]) -> Vec<RestRequest> {
        Vec::new()
    }

    /// Decodes the response to a book request into one message with the whole book. `None` for responses to other
    /// requests.
    fn decode_book(
        &self,
        _request: &str,
        _payload: &[u8],
        _ts_recv: TsNs,
    ) -> Result<Option<Decoded>, DecodeError> {
        Ok(None)
    }

    /// The message that asks for a sign of life, and the answer to it. `None` if the exchange uses WebSocket
    /// ping frames.
    fn heartbeat(&self) -> Option<(&'static str, &'static str)> {
        None
    }

    /// Whether this message announces that the exchange is about to close the connection.
    fn closing_soon(&self, _payload: &[u8]) -> bool {
        false
    }

    /// Whether this symbol is a perpetual future, the only kind that has a funding rate.
    fn is_perpetual(&self, _symbol: &Symbol) -> bool {
        false
    }

    /// The streams of a perpetual with its mark price and funding rate. Empty if the exchange sends none.
    fn mark_channels(&self) -> &'static [Channel] {
        &[]
    }

    /// The stream that has the funding rate of a perpetual.
    fn rate_channel(&self) -> Channel {
        Channel::Marks
    }

    /// The table in which the messages of this kind end up, if it is one that a source can be without: marks, funding
    /// and depth.
    fn kind_table(&self, _kind: &str) -> Option<&'static str> {
        None
    }

    /// Subscribe messages to send right after connecting.
    fn subscribe(&self, streams: &[StreamKey]) -> Vec<String>;

    /// Reads the answer to a subscribe message. `None` for all other messages, and for a confirmation that does
    /// not name a stream. After a refusal, all streams of the connection without a confirmation count as refused.
    fn subscription(&self, payload: &[u8]) -> Option<Subscription>;

    /// Decodes one WebSocket message. Quantities stay as the exchange sends them. Messages without records, such
    /// as subscribe responses, add nothing and return `Ok`.
    fn decode_ws(&self, payload: &[u8], ts_recv: TsNs, out: &mut Vec<Decoded>) -> Result<(), DecodeError>;

    /// Name of the message kind. Schema change detection compares the key structure per kind. `None` for
    /// messages that tell nothing about the market, such as subscribe responses.
    fn kind(&self, message: &serde_json::Value) -> Option<String>;

    /// How long after a trade it can still be requested.
    fn trade_history_ns(&self) -> i64;

    /// Requests for the trades with these IDs.
    fn trade_requests(&self, symbol: &Symbol, ids: Range<u64>) -> Vec<RestRequest>;

    /// Decodes the response to a trade request. Quantities stay as the exchange sends them. Responses to other
    /// requests give nothing.
    fn decode_trades(&self, request: &str, payload: &[u8], ts_recv: TsNs) -> Result<Vec<Trade>, DecodeError>;

    /// Requests for the current rules of these symbols, such as the tick size.
    fn instrument_requests(&self, symbols: &[Symbol]) -> Vec<RestRequest>;

    /// Decodes the response to an instrument request, symbol by symbol. It can contain symbols that nobody
    /// asked for, readable or not. Responses to other requests give nothing.
    fn decode_instruments(
        &self,
        request: &str,
        payload: &[u8],
        ts_recv: TsNs,
    ) -> Result<Vec<(Symbol, InstrumentResult)>, DecodeError>;

    /// Requests that fetch the funding rates that the exchange settled in `[from, to)`. None for a symbol that is
    /// not a perpetual.
    fn funding_requests(&self, _symbol: &Symbol, _from: TsNs, _to: TsNs) -> Vec<RestRequest> {
        Vec::new()
    }

    /// The symbol and the time range that a request for funding rates asks for.
    fn funding_range(&self, request: &str) -> Result<(Symbol, Coverage), DecodeError> {
        Err(DecodeError::UnknownKind(request.into()))
    }

    /// Decodes a response with settled funding rates, oldest first.
    fn decode_funding(&self, _request: &str, _payload: &[u8]) -> Result<Vec<Settled>, DecodeError> {
        Ok(Vec::new())
    }

    /// Requests that fetch the official 1-minute bars of `[from, to)`.
    fn bar_requests(&self, symbol: &Symbol, from: TsNs, to: TsNs) -> Vec<RestRequest>;

    /// The symbol and the time range that a request for official bars asks for.
    fn bar_range(&self, request: &str) -> Result<(Symbol, Coverage), DecodeError>;

    /// Decodes a response with official 1-minute bars. The symbol and the range come from the request string,
    /// because the response does not contain them.
    fn decode_bars(&self, request: &str, payload: &[u8], ts_recv: TsNs) -> Result<OfficialBars, DecodeError>;
}

pub fn codec_for(venue: Venue) -> &'static dyn VenueCodec {
    match venue {
        Venue::BinanceUsdm => &crate::binance_usdm::BinanceUsdm,
        Venue::Okx => &crate::okx::Okx,
    }
}

pub(crate) fn fixed<const S: u32>(
    text: &str,
    kind: &'static str,
    field: &'static str,
) -> Result<Fixed<S>, DecodeError> {
    Fixed::parse(text).map_err(DecodeError::number(kind, field))
}

/// Value of a query parameter in a request string such as `…?symbol=BTCUSDT&limit=1000`.
pub(crate) fn query<'a>(request: &'a str, name: &str) -> Result<&'a str, DecodeError> {
    let query = request.split_once('?').map_or("", |(_, q)| q);
    let found = query.split('&').filter_map(|pair| pair.split_once('=')).find(|(k, _)| *k == name);
    found.map(|(_, v)| v).ok_or_else(|| DecodeError::Malformed {
        kind: "request",
        detail: format!("request '{request}' has no {name}"),
    })
}

pub(crate) fn query_number(request: &str, name: &str) -> Result<i64, DecodeError> {
    query(request, name)?.parse().map_err(|e| DecodeError::Malformed {
        kind: "request",
        detail: format!("{name} in request '{request}': {e}"),
    })
}
