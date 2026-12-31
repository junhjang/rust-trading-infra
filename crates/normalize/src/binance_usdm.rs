//! Binance USDⓈ-M futures: the public `aggTrade`, `bookTicker` and `markPrice` streams, `/fapi/v1/klines`,
//! `/fapi/v1/aggTrades`, `/fapi/v1/fundingRate` and `/fapi/v1/exchangeInfo`.

use crate::codec::*;
use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;
use std::ops::Range;
use tp_schema::*;

pub struct BinanceUsdm;

const BARS_PER_REQUEST: i64 = 1000;
/// Documented klines request weight: 5 for a limit of 500 to 1000.
const BARS_REQUEST_COST: u32 = 5;
const FUNDING: &str = "/fapi/v1/fundingRate";
const FUNDING_PER_REQUEST: i64 = 100;
/// Documented as 500 requests in 5 minutes for this and one other endpoint, which is 1/24 of the 2,400 a minute
/// that the weight of all requests may add up to.
const FUNDING_REQUEST_COST: u32 = 24;
const INSTRUMENTS: &str = "/fapi/v1/exchangeInfo";
const TRADES: &str = "/fapi/v1/aggTrades";
const TRADES_PER_REQUEST: u64 = 1000;
const TRADES_REQUEST_COST: u32 = 20;
const BOOK: &str = "/fapi/v1/depth";
const BOOK_LEVELS: u32 = 1000;
/// Documented request weight of a depth request with a limit of 1000.
const BOOK_REQUEST_COST: u32 = 20;
/// Documented as "within the last 48 hours".
const TRADES_KEPT_NS: i64 = 48 * 60 * time::NS_PER_MINUTE;

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow, default)]
    e: Option<&'a str>,
    /// On the `/stream` URL a message arrives as `{"stream": name, "data": message}`.
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
    #[serde(default)]
    id: Option<u64>,
    /// A rejected request: `{"code": 2, "msg": "…", "id": 1}`.
    #[serde(default)]
    code: Option<i64>,
    #[serde(default)]
    error: Option<Value>,
}

#[derive(Deserialize)]
struct AggTrade<'a> {
    s: &'a str,
    a: u64,
    p: &'a str,
    q: &'a str,
    #[serde(rename = "T")]
    trade_ms: i64,
    m: bool,
}

/// Row of a trade history response. The same as [`AggTrade`], but without the symbol.
#[derive(Deserialize)]
struct PastTrade<'a> {
    a: u64,
    p: &'a str,
    q: &'a str,
    #[serde(rename = "T")]
    trade_ms: i64,
    m: bool,
}

#[derive(Deserialize)]
struct BookTicker<'a> {
    u: u64,
    s: &'a str,
    #[serde(rename = "T")]
    transaction_ms: Option<i64>,
    b: &'a str,
    #[serde(rename = "B")]
    bid_qty: &'a str,
    a: &'a str,
    #[serde(rename = "A")]
    ask_qty: &'a str,
}

/// The mark price stream, once a second: the mark and index price, and the rate and time of the next funding.
#[derive(Deserialize)]
struct MarkPrice<'a> {
    #[serde(rename = "E")]
    event_ms: i64,
    s: &'a str,
    p: &'a str,
    i: &'a str,
    r: &'a str,
    #[serde(rename = "T")]
    funding_ms: i64,
}

/// Row of the funding rate history.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SettledRow<'a> {
    funding_rate: &'a str,
    funding_time: i64,
    /// Not in rows from before the exchange added it.
    #[serde(default)]
    mark_price: Option<&'a str>,
}

/// A change of the book: `U` to `u` are the updates in it, `pu` is the last one of the message before.
#[derive(Deserialize)]
struct DepthUpdate<'a> {
    s: &'a str,
    u: u64,
    pu: u64,
    #[serde(rename = "T")]
    transaction_ms: i64,
    #[serde(borrow)]
    b: Vec<[&'a str; 2]>,
    #[serde(borrow)]
    a: Vec<[&'a str; 2]>,
}

#[derive(Deserialize)]
struct BookAnswer<'a> {
    #[serde(rename = "lastUpdateId")]
    last_update_id: u64,
    #[serde(rename = "T")]
    transaction_ms: i64,
    #[serde(borrow)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow)]
    asks: Vec<[&'a str; 2]>,
}

#[derive(Deserialize)]
struct ExchangeInfo {
    symbols: Vec<SymbolRow>,
}

#[derive(Deserialize)]
struct SymbolRow {
    symbol: String,
    status: String,
    filters: Vec<Rule>,
}

/// One of the filters of a symbol.
#[derive(Deserialize)]
#[serde(tag = "filterType", rename_all = "SCREAMING_SNAKE_CASE", rename_all_fields = "camelCase")]
enum Rule {
    PriceFilter {
        tick_size: String,
    },
    LotSize {
        step_size: String,
    },
    MinNotional {
        notional: String,
    },
    #[serde(other)]
    Other,
}

impl VenueCodec for BinanceUsdm {
    fn venue(&self) -> Venue {
        Venue::BinanceUsdm
    }

    /// Symbols of delivery futures have the expiry date after an underscore.
    fn is_perpetual(&self, symbol: &Symbol) -> bool {
        !symbol.as_str().contains('_')
    }

    /// One stream has everything.
    fn mark_channels(&self) -> &'static [Channel] {
        &[Channel::Marks]
    }

    fn kind_table(&self, kind: &str) -> Option<&'static str> {
        match kind {
            "markPriceUpdate" => Some("marks"),
            "depthUpdate" => Some("depth"),
            _ => None,
        }
    }

    fn subscribe(&self, streams: &[StreamKey]) -> Vec<String> {
        let names: Vec<String> = streams
            .iter()
            .map(|s| {
                let suffix = match s.channel {
                    Channel::Trades => "aggTrade",
                    Channel::Quotes => "bookTicker",
                    // One stream for both.
                    Channel::Marks | Channel::Funding => "markPrice@1s",
                    Channel::Depth => "depth@100ms",
                };
                format!("{}@{suffix}", s.symbol.as_str().to_lowercase())
            })
            .collect();
        vec![serde_json::json!({"method": "SUBSCRIBE", "params": names, "id": 1}).to_string()]
    }

    /// Binance confirms or refuses all streams at once.
    fn subscription(&self, payload: &[u8]) -> Option<Subscription> {
        let answer: Envelope = serde_json::from_slice(payload).ok()?;
        let refused = answer.code.is_some() || answer.error.is_some();
        refused.then(|| Subscription::Refused(String::from_utf8_lossy(payload).into()))
    }

    fn decode_ws(&self, payload: &[u8], ts_recv: TsNs, out: &mut Vec<Decoded>) -> Result<(), DecodeError> {
        let envelope: Envelope =
            serde_json::from_slice(payload).map_err(|e| DecodeError::NotJson(e.to_string()))?;
        if envelope.code.is_some() || envelope.error.is_some() {
            return Err(DecodeError::Rejected(String::from_utf8_lossy(payload).into()));
        }
        if let Some(data) = envelope.data {
            return self.decode_ws(data.get().as_bytes(), ts_recv, out);
        }
        match envelope.e {
            Some("aggTrade") => out.push(agg_trade(payload, ts_recv)?),
            Some("bookTicker") => out.push(book_ticker(payload, ts_recv)?),
            Some("markPriceUpdate") => out.push(mark_price(payload, ts_recv)?),
            Some("depthUpdate") => out.push(depth_update(payload, ts_recv)?),
            Some(other) => return Err(DecodeError::UnknownKind(other.into())),
            None if envelope.id.is_some() => {}
            None => return Err(DecodeError::UnknownKind("(no e)".into())),
        }
        Ok(())
    }

    fn book_requests(&self, symbols: &[Symbol]) -> Vec<RestRequest> {
        let request = |symbol: &Symbol| RestRequest {
            path: format!("{BOOK}?symbol={symbol}&limit={BOOK_LEVELS}"),
            cost: BOOK_REQUEST_COST,
        };
        symbols.iter().map(request).collect()
    }

    fn decode_book(
        &self,
        request: &str,
        payload: &[u8],
        ts_recv: TsNs,
    ) -> Result<Option<Decoded>, DecodeError> {
        const KIND: &str = "depth";
        if !request.starts_with(&format!("{BOOK}?")) {
            return Ok(None);
        }
        let symbol = Symbol::from(query(request, "symbol")?);
        let answer: BookAnswer = parse(payload, KIND)?;
        Ok(Some(Decoded {
            position: Position::After { prev: 0, last: answer.last_update_id },
            record: Record::Depth(Depth {
                venue: Venue::BinanceUsdm,
                symbol,
                ts_event: Some(TsNs::from_ms(answer.transaction_ms)),
                ts_recv,
                update_id: answer.last_update_id,
                bids: levels(&answer.bids, KIND)?,
                asks: levels(&answer.asks, KIND)?,
                flags: Flags::SNAPSHOT,
            }),
        }))
    }

    fn kind(&self, message: &Value) -> Option<String> {
        let message = message.get("data").unwrap_or(message);
        match message.get("e").and_then(Value::as_str) {
            Some(kind) => Some(kind.into()),
            None if message.get("id").is_some() => None,
            None => Some("unknown".into()),
        }
    }

    fn trade_history_ns(&self) -> i64 {
        TRADES_KEPT_NS
    }

    fn trade_requests(&self, symbol: &Symbol, ids: Range<u64>) -> Vec<RestRequest> {
        let request = |from: u64| {
            let limit = (ids.end - from).min(TRADES_PER_REQUEST);
            let path = format!("{TRADES}?symbol={symbol}&fromId={from}&limit={limit}");
            RestRequest { path, cost: TRADES_REQUEST_COST }
        };
        ids.clone().step_by(TRADES_PER_REQUEST as usize).map(request).collect()
    }

    fn decode_trades(&self, request: &str, payload: &[u8], ts_recv: TsNs) -> Result<Vec<Trade>, DecodeError> {
        const KIND: &str = "aggTrades";
        if !request.starts_with(TRADES) {
            return Ok(Vec::new());
        }
        let symbol = Symbol::from(query(request, "symbol")?);
        let rows: Vec<PastTrade> = parse(payload, KIND)?;
        let trade = |row: PastTrade| {
            Ok(Trade {
                venue: Venue::BinanceUsdm,
                symbol: symbol.clone(),
                ts_event: Some(TsNs::from_ms(row.trade_ms)),
                ts_recv,
                first_trade_id: row.a,
                trade_id: row.a,
                price: fixed(row.p, KIND, "p")?,
                qty: fixed(row.q, KIND, "q")?,
                aggressor: if row.m { Side::Sell } else { Side::Buy },
                flags: Flags::NONE,
            })
        };
        rows.into_iter().map(trade).collect()
    }

    /// One response has all symbols.
    fn instrument_requests(&self, _symbols: &[Symbol]) -> Vec<RestRequest> {
        vec![RestRequest { path: INSTRUMENTS.into(), cost: 1 }]
    }

    fn decode_instruments(
        &self,
        request: &str,
        payload: &[u8],
        ts_recv: TsNs,
    ) -> Result<Vec<(Symbol, InstrumentResult)>, DecodeError> {
        const KIND: &str = "exchangeInfo";
        if !request.starts_with(INSTRUMENTS) {
            return Ok(Vec::new());
        }
        let instrument = |row: SymbolRow| -> InstrumentResult {
            let (mut tick, mut lot, mut min_notional) = (None, None, None);
            for filter in &row.filters {
                match filter {
                    Rule::PriceFilter { tick_size } => tick = Some(fixed(tick_size, KIND, "tickSize")?),
                    Rule::LotSize { step_size } => lot = Some(fixed(step_size, KIND, "stepSize")?),
                    Rule::MinNotional { notional } => {
                        min_notional = Some(fixed(notional, KIND, "notional")?);
                    }
                    Rule::Other => {}
                }
            }
            let (Some(tick), Some(lot)) = (tick, lot) else {
                let detail = format!("{}: no tick size or no lot size", row.symbol);
                return Err(DecodeError::Malformed { kind: KIND, detail });
            };
            Ok(InstrumentSnapshot {
                ts_recv,
                venue: Venue::BinanceUsdm,
                symbol: row.symbol.into(),
                status: row.status,
                tick,
                lot,
                min_notional,
                contract_size: None,
            })
        };
        let rows = parse::<ExchangeInfo>(payload, KIND)?.symbols;
        Ok(rows.into_iter().map(|row| (row.symbol.as_str().into(), instrument(row))).collect())
    }

    fn funding_requests(&self, symbol: &Symbol, from: TsNs, to: TsNs) -> Vec<RestRequest> {
        if !self.is_perpetual(symbol) {
            return Vec::new();
        }
        // endTime is inclusive.
        let path = format!(
            "{FUNDING}?symbol={symbol}&startTime={}&endTime={}&limit={FUNDING_PER_REQUEST}",
            from.ms(),
            to.ms() - 1
        );
        vec![RestRequest { path, cost: FUNDING_REQUEST_COST }]
    }

    fn funding_range(&self, request: &str) -> Result<(Symbol, Coverage), DecodeError> {
        let from = TsNs::from_ms(query_number(request, "startTime")?);
        let to = TsNs::from_ms(query_number(request, "endTime")? + 1);
        Ok((query(request, "symbol")?.into(), Coverage { from, to }))
    }

    fn decode_funding(&self, request: &str, payload: &[u8]) -> Result<Vec<Settled>, DecodeError> {
        const KIND: &str = "fundingRate";
        if !request.starts_with(FUNDING) {
            return Ok(Vec::new());
        }
        let rows: Vec<SettledRow> = parse(payload, KIND)?;
        let settled = |row: SettledRow| {
            let mark = row.mark_price.filter(|text| !text.is_empty());
            Ok(Settled {
                time: TsNs::from_ms(row.funding_time),
                rate: fixed(row.funding_rate, KIND, "fundingRate")?,
                mark: mark.map(|text| fixed(text, KIND, "markPrice")).transpose()?,
            })
        };
        rows.into_iter().map(settled).collect()
    }

    fn bar_requests(&self, symbol: &Symbol, from: TsNs, to: TsNs) -> Vec<RestRequest> {
        let step = BARS_PER_REQUEST * time::NS_PER_MINUTE;
        let mut requests = Vec::new();
        let mut start = from.minute();
        while start < to {
            let end = TsNs((start.0 + step).min(to.0));
            // endTime is inclusive.
            let path = format!(
                "/fapi/v1/klines?symbol={symbol}&interval=1m&startTime={}&endTime={}&limit={BARS_PER_REQUEST}",
                start.ms(),
                end.ms() - 1
            );
            requests.push(RestRequest { path, cost: BARS_REQUEST_COST });
            start = end;
        }
        requests
    }

    fn bar_range(&self, request: &str) -> Result<(Symbol, Coverage), DecodeError> {
        let from = TsNs::from_ms(query_number(request, "startTime")?);
        let to = TsNs::from_ms(query_number(request, "endTime")? + 1);
        Ok((query(request, "symbol")?.into(), Coverage { from, to }))
    }

    fn decode_bars(&self, request: &str, payload: &[u8], ts_recv: TsNs) -> Result<OfficialBars, DecodeError> {
        const KIND: &str = "klines";
        let (symbol, Coverage { from, mut to }) = self.bar_range(request)?;
        let malformed = |e: serde_json::Error| DecodeError::Malformed { kind: KIND, detail: e.to_string() };
        // [open time, open, high, low, close, volume, close time, quote volume, trade count, …]
        let rows: Vec<Vec<Value>> = serde_json::from_slice(payload).map_err(malformed)?;
        let mut bars = Vec::with_capacity(rows.len());
        for row in &rows {
            let number = |i: usize| row.get(i).and_then(Value::as_i64);
            let text = |i: usize| row.get(i).and_then(Value::as_str).unwrap_or_default();
            let (Some(open_ms), Some(close_ms)) = (number(0), number(6)) else {
                return Err(DecodeError::Malformed {
                    kind: KIND,
                    detail: "missing open or close time".into(),
                });
            };
            // A bar that is still open can change. Do not store it, and end the covered range before it.
            if TsNs::from_ms(close_ms) >= ts_recv {
                to = to.min(TsNs::from_ms(open_ms));
                continue;
            }
            bars.push(Bar {
                venue: Venue::BinanceUsdm,
                symbol: symbol.clone(),
                ts_open: TsNs::from_ms(open_ms),
                ts_recv,
                source: BarSource::Official,
                open: fixed(text(1), KIND, "open")?,
                high: fixed(text(2), KIND, "high")?,
                low: fixed(text(3), KIND, "low")?,
                close: fixed(text(4), KIND, "close")?,
                volume: fixed(text(5), KIND, "volume")?,
            });
        }
        // Drop bars with zero volume (minutes without trades).
        bars.retain(|b| b.volume.0 != 0);
        Ok(OfficialBars { symbol, coverage: Coverage { from, to }, bars })
    }
}

fn agg_trade(payload: &[u8], ts_recv: TsNs) -> Result<Decoded, DecodeError> {
    const KIND: &str = "aggTrade";
    let m: AggTrade = parse(payload, KIND)?;
    Ok(Decoded {
        position: Position::Contiguous { first: m.a, last: m.a },
        record: Record::Trade(Trade {
            venue: Venue::BinanceUsdm,
            symbol: m.s.into(),
            ts_event: Some(TsNs::from_ms(m.trade_ms)),
            ts_recv,
            first_trade_id: m.a,
            trade_id: m.a,
            price: fixed(m.p, KIND, "p")?,
            qty: fixed(m.q, KIND, "q")?,
            // m = whether the buyer was the maker. If so, the aggressor (taker) was the seller.
            aggressor: if m.m { Side::Sell } else { Side::Buy },
            flags: Flags::NONE,
        }),
    })
}

fn book_ticker(payload: &[u8], ts_recv: TsNs) -> Result<Decoded, DecodeError> {
    const KIND: &str = "bookTicker";
    let m: BookTicker = parse(payload, KIND)?;
    Ok(Decoded {
        position: Position::Increasing(m.u),
        record: Record::Quote(Quote {
            venue: Venue::BinanceUsdm,
            symbol: m.s.into(),
            ts_event: m.transaction_ms.map(TsNs::from_ms),
            ts_recv,
            update_id: m.u,
            bid_price: fixed(m.b, KIND, "b")?,
            bid_qty: fixed(m.bid_qty, KIND, "B")?,
            ask_price: fixed(m.a, KIND, "a")?,
            ask_qty: fixed(m.ask_qty, KIND, "A")?,
            flags: Flags::NONE,
        }),
    })
}

fn mark_price(payload: &[u8], ts_recv: TsNs) -> Result<Decoded, DecodeError> {
    const KIND: &str = "markPriceUpdate";
    let m: MarkPrice = parse(payload, KIND)?;
    Ok(Decoded {
        position: Position::Increasing(m.event_ms as u64),
        record: Record::Mark(Mark {
            venue: Venue::BinanceUsdm,
            symbol: m.s.into(),
            channel: Channel::Marks,
            ts_event: Some(TsNs::from_ms(m.event_ms)),
            ts_recv,
            mark_price: Some(fixed(m.p, KIND, "p")?),
            index_price: Some(fixed(m.i, KIND, "i")?),
            funding_rate: Some(fixed(m.r, KIND, "r")?),
            funding_time: Some(TsNs::from_ms(m.funding_ms)),
            flags: Flags::NONE,
        }),
    })
}

fn depth_update(payload: &[u8], ts_recv: TsNs) -> Result<Decoded, DecodeError> {
    const KIND: &str = "depthUpdate";
    let m: DepthUpdate = parse(payload, KIND)?;
    Ok(Decoded {
        position: Position::After { prev: m.pu, last: m.u },
        record: Record::Depth(Depth {
            venue: Venue::BinanceUsdm,
            symbol: m.s.into(),
            ts_event: Some(TsNs::from_ms(m.transaction_ms)),
            ts_recv,
            update_id: m.u,
            bids: levels(&m.b, KIND)?,
            asks: levels(&m.a, KIND)?,
            flags: Flags::NONE,
        }),
    })
}

fn levels(rows: &[[&str; 2]], kind: &'static str) -> Result<Vec<Level>, DecodeError> {
    let level = |[price, qty]: &[&str; 2]| {
        Ok(Level { price: fixed(price, kind, "price")?, qty: fixed(qty, kind, "quantity")? })
    };
    rows.iter().map(level).collect()
}

fn parse<'a, T: Deserialize<'a>>(payload: &'a [u8], kind: &'static str) -> Result<T, DecodeError> {
    serde_json::from_slice(payload).map_err(|e| DecodeError::Malformed { kind, detail: e.to_string() })
}
