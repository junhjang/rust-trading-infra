//! OKX: the public `trades`, `bbo-tbt`, `mark-price` and `funding-rate` channels, `/api/v5/market/history-candles`,
//! `/api/v5/market/history-trades`, `/api/v5/public/funding-rate-history` and `/api/v5/public/instruments`.
//!
//! OKX counts derivatives in contracts, and the coins in one contract differ by symbol.

use crate::codec::*;
use serde::Deserialize;
use serde_json::Value;
use std::ops::Range;
use tp_schema::*;

pub struct Okx;

/// Maximum number of bars per history-candles request.
const BARS_PER_REQUEST: i64 = 100;
const FUNDING: &str = "/api/v5/public/funding-rate-history";
const INSTRUMENTS: &str = "/api/v5/public/instruments";
const TRADES: &str = "/api/v5/market/history-trades";
const TRADES_PER_REQUEST: u64 = 100;
/// Events that tell nothing about the market.
const CONTROL: [&str; 4] = ["subscribe", "unsubscribe", "channel-conn-count", "notice"];
/// Code of the notice that OKX sends 60 seconds before it closes a connection. After other notices, the
/// connection stays open.
const CLOSING: &str = "64008";
/// Documented as "the last 3 months".
const TRADES_KEPT_NS: i64 = 89 * time::NS_PER_DAY;

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow, default)]
    event: Option<&'a str>,
    #[serde(borrow, default)]
    arg: Option<Arg<'a>>,
    #[serde(borrow, default)]
    action: Option<&'a str>,
}

#[derive(Deserialize)]
struct Notice<'a> {
    event: &'a str,
    code: &'a str,
}

#[derive(Deserialize)]
struct Arg<'a> {
    channel: &'a str,
    #[serde(borrow, default, rename = "instId")]
    inst_id: Option<&'a str>,
}

#[derive(Deserialize)]
struct Push<T> {
    data: Vec<T>,
}

#[derive(Deserialize)]
struct TradeRow<'a> {
    #[serde(rename = "instId")]
    inst_id: &'a str,
    #[serde(rename = "tradeId")]
    trade_id: &'a str,
    px: &'a str,
    sz: &'a str,
    side: &'a str,
    ts: &'a str,
    /// Number of trades aggregated into this entry. 1 if absent.
    #[serde(borrow, default)]
    count: Option<&'a str>,
}

#[derive(Deserialize)]
struct BboRow<'a> {
    #[serde(borrow)]
    asks: Vec<Vec<&'a str>>,
    #[serde(borrow)]
    bids: Vec<Vec<&'a str>>,
    ts: &'a str,
    #[serde(rename = "seqId")]
    seq_id: u64,
}

#[derive(Deserialize)]
struct MarkRow<'a> {
    #[serde(rename = "markPx")]
    mark_price: &'a str,
    ts: &'a str,
}

/// The rate that will be charged, and when.
#[derive(Deserialize)]
struct FundingRow<'a> {
    #[serde(rename = "fundingRate")]
    rate: &'a str,
    #[serde(rename = "fundingTime")]
    time: &'a str,
    ts: &'a str,
}

/// Row of the funding rate history. `fundingRate` is the forecast, `realizedRate` what was charged.
#[derive(Deserialize)]
struct SettledRow<'a> {
    #[serde(rename = "realizedRate")]
    rate: &'a str,
    #[serde(rename = "fundingTime")]
    time: &'a str,
}

#[derive(Deserialize)]
struct BookRow<'a> {
    #[serde(borrow)]
    asks: Vec<Vec<&'a str>>,
    #[serde(borrow)]
    bids: Vec<Vec<&'a str>>,
    ts: &'a str,
    #[serde(rename = "seqId")]
    seq_id: u64,
    /// -1 in the first message after subscribing.
    #[serde(rename = "prevSeqId")]
    prev_seq_id: i64,
}

#[derive(Deserialize)]
struct Answer<T> {
    code: String,
    #[serde(default)]
    msg: String,
    #[serde(default = "Vec::new")]
    data: Vec<T>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InstrumentRow {
    inst_id: String,
    ct_type: String,
    /// Coins per contract, before `ct_mult`.
    ct_val: String,
    ct_mult: String,
    tick_sz: String,
    /// In contracts. In coins for spot.
    lot_sz: String,
    state: String,
}

impl VenueCodec for Okx {
    fn venue(&self) -> Venue {
        Venue::Okx
    }

    fn contract_requests(&self, symbols: &[Symbol]) -> Vec<RestRequest> {
        let in_contracts: Vec<Symbol> =
            symbols.iter().filter(|s| self.counts_contracts(s)).cloned().collect();
        self.instrument_requests(&in_contracts)
    }

    fn decode_contracts(&self, request: &str, payload: &[u8]) -> Result<Vec<(Symbol, Qty)>, DecodeError> {
        let mut sizes = Vec::new();
        // Only the sizes are used, so the time does not matter.
        for (symbol, instrument) in self.decode_instruments(request, payload, TsNs(0))? {
            sizes.extend(instrument?.contract_size.map(|size| (symbol, size)));
        }
        Ok(sizes)
    }

    /// Spot symbols are `BASE-QUOTE`. Derivatives have more parts.
    fn counts_contracts(&self, symbol: &Symbol) -> bool {
        symbol.as_str().split('-').count() > 2
    }

    fn is_perpetual(&self, symbol: &Symbol) -> bool {
        symbol.as_str().ends_with("-SWAP")
    }

    fn mark_channels(&self) -> &'static [Channel] {
        &[Channel::Marks, Channel::Funding]
    }

    fn rate_channel(&self) -> Channel {
        Channel::Funding
    }

    fn kind_table(&self, kind: &str) -> Option<&'static str> {
        match kind {
            "mark-price" | "funding-rate" => Some("marks"),
            "books" => Some("depth"),
            _ => None,
        }
    }

    fn heartbeat(&self) -> Option<(&'static str, &'static str)> {
        Some(("ping", "pong"))
    }

    fn closing_soon(&self, payload: &[u8]) -> bool {
        serde_json::from_slice::<Notice>(payload).is_ok_and(|n| n.event == "notice" && n.code == CLOSING)
    }

    fn subscribe(&self, streams: &[StreamKey]) -> Vec<String> {
        let args: Vec<Value> = streams
            .iter()
            .map(|s| {
                let channel = match s.channel {
                    Channel::Trades => "trades",
                    Channel::Quotes => "bbo-tbt",
                    Channel::Marks => "mark-price",
                    Channel::Funding => "funding-rate",
                    Channel::Depth => "books",
                };
                serde_json::json!({"channel": channel, "instId": s.symbol.as_str()})
            })
            .collect();
        vec![serde_json::json!({"op": "subscribe", "args": args}).to_string()]
    }

    fn subscription(&self, payload: &[u8]) -> Option<Subscription> {
        let Envelope { event, arg, .. } = serde_json::from_slice(payload).ok()?;
        match event? {
            "error" => Some(Subscription::Refused(String::from_utf8_lossy(payload).into())),
            "subscribe" => {
                let Arg { channel, inst_id } = arg?;
                let channel = match channel {
                    "trades" => Channel::Trades,
                    "bbo-tbt" => Channel::Quotes,
                    "mark-price" => Channel::Marks,
                    "funding-rate" => Channel::Funding,
                    "books" => Channel::Depth,
                    _ => return None,
                };
                Some(Subscription::Confirmed(StreamKey::new(Venue::Okx, channel, inst_id?)))
            }
            _ => None,
        }
    }

    fn decode_ws(&self, payload: &[u8], ts_recv: TsNs, out: &mut Vec<Decoded>) -> Result<(), DecodeError> {
        let envelope: Envelope =
            serde_json::from_slice(payload).map_err(|e| DecodeError::NotJson(e.to_string()))?;
        match envelope.event {
            Some("error") => return Err(DecodeError::Rejected(String::from_utf8_lossy(payload).into())),
            Some(event) if CONTROL.contains(&event) => return Ok(()),
            Some(other) => return Err(DecodeError::UnknownKind(other.into())),
            None => {}
        }
        let Some(arg) = envelope.arg else { return Err(DecodeError::UnknownKind("(no arg)".into())) };
        match arg.channel {
            "trades" => trades(payload, ts_recv, out),
            "bbo-tbt" => bbo(payload, arg.inst_id, ts_recv, out),
            "mark-price" => marks(payload, arg.inst_id, ts_recv, out),
            "funding-rate" => funding_rates(payload, arg.inst_id, ts_recv, out),
            "books" => books(payload, arg.inst_id, envelope.action == Some("snapshot"), ts_recv, out),
            other => Err(DecodeError::UnknownKind(other.into())),
        }
    }

    fn kind(&self, message: &Value) -> Option<String> {
        let channel = message.get("arg").and_then(|a| a.get("channel")).and_then(Value::as_str);
        match message.get("event").and_then(Value::as_str) {
            Some(event) if CONTROL.contains(&event) => None,
            Some(event) => Some(format!("event:{event}")),
            None => Some(channel.unwrap_or("unknown").into()),
        }
    }

    fn trade_history_ns(&self) -> i64 {
        TRADES_KEPT_NS
    }

    fn trade_requests(&self, symbol: &Symbol, ids: Range<u64>) -> Vec<RestRequest> {
        let request = |from: u64| {
            let limit = (ids.end - from).min(TRADES_PER_REQUEST);
            // `after` returns the trades before this ID, the newest first.
            let path = format!("{TRADES}?instId={symbol}&type=1&after={}&limit={limit}", from + limit);
            RestRequest { path, cost: 1 }
        };
        ids.clone().step_by(TRADES_PER_REQUEST as usize).map(request).collect()
    }

    fn decode_trades(&self, request: &str, payload: &[u8], ts_recv: TsNs) -> Result<Vec<Trade>, DecodeError> {
        const KIND: &str = "history-trades";
        if !request.starts_with(TRADES) {
            return Ok(Vec::new());
        }
        let rows = answer::<TradeRow>(payload, KIND)?;
        rows.iter().map(|row| row.trade(KIND, ts_recv)).collect()
    }

    fn instrument_requests(&self, symbols: &[Symbol]) -> Vec<RestRequest> {
        let request = |symbol: &Symbol| {
            let kind = if !self.counts_contracts(symbol) {
                "SPOT"
            } else if symbol.as_str().ends_with("-SWAP") {
                "SWAP"
            } else {
                "FUTURES"
            };
            RestRequest { path: format!("{INSTRUMENTS}?instType={kind}&instId={symbol}"), cost: 1 }
        };
        symbols.iter().map(request).collect()
    }

    fn decode_instruments(
        &self,
        request: &str,
        payload: &[u8],
        ts_recv: TsNs,
    ) -> Result<Vec<(Symbol, InstrumentResult)>, DecodeError> {
        const KIND: &str = "instruments";
        if !request.starts_with(INSTRUMENTS) {
            return Ok(Vec::new());
        }
        let instrument = |row: InstrumentRow| -> InstrumentResult {
            let malformed = |what: &str| DecodeError::Malformed {
                kind: KIND,
                detail: format!("{}: {what}", row.inst_id),
            };
            let mut lot: Qty = fixed(&row.lot_sz, KIND, "lotSz")?;
            // Spot has no contract type.
            let contract_size = match row.ct_type.as_str() {
                "" => None,
                "linear" => {
                    let value: Qty = fixed(&row.ct_val, KIND, "ctVal")?;
                    let size = value.times(fixed(&row.ct_mult, KIND, "ctMult")?).filter(|size| size.0 > 0);
                    let size = size.ok_or_else(|| malformed("contract size"))?;
                    lot = lot.times(size).ok_or_else(|| malformed("lot size"))?;
                    Some(size)
                }
                other => return Err(malformed(&format!("contract type '{other}'"))),
            };
            Ok(InstrumentSnapshot {
                ts_recv,
                venue: Venue::Okx,
                tick: fixed(&row.tick_sz, KIND, "tickSz")?,
                lot,
                min_notional: None,
                contract_size,
                symbol: row.inst_id.into(),
                status: row.state,
            })
        };
        let rows = answer::<InstrumentRow>(payload, KIND)?;
        Ok(rows.into_iter().map(|row| (row.inst_id.as_str().into(), instrument(row))).collect())
    }

    fn funding_requests(&self, symbol: &Symbol, from: TsNs, to: TsNs) -> Vec<RestRequest> {
        if !self.is_perpetual(symbol) {
            return Vec::new();
        }
        // Both before and after are exclusive. The default of 100 records is more than a day has.
        let path = format!("{FUNDING}?instId={symbol}&before={}&after={}", from.ms() - 1, to.ms());
        vec![RestRequest { path, cost: 1 }]
    }

    fn funding_range(&self, request: &str) -> Result<(Symbol, Coverage), DecodeError> {
        let from = TsNs::from_ms(query_number(request, "before")? + 1);
        let to = TsNs::from_ms(query_number(request, "after")?);
        Ok((query(request, "instId")?.into(), Coverage { from, to }))
    }

    fn decode_funding(&self, request: &str, payload: &[u8]) -> Result<Vec<Settled>, DecodeError> {
        const KIND: &str = "funding-rate-history";
        if !request.starts_with(FUNDING) {
            return Ok(Vec::new());
        }
        let mut settled = Vec::new();
        for row in answer::<SettledRow>(payload, KIND)? {
            let time = TsNs::from_ms(integer(row.time, KIND, "fundingTime")?);
            settled.push(Settled { time, rate: fixed(row.rate, KIND, "realizedRate")?, mark: None });
        }
        // This exchange returns the newest first.
        settled.sort_by_key(|s| s.time);
        Ok(settled)
    }

    fn bar_requests(&self, symbol: &Symbol, from: TsNs, to: TsNs) -> Vec<RestRequest> {
        let step = BARS_PER_REQUEST * time::NS_PER_MINUTE;
        let mut requests = Vec::new();
        let mut start = from.minute();
        while start < to {
            let end = TsNs((start.0 + step).min(to.0));
            // Both before and after are exclusive.
            let path = format!(
                "/api/v5/market/history-candles?instId={symbol}&bar=1m&before={}&after={}&limit={BARS_PER_REQUEST}",
                start.ms() - 1,
                end.ms()
            );
            requests.push(RestRequest { path, cost: 1 });
            start = end;
        }
        requests
    }

    fn bar_range(&self, request: &str) -> Result<(Symbol, Coverage), DecodeError> {
        let from = TsNs::from_ms(query_number(request, "before")? + 1);
        let to = TsNs::from_ms(query_number(request, "after")?);
        Ok((query(request, "instId")?.into(), Coverage { from, to }))
    }

    fn decode_bars(&self, request: &str, payload: &[u8], ts_recv: TsNs) -> Result<OfficialBars, DecodeError> {
        const KIND: &str = "history-candles";
        let malformed = |detail: String| DecodeError::Malformed { kind: KIND, detail };
        let (symbol, Coverage { from, mut to }) = self.bar_range(request)?;
        let rows = answer::<Vec<String>>(payload, KIND)?;
        let mut bars = Vec::with_capacity(rows.len());
        for row in &rows {
            let [ts, open, high, low, close, vol, vol_ccy, _, confirm] = row.as_slice() else {
                return Err(malformed(format!("{} columns instead of 9", row.len())));
            };
            // For derivatives `vol` is in contracts and `volCcy` in coins. For spot `vol` is in coins.
            let volume = if self.counts_contracts(&symbol) { vol_ccy } else { vol };
            let ts_open = TsNs::from_ms(ts.parse().map_err(|e| malformed(format!("ts '{ts}': {e}")))?);
            if confirm != "1" {
                to = to.min(ts_open);
                continue;
            }
            bars.push(Bar {
                venue: Venue::Okx,
                symbol: symbol.clone(),
                ts_open,
                ts_recv,
                source: BarSource::Official,
                open: fixed(open, KIND, "o")?,
                high: fixed(high, KIND, "h")?,
                low: fixed(low, KIND, "l")?,
                close: fixed(close, KIND, "c")?,
                volume: fixed(volume, KIND, "volume")?,
            });
        }
        bars.retain(|b| b.volume.0 != 0);
        // This exchange returns the newest bar first.
        bars.sort_by_key(|b| b.ts_open);
        Ok(OfficialBars { symbol, coverage: Coverage { from, to }, bars })
    }
}

impl TradeRow<'_> {
    fn trade(&self, kind: &'static str, ts_recv: TsNs) -> Result<Trade, DecodeError> {
        let aggressor = match self.side {
            "buy" => Side::Buy,
            "sell" => Side::Sell,
            other => return Err(DecodeError::Malformed { kind, detail: format!("side '{other}'") }),
        };
        let last: u64 = integer(self.trade_id, kind, "tradeId")?;
        let count: u64 = self.count.map_or(Ok(1), |c| integer(c, kind, "count"))?;
        // tradeId is the last number of the trades combined in this row.
        let first = last.saturating_add(1).checked_sub(count).filter(|first| (1..=last).contains(first));
        let malformed =
            || DecodeError::Malformed { kind, detail: format!("count '{count}' with tradeId '{last}'") };
        Ok(Trade {
            venue: Venue::Okx,
            symbol: self.inst_id.into(),
            ts_event: Some(TsNs::from_ms(integer(self.ts, kind, "ts")?)),
            ts_recv,
            first_trade_id: first.ok_or_else(malformed)?,
            trade_id: last,
            price: fixed(self.px, kind, "px")?,
            qty: fixed(self.sz, kind, "sz")?,
            aggressor,
            flags: Flags::NONE,
        })
    }
}

fn trades(payload: &[u8], ts_recv: TsNs, out: &mut Vec<Decoded>) -> Result<(), DecodeError> {
    const KIND: &str = "trades";
    let push: Push<TradeRow> = parse(payload, KIND)?;
    for row in push.data {
        let trade = row.trade(KIND, ts_recv)?;
        out.push(Decoded {
            // If the next row does not start with the number after these, trades are missing.
            position: Position::Contiguous { first: trade.first_trade_id, last: trade.trade_id },
            record: Record::Trade(trade),
        });
    }
    Ok(())
}

fn bbo(
    payload: &[u8],
    inst_id: Option<&str>,
    ts_recv: TsNs,
    out: &mut Vec<Decoded>,
) -> Result<(), DecodeError> {
    const KIND: &str = "bbo-tbt";
    let malformed = |detail: &str| DecodeError::Malformed { kind: KIND, detail: detail.into() };
    let symbol = Symbol::from(inst_id.ok_or_else(|| malformed("missing arg.instId"))?);
    let push: Push<BboRow> = parse(payload, KIND)?;
    for row in push.data {
        let (Some([bid_price, bid_qty, ..]), Some([ask_price, ask_qty, ..])) =
            (row.bids.first().map(Vec::as_slice), row.asks.first().map(Vec::as_slice))
        else {
            let stream = StreamKey::new(Venue::Okx, Channel::Quotes, symbol.as_str());
            let ts_event = row.ts.parse().ok().map(TsNs::from_ms);
            return Err(DecodeError::EmptySide { stream, update_id: row.seq_id, ts_event });
        };
        out.push(Decoded {
            position: Position::Increasing(row.seq_id),
            record: Record::Quote(Quote {
                venue: Venue::Okx,
                symbol: symbol.clone(),
                ts_event: Some(TsNs::from_ms(integer(row.ts, KIND, "ts")?)),
                ts_recv,
                update_id: row.seq_id,
                bid_price: fixed(bid_price, KIND, "bids[0]")?,
                bid_qty: fixed(bid_qty, KIND, "bids[0]")?,
                ask_price: fixed(ask_price, KIND, "asks[0]")?,
                ask_qty: fixed(ask_qty, KIND, "asks[0]")?,
                flags: Flags::NONE,
            }),
        });
    }
    Ok(())
}

fn marks(
    payload: &[u8],
    inst_id: Option<&str>,
    ts_recv: TsNs,
    out: &mut Vec<Decoded>,
) -> Result<(), DecodeError> {
    const KIND: &str = "mark-price";
    let symbol = Symbol::from(inst_id.ok_or_else(|| missing_inst_id(KIND))?);
    let push: Push<MarkRow> = parse(payload, KIND)?;
    for row in push.data {
        let ms: i64 = integer(row.ts, KIND, "ts")?;
        out.push(Decoded {
            position: Position::Increasing(ms as u64),
            record: Record::Mark(Mark {
                venue: Venue::Okx,
                symbol: symbol.clone(),
                channel: Channel::Marks,
                ts_event: Some(TsNs::from_ms(ms)),
                ts_recv,
                mark_price: Some(fixed(row.mark_price, KIND, "markPx")?),
                index_price: None,
                funding_rate: None,
                funding_time: None,
                flags: Flags::NONE,
            }),
        });
    }
    Ok(())
}

/// One message of `books`: the whole book, or the levels that changed.
fn books(
    payload: &[u8],
    inst_id: Option<&str>,
    is_snapshot: bool,
    ts_recv: TsNs,
    out: &mut Vec<Decoded>,
) -> Result<(), DecodeError> {
    const KIND: &str = "books";
    let malformed = |detail: &str| DecodeError::Malformed { kind: KIND, detail: detail.into() };
    let symbol = Symbol::from(inst_id.ok_or_else(|| malformed("missing arg.instId"))?);
    let push: Push<BookRow> = parse(payload, KIND)?;
    for row in push.data {
        // A level is [price, contracts, "0", number of orders].
        let levels = |rows: &[Vec<&str>]| -> Result<Vec<Level>, DecodeError> {
            let level = |row: &Vec<&str>| match row.as_slice() {
                [price, qty, ..] => {
                    Ok(Level { price: fixed(price, KIND, "price")?, qty: fixed(qty, KIND, "sz")? })
                }
                _ => Err(malformed("a level has fewer than two numbers")),
            };
            rows.iter().map(level).collect()
        };
        let prev = u64::try_from(row.prev_seq_id).unwrap_or(0);
        out.push(Decoded {
            position: Position::After { prev, last: row.seq_id },
            record: Record::Depth(Depth {
                venue: Venue::Okx,
                symbol: symbol.clone(),
                ts_event: Some(TsNs::from_ms(integer(row.ts, KIND, "ts")?)),
                ts_recv,
                update_id: row.seq_id,
                bids: levels(&row.bids)?,
                asks: levels(&row.asks)?,
                flags: if is_snapshot { Flags::SNAPSHOT } else { Flags::NONE },
            }),
        });
    }
    Ok(())
}

fn funding_rates(
    payload: &[u8],
    inst_id: Option<&str>,
    ts_recv: TsNs,
    out: &mut Vec<Decoded>,
) -> Result<(), DecodeError> {
    const KIND: &str = "funding-rate";
    let symbol = Symbol::from(inst_id.ok_or_else(|| missing_inst_id(KIND))?);
    let push: Push<FundingRow> = parse(payload, KIND)?;
    for row in push.data {
        let ms: i64 = integer(row.ts, KIND, "ts")?;
        out.push(Decoded {
            position: Position::Increasing(ms as u64),
            record: Record::Mark(Mark {
                venue: Venue::Okx,
                symbol: symbol.clone(),
                channel: Channel::Funding,
                ts_event: Some(TsNs::from_ms(ms)),
                ts_recv,
                mark_price: None,
                index_price: None,
                funding_rate: Some(fixed(row.rate, KIND, "fundingRate")?),
                funding_time: Some(TsNs::from_ms(integer(row.time, KIND, "fundingTime")?)),
                flags: Flags::NONE,
            }),
        });
    }
    Ok(())
}

fn missing_inst_id(kind: &'static str) -> DecodeError {
    DecodeError::Malformed { kind, detail: "missing arg.instId".into() }
}

/// The rows of a REST response.
fn answer<'a, T: Deserialize<'a>>(payload: &'a [u8], kind: &'static str) -> Result<Vec<T>, DecodeError> {
    let answer: Answer<T> = parse(payload, kind)?;
    if answer.code != "0" {
        return Err(DecodeError::Rejected(format!("{} {}", answer.code, answer.msg)));
    }
    Ok(answer.data)
}

fn parse<'a, T: Deserialize<'a>>(payload: &'a [u8], kind: &'static str) -> Result<T, DecodeError> {
    serde_json::from_slice(payload).map_err(|e| DecodeError::Malformed { kind, detail: e.to_string() })
}

fn integer<T: std::str::FromStr<Err: std::fmt::Display>>(
    text: &str,
    kind: &'static str,
    field: &'static str,
) -> Result<T, DecodeError> {
    text.parse().map_err(|e| DecodeError::Malformed { kind, detail: format!("{field} '{text}': {e}") })
}
