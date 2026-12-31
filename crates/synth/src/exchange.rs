use crate::market::{LOT, Market, TruthDepth, TruthMark, TruthQuote, TruthTrade};
use crate::rng::Rng;
use serde_json::Value;
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write;
use std::rc::Rc;
use std::sync::Arc;
use tp_collector::{Clock, Http, HttpResponse, Received, Transport};
use tp_schema::*;

/// OKX closes a connection on which it had nothing to send for this long.
const OKX_IDLE_NS: i64 = 30 * time::NS_PER_S;

/// A clock that jumps straight to the next event. The exchange and the collector share it.
#[derive(Clone, Debug)]
pub struct SimClock(Rc<Cell<i64>>);

impl SimClock {
    pub fn starting_at(ts: TsNs) -> Self {
        SimClock(Rc::new(Cell::new(ts.0)))
    }

    pub fn advance_to(&self, ts: TsNs) {
        self.0.set(self.0.get().max(ts.0));
    }
}

impl Clock for SimClock {
    fn now(&self) -> TsNs {
        TsNs(self.0.get())
    }

    fn sleep_until(&self, until: TsNs) {
        self.advance_to(until);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The exchange drops the connection and refuses new ones until `to`.
    Outage { from: TsNs, to: TsNs },
    /// The connection stays up but nothing arrives. A reconnect fixes it at once.
    Freeze { from: TsNs, to: TsNs },
    /// Only the trades of this symbol are dropped, without any sign.
    DropTrades { symbol: Symbol, from: TsNs, to: TsNs },
    /// On the first connection after `after`, resends the last `count` trades sent before it.
    Resend { after: TsNs, count: usize },
    /// Sends one message that is not in the documentation.
    UnknownMessage { at: TsNs },
    /// The price field of trade messages has a different name from this time on.
    RenamePrice { from: TsNs },
    /// The one message of this symbol that would arrive first at or after `at` is not sent.
    DropDepth { symbol: Symbol, at: TsNs },
    /// OKX starts the numbers of this order book over with the first message of each symbol that arrives at or
    /// after `at`.
    ResetSeq { at: TsNs },
    /// Answers requests for official bars with this status code `times` times, starting at `from`.
    HttpStatus { status: u16, retry_after_s: Option<u32>, times: u32 },
}

/// Something that the exchange sends to every connection that has subscribed to it.
struct Event {
    at: TsNs,
    what: What,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum What {
    /// Index in [`Market::trades`].
    Trade(usize),
    /// Index in [`Market::quotes`].
    Quote(usize),
    /// Index in [`Market::marks`].
    Mark(usize),
    /// Index in [`Market::depths`].
    Depth(usize),
    Unknown,
}

/// What really went over one connection, to compare with what was stored.
#[derive(Clone, Debug, Default)]
pub struct Sent {
    /// When each of [`Market::trades`] arrived for the first time. `None` if it never did.
    pub trades: Vec<Option<TsNs>>,
    /// The same for [`Market::quotes`].
    pub quotes: Vec<Option<TsNs>>,
    /// The same for [`Market::marks`].
    pub marks: Vec<Option<TsNs>>,
    pub resent: u64,
    /// The times in which it was up, in order.
    pub sessions: Vec<Uptime>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Uptime {
    pub from: TsNs,
    pub to: TsNs,
    /// The exchange closed it, not the collector.
    pub cut: bool,
}

/// What comes next on an open connection.
enum Next {
    Pong,
    Answer,
    Closed,
    Event,
}

/// One connection to the exchange, and its REST interface. Several connections to the same market can share a clock:
/// let the one with the earliest [`SimExchange::next_at`] go first.
pub struct SimExchange {
    market: Arc<Market>,
    clock: SimClock,
    faults: Vec<Fault>,
    events: Vec<Event>,
    /// The next event to send.
    cursor: usize,
    opened_at: Option<TsNs>,
    subscribed: BTreeSet<StreamKey>,
    /// When the exchange will close it.
    closes_at: Option<TsNs>,
    last_sent: TsNs,
    pong_at: Option<TsNs>,
    /// Answers and resent messages, with their times.
    answers: VecDeque<(TsNs, Vec<u8>)>,
    resent: Vec<usize>,
    sent: Sent,
    /// Where the delay of each new connection comes from, and the longest possible one.
    delays: Option<(Rng, i64)>,
    /// How much later than in [`Market`] everything arrives.
    delay_ns: i64,
    requests_this_minute: (TsNs, u32),
    /// Where the symbols begin in [`Market::depths`], and the first message of each that restarts the numbers.
    depth_start: BTreeMap<Symbol, usize>,
    resets: Vec<usize>,
    /// How many changes the answer to a request for a book is behind, at most.
    snapshot_lag: Option<(Rng, u64)>,
}

impl SimExchange {
    pub fn new(market: impl Into<Arc<Market>>, clock: SimClock, faults: Vec<Fault>) -> Self {
        let market = market.into();
        let sent = Sent {
            trades: vec![None; market.trades.len()],
            quotes: vec![None; market.quotes.len()],
            marks: vec![None; market.marks.len()],
            ..Default::default()
        };
        let mut depth_start = BTreeMap::new();
        for (i, depth) in market.depths.iter().enumerate() {
            depth_start.entry(depth.symbol.clone()).or_insert(i);
        }
        let resets = faults
            .iter()
            .filter_map(|f| match f {
                Fault::ResetSeq { at } => Some(*at),
                _ => None,
            })
            .flat_map(|at| {
                let first = |symbol: &Symbol| {
                    market.depths.iter().position(|d| d.symbol == *symbol && d.arrives >= at)
                };
                depth_start.keys().filter_map(first).collect::<Vec<_>>()
            })
            .collect();
        SimExchange {
            events: events(&market, &faults),
            market,
            clock,
            faults,
            cursor: 0,
            opened_at: None,
            subscribed: BTreeSet::new(),
            closes_at: None,
            last_sent: TsNs(0),
            pong_at: None,
            answers: VecDeque::new(),
            resent: Vec::new(),
            sent,
            delays: None,
            delay_ns: 0,
            requests_this_minute: (TsNs(0), 0),
            depth_start,
            resets,
            snapshot_lag: None,
        }
    }

    /// Each answer to a request for the whole book is up to `most` changes behind the exchange, and not always the
    /// same number of them. Without this, the answer has everything that was sent.
    pub fn with_snapshot_lag(mut self, seed: u64, most: u64) -> Self {
        self.snapshot_lag = Some((Rng::new(seed), most));
        self
    }

    /// Each new connection has a delay of its own, up to `most_ns`. Of two connections, either one can be faster.
    pub fn with_delays(mut self, seed: u64, most_ns: i64) -> Self {
        self.delays = Some((Rng::new(seed), most_ns));
        self
    }

    pub fn market(&self) -> &Market {
        &self.market
    }

    /// What was sent on this connection until it was closed.
    pub fn into_sent(self) -> Sent {
        self.sent
    }

    /// When the next message or the end of the connection arrives, if the collector does nothing until then.
    pub fn next_at(&mut self) -> Option<TsNs> {
        self.upcoming().map(|(at, _)| at)
    }

    fn upcoming(&mut self) -> Option<(TsNs, Next)> {
        self.opened_at?;
        while self.events.get(self.cursor).is_some_and(|event| !self.wants(event) || self.is_frozen(event.at))
        {
            self.cursor += 1;
        }
        let event = self.events.get(self.cursor).map(|e| e.at.plus_ns(self.delay_ns));
        let idle = (self.market.venue == Venue::Okx).then(|| self.last_sent.plus_ns(OKX_IDLE_NS));
        let closed = self.closes_at.into_iter().chain(idle).min();
        // Of things that arrive at the same time, the first of these goes first.
        let all = [
            (self.pong_at, Next::Pong),
            (self.answers.front().map(|(at, _)| *at), Next::Answer),
            (closed, Next::Closed),
            (event, Next::Event),
        ];
        all.into_iter().filter_map(|(at, next)| Some((at?, next))).min_by_key(|(at, _)| *at)
    }

    fn wants(&self, event: &Event) -> bool {
        let (channel, symbol) = match event.what {
            What::Trade(i) => (Channel::Trades, &self.market.trades[i].symbol),
            What::Quote(i) => (Channel::Quotes, &self.market.quotes[i].symbol),
            What::Mark(i) => (self.market.marks[i].channel, &self.market.marks[i].symbol),
            What::Depth(i) => (Channel::Depth, &self.market.depths[i].symbol),
            What::Unknown => return true,
        };
        self.subscribed.iter().any(|s| s.channel == channel && s.symbol == *symbol)
    }

    fn is_frozen(&self, ts: TsNs) -> bool {
        self.faults.iter().any(
            |f| matches!(f, Fault::Freeze { from, to } if self.opened_at < Some(*from) && *from <= ts && ts < *to),
        )
    }

    fn answer(&mut self, payload: Vec<u8>) {
        let after = self.answers.back().map_or(self.clock.now(), |(at, _)| self.clock.now().max(*at));
        self.answers.push_back((after.plus_ms(1), payload));
    }

    fn resend(&mut self, now: TsNs) {
        for index in 0..self.faults.len() {
            let Fault::Resend { after, count } = self.faults[index] else { continue };
            if after <= now && !self.resent.contains(&index) {
                self.resent.push(index);
                let was_sent = |e: &&Event| match e.what {
                    What::Trade(i) => self.sent.trades[i].is_some_and(|at| at < after),
                    _ => false,
                };
                let last = self.events[..self.cursor].iter().rev().filter(was_sent).take(count);
                let mut last: Vec<_> = last.map(|e| self.message(e)).collect();
                self.sent.resent += last.len() as u64;
                last.reverse();
                last.into_iter().for_each(|payload| self.answer(payload));
            }
        }
    }

    fn message(&self, event: &Event) -> Vec<u8> {
        let renamed =
            || self.faults.iter().any(|f| matches!(f, Fault::RenamePrice { from } if *from <= event.at));
        let message = match event.what {
            What::Trade(i) => trade_message(&self.market, &self.market.trades[i], renamed()),
            What::Quote(i) => quote_message(&self.market, &self.market.quotes[i]),
            What::Mark(i) => mark_message(self.market.venue, &self.market.marks[i]),
            What::Depth(i) => {
                let (prev, id) = self.wire_ids(i);
                depth_message(&self.market, &self.market.depths[i], prev, id)
            }
            What::Unknown => match self.market.venue {
                Venue::BinanceUsdm => r#"{"e":"venueNotice","E":0,"text":"new message type"}"#.into(),
                Venue::Okx => r#"{"event":"new-event","msg":"new message type"}"#.into(),
            },
        };
        message.into_bytes()
    }

    /// The numbers of change `i` and of the one before it, as the exchange writes them.
    fn wire_ids(&self, i: usize) -> (u64, u64) {
        let depth = &self.market.depths[i];
        let Some(&first) = self.resets.iter().find(|r| self.market.depths[**r].symbol == depth.symbol) else {
            return (depth.prev, depth.id);
        };
        let base = self.market.depths[first].id - 1;
        match i.cmp(&first) {
            std::cmp::Ordering::Less => (depth.prev, depth.id),
            std::cmp::Ordering::Equal => (depth.prev, 1),
            std::cmp::Ordering::Greater => (depth.prev - base, depth.id - base),
        }
    }

    /// The book after the first `count` changes of this symbol, as a message that holds all of it, and the number
    /// and time of the last of them.
    fn book_after(&self, symbol: &Symbol, count: usize) -> Option<(u64, TsNs, Book)> {
        let (first_id, changes) = self.market.depth_changes(symbol)?;
        let (id, ts) = match count.checked_sub(1) {
            Some(last) => {
                let start = self.depth_start[symbol];
                (self.wire_ids(start + last).1, changes[last].ts_event)
            }
            None => (first_id, self.market.from),
        };
        let book = self.market.book(symbol, TsNs(ts.0 - 1_000_000 * i64::from(count == 0)))?;
        Some((id, ts, book))
    }

    /// How many changes of this symbol were sent before `now`.
    fn sent_before(&self, symbol: &Symbol, now: TsNs, until_now: bool) -> usize {
        let Some((_, changes)) = self.market.depth_changes(symbol) else { return 0 };
        changes.partition_point(|c| c.arrives < now || (until_now && c.arrives == now))
    }

    fn end(&mut self, cut: bool) {
        if let Some(from) = self.opened_at.take() {
            self.sent.sessions.push(Uptime { from, to: self.clock.now(), cut });
        }
    }
}

impl Transport for SimExchange {
    fn connect(&mut self) -> Result<(), String> {
        let now = self.clock.now().plus_ms(20);
        self.clock.advance_to(now);
        let cuts = self.faults.iter().filter_map(|f| match f {
            Fault::Outage { from, to } if now < *to => Some(*from),
            _ => None,
        });
        self.closes_at = cuts.min();
        if self.closes_at.is_some_and(|from| from <= now) {
            return Err("connection refused".into());
        }
        if let Some((rng, most_ns)) = &mut self.delays {
            self.delay_ns = rng.between(0, *most_ns);
        }
        // Messages sent while disconnected never arrive again.
        self.cursor = self.events.partition_point(|e| e.at < now);
        (self.opened_at, self.last_sent) = (Some(now), now);
        self.answers.clear();
        self.subscribed.clear();
        self.pong_at = None;
        Ok(())
    }

    fn send(&mut self, text: &str) -> Result<(), String> {
        let now = self.clock.now();
        if text == "ping" && self.market.venue == Venue::Okx {
            if !self.is_frozen(now) {
                self.answer(b"pong".to_vec());
            }
            return Ok(());
        }
        let (streams, answers) = subscribe(&self.market, text);
        let books: Vec<Symbol> = streams
            .iter()
            .filter(|s| s.channel == Channel::Depth && !self.subscribed.contains(s))
            .map(|s| s.symbol.clone())
            .collect();
        self.subscribed.extend(streams);
        // What was not wanted before was left out.
        self.cursor = self.cursor.min(self.events.partition_point(|e| e.at < now));
        answers.into_iter().for_each(|answer| self.answer(answer.into_bytes()));
        if self.market.venue == Venue::Okx {
            for symbol in books {
                let count = self.sent_before(&symbol, now, false);
                if let Some((id, ts, book)) = self.book_after(&symbol, count) {
                    self.answer(okx_snapshot(&self.market, &symbol, id, ts, &book).into_bytes());
                }
            }
        }
        self.resend(now);
        Ok(())
    }

    fn ping(&mut self) -> Result<(), String> {
        let now = self.clock.now();
        if !self.is_frozen(now) {
            self.pong_at = Some(now.plus_ms(1));
        }
        Ok(())
    }

    fn receive(&mut self, deadline: TsNs) -> Received {
        let Some((at, next)) = self.upcoming().filter(|(at, _)| *at <= deadline) else {
            self.clock.advance_to(deadline);
            return Received::Nothing;
        };
        self.clock.advance_to(at);
        let now = self.clock.now();
        let payload = match next {
            Next::Pong => {
                self.pong_at = None;
                return Received::Alive;
            }
            Next::Closed => {
                self.end(true);
                return Received::Closed("connection reset by peer".into());
            }
            Next::Answer => self.answers.pop_front().map(|(_, payload)| payload).unwrap_or_default(),
            Next::Event => {
                let event = &self.events[self.cursor];
                let payload = self.message(event);
                match event.what {
                    What::Trade(i) => _ = self.sent.trades[i].get_or_insert(now),
                    What::Quote(i) => _ = self.sent.quotes[i].get_or_insert(now),
                    What::Mark(i) => _ = self.sent.marks[i].get_or_insert(now),
                    What::Depth(_) | What::Unknown => {}
                }
                self.cursor += 1;
                payload
            }
        };
        self.last_sent = now;
        Received::Message(payload)
    }

    fn close(&mut self) {
        self.end(false);
    }
}

impl Http for SimExchange {
    fn get(&mut self, path: &str) -> Result<HttpResponse, String> {
        self.clock.advance_to(self.clock.now().plus_ms(30));
        let now = self.clock.now();
        let (minute, used) = &mut self.requests_this_minute;
        if *minute != now.minute() {
            (*minute, *used) = (now.minute(), 0);
        }
        *used += match self.market.venue {
            Venue::BinanceUsdm if path.contains("aggTrades") || path.contains("/depth") => 20,
            Venue::BinanceUsdm if path.contains("exchangeInfo") => 1,
            Venue::BinanceUsdm if path.contains("fundingRate") => 24,
            Venue::BinanceUsdm => 5,
            Venue::Okx => 1,
        };
        // OKX does not report usage in headers.
        let used_weight = (self.market.venue == Venue::BinanceUsdm).then_some(*used);
        let rules = path.contains("instruments") || path.contains("exchangeInfo");
        for fault in self.faults.iter_mut().filter(|_| !rules) {
            if let Fault::HttpStatus { status, retry_after_s, times } = fault
                && *times > 0
            {
                *times -= 1;
                let (status, retry_after_s) = (*status, *retry_after_s);
                return Ok(HttpResponse { status, used_weight, retry_after_s, body: b"slow down".to_vec() });
            }
        }
        let body = if rules {
            instruments(&self.market, path)?
        } else if path.contains("fundingRate") || path.contains("funding-rate-history") {
            funding_history(&self.market, path, now)?
        } else if path.contains("/fapi/v1/depth") {
            self.binance_book(path, now)?
        } else if path.contains("aggTrades") || path.contains("history-trades") {
            past_trades(&self.market, path, now)?
        } else {
            candles(&self.market, path, now)?
        };
        let body = body.into_bytes();
        Ok(HttpResponse { status: 200, used_weight, retry_after_s: None, body })
    }
}

impl SimExchange {
    /// The answer to a request for the whole book.
    fn binance_book(&mut self, path: &str, now: TsNs) -> Result<String, String> {
        let symbol = Symbol::from(query(path, "symbol")?);
        let lag = self.snapshot_lag.as_mut().map_or(0, |(rng, most)| rng.between(0, *most as i64) as usize);
        let count = self.sent_before(&symbol, now, true).saturating_sub(lag);
        let (id, ts, book) = self.book_after(&symbol, count).ok_or("no such symbol")?;
        let side = |levels: Vec<String>| levels.join(",");
        let bids = side(book.bids.iter().rev().map(|(p, q)| format!(r#"["{p}","{q}"]"#)).collect());
        let asks = side(book.asks.iter().map(|(p, q)| format!(r#"["{p}","{q}"]"#)).collect());
        Ok(format!(
            r#"{{"lastUpdateId":{id},"E":{},"T":{},"bids":[{bids}],"asks":[{asks}]}}"#,
            now.ms(),
            ts.ms()
        ))
    }
}

/// Everything that this connection can get, in the order in which it is sent.
fn events(market: &Market, faults: &[Fault]) -> Vec<Event> {
    let dropped = |t: &TruthTrade| {
        faults.iter().any(|f| {
            matches!(f, Fault::DropTrades { symbol, from, to }
                if *symbol == t.symbol && *from <= t.arrives && t.arrives < *to)
        })
    };
    let trades = market.trades.iter().enumerate().filter(|(_, t)| !dropped(t));
    let trades = trades.map(|(i, t)| Event { at: t.arrives, what: What::Trade(i) });
    let quotes = market.quotes.iter().enumerate().map(|(i, q)| Event { at: q.arrives, what: What::Quote(i) });
    let missing: Vec<usize> = faults
        .iter()
        .filter_map(|fault| match fault {
            Fault::DropDepth { symbol, at } => {
                market.depths.iter().position(|d| d.symbol == *symbol && d.arrives >= *at)
            }
            _ => None,
        })
        .collect();
    let depths = market.depths.iter().enumerate().filter(|(i, _)| !missing.contains(i));
    let depths = depths.map(|(i, d)| Event { at: d.arrives, what: What::Depth(i) });
    let unknown = faults.iter().filter_map(|fault| match fault {
        Fault::UnknownMessage { at } => Some(Event { at: *at, what: What::Unknown }),
        _ => None,
    });
    let marks = market.marks.iter().enumerate().map(|(i, m)| Event { at: m.arrives, what: What::Mark(i) });
    let mut events: Vec<Event> = trades.chain(quotes).chain(marks).chain(depths).chain(unknown).collect();
    // The sort is stable, so events at the same time keep their order.
    events.sort_by_key(|e| e.at);
    events
}

/// Reads a message in the documented format of the exchange. Returns the streams that it subscribes to, and the
/// answers.
fn subscribe(market: &Market, text: &str) -> (Vec<StreamKey>, Vec<String>) {
    let message: Value = serde_json::from_str(text).unwrap_or_default();
    let venue = market.venue;
    let symbol_named =
        |is_it: &dyn Fn(&str) -> bool| market.ticks.keys().find(|s| is_it(s.as_str())).cloned();
    match (venue, message["params"].as_array(), message["args"].as_array()) {
        (Venue::BinanceUsdm, Some(names), _) if message["method"] == "SUBSCRIBE" => {
            let stream = |name: &Value| {
                let (symbol, stream) = name.as_str()?.split_once('@')?;
                let channel = match stream {
                    "aggTrade" => Channel::Trades,
                    "bookTicker" => Channel::Quotes,
                    "markPrice@1s" => Channel::Marks,
                    "depth@100ms" => Channel::Depth,
                    _ => return None,
                };
                Some(StreamKey::new(venue, channel, symbol_named(&|s| s.to_lowercase() == symbol)?))
            };
            // Names that do not exist are confirmed, too.
            let confirmed = format!(r#"{{"result":null,"id":{}}}"#, message["id"]);
            (names.iter().filter_map(stream).collect(), vec![confirmed])
        }
        (Venue::Okx, _, Some(args)) if message["op"] == "subscribe" => {
            let (mut streams, mut answers) = (Vec::new(), Vec::new());
            for arg in args {
                let (channel, symbol) = (arg["channel"].as_str(), arg["instId"].as_str());
                let stream = match channel {
                    Some("trades") => Some(Channel::Trades),
                    Some("bbo-tbt") => Some(Channel::Quotes),
                    Some("mark-price") => Some(Channel::Marks),
                    Some("funding-rate") => Some(Channel::Funding),
                    Some("books") => Some(Channel::Depth),
                    _ => None,
                }
                .zip(symbol_named(&|s| Some(s) == symbol));
                let (channel, symbol) = (channel.unwrap_or_default(), symbol.unwrap_or_default());
                answers.push(if stream.is_some() {
                    format!(
                        r#"{{"event":"subscribe","arg":{{"channel":"{channel}","instId":"{symbol}"}},"connId":"sim"}}"#
                    )
                } else {
                    format!(
                        r#"{{"event":"error","code":"60018","msg":"Wrong URL or channel:{channel},instId:{symbol} doesn't exist. Please use the correct URL, channel and parameters referring to API document.","connId":"sim"}}"#
                    )
                });
                streams.extend(stream.map(|(channel, symbol)| StreamKey::new(venue, channel, symbol)));
            }
            (streams, answers)
        }
        (Venue::BinanceUsdm, ..) => (vec![], vec![r#"{"code":2,"msg":"Invalid request"}"#.into()]),
        (Venue::Okx, ..) => {
            let refused = r#"{"event":"error","code":"60012","msg":"Invalid request","connId":"sim"}"#;
            (vec![], vec![refused.into()])
        }
    }
}

/// A quantity as the exchange sends it, in contracts.
fn contracts(market: &Market, symbol: &Symbol, coins: Qty) -> Qty {
    let one = market.contracts.get(symbol).copied().unwrap_or(Fixed(Qty::ONE));
    Fixed((i128::from(coins.0) * i128::from(Qty::ONE) / i128::from(one.0)) as i64)
}

fn trade_message(market: &Market, t: &TruthTrade, renamed: bool) -> String {
    let (ms, qty) = (t.ts_event.ms(), contracts(market, &t.symbol, t.qty));
    match market.venue {
        Venue::BinanceUsdm => format!(
            r#"{{"e":"aggTrade","E":{ms},"s":"{}","a":{},"{}":"{}","q":"{}","f":{},"l":{},"T":{ms},"m":{}}}"#,
            t.symbol,
            t.last_id,
            if renamed { "price" } else { "p" },
            t.price,
            qty,
            t.first_id,
            t.last_id,
            t.aggressor == Side::Sell
        ),
        Venue::Okx => format!(
            r#"{{"arg":{{"channel":"trades","instId":"{0}"}},"data":[{{"instId":"{0}","tradeId":"{1}","{2}":"{3}","sz":"{4}","side":"{5}","ts":"{ms}","count":"{6}"}}]}}"#,
            t.symbol,
            t.last_id,
            if renamed { "price" } else { "px" },
            t.price,
            qty,
            if t.aggressor == Side::Buy { "buy" } else { "sell" },
            t.last_id - t.first_id + 1
        ),
    }
}

fn quote_message(market: &Market, q: &TruthQuote) -> String {
    let ms = q.ts_event.ms();
    let (bid_qty, ask_qty) =
        (contracts(market, &q.symbol, q.bid_qty), contracts(market, &q.symbol, q.ask_qty));
    match market.venue {
        Venue::BinanceUsdm => format!(
            r#"{{"e":"bookTicker","u":{},"E":{ms},"T":{ms},"s":"{}","b":"{}","B":"{}","a":"{}","A":"{}"}}"#,
            q.update_id, q.symbol, q.bid_price, bid_qty, q.ask_price, ask_qty
        ),
        Venue::Okx => format!(
            r#"{{"arg":{{"channel":"bbo-tbt","instId":"{}"}},"data":[{{"asks":[["{}","{}","0","1"]],"bids":[["{}","{}","0","1"]],"ts":"{ms}","seqId":{}}}]}}"#,
            q.symbol, q.ask_price, ask_qty, q.bid_price, bid_qty, q.update_id
        ),
    }
}

fn mark_message(venue: Venue, m: &TruthMark) -> String {
    let (ms, mark) = (m.ts_event.ms(), m.mark.unwrap_or_default());
    match (venue, m.channel) {
        (Venue::BinanceUsdm, _) => {
            let (index, rate) = (m.index.unwrap_or_default(), m.rate.unwrap_or_default());
            let time = m.funding_time.unwrap_or_default().ms();
            format!(
                r#"{{"e":"markPriceUpdate","E":{ms},"s":"{}","p":"{mark}","i":"{index}","P":"{mark}","r":"{rate}","T":{time}}}"#,
                m.symbol
            )
        }
        (Venue::Okx, Channel::Funding) => {
            let (rate, time) = (m.rate.unwrap_or_default(), m.funding_time.unwrap_or_default());
            let next = TsNs(time.0 + 8 * 3_600 * time::NS_PER_S).ms();
            format!(
                r#"{{"arg":{{"channel":"funding-rate","instId":"{0}"}},"data":[{{"instType":"SWAP","instId":"{0}","fundingRate":"{rate}","fundingTime":"{1}","nextFundingTime":"{next}","ts":"{ms}"}}]}}"#,
                m.symbol,
                time.ms()
            )
        }
        (Venue::Okx, _) => format!(
            r#"{{"arg":{{"channel":"mark-price","instId":"{0}"}},"data":[{{"instType":"SWAP","instId":"{0}","markPx":"{mark}","ts":"{ms}"}}]}}"#,
            m.symbol
        ),
    }
}

fn levels_json(market: &Market, symbol: &Symbol, levels: &[Level]) -> Vec<String> {
    let level = |l: &Level| (l.price, contracts(market, symbol, l.qty));
    match market.venue {
        Venue::BinanceUsdm => levels.iter().map(level).map(|(p, q)| format!(r#"["{p}","{q}"]"#)).collect(),
        Venue::Okx => levels.iter().map(level).map(|(p, q)| format!(r#"["{p}","{q}","0","1"]"#)).collect(),
    }
}

fn depth_message(market: &Market, d: &TruthDepth, prev: u64, id: u64) -> String {
    let (bids, asks) = (
        levels_json(market, &d.symbol, &d.bids).join(","),
        levels_json(market, &d.symbol, &d.asks).join(","),
    );
    let ms = d.ts_event.ms();
    match market.venue {
        Venue::BinanceUsdm => format!(
            r#"{{"stream":"{}@depth@100ms","data":{{"e":"depthUpdate","E":{ms},"T":{ms},"s":"{}","U":{},"u":{id},"pu":{prev},"b":[{bids}],"a":[{asks}]}}}}"#,
            d.symbol.as_str().to_lowercase(),
            d.symbol,
            prev + 1
        ),
        Venue::Okx => format!(
            r#"{{"arg":{{"channel":"books","instId":"{}"}},"action":"update","data":[{{"asks":[{asks}],"bids":[{bids}],"ts":"{ms}","checksum":0,"prevSeqId":{prev},"seqId":{id}}}]}}"#,
            d.symbol
        ),
    }
}

/// What OKX sends first on a new subscription: the whole book.
fn okx_snapshot(market: &Market, symbol: &Symbol, id: u64, ts: TsNs, book: &Book) -> String {
    let side = |levels: Vec<Level>| levels_json(market, symbol, &levels).join(",");
    let level = |(price, qty): (&Price, &Qty)| Level { price: *price, qty: *qty };
    let bids = side(book.bids.iter().rev().map(level).collect());
    let asks = side(book.asks.iter().map(level).collect());
    format!(
        r#"{{"arg":{{"channel":"books","instId":"{symbol}"}},"action":"snapshot","data":[{{"asks":[{asks}],"bids":[{bids}],"ts":"{}","checksum":0,"prevSeqId":-1,"seqId":{id}}}]}}"#,
        ts.ms()
    )
}

fn query<'a>(path: &'a str, name: &str) -> Result<&'a str, String> {
    let query = path.split_once('?').map_or("", |(_, q)| q);
    let found = query.split('&').find_map(|p| p.strip_prefix(name)?.strip_prefix('='));
    found.ok_or(format!("missing {name}"))
}

/// Response with the rules of one symbol (OKX) or of all symbols (Binance).
fn instruments(market: &Market, path: &str) -> Result<String, String> {
    if market.venue == Venue::BinanceUsdm {
        let row = |(symbol, tick): (&Symbol, &Price)| {
            format!(
                r#"{{"symbol":"{symbol}","status":"TRADING","filters":[{{"filterType":"PRICE_FILTER","tickSize":"{tick}"}},{{"filterType":"LOT_SIZE","stepSize":"{LOT}"}},{{"filterType":"MIN_NOTIONAL","notional":"5"}}]}}"#
            )
        };
        let rows: Vec<String> = market.ticks.iter().map(row).collect();
        return Ok(format!(r#"{{"symbols":[{}]}}"#, rows.join(",")));
    }
    let symbol = Symbol::from(query(path, "instId")?);
    let Some((size, tick)) = market.contracts.get(&symbol).zip(market.ticks.get(&symbol)) else {
        return Ok(r#"{"code":"51001","msg":"Instrument ID does not exist","data":[]}"#.into());
    };
    let lot = contracts(market, &symbol, LOT);
    Ok(format!(
        r#"{{"code":"0","msg":"","data":[{{"instId":"{symbol}","instType":"SWAP","ctType":"linear","ctVal":"{size}","ctMult":"1","tickSz":"{tick}","lotSz":"{lot}","state":"live"}}]}}"#
    ))
}

/// Response with the funding rates that were settled until now. Binance has a few milliseconds more than the
/// exact time in it.
fn funding_history(market: &Market, path: &str, now: TsNs) -> Result<String, String> {
    let ms = |name: &str| query(path, name).and_then(|v| v.parse::<i64>().map_err(|e| e.to_string()));
    let okx = market.venue == Venue::Okx;
    let (symbol, from, to) = if okx {
        (query(path, "instId")?, ms("before")? + 1, ms("after")?)
    } else {
        (query(path, "symbol")?, ms("startTime")?, ms("endTime")? + 1)
    };
    let symbol = Symbol::from(symbol);
    let all = market.settled(&symbol, TsNs::from_ms(from), TsNs::from_ms(to));
    let mut rows = Vec::new();
    for (time, rate, mark) in all.into_iter().filter(|(time, ..)| *time <= now) {
        rows.push(if okx {
            format!(
                r#"{{"instType":"SWAP","instId":"{symbol}","fundingRate":"0","realizedRate":"{rate}","fundingTime":"{}","method":"current_period"}}"#,
                time.ms()
            )
        } else {
            let mark = mark.unwrap_or_default();
            format!(
                r#"{{"symbol":"{symbol}","fundingRate":"{rate}","fundingTime":{},"markPrice":"{mark}"}}"#,
                time.ms() + 3
            )
        });
    }
    if okx {
        rows.reverse();
        return Ok(format!(r#"{{"code":"0","msg":"","data":[{}]}}"#, rows.join(",")));
    }
    Ok(format!("[{}]", rows.join(",")))
}

/// Response with past trades.
fn past_trades(market: &Market, path: &str, now: TsNs) -> Result<String, String> {
    let number = |name: &str| query(path, name).and_then(|v| v.parse::<u64>().map_err(|e| e.to_string()));
    let (okx, limit) = (market.venue == Venue::Okx, number("limit")?);
    let (symbol, from) =
        if okx { ("instId", number("after")? - limit) } else { ("symbol", number("fromId")?) };
    let symbol = Symbol::from(query(path, symbol)?);
    let of_symbol = market.trades.iter().filter(|t| t.symbol == symbol && t.ts_event < now);
    let mut rows = Vec::new();
    for t in of_symbol.filter(|t| t.last_id >= from && t.first_id < from + limit) {
        let (ms, price) = (t.ts_event.ms(), t.price);
        for (id, qty) in t.parts().filter(|(id, _)| (from..from + limit).contains(id)) {
            let qty = contracts(market, &symbol, qty);
            rows.push(if okx {
                let side = if t.aggressor == Side::Buy { "buy" } else { "sell" };
                format!(
                    r#"{{"instId":"{symbol}","side":"{side}","sz":"{qty}","source":"0","px":"{price}","tradeId":"{id}","ts":"{ms}"}}"#
                )
            } else {
                let maker = t.aggressor == Side::Sell;
                format!(r#"{{"a":{id},"p":"{price}","q":"{qty}","f":{id},"l":{id},"T":{ms},"m":{maker}}}"#)
            });
        }
    }
    if okx {
        rows.reverse();
        return Ok(format!(r#"{{"code":"0","msg":"","data":[{}]}}"#, rows.join(",")));
    }
    Ok(format!("[{}]", rows.join(",")))
}

/// Response with official 1-minute bars. Both exchanges send bars with zero volume for
/// minutes without trades.
fn candles(market: &Market, path: &str, now: TsNs) -> Result<String, String> {
    let text = |name: &str| query(path, name);
    let ms = |name: &str| text(name).and_then(|v| v.parse::<i64>().map_err(|e| e.to_string()));
    let okx = market.venue == Venue::Okx;
    let (symbol, from, to) = if okx {
        (text("instId")?, ms("before")? + 1, ms("after")?)
    } else {
        (text("symbol")?, ms("startTime")?, ms("endTime")? + 1)
    };
    let symbol = symbol.into();
    let bars = market.official_bars(&symbol);
    let mut rows = Vec::new();
    let mut last_close = bars.first().map_or(Price::default(), |b| b.open);
    let mut next = bars.iter().peekable();
    let mut minute = market.from.minute();
    while minute < TsNs::from_ms(to).min(now).min(market.to) {
        let bar = next.next_if(|b| b.ts_open == minute);
        let [o, h, l, c] = bar.map_or([last_close; 4], |b| [b.open, b.high, b.low, b.close]);
        let volume = bar.map_or(Qty::default(), |b| b.volume);
        last_close = c;
        if minute >= TsNs::from_ms(from) {
            let (open_ms, close) = (minute.ms(), minute.plus_s(60));
            let mut row = String::new();
            let _ = if okx {
                let confirm = u8::from(close <= now);
                let lots = contracts(market, &symbol, volume);
                write!(row, r#"["{open_ms}","{o}","{h}","{l}","{c}","{lots}","{volume}","0","{confirm}"]"#)
            } else {
                let close_ms = close.ms() - 1;
                write!(row, r#"[{open_ms},"{o}","{h}","{l}","{c}","{volume}",{close_ms},"0",0,"0","0","0"]"#)
            };
            rows.push(row);
        }
        minute = minute.plus_s(60);
    }
    if okx {
        rows.reverse();
        return Ok(format!(r#"{{"code":"0","msg":"","data":[{}]}}"#, rows.join(",")));
    }
    Ok(format!("[{}]", rows.join(",")))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::default_symbols;

    /// Subscribes with this text. Returns the answers and the names of what is sent within ten minutes.
    fn subscribe(venue: Venue, text: &str) -> (Vec<String>, BTreeSet<String>) {
        let start = UtcDay(20_458).start();
        let market = Market::generate(1, venue, &default_symbols(), start, start.plus_s(600));
        let mut exchange = SimExchange::new(market, SimClock::starting_at(start), vec![]);
        exchange.connect().unwrap();
        exchange.send(text).unwrap();
        let (mut answers, mut names) = (vec![], BTreeSet::new());
        while let Received::Message(message) = exchange.receive(start.plus_s(600)) {
            let message = String::from_utf8(message).unwrap();
            let of = |part: &str| {
                let rest = message.split_once(part)?.1;
                rest.split_once('"').map(|(name, _)| name.to_string())
            };
            let (channel, symbol) = if venue == Venue::Okx {
                (r#""channel":""#, r#""instId":""#)
            } else {
                (r#""e":""#, r#""s":""#)
            };
            match of(channel).zip(of(symbol)) {
                Some((channel, symbol)) if !message.contains("event") => {
                    names.insert(format!("{channel} {symbol}"));
                }
                _ => answers.push(message),
            }
        }
        (answers, names)
    }

    fn names<const N: usize>(names: [&str; N]) -> BTreeSet<String> {
        names.map(String::from).into()
    }

    #[test]
    fn binance_sends_what_it_knows_and_confirms_the_rest() {
        let ok = r#"{"result":null,"id":7}"#.to_string();
        let ask = |streams: &str| {
            subscribe(Venue::BinanceUsdm, &format!(r#"{{"method":"SUBSCRIBE","params":[{streams}],"id":7}}"#))
        };
        let one = ask(r#""btcusdt@bookTicker""#);
        assert_eq!(one, (vec![ok.clone()], names(["bookTicker BTCUSDT"])));
        let two = ask(r#""btcusdt@aggTrade","xyzusdt@bookTicker""#);
        assert_eq!(two, (vec![ok.clone()], names(["aggTrade BTCUSDT", "bookTicker XYZUSDT"])));
        for unknown in [r#""BTCUSDT@aggTrade""#, r#""btcusdt@aggtrade""#, r#""typousdt@aggTrade""#, ""] {
            assert_eq!(ask(unknown), (vec![ok.clone()], names([])), "{unknown}");
        }
        for wrong in ["ping", "{}", r#"{"method":"subscribe","params":["btcusdt@aggTrade"],"id":7}"#] {
            let (answers, sent) = subscribe(Venue::BinanceUsdm, wrong);
            assert!(
                answers.len() == 1 && answers[0].contains(r#""code":2"#) && sent.is_empty(),
                "{answers:?}"
            );
        }
    }

    #[test]
    fn okx_answers_for_each_stream_and_refuses_what_it_does_not_know() {
        let ask =
            |streams: &str| subscribe(Venue::Okx, &format!(r#"{{"op":"subscribe","args":[{streams}]}}"#));
        let trades = r#"{"channel":"trades","instId":"BTC-USDT-SWAP"}"#;
        let confirmed = |arg| format!(r#"{{"event":"subscribe","arg":{arg},"connId":"sim"}}"#);
        assert_eq!(ask(trades), (vec![confirmed(trades)], names(["trades BTC-USDT-SWAP"])));
        for unknown in [
            r#"{"channel":"trades","instId":"TYPO-USDT-SWAP"}"#,
            r#"{"channel":"trades","instId":"btc-usdt-swap"}"#,
            r#"{"channel":"bbo","instId":"BTC-USDT-SWAP"}"#,
            r#"{"channel":"trades","symbol":"BTC-USDT-SWAP"}"#,
        ] {
            let (answers, sent) = ask(&format!("{unknown},{trades}"));
            assert!(answers[0].contains(r#""event":"error","code":"60018""#), "{answers:?}");
            assert_eq!((&answers[1..], sent), (&[confirmed(trades)][..], names(["trades BTC-USDT-SWAP"])));
        }
        for wrong in [r#"{"op":"SUBSCRIBE","args":[]}"#, r#"{"args":[]}"#, "[]", "x"] {
            let (answers, sent) = subscribe(Venue::Okx, wrong);
            assert!(answers.len() == 1 && answers[0].contains(r#""code":"60012""#) && sent.is_empty());
        }
    }
}
