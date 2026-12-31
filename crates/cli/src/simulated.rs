//! Runs the collector on a simulated exchange, for the demo: both connections, the watcher and the requests for
//! missing trades work as in `tp run`, but in one thread and on a simulated clock. Whatever is due first goes first,
//! so the same seed gives the same journals.

use crate::collect::{IDLE, OPEN_APART_NS, SETTLED_NS, Source};
use std::cell::Cell;
use std::fmt::Display;
use std::path::Path;
use std::sync::Arc;
use tp_collector::*;
use tp_journal::{JournalConfig, JournalWriter, Tail, line_journal};
use tp_normalize::codec_for;
use tp_ops::Refill;
use tp_ops::live::{Action, Watch};
use tp_schema::*;
use tp_synth::{Fault, Market, Sent, SimClock, SimExchange};

/// How much of each journal is read after a restart. It has the last trades of all symbols.
const TAIL_BYTES: u64 = 1 << 20;

fn text(e: impl Display) -> String {
    e.to_string()
}

/// Names of the journals of both connections.
pub fn endpoints(venue: Venue) -> [String; 2] {
    [0, 1].map(|line| line_journal(&format!("{venue}_ws"), line))
}

/// The same for the connections that carry the order books.
pub fn book_endpoints(venue: Venue) -> [String; 2] {
    [0, 1].map(|line| line_journal(&format!("{venue}_depth_ws"), line))
}

/// How long after a connection to Binance is open its books are requested.
const BOOK_AFTER_CONNECT_NS: i64 = 2 * time::NS_PER_S;

/// The simulated exchange as one collector sees it.
pub struct Exchange {
    clock: SimClock,
    lines: [SimExchange; 2],
    /// Missing trades are requested on a thread of their own, so a request does not hold up the connections.
    rest_clock: SimClock,
    rest: SimExchange,
}

impl Exchange {
    /// Each connection has faults of its own. Its delay changes with every reconnect and is at most `most_ms`, so
    /// either one can be faster.
    pub fn new(market: &Arc<Market>, faults: [Vec<Fault>; 2], most_ms: i64, seed: u64, now: TsNs) -> Self {
        let (clock, rest_clock) = (SimClock::starting_at(now), SimClock::starting_at(now));
        let mut seed = seed;
        let lines = faults.map(|faults| {
            seed += 1;
            let line = SimExchange::new(market.clone(), clock.clone(), faults);
            line.with_delays(seed, most_ms * time::NS_PER_MS)
        });
        // What it answers to a request for a book can be a few changes behind.
        let rest = SimExchange::new(market.clone(), rest_clock.clone(), vec![]).with_snapshot_lag(seed, 3);
        Exchange { clock, lines, rest_clock, rest }
    }

    /// What really went over each connection.
    pub fn into_sent(self) -> [Sent; 2] {
        self.lines.map(SimExchange::into_sent)
    }
}

/// How a process ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// It writes what it still has in memory.
    Orderly,
    /// What it has in memory is lost, as if it was killed. This happens as soon as there is something in memory for
    /// both journals.
    Crash,
}

/// One connection of the collector and its journal.
struct Line {
    session: Session,
    journal: JournalWriter,
    open_at: TsNs,
    up_since: Option<TsNs>,
    /// When the watcher was last told something about it.
    heard: TsNs,
    /// The watcher wants a new connection.
    kicked: Cell<bool>,
}

/// What is due next. If several are due at the same time, the first of these goes first.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Turn {
    /// This connection acts or receives something.
    Step(usize),
    /// Nothing has arrived on this connection for a while. What did arrive is written, and the watcher is told.
    Quiet(usize),
    /// Missing trades are requested.
    Request,
    /// The books are requested after this connection was opened.
    Book(usize),
}

/// One process of the collector.
struct Process<'a> {
    exchange: &'a mut Exchange,
    lines: [Line; 2],
    watch: Watch,
    refill: Refill,
    budget: SharedBudget,
    /// The symbols of the order books, and whether the process collects those instead of trades and quotes.
    symbols: Vec<Symbol>,
    books: bool,
    /// When the books of Binance are requested next, for each line.
    book_at: [Option<TsNs>; 2],
}

/// Runs a process from `from` to `until`. Returns when it ended.
pub fn collect(
    journal: &Path,
    source: &Source,
    exchange: &mut Exchange,
    from: TsNs,
    until: TsNs,
    end: End,
) -> Result<TsNs, String> {
    run(journal, source, exchange, (from, until), end, false)
}

/// The same for the order books of the symbols of `source`, which have a journal of their own.
pub fn collect_books(
    journal: &Path,
    source: &Source,
    exchange: &mut Exchange,
    (from, until): (TsNs, TsNs),
    end: End,
) -> Result<TsNs, String> {
    run(journal, source, exchange, (from, until), end, true)
}

fn run(
    journal: &Path,
    source: &Source,
    exchange: &mut Exchange,
    (from, until): (TsNs, TsNs),
    end: End,
    books: bool,
) -> Result<TsNs, String> {
    exchange.clock.advance_to(from);
    let mut process = Process::start(journal, source, exchange, books)?;
    loop {
        let (at, turn) = process.next();
        let has_unwritten = |line: &Line| line.journal.buffered_bytes() > 0;
        if at >= until && (end == End::Orderly || process.lines.iter().all(has_unwritten)) {
            break;
        }
        process.take(at, turn)?;
    }
    let Process { exchange, lines, .. } = process;
    exchange.clock.advance_to(until);
    let ended = exchange.clock.now();
    for (mut line, connection) in lines.into_iter().zip(&mut exchange.lines) {
        match end {
            End::Orderly => line.journal.flush().map_err(text)?,
            // Dropping the writer would write what it has in memory.
            End::Crash => std::mem::forget(line.journal),
        }
        connection.close();
    }
    Ok(ended)
}

impl<'a> Process<'a> {
    fn start(
        journal: &Path,
        source: &Source,
        exchange: &'a mut Exchange,
        books: bool,
    ) -> Result<Self, String> {
        let (venue, now) = (source.venue, exchange.clock.now());
        let (endpoints, group) = match books {
            true => (book_endpoints(venue), format!("{venue}_depth_ws")),
            false => (endpoints(venue), format!("{venue}_ws")),
        };
        let streams = match books {
            true => source.streams(&[Channel::Depth], false),
            false => source.streams(&[Channel::Trades, Channel::Quotes], true),
        };
        let mut before = Vec::new();
        for (n, endpoint) in endpoints.iter().enumerate() {
            for entry in Tail::find(journal, endpoint, TAIL_BYTES).map_err(text)?.entries() {
                before.push((n, entry.map_err(text)?));
            }
        }
        before.sort_by_key(|(n, entry)| (entry.ts_recv(), *n));
        let mut watch = Watch::new(venue, now, [0, 1].map(|_| (group.clone(), streams.clone())));
        watch.remember(before);

        let line = |n: usize| Line {
            session: Session::new(codec_for(venue), streams.clone(), source.session(n as u8, now.0 as u64)),
            journal: JournalWriter::new(journal, &endpoints[n], JournalConfig::default()),
            open_at: now.plus_ns(n as i64 * OPEN_APART_NS),
            up_since: None,
            heard: now,
            kicked: Cell::new(false),
        };
        let lines = [line(0), line(1)];
        let refill = Refill::new(journal, venue);
        let budget = source.budget.clone();
        let mut process = Process {
            exchange,
            lines,
            watch,
            refill,
            budget,
            symbols: source.symbols.clone(),
            books,
            book_at: [None; 2],
        };
        for n in [0, 1] {
            let start = process.lines[n].session.started(now);
            process.record(n, start)?;
        }
        for n in [0, 1] {
            let Exchange { clock, lines, .. } = &mut *process.exchange;
            let mut sizes = Vec::new();
            Fetcher { http: &mut lines[n], clock, budget: &source.budget }
                .contract_sizes(codec_for(venue), &streams, |entry| {
                    sizes.push(entry);
                    Ok::<_, String>(())
                })
                .map_err(text)?;
            sizes.into_iter().try_for_each(|entry| process.record(n, entry))?;
        }
        Ok(process)
    }

    fn peer_up(&self, n: usize) -> bool {
        let now = self.exchange.clock.now();
        self.lines[1 - n].up_since.is_some_and(|since| now.since(since) >= SETTLED_NS)
    }

    /// When a connection has something to do.
    fn step_at(&mut self, n: usize) -> TsNs {
        let (now, peer_up, line) = (self.exchange.clock.now(), self.peer_up(n), &self.lines[n]);
        let at = match line.session.step(now, peer_up) {
            Step::Sleep { until } => until,
            Step::Receive { deadline } if !line.kicked.get() => {
                self.exchange.lines[n].next_at().map_or(deadline, |at| at.min(deadline))
            }
            _ => now,
        };
        at.max(now).max(line.open_at)
    }

    fn next(&mut self) -> (TsNs, Turn) {
        let now = self.exchange.clock.now().max(self.exchange.rest_clock.now());
        let request = self.refill.next_at().map(|at| (at.max(now), Turn::Request));
        let book = (0..2).filter_map(|n| Some((self.book_at[n]?.max(now), Turn::Book(n)))).min();
        let request = request.into_iter().chain(book).min();
        let quiet = |n: usize| (self.lines[n].heard.plus_ns(IDLE.as_nanos() as i64), Turn::Quiet(n));
        let first = quiet(0).min(quiet(1));
        let first = first.min(request.unwrap_or(first));
        first.min((self.step_at(0), Turn::Step(0))).min((self.step_at(1), Turn::Step(1)))
    }

    fn take(&mut self, at: TsNs, turn: Turn) -> Result<(), String> {
        match turn {
            Turn::Step(n) => {
                self.exchange.clock.advance_to(at);
                let peer_up = self.peer_up(n);
                let Line { session, kicked, .. } = &mut self.lines[n];
                let Exchange { clock, lines, .. } = &mut *self.exchange;
                let (peer_up, kicked) = (|| peer_up, || kicked.take());
                let hooks = Hooks { stop: &|| false, peer_up: &peer_up, kicked: &kicked };
                let mut entries = Vec::new();
                let record = |entry| {
                    entries.push(entry);
                    Ok::<_, String>(())
                };
                step_once(session, clock, &mut lines[n], record, &hooks)?;
                entries.into_iter().try_for_each(|entry| self.record(n, entry))
            }
            Turn::Quiet(n) => {
                self.exchange.clock.advance_to(at);
                self.lines[n].journal.flush().map_err(text)?;
                self.tell(n, at, &Tapped::Quiet(at));
                Ok(())
            }
            Turn::Book(n) => {
                self.book_at[n] = None;
                let Exchange { rest_clock, rest, .. } = &mut *self.exchange;
                rest_clock.advance_to(at);
                let symbols = self.symbols.clone();
                let mut frames = Vec::new();
                let requests = codec_for(rest.market().venue).book_requests(&symbols);
                let mut fetcher = Fetcher { http: rest, clock: rest_clock, budget: &self.budget };
                fetcher
                    .fetch(requests, |entry| {
                        frames.push(entry);
                        Ok::<_, String>(())
                    })
                    .map_err(text)?;
                frames.into_iter().try_for_each(|entry| self.record(n, entry))
            }
            Turn::Request => {
                let Exchange { rest_clock, rest, .. } = &mut *self.exchange;
                rest_clock.advance_to(at);
                let mut fetcher = Fetcher { http: rest, clock: rest_clock, budget: &self.budget };
                if let Some(refilled) = self.refill.step(&mut fetcher) {
                    self.watch.refilled(rest_clock.now(), &refilled);
                }
                Ok(())
            }
        }
    }

    fn record(&mut self, n: usize, entry: JournalEntry) -> Result<(), String> {
        let ts = entry.ts_recv();
        if let JournalEntry::Signal(signal) = &entry {
            match signal.kind {
                SignalKind::Connected { .. } => {
                    self.lines[n].up_since = Some(ts);
                    let is_binance = self.exchange.rest.market().venue == Venue::BinanceUsdm;
                    self.book_at[n] = (self.books && is_binance).then(|| ts.plus_ns(BOOK_AFTER_CONNECT_NS));
                }
                SignalKind::Disconnected { .. } => self.lines[n].up_since = None,
                SignalKind::ProcessStart { .. } | SignalKind::Alive { .. } => {}
            }
        }
        let tapped = Tapped::Entry(entry);
        self.tell(n, ts, &tapped);
        let Tapped::Entry(entry) = tapped else { return Ok(()) };
        self.lines[n].journal.append(&entry).map_err(text)
    }

    /// Tells the watcher, and does what it wants. Alerts are for a person, and nobody is there.
    fn tell(&mut self, n: usize, now: TsNs, tapped: &Tapped) {
        self.lines[n].heard = now;
        for action in self.watch.feed(n, tapped) {
            match action {
                Action::Reconnect { line, .. } => self.lines[line].kicked.set(true),
                Action::Request(gap) => self.refill.add(gap),
                Action::Alert { .. } | Action::Refused { .. } => {}
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::grade::Truth;
    use tp_journal::{DayFiles, SegmentReader};
    use tp_store::{Arrived, Catalog, CloseOutcome, CloseRequest, close_day};
    use tp_synth::{SymbolSpec, default_symbols};

    /// There is a quote every few milliseconds, and each connection is cut once a minute. When the faster one is
    /// back, its first quotes overtake the last ones on the slower one.
    #[test]
    fn only_quotes_that_a_newer_one_overtook_are_left_out() {
        let (root, day) = (tempfile::tempdir().unwrap(), UtcDay(20_458));
        let (start, end) = (day.start().plus_s(60), day.start().plus_s(660));
        let busy = default_symbols().into_iter().find(|spec| spec.venue == Venue::Okx).unwrap();
        let spec = SymbolSpec { trade_gap_ms: 40, quote_gap_ms: 20, ..busy };
        let market = Arc::new(Market::generate(1, spec.venue, std::slice::from_ref(&spec), start, end));
        let faults = [10, 40].map(|second| {
            let cut = |minute: i64| start.plus_s(60 * minute + second);
            (0..10).map(|minute| Fault::Outage { from: cut(minute), to: cut(minute).plus_s(5) }).collect()
        });
        let mut exchange = Exchange::new(&market, faults, 300, 1, start.plus_s(-5));
        let source = Source::new(spec.venue, vec![spec.symbol.clone()]);
        let (journal, store) = (root.path().join("journal"), root.path().join("store"));
        collect(&journal, &source, &mut exchange, start.plus_s(-5), end.plus_s(1), End::Orderly).unwrap();
        let truth = Truth { market, sent: exchange.into_sent(), crashed_at: end };

        let endpoints = endpoints(spec.venue);
        for endpoint in &endpoints {
            DayFiles::new(&journal, endpoint, day).write_seal().unwrap();
        }
        let closed = close_day(&CloseRequest {
            journal_root: &journal,
            store_root: &store,
            endpoints: &[&endpoints[0], &endpoints[1]],
            venue: spec.venue,
            day,
            quiet_ns: 86_400 * time::NS_PER_S,
        });
        assert!(matches!(closed, Ok(CloseOutcome::Closed(_))), "{closed:?}");
        let catalog = Catalog::new(&store);
        let trades = catalog.rows::<Arrived<Trade>>(spec.venue, day, &spec.symbol).unwrap();
        let trades: Vec<Trade> = trades.map(|r| r.unwrap().row).collect();
        let quotes = catalog.rows::<Arrived<Quote>>(spec.venue, day, &spec.symbol).unwrap();
        let quotes: Vec<Quote> = quotes.map(|r| r.unwrap().row).collect();

        assert_eq!(truth.single_cuts(day), 20);
        assert_eq!(truth.without_connection_ns(day), start.plus_s(-5).plus_ms(80).since(day.start()));
        let count = truth.count_trades(day, &spec.symbol, &trades, &[], &[]);
        assert_eq!((count.streamed, count.missing, count.twice, count.wrong), (count.made, 0, 0, 0));
        let count = truth.count_quotes(day, &spec.symbol, &quotes, &[], &[]);
        assert!(count.overtaken > 10, "{count:?}");
        assert_eq!(count.stored + count.overtaken, count.made);
    }

    /// There is a quote every few milliseconds until after the end.
    #[test]
    fn a_crash_loses_what_was_in_memory_and_no_more() {
        let (start, end) = (UtcDay(20_458).start().plus_s(60), UtcDay(20_458).start().plus_s(90));
        let busy = default_symbols().into_iter().find(|spec| spec.venue == Venue::Okx).unwrap();
        let spec = SymbolSpec { trade_gap_ms: 40, quote_gap_ms: 20, ..busy };
        let market =
            Market::generate(1, spec.venue, std::slice::from_ref(&spec), start.plus_s(-9), end.plus_s(9));
        let market = Arc::new(market);
        let source = Source::new(spec.venue, vec![spec.symbol.clone()]);
        // What each connection received, and how much of it is in its journal.
        let run = |how| {
            let root = tempfile::tempdir().unwrap();
            let mut exchange = Exchange::new(&market, [vec![], vec![]], 300, 1, start);
            let ended = collect(root.path(), &source, &mut exchange, start, end, how).unwrap();
            let received = exchange.into_sent().map(|sent| {
                let mut all: Vec<TsNs> =
                    sent.trades.into_iter().chain(sent.quotes).chain(sent.marks).flatten().collect();
                all.sort();
                all
            });
            let stored = endpoints(spec.venue).map(|endpoint| {
                let files = DayFiles::new(root.path(), &endpoint, start.day()).segments().unwrap();
                let entries = files.iter().flat_map(|file| SegmentReader::open(file).unwrap());
                let is_data = |entry: &JournalEntry| {
                    matches!(entry, JournalEntry::Frame(frame) if frame.payload.starts_with(b"{\"arg\""))
                };
                entries.map(Result::unwrap).filter(is_data).count()
            });
            [0, 1].map(|n| (received[n].clone(), stored[n], ended))
        };
        for (received, stored, ended) in run(End::Orderly) {
            assert_eq!((stored, ended), (received.len(), end));
        }
        for (received, stored, ended) in run(End::Crash) {
            assert!(stored < received.len() && ended.since(received[stored]) < 2 * time::NS_PER_S);
        }
    }
}
