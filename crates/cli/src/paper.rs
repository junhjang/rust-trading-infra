//! `tp paper`: paper trading in real time. Market data is synthetic, or public OKX data
//! with `--live`. Fills are always simulated.
//!
//! Market data comes over two connections, and the first copy of each row goes to the core. A simulated exchange in
//! this process cuts one of them for a while. The core is thrown away halfway, and a new one starts from the journal
//! on disk alone. At the end, compares the result with the simulated exchange, and feeds the recorded inputs again.

use crate::backtest;
use crate::collect::{Connection, Loud, NEEDS_TLS, Source};
use crate::cpus::Cpus;
use crate::strategies::{Settings, Strategies};
use crate::trade::engine_config;
use crate::{latency, table};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;
use tp_backtest::{Fees, PaperFeed, PaperGateway, SimVenue, paper_venue};
use tp_collector::{
    ATTEMPT_TIMEOUT, Clock, Hooks, Http, Received, Session, SystemClock, Transport, WebSocketTransport,
    step_once,
};
use tp_execution::{Operator, OrderLog, VenueEvent};
use tp_normalize::{ContractSizes, Decoding, LineArbiter, LineCount, Restart, codec_for};
use tp_runtime::{
    Core, EventSender, FeedSender, Inbox, InboxConfig, Input, InputLog, LatencyLog, Node, Recorded, Rerun,
    Wires, inbox, read_inputs,
};
use tp_schema::*;
use tp_strategy::examples::Slicer;
use tp_strategy::{OrderIds, Strategy};
use tp_synth::{Fault, Market, Rng, SimClock, SimExchange, SymbolSpec};

const VENUE: Venue = Venue::Okx;
const SYMBOL: &str = "BTC-USDT-SWAP";
const FEES: Fees = Fees { maker_ppm: 200, taker_ppm: 500 };
/// The simulated exchange answers after this time.
pub const ANSWER_MS: i64 = 1;
/// The example buys a slice this often.
const SLICE_EVERY_MS: i64 = 400;
const SLICE: Qty = Fixed(Qty::ONE / 100);
/// Stops this long before the end and cancels open orders.
const HALT_BEFORE_S: i64 = 1;
/// Waits at most this long after the end for the answers to open orders. An order without an answer is settled sooner: its
/// request is valid for 5 seconds, and the engine asks about it until then.
const SETTLE_WITHIN_S: i64 = 10;
/// How often to look whether they have come.
const SETTLE_POLL_MS: i64 = 10;
/// The simulated exchange cuts this connection.
const CUT_LINE: u8 = 0;
/// Each message over a simulated connection takes up to this much longer. Either connection can be first.
const MOST_DELAY_NS: i64 = 2 * time::NS_PER_MS;
/// How often a waiting market data thread checks whether it should stop.
const POLL_NS: i64 = 100 * time::NS_PER_MS;
/// Records that fit in the ring buffer between a market data thread and the core.
pub const FEED_CAPACITY: usize = 16_384;

fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// The strategy and its settings. Saved next to the journal, because `tp rerun` needs the same ones.
#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum Plan {
    /// The example that buys in slices.
    Slices { start: TsNs, every_ns: i64, slices: i64 },
    /// One from a configuration file.
    Named { strategy: String, settings: Settings },
}

impl Plan {
    /// The strategy of a configuration file, with one value for each setting.
    fn load(path: &Path, strategies: &Strategies) -> Result<Plan, String> {
        let config = backtest::Config::load(path)?;
        let wrong = |why: &str| Err(format!("{}: {why}", path.display()));
        if (config.instrument.venue, config.instrument.symbol.as_str()) != (VENUE, SYMBOL) {
            return wrong(&format!("paper trading is possible with {VENUE} {SYMBOL} only"));
        }
        let (mut settings, _) = config.settings(strategies)?;
        match (settings.pop(), settings.is_empty()) {
            (Some(settings), true) => Ok(Plan::Named { strategy: config.strategy.name, settings }),
            _ => wrong("paper trading needs one value for each setting, not a list"),
        }
    }

    fn strategies(&self, known: &Strategies) -> Result<Vec<Box<dyn Strategy>>, String> {
        match self {
            Plan::Slices { start, every_ns, slices } => {
                let mut slicer = Slicer::new("slicer", VENUE, SYMBOL, *start, SLICE, *slices);
                (slicer.every_ns, slicer.patience_ns) = (*every_ns, every_ns / 2);
                Ok(vec![Box::new(slicer)])
            }
            Plan::Named { strategy, settings } => {
                Ok(known.make(strategy, (VENUE, &SYMBOL.into()), settings)?.into_iter().collect())
            }
        }
    }
}

/// What stays the same when the core restarts.
struct Desk<'a> {
    strategies: &'a Strategies,
    files: Files,
    gateway: PaperGateway,
    inbox: Inbox<Input>,
    plan: Plan,
    cpus: &'a Cpus,
}

struct Files {
    plan: PathBuf,
    orders: PathBuf,
    inputs: PathBuf,
    latency: PathBuf,
}

impl Files {
    fn of(out: &Path) -> Files {
        Files {
            plan: out.join("plan.json"),
            orders: out.join("orders.jsonl"),
            inputs: out.join("inputs.jsonl"),
            latency: out.join(latency::FILE),
        }
    }
}

struct Ended {
    position: Qty,
    fills: usize,
    open_orders: usize,
    /// Funding paid by the strategies, from the ledger.
    funding: Money,
    journal_lines: usize,
}

/// The market data of `--live`.
pub fn okx() -> Source {
    Source::new(VENUE, vec![SYMBOL.into()])
}

/// Market data comes from `live`, or is synthetic without it.
pub fn run(
    out: &Path,
    seconds: u64,
    live: Option<Source>,
    config: Option<&Path>,
    strategies: &Strategies,
    cpus: &Cpus,
    spin: Duration,
) -> Result<bool, String> {
    let files = Files::of(out);
    let named = config.map(|path| Plan::load(path, strategies)).transpose()?;
    if files.orders.exists() {
        return Err(format!("{} already contains a journal, choose another --out", out.display()));
    }
    cpus.apply_shared()?;
    std::fs::create_dir_all(out).map_err(text)?;
    let start = SystemClock.now().plus_s(1);
    let seconds = seconds as i64;
    let (half, end) = (start.plus_ns(seconds * time::NS_PER_S / 2), start.plus_s(seconds));
    // Buys during the first two thirds of the time. The core is thrown away within this period.
    let every_ns = SLICE_EVERY_MS * time::NS_PER_MS;
    let slices = (seconds * time::NS_PER_S * 2 / 3 / every_ns).max(1);
    let plan = named.unwrap_or(Plan::Slices { start, every_ns, slices });
    std::fs::write(&files.plan, serde_json::to_vec(&plan).map_err(text)?).map_err(text)?;
    // The first one here, so on an error it goes last: its thread ends once the others and the gateway are gone.
    let mut exchange = ExchangeThread(None);
    let (events, market, inbox) = open_inbox(spin);
    let clock = || SystemClock.now();
    let answer_ns = ANSWER_MS * time::NS_PER_MS;
    let (gateway, feed, venue) = paper_venue(VENUE, FEES, answer_ns, events, market, clock);
    exchange.0 = Some(venue);
    let is_live = live.is_some();
    let market = match live {
        Some(source) => live_market(&source, feed, end, cpus)?,
        None => synthetic_market(feed, start, end, cpus)?,
    };
    let mut desk = Desk { strategies, files, gateway, inbox, plan, cpus };
    let ended = match desk.plan.clone() {
        Plan::Slices { slices, .. } => desk.restart_halfway(slices, seconds, half, end)?,
        Plan::Named { strategy, .. } => {
            say!("Running {strategy} on {SYMBOL} for {seconds} seconds. Fills are simulated.");
            let ended = desk.live_until(end, true)?;
            say!("  Finished with a position of {} after {} fills", ended.position, ended.fills);
            ended
        }
    };
    let wanted = match desk.plan {
        Plan::Slices { slices, .. } => Some(Fixed(SLICE.0 * slices)),
        Plan::Named { .. } => None,
    };
    let files = desk.files;
    drop((desk.gateway, desk.inbox));
    let market = market.join()?;
    let truth = exchange.join()?;
    let inputs = inputs_of(&files)?;
    let again = feed_again(&files, &inputs, strategies)?;
    let [a, b] = market.lines;
    say!(
        "Market data came over 2 connections: a was first for {} rows, b for {}. {} second copies were dropped.",
        table::count(a.first),
        table::count(b.first),
        table::count(a.second + b.second)
    );
    let mut checks = trading_checks(&truth, &ended, wanted);
    checks.extend(market_checks(&market, is_live, &inputs));
    let is_same = is_same_journal(&inputs, &again);
    checks.push(("Feeding the recorded inputs to a new core gives the same journal".into(), is_same));
    let is_right = grade(&checks);
    say!("\nWhere the time went: tp latency --out {}", out.display());
    Ok(is_right)
}

/// The inbox of the core. The market data threads share one sender.
fn open_inbox(spin: Duration) -> (EventSender<Input>, FeedSender<Input>, Inbox<Input>) {
    let (events, mut inbox) = inbox(InboxConfig { spin, ..InboxConfig::default() });
    let market = inbox.add_feed(FEED_CAPACITY);
    (events, market, inbox)
}

/// Whether this directory is from `tp paper`, where the exchange is simulated.
pub fn is_run(out: &Path) -> bool {
    Files::of(out).plan.exists()
}

impl Desk<'_> {
    /// Throws the core away halfway, and starts a new one.
    fn restart_halfway(&mut self, slices: i64, seconds: i64, half: TsNs, end: TsNs) -> Result<Ended, String> {
        say!(
            "Buying {} {SYMBOL} in {slices} slices over {seconds} seconds. Fills are simulated.",
            Fixed::<8>(SLICE.0 * slices)
        );
        let first = self.live_until(half, false)?;
        say!(
            "  Threw the core away. Bought {}, {} journal lines on disk",
            first.position,
            first.journal_lines
        );
        std::thread::sleep(std::time::Duration::from_millis(300));
        let ended = self.live_until(end, true)?;
        say!(
            "  Started a new one from the journal and finished. Bought {}, {} journal lines",
            ended.position,
            ended.journal_lines
        );
        Ok(ended)
    }

    /// Restores the state from the journal and runs until `until`. Without `tidy`, exits without any cleanup.
    fn live_until(&mut self, until: TsNs, tidy: bool) -> Result<Ended, String> {
        let (log, lines) = OrderLog::open(&self.files.orders).map_err(text)?;
        let ids = OrderIds::random();
        let inputs = InputLog::open(&self.files.inputs).map_err(text)?;
        inputs.push(Recorded::Started { ids: ids.clone(), lines: BTreeMap::from([(VENUE, lines.len())]) });
        let accounts = vec![(engine_config(VENUE), &lines[..])];
        let core = Core::restore(accounts, self.plan.strategies(self.strategies)?, ids).map_err(text)?;
        let wires =
            BTreeMap::from([(VENUE, Wires { log: Box::new(log), gateway: Box::new(self.gateway.clone()) })]);
        let alert = |ts: TsNs, venue: Venue, what: &str| say!("  [alert] {ts} {venue}: {what}");
        let mut node = Node::new(core, wires, Box::new(|| SystemClock.now()), Box::new(alert));
        node.record_to(inputs);
        node.measure_to(LatencyLog::open(&self.files.latency).map_err(text)?);

        // Nobody was there to receive the messages that came while the process was dead, so drop them.
        while self.inbox.try_next().is_some() {}
        self.cpus.pin_core()?;
        node.turn(Input::Venue(VENUE, VenueEvent::Connected)).map_err(text)?;
        if tidy {
            node.run(&mut self.inbox, until.plus_s(-HALT_BEFORE_S)).map_err(text)?;
            node.turn(Input::Operator(VENUE, Operator::Halt)).map_err(text)?;
        }
        node.run(&mut self.inbox, until).map_err(text)?;
        if tidy {
            // On a busy machine, the answers can come later than the end.
            let latest = SystemClock.now().max(until).plus_s(SETTLE_WITHIN_S);
            let is_open = |node: &Node| {
                node.core().engine(VENUE).is_some_and(|e| e.book().open_orders().next().is_some())
            };
            while is_open(&node) && SystemClock.now() < latest {
                node.run(&mut self.inbox, SystemClock.now().plus_ms(SETTLE_POLL_MS)).map_err(text)?;
            }
        }

        let engine = node.core().engine(VENUE).ok_or("no engine")?;
        let journal = std::fs::read(&self.files.orders).map_err(text)?;
        let ended = Ended {
            position: engine.book().account_position(&SYMBOL.into()),
            fills: node.core().ledger().accounts().map(|(_, account)| account.fills as usize).sum(),
            open_orders: engine.book().open_orders().count(),
            funding: node.core().ledger().venue_total(VENUE, &SYMBOL.into()).funding,
            journal_lines: journal.iter().filter(|b| **b == b'\n').count(),
        };
        node.finish().map_err(text)?;
        Ok(ended)
    }
}

fn inputs_of(files: &Files) -> Result<Vec<Recorded>, String> {
    let read = read_inputs(&files.inputs).map_err(|e| format!("{}: {e}", files.inputs.display()));
    read.map(|(inputs, _)| inputs)
}

/// Feeds these recorded inputs to a new core, and compares its orders with the journal.
fn feed_again(files: &Files, inputs: &[Recorded], strategies: &Strategies) -> Result<Rerun, String> {
    let plan = std::fs::read(&files.plan).map_err(|e| format!("{}: {e}", files.plan.display()))?;
    let plan: Plan = serde_json::from_slice(&plan).map_err(text)?;
    let lines = OrderLog::read(&files.orders).map_err(text)?;
    plan.strategies(strategies)?;
    let make = |lines: BTreeMap<Venue, &[_]>, ids| {
        let accounts = lines.into_iter().map(|(venue, lines)| (engine_config(venue), lines)).collect();
        // It could be made a moment ago.
        Core::restore(accounts, plan.strategies(strategies).unwrap_or_default(), ids)
    };
    tp_runtime::rerun(inputs, &BTreeMap::from([(VENUE, lines)]), make).map_err(text)
}

/// Feeds the recorded inputs of a paper trading run to a new core, and compares the orders.
pub fn rerun(out: &Path, strategies: &Strategies) -> Result<bool, String> {
    let files = Files::of(out);
    let result = feed_again(&files, &inputs_of(&files)?, strategies)?;
    let Rerun { starts, inputs, same, unchecked, difference } = result;
    say!("{inputs} inputs, {starts} starts, {same} journal lines the same");
    if unchecked > 0 {
        say!("{unchecked} journal lines have no recorded input, because the process died");
    }
    if let Some(d) = &difference {
        let show = |line: &Option<_>| line.as_ref().map_or("nothing".into(), |l| format!("{l:?}"));
        say!("First difference in line {} of the journal, after input {}:", d.line, d.input);
        say!("  journal: {}\n  again:   {}", show(&d.journal), show(&d.again));
    }
    Ok(difference.is_none() && same > 0)
}

/// Whether every journal line came out again. A run that ended in order has all of its inputs, unlike one that was
/// killed, which `tp rerun` accepts too.
fn is_same_journal(inputs: &[Recorded], again: &Rerun) -> bool {
    let is_start = |input: &Recorded| matches!(input, Recorded::Started { .. });
    // There is nothing before the first start.
    let is_whole = inputs.split(is_start).skip(1).all(|process| process.last() == Some(&Recorded::End));
    is_whole && again.difference.is_none() && again.unchecked == 0 && again.same > 0
}

/// What should hold, and whether it does.
type Check = (String, bool);

/// `wanted` is what the example should buy at most.
fn trading_checks(truth: &SimVenue, ended: &Ended, wanted: Option<Qty>) -> Vec<Check> {
    let bought = truth.positions().get(&SYMBOL.into()).copied().unwrap_or_default();
    let paid: Money = truth.fundings().iter().map(|f| f.paid(f.position)).sum();
    let mut checks = vec![
        (format!("Core position {} = exchange position {bought}", ended.position), ended.position == bought),
        ("No orders in an unknown state".into(), ended.open_orders == 0),
        (format!("Funding paid {} = exchange {paid}", ended.funding), ended.funding == paid),
    ];
    if let Some(wanted) = wanted {
        checks.insert(
            1,
            (format!("Did not exceed the target of {wanted}"), 0 < bought.0 && bought.0 <= wanted.0),
        );
    }
    checks
}

/// `inputs` is what the core was fed. Public market data is not cut, and may come over one connection only.
fn market_checks(market: &Delivered, is_live: bool, inputs: &[Recorded]) -> Vec<Check> {
    let mut checks = Vec::new();
    if !is_live {
        let cut = usize::from(CUT_LINE);
        let (cut, other) = (market.lines[cut], market.lines[1 - cut]);
        checks.push((
            format!(
                "Market data went on while one of two connections was cut: {} rows over the other one",
                table::count(other.alone)
            ),
            cut.breaks > 0 && other.alone > 0 && !market.lost_all,
        ));
    }
    let second = market.lines[0].second + market.lines[1].second;
    checks.push((
        format!("No quote went back and no trade came twice: {} second copies dropped", table::count(second)),
        has_each_row_once(inputs, &market.restarts) && (is_live || second > 0),
    ));
    checks
}

/// Whether there are quotes, their numbers only go up, and no trade ID is in two rows. This starts over only where the
/// numbering restarted.
fn has_each_row_once(inputs: &[Recorded], restarts: &[Restart]) -> bool {
    let mut streams: BTreeMap<StreamKey, Numbering> = BTreeMap::new();
    let mut has_quotes = false;
    for input in inputs {
        let Recorded::Turn { input: Input::Market(record), .. } = input else { continue };
        let (first, last) = match record {
            Record::Quote(quote) => (quote.update_id, quote.update_id),
            Record::Trade(trade) => (trade.first_trade_id, trade.trade_id),
            Record::Mark(_) | Record::Depth(_) => continue,
        };
        let is_quote = matches!(record, Record::Quote(_));
        has_quotes |= is_quote;
        // The exchange time tells on which side of a restart a row is, even if the core did not get the first one after it.
        let stream = record.stream();
        let is_past = |r: &&Restart| r.stream == stream && record.ts_event() > Some(r.before);
        let restarted = restarts.iter().filter(is_past).count();
        // A trade that one connection skipped comes later, over the other one. A quote does not.
        if !streams.entry(stream).or_default().is_new(restarted, first, last, is_quote) {
            return false;
        }
    }
    has_quotes
}

/// The numbers of one stream that the core got since the exchange last restarted them.
#[derive(Default)]
struct Numbering {
    /// How often they were restarted.
    restarted: usize,
    /// The first and the last number of each row. They do not overlap.
    rows: BTreeMap<u64, u64>,
}

impl Numbering {
    /// Takes note of a row, and tells whether it is right that it came. With `in_order`, one that is lower than another
    /// one is not.
    fn is_new(&mut self, restarted: usize, first: u64, last: u64, in_order: bool) -> bool {
        if restarted > self.restarted {
            *self = Numbering { restarted, rows: BTreeMap::new() };
        }
        let overlaps = self.rows.range(..=last).next_back().is_some_and(|(_, end)| *end >= first);
        let goes_back = self.rows.last_key_value().is_some_and(|(highest, _)| last < *highest);
        self.rows.insert(first, last);
        restarted == self.restarted && !overlaps && !(in_order && goes_back)
    }
}

fn grade(checks: &[Check]) -> bool {
    say!("");
    for (says, holds) in checks {
        say!("[{}] {says}", if *holds { " OK " } else { "FAIL" });
    }
    checks.iter().all(|(_, holds)| *holds)
}

/// The thread of the simulated exchange. It ends when nobody can send to it any more, and dropping this waits for that.
struct ExchangeThread(Option<JoinHandle<SimVenue>>);

impl ExchangeThread {
    fn join(mut self) -> Result<SimVenue, String> {
        let thread = self.0.take().ok_or("no exchange thread")?;
        thread.join().map_err(|_| "the exchange thread panicked".into())
    }
}

impl Drop for ExchangeThread {
    fn drop(&mut self) {
        // Something else has failed already if the thread is still here.
        let _ = self.0.take().map(JoinHandle::join);
    }
}

/// The threads that receive market data, one for each connection. Dropping this stops them and waits for them.
struct MarketData {
    threads: Vec<JoinHandle<()>>,
    stop: Stop,
    shared: Arc<Mutex<Shared>>,
}

/// What these threads share. Each one decodes its messages before it takes the lock. Whoever has the lock first is first.
/// It is held until the rows of an entry are in the feed, so they reach the core in the order in which the arbiter passed
/// them on, and both threads can use one feed.
struct Shared {
    arbiter: LineArbiter,
    feed: PaperFeed,
    /// Both connections were down at some time after the first one was up.
    lost_all: bool,
    restarts: Vec<Restart>,
}

/// What came over the connections in the end.
struct Delivered {
    lines: [LineCount; 2],
    lost_all: bool,
    restarts: Vec<Restart>,
}

/// A thread that panicked is reported by [`MarketData::join`], so the other one can go on until then.
fn lock(shared: &Mutex<Shared>) -> MutexGuard<'_, Shared> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Shared {
    /// `decoding` has decoded the entry. Fails if the core is gone.
    fn pass_on(&mut self, line: u8, entry: &JournalEntry, decoding: &mut Decoding) -> Result<(), ()> {
        let passed = self.arbiter.feed_decoded(line, entry, decoding);
        self.restarts.extend(passed.restarts);
        if passed.all_down {
            self.lost_all = true;
            self.feed.quotes_missing(SYMBOL.into());
        }
        if let Some(symbol) = passed.empty_side {
            self.feed.quotes_missing(symbol);
        }
        if passed.records.into_iter().all(|record| self.feed.push(record)) { Ok(()) } else { Err(()) }
    }
}

/// One step of a connection. `decoding` belongs to its thread. Fails if the core is gone.
fn step_line(
    shared: &Mutex<Shared>,
    line: u8,
    session: &mut Session,
    decoding: &mut Decoding,
    clock: &dyn Clock,
    transport: &mut dyn Transport,
) -> Result<(), ()> {
    let pass_on = |entry| {
        decoding.of(VENUE, &entry);
        lock(shared).pass_on(line, &entry, decoding)
    };
    let peer_up = || lock(shared).arbiter.peer_is_up(line);
    // `tp run` also replaces a connection that is behind the other one. Nothing compares them here.
    let hooks = Hooks { stop: &|| false, peer_up: &peer_up, kicked: &|| false };
    step_once(session, clock, transport, pass_on, &hooks)
}

impl MarketData {
    /// Receives like the collector until `end`, but passes the records to the core right away instead of storing them.
    /// `connect` makes the transport of a connection in its thread.
    fn receive<T: Transport>(
        source: &Source,
        http: &mut dyn Http,
        connect: impl Fn(&Connection, Stop) -> T + Clone + Send + 'static,
        feed: PaperFeed,
        end: TsNs,
        cpus: &Cpus,
    ) -> Result<MarketData, String> {
        // OKX sends trades and quotes over one connection, so these are the two lines.
        let connections = source.connections();
        let streams = &connections.first().ok_or("no market data connection")?.streams;
        let mut arbiter = LineArbiter::new(VENUE);
        let mut known = ContractSizes::new(VENUE, Vec::new());
        source.contract_sizes(&mut known, streams, http, |frame| {
            arbiter.feed(0, &JournalEntry::Frame(frame));
        })?;
        // Both start before either one connects, because a start ends all connections of the process before it.
        let now = SystemClock.now();
        let start = |connection: Connection| {
            let config = source.session(connection.line, now.0 as u64 + u64::from(connection.line));
            let mut session = Session::new(codec_for(VENUE), connection.streams.clone(), config);
            arbiter.feed(connection.line, &session.started(now));
            (connection, session)
        };
        let sessions: Vec<_> = connections.into_iter().map(start).collect();
        let shared = Arc::new(Mutex::new(Shared { arbiter, feed, lost_all: false, restarts: Vec::new() }));
        let stop = Stop { end, asked: Arc::default() };
        let spawn = |(connection, mut session): (Connection, Session)| {
            let (shared, cpus, connect) = (shared.clone(), cpus.clone(), connect.clone());
            let stop = stop.clone();
            std::thread::spawn(move || {
                let line = connection.line;
                cpus.pin_feed(usize::from(line)).unwrap_or_else(|e| eprintln!("{e}"));
                let mut transport = connect(&connection, stop.clone());
                let mut decoding = Decoding::default();
                let mut step =
                    || step_line(&shared, line, &mut session, &mut decoding, &stop, &mut transport);
                // An error only means that the core is gone.
                while !stop.is_due() && step().is_ok() {}
            })
        };
        let threads = sessions.into_iter().map(spawn).collect();
        Ok(MarketData { threads, stop, shared })
    }

    /// Waits for the end. The exchange thread can end only after this, because it gets the market data too.
    fn join(mut self) -> Result<Delivered, String> {
        for thread in std::mem::take(&mut self.threads) {
            thread.join().map_err(|_| "a market data thread panicked")?;
        }
        let mut shared = lock(&self.shared);
        let restarts = std::mem::take(&mut shared.restarts);
        Ok(Delivered { lines: shared.arbiter.lines(), lost_all: shared.lost_all, restarts })
    }
}

impl Drop for MarketData {
    fn drop(&mut self) {
        self.stop.asked.store(true, Ordering::Relaxed);
        for thread in self.threads.drain(..) {
            // Something else has failed already if a thread is still here.
            let _ = thread.join();
        }
    }
}

/// When the market data threads stop. Also their clock, which is the one of the system.
#[derive(Clone)]
struct Stop {
    end: TsNs,
    /// Stop now, because there is no core any more. `Relaxed` is enough: it only ends loops, and what the threads leave
    /// behind is read after they were joined.
    asked: Arc<AtomicBool>,
}

impl Stop {
    fn is_due(&self) -> bool {
        self.asked.load(Ordering::Relaxed) || SystemClock.now() >= self.end
    }

    /// Until when to wait at most for something at `until`. The [`Session`] goes on waiting after that.
    fn limit(&self, until: TsNs) -> TsNs {
        until.min(self.end).min(SystemClock.now().plus_ns(POLL_NS))
    }
}

impl Clock for Stop {
    fn now(&self) -> TsNs {
        SystemClock.now()
    }

    fn sleep_until(&self, until: TsNs) {
        SystemClock.sleep_until(self.limit(until));
    }
}

/// Randomly generated market data over connections to an exchange in this process. One of them is cut from 30% to 60%
/// of the time.
fn synthetic_market(feed: PaperFeed, start: TsNs, end: TsNs, cpus: &Cpus) -> Result<MarketData, String> {
    let spec = SymbolSpec {
        venue: VENUE,
        symbol: SYMBOL.into(),
        start_price: Fixed(42_000 * Price::ONE),
        tick: Fixed(Price::ONE / 10),
        contract: Fixed(Qty::ONE / 100),
        trade_gap_ms: 40,
        quote_gap_ms: 100,
    };
    let seed = start.0 as u64;
    let market = Arc::new(Market::generate(seed, VENUE, &[spec], start.plus_s(-1), end));
    let at = |percent: i64| start.plus_ns(end.since(start) / 100 * percent);
    let outage = Fault::Outage { from: at(30), to: at(60) };
    let mut rest = SimExchange::new(market.clone(), SimClock::starting_at(SystemClock.now()), vec![]);
    let connect = move |connection: &Connection, stop| {
        let clock = SimClock::starting_at(SystemClock.now());
        let faults = if connection.line == CUT_LINE { vec![outage.clone()] } else { vec![] };
        let exchange = SimExchange::new(market.clone(), clock.clone(), faults);
        let delays = Rng::new(seed + u64::from(connection.line));
        RealTime { exchange, clock, delays, stop }
    };
    MarketData::receive(&okx(), &mut rest, connect, feed, end, cpus)
}

/// A connection to the simulated exchange, whose clock jumps to the next event. This waits until that time has come.
struct RealTime {
    exchange: SimExchange,
    clock: SimClock,
    delays: Rng,
    stop: Stop,
}

impl RealTime {
    fn in_time<T>(&mut self, act: impl FnOnce(&mut SimExchange) -> T) -> T {
        self.clock.advance_to(SystemClock.now());
        let result = act(&mut self.exchange);
        arrive_at(self.clock.now());
        result
    }
}

impl Transport for RealTime {
    fn connect(&mut self) -> Result<(), String> {
        self.in_time(SimExchange::connect)
    }

    fn send(&mut self, text: &str) -> Result<(), String> {
        self.in_time(|exchange| exchange.send(text))
    }

    fn ping(&mut self) -> Result<(), String> {
        self.in_time(SimExchange::ping)
    }

    fn receive(&mut self, deadline: TsNs) -> Received {
        let deadline = self.stop.limit(deadline);
        let received = self.in_time(|exchange| exchange.receive(deadline));
        if matches!(received, Received::Message(_)) {
            arrive_at(self.clock.now().plus_ns(self.delays.between(0, MOST_DELAY_NS)));
        }
        received
    }

    fn close(&mut self) {
        self.in_time(SimExchange::close);
    }
}

/// Waits until this time. macOS wakes a sleeping thread later the longer it slept, by up to 10 ms, which would be a delay
/// that no network has. So it sleeps for half of the rest each time, and does not sleep at the very end.
fn arrive_at(time: TsNs) {
    loop {
        match time.since(SystemClock.now()) {
            ..=0 => return,
            1..=200_000 => std::hint::spin_loop(),
            rest => std::thread::sleep(Duration::from_nanos(rest as u64 / 2)),
        }
    }
}

/// Public market data. OKX allows more new connections in a second than the two that are made here.
fn live_market(source: &Source, feed: PaperFeed, end: TsNs, cpus: &Cpus) -> Result<MarketData, String> {
    if !cfg!(feature = "tls") {
        return Err(NEEDS_TLS.into());
    }
    let mut http = Loud { http: source.http()?, tell: &|why| eprintln!("{why}") };
    let connect =
        |connection: &Connection, stop| Socket { socket: WebSocketTransport::new(&connection.url), stop };
    MarketData::receive(source, &mut http, connect, feed, end, cpus)
}

/// A real connection that waits for nothing beyond the end.
struct Socket {
    socket: WebSocketTransport,
    stop: Stop,
}

impl Transport for Socket {
    fn connect(&mut self) -> Result<(), String> {
        let left = self.stop.end.since(SystemClock.now()).max(time::NS_PER_MS);
        self.socket.timeout = ATTEMPT_TIMEOUT.min(Duration::from_nanos(left as u64));
        self.socket.connect()
    }

    fn send(&mut self, text: &str) -> Result<(), String> {
        self.socket.send(text)
    }

    fn ping(&mut self) -> Result<(), String> {
        self.socket.ping()
    }

    fn receive(&mut self, deadline: TsNs) -> Received {
        self.socket.receive(self.stop.limit(deadline))
    }

    fn close(&mut self) {
        self.socket.close();
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod inbox_tests {
    use super::*;

    #[test]
    fn the_core_gets_the_spin_that_was_given() {
        for spin in [Duration::ZERO, Duration::from_millis(250)] {
            let (_events, _market, inbox) = open_inbox(spin);
            assert_eq!(inbox.config(), InboxConfig { spin, ..InboxConfig::default() });
        }
    }

    fn quote(id: u64) -> Quote {
        let now = SystemClock.now();
        Quote {
            venue: VENUE,
            symbol: SYMBOL.into(),
            ts_recv: now,
            ts_event: Some(now),
            update_id: id,
            bid_price: Fixed(42_000 * Price::ONE),
            bid_qty: Fixed(Qty::ONE),
            ask_price: Fixed(42_001 * Price::ONE),
            ask_qty: Fixed(Qty::ONE),
            flags: Flags::NONE,
        }
    }

    /// The exchange answers 1.2 s after each request, as if the machine were busy. The order that is sent after 1.4 s is
    /// confirmed after 2.6 s and canceled after 3.8 s. The run ends after 3 s.
    #[test]
    fn the_end_waits_for_the_answers_to_open_orders() {
        let out = tempfile::tempdir().unwrap();
        let (events, market, inbox) = open_inbox(Duration::ZERO);
        let (gateway, mut feed, venue) =
            paper_venue(VENUE, FEES, 1_200 * time::NS_PER_MS, events, market, || SystemClock.now());
        let (start, strategies, cpus) = (SystemClock.now(), Strategies::examples(), Cpus::default());
        let end = start.plus_s(3);
        let quotes = std::thread::spawn(move || {
            for id in 1.. {
                if SystemClock.now() >= end || !feed.push(Record::Quote(quote(id))) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        });
        // One order that rests at the bid.
        let first = start.plus_ms(1_400);
        let plan = Plan::Slices { start: first, every_ns: time::NS_PER_MINUTE, slices: 1 };
        let files = Files::of(out.path());
        let mut desk = Desk { strategies: &strategies, files, gateway, inbox, plan, cpus: &cpus };
        let ended = desk.live_until(end, true).unwrap();
        let lines = OrderLog::read(&desk.files.orders).unwrap();
        let sent = lines.iter().filter(|line| matches!(line, tp_execution::LogLine::Intent { .. })).count();
        assert_eq!((sent, ended.open_orders), (1, 0), "{lines:?}");
        drop(desk);
        quotes.join().unwrap();
        venue.join().unwrap();
    }

    /// A connection on which OKX announces at once that it will close it. After that, it answers pings only.
    struct Closing {
        clock: SimClock,
        /// When each connection was made.
        connected: Vec<TsNs>,
        messages: Vec<Vec<u8>>,
    }

    impl Transport for Closing {
        fn connect(&mut self) -> Result<(), String> {
            self.connected.push(self.clock.now());
            if self.connected.len() == 1 {
                self.messages.push(br#"{"event":"notice","code":"64008","msg":"closing soon"}"#.to_vec());
            }
            Ok(())
        }

        fn send(&mut self, text: &str) -> Result<(), String> {
            if text == "ping" {
                self.messages.push(b"pong".to_vec());
            }
            Ok(())
        }

        fn ping(&mut self) -> Result<(), String> {
            Ok(())
        }

        fn receive(&mut self, deadline: TsNs) -> Received {
            self.messages.pop().map_or_else(
                || {
                    self.clock.advance_to(deadline);
                    Received::Nothing
                },
                Received::Message,
            )
        }

        fn close(&mut self) {}
    }

    /// The times in seconds at which line 0 connects within two minutes. The other line is up from the start, or never.
    fn connects(is_other_up: bool) -> Vec<i64> {
        let (events, market, _inbox) = open_inbox(Duration::ZERO);
        let (_gateway, feed, _venue) = paper_venue(VENUE, FEES, 0, events, market, || SystemClock.now());
        let (start, source) = (TsNs::from_s(1_000), okx());
        let clock = SimClock::starting_at(start);
        let mut arbiter = LineArbiter::new(VENUE);
        // Quotes are in contracts, so nothing can be read without their size.
        let size = br#"{"code":"0","msg":"","data":[{"instId":"BTC-USDT-SWAP","ctType":"linear","ctVal":"0.01","ctMult":"1","tickSz":"0.1","lotSz":"0.01","state":"live"}]}"#;
        let request = "/api/v5/public/instruments?instType=SWAP&instId=BTC-USDT-SWAP".into();
        let origin = Origin::Rest { request };
        arbiter.feed(0, &JournalEntry::Frame(RawFrame { ts_recv: start, origin, payload: size.to_vec() }));
        let mut sessions = [0, 1].map(|line| {
            let streams = source.connections()[usize::from(line)].streams.clone();
            Session::new(codec_for(VENUE), streams, source.session(line, 1))
        });
        for (line, session) in (0..).zip(&mut sessions) {
            arbiter.feed(line, &session.started(start));
        }
        let shared = Mutex::new(Shared { arbiter, feed, lost_all: false, restarts: Vec::new() });
        let [session, other] = &mut sessions;
        let mut decoding = Decoding::default();
        if is_other_up {
            let bid = r#"{"arg":{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"},"data":[{"asks":[["2","1","0","1"]],"bids":[["1","1","0","1"]],"ts":"1000000","seqId":1}]}"#;
            for entry in [other.opened(start).0, other.received(start, bid.into())] {
                decoding.of(VENUE, &entry);
                lock(&shared).pass_on(1, &entry, &mut decoding).unwrap();
            }
        }
        let mut transport = Closing { clock: clock.clone(), connected: vec![], messages: vec![] };
        while clock.now() < start.plus_s(120) {
            step_line(&shared, 0, session, &mut decoding, &clock, &mut transport).unwrap();
        }
        transport.connected.iter().map(|at| at.since(start) / time::NS_PER_S).collect()
    }

    /// A connection has to last for a minute before it is replaced.
    #[test]
    fn a_connection_that_will_be_closed_is_replaced_while_the_other_one_is_up() {
        assert_eq!(connects(true), [0, 60]);
        assert_eq!(connects(false), [0]);
    }
}

#[cfg(all(test, feature = "tls"))]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::mpsc::{Receiver, channel};
    use std::time::Instant;
    use tp_execution::LogLine;
    use tungstenite::Message;

    const QUOTE_EVERY: Duration = Duration::from_millis(20);

    /// The best bid and ask of the quote with this number. Without asks, that side of the book is empty.
    type Quotes = fn(u32) -> (&'static str, Option<&'static str>);

    /// What one connection does, from the time when both are subscribed.
    #[derive(Clone, Copy)]
    struct Line {
        /// Sends nothing from then on.
        quiet_after: Duration,
        /// Closed then.
        lasts: Duration,
    }

    const STEADY: Line = Line { quiet_after: Duration::MAX, lasts: Duration::MAX };
    /// Closed before the first order, which is sent a second after the start.
    const SHORT: Line = Line { lasts: Duration::from_millis(400), ..STEADY };

    fn same_quote(_: u32) -> (&'static str, Option<&'static str>) {
        ("42000", Some("42000.1"))
    }

    /// An exchange in this process. It sends the same quotes over two connections and takes no other ones. The receiver
    /// gets the time at which each is closed by either side.
    fn exchange(lines: [Line; 2], quotes: Quotes) -> (Source, Receiver<TsNs>) {
        let [ws, rest] = [(); 2].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
        let mut source = okx();
        source.websocket = format!("ws://{}", ws.local_addr().unwrap());
        source.rest = format!("http://{}", rest.local_addr().unwrap());
        let (closed, closes) = channel();
        std::thread::spawn(move || {
            let (mut stream, _) = rest.accept().unwrap();
            assert!(stream.read(&mut [0; 4_096]).unwrap() > 0);
            let body = r#"{"code":"0","msg":"","data":[{"instId":"BTC-USDT-SWAP","ctType":"linear","ctVal":"0.01","ctMult":"1","tickSz":"0.1","lotSz":"0.01","state":"live"}]}"#;
            let length = body.len();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}")
                .unwrap();
            let sockets = lines.map(|line| {
                let mut socket = tungstenite::accept(ws.accept().unwrap().0).unwrap();
                socket.read().unwrap();
                (line, socket)
            });
            let (started, first_ms) = (Instant::now(), SystemClock.now().ms());
            for (line, mut socket) in sockets {
                let closed = closed.clone();
                std::thread::spawn(move || {
                    for id in 1..u32::MAX {
                        std::thread::sleep((QUOTE_EVERY * id).saturating_sub(started.elapsed()));
                        let ms = first_ms + (QUOTE_EVERY * id).as_millis() as i64;
                        let (bid, ask) = quotes(id);
                        let ask = ask.map(|ask| format!(r#"["{ask}","500","0","5"]"#)).unwrap_or_default();
                        let quote = format!(
                            r#"{{"arg":{{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"}},"data":[{{"asks":[{ask}],"bids":[["{bid}","500","0","5"]],"ts":"{ms}","seqId":{id}}}]}}"#
                        );
                        if started.elapsed() > line.lasts {
                            break;
                        }
                        if started.elapsed() <= line.quiet_after && socket.send(Message::text(quote)).is_err()
                        {
                            break;
                        }
                    }
                    drop(socket);
                    let _ = closed.send(SystemClock.now());
                });
            }
        });
        (source, closes)
    }

    fn trade(out: &Path, seconds: u64, source: Source) -> Result<bool, String> {
        run(out, seconds, Some(source), None, &Strategies::examples(), &Cpus::default(), Duration::ZERO)
    }

    fn fills(out: &Path) -> Vec<Fill> {
        let lines = OrderLog::read(&Files::of(out).orders).unwrap();
        let fill = |line| if let LogLine::Filled { fill, .. } = line { Some(fill) } else { None };
        lines.into_iter().filter_map(fill).collect()
    }

    /// The quotes that the core got.
    fn quotes(out: &Path) -> Vec<Quote> {
        let quote = |input| match input {
            Recorded::Turn { input: Input::Market(Record::Quote(quote)), .. } => Some(quote),
            _ => None,
        };
        inputs_of(&Files::of(out)).unwrap().into_iter().filter_map(quote).collect()
    }

    /// Quotes go on after the core has stopped.
    #[test]
    fn live_market_data_after_the_end_is_not_an_error() {
        let out = tempfile::tempdir().unwrap();
        // How much it buys in three seconds depends on the machine.
        let (source, _closes) = exchange([STEADY; 2], same_quote);
        assert!(trade(out.path(), 3, source).is_ok());
    }

    /// The price is another one after the first connection is lost, so an old quote cannot fill at it.
    #[test]
    fn fills_go_on_at_new_prices_after_one_of_two_connections_is_lost() {
        let out = tempfile::tempdir().unwrap();
        let later = |id| if id <= 30 { same_quote(id) } else { ("41000", Some("41000.1")) };
        let (source, closes) = exchange([SHORT, STEADY], later);
        assert_eq!(trade(out.path(), 4, source), Ok(true));
        let lost = closes.recv().unwrap();
        let last = quotes(out.path()).pop().unwrap();
        assert!(
            last.ts_recv > lost.plus_s(2) && last.ask_price == Fixed(410_001 * Price::ONE / 10),
            "{last:?}"
        );
        let fills = fills(out.path());
        let after = fills.iter().filter(|fill| fill.ts_event > lost.plus_ms(300));
        assert!(after.clone().count() > 1 && after.clone().all(|f| f.price <= last.ask_price), "{fills:?}");
        assert_eq!(rerun(out.path(), &Strategies::examples()), Ok(true));
    }

    /// One connection is lost, and the other one tells that there are no asks any more. Two seconds later there are
    /// some, at a higher price.
    #[test]
    fn nothing_fills_while_one_side_of_the_book_is_empty() {
        let out = tempfile::tempdir().unwrap();
        let gone = |id| match id {
            ..=20 => same_quote(id),
            21..=120 => ("42000", None),
            _ => ("43000", Some("43000.1")),
        };
        let (source, _closes) = exchange([SHORT, STEADY], gone);
        assert_eq!(trade(out.path(), 5, source), Ok(true));
        let quotes = quotes(out.path());
        let (last, back) = (&quotes[19], &quotes[20]);
        assert_eq!((last.update_id, back.update_id), (20, 121));
        let fills = fills(out.path());
        assert!(fills.iter().any(|fill| fill.ts_event > back.ts_recv), "{fills:?}");
        // The next message comes 20 ms after the last quote.
        let is_right = |f: &Fill| f.ts_event < last.ts_recv.plus_ms(200) || f.ts_event >= back.ts_recv;
        assert!(
            fills.iter().all(is_right),
            "nothing between {} and {}: {fills:?}",
            last.ts_recv,
            back.ts_recv
        );
    }

    /// The connection stays open, and the next ping would be due seconds after the end.
    #[test]
    fn a_quiet_connection_does_not_hold_up_the_end() {
        let out = tempfile::tempdir().unwrap();
        let quiet = Line { quiet_after: Duration::from_millis(3_500), lasts: Duration::from_secs(20) };
        let (source, _closes) = exchange([quiet, STEADY], same_quote);
        let started = Instant::now();
        assert!(trade(out.path(), 3, source).is_ok());
        assert!(started.elapsed() < Duration::from_secs(6), "{:?} instead of 4 s", started.elapsed());
    }

    /// Files that cannot be written. The first one is needed before anything is connected.
    #[test]
    fn an_error_at_the_start_leaves_no_thread_behind() {
        for name in ["plan.json", "inputs.jsonl", "latency.jsonl"] {
            let out = tempfile::tempdir().unwrap();
            std::fs::create_dir(out.path().join(name)).unwrap();
            let rest = TcpListener::bind("127.0.0.1:0").unwrap();
            rest.set_nonblocking(true).unwrap();
            let (mut source, _closes) = exchange([STEADY; 2], same_quote);
            if name == "plan.json" {
                source.rest = format!("http://{}", rest.local_addr().unwrap());
            }
            let started = Instant::now();
            assert!(trade(out.path(), 30, source).is_err(), "{name}");
            assert!(started.elapsed() < Duration::from_secs(5), "{name}: {:?}", started.elapsed());
            assert!(rest.accept().is_err(), "{name}: it has connected");
        }
    }

    #[test]
    fn market_data_that_is_dropped_closes_both_connections() {
        let (source, closes) = exchange([STEADY; 2], same_quote);
        let (events, mut inbox) = inbox(InboxConfig::default());
        let (gateway, feed, venue) =
            paper_venue(VENUE, FEES, 0, events, inbox.add_feed(FEED_CAPACITY), || SystemClock.now());
        let end = SystemClock.now().plus_s(60);
        let market = live_market(&source, feed, end, &Cpus::default()).unwrap();
        // The exchange sends once both are subscribed.
        assert!(matches!(inbox.next(Duration::from_secs(10)), tp_runtime::Next::Item(_)));
        let dropped = SystemClock.now();
        drop(market);
        for _ in 0..2 {
            let closed = closes.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(closed.since(dropped) < 2 * time::NS_PER_S);
        }
        // The core is still there, and only the gateway keeps the exchange thread.
        drop(gateway);
        venue.join().unwrap();
    }

    /// Inputs that are not complete do not show that the journal is the same.
    #[test]
    fn a_recording_without_its_end_does_not_pass() {
        let out = tempfile::tempdir().unwrap();
        let (source, _closes) = exchange([STEADY; 2], same_quote);
        let strategies = Strategies::examples();
        assert!(trade(out.path(), 3, source).is_ok());
        let files = Files::of(out.path());
        let inputs = inputs_of(&files).unwrap();
        let is_same =
            |inputs: &[Recorded]| is_same_journal(inputs, &feed_again(&files, inputs, &strategies).unwrap());
        assert!(is_same(&inputs));
        assert!(!is_same(&inputs[..inputs.len() - 1]), "without the end");
        assert!(!is_same(&inputs[..inputs.len() / 2]));
        let second = inputs.iter().rposition(|input| matches!(input, Recorded::Started { .. })).unwrap();
        let cut = &inputs[..=second];
        assert!(!is_same(cut));
        let again = feed_again(&files, cut, &strategies).unwrap();
        assert!(again.difference.is_none() && again.same > 0 && again.unchecked > 0, "{again:?}");
        // The first core was killed, too.
        let first_end = inputs.iter().position(|input| *input == Recorded::End).unwrap();
        let without = [&inputs[..first_end], &inputs[first_end + 1..]].concat();
        assert!(!is_same(&without));
    }

    /// A quote that goes back, or a trade ID in two rows, does not pass.
    #[test]
    fn rows_that_came_twice_are_noticed() {
        let market = Market::generate(1, VENUE, &tp_synth::default_symbols(), TsNs(0), TsNs(0).plus_s(600));
        let record = |record| Recorded::Turn { now: TsNs(0), input: Input::Market(record) };
        let mut inputs: Vec<Recorded> = market.records().into_iter().map(record).collect();
        assert!(has_each_row_once(&inputs, &[]) && !has_each_row_once(&[], &[]));
        let is_trade = |input: &&Recorded| {
            matches!(input, Recorded::Turn { input: Input::Market(Record::Trade(_)), .. })
        };
        let is_quote = |input: &&Recorded| {
            matches!(input, Recorded::Turn { input: Input::Market(Record::Quote(_)), .. })
        };
        for again in [inputs.iter().find(is_trade).cloned(), inputs.iter().find(is_quote).cloned()] {
            inputs.push(again.unwrap());
            assert!(!has_each_row_once(&inputs, &[]));
            inputs.pop();
        }
    }

    /// A row of the exchange: the connection, the first and the last number, and the exchange time in milliseconds.
    #[derive(Clone, Copy)]
    enum Sent {
        Quote(u8, u64, i64),
        /// One without asks.
        Empty(u8, u64, i64),
        Trade(u8, u64, u64, i64),
    }

    /// What the arbiter passes on of these rows, after a first quote and trade.
    fn arbitrate(sent: &[Sent]) -> (Vec<Recorded>, Vec<Restart>) {
        let mut arbiter = LineArbiter::new(VENUE);
        let mut feed = |line, entry: JournalEntry| arbiter.feed(line, &entry);
        let signal = |kind| JournalEntry::Signal(Signal { ts_recv: TsNs(0), kind });
        for line in [0, 1] {
            let streams = [Channel::Trades, Channel::Quotes].map(|c| StreamKey::new(VENUE, c, "BTC-USDT"));
            feed(line, signal(SignalKind::ProcessStart { streams: streams.into() }));
        }
        for line in [0, 1] {
            feed(line, signal(SignalKind::Connected { conn: 1 }));
        }
        let (mut inputs, mut restarts) = (vec![], vec![]);
        for (nth, row) in sent.iter().enumerate() {
            let quote = |id, ms, asks| {
                format!(
                    r#"{{"arg":{{"channel":"bbo-tbt","instId":"BTC-USDT"}},"data":[{{"asks":[{asks}],"bids":[["99","1","0","1"]],"ts":"{ms}","seqId":{id}}}]}}"#
                )
            };
            let (line, text) = match *row {
                Sent::Quote(line, id, ms) => (line, quote(id, ms, r#"["101","1","0","1"]"#)),
                Sent::Empty(line, id, ms) => (line, quote(id, ms, "")),
                Sent::Trade(line, first, last, ms) => {
                    let count = last - first + 1;
                    let text = format!(
                        r#"{{"arg":{{"channel":"trades","instId":"BTC-USDT"}},"data":[{{"instId":"BTC-USDT","tradeId":"{last}","px":"100","sz":"1","side":"buy","ts":"{ms}","count":"{count}"}}]}}"#
                    );
                    (line, text)
                }
            };
            let origin = Origin::Ws { conn: 1, seq: nth as u64 };
            let frame = RawFrame { ts_recv: TsNs(nth as i64), origin, payload: text.into_bytes() };
            let passed = feed(line, JournalEntry::Frame(frame));
            restarts.extend(passed.restarts);
            let turn = |record| Recorded::Turn { now: TsNs(0), input: Input::Market(record) };
            inputs.extend(passed.records.into_iter().map(turn));
        }
        (inputs, restarts)
    }

    /// The numbers that the core got, without the quote that comes first here.
    fn numbers(inputs: &[Recorded]) -> Vec<u64> {
        let number = |input: &Recorded| match input {
            Recorded::Turn { input: Input::Market(Record::Quote(quote)), .. } => quote.update_id,
            Recorded::Turn { input: Input::Market(Record::Trade(trade)), .. } => trade.trade_id,
            other => panic!("{other:?}"),
        };
        inputs[1..].iter().map(number).collect()
    }

    /// The check starts over where the arbiter saw that the exchange restarted its numbers, and only there.
    #[test]
    fn restarted_numbers_are_neither_old_nor_copies() {
        use Sent::*;
        let trade = |line, id, ms| Trade(line, id, id, ms);
        let right: [(&[Sent], &[u64], usize); 7] = [
            (&[Quote(0, 1_000, 10), Quote(1, 3, 20), Quote(0, 4, 30)], &[1_000, 3, 4], 1),
            // The restart itself is a quote that the core does not get.
            (&[Quote(0, 4, 10), Empty(0, 3, 20), Quote(0, 4, 22)], &[4, 4], 1),
            (&[trade(0, 1, 10), trade(0, 2, 12), trade(0, 1, 20)], &[1, 2, 1], 1),
            // Only line 1 could still have delivered the first 2.
            (&[trade(0, 1, 10), trade(0, 3, 12), trade(0, 2, 20), trade(0, 3, 22)], &[1, 3, 2, 3], 1),
            (&[trade(0, 1, 10), trade(0, 3, 12), trade(1, 2, 11), trade(1, 3, 12)], &[1, 3, 2], 0),
            (&[trade(0, 9, 10), trade(0, 1, 20), trade(0, 2, 21), trade(0, 1, 30)], &[9, 1, 2, 1], 2),
            (
                &[
                    trade(0, 999, 620),
                    trade(0, 1_000, 640),
                    trade(0, 3, 660),
                    trade(0, 999, 620),
                    trade(0, 4, 700),
                ],
                &[999, 1_000, 3, 4],
                1,
            ),
        ];
        for (sent, expected, times) in right {
            let (inputs, restarts) = arbitrate(&[&[Quote(0, 1, 1)], sent].concat());
            assert_eq!((numbers(&inputs), restarts.len()), (expected.to_vec(), times));
            assert!(has_each_row_once(&inputs, &restarts), "{expected:?}");
            // The core does not get what comes while it is started again.
            for left_out in 1..inputs.len() {
                let some = [&inputs[..left_out], &inputs[left_out + 1..]].concat();
                assert!(has_each_row_once(&some, &restarts), "{expected:?} without row {left_out}");
            }
            // Any row once more is noticed, wherever it comes.
            for (nth, row) in inputs.iter().enumerate() {
                for at in nth + 1..=inputs.len() {
                    let more = [&inputs[..at], std::slice::from_ref(row), &inputs[at..]].concat();
                    assert!(!has_each_row_once(&more, &restarts), "{expected:?}: row {nth} again at {at}");
                }
            }
            // Without the restart, a lower trade could still fill a hole, but not with a number that was there already.
            let is_twice = (1..expected.len()).any(|at| expected[..at].contains(&expected[at]));
            let is_wrong = times > 0 && (is_twice || matches!(sent[0], Quote(..)));
            assert_eq!(has_each_row_once(&inputs, &[]), !is_wrong, "{expected:?} without a restart");
        }
    }

    /// The restarts of one stream say nothing about another one.
    #[test]
    fn a_quote_that_goes_back_without_a_restart_is_noticed() {
        use Sent::*;
        let (quotes, _) = arbitrate(&[Quote(0, 1_000, 10)]);
        let (lower, _) = arbitrate(&[Quote(0, 999, 20)]);
        let inputs = [quotes, lower].concat();
        assert!(!has_each_row_once(&inputs, &[]));
        let restart = |channel| {
            let stream = StreamKey::new(VENUE, channel, "BTC-USDT");
            [Restart { stream, before: TsNs::from_ms(10) }]
        };
        assert!(!has_each_row_once(&inputs, &restart(Channel::Trades)));
        assert!(has_each_row_once(&inputs, &restart(Channel::Quotes)));
        let (first, _) = arbitrate(&[Quote(0, 1, 1), Trade(0, 10, 12, 10)]);
        let (second, _) = arbitrate(&[Trade(0, 12, 14, 11)]);
        assert!(!has_each_row_once(&[first, second].concat(), &[]), "a part of a row again");
    }

    /// Loses both connections before the first order, and they do not come back. `None` if this machine was too slow for
    /// that order of events.
    fn lose_the_connections_first() -> Option<(Result<bool, String>, Vec<Fill>)> {
        let out = tempfile::tempdir().unwrap();
        let (source, _closes) = exchange([SHORT; 2], same_quote);
        let result = trade(out.path(), 2, source);
        let lines = OrderLog::read(&Files::of(out.path()).orders).unwrap();
        let first_order = lines.iter().find_map(|line| match line {
            LogLine::Intent { ts, .. } => Some(*ts),
            _ => None,
        })?;
        let last_quote = quotes(out.path()).pop()?.ts_recv;
        (last_quote.plus_ms(200) < first_order).then(|| (result, fills(out.path())))
    }

    #[test]
    fn nothing_fills_after_both_connections_for_market_data_are_lost() {
        let (result, fills) = (0..10).find_map(|_| lose_the_connections_first()).unwrap();
        assert_eq!(result, Ok(false), "nothing could be bought");
        assert_eq!(fills, []);
    }
}
