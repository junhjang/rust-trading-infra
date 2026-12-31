//! `tp burst`: a load test. Market data comes faster than the core can handle it, while a mock exchange fills every
//! order at once and the strategy answers each fill with the next order.
//!
//! Shows how long quotes and orders wait. The core, the order engine, the journal and the recording of the inputs are
//! the ones of `tp paper`.

use crate::cpus::Cpus;
use crate::paper::FEED_CAPACITY;
use crate::trade::engine_config;
use crate::{latency, table};
use clap::Args;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tp_collector::{Clock, SystemClock};
use tp_execution::{
    AccountSnapshot, ConfigError, EngineConfig, LogError, LogLine, OrderLog, VenueEvent, VenueRequest,
};
use tp_limits::BudgetConfig;
use tp_runtime::{
    Core, EventSender, FeedSender, Gateway, Inbox, InboxConfig, Input, InputLog, Journal, LatencyLine,
    LatencyLog, Node, NodeError, Recorded, Wires, inbox, read_inputs, read_latency,
};
use tp_schema::*;
use tp_strategy::{Desk, Draft, OrderIds, Strategy};
use tp_telemetry::{Delays, LatencySummary};

const VENUE: Venue = Venue::Okx;
const SYMBOL: &str = "BTC-USDT-SWAP";
/// Orders at the start that are not counted.
const WARM_UP: u64 = 1_000;
/// A run that is not done by then has failed.
const LIMIT_S: i64 = 600;
/// All of these are in memory at once. This many take a few hundred megabytes.
const MOST_WAITING: u64 = 1_000_000;
/// Every quote is a line in the file of recorded inputs, and all lines are read at the end. A run with more has failed.
const MOST_QUOTES: u64 = 10_000_000;
/// The ID of a quote has the number of its feed in the bits from here on, and its own number within the feed below.
const FEED_SHIFT: u32 = 48;

#[derive(Args)]
pub struct Options {
    /// How many orders to measure
    #[arg(long, default_value_t = 10_000, value_parser = clap::value_parser!(u64).range(1..))]
    orders: u64,
    /// Threads that send quotes
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u16).range(1..=64))]
    feeds: u16,
    /// How many quotes are kept waiting for the core, at most 1000000
    #[arg(long, default_value_t = 200_000, value_parser = clap::value_parser!(u64).range(1..=MOST_WAITING))]
    waiting: u64,
    /// The mock exchange waits this many microseconds before each fill
    #[arg(long, default_value_t = 20)]
    pause_us: u64,
    /// Keep the order journal, the recorded inputs and the delays in this directory. Must not contain any of them
    #[arg(long)]
    out: Option<PathBuf>,
    #[command(flatten)]
    cpus: Cpus,
}

fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// Places the first order on the first quote, and each further one when the order before is filled.
struct Chain {
    /// Quotes seen so far. The market data threads read it to keep enough of them waiting.
    seen: Arc<AtomicU64>,
    prices: Option<(Price, Price)>,
    is_due: bool,
    placed: u64,
    wanted: u64,
}

impl Chain {
    fn new(wanted: u64, seen: Arc<AtomicU64>) -> Chain {
        Chain { seen, prices: None, is_due: true, placed: 0, wanted }
    }
}

impl Strategy for Chain {
    fn id(&self) -> StrategyId {
        "chain".into()
    }

    fn observe(&mut self, record: &Record) {
        if let Record::Quote(quote) = record {
            self.prices = Some((quote.bid_price, quote.ask_price));
            self.seen.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn on_order(&mut self, update: &OrderUpdate, _: TsNs) {
        self.is_due |= matches!(update, OrderUpdate::Filled(_));
    }

    fn decide(&mut self, desk: &mut Desk<'_>) {
        let Some((bid, ask)) = self.prices.filter(|_| self.is_due && self.placed < self.wanted) else {
            return;
        };
        let (side, price) = if self.placed.is_multiple_of(2) { (Side::Buy, ask) } else { (Side::Sell, bid) };
        desk.submit(Draft {
            venue: VENUE,
            symbol: SYMBOL.into(),
            side,
            price,
            qty: Fixed(Qty::ONE / 100),
            tif: TimeInForce::Gtc,
            reduce_only: false,
        });
        self.is_due = false;
        self.placed += 1;
    }
}

fn core(lines: &[LogLine], ids: OrderIds, chain: Chain) -> Result<Core, ConfigError> {
    // The rate limit is not what is measured here.
    let budget = BudgetConfig { official_limit: Some(1_000_000_000), window_ns: time::NS_PER_MINUTE };
    let config = EngineConfig { budget, ..engine_config(VENUE) };
    Core::restore(vec![(config, lines)], vec![Box::new(chain)], ids)
}

/// What the journal and the gateway saw. Both are used by the thread of the core.
#[derive(Default)]
struct Seen {
    /// The last order whose line is in the journal file.
    written: Cell<Option<OrderId>>,
    /// Orders that were handed over before their line was written.
    unwritten: Cell<u64>,
    ask: Cell<Option<u64>>,
}

struct WatchedJournal(OrderLog, Rc<Seen>);

impl Journal for WatchedJournal {
    fn append(&mut self, line: &LogLine) -> Result<(), LogError> {
        self.0.append(line)?;
        if let LogLine::Intent { order, .. } = line {
            self.1.written.set(Some(order.id));
        }
        Ok(())
    }
}

/// One clock for all threads, which never goes back.
#[derive(Clone, Copy)]
struct Stopwatch {
    started: Instant,
    wall: TsNs,
}

impl Stopwatch {
    fn start() -> Stopwatch {
        Stopwatch { started: Instant::now(), wall: SystemClock.now() }
    }

    fn now(&self) -> TsNs {
        self.wall.plus_ns(self.started.elapsed().as_nanos() as i64)
    }
}

/// Hands orders to the mock exchange, with the time.
struct ToExchange {
    orders: Sender<(TsNs, NewOrder)>,
    clock: Stopwatch,
    seen: Rc<Seen>,
}

impl Gateway for ToExchange {
    fn send(&mut self, request: VenueRequest) {
        match request {
            VenueRequest::Place { order, .. } => {
                let now = self.clock.now();
                if self.seen.written.get() != Some(order.id) {
                    self.seen.unwritten.set(self.seen.unwritten.get() + 1);
                }
                // If the exchange thread is gone, it has seen enough orders.
                let _ = self.orders.send((now, order));
            }
            VenueRequest::Snapshot { ask, .. } => self.seen.ask.set(Some(ask)),
            _ => {}
        }
    }
}

/// What the threads share. `Relaxed` is enough for all of it: the counts only keep enough quotes waiting, so an old value
/// does no harm, `is_over` only ends loops, and the results are read after the threads were joined.
#[derive(Default)]
struct Flood {
    /// Quotes that all feeds have sent.
    pushed: AtomicU64,
    /// Quotes that the strategy has seen.
    seen: Arc<AtomicU64>,
    is_over: AtomicBool,
}

impl Flood {
    fn is_over(&self) -> bool {
        self.is_over.load(Ordering::Relaxed)
    }

    fn end(&self) {
        self.is_over.store(true, Ordering::Relaxed);
    }

    /// The mock exchange. Fills every order after `pause`, until there were `wanted` or the flood is over. Returns the
    /// times from sending a fill until the order that answers it was handed over.
    fn exchange(
        &self,
        orders: &Receiver<(TsNs, NewOrder)>,
        events: &EventSender<Input>,
        wanted: u64,
        pause: Duration,
        clock: Stopwatch,
    ) -> Delays {
        let (mut delays, mut filled_at) = (Delays::default(), None);
        for (number, (handed_at, order)) in (1..=wanted).zip(orders) {
            if number > WARM_UP {
                delays.record(filled_at, handed_at);
            }
            let received = Instant::now();
            while received.elapsed() < pause && !self.is_over() {
                std::hint::spin_loop();
            }
            if self.is_over() {
                break;
            }
            let ts_event = clock.now();
            filled_at = Some(ts_event);
            let fill = Fill {
                id: order.id,
                fill_id: number,
                venue: VENUE,
                symbol: order.symbol,
                side: order.side,
                price: order.price,
                qty: order.qty,
                fee: Money::ZERO,
                liquidity: Liquidity::Taker,
                ts_event,
            };
            if events.send(Input::Venue(VENUE, VenueEvent::Fill(fill))).is_err() {
                break;
            }
        }
        delays
    }

    /// One market data thread. Sends quotes whenever fewer than `waiting` are on their way to the core, until the flood
    /// is over. Returns how many.
    fn feed(&self, number: u16, mut feed: FeedSender<Input>, waiting: u64, clock: Stopwatch) -> u64 {
        let mut sent = 0;
        while !self.is_over() {
            let pushed = self.pushed.load(Ordering::Relaxed);
            if pushed >= MOST_QUOTES {
                self.end();
            }
            if pushed.saturating_sub(self.seen.load(Ordering::Relaxed)) >= waiting {
                std::hint::spin_loop();
                continue;
            }
            let quote = quote(number, sent + 1, clock.now());
            if feed.push(Input::Market(Record::Quote(quote))).is_err() {
                break;
            }
            sent += 1;
            self.pushed.fetch_add(1, Ordering::Relaxed);
        }
        sent
    }
}

/// Each feed counts its quotes from 1.
fn quote(feed: u16, number: u64, now: TsNs) -> Quote {
    Quote {
        venue: VENUE,
        symbol: SYMBOL.into(),
        ts_event: Some(now),
        ts_recv: now,
        update_id: u64::from(feed) << FEED_SHIFT | number,
        bid_price: Fixed(42_000 * Price::ONE),
        bid_qty: Fixed(Qty::ONE),
        ask_price: Fixed(42_000 * Price::ONE + Price::ONE / 10),
        ask_qty: Fixed(Qty::ONE),
        flags: Flags::NONE,
    }
}

struct Files {
    orders: PathBuf,
    inputs: PathBuf,
    latency: PathBuf,
}

impl Files {
    /// Creates empty files. Fails if one of them is there already, and leaves it as it is.
    fn create(out: &Path) -> Result<Files, String> {
        let files = Files {
            orders: out.join("orders.jsonl"),
            inputs: out.join("inputs.jsonl"),
            latency: out.join(latency::FILE),
        };
        let all = [&files.orders, &files.inputs, &files.latency];
        if let Some(old) = all.iter().find(|path| path.exists()) {
            return Err(format!("{} already exists, choose another --out", old.display()));
        }
        std::fs::create_dir_all(out).map_err(text)?;
        for path in all {
            File::create_new(path).map_err(|e| format!("{}: {e}", path.display()))?;
        }
        Ok(files)
    }
}

/// What came out of the run.
struct Ended {
    /// How many quotes each feed sent.
    sent: Vec<u64>,
    spilled: u64,
    unwritten: u64,
    /// From sending a fill until the next order was handed over.
    order: Delays,
}

pub fn run(options: &Options) -> Result<bool, String> {
    let Options { orders, feeds, waiting, .. } = options;
    let wanted = orders.checked_add(WARM_UP).ok_or_else(|| format!("{orders} orders are too many"))?;
    let temporary = tempfile::tempdir().map_err(text)?;
    let files = Files::create(options.out.as_deref().unwrap_or(temporary.path()))?;
    options.cpus.apply_shared()?;
    let threads = if *feeds == 1 { "thread" } else { "threads" };
    say!("Flooding the core with quotes from {feeds} {threads}. About {waiting} are always waiting.");
    say!(
        "A mock exchange fills every order at once, and the strategy answers each fill with the next order.\n"
    );
    let ended = flood(options, &files, wanted)?;
    let quotes = ended.sent.iter().sum();
    let (quote, fill) = delays(&files.latency)?;
    // Without this, a table of a few orders would look like one of all.
    let measured = [&quote, &fill, &ended.order].map(|delays| delays.summary().count);
    if measured != [quotes, *orders, *orders] {
        return Err(format!(
            "measured {measured:?} quotes, fills and orders, not {quotes}, {orders} and {orders}"
        ));
    }
    say!("{orders} orders after {WARM_UP} that were not counted, {} quotes", table::count(quotes));
    show(&quote, &fill, &ended.order);
    say!("");
    let is_right = grade(&files, wanted, &ended)?;
    say!(
        "\nThe exchange is a mock in this process: no network and no matching. Times depend on the machine."
    );
    Ok(is_right)
}

/// Starts all threads, and ends them again even if something fails.
fn flood(options: &Options, files: &Files, wanted: u64) -> Result<Ended, String> {
    let clock = Stopwatch::start();
    let (events, mut inbox) = inbox(InboxConfig::default());
    let flood = Arc::new(Flood::default());
    let feeds: Vec<JoinHandle<Result<u64, String>>> = (0..options.feeds)
        .map(|number| {
            let (feed, flood) = (inbox.add_feed(FEED_CAPACITY), Arc::clone(&flood));
            let (cpus, waiting) = (options.cpus.clone(), options.waiting);
            std::thread::spawn(move || {
                cpus.pin_feed(number.into())?;
                Ok(flood.feed(number, feed, waiting, clock))
            })
        })
        .collect();
    let (to_exchange, handed) = channel();
    let (pause, shared) = (Duration::from_micros(options.pause_us), Arc::clone(&flood));
    let exchange = std::thread::spawn(move || {
        let delays = shared.exchange(&handed, &events, wanted, pause, clock);
        shared.end();
        delays
    });

    let seen = Rc::new(Seen::default());
    let gateway = ToExchange { orders: to_exchange, clock, seen: Rc::clone(&seen) };
    let chain = Chain::new(wanted, Arc::clone(&flood.seen));
    // The node is gone afterwards, so the exchange does not wait for more orders.
    let ran = connected(files, gateway, chain)
        .and_then(|node| play(options, node, &mut inbox, &flood, &feeds, clock));
    flood.end();
    let order = exchange.join().map_err(|_| "the exchange thread panicked")?;
    let sent = feeds
        .into_iter()
        .map(|feed| feed.join().map_err(|_| "a market data thread panicked")?)
        .collect::<Result<Vec<_>, _>>()?;
    ran?;
    if flood.pushed.load(Ordering::Relaxed) >= MOST_QUOTES {
        let most = table::count(MOST_QUOTES);
        return Err(format!("stopped after {most} quotes, try fewer --orders or a shorter --pause-us"));
    }
    Ok(Ended { sent, spilled: inbox.spilled(), unwritten: seen.unwritten.get(), order })
}

/// A node that is ready for orders.
fn connected(files: &Files, gateway: ToExchange, chain: Chain) -> Result<Node, String> {
    let (clock, seen) = (gateway.clock, Rc::clone(&gateway.seen));
    let (log, _) = OrderLog::open(&files.orders).map_err(text)?;
    let ids = OrderIds::random();
    let inputs = InputLog::open(&files.inputs).map_err(text)?;
    inputs.push(Recorded::Started { ids: ids.clone(), lines: BTreeMap::from([(VENUE, 0)]) });
    let core = core(&[], ids, chain).map_err(text)?;
    let wires = Wires { log: Box::new(WatchedJournal(log, Rc::clone(&seen))), gateway: Box::new(gateway) };
    let alert = |ts: TsNs, venue: Venue, what: &str| say!("  [alert] {ts} {venue}: {what}");
    let mut node =
        Node::new(core, BTreeMap::from([(VENUE, wires)]), Box::new(move || clock.now()), Box::new(alert));
    node.record_to(inputs);
    node.measure_to(LatencyLog::open(&files.latency).map_err(text)?);

    node.turn(Input::Venue(VENUE, VenueEvent::Connected)).map_err(text)?;
    let ask = seen.ask.get().ok_or("the engine did not ask for a snapshot")?;
    let snapshot = AccountSnapshot { ask, as_of: clock.now(), ..AccountSnapshot::default() };
    node.turn(Input::Venue(VENUE, VenueEvent::Snapshot(snapshot))).map_err(text)?;
    Ok(node)
}

/// Runs until every order is filled and the core has taken every quote, and closes the files.
fn play(
    options: &Options,
    mut node: Node,
    inbox: &mut Inbox<Input>,
    flood: &Flood,
    feeds: &[JoinHandle<Result<u64, String>>],
    clock: Stopwatch,
) -> Result<(), String> {
    let deadline = clock.wall.plus_s(LIMIT_S);
    let too_late = || format!("not done after {LIMIT_S} seconds");
    while flood.pushed.load(Ordering::Relaxed) < options.waiting {
        if clock.now() >= deadline {
            return Err(too_late());
        }
        if feeds.iter().any(JoinHandle::is_finished) {
            return Err("a market data thread ended early".into());
        }
        std::thread::yield_now();
    }
    options.cpus.pin_core()?;
    match node.run(inbox, deadline) {
        // The exchange and the market data threads are done, and nothing is left.
        Err(NodeError::InputsGone) => {}
        Err(e) => return Err(text(e)),
        Ok(()) => return Err(too_late()),
    }
    node.finish().map_err(text)
}

/// How long quotes and fills waited for the core, from the file of delays.
fn delays(latency: &Path) -> Result<(Delays, Delays), String> {
    let (mut quote, mut fill, mut fills) = (Delays::default(), Delays::default(), 0);
    for line in read_latency(latency).map_err(|e| format!("{}: {e}", latency.display()))? {
        match line {
            LatencyLine::Feed { wait, .. } => quote.merge(&wait),
            LatencyLine::Fill { ts_event, ts_taken, .. } => {
                fills += 1;
                if fills > WARM_UP {
                    fill.record(ts_event, ts_taken);
                }
            }
            LatencyLine::Request(_) => {}
        }
    }
    Ok((quote, fill))
}

fn show(quote: &Delays, fill: &Delays, order: &Delays) {
    let row = |name: &str, way: &str, delays: &Delays| {
        let LatencySummary { p50_ns, p99_ns, p999_ns, max_ns, .. } = delays.summary();
        let [p50, p99, p999, max] =
            [p50_ns, p99_ns, p999_ns, Some(max_ns)].map(|ns| ns.map_or("-".into(), table::delay));
        [name.into(), way.into(), p50, p99, p999, max]
    };
    let rows = [
        ["", "", "p50", "p99", "p99.9", "max"].map(String::from),
        row("quote", "sent -> taken by the core", quote),
        row("fill", "sent -> taken by the core", fill),
        row("order", "fill sent -> request handed over", order),
    ];
    table::print(&rows, [true, true, false, false, false, false]);
}

/// Every quote has to be among the inputs once, in the order of its feed. `sent` is how many each feed sent.
fn check_quotes(inputs: &[Recorded], sent: &[u64]) -> Result<(), String> {
    let mut last = vec![0; sent.len()];
    for input in inputs {
        let Recorded::Turn { input: Input::Market(Record::Quote(quote)), .. } = input else { continue };
        let (feed, number) = (quote.update_id >> FEED_SHIFT, quote.update_id & ((1 << FEED_SHIFT) - 1));
        let Some(last) = last.get_mut(feed as usize) else {
            return Err(format!("A quote came from feed {feed}, which does not exist"));
        };
        if number != *last + 1 {
            return Err(format!("In feed {feed}, quote {number} came after quote {last}"));
        }
        *last = number;
    }
    match last.iter().zip(sent).enumerate().find(|(_, (last, sent))| last != sent) {
        Some((feed, (last, sent))) => Err(format!("Only {last} of {sent} quotes of feed {feed} came")),
        None => Ok(()),
    }
}

fn grade(files: &Files, orders: u64, ended: &Ended) -> Result<bool, String> {
    let (inputs, _) = read_inputs(&files.inputs).map_err(|e| format!("{}: {e}", files.inputs.display()))?;
    let lines = OrderLog::read(&files.orders).map_err(text)?;
    let written = lines.iter().filter(|line| matches!(line, LogLine::Intent { .. })).count() as u64;
    let total = lines.len();
    let again = tp_runtime::rerun(&inputs, &BTreeMap::from([(VENUE, lines)]), |lines, ids| {
        core(lines.get(&VENUE).copied().unwrap_or_default(), ids, Chain::new(orders, Arc::default()))
    })
    .map_err(text)?;

    let Ended { sent, spilled, unwritten, .. } = ended;
    let [quotes, spilled] = [sent.iter().sum(), *spilled].map(table::count);
    let same = table::count(again.same as u64);
    let checks = [
        match check_quotes(&inputs, sent) {
            Ok(()) => (
                format!(
                    "All {quotes} quotes reached the core once and in the order of their thread, {spilled} of them \
                     through a spill queue"
                ),
                true,
            ),
            Err(why) => (why, false),
        },
        match (*unwritten, written == orders) {
            (0, true) => {
                ("Every order was in the journal file before its request was handed over".into(), true)
            }
            _ => {
                (format!("{written} of {orders} orders in the journal, {unwritten} of them too late"), false)
            }
        },
        match &again.difference {
            _ if inputs.last() != Some(&Recorded::End) => {
                ("The recording of the inputs is cut off".into(), false)
            }
            None if again.same == total => {
                (format!("Fed the recorded inputs again: {same} journal lines the same"), true)
            }
            None => (format!("Fed the recorded inputs again: only {same} of {total} journal lines"), false),
            Some(d) => {
                (format!("Fed the recorded inputs again: line {} of the journal differs", d.line), false)
            }
        },
    ];
    for (says, holds) in &checks {
        say!("[{}] {says}", if *holds { " OK " } else { "FAIL" });
    }
    Ok(checks.iter().all(|(_, holds)| *holds))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn recorded(quotes: &[(u16, u64)]) -> Vec<Recorded> {
        let turn = |(feed, number): &(u16, u64)| {
            let quote = quote(*feed, *number, TsNs(0));
            Recorded::Turn { now: TsNs(0), input: Input::Market(Record::Quote(quote)) }
        };
        quotes.iter().map(turn).collect()
    }

    #[test]
    fn a_lost_quote_is_noticed_although_another_came_twice() {
        let check = |quotes: &[(u16, u64)]| check_quotes(&recorded(quotes), &[3, 2]).is_ok();
        assert!(check(&[(0, 1), (1, 1), (0, 2), (0, 3), (1, 2)]));
        assert!(!check(&[(0, 1), (1, 1), (0, 1), (0, 3), (1, 2)]), "the same number of quotes");
        assert!(!check(&[(0, 1), (0, 3), (0, 2), (1, 1), (1, 2)]), "in another order");
        assert!(!check(&[(0, 1), (1, 1), (0, 2), (0, 3)]), "the last one is missing");
        assert!(!check(&[(0, 1), (0, 2), (0, 3), (1, 1), (1, 2), (2, 1)]), "nobody sent it");
    }

    #[test]
    fn files_of_an_earlier_run_are_left_alone() {
        for name in ["orders.jsonl", "inputs.jsonl", latency::FILE] {
            let dir = tempfile::tempdir().unwrap();
            let old = dir.path().join(name);
            std::fs::write(&old, "earlier").unwrap();
            assert!(Files::create(dir.path()).err().unwrap().contains(name));
            assert_eq!(std::fs::read_to_string(&old).unwrap(), "earlier");
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1, "nothing was added");
        }
        let dir = tempfile::tempdir().unwrap();
        assert!(Files::create(dir.path()).is_ok() && Files::create(dir.path()).is_err());
    }
}
