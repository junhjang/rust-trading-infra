//! `tp paper`: paper trading in real time. Market data is synthetic, or public OKX data
//! with `--live`. Fills are always simulated.
//!
//! Throws the core away halfway and starts a new one from the journal on disk alone. At the end, compares the result
//! with the simulated exchange.

use crate::backtest;
use crate::collect::{Loud, NEEDS_TLS, Source};
use crate::cpus::Cpus;
use crate::latency;
use crate::strategies::{Settings, Strategies};
use crate::trade::engine_config;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::thread::JoinHandle;
use std::time::Duration;
use tp_backtest::{Fees, PaperFeed, PaperGateway, SimVenue, paper_venue};
use tp_collector::{Clock, SystemClock};
use tp_execution::{Operator, OrderLog, VenueEvent};
use tp_runtime::{
    Core, EventSender, FeedSender, Inbox, InboxConfig, Input, InputLog, LatencyLog, Node, Recorded, Rerun,
    Wires, inbox, read_inputs,
};
use tp_schema::*;
use tp_strategy::examples::Slicer;
use tp_strategy::{OrderIds, Strategy};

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
/// Records that fit in the ring buffer between the market data thread and the core.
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
    let (events, market, inbox) = open_inbox(spin);
    let clock = || SystemClock.now();
    let answer_ns = ANSWER_MS * time::NS_PER_MS;
    let (gateway, feed, venue) = paper_venue(VENUE, FEES, answer_ns, events, market, clock);
    let market = match live {
        Some(source) => live_market(&source, feed, end, cpus.clone())?,
        None => synthetic_market(feed, start, end, cpus.clone()),
    };
    // Buys during the first two thirds of the time. The core is thrown away within this period.
    let every_ns = SLICE_EVERY_MS * time::NS_PER_MS;
    let slices = (seconds * time::NS_PER_S * 2 / 3 / every_ns).max(1);
    let plan = named.unwrap_or(Plan::Slices { start, every_ns, slices });
    std::fs::write(&files.plan, serde_json::to_vec(&plan).map_err(text)?).map_err(text)?;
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
    drop(desk);
    market.join().map_err(|_| "the market data thread panicked")?;
    let truth = venue.join().map_err(|_| "the exchange thread panicked")?;
    let is_right = grade(&truth, &ended, wanted);
    say!("\nWhere the time went: tp latency --out {}", out.display());
    Ok(is_right)
}

/// The inbox of the core.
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

/// Feeds the recorded inputs of a paper trading run to a new core, and compares the orders.
pub fn rerun(out: &Path, strategies: &Strategies) -> Result<bool, String> {
    let files = Files::of(out);
    let read = |path: &Path| std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()));
    let plan: Plan = serde_json::from_slice(&read(&files.plan)?).map_err(text)?;
    let (inputs, _) = read_inputs(&files.inputs).map_err(|e| format!("{}: {e}", files.inputs.display()))?;
    let lines = OrderLog::read(&files.orders).map_err(text)?;
    plan.strategies(strategies)?;
    let make = |lines: BTreeMap<Venue, &[_]>, ids| {
        let accounts = lines.into_iter().map(|(venue, lines)| (engine_config(venue), lines)).collect();
        // It could be made a moment ago.
        Core::restore(accounts, plan.strategies(strategies).unwrap_or_default(), ids)
    };
    let result = tp_runtime::rerun(&inputs, &BTreeMap::from([(VENUE, lines)]), make).map_err(text)?;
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

/// `wanted` is what the example should buy at most.
fn grade(truth: &SimVenue, ended: &Ended, wanted: Option<Qty>) -> bool {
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
    say!("");
    for (says, holds) in &checks {
        say!("[{}] {says}", if *holds { " OK " } else { "FAIL" });
    }
    checks.iter().all(|(_, holds)| *holds)
}

/// Sends randomly generated market data at its scheduled times.
fn synthetic_market(mut feed: PaperFeed, start: TsNs, end: TsNs, cpus: Cpus) -> JoinHandle<()> {
    use tp_synth::{Market, SymbolSpec};
    std::thread::spawn(move || {
        cpus.pin_feed(0).unwrap_or_else(|e| eprintln!("{e}"));
        let spec = SymbolSpec {
            venue: VENUE,
            symbol: SYMBOL.into(),
            start_price: Fixed(42_000 * Price::ONE),
            tick: Fixed(Price::ONE / 10),
            contract: Fixed(Qty::ONE / 100),
            trade_gap_ms: 40,
            quote_gap_ms: 100,
        };
        let market = Market::generate(start.0 as u64, VENUE, &[spec], start.plus_s(-1), end);
        for record in market.records() {
            arrive_at(record.ts_recv());
            if !feed.push(received_at(SystemClock.now(), record)) {
                break;
            }
        }
    })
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

/// The little that a record is still late would otherwise count as time it waited for the core.
fn received_at(now: TsNs, mut record: Record) -> Record {
    match &mut record {
        Record::Trade(trade) => trade.ts_recv = now,
        Record::Quote(quote) => quote.ts_recv = now,
        Record::Mark(mark) => mark.ts_recv = now,
        Record::Depth(depth) => depth.ts_recv = now,
    }
    record
}

/// Receives like the collector, but normalizes right away and passes the records to the
/// core instead of storing them.
fn live_market(
    source: &Source,
    mut feed: PaperFeed,
    end: TsNs,
    cpus: Cpus,
) -> Result<JoinHandle<()>, String> {
    use tp_collector::{Hooks, Session, SessionConfig, WebSocketTransport};
    use tp_normalize::{ContractSizes, Normalizer, codec_for};
    if !cfg!(feature = "tls") {
        return Err(NEEDS_TLS.into());
    }
    // OKX sends trades and quotes over one connection.
    let connection = source.connections().pop().ok_or("no market data connection")?;
    let mut normalizer = Normalizer::new(VENUE);
    let mut http = Loud { http: source.http()?, tell: &|why| eprintln!("{why}") };
    let mut known = ContractSizes::new(VENUE, Vec::new());
    source.contract_sizes(&mut known, &connection.streams, &mut http, |frame| {
        normalizer.feed(0, &JournalEntry::Frame(frame));
    })?;
    Ok(std::thread::spawn(move || {
        cpus.pin_feed(0).unwrap_or_else(|e| eprintln!("{e}"));
        let mut session = Session::new(codec_for(VENUE), connection.streams, SessionConfig::default());
        let mut transport = WebSocketTransport::new(connection.url);
        let pass_on = |entry| {
            if let JournalEntry::Signal(Signal { kind: SignalKind::Disconnected { .. }, .. }) = &entry {
                feed.quotes_missing(SYMBOL.into());
            }
            let records = normalizer.feed(0, &entry).records;
            if records.into_iter().all(|r| feed.push(r)) { Ok(()) } else { Err(()) }
        };
        let done = || SystemClock.now() >= end;
        // An error only means that the core is gone. It stops at `end`, often while this waits for a message.
        let hooks = Hooks::alone(&done);
        let _ = tp_collector::run(&mut session, &SystemClock, &mut transport, pass_on, &hooks);
    }))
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
}

#[cfg(all(test, feature = "tls"))]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::Instant;
    use tp_execution::LogLine;
    use tungstenite::Message;

    /// An exchange in this process. It sends quotes, and is gone after this time.
    fn exchange(lasts: Duration) -> Source {
        let [ws, rest] = [(); 2].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
        let mut source = okx();
        source.websocket = format!("ws://{}", ws.local_addr().unwrap());
        source.rest = format!("http://{}", rest.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut stream, _) = rest.accept().unwrap();
            assert!(stream.read(&mut [0; 4_096]).unwrap() > 0);
            let body = r#"{"code":"0","msg":"","data":[{"instId":"BTC-USDT-SWAP","ctType":"linear","ctVal":"0.01","ctMult":"1","tickSz":"0.1","lotSz":"0.01","state":"live"}]}"#;
            let length = body.len();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}")
                .unwrap();
            let mut socket = tungstenite::accept(ws.accept().unwrap().0).unwrap();
            socket.read().unwrap();
            let started = Instant::now();
            for id in 1.. {
                let ms = SystemClock.now().ms();
                let quote = format!(
                    r#"{{"arg":{{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"}},"data":[{{"asks":[["42000.1","500","0","5"]],"bids":[["42000","500","0","5"]],"ts":"{ms}","seqId":{id}}}]}}"#
                );
                if started.elapsed() > lasts || socket.send(Message::text(quote)).is_err() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        });
        source
    }

    /// Quotes go on after the core has stopped.
    #[test]
    fn live_market_data_after_the_end_is_not_an_error() {
        let out = tempfile::tempdir().unwrap();
        // How much it buys in three seconds depends on the machine.
        let source = exchange(Duration::MAX);
        assert!(
            run(out.path(), 3, Some(source), None, &Strategies::examples(), &Cpus::default(), Duration::ZERO)
                .is_ok()
        );
    }

    /// Loses the connection before the first order, and it does not come back. `None` if this machine was too slow for
    /// that order of events.
    fn lose_the_connection_first() -> Option<(Result<bool, String>, Vec<LogLine>)> {
        let out = tempfile::tempdir().unwrap();
        let files = Files::of(out.path());
        let source = exchange(Duration::from_millis(400));
        let result =
            run(out.path(), 2, Some(source), None, &Strategies::examples(), &Cpus::default(), Duration::ZERO);
        let lines = OrderLog::read(&files.orders).unwrap();
        let (inputs, _) = read_inputs(&files.inputs).unwrap();
        let last_quote = inputs.iter().rev().find_map(|input| match input {
            Recorded::Turn { input: Input::Market(Record::Quote(quote)), .. } => Some(quote.ts_recv),
            _ => None,
        })?;
        let first_order = lines.iter().find_map(|line| match line {
            LogLine::Intent { ts, .. } => Some(*ts),
            _ => None,
        })?;
        (last_quote.plus_ms(200) < first_order).then_some((result, lines))
    }

    #[test]
    fn nothing_fills_after_the_connection_for_market_data_is_lost() {
        let (result, lines) = (0..10).find_map(|_| lose_the_connection_first()).unwrap();
        assert_eq!(result, Ok(false), "nothing could be bought");
        assert!(!lines.iter().any(|l| matches!(l, LogLine::Filled { .. })), "{lines:?}");
    }
}
