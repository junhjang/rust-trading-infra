//! Writes to real files and recovers from them. The test controls the clock and the exchange.
#![allow(clippy::unwrap_used)]

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::rc::Rc;
use std::time::Duration;
use tp_execution::{
    AccountSnapshot, ConfigError, EngineConfig, LogLine, Operator, OrderLog, VenueEvent, VenueRequest,
};
use tp_limits::BudgetConfig;
use tp_runtime::*;
use tp_schema::*;
use tp_strategy::examples::Slicer;
use tp_strategy::{OrderIds, Strategy};

const VENUE: Venue = Venue::Okx;
const SYMBOL: &str = "BTC-USDT-SWAP";

fn one() -> Qty {
    Fixed(Qty::ONE)
}

fn quote(ts: TsNs) -> Record {
    Record::Quote(Quote {
        venue: VENUE,
        symbol: SYMBOL.into(),
        ts_event: Some(ts),
        ts_recv: ts,
        update_id: 1,
        bid_price: Fixed(100 * Price::ONE),
        bid_qty: one(),
        ask_price: Fixed(101 * Price::ONE),
        ask_qty: one(),
        flags: Flags::NONE,
    })
}

/// Reads the file at the moment of sending and checks that the order is already in it.
struct SuspiciousGateway {
    log: PathBuf,
    sent: Rc<RefCell<Vec<VenueRequest>>>,
}

impl Gateway for SuspiciousGateway {
    fn send(&mut self, request: VenueRequest) {
        if let VenueRequest::Place { order, .. } = &request {
            let on_disk = std::fs::read_to_string(&self.log).unwrap();
            assert!(on_disk.contains(&order.id.to_string()), "sent before it was written");
        }
        self.sent.borrow_mut().push(request);
    }
}

struct Machine {
    node: Node,
    sent: Rc<RefCell<Vec<VenueRequest>>>,
    alerts: Rc<RefCell<Vec<String>>>,
}

fn boot(path: &Path, clock: &Rc<Cell<TsNs>>, seed: u64) -> Machine {
    let clock = clock.clone();
    boot_with(path, Box::new(move || clock.get()), seed)
}

fn boot_with(path: &Path, clock: Box<dyn Fn() -> TsNs>, seed: u64) -> Machine {
    let (log, lines) = OrderLog::open(path).unwrap();
    let ids = OrderIds::seeded(seed);
    let inputs = InputLog::open(&path.with_file_name("inputs.jsonl")).unwrap();
    inputs.push(Recorded::Started { ids: ids.clone(), lines: BTreeMap::from([(VENUE, lines.len())]) });
    let core = core(&lines, ids).unwrap();
    let sent = Rc::new(RefCell::new(Vec::new()));
    let gateway = Box::new(SuspiciousGateway { log: path.into(), sent: sent.clone() });
    let wires = BTreeMap::from([(VENUE, Wires { log: Box::new(log), gateway })]);
    let alerts = Rc::new(RefCell::new(Vec::new()));
    let heard = alerts.clone();
    let mut node =
        Node::new(core, wires, clock, Box::new(move |_, _, what| heard.borrow_mut().push(what.into())));
    node.record_to(inputs);
    Machine { node, sent, alerts }
}

fn core(lines: &[LogLine], ids: OrderIds) -> Result<Core, ConfigError> {
    let instrument = Instrument {
        venue: VENUE,
        symbol: SYMBOL.into(),
        tick: Fixed(Price::ONE),
        lot: one(),
        min_notional: Money::ZERO,
    };
    let budget = BudgetConfig { official_limit: Some(100), window_ns: time::NS_PER_MINUTE };
    let config = EngineConfig::new(VENUE, vec![instrument], budget);
    let slicer = Slicer::new("slicer", VENUE, SYMBOL, TsNs(0), one(), 3);
    let strategies: Vec<Box<dyn Strategy>> = vec![Box::new(slicer)];
    Core::restore(vec![(config, lines)], strategies, ids)
}

impl Machine {
    fn venue(&mut self, event: VenueEvent) {
        self.node.turn(Input::Venue(VENUE, event)).unwrap();
    }

    fn orders(&self) -> Vec<NewOrder> {
        let place = |r: &VenueRequest| match r {
            VenueRequest::Place { order, .. } => Some(order.clone()),
            _ => None,
        };
        self.sent.borrow().iter().filter_map(place).collect()
    }

    fn reconcile(&mut self, as_of: TsNs, position: Qty, fills: Vec<Fill>) {
        self.venue(VenueEvent::Connected);
        let asked = self.sent.borrow().iter().rev().find_map(|r| match r {
            VenueRequest::Snapshot { ask, .. } => Some(*ask),
            _ => None,
        });
        let positions = BTreeMap::from([(SYMBOL.into(), position)]);
        let ask = asked.unwrap();
        self.venue(VenueEvent::Snapshot(AccountSnapshot {
            ask,
            as_of,
            open_orders: vec![],
            positions,
            fills,
            fundings: vec![],
        }));
    }
}

fn fill(order: &NewOrder, fill_id: u64, qty: Qty) -> Fill {
    Fill {
        id: order.id,
        fill_id,
        venue: VENUE,
        symbol: order.symbol.clone(),
        side: order.side,
        price: order.price,
        qty,
        fee: Money::ZERO,
        liquidity: Liquidity::Maker,
        ts_event: TsNs::from_s(10),
    }
}

/// Connected, reconciled, and one order sent.
fn with_an_order(path: &Path, clock: Box<dyn Fn() -> TsNs>) -> (Machine, NewOrder) {
    let now = clock();
    let mut machine = boot_with(path, clock, 1);
    machine.reconcile(now, Fixed(0), vec![]);
    machine.node.turn(Input::Market(quote(now))).unwrap();
    let order = machine.orders().pop().unwrap();
    (machine, order)
}

#[test]
fn a_snapshot_with_thousands_of_fills_reaches_the_ledger_in_full() {
    const FILLS: i64 = 2_000;
    let dir = tempfile::tempdir().unwrap();
    let clock = Box::new(|| TsNs::from_s(20));
    let (mut machine, order) = with_an_order(&dir.path().join("orders.jsonl"), clock);
    let part = Fixed(order.qty.0 / FILLS);
    let fills = (1..=FILLS).map(|n| fill(&order, n as u64, part)).collect();
    machine.reconcile(TsNs::from_s(20), order.qty, fills);
    let core = machine.node.core();
    assert_eq!(core.engine(VENUE).unwrap().book().account_position(&order.symbol), order.qty);
    assert_eq!(core.ledger().venue_total(VENUE, &order.symbol).position, order.qty);
}

/// One fill and one snapshot an hour. The engine drops a fill from more than 6 hours before the last snapshot.
#[test]
fn a_node_keeps_only_the_fills_that_a_late_one_can_still_come_before() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Rc::new(Cell::new(TsNs::from_s(20)));
    let mut machine = boot(&dir.path().join("orders.jsonl"), &clock, 1);
    machine.reconcile(clock.get(), Fixed(0), vec![]);
    machine.node.turn(Input::Market(quote(clock.get()))).unwrap();
    let order = machine.orders().pop().unwrap();
    let part = order.qty.0 / 8;
    for hour in 1..=8 {
        clock.set(TsNs::from_s(hour * 3_600));
        let fill = Fill { ts_event: clock.get(), ..fill(&order, hour as u64, Fixed(part)) };
        machine.reconcile(clock.get(), Fixed(part * hour), vec![fill]);
    }
    let ledger = machine.node.core().ledger();
    let kept = ledger.fills(&("slicer".into(), VENUE, order.symbol.clone()));
    let hours: Vec<_> = kept.iter().map(|f| f.ts_event.0 / time::NS_PER_S / 3_600).collect();
    assert_eq!(hours, [2, 3, 4, 5, 6, 7, 8]);
    let total = ledger.venue_total(VENUE, &order.symbol);
    assert_eq!((total.position, total.fills), (order.qty, 8));
}

/// The clock moves 1 ms each time it is read, and there is always another message waiting.
#[test]
fn timers_run_even_if_messages_never_stop() {
    let dir = tempfile::tempdir().unwrap();
    let now = Rc::new(Cell::new(TsNs::from_s(20)));
    let ticking = now.clone();
    let clock = Box::new(move || {
        ticking.set(ticking.get().plus_ms(1));
        ticking.get()
    });
    let (mut machine, order) = with_an_order(&dir.path().join("orders.jsonl"), clock);
    let (_events, mut inbox) = inbox(InboxConfig::default());
    let mut feed = inbox.add_feed(1_024);
    for _ in 0..10_000 {
        feed.push(Input::Market(quote(now.get()))).unwrap();
    }
    // An order without an answer is looked up after 2 seconds.
    machine.node.run(&mut inbox, now.get().plus_ms(2_100)).unwrap();
    assert!(machine.sent.borrow().contains(&VenueRequest::Lookup { id: order.id }));
}

#[test]
fn a_node_killed_after_sending_comes_back_and_does_not_buy_twice() {
    let dir = tempfile::tempdir().unwrap();
    killed_and_restarted(dir.path());
}

fn killed_and_restarted(dir: &Path) {
    let path = dir.join("orders.jsonl");
    let clock = Rc::new(Cell::new(TsNs::from_s(1)));

    let mut first = boot(&path, &clock, 1);
    first.reconcile(clock.get(), Fixed(0), vec![]);
    first.node.turn(Input::Market(quote(clock.get()))).unwrap();
    let order = first.orders().pop().unwrap();
    drop(first);

    // Filled while the process was dead.
    clock.set(TsNs::from_s(20));
    let fill = fill(&order, 1, order.qty);
    let mut second = boot(&path, &clock, 2);
    second.reconcile(clock.get(), one(), vec![fill]);
    second.node.turn(Input::Market(quote(clock.get()))).unwrap();
    assert!(second.orders().is_empty(), "the first slice is already bought");
    let account = second.node.core().ledger().venue_total(VENUE, &SYMBOL.into());
    assert_eq!(account.position, one());

    // Continues when the next slice is due.
    clock.set(TsNs::from_s(301));
    second.node.turn(Input::Market(quote(clock.get()))).unwrap();
    assert_eq!(second.orders().len(), 1);
}

/// The recorded inputs of a run with a restart, and its order journal.
fn recorded_run() -> (Vec<Recorded>, Vec<LogLine>) {
    let dir = tempfile::tempdir().unwrap();
    killed_and_restarted(dir.path());
    let (inputs, _) = read_inputs(&dir.path().join("inputs.jsonl")).unwrap();
    (inputs, OrderLog::read(&dir.path().join("orders.jsonl")).unwrap())
}

fn feed_again(inputs: &[Recorded], lines: &[LogLine]) -> Rerun {
    let journals = BTreeMap::from([(VENUE, lines.to_vec())]);
    rerun(inputs, &journals, |lines, ids| core(lines[&VENUE], ids)).unwrap()
}

#[test]
fn recorded_inputs_give_the_same_journal_again() {
    let (inputs, lines) = recorded_run();
    let again = feed_again(&inputs, &lines);
    assert_eq!((again.starts, again.same, again.unchecked), (2, lines.len(), 0));
    assert_eq!(again.difference, None);
}

/// The order rests at the bid, so another bid has to show up in the journal.
#[test]
fn a_changed_input_is_found_at_the_first_order_it_changes() {
    let (mut inputs, lines) = recorded_run();
    let last = inputs.len() - 2;
    let Recorded::Turn { input: Input::Market(Record::Quote(quote)), .. } = &mut inputs[last] else {
        panic!("the last input is a quote")
    };
    quote.bid_price = Fixed(99 * Price::ONE);
    let difference = feed_again(&inputs, &lines).difference.unwrap();
    assert_eq!(difference.input, last + 1);
    assert_eq!(difference.journal.as_ref(), lines.get(difference.line - 1));
    assert_ne!(difference.journal, difference.again);
}

/// Inputs are written up to a second later than orders, so a killed process can lose the last ones.
#[test]
fn journal_lines_without_a_recorded_input_are_counted_apart() {
    let (inputs, lines) = recorded_run();
    let again = feed_again(&inputs[..inputs.len() - 2], &lines);
    assert_eq!(again.difference, None);
    assert!(again.unchecked > 0 && again.same + again.unchecked == lines.len());
}

/// The last input makes the core write several lines. A killed process may have written only some of them, but one
/// that ended normally has written all.
#[test]
fn lines_missing_from_the_journal_are_a_difference_unless_the_process_was_killed() {
    let (inputs, lines) = recorded_run();
    let shorter = &lines[..lines.len() - 1];
    let ended = feed_again(&inputs, shorter).difference.unwrap();
    assert_eq!((ended.line, ended.journal), (lines.len(), None));
    assert_eq!(feed_again(&inputs[..inputs.len() - 1], shorter).difference, None);

    let mut longer = lines.clone();
    longer.push(lines[0].clone());
    let ended = feed_again(&inputs, &longer).difference.unwrap();
    assert_eq!((ended.line, ended.again), (longer.len(), None));
}

/// A quote waits already when the operator halts trading. Returns the recorded inputs and the order journal.
fn halted_while_a_quote_waits() -> (Vec<Recorded>, Vec<LogLine>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orders.jsonl");
    let clock = Rc::new(Cell::new(TsNs::from_s(20)));
    let mut machine = boot(&path, &clock, 1);
    machine.reconcile(clock.get(), Fixed(0), vec![]);
    let (events, mut inbox) = inbox(InboxConfig::default());
    let mut feed = inbox.add_feed(16);
    feed.push(Input::Market(quote(clock.get()))).unwrap();
    events.send(Input::Operator(VENUE, Operator::Halt)).unwrap();
    drop((events, feed));
    let ended = machine.node.run(&mut inbox, clock.get().plus_s(1));
    assert!(matches!(ended, Err(NodeError::InputsGone)), "{ended:?}");
    drop(machine);
    let (inputs, _) = read_inputs(&path.with_file_name("inputs.jsonl")).unwrap();
    (inputs, OrderLog::read(&path).unwrap())
}

#[test]
fn a_finished_node_has_written_all_inputs_and_delays() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orders.jsonl");
    let (mut machine, _) = with_an_order(&path, Box::new(|| TsNs::from_s(20)));
    let latency = dir.path().join("latency.jsonl");
    machine.node.measure_to(LatencyLog::open(&latency).unwrap());
    machine.node.turn(Input::Market(quote(TsNs::from_s(20)))).unwrap();
    machine.node.finish().unwrap();
    let (inputs, _) = read_inputs(&path.with_file_name("inputs.jsonl")).unwrap();
    assert_eq!(inputs.last(), Some(&Recorded::End));
    assert!(matches!(read_latency(&latency).unwrap()[..], [LatencyLine::Feed { .. }]));
}

/// Where the halt and the quote are among the recorded inputs.
fn halt_and_quote(inputs: &[Recorded]) -> [usize; 2] {
    let at = |is_it: fn(&Input) -> bool| {
        inputs.iter().position(|one| matches!(one, Recorded::Turn { input, .. } if is_it(input))).unwrap()
    };
    [at(|input| matches!(input, Input::Operator(..))), at(|input| matches!(input, Input::Market(_)))]
}

#[test]
fn inputs_are_recorded_in_the_order_they_were_handled() {
    let (inputs, lines) = halted_while_a_quote_waits();
    let [halt, quote] = halt_and_quote(&inputs);
    assert!(halt < quote, "the quote arrived first, but the halt was handled first");
    assert!(lines.iter().any(|line| matches!(line, LogLine::Refused { .. })), "{lines:?}");
    let again = feed_again(&inputs, &lines);
    assert_eq!((again.same, again.difference), (lines.len(), None));
}

/// With the quote first, its order goes out before the halt.
#[test]
fn the_order_of_arrival_would_give_another_journal() {
    let (mut inputs, lines) = halted_while_a_quote_waits();
    let [halt, quote] = halt_and_quote(&inputs);
    inputs.swap(halt, quote);
    let difference = feed_again(&inputs, &lines).difference.unwrap();
    assert!(matches!(difference.journal, Some(LogLine::Halted { .. })), "{difference:?}");
    assert!(matches!(difference.again, Some(LogLine::Intent { .. })), "{difference:?}");
}

/// The threads race, so every run handles the inputs in another order.
#[test]
fn a_run_fed_by_several_threads_gives_the_same_journal_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orders.jsonl");
    let now = Rc::new(Cell::new(TsNs::from_s(20)));
    let ticking = now.clone();
    let clock = Box::new(move || {
        ticking.set(ticking.get().plus_ms(1));
        ticking.get()
    });
    let mut machine = boot_with(&path, clock, 1);
    machine.reconcile(now.get(), Fixed(0), vec![]);
    let (events, mut inbox) = inbox(InboxConfig::default());
    let feeds = [inbox.add_feed(16), inbox.add_feed(16)];
    let mut threads: Vec<_> = feeds
        .into_iter()
        .map(|mut feed| {
            std::thread::spawn(move || {
                (0..2_000)
                    .for_each(|ms| feed.push(Input::Market(quote(TsNs::from_ms(20_000 + ms)))).unwrap());
            })
        })
        .collect();
    threads.push(std::thread::spawn(move || {
        for _ in 0..100 {
            for command in [Operator::Halt, Operator::Resume] {
                events.send(Input::Operator(VENUE, command)).unwrap();
                std::thread::yield_now();
            }
        }
    }));
    let ended = machine.node.run(&mut inbox, TsNs(i64::MAX));
    assert!(matches!(ended, Err(NodeError::InputsGone)), "{ended:?}");
    threads.into_iter().for_each(|thread| thread.join().unwrap());
    drop(machine);

    let (inputs, _) = read_inputs(&path.with_file_name("inputs.jsonl")).unwrap();
    let lines = OrderLog::read(&path).unwrap();
    let again = feed_again(&inputs, &lines);
    assert!(again.inputs >= 4_200 && lines.len() >= 200);
    assert_eq!((again.same, again.difference), (lines.len(), None));
}

fn tick(s: i64) -> Recorded {
    Recorded::Turn { now: TsNs::from_s(s), input: Input::Time }
}

/// Otherwise the journal lines of a process killed early would look like those of the one before it.
#[test]
fn a_start_is_in_the_file_before_the_inputs_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inputs.jsonl");
    let log = InputLog::open(&path).unwrap();
    let started = Recorded::Started { ids: OrderIds::seeded(1), lines: BTreeMap::new() };
    assert!(log.push(started.clone()) && log.push(tick(1)));
    let first_written = loop {
        let (inputs, _) = read_inputs(&path).unwrap();
        if !inputs.is_empty() {
            break inputs;
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    assert_eq!(first_written, [started]);
}

/// The buffer has room for more than 100 of these.
#[test]
fn inputs_reach_the_file_although_more_keep_coming() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inputs.jsonl");
    let log = InputLog::open(&path).unwrap();
    let written = (0..100).any(|s| {
        log.push(tick(s));
        std::thread::sleep(Duration::from_millis(50));
        !read_inputs(&path).unwrap().0.is_empty()
    });
    assert!(written);
}

#[test]
fn a_cut_off_last_input_is_removed_before_more_are_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inputs.jsonl");
    let log = InputLog::open(&path).unwrap();
    assert!(log.push(tick(1)) && log.push(tick(2)));
    log.finish().unwrap();
    let bytes = std::fs::read(&path).unwrap();
    // The cut is in the middle of a character, as a message of the exchange can have.
    let cut = [&bytes[..bytes.len() - 4], &"é".as_bytes()[..1]].concat();
    std::fs::write(&path, cut).unwrap();

    let log = InputLog::open(&path).unwrap();
    log.push(tick(3));
    log.finish().unwrap();
    assert_eq!(read_inputs(&path).unwrap().0, [tick(1), tick(2), tick(3), Recorded::End]);
}

#[derive(Debug, PartialEq)]
enum Step {
    Append,
    Send,
}

struct Recording(Rc<RefCell<Vec<Step>>>);

impl Journal for Recording {
    fn append(&mut self, _: &LogLine) -> Result<(), tp_execution::LogError> {
        self.0.borrow_mut().push(Step::Append);
        Ok(())
    }
}

impl Gateway for Recording {
    fn send(&mut self, _: VenueRequest) {
        self.0.borrow_mut().push(Step::Send);
    }
}

/// Runs this test again in a process whose files cannot grow beyond about a kilobyte, like on a full disk. True in that
/// process.
fn is_on_a_full_disk(test: &str) -> bool {
    const MARK: &str = "TP_TEST_ON_A_FULL_DISK";
    if std::env::var_os(MARK).is_some() {
        return true;
    }
    // Without the trap, the signal would end the process before the write fails.
    let limited = r#"trap "" XFSZ; ulimit -f 1; exec "$0" "$@""#;
    let program = std::env::current_exe().unwrap();
    let again = Command::new("sh")
        .args(["-c", limited])
        .arg(program)
        .args(["--exact", test, "--nocapture"])
        .env(MARK, "1")
        .output()
        .unwrap();
    let text =
        [again.stdout, again.stderr].map(|bytes| String::from_utf8_lossy(&bytes).into_owned()).concat();
    assert!(again.status.success() && text.contains("1 passed"), "{text}");
    false
}

/// Trades on after the thread that writes a recording has failed, and then finishes. `record` starts the recording.
fn finish_long_after_a_failed_write(record: impl FnOnce(&mut Node, &Path)) {
    let dir = tempfile::tempdir().unwrap();
    let steps = Rc::new(RefCell::new(Vec::new()));
    let wires = Wires { log: Box::new(Recording(steps.clone())), gateway: Box::new(Recording(steps)) };
    // Delays are written once a minute.
    let now = Rc::new(Cell::new(TsNs::from_s(0)));
    let ticking = now.clone();
    let clock = move || {
        ticking.set(ticking.get().plus_s(60));
        ticking.get()
    };
    let has_ended = Rc::new(Cell::new(false));
    let heard = has_ended.clone();
    let alert = move |_, _, what: &str| heard.set(heard.get() || what.contains("can no longer be recorded"));
    let core = core(&[], OrderIds::seeded(1)).unwrap();
    let mut node = Node::new(core, BTreeMap::from([(VENUE, wires)]), Box::new(clock), Box::new(alert));
    record(&mut node, &dir.path().join("recording.jsonl"));
    let mut turn = || node.turn(Input::Market(quote(now.get()))).unwrap();
    let noticed = (0..1_000_000).any(|_| {
        turn();
        std::thread::yield_now();
        has_ended.get()
    });
    assert!(noticed, "the failed write was never noticed");
    turn();
    assert_eq!(node.finish().unwrap_err().kind(), ErrorKind::FileTooLarge);
}

#[test]
fn finishing_returns_the_error_of_a_recording_that_could_not_be_written_earlier() {
    if is_on_a_full_disk("finishing_returns_the_error_of_a_recording_that_could_not_be_written_earlier") {
        finish_long_after_a_failed_write(|node, path| node.record_to(InputLog::open(path).unwrap()));
        finish_long_after_a_failed_write(|node, path| node.measure_to(LatencyLog::open(path).unwrap()));
    }
}

/// The node does what the core says, in the order it says it: a line is appended before the request after it.
#[test]
fn every_send_comes_after_the_append_of_the_lines_before_it() {
    let steps = Rc::new(RefCell::new(Vec::new()));
    let wires =
        Wires { log: Box::new(Recording(steps.clone())), gateway: Box::new(Recording(steps.clone())) };
    let mut node = Node::new(
        core(&[], OrderIds::seeded(1)).unwrap(),
        BTreeMap::from([(VENUE, wires)]),
        Box::new(|| TsNs::from_s(20)),
        Box::new(|_, _, _| {}),
    );
    let mut same = core(&[], OrderIds::seeded(1)).unwrap();
    let now = TsNs::from_s(20);
    let snapshot = AccountSnapshot {
        ask: 1,
        as_of: now,
        open_orders: vec![],
        positions: BTreeMap::new(),
        fills: vec![],
        fundings: vec![],
    };
    let inputs = [
        Input::Venue(VENUE, VenueEvent::Connected),
        Input::Venue(VENUE, VenueEvent::Snapshot(snapshot)),
        Input::Market(quote(now)),
    ];
    let mut expected = Vec::new();
    for input in inputs {
        for effect in same.handle(now, input.clone()) {
            match effect {
                Effect::Log(..) => expected.push(Step::Append),
                Effect::Send(..) => expected.push(Step::Send),
                Effect::Alert(..) => {}
            }
        }
        node.turn(input).unwrap();
    }
    assert!(expected.contains(&Step::Append) && expected.contains(&Step::Send), "{expected:?}");
    assert_eq!(*steps.borrow(), expected);
}

/// A power failure can take the last lines of the journal. The order of the last `Intent` is removed from the file.
fn without_the_last_intent(path: &Path) {
    let text = std::fs::read_to_string(path).unwrap();
    let mut lines: Vec<_> = text.lines().collect();
    let at = lines.iter().rposition(|l| l.contains("\"kind\":\"intent\"")).unwrap();
    lines.remove(at);
    std::fs::write(path, lines.iter().map(|l| format!("{l}\n")).collect::<String>()).unwrap();
}

/// The exchange has a fill of an order that the journal does not know.
#[test]
fn a_fill_of_an_order_whose_line_was_lost_is_reported_and_counted_outside() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orders.jsonl");
    let clock = Rc::new(Cell::new(TsNs::from_s(1)));
    let mut first = boot(&path, &clock, 1);
    first.reconcile(clock.get(), Fixed(0), vec![]);
    first.node.turn(Input::Market(quote(clock.get()))).unwrap();
    let order = first.orders().pop().unwrap();
    drop(first);
    without_the_last_intent(&path);

    clock.set(TsNs::from_s(20));
    let mut second = boot(&path, &clock, 2);
    second.reconcile(clock.get(), one(), vec![fill(&order, 1, order.qty)]);
    assert!(second.alerts.borrow().iter().any(|a| a.contains("did not place")), "{:?}", second.alerts);
    let engine = second.node.core().engine(VENUE).unwrap();
    assert_eq!(engine.book().account_position(&SYMBOL.into()), one());
    assert!(engine.mismatched().is_empty());
    let line = OrderLog::read(&path).unwrap().into_iter().find_map(|l| match l {
        LogLine::Filled { outside, .. } => Some(outside),
        _ => None,
    });
    assert_eq!(line, Some(true));
    // The strategy does not know the fill, so it buys its slice again. The alert tells the operator.
    second.node.turn(Input::Market(quote(clock.get()))).unwrap();
    assert_eq!(second.orders().len(), 1);
}

/// The exchange has an open order that the journal does not know.
#[test]
fn an_open_order_whose_line_was_lost_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orders.jsonl");
    let clock = Rc::new(Cell::new(TsNs::from_s(1)));
    let mut first = boot(&path, &clock, 1);
    first.reconcile(clock.get(), Fixed(0), vec![]);
    first.node.turn(Input::Market(quote(clock.get()))).unwrap();
    let order = first.orders().pop().unwrap();
    drop(first);
    without_the_last_intent(&path);

    clock.set(TsNs::from_s(20));
    let mut second = boot(&path, &clock, 2);
    second.venue(VenueEvent::Connected);
    let ask = second.sent.borrow().iter().find_map(|r| match r {
        VenueRequest::Snapshot { ask, .. } => Some(*ask),
        _ => None,
    });
    let report =
        OrderReport { id: order.id, status: OrderStatus::New, filled: Fixed(0), ts_event: clock.get() };
    let positions = BTreeMap::from([(SYMBOL.into(), Fixed(0))]);
    let snapshot = AccountSnapshot {
        ask: ask.unwrap(),
        as_of: clock.get(),
        open_orders: vec![report],
        positions,
        fills: vec![],
        fundings: vec![],
    };
    second.venue(VenueEvent::Snapshot(snapshot));
    assert!(second.alerts.borrow().iter().any(|a| a.contains("not in the journal")), "{:?}", second.alerts);
    // The strategy does not know the order, so it places its slice again. The alert tells the operator.
    second.node.turn(Input::Market(quote(clock.get()))).unwrap();
    assert_eq!(second.orders().len(), 1);
}

#[test]
fn a_restarted_core_has_the_same_funding_in_its_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orders.jsonl");
    let (mut machine, order) = with_an_order(&path, Box::new(|| TsNs::from_s(20)));
    machine.venue(VenueEvent::Fill(fill(&order, 1, order.qty)));
    let mark_price = Price::parse("100").unwrap();
    let rate = Rate::parse("0.0003").unwrap();
    let payment = Funding {
        venue: VENUE,
        symbol: order.symbol.clone(),
        ts_event: TsNs::from_s(15),
        rate,
        mark_price,
        per_coin: Funding::per_coin(mark_price, rate).unwrap(),
        position: order.qty,
    };
    machine.venue(VenueEvent::Funding(payment.clone()));
    // The same payment on the stream and again in a snapshot is still one.
    machine.venue(VenueEvent::Funding(payment.clone()));
    let account = |core: &Core| core.ledger().venue_total(VENUE, &order.symbol);
    let running = account(machine.node.core());
    assert_eq!(running.funding, payment.paid(order.qty));
    assert!(running.funding > Money::ZERO);
    drop(machine);

    let (_, lines) = OrderLog::open(&path).unwrap();
    let restarted = core(&lines, OrderIds::seeded(2)).unwrap();
    assert_eq!(account(&restarted), running);
}

/// Refused, because there is no connection yet. It tries again a second later, although no quote comes.
#[test]
fn a_strategy_that_pauses_after_a_refusal_wakes_up_again() {
    let start = TsNs::from_s(600);
    let mut core = core(&[], OrderIds::seeded(1)).unwrap();
    core.handle(start, Input::Market(quote(start)));
    assert_eq!(core.next_deadline(), Some(start.plus_s(1)));
}

/// Runs from an order until it is dropped, and returns the lines about requests and fills. The clock moves 1 ms each
/// time it is read.
fn timed(then: impl FnOnce(&mut Machine, &NewOrder, &Cell<TsNs>)) -> (Vec<RequestTimes>, Vec<LatencyLine>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("latency.jsonl");
    let now = Rc::new(Cell::new(TsNs::from_s(20)));
    let ticking = now.clone();
    let clock = Box::new(move || {
        ticking.set(ticking.get().plus_ms(1));
        ticking.get()
    });
    let mut machine = boot_with(&dir.path().join("orders.jsonl"), clock, 1);
    machine.node.measure_to(LatencyLog::open(&path).unwrap());
    machine.reconcile(now.get(), Fixed(0), vec![]);
    now.set(TsNs::from_s(21));
    machine.node.turn(Input::Market(quote(now.get().plus_ms(-5)))).unwrap();
    let order = machine.orders().pop().unwrap();
    then(&mut machine, &order, &now);
    drop(machine);
    let (requests, others): (Vec<_>, Vec<_>) =
        read_latency(&path).unwrap().into_iter().partition(|line| matches!(line, LatencyLine::Request(_)));
    let times = requests.into_iter().map(|line| match line {
        LatencyLine::Request(times) => times,
        _ => unreachable!(),
    });
    (times.collect(), others)
}

#[test]
fn a_request_is_timed_from_its_quote_to_its_answer_and_a_fill_once() {
    let handled = TsNs::from_s(22);
    let (requests, others) = timed(|machine, order, now| {
        now.set(TsNs::from_s(23));
        machine.venue(VenueEvent::Placed { id: order.id, ts_event: Some(handled) });
        machine.venue(VenueEvent::Fill(fill(order, 1, order.qty)));
        machine.venue(VenueEvent::Fill(fill(order, 1, order.qty)));
    });
    let [times] = &requests[..] else { panic!("one request: {requests:?}") };
    let cause = times.cause.clone().unwrap();
    assert_eq!((cause.stream.channel, cause.ts_recv), (Channel::Quotes, TsNs::from_s(21).plus_ms(-5)));
    assert_eq!(times.ts_taken, TsNs::from_s(21).plus_ms(1));
    assert!(times.ts_sent > times.ts_taken && times.ts_sent < handled, "{times:?}");
    assert_eq!((times.ts_venue, times.answer), (Some(handled), Some(Answer::Done)));
    assert_eq!(times.ts_answered, Some(TsNs::from_s(23).plus_ms(1)));
    let fills = others.iter().filter(|line| matches!(line, LatencyLine::Fill { .. }));
    assert_eq!(fills.count(), 1, "the exchange told it twice");
    let feeds = others.iter().filter_map(|line| match line {
        LatencyLine::Feed { channel, feed, wait, .. } => {
            Some((*channel, [feed, wait].map(|delays| delays.summary().max_ns / 1_000_000)))
        }
        _ => None,
    });
    // The quote has the same exchange time as receive time.
    assert_eq!(feeds.collect::<Vec<_>>(), [(Channel::Quotes, [0, 6])]);
}

/// What a query says about an order is from the time of the query.
#[test]
fn an_answer_that_was_lost_has_no_exchange_time() {
    let report =
        |order: &NewOrder, status, ts_event| OrderReport { id: order.id, status, filled: Fixed(0), ts_event };
    let (requests, _) = timed(|machine, order, now| {
        now.set(TsNs::from_s(24));
        machine.node.turn(Input::Time).unwrap();
        assert!(machine.sent.borrow().contains(&VenueRequest::Lookup { id: order.id }));
        machine.venue(VenueEvent::Found(report(order, OrderStatus::New, now.get())));
        machine.node.turn(Input::Operator(VENUE, Operator::Halt)).unwrap();
        machine.venue(VenueEvent::Report(report(order, OrderStatus::Canceled, now.get())));
    });
    let [place, cancel] = &requests[..] else { panic!("two requests: {requests:?}") };
    assert_eq!((place.request, place.is_from_lookup, place.ts_venue), (RequestKind::Place, true, None));
    assert!(place.ts_answered.is_some() && place.answer == Some(Answer::Done));
    assert_eq!((cancel.request, cancel.is_from_lookup), (RequestKind::Cancel, false));
    assert!(cancel.ts_venue.is_some() && cancel.cause.is_none(), "{cancel:?}");
}

#[test]
fn a_request_without_an_answer_is_written_at_the_end() {
    let (requests, _) = timed(|_, _, _| {});
    assert_eq!(requests.len(), 1);
    assert_eq!((requests[0].ts_answered, requests[0].answer), (None, None));
    let (requests, _) = timed(|machine, order, _| {
        machine.venue(VenueEvent::Refused { id: order.id, reason: "price".into() });
    });
    assert_eq!((requests[0].ts_venue, requests[0].answer), (None, Some(Answer::Refused)));
}
