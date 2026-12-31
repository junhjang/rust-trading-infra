//! How long an order takes from a raw exchange message in memory to the request handed to the gateway.
//!
//! Run it with `cargo run --release -p tp-runtime --example latency`. The first argument is the number of orders to
//! count (default 100000). The second is a pause in microseconds between two messages (default 0, which is much
//! busier than most strategies are).
//!
//! Every message goes through the decoder and normalizer, a strategy, the order engine and the journal, which
//! is a real file in a temporary directory. The gateway only takes the time and answers with a fill, so that
//! orders do not pile up. Not included: the network, TLS, the socket, the inbox, the merging of two connections, the
//! recording of inputs and delays, and reading the system clock.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};
use tp_execution::{AccountSnapshot, EngineConfig, LogError, LogLine, OrderLog, VenueEvent, VenueRequest};
use tp_limits::BudgetConfig;
use tp_normalize::Normalizer;
use tp_runtime::{Core, Gateway, Input, Journal, Node, Wires};
use tp_schema::*;
use tp_strategy::{Desk, Draft, OrderIds, Strategy};
use tp_telemetry::{Histogram, Layout};

const VENUE: Venue = Venue::Okx;
const SYMBOL: &str = "BTC-USDT-SWAP";
const WARM_UP: usize = 20_000;

/// Orders at the bid and at the ask in turn, whenever it has no order open.
struct Alternating {
    quote: Option<Quote>,
    placed: u64,
}

impl Strategy for Alternating {
    fn id(&self) -> StrategyId {
        "alternating".into()
    }

    fn observe(&mut self, record: &Record) {
        if let Record::Quote(quote) = record {
            self.quote = Some(quote.clone());
        }
    }

    fn decide(&mut self, desk: &mut Desk<'_>) {
        let Some(quote) = self.quote.take() else { return };
        if !desk.open_orders(VENUE).is_empty() {
            return;
        }
        self.placed += 1;
        let (side, price) = if self.placed.is_multiple_of(2) {
            (Side::Buy, quote.ask_price)
        } else {
            (Side::Sell, quote.bid_price)
        };
        let tif = TimeInForce::Gtc;
        desk.submit(Draft {
            venue: VENUE,
            symbol: SYMBOL.into(),
            side,
            price,
            qty: quote.bid_qty,
            tif,
            reduce_only: false,
        });
    }
}

/// What the gateway and the journal saw, shared with the main loop.
#[derive(Default)]
struct Probe {
    journal_ns: Cell<u64>,
    handed: Cell<Option<Instant>>,
    journal_at_handing: Cell<u64>,
    order: RefCell<Option<NewOrder>>,
    ask: Cell<Option<u64>>,
}

struct TimedJournal(OrderLog, Rc<Probe>);

impl Journal for TimedJournal {
    fn append(&mut self, line: &LogLine) -> Result<(), LogError> {
        let start = Instant::now();
        let result = self.0.append(line);
        self.1.journal_ns.set(self.1.journal_ns.get() + start.elapsed().as_nanos() as u64);
        result
    }
}

struct TakeTime(Rc<Probe>);

impl Gateway for TakeTime {
    fn send(&mut self, request: VenueRequest) {
        let now = Instant::now();
        match request {
            VenueRequest::Place { order, .. } => {
                self.0.handed.set(Some(now));
                self.0.journal_at_handing.set(self.0.journal_ns.get());
                *self.0.order.borrow_mut() = Some(order);
            }
            VenueRequest::Snapshot { ask, .. } => self.0.ask.set(Some(ask)),
            _ => {}
        }
    }
}

fn histogram() -> Histogram {
    // 1 % wide buckets from 10 ns to about 10 s.
    Histogram::new(Layout { floor_ns: 10, octaves: 30, per_octave: 100 })
}

struct Step {
    name: &'static str,
    times: Histogram,
    total_ns: u64,
}

impl Step {
    fn new(name: &'static str) -> Step {
        Step { name, times: histogram(), total_ns: 0 }
    }

    fn record(&mut self, ns: u64) {
        self.times.record(ns);
        self.total_ns += ns;
    }
}

fn message(index: usize, now: TsNs) -> Vec<u8> {
    format!(
        r#"{{"arg":{{"channel":"bbo-tbt","instId":"{SYMBOL}"}},"data":[{{"asks":[["42000.1","5","0","2"]],"bids":[["42000","5","0","3"]],"ts":"{}","seqId":{}}}]}}"#,
        now.ms(),
        index + 1
    )
    .into_bytes()
}

fn main() {
    let arg = |n| std::env::args().nth(n).map(|text| text.parse::<u64>().expect("a number"));
    let orders = arg(1).map_or(100_000, |n| n as usize);
    let pause = Duration::from_micros(arg(2).unwrap_or(0));
    let dir = tempfile::tempdir().expect("a temporary directory");
    let (log, _) = OrderLog::open(&dir.path().join("orders.jsonl")).expect("the journal");

    let probe = Rc::new(Probe::default());
    let instrument = Instrument {
        venue: VENUE,
        symbol: SYMBOL.into(),
        tick: Fixed(Price::ONE / 10),
        lot: Fixed(Qty::ONE / 100),
        min_notional: Money::ZERO,
    };
    let budget = BudgetConfig { official_limit: Some(1_000_000_000), window_ns: time::NS_PER_MINUTE };
    let strategies: Vec<Box<dyn Strategy>> = vec![Box::new(Alternating { quote: None, placed: 0 })];
    let core = Core::restore(
        vec![(EngineConfig::new(VENUE, vec![instrument], budget), &[])],
        strategies,
        OrderIds::seeded(1),
    )
    .expect("the core");
    let start = TsNs(1_798_000_000_000_000_000);
    let clock = Rc::new(Cell::new(start));
    let ticking = clock.clone();
    let wires =
        Wires { log: Box::new(TimedJournal(log, probe.clone())), gateway: Box::new(TakeTime(probe.clone())) };
    let mut node = Node::new(
        core,
        BTreeMap::from([(VENUE, wires)]),
        Box::new(move || ticking.get()),
        Box::new(|_, _, _| {}),
    );

    node.turn(Input::Venue(VENUE, VenueEvent::Connected)).expect("connect");
    let snapshot = AccountSnapshot {
        ask: probe.ask.get().expect("a snapshot request"),
        as_of: start,
        open_orders: vec![],
        positions: BTreeMap::new(),
        fills: vec![],
        fundings: vec![],
    };
    node.turn(Input::Venue(VENUE, VenueEvent::Snapshot(snapshot))).expect("reconcile");

    let mut normalizer = Normalizer::new(VENUE);
    // The contract size, which the exchange gives in a REST response, turns contracts into coins.
    let contracts = r#"{"code":"0","msg":"","data":[{"instId":"BTC-USDT-SWAP","instType":"SWAP","ctType":"linear","ctVal":"0.01","ctMult":"1","ctValCcy":"BTC","tickSz":"0.1","lotSz":"0.01","minSz":"0.01","state":"live"}]}"#;
    let request = "/api/v5/public/instruments?instType=SWAP&instId=BTC-USDT-SWAP";
    let rest = RawFrame {
        ts_recv: start,
        origin: Origin::Rest { request: request.into() },
        payload: contracts.as_bytes().to_vec(),
    };
    normalizer.feed(0, &JournalEntry::Frame(rest));
    let mut steps = [
        Step::new("decode and normalize"),
        Step::new("strategy and order engine"),
        Step::new("journal"),
        Step::new("total"),
    ];
    let mut messages: Vec<Vec<u8>> =
        (0..WARM_UP + orders).map(|i| message(i, TsNs(start.0 + 1_000_000 * (i as i64 + 1)))).collect();
    messages.reverse();
    for index in 0..WARM_UP + orders {
        let now = TsNs(start.0 + 1_000_000 * (index as i64 + 1));
        clock.set(now);
        let payload = messages.pop().expect("a message");
        probe.journal_ns.set(0);
        probe.handed.set(None);

        let begin = Instant::now();
        let frame = RawFrame { ts_recv: now, origin: Origin::Ws { conn: 1, seq: index as u64 }, payload };
        let normalized = normalizer.feed(0, &JournalEntry::Frame(frame));
        let decoded = Instant::now();
        assert!(normalized.unparsed.is_none(), "{:?}", normalized.unparsed);
        for record in normalized.records {
            node.turn(Input::Market(record)).expect("the node");
        }
        let handed = probe.handed.get().expect("every message gives an order");
        let order = probe.order.borrow_mut().take().expect("an order");

        if index >= WARM_UP {
            let total = (handed - begin).as_nanos() as u64;
            let decode = (decoded - begin).as_nanos() as u64;
            let journal = probe.journal_at_handing.get();
            steps[0].record(decode);
            steps[1].record(total.saturating_sub(decode + journal));
            steps[2].record(journal);
            steps[3].record(total);
        }

        // The exchange fills the order at once, so the next message can place a new one.
        let fill = Fill {
            id: order.id,
            fill_id: index as u64 + 1,
            venue: VENUE,
            symbol: order.symbol.clone(),
            side: order.side,
            price: order.price,
            qty: order.qty,
            fee: Money::ZERO,
            liquidity: Liquidity::Taker,
            ts_event: now,
        };
        node.turn(Input::Venue(VENUE, VenueEvent::Fill(fill))).expect("the fill");
        let paused = Instant::now();
        while paused.elapsed() < pause {
            std::hint::spin_loop();
        }
    }

    println!(
        "{orders} orders after {WARM_UP} that were not counted, {} us between messages.",
        pause.as_micros()
    );
    println!("Times are from a raw message in memory to the request handed to the gateway, in microseconds.");
    println!("Not included: the network, TLS and the socket.");
    println!("Quantiles are exact to 1 %, the maximum is exact.\n");
    println!("{:<28}{:>9}{:>9}{:>9}{:>10}{:>8}", "step", "p50", "p99", "p99.9", "max", "share");
    let total = steps[3].total_ns as f64;
    for step in &steps {
        let q = |per_mille| step.times.quantile_ns(per_mille).unwrap_or(0) as f64 / 1000.0;
        let share = if step.name == "total" {
            String::new()
        } else {
            format!("{:.0} %", 100.0 * step.total_ns as f64 / total)
        };
        println!(
            "{:<28}{:>9.2}{:>9.2}{:>9.2}{:>10.2}{:>8}",
            step.name,
            q(500),
            q(990),
            q(999),
            step.times.max_ns() as f64 / 1000.0,
            share
        );
    }
}
