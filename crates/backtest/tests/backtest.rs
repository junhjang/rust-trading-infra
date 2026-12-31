//! Checks that a backtest cannot see the future, is reproducible, and keeps its state across restarts.
#![allow(clippy::unwrap_used)]

mod common;

use common::*;
use std::cell::Cell;
use std::convert::Infallible;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;
use tp_backtest::*;
use tp_execution::{LogLine, VenueRequest};
use tp_runtime::{Gateway, InboxConfig, Input, Next, inbox};
use tp_schema::*;
use tp_strategy::examples::Slicer;
use tp_strategy::{Desk, Draft, Strategy};

const FAST: FixedLatency = FixedLatency { request_ns: 10 * time::NS_PER_MS, answer_ns: 10 * time::NS_PER_MS };

fn simulation(
    strategies: StrategyFactory,
    network: FixedLatency,
    disruptions: Vec<(TsNs, Disruption)>,
) -> Simulation {
    let accounts = vec![(engine_config(), FEES)];
    let network = Box::new(network);
    let queue = QueueAssumption::default();
    let gaps = vec![];
    Simulation::new(Setup { accounts, strategies, network, queue, seed: 1, start: START, disruptions, gaps })
        .unwrap()
}

fn day_digest(seed: u64, network: FixedLatency) -> String {
    let mut simulation = simulation(Box::new(strategies), network, vec![]);
    let Ok(()) = simulation.run(market(seed), START.plus_s(60 * MINUTES));
    assert!(!simulation.venue(VENUE).unwrap().fills().is_empty());
    simulation.digest()
}

#[test]
fn the_same_input_gives_the_same_journal_to_the_byte() {
    assert_eq!(day_digest(3, FAST), day_digest(3, FAST));
    assert_ne!(day_digest(3, FAST), day_digest(4, FAST));
    let slow = FixedLatency { request_ns: 900 * time::NS_PER_MS, ..FAST };
    assert_ne!(day_digest(3, FAST), day_digest(3, slow), "latency changes the result");
}

fn quote(ts_event_ms: i64, ts_recv_ms: i64, ask: &str) -> Result<Record, Infallible> {
    Ok(Record::Quote(Quote {
        venue: VENUE,
        symbol: spec().symbol,
        ts_event: Some(START.plus_ms(ts_event_ms)),
        ts_recv: START.plus_ms(ts_recv_ms),
        update_id: 0,
        bid_price: Price::parse("100").unwrap(),
        bid_qty: milli(1),
        ask_price: Price::parse(ask).unwrap(),
        ask_qty: milli(1_000),
        flags: Flags::NONE,
    }))
}

/// Buys once at a given time at the last ask it has seen. Counts the records it receives.
struct BuyOnce {
    at: TsNs,
    ask: Price,
    done: bool,
    seen: Rc<Cell<usize>>,
}

impl Strategy for BuyOnce {
    fn id(&self) -> StrategyId {
        "buy_once".into()
    }

    fn observe(&mut self, record: &Record) {
        self.seen.set(self.seen.get() + 1);
        if let Record::Quote(q) = record {
            self.ask = q.ask_price;
        }
    }

    fn decide(&mut self, desk: &mut Desk<'_>) {
        if !self.done && desk.now() >= self.at {
            self.done = true;
            desk.submit(Draft {
                venue: VENUE,
                symbol: spec().symbol,
                side: Side::Buy,
                price: self.ask,
                qty: milli(1),
                tif: TimeInForce::Ioc,
                reduce_only: false,
            });
        }
    }

    fn next_alarm(&self) -> Option<TsNs> {
        (!self.done).then_some(self.at)
    }
}

fn buy_once_at(ms: i64) -> StrategyFactory {
    let seen = Rc::new(Cell::new(0));
    Box::new(move || {
        let strategy = BuyOnce { at: START.plus_ms(ms), ask: Fixed(0), done: false, seen: seen.clone() };
        vec![Box::new(strategy)]
    })
}

#[test]
fn an_order_meets_the_market_as_it_is_when_the_order_arrives() {
    // The ask rises to 101 at 1,000 ms, and the core learns about it at 1,100 ms.
    let market = || [quote(100, 200, "100.1"), quote(1_000, 1_100, "101")];
    let filled_when_buying_at = |ms: i64| {
        let mut simulation = simulation(buy_once_at(ms), FAST, vec![]);
        let Ok(()) = simulation.run(market(), START.plus_s(5));
        simulation.venue(VENUE).unwrap().fills().first().map(|f| f.price.to_string())
    };
    assert_eq!(filled_when_buying_at(980).as_deref(), Some("100.1"), "arrives at 990 ms");
    assert_eq!(
        filled_when_buying_at(995),
        None,
        "sees 100.1, but it is gone when the order arrives at 1,005 ms"
    );
    assert_eq!(filled_when_buying_at(1_050), None);
    assert_eq!(filled_when_buying_at(1_100).as_deref(), Some("101"));
}

/// Quotes are missing from the 10th second to the end of the second hour.
#[test]
fn an_order_is_not_filled_from_a_quote_older_than_the_gap() {
    let hour = 3_600_000;
    let filled = |buy_at_ms: i64, gaps: Vec<Gap>| {
        let setup = Setup {
            accounts: vec![(engine_config(), FEES)],
            strategies: buy_once_at(buy_at_ms),
            network: Box::new(FAST),
            queue: QueueAssumption::default(),
            seed: 1,
            start: START,
            disruptions: vec![],
            gaps,
        };
        let market = [quote(9_990, 10_000, "100.1"), quote(2 * hour, 2 * hour + 10, "150.1")];
        let mut simulation = Simulation::new(setup).unwrap();
        let Ok(()) = simulation.run(market, START.plus_ms(3 * hour));
        simulation.venue(VENUE).unwrap().fills().first().map(|f| f.price.to_string())
    };
    let gap = || Gap {
        stream: StreamKey::new(VENUE, Channel::Quotes, spec().symbol),
        from: START.plus_ms(10_000),
        to: START.plus_ms(2 * hour + 10),
        missing: None,
        first_missing: None,
    };
    assert_eq!(filled(hour, vec![gap()]), None);
    assert_eq!(filled(hour, vec![]).as_deref(), Some("100.1"), "without a gap the quote just did not change");
    assert_eq!(filled(2 * hour + 20, vec![gap()]).as_deref(), Some("150.1"), "quotes are back");
}

/// The gap is shorter than the way of a quote from the exchange. The quote after it is at the exchange before the last
/// one from before the gap was received.
#[test]
fn a_quote_after_a_short_gap_fills_orders() {
    let gap = Gap {
        stream: StreamKey::new(VENUE, Channel::Quotes, spec().symbol),
        from: START.plus_ms(1_050),
        to: START.plus_ms(1_070),
        missing: None,
        first_missing: None,
    };
    let setup = Setup {
        accounts: vec![(engine_config(), FEES)],
        strategies: buy_once_at(1_100),
        network: Box::new(FAST),
        queue: QueueAssumption::default(),
        seed: 1,
        start: START,
        disruptions: vec![],
        gaps: vec![gap],
    };
    let mut simulation = Simulation::new(setup).unwrap();
    let market = [quote(1_000, 1_050, "100.1"), quote(1_020, 1_070, "100.2")];
    let Ok(()) = simulation.run(market, START.plus_s(5));
    let prices: Vec<_> =
        simulation.venue(VENUE).unwrap().fills().iter().map(|f| f.price.to_string()).collect();
    assert_eq!(prices, ["100.2"]);
}

/// One slice of 0.008 that rests at 100 from the 500th millisecond on, under each assumption. Returns the exchange's
/// fills, and the number of orders that the engine refused.
fn one_slice_each(
    lot: Qty,
    patience_ms: i64,
    gaps: &[Gap],
    market: &[Record],
) -> [(Vec<(Liquidity, Qty)>, usize); 3] {
    QueueAssumption::ALL.map(|queue| {
        let mut config = engine_config();
        config.instruments[0].lot = lot;
        let setup = Setup {
            accounts: vec![(config, FEES)],
            strategies: Box::new(move || {
                let symbol = spec().symbol;
                let begins = START.plus_ms(500);
                let mut slicer = Slicer::new("slicer", VENUE, symbol.as_str(), begins, milli(8), 1);
                slicer.patience_ns = patience_ms * time::NS_PER_MS;
                vec![Box::new(slicer)]
            }),
            network: Box::new(FAST),
            queue,
            seed: 1,
            start: START,
            disruptions: vec![],
            gaps: gaps.to_vec(),
        };
        let mut simulation = Simulation::new(setup).unwrap();
        let Ok(()) = simulation.run(market.iter().cloned().map(Ok::<_, Infallible>), START.plus_s(5));
        let fills = simulation.venue(VENUE).unwrap().fills().iter().map(|f| (f.liquidity, f.qty)).collect();
        let refused = |line: &&LogLine| matches!(line, LogLine::Refused { .. });
        (fills, simulation.journal(VENUE).iter().filter(refused).count())
    })
}

/// A quote of 100 / 101 with `qty` thousandths at the bid.
fn bid_of(ts_event_ms: i64, ts_recv_ms: i64, qty: i64, flags: Flags) -> Record {
    let Ok(Record::Quote(quote)) = quote(ts_event_ms, ts_recv_ms, "101") else { unreachable!() };
    Record::Quote(Quote { bid_qty: milli(qty), flags, ..quote })
}

fn sale_at_100(ts_event_ms: i64, ts_recv_ms: i64, qty: i64) -> Record {
    Record::Trade(Trade {
        venue: VENUE,
        symbol: spec().symbol,
        ts_event: Some(START.plus_ms(ts_event_ms)),
        ts_recv: START.plus_ms(ts_recv_ms),
        first_trade_id: 1,
        trade_id: 1,
        price: Price::parse("100").unwrap(),
        qty: milli(qty),
        aggressor: Side::Sell,
        flags: Flags::NONE,
    })
}

/// A third of the 0.010 ahead is canceled under pro_rata, and that is no multiple of the lot size.
#[test]
fn what_a_resting_order_leaves_can_be_ordered_again() {
    for sold in [7, 8, 10] {
        let market = [
            bid_of(100, 110, 10, Flags::NONE),
            bid_of(700, 710, 30, Flags::NONE),
            bid_of(800, 810, 20, Flags::NONE),
            sale_at_100(900, 910, sold),
        ];
        for (fills, refused) in one_slice_each(milli(1), 1_000, &[], &market) {
            assert_eq!(refused, 0, "sold {sold}: {fills:?}");
            assert!(fills.iter().all(|(_, qty)| qty.0 % milli(1).0 == 0), "sold {sold}: {fills:?}");
            assert_eq!(fills.iter().map(|(_, qty)| qty.0).sum::<i64>(), milli(8).0, "sold {sold}: {fills:?}");
        }
    }
}

/// 0.012 are ahead when the order arrives, and 0.008 of them are sold. The quote and the trade have the same exchange
/// time.
#[test]
fn a_quote_that_arrives_before_its_trade_fills_nothing_early() {
    for (quote_at_ms, trade_at_ms) in [(1_010, 1_020), (1_020, 1_010)] {
        let market = [
            bid_of(100, 110, 12, Flags::NONE),
            bid_of(1_000, quote_at_ms, 4, Flags::NONE),
            sale_at_100(1_000, trade_at_ms, 8),
        ];
        let mut market = market.to_vec();
        market.sort_by_key(Record::ts_recv);
        for (fills, _) in one_slice_each(milli(1), 60_000, &[], &market) {
            assert_eq!(fills, [], "the quote arrives at {quote_at_ms} ms");
        }
    }
}

/// The bid falls from 0.030 to 0.020 while 0.010 are ahead, and 0.007 are sold. The quote after the gap is at the
/// exchange before the last one from before the gap was received.
#[test]
fn a_fall_across_a_short_gap_is_not_counted_as_a_cancel() {
    let gap = Gap {
        stream: StreamKey::new(VENUE, Channel::Quotes, spec().symbol),
        from: START.plus_ms(1_050),
        to: START.plus_ms(1_070),
        missing: None,
        first_missing: None,
    };
    let rested = |gaps: &[Gap], flags: Flags, back_at_ms: i64| {
        let market = [
            bid_of(100, 200, 10, Flags::NONE),
            bid_of(1_000, 1_050, 30, Flags::NONE),
            bid_of(back_at_ms, 1_070, 20, flags),
            sale_at_100(1_100, 1_110, 7),
        ];
        one_slice_each(Fixed(1), 60_000, gaps, &market)
            .map(|(fills, _)| fills.iter().map(|(_, qty)| qty.0).sum::<i64>())
    };
    let [conservative, pro_rata, optimistic] = rested(&[], Flags::NONE, 1_020);
    assert!(conservative < pro_rata && pro_rata < optimistic, "without a gap it is a cancel");
    for back_at_ms in [1_020, 1_060] {
        for (gaps, flags) in [
            (vec![gap.clone()], Flags::FIRST_AFTER_GAP),
            (vec![gap.clone()], Flags::NONE),
            (vec![], Flags::FIRST_AFTER_GAP),
        ] {
            assert_eq!(rested(&gaps, flags, back_at_ms), [0, 0, 0], "{back_at_ms} {gaps:?} {flags:?}");
        }
    }
}

/// Bought 5 ms after the funding time. Nothing had woken the exchange in between.
#[test]
fn paper_trading_charges_funding_before_an_order_that_comes_after_it() {
    let (events, mut inbox) = inbox(InboxConfig::default());
    let market = inbox.add_feed(16);
    let (funding_time, clock) = (START.plus_s(1), Arc::new(AtomicI64::new(START.0)));
    let now = Arc::clone(&clock);
    let (mut gateway, mut feed, exchange) =
        paper_venue(VENUE, FEES, 0, events, market, move || TsNs(now.load(Ordering::SeqCst)));
    let Ok(quote) = quote(0, 0, "100.1");
    feed.push(quote);
    feed.push(Record::Mark(Mark {
        venue: VENUE,
        symbol: spec().symbol,
        channel: Channel::Marks,
        ts_event: Some(START),
        ts_recv: START,
        mark_price: Some(Price::parse("100").unwrap()),
        index_price: None,
        funding_rate: Some(Rate::parse("0.001").unwrap()),
        funding_time: Some(funding_time),
        flags: Flags::NONE,
    }));
    // With the answer, the exchange has everything before it.
    gateway.send(VenueRequest::Lookup { id: OrderId(9) });
    loop {
        match inbox.next(Duration::from_secs(30)) {
            Next::Item(Input::Venue(..)) => break,
            Next::Item(_) => {}
            other => panic!("no answer: {other:?}"),
        }
    }
    clock.store(funding_time.plus_ms(5).0, Ordering::SeqCst);
    let order = NewOrder {
        id: OrderId(1),
        venue: VENUE,
        symbol: spec().symbol,
        side: Side::Buy,
        price: Price::parse("100.1").unwrap(),
        qty: milli(1),
        tif: TimeInForce::Ioc,
        reduce_only: false,
    };
    gateway.send(VenueRequest::Place { order, expires_at: START.plus_s(5) });
    drop((gateway, feed));
    let exchange = exchange.join().unwrap();
    assert_eq!((exchange.fills().len(), exchange.fundings()), (1, &[][..]));
}

/// Buys once after a quote, once while quotes are missing, and once after the next quote.
#[test]
fn paper_trading_does_not_fill_from_a_quote_before_the_connection_was_lost() {
    let (events, mut inbox) = inbox(InboxConfig::default());
    let market = inbox.add_feed(16);
    let (mut gateway, mut feed, exchange) = paper_venue(VENUE, FEES, 0, events, market, || START);
    let mut buy = |id| {
        let order = NewOrder {
            id: OrderId(id),
            venue: VENUE,
            symbol: spec().symbol,
            side: Side::Buy,
            price: Price::parse("100.1").unwrap(),
            qty: milli(1),
            tif: TimeInForce::Ioc,
            reduce_only: false,
        };
        gateway.send(VenueRequest::Place { order, expires_at: START.plus_s(5) });
    };
    let Ok(quote) = quote(0, 0, "100.1");
    feed.push(quote.clone());
    buy(1);
    feed.quotes_missing(spec().symbol);
    buy(2);
    feed.push(quote);
    buy(3);
    drop((gateway, feed));
    let filled: Vec<_> = exchange.join().unwrap().fills().iter().map(|f| f.id).collect();
    assert_eq!(filled, [OrderId(1), OrderId(3)]);
}

#[test]
fn a_restarted_strategy_has_seen_the_whole_day() {
    let seen = Rc::new(Cell::new(0));
    let counter = seen.clone();
    let factory = move || -> Vec<Box<dyn Strategy>> {
        counter.set(0);
        vec![Box::new(BuyOnce { at: START, ask: Fixed(0), done: true, seen: counter.clone() })]
    };
    let crash = Disruption::CrashAfter { effects: 0, down_ns: 90 * time::NS_PER_S };
    let mut simulation = simulation(Box::new(factory), FAST, vec![(START.plus_s(600), crash)]);
    let records = market(5);
    let total = records.len();
    let Ok(()) = simulation.run(records, START.plus_s(60 * MINUTES + 60));
    assert_eq!(simulation.restarts(), 1);
    assert_eq!(seen.get(), total, "also receives the market data of the time it was dead");
}
