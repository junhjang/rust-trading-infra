//! Feeds events to the order engine one by one and checks its actions.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use tp_execution::*;
use tp_limits::BudgetConfig;
use tp_schema::*;

const VENUE: Venue = Venue::BinanceUsdm;
const SYMBOL: &str = "BTCUSDT";

fn config(limit: u32) -> EngineConfig {
    let instrument = |symbol: &str| Instrument {
        venue: VENUE,
        symbol: symbol.into(),
        tick: Price::parse("0.1").unwrap(),
        lot: Qty::parse("0.001").unwrap(),
        min_notional: Money::of(Price::parse("5").unwrap(), Qty::parse("1").unwrap()),
    };
    let budget = BudgetConfig { official_limit: Some(limit), window_ns: time::NS_PER_MINUTE };
    EngineConfig::new(VENUE, vec![instrument(SYMBOL), instrument("ETHUSDT")], budget)
}

/// An engine and its journal. Each step returns the actions.
struct Bench {
    engine: OrderEngine,
    journal: Vec<LogLine>,
    now: TsNs,
    asked: u64,
}

impl Bench {
    fn new(limit: u32) -> Self {
        let engine = OrderEngine::new(config(limit)).unwrap();
        Bench { engine, journal: Vec::new(), now: TsNs::from_s(60), asked: 0 }
    }

    /// An engine that is connected and reconciled with an empty account.
    fn ready() -> Self {
        let mut bench = Bench::new(1_000);
        bench.event(VenueEvent::Connected);
        bench.reconcile(0, vec![], vec![]);
        assert!(bench.engine.is_ready());
        bench
    }

    fn step(&mut self, act: impl FnOnce(&mut OrderEngine, TsNs, &mut Vec<Action>)) -> Vec<Action> {
        let mut out = Vec::new();
        act(&mut self.engine, self.now, &mut out);
        for action in &out {
            match action {
                Action::Log(line) => self.journal.push(line.clone()),
                Action::Send(VenueRequest::Snapshot { ask, .. }) => self.asked = *ask,
                _ => {}
            }
        }
        out
    }

    fn event(&mut self, event: VenueEvent) -> Vec<Action> {
        self.step(|e, now, out| e.event(now, event, out))
    }

    fn command(&mut self, from: &str, command: Command) -> Vec<Action> {
        self.step(|e, now, out| e.command(now, &from.into(), command, out))
    }

    fn after_s(&mut self, seconds: i64) -> Vec<Action> {
        self.now = self.now.plus_s(seconds);
        self.step(|e, now, out| e.on_time(now, out))
    }

    /// Goes from deadline to deadline until a snapshot is requested, and returns the seconds until then.
    fn until_asked(&mut self) -> i64 {
        let (start, asked) = (self.now, self.asked);
        while self.asked == asked {
            self.now = self.engine.next_deadline().unwrap();
            self.step(|e, now, out| e.on_time(now, out));
        }
        self.now.since(start) / time::NS_PER_S
    }

    fn reconcile(&mut self, position: i64, open: Vec<OrderReport>, fills: Vec<Fill>) -> Vec<Action> {
        let positions = BTreeMap::from([(SYMBOL.into(), milli(position))]);
        let (ask, as_of) = (self.asked, self.now);
        self.event(VenueEvent::Snapshot(AccountSnapshot {
            ask,
            as_of,
            open_orders: open,
            positions,
            fills,
            fundings: vec![],
        }))
    }

    fn crash_and_restart(&mut self) {
        self.engine = OrderEngine::restore(config(1_000), &self.journal).unwrap();
    }

    fn position(&self, strategy: &str) -> Qty {
        self.engine.book().position(&strategy.into(), &SYMBOL.into())
    }
}

/// In units of 0.001.
fn milli(n: i64) -> Qty {
    Fixed(n * 100_000)
}

fn order(id: u64, side: Side, qty: i64) -> NewOrder {
    NewOrder {
        id: OrderId(id),
        venue: VENUE,
        symbol: SYMBOL.into(),
        side,
        price: Price::parse("50000").unwrap(),
        qty: milli(qty),
        tif: TimeInForce::Gtc,
        reduce_only: false,
    }
}

fn buy(id: u64, qty: i64) -> Command {
    Command::Submit(order(id, Side::Buy, qty))
}

fn reduce(id: u64, qty: i64) -> Command {
    Command::Submit(NewOrder { reduce_only: true, ..order(id, Side::Sell, qty) })
}

fn cancel(id: u64) -> Command {
    Command::Cancel { venue: VENUE, id: OrderId(id) }
}

fn fill(id: u64, fill_id: u64, side: Side, qty: i64, ts_event: TsNs) -> Fill {
    Fill {
        id: OrderId(id),
        fill_id,
        venue: VENUE,
        symbol: SYMBOL.into(),
        side,
        price: Price::parse("50000").unwrap(),
        qty: milli(qty),
        fee: Money::ZERO,
        liquidity: Liquidity::Taker,
        ts_event,
    }
}

fn report(id: u64, status: OrderStatus, filled: i64) -> OrderReport {
    OrderReport { id: OrderId(id), status, filled: milli(filled), ts_event: TsNs(0) }
}

fn sent(actions: &[Action]) -> Vec<&VenueRequest> {
    actions.iter().filter_map(|a| if let Action::Send(r) = a { Some(r) } else { None }).collect()
}

/// The time since which a snapshot is to list the fills.
fn asks_since(actions: &[Action]) -> Option<TsNs> {
    let since =
        |r: &VenueRequest| if let VenueRequest::Snapshot { since, .. } = r { Some(*since) } else { None };
    sent(actions).into_iter().find_map(since)
}

/// The time until which the exchange keeps the orders, if it is told a new one.
fn extended_to(actions: &[Action]) -> Option<TsNs> {
    let until =
        |r: &VenueRequest| if let VenueRequest::ExtendDeadMan { until } = r { Some(*until) } else { None };
    sent(actions).into_iter().find_map(until)
}

fn told(actions: &[Action]) -> Vec<&OrderUpdate> {
    actions.iter().filter_map(|a| if let Action::Notify(_, u) = a { Some(u) } else { None }).collect()
}

fn refusal(actions: &[Action]) -> Option<Refusal> {
    told(actions).into_iter().find_map(|u| match u {
        OrderUpdate::Refused { why, .. } | OrderUpdate::CancelRefused { why, .. } => Some(*why),
        _ => None,
    })
}

fn alerts(actions: &[Action]) -> usize {
    actions.iter().filter(|a| matches!(a, Action::Alert(_))).count()
}

fn placed(actions: &[Action]) -> usize {
    sent(actions).iter().filter(|r| matches!(r, VenueRequest::Place { .. })).count()
}

#[test]
fn the_intent_is_logged_before_the_order_is_sent() {
    let mut bench = Bench::ready();
    let actions = bench.command("a", buy(1, 10));
    let logged = actions.iter().position(|a| matches!(a, Action::Log(LogLine::Intent { .. }))).unwrap();
    let place = actions.iter().position(|a| matches!(a, Action::Send(VenueRequest::Place { .. }))).unwrap();
    assert!(logged < place);
}

#[test]
fn nothing_is_placed_before_the_account_is_reconciled() {
    let mut bench = Bench::new(1_000);
    assert_eq!(refusal(&bench.command("a", buy(1, 10))), Some(Refusal::NotConnected));
    bench.event(VenueEvent::Connected);
    assert_eq!(refusal(&bench.command("a", buy(1, 10))), Some(Refusal::NotReconciled));
    bench.reconcile(0, vec![], vec![]);
    assert_eq!(placed(&bench.command("a", buy(1, 10))), 1);
}

#[test]
fn a_snapshot_asked_before_the_reconnect_does_not_open_the_gate() {
    let mut bench = Bench::ready();
    bench.after_s(60);
    let stale = bench.asked;
    bench.event(VenueEvent::Disconnected);
    bench.event(VenueEvent::Connected);
    let late = AccountSnapshot { ask: stale, as_of: bench.now, ..AccountSnapshot::default() };
    bench.event(VenueEvent::Snapshot(late));
    assert!(!bench.engine.is_ready());
    bench.reconcile(0, vec![], vec![]);
    assert!(bench.engine.is_ready());
}

#[test]
fn a_snapshot_without_an_answer_is_requested_every_2_seconds_after_a_reconnect() {
    let mut bench = Bench::ready();
    bench.event(VenueEvent::Disconnected);
    bench.event(VenueEvent::Connected);
    for _ in 0..100 {
        assert_eq!(refusal(&bench.command("a", buy(1, 10))), Some(Refusal::NotReconciled));
        assert_eq!(bench.until_asked(), 2);
    }
    bench.reconcile(0, vec![], vec![]);
    assert_eq!(placed(&bench.command("a", buy(1, 10))), 1);
    assert_eq!(bench.until_asked(), 60);
}

/// The answer is to a request on this connection, but tells of a time before the last snapshot.
#[test]
fn a_snapshot_older_than_the_last_one_does_not_open_the_gate_and_is_requested_again() {
    let mut bench = Bench::ready();
    let as_of = bench.now.plus_ms(-1);
    bench.event(VenueEvent::Disconnected);
    bench.event(VenueEvent::Connected);
    for _ in 0..3 {
        let positions = BTreeMap::from([(SYMBOL.into(), milli(7))]);
        let old = AccountSnapshot { ask: bench.asked, as_of, positions, ..Default::default() };
        assert_eq!(bench.event(VenueEvent::Snapshot(old)), []);
        assert_eq!(refusal(&bench.command("a", buy(1, 10))), Some(Refusal::NotReconciled));
        assert_eq!(bench.until_asked(), 2);
    }
    bench.reconcile(0, vec![], vec![]);
    assert_eq!(placed(&bench.command("a", buy(1, 10))), 1);
}

#[test]
fn an_unanswered_order_is_looked_up_and_never_sent_again() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    let mut actions = bench.after_s(2);
    assert!(sent(&actions).contains(&&VenueRequest::Lookup { id: OrderId(1) }));

    // Before the expiry, "not found" may mean that the request is still on its way.
    actions.extend(bench.event(VenueEvent::NotFound { id: OrderId(1), as_of: bench.now }));
    assert!(told(&actions).is_empty());
    actions.extend(bench.after_s(4));
    let end = bench.event(VenueEvent::NotFound { id: OrderId(1), as_of: bench.now });
    let not_placed = OrderUpdate::Closed { id: OrderId(1), status: OrderStatus::NotPlaced, filled: milli(0) };
    assert_eq!(told(&end), [&not_placed]);
    assert_eq!(placed(&actions), 0);
}

#[test]
fn an_order_sent_just_before_the_crash_is_found_after_it() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.crash_and_restart();
    let actions = bench.event(VenueEvent::Connected);
    assert!(sent(&actions).contains(&&VenueRequest::Lookup { id: OrderId(1) }));
    // Fills may arrive before the response.
    let actions = bench.reconcile(4, vec![], vec![fill(1, 77, Side::Buy, 4, bench.now)]);
    assert!(matches!(told(&actions)[..], [OrderUpdate::Accepted { .. }, OrderUpdate::Filled(_)]));
    assert_eq!(bench.position("a"), milli(4));
    assert!(bench.engine.is_ready());
}

#[test]
fn restart_gives_exactly_the_state_that_was_running() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Placed { id: OrderId(1), ts_event: None });
    bench.command("b", buy(2, 5));
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 10, bench.now)));
    bench.command("b", cancel(2));
    bench.step(|e, now, out| e.operator(now, Operator::Halt, out));
    let running = bench.engine.book().clone();
    bench.crash_and_restart();
    assert_eq!(*bench.engine.book(), running);
    assert!(bench.engine.book().halted(), "a restart does not lift the halt");
}

#[test]
fn the_same_fill_counts_once_and_order_of_arrival_does_not_matter() {
    let one = fill(1, 1, Side::Buy, 4, TsNs::from_s(61));
    let two = fill(1, 2, Side::Buy, 6, TsNs::from_s(61));
    let events = [
        VenueEvent::Placed { id: OrderId(1), ts_event: None },
        VenueEvent::Fill(one.clone()),
        VenueEvent::Fill(two),
        VenueEvent::Fill(one),
        VenueEvent::Report(report(1, OrderStatus::Filled, 10)),
        VenueEvent::Report(report(1, OrderStatus::New, 0)),
    ];
    for start in 0..events.len() {
        let mut bench = Bench::ready();
        bench.command("a", buy(1, 10));
        let mut updates = Vec::new();
        for event in events.iter().cycle().skip(start).take(events.len()) {
            updates.extend(bench.event(event.clone()));
        }
        let told = told(&updates);
        let count = |f: fn(&OrderUpdate) -> bool| told.iter().filter(|u| f(u)).count();
        assert_eq!(count(|u| matches!(u, OrderUpdate::Accepted { .. })), 1);
        assert_eq!(count(|u| matches!(u, OrderUpdate::Filled(_))), 2);
        let last = OrderUpdate::Closed { id: OrderId(1), status: OrderStatus::Filled, filled: milli(10) };
        assert_eq!(told.last(), Some(&&last), "the closing notice comes after all fills");
        assert_eq!(bench.position("a"), milli(10));
    }
}

/// Some exchanges number the fills of each symbol separately.
#[test]
fn fills_of_two_symbols_may_have_the_same_number() {
    let mut bench = Bench::ready();
    let eth = |f: Fill| Fill { symbol: "ETHUSDT".into(), ..f };
    bench.command("a", buy(1, 10));
    bench.command("a", Command::Submit(NewOrder { symbol: "ETHUSDT".into(), ..order(2, Side::Buy, 10) }));
    bench.event(VenueEvent::Fill(fill(1, 77, Side::Buy, 10, bench.now)));
    bench.event(VenueEvent::Fill(eth(fill(2, 77, Side::Buy, 4, bench.now))));
    assert_eq!(bench.position("a"), milli(10));
    assert_eq!(bench.engine.book().position(&"a".into(), &"ETHUSDT".into()), milli(4));
}

#[test]
fn a_close_that_overtakes_its_fills_waits_for_them() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    let actions = bench.event(VenueEvent::Report(report(1, OrderStatus::Canceled, 4)));
    assert!(matches!(told(&actions)[..], [OrderUpdate::Accepted { .. }]));
    // If the fills never arrive, they are fetched with a snapshot.
    let actions = bench.after_s(2);
    assert!(sent(&actions).iter().any(|r| matches!(r, VenueRequest::Snapshot { .. })));
    let actions = bench.reconcile(4, vec![], vec![fill(1, 9, Side::Buy, 4, bench.now)]);
    let closed = OrderUpdate::Closed { id: OrderId(1), status: OrderStatus::Canceled, filled: milli(4) };
    assert_eq!(told(&actions).last(), Some(&&closed));
}

#[test]
fn an_order_that_ended_while_we_were_away_is_looked_up() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Placed { id: OrderId(1), ts_event: None });
    // The dead man's switch canceled the order while disconnected. The notice was lost with the stream, and
    // after the reconnect the order is missing from the open orders.
    bench.event(VenueEvent::Disconnected);
    bench.event(VenueEvent::Connected);
    let actions = bench.reconcile(0, vec![], vec![]);
    assert!(sent(&actions).contains(&&VenueRequest::Lookup { id: OrderId(1) }));
    let actions = bench.event(VenueEvent::Found(report(1, OrderStatus::Canceled, 0)));
    let closed = OrderUpdate::Closed { id: OrderId(1), status: OrderStatus::Canceled, filled: milli(0) };
    assert_eq!(told(&actions), [&closed]);
}

#[test]
fn a_cancel_waits_until_the_order_is_known_to_exist_and_is_retried() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    let early = bench.command("a", cancel(1));
    assert!(sent(&early).is_empty());
    let cancel_request = VenueRequest::Cancel { id: OrderId(1) };
    let actions = bench.event(VenueEvent::Placed { id: OrderId(1), ts_event: None });
    assert!(sent(&actions).contains(&&cancel_request));
    assert!(sent(&bench.after_s(2)).contains(&&cancel_request), "sent again without a response");
    // The cancel is refused if the order is already closed. Query how it ended.
    let actions = bench.event(VenueEvent::CancelRefused { id: OrderId(1) });
    assert!(sent(&actions).contains(&&VenueRequest::Lookup { id: OrderId(1) }));
}

#[test]
fn a_strategy_cannot_touch_what_is_not_its_own() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 10, bench.now)));
    bench.command("a", buy(2, 5));
    assert_eq!(refusal(&bench.command("b", cancel(2))), Some(Refusal::NotOwner));
    assert_eq!(refusal(&bench.command("b", reduce(3, 1))), Some(Refusal::ExceedsOwnPosition));
    assert_eq!(placed(&bench.command("a", reduce(4, 6))), 1);
    assert_eq!(
        refusal(&bench.command("a", reduce(5, 5))),
        Some(Refusal::ExceedsOwnPosition),
        "a reducing order for 6 is already out"
    );
    assert_eq!(placed(&bench.command("a", reduce(6, 4))), 1);
}

/// The plain sell and the reducing order together would turn the position short.
#[test]
fn a_reducing_order_counts_every_order_already_out_on_its_side() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 10, bench.now)));
    bench.command("a", Command::Submit(order(2, Side::Sell, 8)));
    assert_eq!(refusal(&bench.command("a", reduce(3, 10))), Some(Refusal::ExceedsOwnPosition));
    assert_eq!(placed(&bench.command("a", reduce(4, 2))), 1);
}

/// Only what is left of an order counts. The part that has been filled is already in the position.
#[test]
fn a_reducing_order_counts_only_what_is_left_of_orders_already_out() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 10, bench.now)));
    bench.command("a", Command::Submit(order(2, Side::Sell, 8)));
    bench.event(VenueEvent::Fill(fill(2, 2, Side::Sell, 5, bench.now)));
    // Position 5, and 3 of the sell are left.
    assert_eq!(refusal(&bench.command("a", reduce(3, 3))), Some(Refusal::ExceedsOwnPosition));
    assert_eq!(placed(&bench.command("a", reduce(4, 2))), 1);
}

#[test]
fn orders_the_venue_would_reject_are_not_sent() {
    let mut bench = Bench::ready();
    let with = |change: fn(&mut NewOrder)| {
        let mut order = order(1, Side::Buy, 10);
        change(&mut order);
        Command::Submit(order)
    };
    for (command, why) in [
        (with(|o| o.symbol = "NOPE".into()), Refusal::UnknownInstrument),
        (with(|o| o.price.0 += 1), Refusal::OffTick),
        (with(|o| o.price.0 = 0), Refusal::OffTick),
        (with(|o| o.qty.0 += 1), Refusal::OffLot),
        (with(|o| o.price = Price::parse("100").unwrap()), Refusal::TooSmall),
    ] {
        assert_eq!(refusal(&bench.command("a", command)), Some(why));
    }
}

/// Worth 1, while the exchange wants at least 5. Exchanges make this exception so that a rest can be closed.
#[test]
fn a_rest_below_the_minimum_can_be_closed() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 1));
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 1, bench.now)));
    let small = NewOrder { price: Price::parse("1000").unwrap(), ..order(2, Side::Sell, 1) };
    assert_eq!(refusal(&bench.command("a", Command::Submit(small.clone()))), Some(Refusal::TooSmall));
    let closing = NewOrder { reduce_only: true, ..small };
    assert_eq!(placed(&bench.command("a", Command::Submit(closing))), 1);
}

#[test]
fn an_id_is_one_order() {
    let mut bench = Bench::ready();
    assert_eq!(placed(&bench.command("a", buy(1, 10))), 1);
    assert!(bench.command("a", buy(1, 10)).is_empty(), "the same request is handled only once");
    assert_eq!(refusal(&bench.command("a", buy(1, 11))), Some(Refusal::IdReused));
    assert_eq!(refusal(&bench.command("b", buy(1, 10))), Some(Refusal::IdReused));
}

#[test]
fn new_orders_always_leave_room_to_cancel_everything() {
    let mut bench = Bench::new(12);
    bench.event(VenueEvent::Connected);
    bench.reconcile(0, vec![], vec![]);
    let mut open = 0;
    for id in 1..=12 {
        let actions = bench.command("a", buy(id, 10));
        if placed(&actions) == 0 {
            assert_eq!(refusal(&actions), Some(Refusal::RateLimited));
            break;
        }
        bench.event(VenueEvent::Placed { id: OrderId(id), ts_event: None });
        open += 1;
    }
    assert!(open > 1);
    // The dead man extension and every cancel fit in the same window as the last order.
    let extended = sent(&bench.after_s(10)).iter().any(|r| matches!(r, VenueRequest::ExtendDeadMan { .. }));
    assert!(extended, "the extension of the dead man had no room");
    let actions = bench.step(|e, now, out| e.operator(now, Operator::Halt, out));
    let cancels = sent(&actions).iter().filter(|r| matches!(r, VenueRequest::Cancel { .. })).count();
    assert_eq!(cancels, open, "everything can be canceled even when the budget has just run out");
}

#[test]
fn a_429_holds_requests_back_and_cancels_go_first_when_it_lifts() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Placed { id: OrderId(1), ts_event: None });
    bench.command("a", buy(2, 10));
    bench.event(VenueEvent::RateLimited { retry_after_s: Some(30) });
    assert_eq!(
        refusal(&bench.command("a", buy(3, 10))),
        Some(Refusal::RateLimited),
        "new orders are refused at once, never queued"
    );
    assert!(sent(&bench.after_s(3)).is_empty());
    assert!(sent(&bench.command("a", cancel(1))).is_empty());
    let actions = bench.after_s(28);
    let sent = sent(&actions);
    assert_eq!(sent[0], &VenueRequest::Cancel { id: OrderId(1) });
    assert!(sent.contains(&&VenueRequest::Lookup { id: OrderId(2) }));
}

#[test]
fn requests_that_waited_for_the_limit_are_not_sent_while_disconnected() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Placed { id: OrderId(1), ts_event: None });
    bench.event(VenueEvent::RateLimited { retry_after_s: Some(30) });
    bench.command("a", cancel(1));
    bench.event(VenueEvent::Disconnected);
    assert!(sent(&bench.after_s(60)).is_empty());
    let actions = bench.event(VenueEvent::Connected);
    let cancels = sent(&actions).iter().filter(|r| matches!(r, VenueRequest::Cancel { .. })).count();
    assert_eq!(cancels, 1);
}

#[test]
fn an_unexplained_position_blocks_the_symbol_until_a_person_adopts_it() {
    let mut bench = Bench::ready();
    let actions = bench.reconcile(7, vec![], vec![]);
    assert!(actions.iter().any(|a| matches!(a, Action::Alert(_))));
    assert_eq!(refusal(&bench.command("a", buy(1, 10))), Some(Refusal::PositionMismatch));
    let actions = bench.reconcile(7, vec![], vec![]);
    assert!(
        !actions.iter().any(|a| matches!(a, Action::Alert(_))),
        "the same difference is reported only once"
    );

    bench.step(|e, now, out| e.operator(now, Operator::AdoptOutside { symbol: SYMBOL.into() }, out));
    assert_eq!(placed(&bench.command("a", buy(1, 10))), 1);
    assert_eq!(bench.position("a"), milli(0), "not counted as the strategy's share");
    bench.reconcile(7, vec![], vec![]);
    assert!(bench.engine.mismatched().is_empty());
}

/// The snapshot has 10 bought in the position, and the messages of the fills come after it.
#[test]
fn fills_that_explain_the_difference_end_the_mismatch() {
    let mut bench = Bench::ready();
    let matched = bench.now;
    bench.command("a", buy(1, 10));
    let happened = matched.plus_s(59);
    bench.after_s(60);
    bench.reconcile(10, vec![report(1, OrderStatus::PartiallyFilled, 10)], vec![]);
    let left = |bench: &Bench| bench.engine.mismatched().get(&SYMBOL.into()).copied();
    assert_eq!(left(&bench), Some(milli(10)));
    assert_eq!(
        asks_since(&bench.after_s(2)),
        Some(matched),
        "the next snapshot lists what this one left out"
    );
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 4, happened)));
    assert_eq!(left(&bench), Some(milli(6)));
    bench.event(VenueEvent::Fill(fill(1, 2, Side::Buy, 6, happened)));
    assert_eq!(left(&bench), None);
    assert_eq!(placed(&bench.command("a", reduce(2, 1))), 1, "without another snapshot");
    bench.step(|e, now, out| e.operator(now, Operator::AdoptOutside { symbol: SYMBOL.into() }, out));
    assert_eq!(bench.engine.book().account_position(&SYMBOL.into()), milli(10));
}

/// The position of the exchange is behind a fill that arrived.
#[test]
fn a_position_that_is_behind_for_one_snapshot_blocks_for_2_seconds() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 10, bench.now)));
    assert_eq!(bench.until_asked(), 60);
    bench.reconcile(0, vec![], vec![]);
    assert_eq!(refusal(&bench.command("a", reduce(2, 10))), Some(Refusal::PositionMismatch));

    let blocked_s = bench.until_asked();
    bench.reconcile(10, vec![], vec![]);
    assert_eq!(placed(&bench.command("a", reduce(2, 10))), 1);
    assert_eq!(blocked_s, 2);
    assert_eq!(bench.until_asked(), 60);
}

/// The position of the exchange has a fill that is neither in its other answers nor on the stream.
#[test]
fn a_position_that_is_ahead_for_one_snapshot_blocks_for_2_seconds() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Placed { id: OrderId(1), ts_event: None });
    assert_eq!(bench.until_asked(), 60);
    let happened = bench.now;
    bench.reconcile(4, vec![report(1, OrderStatus::New, 0)], vec![]);
    assert_eq!(refusal(&bench.command("a", buy(2, 10))), Some(Refusal::PositionMismatch));

    let blocked_s = bench.until_asked();
    let open = vec![report(1, OrderStatus::PartiallyFilled, 4)];
    bench.reconcile(4, open, vec![fill(1, 1, Side::Buy, 4, happened)]);
    assert_eq!(placed(&bench.command("a", reduce(2, 4))), 1);
    assert_eq!(blocked_s, 2);
}

#[test]
fn a_mismatch_that_stays_is_checked_once_after_2_seconds_and_then_every_60() {
    let mut bench = Bench::ready();
    let mut next_after = |position| {
        bench.reconcile(position, vec![], vec![]);
        bench.until_asked()
    };
    assert_eq!([7, 7, 7, 7].map(&mut next_after), [2, 60, 60, 60]);
    assert_eq!([8, 9].map(&mut next_after), [60, 60], "another difference is still the same mismatch");
    assert_eq!([0, 7, 7].map(&mut next_after), [60, 2, 60], "a match in between makes it a new one");
}

/// The strategy has 10 here and nothing at the exchange, so selling 10 could open a short position.
#[test]
fn only_cancels_pass_while_the_position_differs() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 10, bench.now)));
    bench.command("a", buy(2, 5));
    bench.event(VenueEvent::Placed { id: OrderId(2), ts_event: None });
    bench.after_s(60);
    bench.reconcile(0, vec![report(2, OrderStatus::New, 0)], vec![]);
    assert_eq!(refusal(&bench.command("a", buy(3, 10))), Some(Refusal::PositionMismatch));
    assert_eq!(refusal(&bench.command("a", reduce(4, 10))), Some(Refusal::PositionMismatch));
    let actions = bench.command("a", cancel(2));
    assert!(sent(&actions).contains(&&VenueRequest::Cancel { id: OrderId(2) }));
}

/// The next snapshot could list the fill that made the difference, and it would count twice.
#[test]
fn after_a_difference_is_adopted_its_fills_are_not_requested() {
    let mut bench = Bench::ready();
    bench.after_s(60);
    bench.reconcile(10, vec![], vec![]);
    bench.step(|e, now, out| e.operator(now, Operator::AdoptOutside { symbol: SYMBOL.into() }, out));
    let adopted = bench.now;
    assert_eq!(asks_since(&bench.after_s(60)), Some(adopted));
}

/// A buy and a sell were filled just before the snapshot, which has neither their fills nor a difference.
#[test]
fn fills_of_orders_that_left_the_list_are_requested_from_before_the_snapshot() {
    let mut bench = Bench::ready();
    let matched = bench.now;
    bench.command("a", buy(1, 4));
    bench.command("a", Command::Submit(order(2, Side::Sell, 4)));
    bench.event(VenueEvent::Placed { id: OrderId(1), ts_event: None });
    bench.event(VenueEvent::Placed { id: OrderId(2), ts_event: None });
    bench.after_s(60);
    bench.reconcile(0, vec![], vec![]);
    bench.event(VenueEvent::Found(report(1, OrderStatus::Filled, 4)));
    bench.event(VenueEvent::Found(report(2, OrderStatus::Filled, 4)));
    assert_eq!(asks_since(&bench.after_s(2)), Some(matched));

    let happened = matched.plus_s(59);
    let fills = vec![fill(1, 1, Side::Buy, 4, happened), fill(2, 2, Side::Sell, 4, happened)];
    bench.reconcile(0, vec![], fills);
    let settled = bench.now;
    assert_eq!(bench.engine.book().open_orders().count(), 0);
    assert_eq!(asks_since(&bench.after_s(60)), Some(settled));
}

/// The exchange leaves it out of its answer from then on.
#[test]
fn a_position_from_elsewhere_that_is_closed_ends_the_mismatch() {
    let mut bench = Bench::ready();
    let snapshot = |bench: &Bench, positions: BTreeMap<Symbol, Qty>| {
        let (ask, as_of) = (bench.asked, bench.now);
        VenueEvent::Snapshot(AccountSnapshot { ask, as_of, positions, ..Default::default() })
    };
    let from_elsewhere = snapshot(&bench, BTreeMap::from([("ETHUSDT".into(), milli(1))]));
    bench.event(from_elsewhere);
    assert_eq!(bench.engine.mismatched().len(), 1);
    bench.after_s(60);
    let closed = snapshot(&bench, BTreeMap::new());
    bench.event(closed);
    assert!(bench.engine.mismatched().is_empty(), "{:?}", bench.engine.mismatched());
}

/// It is not in the position that the snapshot reported.
#[test]
fn a_fill_after_the_snapshot_does_not_explain_its_difference() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.reconcile(7, vec![report(1, OrderStatus::New, 0)], vec![]);
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 7, bench.now.plus_ms(1))));
    assert_eq!(bench.engine.mismatched().get(&SYMBOL.into()), Some(&milli(7)));
}

/// The order rests for hours after its first fill, which the exchange then sends once more.
#[test]
fn a_fill_that_comes_again_after_hours_counts_once() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 6));
    let first = fill(1, 1, Side::Buy, 4, bench.now);
    bench.event(VenueEvent::Fill(first.clone()));
    bench.after_s(7 * 3_600);
    bench.reconcile(4, vec![report(1, OrderStatus::PartiallyFilled, 4)], vec![]);
    assert_eq!(bench.event(VenueEvent::Fill(first)), []);
    assert_eq!(bench.position("a"), milli(4));
    assert!(bench.engine.book().order(OrderId(1)).unwrap().is_open());
}

/// The report in the snapshot says 4, and no fill is there.
#[test]
fn after_a_snapshot_that_lacks_a_fill_the_next_one_comes_soon() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    assert_eq!(asks_since(&bench.after_s(2)), None, "nothing is missing");
    bench.after_s(58);
    bench.reconcile(0, vec![report(1, OrderStatus::PartiallyFilled, 4)], vec![]);
    assert!(asks_since(&bench.after_s(2)).is_some());
}

/// Its last message can come after a restart with another journal.
#[test]
fn an_unknown_order_that_has_ended_is_no_problem() {
    let mut bench = Bench::ready();
    assert_eq!(bench.event(VenueEvent::Report(report(9, OrderStatus::Canceled, 0))), []);
    let open = bench.event(VenueEvent::Report(report(9, OrderStatus::New, 0)));
    assert!(matches!(open.as_slice(), [Action::Alert(_)]), "{open:?}");
}

/// Exchanges leave symbols without a position out of their answer.
#[test]
fn a_position_that_the_exchange_does_not_know_is_a_mismatch() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 10, bench.now)));
    bench.after_s(60);
    let snapshot = AccountSnapshot { ask: bench.asked, as_of: bench.now, ..AccountSnapshot::default() };
    let actions = bench.event(VenueEvent::Snapshot(snapshot));
    assert!(actions.iter().any(|a| matches!(a, Action::Alert(_))));
    assert_eq!(refusal(&bench.command("a", buy(2, 10))), Some(Refusal::PositionMismatch));
}

/// A fill at the very time of the snapshot is in the snapshot.
#[test]
fn a_fill_at_the_time_of_the_snapshot_is_part_of_it() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 10, bench.now)));
    bench.reconcile(10, vec![], vec![]);
    assert!(bench.engine.mismatched().is_empty());
}

#[test]
fn fills_newer_than_the_snapshot_are_not_a_mismatch() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    let as_of = bench.now;
    // A fill that happened after the snapshot was taken arrived before the snapshot.
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 10, as_of.plus_ms(1))));
    let snapshot = AccountSnapshot { ask: bench.asked, as_of, ..AccountSnapshot::default() };
    bench.event(VenueEvent::Snapshot(snapshot));
    assert!(bench.engine.mismatched().is_empty());
}

#[test]
fn halting_cancels_everything_and_lets_positions_shrink() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 10, bench.now)));
    bench.command("a", buy(2, 5));
    bench.event(VenueEvent::Placed { id: OrderId(2), ts_event: None });
    let actions = bench.step(|e, now, out| e.operator(now, Operator::Halt, out));
    assert!(sent(&actions).contains(&&VenueRequest::Cancel { id: OrderId(2) }));
    assert_eq!(refusal(&bench.command("a", buy(3, 5))), Some(Refusal::Halted));
    assert_eq!(placed(&bench.command("a", reduce(4, 10))), 1);
    bench.step(|e, now, out| e.operator(now, Operator::Resume, out));
    assert_eq!(placed(&bench.command("a", buy(5, 5))), 1);
}

/// Closing the share of one strategy moves the position of the account away from zero. That is the share of the other.
#[test]
fn a_strategy_can_close_its_share_while_another_one_holds_the_opposite() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 10, bench.now)));
    bench.command("b", Command::Submit(order(2, Side::Sell, 10)));
    bench.event(VenueEvent::Fill(fill(2, 2, Side::Sell, 10, bench.now)));
    let account = |bench: &Bench| bench.engine.book().account_position(&SYMBOL.into());
    assert_eq!(account(&bench), milli(0));

    bench.step(|e, now, out| e.operator(now, Operator::Halt, out));
    assert_eq!(placed(&bench.command("a", reduce(3, 10))), 1);
    bench.event(VenueEvent::Fill(fill(3, 3, Side::Sell, 10, bench.now)));
    assert_eq!((bench.position("a"), bench.position("b")), (milli(0), milli(-10)));
    assert_eq!(account(&bench), milli(-10));
    bench.after_s(60);
    assert_eq!(alerts(&bench.reconcile(-10, vec![], vec![])), 0);
    assert!(bench.engine.mismatched().is_empty());
}

#[test]
fn the_dead_man_is_extended_for_as_long_as_the_link_is_up() {
    let mut bench = Bench::ready();
    assert!(extended_to(&bench.after_s(10)).is_some(), "before the first order");
    let actions = bench.command("a", buy(1, 10));
    assert!(matches!(sent(&actions)[..], [VenueRequest::Place { .. }]));
    bench.event(VenueEvent::Placed { id: OrderId(1), ts_event: None });
    assert!(extended_to(&bench.after_s(10)).is_some());
    bench.event(VenueEvent::Report(report(1, OrderStatus::Canceled, 0)));
    assert_eq!(extended_to(&bench.after_s(10)), Some(bench.now.plus_s(30)), "after the last order");
    bench.event(VenueEvent::Disconnected);
    assert_eq!(extended_to(&bench.after_s(10)), None);
}

/// An extension that is sent together with an order can arrive after it. So only those sent earlier count.
#[test]
fn no_order_is_sent_close_to_the_time_that_the_exchange_has() {
    let mut bench = Bench::ready();
    let mut until = extended_to(&bench.command("a", buy(1, 10)));
    for second in 1..=29 {
        until = extended_to(&bench.after_s(1)).or(until);
        if second == 5 {
            bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 10, bench.now)));
        }
    }
    assert_eq!(placed(&bench.command("a", buy(2, 10))), 1);
    let left = until.unwrap().since(bench.now) / time::NS_PER_S;
    assert!(left >= 20, "{left} s are left");
}

#[test]
fn the_switch_is_set_again_right_after_a_reconnect_without_orders() {
    let mut bench = Bench::ready();
    bench.event(VenueEvent::Disconnected);
    bench.now = bench.now.plus_s(5);
    let actions = bench.event(VenueEvent::Connected);
    assert_eq!(extended_to(&actions), Some(bench.now.plus_s(30)));
}

#[test]
fn a_venue_without_a_verified_limit_is_refused_at_startup() {
    let mut config = config(1);
    config.budget.official_limit = None;
    assert_eq!(OrderEngine::new(config).err(), Some(ConfigError::UnverifiedLimit));
}

#[test]
fn a_fill_of_an_order_from_elsewhere_belongs_to_no_strategy() {
    let mut bench = Bench::ready();
    let actions = bench.event(VenueEvent::Fill(fill(9, 1, Side::Buy, 10, bench.now)));
    assert_eq!((alerts(&actions), told(&actions).len()), (1, 0));
    assert_eq!(bench.position("a"), milli(0));
    bench.after_s(60);
    let actions = bench.reconcile(10, vec![], vec![]);
    assert_eq!(alerts(&actions), 0, "the position of the exchange is explained");
    assert_eq!(placed(&bench.command("a", buy(1, 10))), 1);
}

#[test]
fn an_order_from_elsewhere_is_left_alone_and_reported_once() {
    let mut bench = Bench::ready();
    let open = report(9, OrderStatus::New, 0);
    let actions = bench.event(VenueEvent::Report(open));
    assert_eq!((alerts(&actions), sent(&actions).len()), (1, 0));
    bench.after_s(60);
    let actions = bench.reconcile(0, vec![open], vec![]);
    assert_eq!((alerts(&actions), sent(&actions).len()), (0, 0));
}

#[test]
fn a_fill_after_the_end_of_an_order_still_corrects_the_position() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Report(report(1, OrderStatus::Canceled, 0)));
    let late = fill(1, 1, Side::Buy, 4, bench.now);
    let actions = bench.event(VenueEvent::Fill(late.clone()));
    assert_eq!(alerts(&actions), 1);
    assert_eq!(told(&actions), [&OrderUpdate::Filled(late)]);
    assert_eq!(bench.position("a"), milli(4));
}

#[test]
fn a_live_order_that_the_exchange_denies_stays_open_and_is_queried() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Placed { id: OrderId(1), ts_event: None });
    let asked = |actions: &[Action]| {
        sent(actions).iter().any(|r| matches!(r, VenueRequest::Lookup { id: OrderId(1), .. }))
    };

    let actions = bench.event(VenueEvent::Refused { id: OrderId(1), reason: "no".into() });
    assert_eq!((alerts(&actions), told(&actions).len()), (1, 0));
    assert!(asked(&actions));

    bench.now = bench.now.plus_s(60);
    let actions = bench.event(VenueEvent::NotFound { id: OrderId(1), as_of: bench.now });
    assert_eq!((alerts(&actions), told(&actions).len()), (1, 0));
    assert!(asked(&bench.after_s(1)));

    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 10, bench.now)));
    assert_eq!(bench.position("a"), milli(10));
}

#[test]
fn an_order_that_is_open_after_it_was_refused_is_canceled() {
    let refused = VenueEvent::Refused { id: OrderId(1), reason: "timeout".into() };
    let not_found = VenueEvent::NotFound { id: OrderId(1), as_of: TsNs(i64::MAX) };
    for denied in [refused, not_found] {
        let mut bench = Bench::ready();
        bench.command("a", buy(1, 10));
        // The strategy no longer wants it. That is not sent while the order is unconfirmed.
        bench.command("a", cancel(1));
        bench.event(denied);
        assert!(!bench.engine.book().order(OrderId(1)).unwrap().is_open());

        let actions = bench.event(VenueEvent::Report(report(1, OrderStatus::New, 0)));
        assert_eq!(alerts(&actions), 1);
        assert!(sent(&actions).contains(&&VenueRequest::Cancel { id: OrderId(1) }));
        assert_eq!(told(&actions), [&OrderUpdate::Accepted { id: OrderId(1) }]);
        assert!(bench.engine.book().order(OrderId(1)).unwrap().is_open());
        assert_eq!(alerts(&bench.event(VenueEvent::Report(report(1, OrderStatus::New, 0)))), 0);

        let part = fill(1, 1, Side::Buy, 4, bench.now);
        assert_eq!(alerts(&bench.event(VenueEvent::Fill(part))), 0);
        let actions = bench.event(VenueEvent::Report(report(1, OrderStatus::Canceled, 4)));
        let closed = OrderUpdate::Closed { id: OrderId(1), status: OrderStatus::Canceled, filled: milli(4) };
        assert_eq!(told(&actions), [&closed]);
        assert_eq!(bench.position("a"), milli(4));
    }
}

#[test]
fn fills_of_an_order_that_was_closed_as_refused_are_fetched_within_2_seconds() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Refused { id: OrderId(1), reason: "timeout".into() });
    bench.event(VenueEvent::Found(report(1, OrderStatus::Filled, 10)));
    assert!(asks_since(&bench.after_s(2)).is_some());
    let actions = bench.reconcile(10, vec![], vec![fill(1, 1, Side::Buy, 10, bench.now)]);
    assert!(matches!(told(&actions)[..], [OrderUpdate::Filled(_)]));
    assert_eq!(bench.position("a"), milli(10));
    assert!(bench.engine.mismatched().is_empty());
}

/// The clock of this machine is 3 seconds ahead of the exchange, which drops the request by its own clock.
#[test]
fn not_found_is_final_by_the_clock_of_the_exchange() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    let mut answer_after = |seconds| {
        bench.after_s(seconds);
        let as_of = bench.now.plus_s(-3);
        bench.event(VenueEvent::NotFound { id: OrderId(1), as_of })
    };
    assert!(told(&answer_after(6)).is_empty(), "3 s after the order, the request may still arrive");
    assert!(told(&answer_after(2)).is_empty(), "exactly at the expiry");
    let not_placed = OrderUpdate::Closed { id: OrderId(1), status: OrderStatus::NotPlaced, filled: milli(0) };
    assert_eq!(told(&answer_after(1)), [&not_placed]);
}

#[test]
fn a_closed_order_is_forgotten_6_hours_later_by_the_clock_that_closed_it() {
    let closed = TsNs::from_s(100_000);
    // How far the clock of this machine is ahead of the exchange, and when it takes the snapshot.
    for (ahead_s, later_s, is_known) in [(600, 6 * 3_600 + 1, false), (-600, 6 * 3_600 - 300, true)] {
        let id = OrderId(1);
        let order = order(1, Side::Buy, 10);
        let ts = closed.plus_s(later_s);
        let lines = [
            LogLine::Intent { ts: closed, strategy: "a".into(), order, expires_at: closed.plus_s(5) },
            LogLine::Confirmed { ts: closed, id },
            LogLine::Closed { ts: closed, id, status: OrderStatus::Canceled, reason: None },
            LogLine::Reconciled { ts, as_of: ts.plus_s(-ahead_s) },
        ];
        let engine = OrderEngine::restore(config(1_000), &lines).unwrap();
        assert_eq!(engine.book().order(id).is_some(), is_known, "{ahead_s} s ahead");
    }
}

#[test]
fn a_second_answer_after_a_long_outage_does_not_count_a_fill_again() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Placed { id: OrderId(1), ts_event: None });
    let fills = vec![fill(1, 1, Side::Buy, 4, bench.now)];
    bench.event(VenueEvent::Disconnected);
    bench.now = bench.now.plus_s(7 * 3_600);
    bench.event(VenueEvent::Connected);
    bench.after_s(2);
    // Both answers are to the same request, so both list the fill.
    let open = vec![report(1, OrderStatus::New, 4)];
    bench.reconcile(4, open.clone(), fills.clone());
    assert_eq!(bench.position("a"), milli(4));
    bench.reconcile(4, open, fills);
    assert_eq!(bench.position("a"), milli(4));
}

#[test]
fn an_ended_order_with_missing_fills_is_looked_up_within_2_seconds_after_an_old_answer() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Placed { id: OrderId(1), ts_event: None });
    bench.after_s(60);
    let ask = bench.asked;
    // The request is answered only after the canceled report, which has a fill that did not arrive.
    let answer = AccountSnapshot {
        ask,
        as_of: bench.now,
        open_orders: vec![report(1, OrderStatus::New, 0)],
        ..Default::default()
    };
    bench.event(VenueEvent::Report(report(1, OrderStatus::Canceled, 4)));
    bench.event(VenueEvent::Snapshot(answer));
    let asked = bench.asked;
    bench.after_s(2);
    assert_eq!(bench.asked, asked + 1);
}

fn funding(ts_event: TsNs, position: i64) -> Funding {
    let (mark_price, rate) = (Price::parse("50000").unwrap(), Rate::parse("0.0001").unwrap());
    Funding {
        venue: VENUE,
        symbol: SYMBOL.into(),
        ts_event,
        rate,
        mark_price,
        per_coin: Funding::per_coin(mark_price, rate).unwrap(),
        position: milli(position),
    }
}

fn funded(actions: &[Action]) -> usize {
    actions.iter().filter(|a| matches!(a, Action::Funded(_))).count()
}

#[test]
fn the_same_funding_twice_is_logged_once() {
    let mut bench = Bench::ready();
    let payment = funding(bench.now, 4);
    let first = bench.event(VenueEvent::Funding(payment.clone()));
    assert_eq!(funded(&first), 1);
    assert!(first.contains(&Action::Log(LogLine::Funded { ts: bench.now, funding: payment.clone() })));
    let second = bench.event(VenueEvent::Funding(payment.clone()));
    assert!(second.is_empty());
    // Also after a restart, and in a snapshot that lists it again.
    bench.crash_and_restart();
    bench.event(VenueEvent::Connected);
    let (ask, as_of) = (bench.asked, bench.now);
    let snapshot = AccountSnapshot { ask, as_of, fundings: vec![payment], ..AccountSnapshot::default() };
    let actions = bench.event(VenueEvent::Snapshot(snapshot));
    assert_eq!(funded(&actions), 0);
    let lines = bench.journal.iter().filter(|line| matches!(line, LogLine::Funded { .. }));
    assert_eq!(lines.count(), 1);
}

#[test]
fn funding_settled_while_disconnected_is_found_at_reconciliation() {
    let mut bench = Bench::ready();
    bench.event(VenueEvent::Disconnected);
    bench.now = bench.now.plus_s(600);
    let (missed, other) = (funding(bench.now.plus_s(-300), 4), funding(bench.now.plus_s(-100), 4));
    bench.event(VenueEvent::Connected);
    bench.after_s(1);
    let (ask, as_of) = (bench.asked, bench.now);
    // In any order, and one of them is also on the stream.
    let fundings = vec![other.clone(), missed.clone()];
    bench.event(VenueEvent::Funding(other.clone()));
    let snapshot = AccountSnapshot { ask, as_of, fundings, ..AccountSnapshot::default() };
    let actions = bench.event(VenueEvent::Snapshot(snapshot));
    assert_eq!(funded(&actions), 1);
    let logged: Vec<_> = bench
        .journal
        .iter()
        .filter_map(
            |line| if let LogLine::Funded { funding, .. } = line { Some(funding.ts_event) } else { None },
        )
        .collect();
    assert_eq!(logged, [other.ts_event, missed.ts_event]);
}

#[test]
fn a_journal_from_before_funding_still_loads() {
    let old = "{\"kind\":\"halted\",\"ts\":1,\"on\":true}\n";
    let snapshot = "{\"ask\":1,\"as_of\":5,\"open_orders\":[],\"positions\":{},\"fills\":[]}";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orders.jsonl");
    std::fs::write(&path, old).unwrap();
    assert_eq!(OrderLog::read(&path).unwrap(), [LogLine::Halted { ts: TsNs(1), on: true }]);
    let snapshot: AccountSnapshot = serde_json::from_str(snapshot).unwrap();
    assert!(snapshot.fundings.is_empty());
}

#[test]
fn a_payment_that_nobody_owns_is_logged_and_changes_no_position() {
    let mut bench = Bench::ready();
    bench.command("a", buy(1, 10));
    bench.event(VenueEvent::Fill(fill(1, 1, Side::Buy, 4, bench.now.plus_s(-5))));
    let before = bench.position("a");
    let actions = bench.event(VenueEvent::Funding(funding(bench.now, 4)));
    assert_eq!(funded(&actions), 1);
    assert_eq!(bench.position("a"), before);
    assert!(bench.engine.mismatched().is_empty());
}

/// The timer that repeats a request can be due when the limit lifts.
#[test]
fn a_request_that_waited_for_the_limit_is_sent_once() {
    for retry in 1..=12 {
        let mut bench = Bench::ready();
        bench.command("a", buy(1, 10));
        bench.event(VenueEvent::Placed { id: OrderId(1), ts_event: None });
        bench.command("a", cancel(1));
        bench.event(VenueEvent::RateLimited { retry_after_s: Some(retry) });
        for second in 0..=retry {
            let actions = bench.after_s(1);
            let sent = sent(&actions);
            let once = sent.iter().all(|r| sent.iter().filter(|s| s == &r).count() == 1);
            assert!(once, "retry after {retry}s, second {second}: {sent:?}");
        }
    }
}
