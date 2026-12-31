//! The funding of the simulated exchange. Times are made by hand.
#![allow(clippy::unwrap_used)]

use tp_backtest::{Fees, SimVenue};
use tp_execution::{VenueEvent, VenueRequest};
use tp_schema::*;

const VENUE: Venue = Venue::Okx;
const FEES: Fees = Fees { maker_ppm: 0, taker_ppm: 0 };
const FUNDING: TsNs = TsNs::from_s(1_000);

fn price(text: &str) -> Price {
    Price::parse(text).unwrap()
}

fn qty(text: &str) -> Qty {
    Qty::parse(text).unwrap()
}

fn quote(bid: &str, ask: &str) -> Record {
    Record::Quote(Quote {
        venue: VENUE,
        symbol: "X".into(),
        ts_event: None,
        ts_recv: TsNs(0),
        update_id: 0,
        bid_price: price(bid),
        bid_qty: qty("100"),
        ask_price: price(ask),
        ask_qty: qty("100"),
        flags: Flags::NONE,
    })
}

fn mark(mark_price: Option<&str>, rate: Option<&str>, time: Option<TsNs>) -> Record {
    Record::Mark(Mark {
        venue: VENUE,
        symbol: "X".into(),
        channel: Channel::Marks,
        ts_event: None,
        ts_recv: TsNs(0),
        mark_price: mark_price.map(price),
        index_price: None,
        funding_rate: rate.map(|r| Rate::parse(r).unwrap()),
        funding_time: time,
        flags: Flags::NONE,
    })
}

/// Buys (or sells with a negative quantity) at the ask (or bid) of 100 / 101.
fn trade(venue: &mut SimVenue, at: TsNs, id: u64, side: Side, amount: &str) {
    let order = NewOrder {
        id: OrderId(id),
        venue: VENUE,
        symbol: "X".into(),
        side,
        price: if side == Side::Buy { price("101") } else { price("100") },
        qty: qty(amount),
        tif: TimeInForce::Ioc,
        reduce_only: false,
    };
    venue.request(at, VenueRequest::Place { order, expires_at: at.plus_s(1) });
}

/// A market with quotes and a mark price. The funding time is `FUNDING`.
fn market(rate: &str) -> SimVenue {
    let mut venue = SimVenue::new(VENUE, FEES);
    venue.market(TsNs::from_s(1), &quote("100", "101"));
    venue.market(TsNs::from_s(2), &mark(Some("200"), Some(rate), Some(FUNDING)));
    venue
}

fn fundings(said: &tp_backtest::Said) -> Vec<Funding> {
    said.stream
        .iter()
        .filter_map(|e| if let VenueEvent::Funding(f) = e { Some(f.clone()) } else { None })
        .collect()
}

#[test]
fn a_long_pays_mark_price_times_rate_for_each_coin() {
    let mut venue = market("0.0001");
    trade(&mut venue, TsNs::from_s(3), 1, Side::Buy, "3");
    assert_eq!(venue.next_deadline(), Some(FUNDING));
    let cash = venue.cash(&"X".into());
    let said = venue.on_time(FUNDING);
    let [payment] = &fundings(&said)[..] else { panic!("{said:?}") };
    // 200 * 0.0001 = 0.02 for each coin, 3 coins.
    assert_eq!((payment.per_coin, payment.position), (price("0.02"), qty("3")));
    assert_eq!(cash - venue.cash(&"X".into()), Money::of(price("0.06"), qty("1")));
    assert_eq!(venue.next_deadline(), None);
}

#[test]
fn a_short_receives_what_a_long_pays() {
    let mut longs = market("0.0001");
    let mut shorts = market("0.0001");
    trade(&mut longs, TsNs::from_s(3), 1, Side::Buy, "2.5");
    trade(&mut shorts, TsNs::from_s(3), 1, Side::Sell, "2.5");
    let (before_long, before_short) = (longs.cash(&"X".into()), shorts.cash(&"X".into()));
    longs.on_time(FUNDING);
    shorts.on_time(FUNDING);
    let paid_by_long = before_long - longs.cash(&"X".into());
    let received_by_short = shorts.cash(&"X".into()) - before_short;
    assert!(paid_by_long > Money::ZERO);
    assert_eq!(paid_by_long, received_by_short);
    // A negative rate turns it around.
    let mut negative = market("-0.0001");
    trade(&mut negative, TsNs::from_s(3), 1, Side::Buy, "2.5");
    let before = negative.cash(&"X".into());
    negative.on_time(FUNDING);
    assert_eq!(negative.cash(&"X".into()) - before, paid_by_long);
}

#[test]
fn a_position_closed_before_the_funding_time_pays_nothing() {
    let mut venue = market("0.0001");
    trade(&mut venue, TsNs::from_s(3), 1, Side::Buy, "1");
    trade(&mut venue, TsNs::from_s(4), 2, Side::Sell, "1");
    let cash = venue.cash(&"X".into());
    let said = venue.on_time(FUNDING);
    assert!(fundings(&said).is_empty() && venue.fundings().is_empty());
    assert_eq!(venue.cash(&"X".into()), cash);
    assert_eq!(venue.next_deadline(), None, "the time is over, also if nothing was charged");
}

#[test]
fn funding_is_charged_once_though_the_rate_is_streamed_many_times() {
    let mut venue = market("0.0001");
    trade(&mut venue, TsNs::from_s(3), 1, Side::Buy, "1");
    for s in 4..10 {
        venue.market(TsNs::from_s(s), &mark(Some("200"), Some("0.0001"), Some(FUNDING)));
    }
    let said = venue.on_time(FUNDING);
    assert_eq!(fundings(&said).len(), 1);
    // The stream still names the time after it, and the call comes again.
    let again = venue.market(FUNDING.plus_s(1), &mark(Some("200"), Some("0.0001"), Some(FUNDING)));
    assert!(fundings(&again).is_empty() && fundings(&venue.on_time(FUNDING.plus_s(2))).is_empty());
    assert_eq!(venue.fundings().len(), 1);
    // The last rate before the time is the one that counts.
    let mut venue = market("0.0001");
    trade(&mut venue, TsNs::from_s(3), 1, Side::Buy, "1");
    venue.market(TsNs::from_s(4), &mark(Some("300"), Some("0.0002"), Some(FUNDING)));
    assert_eq!(fundings(&venue.on_time(FUNDING))[0].per_coin, price("0.06"));
}

#[test]
fn no_rate_for_a_funding_time_charges_nothing() {
    let mut venue = SimVenue::new(VENUE, FEES);
    venue.market(TsNs::from_s(1), &quote("100", "101"));
    // A mark price without a rate, and no funding time at all.
    venue.market(TsNs::from_s(2), &mark(Some("200"), None, None));
    trade(&mut venue, TsNs::from_s(3), 1, Side::Buy, "1");
    assert_eq!(venue.next_deadline(), None);
    assert!(fundings(&venue.on_time(FUNDING.plus_s(10_000))).is_empty());
    // A rate without any mark price cannot be charged either, and does not hold the clock.
    let mut venue = SimVenue::new(VENUE, FEES);
    venue.market(TsNs::from_s(1), &quote("100", "101"));
    venue.market(TsNs::from_s(2), &mark(None, Some("0.0001"), Some(FUNDING)));
    trade(&mut venue, TsNs::from_s(3), 1, Side::Buy, "1");
    assert!(fundings(&venue.on_time(FUNDING)).is_empty());
    assert_eq!(venue.next_deadline(), None);
}

/// OKX sends the mark price and the rate in messages of their own.
#[test]
fn a_message_with_only_the_rate_keeps_the_mark_price() {
    let mut venue = SimVenue::new(VENUE, FEES);
    venue.market(TsNs::from_s(1), &quote("100", "101"));
    venue.market(TsNs::from_s(2), &mark(Some("200"), None, None));
    venue.market(TsNs::from_s(3), &mark(None, Some("0.0001"), Some(FUNDING)));
    trade(&mut venue, TsNs::from_s(4), 1, Side::Buy, "1");
    assert_eq!(fundings(&venue.on_time(FUNDING))[0].per_coin, price("0.02"));
}

#[test]
fn a_fill_after_the_funding_time_is_not_charged() {
    let mut venue = market("0.0001");
    trade(&mut venue, TsNs::from_s(3), 1, Side::Buy, "1");
    let said = venue.on_time(FUNDING.plus_ms(3));
    let payment = &fundings(&said)[0];
    venue.market(FUNDING.plus_s(1), &quote("100", "101"));
    trade(&mut venue, FUNDING.plus_s(2), 2, Side::Buy, "1");
    assert_eq!((payment.position, payment.ts_event), (qty("1"), FUNDING));
    assert!(venue.fills().iter().all(|f| f.ts_event != payment.ts_event));
    assert!(venue.fills()[1].ts_event > payment.ts_event);
}

#[test]
fn a_snapshot_lists_the_payments_since_a_time() {
    let mut venue = market("0.0001");
    trade(&mut venue, TsNs::from_s(3), 1, Side::Buy, "1");
    venue.on_time(FUNDING);
    let mut listed =
        |since| match venue.request(FUNDING.plus_s(1), VenueRequest::Snapshot { ask: 1, since }).answer {
            Some(VenueEvent::Snapshot(snapshot)) => snapshot.fundings.len(),
            other => panic!("{other:?}"),
        };
    assert_eq!((listed(TsNs(0)), listed(FUNDING.plus_s(1))), (1, 0));
}

/// Bought just after a funding time. The stream still names that time for a moment.
#[test]
fn a_message_that_names_a_funding_time_that_is_over_charges_nothing() {
    let mut venue = SimVenue::new(VENUE, FEES);
    venue.market(TsNs::from_s(1), &quote("100", "101"));
    trade(&mut venue, FUNDING.plus_ms(500), 1, Side::Buy, "1");
    venue.market(FUNDING.plus_s(1), &mark(Some("200"), Some("0.0001"), Some(FUNDING)));
    venue.on_time(FUNDING.plus_s(2));
    assert_eq!(venue.fundings(), []);
}
