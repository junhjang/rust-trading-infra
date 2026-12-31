//! Funding payments in the ledger of each strategy.
#![allow(clippy::unwrap_used)]

use tp_portfolio::Ledger;
use tp_schema::*;

const VENUE: Venue = Venue::Okx;

fn fill(fill_id: u64, ts: i64, side: Side, price: &str, qty: &str) -> Fill {
    Fill {
        id: OrderId(fill_id),
        fill_id,
        venue: VENUE,
        symbol: "X".into(),
        side,
        price: Price::parse(price).unwrap(),
        qty: Qty::parse(qty).unwrap(),
        fee: Money::ZERO,
        liquidity: Liquidity::Taker,
        ts_event: TsNs(ts),
    }
}

/// A rate of 16 decimals.
fn funding(ts: i64, position: &str) -> Funding {
    let (mark_price, rate) = (Price::parse("42310.6").unwrap(), Rate::parse("0.0001875391284828").unwrap());
    Funding {
        venue: VENUE,
        symbol: "X".into(),
        ts_event: TsNs(ts),
        rate,
        mark_price,
        per_coin: Funding::per_coin(mark_price, rate).unwrap(),
        position: Qty::parse(position).unwrap(),
    }
}

fn paid(ledger: &Ledger, strategy: &str) -> Money {
    let own = ledger.accounts().filter(|((s, ..), _)| *s == StrategyId::from(strategy));
    own.map(|(_, account)| account.funding).sum()
}

#[test]
fn funding_of_all_strategies_sums_to_the_accounts_exactly() {
    let mut ledger = Ledger::default();
    let shares = [("a", "0.00000001"), ("b", "1.3"), ("c", "-0.77777777")];
    for (n, (strategy, qty)) in shares.iter().enumerate() {
        let (side, qty) = match qty.strip_prefix('-') {
            Some(qty) => (Side::Sell, qty),
            None => (Side::Buy, *qty),
        };
        ledger.fill(&(*strategy).into(), &fill(n as u64 + 1, 10, side, "42000", qty));
    }
    let total: i64 = shares.iter().map(|(_, q)| Qty::parse(q).unwrap().0).sum();
    let payment = funding(100, "0");
    ledger.fund(&payment);
    let account = ledger.venue_total(VENUE, &"X".into());
    assert_eq!(account.position.0, total);
    assert_eq!(account.funding, payment.paid(Fixed(total)));
    let sum: Money = ["a", "b", "c"].iter().map(|s| paid(&ledger, s)).sum();
    assert_eq!(sum, account.funding);
    assert!(paid(&ledger, "c") < Money::ZERO, "a short receives");
}

#[test]
fn a_fill_that_arrives_late_changes_the_funding_it_preceded() {
    let (buy, sell) = (fill(1, 10, Side::Buy, "100", "2"), fill(2, 60, Side::Sell, "100", "2"));
    let payment = funding(50, "2");
    let in_order = {
        let mut ledger = Ledger::default();
        ledger.fill(&"a".into(), &buy);
        ledger.fund(&payment);
        ledger.fill(&"a".into(), &sell);
        ledger
    };
    assert_eq!(paid(&in_order, "a"), payment.paid(Qty::parse("2").unwrap()));
    // The payment comes first and its fill after it. The fill after it, in turn, is not charged.
    let mut late = Ledger::default();
    late.fund(&payment);
    late.fill(&"a".into(), &sell);
    late.fill(&"a".into(), &buy);
    assert!(late.accounts().eq(in_order.accounts()));
    let mut fills_first = Ledger::default();
    fills_first.fill(&"a".into(), &sell);
    fills_first.fill(&"a".into(), &buy);
    fills_first.fund(&payment);
    assert!(fills_first.accounts().eq(in_order.accounts()));
    // The late fill is also the newest one.
    let mut only_fill = Ledger::default();
    only_fill.fund(&payment);
    only_fill.fill(&"a".into(), &buy);
    assert_eq!(paid(&only_fill, "a"), paid(&in_order, "a"));
    // The same payment twice is one payment.
    fills_first.fund(&payment);
    assert!(fills_first.accounts().eq(in_order.accounts()));
}

#[test]
fn a_fill_at_the_time_of_the_payment_is_charged_after_it() {
    let mut ledger = Ledger::default();
    ledger.fill(&"a".into(), &fill(1, 50, Side::Buy, "100", "1"));
    ledger.fund(&funding(50, "0"));
    assert_eq!(paid(&ledger, "a"), Money::ZERO);
}

#[test]
fn opposite_strategies_pay_opposite_amounts_and_equity_counts_funding_but_values_at_the_mid_price() {
    let mut ledger = Ledger::default();
    ledger.fill(&"long".into(), &fill(1, 10, Side::Buy, "100", "3"));
    ledger.fill(&"short".into(), &fill(2, 11, Side::Sell, "100", "3"));
    let before = ledger.total_equity();
    ledger.fund(&funding(50, "0"));
    assert_eq!(paid(&ledger, "long"), -paid(&ledger, "short"));
    assert_eq!(ledger.total_equity(), before, "the payments of the two cancel");
    assert_eq!(ledger.equity(&"long".into()), before_of(&ledger, "long"));
    // The mark price of the payment is not a valuation price: only quotes move it.
    let mark = Record::Mark(Mark {
        venue: VENUE,
        symbol: "X".into(),
        channel: Channel::Marks,
        ts_event: None,
        ts_recv: TsNs(60),
        mark_price: Some(Price::parse("5000").unwrap()),
        index_price: None,
        funding_rate: None,
        funding_time: None,
        flags: Flags::NONE,
    });
    let long_equity = ledger.equity(&"long".into());
    ledger.mark(&mark);
    assert_eq!(ledger.equity(&"long".into()), long_equity);
}

fn before_of(ledger: &Ledger, strategy: &str) -> Money {
    // Value of the position at the price of the fill (100), minus what was paid.
    let account = ledger.accounts().find(|((s, ..), _)| *s == StrategyId::from(strategy)).unwrap().1;
    account.cash + Money::of(Price::parse("100").unwrap(), account.position) - account.funding
}

#[test]
fn a_payment_for_a_position_that_no_strategy_owns_changes_nothing() {
    let mut ledger = Ledger::default();
    ledger.fund(&funding(50, "1"));
    assert_eq!(ledger.total_equity(), Money::ZERO);
    assert_eq!(ledger.accounts().count(), 0);
    // A strategy that starts later does not pay for what was before it.
    ledger.fill(&"a".into(), &fill(1, 60, Side::Buy, "100", "1"));
    assert_eq!(paid(&ledger, "a"), Money::ZERO);
}
