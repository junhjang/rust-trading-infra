//! Ledger per strategy, computed from fills alone.
//!
//! Fills count in the order in which they happened at the exchange, also if they arrive late.
//!
//! All values are integers, and these hold exactly:
//! - realized P&L + unrealized P&L = cash flow + position × current price
//! - sum of all strategy ledgers = position and cash reported by the exchange
//!
//! Funding payments count like fills: each is charged at its exchange time to the position that the strategy held then.

mod curve;
mod performance;
mod trips;

pub use curve::EquityCurve;
pub use performance::{DailyPnl, Performance};
pub use trips::{RoundTrip, round_trips};

use serde::Serialize;
use std::collections::BTreeMap;
use tp_schema::*;

/// One strategy and one symbol.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Account {
    /// Positive for buys, negative for sells.
    pub position: Qty,
    /// Cost of the current position (average price method). Negative for short positions.
    pub cost: Money,
    /// Sell amount minus buy amount. Fees are kept separately.
    pub cash: Money,
    pub fees: Money,
    /// Funding paid. Negative if it was received. Not part of `cash`, `cost` or the realized P&L.
    pub funding: Money,
    pub turnover: Money,
    pub fills: u64,
}

impl Account {
    pub fn apply(&mut self, fill: &Fill) {
        let signed = fill.signed_qty();
        let closing = if (signed.0 > 0) == (self.position.0 > 0) {
            0
        } else {
            signed.0.abs().min(self.position.0.abs()) * signed.0.signum()
        };
        if closing != 0 {
            // Closing everything leaves 0. After a partial close, the remainder stays in the cost.
            // Dividing first keeps the product within 128 bits, with the same result.
            let (closing, position) = (i128::from(closing), i128::from(self.position.0));
            let (each, rest) = (self.cost.0 / position, self.cost.0 % position);
            self.cost.0 += each * closing + rest * closing / position;
        }
        self.cost += Money::of(fill.price, Fixed(signed.0 - closing));
        self.position.0 += signed.0;
        self.cash -= Money::of(fill.price, signed);
        self.fees += fill.fee;
        self.turnover += Money::of(fill.price, fill.qty);
        self.fills += 1;
    }

    /// P&L of the closed part, before fees.
    pub fn realized(&self) -> Money {
        self.cash + self.cost
    }

    pub fn unrealized(&self, mark: Price) -> Money {
        Money::of(mark, self.position) - self.cost
    }

    /// P&L if everything were closed at the current price, after fees and funding.
    pub fn equity(&self, mark: Price) -> Money {
        self.cash + Money::of(mark, self.position) - self.fees - self.funding
    }

    fn add(&mut self, other: &Account) {
        self.position.0 += other.position.0;
        self.cost += other.cost;
        self.cash += other.cash;
        self.fees += other.fees;
        self.funding += other.funding;
        self.turnover += other.turnover;
        self.fills += other.fills;
    }
}

#[derive(Clone, Debug, Default)]
pub struct Ledger {
    books: BTreeMap<(StrategyId, Venue, Symbol), FillBook>,
    marks: BTreeMap<(Venue, Symbol), Price>,
    /// The payments that are still kept, by exchange time, also for strategies that have no fill yet.
    fundings: BTreeMap<(Venue, Symbol), Vec<Funding>>,
}

/// An account and the fills that made it.
#[derive(Clone, Debug, Default)]
struct FillBook {
    account: Account,
    /// What the fills and payments that are no longer kept add up to.
    settled: Account,
    /// In exchange order.
    fills: Vec<Fill>,
    /// In exchange order.
    fundings: Vec<Funding>,
}

impl FillBook {
    fn add(&mut self, fill: &Fill) {
        let when = |f: &Fill| (f.ts_event, f.fill_id);
        let at = self.fills.partition_point(|earlier| when(earlier) <= when(fill));
        if at > 0 && self.fills[at - 1] == *fill {
            return;
        }
        self.fills.insert(at, fill.clone());
        // A payment after this fill has been charged without it.
        let unchanged = self.fundings.last().is_none_or(|f| f.ts_event <= fill.ts_event);
        if at + 1 == self.fills.len() && unchanged {
            self.account.apply(fill);
        } else {
            // It arrived late. The average cost of later fills and the payments after it depend on it.
            self.rebuild();
        }
    }

    fn add_funding(&mut self, funding: &Funding) {
        let at = self.fundings.partition_point(|earlier| earlier.ts_event <= funding.ts_event);
        self.fundings.insert(at, funding.clone());
        let after_all_fills = self.fills.last().is_none_or(|f| f.ts_event < funding.ts_event);
        if at + 1 == self.fundings.len() && after_all_fills {
            self.account.funding += funding.paid(self.account.position);
        } else {
            self.rebuild();
        }
    }

    fn rebuild(&mut self) {
        self.account = self.settled.clone();
        replay(&mut self.account, &self.fills, &self.fundings);
    }

    fn settle(&mut self, before: TsNs) {
        let fills = self.fills.partition_point(|f| f.ts_event < before);
        let fundings = self.fundings.partition_point(|f| f.ts_event < before);
        replay(&mut self.settled, &self.fills[..fills], &self.fundings[..fundings]);
        self.fills.drain(..fills);
        self.fundings.drain(..fundings);
    }
}

/// A payment is charged to the position of the fills before it. A fill at the same time comes after it.
fn replay(account: &mut Account, fills: &[Fill], fundings: &[Funding]) {
    let mut payments = fundings.iter().peekable();
    for fill in fills {
        while let Some(funding) = payments.next_if(|f| f.ts_event <= fill.ts_event) {
            account.funding += funding.paid(account.position);
        }
        account.apply(fill);
    }
    for funding in payments {
        account.funding += funding.paid(account.position);
    }
}

impl Ledger {
    /// Adds a fill to the account of a strategy. The same fill again changes nothing.
    pub fn fill(&mut self, strategy: &StrategyId, fill: &Fill) {
        let key = (strategy.clone(), fill.venue, fill.symbol.clone());
        let fundings = &self.fundings;
        let book = self.books.entry(key).or_insert_with(|| FillBook {
            fundings: fundings.get(&(fill.venue, fill.symbol.clone())).cloned().unwrap_or_default(),
            ..FillBook::default()
        });
        book.add(fill);
        self.marks.entry((fill.venue, fill.symbol.clone())).or_insert(fill.price);
    }

    /// Charges a funding payment of the exchange to every strategy that held a position at its time. A payment that
    /// is known already changes nothing. Valuation does not use the mark price in it.
    pub fn fund(&mut self, funding: &Funding) {
        let payments = self.fundings.entry((funding.venue, funding.symbol.clone())).or_default();
        let at = payments.partition_point(|earlier| earlier.ts_event < funding.ts_event);
        if payments.get(at).is_some_and(|known| known.ts_event == funding.ts_event) {
            return;
        }
        payments.insert(at, funding.clone());
        let of_symbol = self
            .books
            .iter_mut()
            .filter(|((_, venue, symbol), _)| *venue == funding.venue && *symbol == funding.symbol);
        of_symbol.for_each(|(_, book)| book.add_funding(funding));
    }

    /// Keeps only the sums of the fills and payments of `venue` before `before`. No account changes. Call it only
    /// if no fill or payment older than that can still arrive: one that does counts after them.
    pub fn settle(&mut self, venue: Venue, before: TsNs) {
        self.books.iter_mut().filter(|((_, v, _), _)| *v == venue).for_each(|(_, book)| book.settle(before));
        let of_venue = self.fundings.iter_mut().filter(|((v, _), _)| *v == venue);
        of_venue.for_each(|(_, payments)| payments.retain(|f| f.ts_event >= before));
    }

    /// Price for valuation. The mid price if there is a quote.
    pub fn mark(&mut self, record: &Record) {
        let (key, price) = match record {
            Record::Quote(q) => {
                ((q.venue, q.symbol.clone()), Fixed(q.bid_price.0 + (q.ask_price.0 - q.bid_price.0) / 2))
            }
            Record::Trade(_) | Record::Mark(_) | Record::Depth(_) => return,
        };
        self.marks.insert(key, price);
    }

    pub fn accounts(&self) -> impl Iterator<Item = (&(StrategyId, Venue, Symbol), &Account)> {
        self.books.iter().map(|(key, book)| (key, &book.account))
    }

    /// The fills of one account that are still kept, in exchange order. That is all of them without
    /// [`settle`](Self::settle).
    pub fn fills(&self, key: &(StrategyId, Venue, Symbol)) -> &[Fill] {
        self.books.get(key).map_or(&[], |book| &book.fills)
    }

    /// Sum of all strategies in one account. Must equal what the exchange reports.
    pub fn venue_total(&self, venue: Venue, symbol: &Symbol) -> Account {
        let mut total = Account::default();
        let of_venue = self.accounts().filter(|((_, v, s), _)| *v == venue && s == symbol);
        of_venue.for_each(|(_, account)| total.add(account));
        total
    }

    pub fn equity(&self, strategy: &StrategyId) -> Money {
        let own = self.accounts().filter(|((s, ..), _)| s == strategy);
        own.map(|((_, venue, symbol), a)| a.equity(self.price(*venue, symbol))).sum()
    }

    pub fn total_equity(&self) -> Money {
        self.accounts().map(|((_, venue, symbol), a)| a.equity(self.price(*venue, symbol))).sum()
    }

    /// If there is a fill, there is a price.
    fn price(&self, venue: Venue, symbol: &Symbol) -> Price {
        self.marks.get(&(venue, symbol.clone())).copied().unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fill(side: Side, price: &str, qty: &str) -> Fill {
        Fill {
            id: OrderId(1),
            fill_id: 1,
            venue: Venue::Okx,
            symbol: "X".into(),
            side,
            price: Price::parse(price).unwrap(),
            qty: Qty::parse(qty).unwrap(),
            fee: Money::of(Price::parse("0.01").unwrap(), Qty::parse("1").unwrap()),
            liquidity: Liquidity::Taker,
            ts_event: TsNs(0),
        }
    }

    fn after(fills: &[(Side, &str, &str)]) -> Account {
        let mut account = Account::default();
        fills.iter().for_each(|(side, price, qty)| account.apply(&fill(*side, price, qty)));
        account
    }

    #[test]
    fn realized_profit_uses_the_average_cost() {
        let account = after(&[(Side::Buy, "100", "1"), (Side::Buy, "110", "1"), (Side::Sell, "120", "1")]);
        assert_eq!(account.realized().to_string(), "15");
        assert_eq!(account.unrealized(Price::parse("108").unwrap()).to_string(), "3");
        assert_eq!(account.equity(Price::parse("108").unwrap()).to_string(), "17.97");
    }

    /// A coin worth a cent means tens of millions of coins.
    #[test]
    fn a_large_position_in_a_cheap_coin_is_exact() {
        let account = after(&[(Side::Buy, "0.01", "60000000"), (Side::Sell, "0.011", "45000000")]);
        assert_eq!(account.realized().to_string(), "45000");
        assert_eq!(account.cost.to_string(), "150000");
        let account = after(&[(Side::Sell, "0.0001", "90000000000"), (Side::Buy, "0.00009", "90000000000")]);
        assert_eq!((account.realized().to_string(), account.cost), ("900000".into(), Money::ZERO));
    }

    /// The buy at 100 happened first but was reported last. The average cost of the sale must include it.
    #[test]
    fn a_fill_that_comes_twice_counts_once() {
        let (mut ledger, id) = (Ledger::default(), "a".into());
        let (buy, sell) = (fill(Side::Buy, "100", "1"), fill(Side::Sell, "110", "1"));
        let sell = Fill { fill_id: 2, ts_event: TsNs(1), ..sell };
        [&buy, &sell, &buy, &sell].into_iter().for_each(|fill| ledger.fill(&id, fill));
        assert_eq!(ledger.venue_total(Venue::Okx, &"X".into()).fills, 2);
        assert_eq!(ledger.equity(&id).to_string(), "9.98");
    }

    #[test]
    fn a_fill_that_arrives_late_counts_from_when_it_happened() {
        let at = |s: i64, fill_id, side, price| Fill { ts_event: TsNs(s), fill_id, ..fill(side, price, "1") };
        let fills = [at(1, 1, Side::Buy, "100"), at(2, 2, Side::Buy, "120"), at(2, 3, Side::Sell, "130")];
        let ledger_of = |order: [usize; 3]| {
            let mut ledger = Ledger::default();
            order.iter().for_each(|i| ledger.fill(&"a".into(), &fills[*i]));
            ledger
        };
        let in_order = ledger_of([0, 1, 2]);
        assert_eq!(in_order.venue_total(Venue::Okx, &"X".into()).realized().to_string(), "20");
        for order in [[1, 2, 0], [2, 1, 0], [0, 2, 1]] {
            assert!(ledger_of(order).accounts().eq(in_order.accounts()), "{order:?}");
        }
    }

    /// Fills and payments come up to 20 late, in a random order, and what is older than that is settled now and then.
    #[test]
    fn settling_changes_no_account() {
        const LATE: i64 = 20;
        let (mut settled, mut whole) = (Ledger::default(), Ledger::default());
        let mut seed = 1_u64;
        let mut random = |below: i64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) as i64 % below
        };
        for now in 0..2_000 {
            let ts_event = TsNs(now - random(LATE + 1));
            if random(4) == 0 {
                let funding = Funding {
                    venue: Venue::Okx,
                    symbol: "X".into(),
                    ts_event,
                    rate: Rate::parse("0.0001").unwrap(),
                    mark_price: Price::parse("100").unwrap(),
                    per_coin: Fixed(random(2_001) - 1_000),
                    position: Fixed(0),
                };
                [&mut settled, &mut whole].into_iter().for_each(|ledger| ledger.fund(&funding));
            } else {
                let side = if random(2) == 0 { Side::Buy } else { Side::Sell };
                let (price, qty) = (Fixed(1 + random(1_000_000_007)), Fixed(1 + random(1_000_003)));
                let fill = Fill { fill_id: now as u64, price, qty, ts_event, ..fill(side, "1", "1") };
                // The last strategy trades only in the second half.
                let strategy = ["a", "b", "c"][random(if now < 1_000 { 2 } else { 3 }) as usize].into();
                [&mut settled, &mut whole].into_iter().for_each(|ledger| ledger.fill(&strategy, &fill));
            }
            if random(5) == 0 {
                settled.settle(Venue::Okx, TsNs(now - LATE));
            }
            settled.settle(Venue::BinanceUsdm, TsNs(now));
            assert!(settled.accounts().eq(whole.accounts()), "at {now}");
        }
        settled.settle(Venue::Okx, TsNs(1_980));
        let kept =
            |ledger: &Ledger| ledger.books.values().map(|b| b.fills.len() + b.fundings.len()).sum::<usize>();
        assert!(kept(&whole) > 2_000 && kept(&settled) < 100, "{} of {}", kept(&settled), kept(&whole));
        assert!(settled.fundings.values().flatten().all(|f| f.ts_event >= TsNs(1_980)));
    }

    #[test]
    fn open_positions_are_valued_at_the_mid_price() {
        let mut ledger = Ledger::default();
        ledger.fill(&"a".into(), &fill(Side::Buy, "100", "1"));
        assert_eq!(ledger.total_equity().to_string(), "-0.01", "the price of the fill, minus the fee");
        let price = |text| Price::parse(text).unwrap();
        ledger.mark(&Record::Quote(Quote {
            venue: Venue::Okx,
            symbol: "X".into(),
            ts_event: None,
            ts_recv: TsNs(1),
            update_id: 1,
            bid_price: price("104"),
            bid_qty: Qty::parse("1").unwrap(),
            ask_price: price("106"),
            ask_qty: Qty::parse("1").unwrap(),
            flags: Flags::NONE,
        }));
        assert_eq!(ledger.equity(&"a".into()).to_string(), "4.99");
    }

    #[test]
    fn crossing_zero_closes_first_and_opens_the_rest_at_the_new_price() {
        let account = after(&[(Side::Buy, "100", "1"), (Side::Sell, "105", "3")]);
        assert_eq!(account.position, Qty::parse("-2").unwrap());
        assert_eq!(account.realized().to_string(), "5");
        assert_eq!(account.cost.to_string(), "-210");
        assert_eq!(account.unrealized(Price::parse("100").unwrap()).to_string(), "10");
    }

    #[test]
    fn the_parts_always_add_up_even_when_averages_do_not_divide() {
        // Mixes prices and quantities that are not divisible by 3.
        let sides = [Side::Buy, Side::Buy, Side::Sell, Side::Buy, Side::Sell, Side::Sell, Side::Sell];
        let mut account = Account::default();
        for (step, side) in sides.iter().cycle().take(200).enumerate() {
            let price = format!("{}.{:03}", 97 + step % 7, step * 37 % 1000);
            let qty = format!("0.{:05}", 1 + step * 7919 % 99_999);
            account.apply(&fill(*side, &price, &qty));
            let mark = Price::parse("101.000000007").unwrap();
            assert_eq!(account.realized() + account.unrealized(mark) - account.fees, account.equity(mark));
            if account.position.0 == 0 {
                assert_eq!(account.cost, Money::ZERO);
            }
        }
    }
}
