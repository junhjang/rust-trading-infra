//! The simulated exchange. Fills orders against recorded best quotes and trades, and keeps the account.
//!
//! - Immediate fills: only up to the visible best quantity. What was taken is not available
//!   again until the next quote.
//! - Resting orders: everything visible at that price on arrival is ahead in the queue. The order fills after
//!   that much has traded. Among our own orders the best price goes first, then the oldest.
//! - Missing quotes: nothing is filled from the last quote until the next one arrives, and nobody knows how much
//!   is ahead of an order that is placed in between.
//! - Orders do not move the market. Results for orders larger than the visible quantity are not accurate.
//! - Funding: at the funding time that the mark price stream names, the account pays the position that it holds then
//!   at the last streamed mark price and rate. A time without a streamed rate is not charged. The payment per coin is
//!   cut to 9 decimals, so the shares of strategies add up to the account's payment exactly.

use std::collections::BTreeMap;
use tp_execution::{AccountSnapshot, VenueEvent, VenueRequest};
use tp_schema::*;

/// Used when the quantity ahead is unknown. The order fills only once the price moves through its price.
const UNKNOWN_QUEUE: i64 = i64::MAX;

/// Fee rates in parts per million.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fees {
    pub maker_ppm: i64,
    pub taker_ppm: i64,
}

/// A message from the exchange. Responses can be lost. The stream arrives in order while connected.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Said {
    pub answer: Option<VenueEvent>,
    pub stream: Vec<VenueEvent>,
}

#[derive(Clone, Copy, Debug, Default)]
struct Top {
    bid: Price,
    bid_qty: i64,
    ask: Price,
    ask_qty: i64,
    /// When the quote was received.
    ts_recv: TsNs,
    /// Quotes after this one are missing.
    stale: bool,
}

/// What the mark price stream said about one symbol.
#[derive(Clone, Copy, Debug, Default)]
struct Rates {
    mark_price: Option<Price>,
    /// The next funding time and the rate for it, as streamed last.
    next: Option<(TsNs, Rate)>,
}

#[derive(Clone, Debug)]
struct Held {
    order: NewOrder,
    status: OrderStatus,
    filled: i64,
    /// Quantity that fills before this order.
    ahead: i64,
}

impl Held {
    fn left(&self) -> i64 {
        self.order.qty.0 - self.filled
    }

    fn report(&self, ts_event: TsNs) -> OrderReport {
        OrderReport { id: self.order.id, status: self.status, filled: Fixed(self.filled), ts_event }
    }
}

/// A simulated exchange for one account. See the assumptions in `docs/backtesting.md`.
pub struct SimVenue {
    venue: Venue,
    fees: Fees,
    clock: TsNs,
    tops: BTreeMap<Symbol, Top>,
    orders: BTreeMap<OrderId, Held>,
    open: Vec<OrderId>,
    fills: Vec<Fill>,
    positions: BTreeMap<Symbol, Qty>,
    cash: BTreeMap<Symbol, Money>,
    dead_man: Option<TsNs>,
    rates: BTreeMap<Symbol, Rates>,
    /// When the next payment is due.
    funding_at: Option<TsNs>,
    /// Payments of a non-zero position, in the order they were made.
    fundings: Vec<Funding>,
}

impl SimVenue {
    /// Creates an exchange without orders and without a market.
    pub fn new(venue: Venue, fees: Fees) -> Self {
        SimVenue {
            venue,
            fees,
            clock: TsNs(0),
            tops: BTreeMap::new(),
            orders: BTreeMap::new(),
            open: Vec::new(),
            fills: Vec::new(),
            positions: BTreeMap::new(),
            cash: BTreeMap::new(),
            dead_man: None,
            rates: BTreeMap::new(),
            funding_at: None,
            fundings: Vec::new(),
        }
    }

    // ── Truth, used only for auditing ─────────────────────

    /// The true positions.
    pub fn positions(&self) -> &BTreeMap<Symbol, Qty> {
        &self.positions
    }

    /// Cash flow per symbol after fees and funding.
    pub fn cash(&self, symbol: &Symbol) -> Money {
        self.cash.get(symbol).copied().unwrap_or_default()
    }

    /// Every fill so far.
    pub fn fills(&self) -> &[Fill] {
        &self.fills
    }

    /// Every funding payment of a position that was not zero.
    pub fn fundings(&self) -> &[Funding] {
        &self.fundings
    }

    /// Every order and its state.
    pub fn orders(&self) -> impl Iterator<Item = (&NewOrder, OrderReport)> {
        self.orders.values().map(|h| (&h.order, h.report(self.clock)))
    }

    // ── Time ──────────────────────────────────────────────

    /// Advances the exchange clock by at least 1 ns per event.
    fn tick(&mut self, now: TsNs) -> TsNs {
        self.clock = now.max(self.clock.plus_ns(1));
        self.clock
    }

    /// When the dead man's switch fires, if one is set.
    pub fn next_deadline(&self) -> Option<TsNs> {
        self.dead_man.into_iter().chain(self.funding_at).min()
    }

    /// Does what is due at `now`: cancels the open orders if the dead man's switch has fired, and charges the
    /// funding that is due.
    pub fn on_time(&mut self, now: TsNs) -> Said {
        let mut said = Said::default();
        self.settle_funding(now, &mut said);
        if self.dead_man.is_some_and(|at| at <= now) {
            self.dead_man = None;
            let ts = self.tick(now);
            for id in std::mem::take(&mut self.open) {
                self.finish(ts, id, OrderStatus::Canceled, &mut said);
            }
        }
        said
    }

    // ── Market data ───────────────────────────────────────

    /// Moves the exchange with a record of the market and fills resting orders. Does first what was due before.
    pub fn market(&mut self, now: TsNs, record: &Record) -> Said {
        let mut said = self.on_time(now);
        let ts = self.tick(now);
        match record {
            Record::Quote(q) => {
                let top = Top {
                    bid: q.bid_price,
                    bid_qty: q.bid_qty.0,
                    ask: q.ask_price,
                    ask_qty: q.ask_qty.0,
                    ts_recv: q.ts_recv,
                    stale: false,
                };
                self.quote_moved(ts, &q.symbol, top, &mut said);
            }
            Record::Trade(t) => self.traded(ts, t, &mut said),
            Record::Mark(mark) => self.marked(ts, mark),
            // The fill model does not look at the book.
            Record::Depth(_) => {}
        }
        said
    }

    // ── Funding ───────────────────────────────────────────

    /// Remembers the mark price and the rate for the next funding time. For some seconds after a funding time, the
    /// stream still names that one. It is over, so it is not charged.
    fn marked(&mut self, ts: TsNs, mark: &Mark) {
        if !self.rates.contains_key(&mark.symbol) {
            self.rates.insert(mark.symbol.clone(), Rates::default());
        }
        let Some(rates) = self.rates.get_mut(&mark.symbol) else { return };
        rates.mark_price = mark.mark_price.or(rates.mark_price);
        if let (Some(rate), Some(time)) = (mark.funding_rate, mark.funding_time)
            && time > ts
        {
            rates.next = Some((time, rate));
        }
        self.funding_at = self.rates.values().filter_map(|r| r.next).map(|(time, _)| time).min();
    }

    /// Charges every funding time that has come, in time order. A time is charged once, and not at all if no rate or
    /// no mark price was streamed for it. Only a position that is not zero pays.
    fn settle_funding(&mut self, now: TsNs, said: &mut Said) {
        if self.funding_at.is_none_or(|at| at > now) {
            return;
        }
        let mut due: Vec<_> =
            self.rates.iter().filter_map(|(symbol, r)| Some((r.next?.0, symbol.clone()))).collect();
        due.retain(|(time, _)| *time <= now);
        due.sort();
        for (time, symbol) in due {
            let position = self.positions.get(&symbol).copied().unwrap_or_default();
            let Some(rates) = self.rates.get_mut(&symbol) else { continue };
            let Some((_, rate)) = rates.next.take() else { continue };
            let per_coin = rates
                .mark_price
                .and_then(|mark_price| Some((mark_price, Funding::per_coin(mark_price, rate)?)));
            let Some((mark_price, per_coin)) = per_coin.filter(|_| position.0 != 0) else { continue };
            let funding = Funding {
                venue: self.venue,
                symbol: symbol.clone(),
                ts_event: time,
                rate,
                mark_price,
                per_coin,
                position,
            };
            *self.cash.entry(symbol).or_default() -= funding.paid(position);
            self.fundings.push(funding.clone());
            said.stream.push(VenueEvent::Funding(funding));
        }
        self.funding_at = self.rates.values().filter_map(|r| r.next).map(|(time, _)| time).min();
    }

    /// The quotes after the one received at `last` are missing, up to the next one that is known. The last one may be
    /// long gone, so it fills nothing. A newer quote is not affected.
    pub fn quotes_missing(&mut self, symbol: &Symbol, last: TsNs) {
        if let Some(top) = self.tops.get_mut(symbol).filter(|top| top.ts_recv <= last) {
            top.stale = true;
        }
    }

    /// Open orders of one symbol. The best price comes first, then the oldest.
    fn resting(&self, symbol: &Symbol) -> Vec<OrderId> {
        let held = self.open.iter().filter_map(|id| self.orders.get(id));
        let mut ours: Vec<_> = held.filter(|h| h.order.symbol == *symbol).collect();
        ours.sort_by_key(|h| match h.order.side {
            Side::Buy => -h.order.price.0,
            Side::Sell => h.order.price.0,
        });
        ours.into_iter().map(|h| h.order.id).collect()
    }

    fn quote_moved(&mut self, ts: TsNs, symbol: &Symbol, mut top: Top, said: &mut Said) {
        for id in self.resting(symbol) {
            let Some(held) = self.orders.get_mut(&id) else { continue };
            let price = held.order.price;
            let (same, same_qty, crossed, against) = match held.order.side {
                Side::Buy => (top.bid, top.bid_qty, top.ask <= price, &mut top.ask_qty),
                Side::Sell => (top.ask, top.ask_qty, top.bid >= price, &mut top.bid_qty),
            };
            if crossed {
                // The opposite quote reached the order's price. The visible quantity fills
                // at the order's price.
                let qty = held.left().min(*against);
                *against -= qty;
                self.fill(ts, id, price, qty, Liquidity::Maker, said);
            } else if same == price {
                held.ahead = held.ahead.min(same_qty);
            }
        }
        self.tops.insert(symbol.clone(), top);
    }

    fn traded(&mut self, ts: TsNs, trade: &Trade, said: &mut Said) {
        // How much of this trade our own orders have taken.
        let mut taken = 0;
        for id in self.resting(&trade.symbol) {
            let Some(held) = self.orders.get_mut(&id) else { continue };
            let price = held.order.price;
            let (hits_our_side, through) = match held.order.side {
                Side::Buy => (trade.aggressor == Side::Sell, trade.price < price),
                Side::Sell => (trade.aggressor == Side::Buy, trade.price > price),
            };
            if !hits_our_side || (!through && trade.price != price) {
                continue;
            }
            let ahead = if through { 0 } else { held.ahead };
            if ahead != UNKNOWN_QUEUE {
                held.ahead = (ahead - (trade.qty.0 - taken)).max(0);
            }
            let qty = held.left().min(trade.qty.0 - ahead - taken).max(0);
            taken += qty;
            self.fill(ts, id, price, qty, Liquidity::Maker, said);
        }
    }

    // ── Requests ──────────────────────────────────────────

    /// Handles a request of the core. Does first what was due before.
    pub fn request(&mut self, now: TsNs, request: VenueRequest) -> Said {
        let mut said = self.on_time(now);
        let ts = self.tick(now);
        said.answer = match request {
            VenueRequest::Place { order, expires_at } => Some(self.place(ts, order, expires_at, &mut said)),
            VenueRequest::Cancel { id } => {
                if let Some(at) = self.open.iter().position(|open| *open == id) {
                    self.open.remove(at);
                    self.finish(ts, id, OrderStatus::Canceled, &mut said);
                    self.orders.get(&id).map(|h| VenueEvent::Found(h.report(ts)))
                } else {
                    Some(VenueEvent::CancelRefused { id })
                }
            }
            VenueRequest::Lookup { id } => Some(match self.orders.get(&id) {
                Some(held) => VenueEvent::Found(held.report(ts)),
                None => VenueEvent::NotFound { id, as_of: ts },
            }),
            VenueRequest::Snapshot { ask, since } => Some(VenueEvent::Snapshot(AccountSnapshot {
                ask,
                as_of: ts,
                open_orders: self
                    .open
                    .iter()
                    .filter_map(|id| self.orders.get(id))
                    .map(|h| h.report(ts))
                    .collect(),
                positions: self.positions.clone(),
                fills: self.fills.iter().rev().take_while(|f| f.ts_event >= since).cloned().collect(),
                fundings: self.fundings.iter().rev().take_while(|f| f.ts_event >= since).cloned().collect(),
            })),
            VenueRequest::ExtendDeadMan { until } => {
                self.dead_man = Some(until);
                None
            }
        };
        said
    }

    fn place(&mut self, ts: TsNs, order: NewOrder, expires_at: TsNs, said: &mut Said) -> VenueEvent {
        let id = order.id;
        let refuse = |reason: &str| VenueEvent::Refused { id, reason: reason.into() };
        if ts > expires_at {
            return refuse("request expired");
        }
        if self.orders.contains_key(&id) {
            return refuse("duplicate client order id");
        }
        let Some(top) = self.tops.get(&order.symbol).copied() else {
            return refuse("no market");
        };
        let (touch, available, same, same_qty) = match order.side {
            Side::Buy => (top.ask, top.ask_qty, top.bid, top.bid_qty),
            Side::Sell => (top.bid, top.bid_qty, top.ask, top.ask_qty),
        };
        let reaches = |a: Price, b: Price| if order.side == Side::Buy { a >= b } else { a <= b };
        // While quotes are missing, nobody knows whether the order would trade.
        let crosses = !top.stale && reaches(order.price, touch);
        if crosses && order.tif == TimeInForce::PostOnly {
            return refuse("post-only order would trade");
        }
        let ahead = if top.stale {
            UNKNOWN_QUEUE
        } else if order.price == same {
            same_qty
        } else if reaches(order.price, same) {
            0
        } else {
            UNKNOWN_QUEUE
        };
        let (symbol, side, tif, qty) = (order.symbol.clone(), order.side, order.tif, order.qty.0);
        self.orders.insert(id, Held { order, status: OrderStatus::New, filled: 0, ahead });
        self.open.push(id);
        said.stream.push(VenueEvent::Report(self.orders[&id].report(ts)));
        if crosses {
            let taken = qty.min(available);
            if let Some(top) = self.tops.get_mut(&symbol) {
                match side {
                    Side::Buy => top.ask_qty -= taken,
                    Side::Sell => top.bid_qty -= taken,
                }
            }
            self.fill(ts, id, touch, taken, Liquidity::Taker, said);
        }
        if tif == TimeInForce::Ioc
            && let Some(at) = self.open.iter().position(|open| *open == id)
        {
            self.open.remove(at);
            self.finish(ts, id, OrderStatus::Expired, said);
        }
        VenueEvent::Placed { id, ts_event: Some(ts) }
    }

    fn fill(&mut self, ts: TsNs, id: OrderId, price: Price, qty: i64, liquidity: Liquidity, said: &mut Said) {
        let Some(held) = self.orders.get_mut(&id).filter(|_| qty > 0) else { return };
        held.filled += qty;
        held.status = if held.left() == 0 { OrderStatus::Filled } else { OrderStatus::PartiallyFilled };
        let rate = match liquidity {
            Liquidity::Maker => self.fees.maker_ppm,
            Liquidity::Taker => self.fees.taker_ppm,
        };
        let fill = Fill {
            id,
            fill_id: self.fills.len() as u64 + 1,
            venue: self.venue,
            symbol: held.order.symbol.clone(),
            side: held.order.side,
            price,
            qty: Fixed(qty),
            fee: Money::of(price, Fixed(qty)).fee(rate),
            liquidity,
            ts_event: ts,
        };
        self.positions.entry(fill.symbol.clone()).or_default().0 += fill.signed_qty().0;
        *self.cash.entry(fill.symbol.clone()).or_default() -= Money::of(price, fill.signed_qty()) + fill.fee;
        if held.left() == 0 {
            self.open.retain(|open| *open != id);
        }
        let report = held.report(ts);
        self.fills.push(fill.clone());
        said.stream.extend([VenueEvent::Fill(fill), VenueEvent::Report(report)]);
    }

    fn finish(&mut self, ts: TsNs, id: OrderId, status: OrderStatus, said: &mut Said) {
        if let Some(held) = self.orders.get_mut(&id) {
            held.status = status;
            said.stream.push(VenueEvent::Report(held.report(ts)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FEES: Fees = Fees { maker_ppm: 200, taker_ppm: 500 };

    fn px(n: i64) -> Price {
        Fixed(n * Price::ONE)
    }

    fn quote(bid: i64, bid_qty: i64, ask: i64, ask_qty: i64) -> Record {
        Record::Quote(Quote {
            venue: Venue::Okx,
            symbol: "X".into(),
            ts_event: None,
            ts_recv: TsNs(0),
            update_id: 0,
            bid_price: px(bid),
            bid_qty: Fixed(bid_qty),
            ask_price: px(ask),
            ask_qty: Fixed(ask_qty),
            flags: Flags::NONE,
        })
    }

    fn trade(price: i64, qty: i64, aggressor: Side) -> Record {
        Record::Trade(Trade {
            venue: Venue::Okx,
            symbol: "X".into(),
            ts_event: None,
            ts_recv: TsNs(0),
            first_trade_id: 0,
            trade_id: 0,
            price: px(price),
            qty: Fixed(qty),
            aggressor,
            flags: Flags::NONE,
        })
    }

    fn place(id: u64, side: Side, price: i64, qty: i64, tif: TimeInForce) -> VenueRequest {
        let order = NewOrder {
            id: OrderId(id),
            venue: Venue::Okx,
            symbol: "X".into(),
            side,
            price: px(price),
            qty: Fixed(qty),
            tif,
            reduce_only: false,
        };
        VenueRequest::Place { order, expires_at: TsNs(1_000) }
    }

    /// Bid 99 × 10, ask 101 × 5.
    fn open_market() -> SimVenue {
        let mut venue = SimVenue::new(Venue::Okx, FEES);
        venue.market(TsNs(1), &quote(99, 10, 101, 5));
        venue
    }

    fn state(venue: &SimVenue, id: u64) -> (OrderStatus, i64) {
        let held = &venue.orders[&OrderId(id)];
        (held.status, held.filled)
    }

    #[test]
    fn taking_stops_at_the_visible_quantity_and_does_not_take_it_twice() {
        let mut venue = open_market();
        venue.request(TsNs(2), place(1, Side::Buy, 101, 8, TimeInForce::Ioc));
        assert_eq!(state(&venue, 1), (OrderStatus::Expired, 5));
        venue.request(TsNs(3), place(2, Side::Buy, 101, 8, TimeInForce::Ioc));
        assert_eq!(state(&venue, 2), (OrderStatus::Expired, 0));
        venue.market(TsNs(4), &quote(99, 10, 101, 5));
        venue.request(TsNs(5), place(3, Side::Buy, 105, 3, TimeInForce::Ioc));
        assert_eq!(state(&venue, 3), (OrderStatus::Filled, 3));
        assert_eq!(venue.fills()[1].price, px(101), "fills at the quoted price");
        assert_eq!(venue.fills()[1].fee, Money::of(px(101), Fixed(3)).fee(FEES.taker_ppm));
    }

    #[test]
    fn a_resting_order_waits_for_everything_that_was_ahead_of_it() {
        let mut venue = open_market();
        venue.request(TsNs(2), place(1, Side::Buy, 99, 4, TimeInForce::PostOnly));
        venue.market(TsNs(3), &trade(99, 7, Side::Sell));
        assert_eq!(state(&venue, 1), (OrderStatus::New, 0), "10 were ahead and 7 have traded");
        venue.market(TsNs(4), &trade(99, 9, Side::Buy));
        assert_eq!(state(&venue, 1), (OrderStatus::New, 0), "taker buys do not shorten the bid queue");
        venue.market(TsNs(5), &trade(99, 5, Side::Sell));
        assert_eq!(state(&venue, 1), (OrderStatus::PartiallyFilled, 2));
        // Orders ahead may be canceled, but the queue ahead of ours never grows.
        venue.market(TsNs(6), &quote(99, 50, 101, 5));
        venue.market(TsNs(7), &trade(99, 1, Side::Sell));
        assert_eq!(state(&venue, 1), (OrderStatus::PartiallyFilled, 3));
    }

    /// 10 are visible at 99. Two of our orders wait behind them, and a better one arrives last.
    #[test]
    fn the_best_price_fills_first_and_orders_at_one_price_share_the_queue() {
        let mut venue = open_market();
        venue.request(TsNs(2), place(1, Side::Buy, 99, 1, TimeInForce::Gtc));
        venue.request(TsNs(3), place(2, Side::Buy, 99, 1, TimeInForce::Gtc));
        venue.request(TsNs(4), place(3, Side::Buy, 100, 2, TimeInForce::Gtc));
        venue.market(TsNs(5), &trade(99, 2, Side::Sell));
        assert_eq!([1, 2, 3].map(|id| state(&venue, id).1), [0, 0, 2], "100 is better than 99");
        venue.market(TsNs(6), &trade(99, 9, Side::Sell));
        assert_eq!([1, 2].map(|id| state(&venue, id).1), [0, 0], "what 100 took did not reach the 10 ahead");
        venue.market(TsNs(6), &trade(99, 2, Side::Sell));
        assert_eq!([1, 2].map(|id| state(&venue, id).1), [1, 0]);
        venue.market(TsNs(7), &trade(99, 1, Side::Sell));
        assert_eq!(state(&venue, 2).1, 1);
    }

    /// The trade is below both orders. The older one has the worse price.
    #[test]
    fn a_trade_through_two_prices_fills_the_better_one_first() {
        let mut venue = open_market();
        venue.request(TsNs(2), place(1, Side::Buy, 99, 1, TimeInForce::Gtc));
        venue.request(TsNs(3), place(2, Side::Buy, 100, 1, TimeInForce::Gtc));
        venue.market(TsNs(4), &trade(98, 1, Side::Sell));
        assert_eq!([1, 2].map(|id| state(&venue, id).1), [0, 1]);
    }

    #[test]
    fn an_order_behind_the_best_price_fills_only_when_the_market_goes_through_it() {
        let mut venue = open_market();
        venue.request(TsNs(2), place(1, Side::Buy, 98, 4, TimeInForce::Gtc));
        venue.market(TsNs(3), &trade(98, 100, Side::Sell));
        assert_eq!(state(&venue, 1), (OrderStatus::New, 0));
        venue.market(TsNs(4), &trade(97, 3, Side::Sell));
        assert_eq!(state(&venue, 1), (OrderStatus::PartiallyFilled, 3));
        venue.market(TsNs(5), &quote(96, 1, 98, 1));
        assert_eq!(state(&venue, 1), (OrderStatus::Filled, 4));
    }

    /// 10 are visible at 99, before and after the quotes are missing.
    #[test]
    fn an_order_placed_while_quotes_are_missing_does_not_go_to_the_front_of_the_queue() {
        let mut venue = open_market();
        venue.quotes_missing(&"X".into(), TsNs(1));
        venue.request(TsNs(2), place(1, Side::Buy, 99, 4, TimeInForce::Gtc));
        venue.market(TsNs(3), &trade(99, 5, Side::Sell));
        assert_eq!(state(&venue, 1), (OrderStatus::New, 0), "nobody knows how much is ahead");
        venue.market(TsNs(4), &quote(99, 10, 101, 5));
        venue.market(TsNs(5), &trade(99, 12, Side::Sell));
        assert_eq!(state(&venue, 1), (OrderStatus::PartiallyFilled, 2), "the next quote shows it");
    }

    /// 101 was the last known ask. Whether it still is, only the next quote tells.
    #[test]
    fn a_post_only_order_is_not_refused_because_of_a_quote_that_may_be_gone() {
        let mut venue = open_market();
        venue.quotes_missing(&"X".into(), TsNs(1));
        venue.request(TsNs(2), place(1, Side::Buy, 101, 1, TimeInForce::PostOnly));
        assert_eq!(state(&venue, 1), (OrderStatus::New, 0));
    }

    #[test]
    fn requests_are_judged_when_they_arrive() {
        let mut venue = open_market();
        let refused = |said: Said| matches!(said.answer, Some(VenueEvent::Refused { .. }));
        assert!(refused(venue.request(TsNs(2), place(1, Side::Buy, 101, 1, TimeInForce::PostOnly))));
        assert!(refused(venue.request(TsNs(1_001), place(2, Side::Buy, 99, 1, TimeInForce::Gtc))));
        assert!(venue.orders.is_empty());
    }

    #[test]
    fn silence_past_the_dead_man_cancels_everything() {
        let mut venue = open_market();
        venue.request(TsNs(2), place(1, Side::Buy, 99, 4, TimeInForce::Gtc));
        venue.request(TsNs(3), VenueRequest::ExtendDeadMan { until: TsNs(50) });
        assert_eq!(venue.on_time(TsNs(49)), Said::default());
        venue.on_time(TsNs(50));
        assert_eq!(state(&venue, 1).0, OrderStatus::Canceled);
        assert!(venue.open.is_empty());
    }

    #[test]
    fn the_account_is_the_sum_of_its_fills() {
        let mut venue = open_market();
        venue.request(TsNs(2), place(1, Side::Buy, 101, 5, TimeInForce::Ioc));
        venue.request(TsNs(3), place(2, Side::Sell, 99, 2, TimeInForce::Ioc));
        let symbol: Symbol = "X".into();
        assert_eq!(venue.positions()[&symbol], Fixed(3));
        let fees: Money = venue.fills().iter().map(|f| f.fee).sum();
        let cash = Money::of(px(99), Fixed(2)) - Money::of(px(101), Fixed(5)) - fees;
        assert_eq!(venue.cash(&symbol), cash);
    }
}
