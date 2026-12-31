//! The simulated exchange. Fills orders against recorded best quotes and trades, and keeps the account.
//!
//! - Immediate fills: only up to the visible best quantity, at the price of the quote. What was taken is not available
//!   again until the next quote. What is left of such an order takes from the next quotes in the same way until one no
//!   longer reaches it.
//! - Resting orders: everything visible at that price on arrival is ahead in the queue. The order fills after
//!   that much has traded. Among our own orders the best price goes first, then the oldest.
//! - Canceled orders at that price: a [`QueueAssumption`] says how many of them were ahead.
//! - Quotes and trades: a trade that is not newer than the last quote is in that quote already. It counts as if it had
//!   come before the quote.
//! - Missing quotes: nothing is filled from the last quote until the next one arrives, and nobody knows how much
//!   is ahead of an order that is placed in between.
//! - Orders do not move the market. Results for orders larger than the visible quantity are not accurate.
//! - Funding: at the funding time that the mark price stream names, the account pays the position that it holds then
//!   at the last streamed mark price and rate. A time without a streamed rate is not charged. The payment per coin is
//!   cut to 9 decimals, so the shares of strategies add up to the account's payment exactly.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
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

/// Which of the canceled orders at the price of a resting order were ahead of it. The recorded quotes do not tell.
///
/// Cancels are counted between two quotes in a row that both show the price of the order as the best one: the quantity
/// there fell by more than was traded.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueAssumption {
    /// As few as there can be, so a single order fills no earlier than under the other two.
    #[default]
    Conservative,
    /// A share. They were spread evenly over the quantity at that price. Needs [`SimVenue::with_lots`] if the lot size
    /// is not the smallest unit.
    ProRata,
    /// As many as there can be.
    Optimistic,
}

impl QueueAssumption {
    /// From the one that fills resting orders last to the one that fills them first.
    pub const ALL: [QueueAssumption; 3] =
        [QueueAssumption::Conservative, QueueAssumption::ProRata, QueueAssumption::Optimistic];

    /// What is left of `ahead` when a quote shows `shown` at that price and, without cancels, it would be `level`.
    ///
    /// The share of [`ProRata`](Self::ProRata) is rounded up to a multiple of `lot`. Otherwise a fill could leave a
    /// quantity that is not a multiple of it, and no order can be placed for that.
    fn after_quote(self, ahead: i64, level: i64, shown: i64, lot: i64) -> i64 {
        let shown = shown.max(0);
        match self {
            QueueAssumption::Conservative => ahead,
            _ if shown >= level => ahead,
            QueueAssumption::ProRata => {
                let lots_of_level = i128::from(level) * i128::from(lot);
                let lots = (i128::from(ahead) * i128::from(shown) + lots_of_level - 1) / lots_of_level;
                // At most `ahead`, so it fits.
                (lots * i128::from(lot)).min(i128::from(ahead)) as i64
            }
            QueueAssumption::Optimistic => ahead.saturating_sub(level - shown).max(0),
        }
    }
}

/// The name in a configuration file.
impl fmt::Display for QueueAssumption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(match self {
            QueueAssumption::Conservative => "conservative",
            QueueAssumption::ProRata => "pro_rata",
            QueueAssumption::Optimistic => "optimistic",
        })
    }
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
    /// When the exchange made the quote, if it said so.
    ts_event: Option<TsNs>,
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

/// The queue of an order as it was before the quotes of one exchange time, and what the last of them showed. A trade that
/// is not newer than these quotes is in them already, so it is taken off first and the quote is applied again.
#[derive(Clone, Copy, Debug)]
struct Before {
    ahead: i64,
    level: Option<i64>,
    /// The exchange time of the quotes.
    at: TsNs,
    /// The exchange time of the quotes before them. What `ahead` was before those is not kept, so a trade that they
    /// already showed is not taken off at all.
    earlier: Option<TsNs>,
    /// The quantity at the price of the order, if that was the best one.
    shown: Option<i64>,
}

#[derive(Clone, Debug)]
struct Held {
    order: NewOrder,
    status: OrderStatus,
    filled: i64,
    /// Quantity that fills before this order.
    ahead: i64,
    /// The quantity that the last quote showed at the price of this order, minus what has traded there since. `None`
    /// if that quote had another best price, or if quotes are missing after it.
    level: Option<i64>,
    /// How it was before the last quotes. `None` if they have no exchange time, or if a newer trade or missing quotes came after it.
    before: Option<Before>,
    /// The order could trade when it arrived, or nobody knows because quotes were missing, and no quote since has left
    /// it resting. It takes from the next quote that reaches its price, at the price of that quote.
    takes: bool,
    /// The exchange time of the quote under which the order began to rest. Trades up to then are not with this order.
    rests_from: Option<TsNs>,
    lot: i64,
}

impl Held {
    /// Moves the order in the queue by a quote. `shown` is the quantity at its price, if that is the best one.
    fn see(&mut self, queue: QueueAssumption, shown: Option<i64>) {
        if let Some(shown) = shown {
            if let Some(level) = self.level {
                self.ahead = queue.after_quote(self.ahead, level, shown, self.lot);
            }
            self.ahead = self.ahead.min(shown);
        }
        self.level = shown;
    }

    /// Like [`see`](Self::see), and remembers how it was before the quotes of this exchange time.
    fn see_quote(&mut self, queue: QueueAssumption, at: Option<TsNs>, shown: Option<i64>) {
        self.before = at.map(|at| match self.before {
            Some(before) if before.at == at => Before { shown, ..before },
            last => {
                let earlier = last.map(|before| before.at);
                Before { ahead: self.ahead, level: self.level, at, earlier, shown }
            }
        });
        self.see(queue, shown);
    }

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
    queue: QueueAssumption,
    lots: BTreeMap<Symbol, Qty>,
    /// When the last quote before each gap was received.
    gaps: BTreeMap<Symbol, Vec<TsNs>>,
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
            queue: QueueAssumption::default(),
            lots: BTreeMap::new(),
            gaps: BTreeMap::new(),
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

    /// Fills resting orders by this assumption about canceled orders.
    pub fn with_queue(self, queue: QueueAssumption) -> Self {
        SimVenue { queue, ..self }
    }

    /// Sets the lot sizes. A symbol without one has the smallest unit.
    pub fn with_lots(self, instruments: &[Instrument]) -> Self {
        let lots = instruments.iter().map(|i| (i.symbol.clone(), i.lot)).collect();
        SimVenue { lots, ..self }
    }

    /// Quotes are missing after the one that was received at `last`. No cancels are counted across that, even if the
    /// next quote is at the exchange before [`quotes_missing`](Self::quotes_missing) is called.
    pub(crate) fn expect_gap(&mut self, symbol: Symbol, last: TsNs) {
        self.gaps.entry(symbol).or_default().push(last);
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
                    ts_event: q.ts_event,
                    ts_recv: q.ts_recv,
                    stale: false,
                };
                self.quote_moved(ts, q, top, &mut said);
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
            for id in &self.open {
                if let Some(held) = self.orders.get_mut(id).filter(|held| held.order.symbol == *symbol) {
                    held.level = None;
                    held.before = None;
                }
            }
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

    /// Whether quotes are missing between the last quote and this one.
    fn is_after_gap(&self, quote: &Quote) -> bool {
        let Some(last) = self.tops.get(&quote.symbol).map(|top| top.ts_recv) else { return true };
        let between = last.min(quote.ts_recv)..last.max(quote.ts_recv);
        quote.flags.has(Flags::FIRST_AFTER_GAP)
            || self.gaps.get(&quote.symbol).is_some_and(|gaps| gaps.iter().any(|at| between.contains(at)))
    }

    fn quote_moved(&mut self, ts: TsNs, quote: &Quote, mut top: Top, said: &mut Said) {
        let symbol = &quote.symbol;
        let is_after_gap = self.is_after_gap(quote);
        for id in self.resting(symbol) {
            let Some(held) = self.orders.get_mut(&id) else { continue };
            let price = held.order.price;
            if is_after_gap {
                held.level = None;
                held.before = None;
            }
            let (same, same_qty, touch, against) = match held.order.side {
                Side::Buy => (top.bid, top.bid_qty, top.ask, &mut top.ask_qty),
                Side::Sell => (top.ask, top.ask_qty, top.bid, &mut top.bid_qty),
            };
            let crossed = match held.order.side {
                Side::Buy => touch <= price,
                Side::Sell => touch >= price,
            };
            if held.takes && !crossed {
                held.takes = false;
                held.rests_from = quote.ts_event;
            }
            held.see_quote(self.queue, quote.ts_event, (!crossed && same == price).then_some(same_qty));
            if crossed {
                // The visible quantity fills. An order that rests was there first, so its own price counts.
                let qty = held.left().min(*against);
                *against -= qty;
                let (price, liquidity) =
                    if held.takes { (touch, Liquidity::Taker) } else { (price, Liquidity::Maker) };
                self.fill(ts, id, price, qty, liquidity, said);
            }
        }
        self.tops.insert(symbol.clone(), top);
    }

    fn traded(&mut self, ts: TsNs, trade: &Trade, said: &mut Said) {
        let is_in_quote_of =
            |at: Option<TsNs>| at.is_some_and(|at| trade.ts_event.is_some_and(|ts| ts <= at));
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
            // Trades are with orders that rest.
            if held.takes || is_in_quote_of(held.rests_from) {
                continue;
            }
            held.before = held.before.filter(|before| !through && is_in_quote_of(Some(before.at)));
            if let Some(before) = held.before {
                if is_in_quote_of(before.earlier) {
                    continue;
                }
                (held.ahead, held.level) = (before.ahead, before.level);
            }
            if !through {
                // The next quote is smaller by the whole trade, whatever our orders took of it. So `ahead` can be more
                // than this until that quote cuts it.
                held.level = held.level.map(|level| level.saturating_sub(trade.qty.0).max(0));
            }
            let ahead = if through { 0 } else { held.ahead };
            if ahead != UNKNOWN_QUEUE {
                held.ahead = (ahead - (trade.qty.0 - taken)).max(0);
            }
            let qty = held.left().min(trade.qty.0 - ahead - taken).max(0);
            taken += qty;
            if let Some(before) = held.before {
                held.before = Some(Before { ahead: held.ahead, level: held.level, ..before });
                held.see(self.queue, before.shown);
            }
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
        let level = (!top.stale && order.price == same).then_some(same_qty);
        // A post-only order is never a taker.
        let takes = crosses || (top.stale && order.tif != TimeInForce::PostOnly);
        let lot = self.lots.get(&order.symbol).map_or(1, |lot| lot.0.max(1));
        let (symbol, side, tif, qty) = (order.symbol.clone(), order.side, order.tif, order.qty.0);
        let held = Held {
            order,
            status: OrderStatus::New,
            filled: 0,
            ahead,
            level,
            before: None,
            takes,
            rests_from: top.ts_event,
            lot,
        };
        self.orders.insert(id, held);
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

    /// The same record with this exchange time.
    fn at(ts_event: i64, record: Record) -> Record {
        let ts_event = Some(TsNs(ts_event));
        match record {
            Record::Quote(quote) => Record::Quote(Quote { ts_event, ..quote }),
            Record::Trade(trade) => Record::Trade(Trade { ts_event, ..trade }),
            other => other,
        }
    }

    fn quote_at(ts_event: i64, bid: i64, bid_qty: i64) -> Record {
        at(ts_event, quote(bid, bid_qty, 101, 5))
    }

    fn sale_at(ts_event: i64, price: i64, qty: i64) -> Record {
        at(ts_event, trade(price, qty, Side::Sell))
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

    // ── Orders that take ──────────────────────────────────

    /// Price, quantity and liquidity of every fill.
    fn fills(venue: &SimVenue) -> Vec<(Price, i64, Liquidity)> {
        venue.fills().iter().map(|f| (f.price, f.qty.0, f.liquidity)).collect()
    }

    /// 5 of the 8 were visible at 101. The other 3 are still open with a limit of 105.
    fn three_left_of_a_taking_order() -> SimVenue {
        let mut venue = open_market();
        venue.request(TsNs(2), place(1, Side::Buy, 105, 8, TimeInForce::Gtc));
        assert_eq!(fills(&venue), [(px(101), 5, Liquidity::Taker)]);
        venue
    }

    #[test]
    fn what_is_left_of_a_taking_order_takes_from_the_next_quote_at_its_price() {
        let mut venue = three_left_of_a_taking_order();
        venue.market(TsNs(3), &quote(99, 10, 102, 2));
        venue.market(TsNs(4), &quote(99, 10, 101, 5));
        assert_eq!(fills(&venue)[1..], [(px(102), 2, Liquidity::Taker), (px(101), 1, Liquidity::Taker)]);
        assert_eq!(venue.fills()[2].fee, Money::of(px(101), Fixed(1)).fee(FEES.taker_ppm));
        venue.request(TsNs(5), place(2, Side::Buy, 101, 8, TimeInForce::Ioc));
        assert_eq!(state(&venue, 2), (OrderStatus::Expired, 4), "1 of the 5 is taken");
    }

    #[test]
    fn a_taking_sell_order_takes_from_the_next_bid_at_its_price() {
        let mut venue = open_market();
        venue.request(TsNs(2), place(1, Side::Sell, 95, 12, TimeInForce::Gtc));
        venue.market(TsNs(3), &quote(98, 5, 101, 5));
        assert_eq!(fills(&venue), [(px(99), 10, Liquidity::Taker), (px(98), 2, Liquidity::Taker)]);
    }

    #[test]
    fn an_order_placed_while_quotes_were_missing_takes_from_the_next_quote() {
        let mut venue = open_market();
        venue.quotes_missing(&"X".into(), TsNs(1));
        venue.request(TsNs(2), place(1, Side::Buy, 105, 3, TimeInForce::Gtc));
        venue.market(TsNs(3), &quote(100, 10, 101, 5));
        assert_eq!(fills(&venue), [(px(101), 3, Liquidity::Taker)]);
    }

    /// The trade is with orders that rest, and this one does not.
    #[test]
    fn a_trade_does_not_fill_an_order_that_still_takes() {
        let mut venue = three_left_of_a_taking_order();
        venue.market(TsNs(3), &trade(100, 9, Side::Sell));
        assert_eq!(state(&venue, 1), (OrderStatus::PartiallyFilled, 5));
    }

    #[test]
    fn a_taking_order_rests_once_a_quote_no_longer_reaches_it() {
        let mut venue = three_left_of_a_taking_order();
        venue.market(TsNs(3), &quote(104, 10, 106, 5));
        assert_eq!(state(&venue, 1), (OrderStatus::PartiallyFilled, 5));
        venue.market(TsNs(4), &quote(103, 10, 104, 2));
        venue.market(TsNs(5), &trade(104, 1, Side::Sell));
        assert_eq!(fills(&venue)[1..], [(px(105), 2, Liquidity::Maker), (px(105), 1, Liquidity::Maker)]);
    }

    #[test]
    fn a_post_only_order_placed_while_quotes_were_missing_stays_a_maker() {
        let mut venue = open_market();
        venue.quotes_missing(&"X".into(), TsNs(1));
        venue.request(TsNs(2), place(1, Side::Buy, 105, 3, TimeInForce::PostOnly));
        venue.market(TsNs(3), &quote(100, 10, 101, 5));
        assert_eq!(fills(&venue), [(px(105), 3, Liquidity::Maker)]);
    }

    // ── Queue assumptions ─────────────────────────────────

    /// The open market and one order for `qty` at 99, with 10 ahead of it, under each assumption.
    fn one_order_each(qty: i64) -> [SimVenue; 3] {
        QueueAssumption::ALL.map(|queue| {
            let mut venue = open_market().with_queue(queue);
            venue.request(TsNs(2), place(1, Side::Buy, 99, qty, TimeInForce::PostOnly));
            venue
        })
    }

    fn ahead(venues: &[SimVenue; 3]) -> [i64; 3] {
        venues.each_ref().map(|venue| venue.orders[&OrderId(1)].ahead)
    }

    fn filled(venues: &[SimVenue; 3], id: u64) -> [i64; 3] {
        venues.each_ref().map(|venue| state(venue, id).1)
    }

    fn all_see(venues: &mut [SimVenue; 3], record: &Record) {
        for venue in venues {
            venue.market(TsNs(3), record);
        }
    }

    fn miss_quotes(venues: &mut [SimVenue; 3]) {
        for venue in venues {
            venue.quotes_missing(&"X".into(), TsNs(3));
        }
    }

    #[test]
    fn cancels_behind_a_new_order_change_nothing() {
        let mut venues = one_order_each(100);
        all_see(&mut venues, &quote(99, 6, 101, 5));
        assert_eq!(ahead(&venues), [6, 6, 6], "nobody is behind the order yet, so all 4 were ahead");
    }

    #[test]
    fn cancels_after_orders_joined_behind_move_the_order_as_assumed() {
        let mut venues = one_order_each(100);
        all_see(&mut venues, &quote(99, 30, 101, 5));
        assert_eq!(ahead(&venues), [10, 10, 10], "20 joined behind");
        all_see(&mut venues, &quote(99, 20, 101, 5));
        assert_eq!(ahead(&venues), [10, 7, 0], "10 of 30 were canceled, and 6.67 is rounded up");
        all_see(&mut venues, &trade(99, 8, Side::Sell));
        assert_eq!(filled(&venues, 1), [0, 1, 8]);
    }

    /// The same on the other side of the market: 5 are visible at 101.
    #[test]
    fn a_sell_order_moves_with_the_cancels_at_the_ask() {
        let mut venues = QueueAssumption::ALL.map(|queue| {
            let mut venue = open_market().with_queue(queue);
            venue.request(TsNs(2), place(1, Side::Sell, 101, 100, TimeInForce::PostOnly));
            venue
        });
        all_see(&mut venues, &quote(99, 10, 101, 10));
        all_see(&mut venues, &quote(99, 1, 101, 6));
        assert_eq!(ahead(&venues), [5, 3, 1], "4 of 10 were canceled");
    }

    #[test]
    fn a_trade_is_not_counted_as_a_cancel() {
        let mut venues = one_order_each(100);
        all_see(&mut venues, &quote(99, 30, 101, 5));
        all_see(&mut venues, &trade(99, 5, Side::Sell));
        all_see(&mut venues, &quote(99, 25, 101, 5));
        assert_eq!(ahead(&venues), [5, 5, 5]);
    }

    /// Without the interruption, each of these falls from 30 to 20 would count as 10 canceled.
    #[test]
    fn cancels_are_not_counted_across_missing_quotes_or_another_best_price() {
        let mut venues = one_order_each(100);
        all_see(&mut venues, &quote(99, 30, 101, 5));
        miss_quotes(&mut venues);
        all_see(&mut venues, &quote(99, 20, 101, 5));
        assert_eq!(ahead(&venues), [10, 10, 10], "quotes were missing");

        all_see(&mut venues, &quote(99, 30, 101, 5));
        all_see(&mut venues, &quote(100, 1, 101, 5));
        all_see(&mut venues, &quote(99, 20, 101, 5));
        assert_eq!(ahead(&venues), [10, 10, 10], "100 was the best price in between");
    }

    /// The first quote after missing ones may show anything. It counts itself, but not what it differs by.
    #[test]
    fn the_first_quote_after_a_gap_is_not_compared_with_the_one_before() {
        let mut venues = one_order_each(100);
        all_see(&mut venues, &quote(99, 30, 101, 5));
        let Record::Quote(first) = quote(99, 20, 101, 5) else { unreachable!() };
        all_see(&mut venues, &Record::Quote(Quote { flags: Flags::FIRST_AFTER_GAP, ..first }));
        assert_eq!(ahead(&venues), [10, 10, 10]);
        all_see(&mut venues, &quote(99, 10, 101, 5));
        assert_eq!(ahead(&venues), [10, 5, 0], "the quotes after it are compared again");
    }

    /// 3 are ahead of order 1 for 2, and 10 ahead of order 2 for 2.
    #[test]
    fn what_an_older_order_takes_does_not_shorten_the_queue_of_a_newer_one() {
        let after = |trades: &[i64]| {
            let mut venues =
                QueueAssumption::ALL.map(|queue| SimVenue::new(Venue::Okx, FEES).with_queue(queue));
            for (visible, id) in [(3, 1), (10, 2)] {
                all_see(&mut venues, &quote(99, visible, 101, 5));
                for venue in &mut venues {
                    venue.request(TsNs(4), place(id, Side::Buy, 99, 2, TimeInForce::Gtc));
                }
            }
            all_see(&mut venues, &quote(99, 20, 101, 5));
            trades.iter().for_each(|qty| all_see(&mut venues, &trade(99, *qty, Side::Sell)));
            [filled(&venues, 1), filled(&venues, 2)]
        };
        assert_eq!(after(&[11]), [[2; 3], [0; 3]]);
        assert_eq!(after(&[5, 6]), [[2; 3], [0; 3]]);
        assert_eq!(after(&[5, 6, 1]), [[2; 3], [0; 3]], "all 12 are used up: 10 ahead and 2 for order 1");
        assert_eq!(after(&[5, 6, 2]), [[2; 3], [1; 3]]);
    }

    /// 10 are ahead of order 1 at 99. Order 2 at 100 takes the first trade.
    #[test]
    fn what_a_better_price_takes_does_not_shorten_the_queue_under_any_assumption() {
        let mut venues = one_order_each(1);
        for venue in &mut venues {
            venue.request(TsNs(4), place(2, Side::Buy, 100, 2, TimeInForce::Gtc));
        }
        all_see(&mut venues, &trade(99, 2, Side::Sell));
        all_see(&mut venues, &trade(99, 9, Side::Sell));
        assert_eq!([filled(&venues, 1), filled(&venues, 2)], [[0; 3], [2; 3]]);
        assert_eq!(ahead(&venues), [1, 1, 1]);
    }

    /// Order 1 for 8 has 10 ahead, and order 2 for 2 has 30. After 10 cancels, order 1 takes 7 under the optimistic
    /// assumption, so 20 are left ahead of order 2 although only 13 of the visible ones are.
    #[test]
    fn a_cancel_after_an_older_order_filled_leaves_no_more_than_the_quote_shows() {
        let mut venues = one_order_each(8);
        all_see(&mut venues, &quote(99, 30, 101, 5));
        for venue in &mut venues {
            venue.request(TsNs(4), place(2, Side::Buy, 99, 2, TimeInForce::Gtc));
        }
        all_see(&mut venues, &quote(99, 20, 101, 5));
        all_see(&mut venues, &trade(99, 7, Side::Sell));
        let second = |venues: &[SimVenue; 3]| venues.each_ref().map(|venue| venue.orders[&OrderId(2)].ahead);
        assert_eq!((filled(&venues, 1), second(&venues)), ([0, 0, 7], [13, 13, 20]));
        all_see(&mut venues, &quote(99, 11, 101, 5));
        assert_eq!(second(&venues), [11, 11, 11], "2 of 13 were canceled");
    }

    // ── A quote that comes before a trade it shows ────────

    /// One order for 5 at 99, with 12 ahead of it, under each assumption.
    fn twelve_ahead() -> [SimVenue; 3] {
        QueueAssumption::ALL.map(|queue| {
            let mut venue = SimVenue::new(Venue::Okx, FEES).with_queue(queue);
            venue.market(TsNs(1), &quote_at(1, 99, 12));
            venue.request(TsNs(2), place(1, Side::Buy, 99, 5, TimeInForce::PostOnly));
            venue
        })
    }

    #[test]
    fn a_trade_that_a_quote_already_showed_is_not_counted_again() {
        let seen: [(&str, &[Record], i64, i64); 5] = [
            ("one quote", &[quote_at(2, 99, 4), sale_at(2, 99, 8)], 0, 4),
            ("two quotes of one time", &[quote_at(2, 99, 10), quote_at(2, 99, 4), sale_at(2, 99, 8)], 0, 4),
            // In paper trading, quotes and trades come in the order of their arrival.
            ("another quote since", &[quote_at(2, 99, 4), quote_at(3, 99, 4), sale_at(2, 99, 8)], 0, 4),
            // The trades take all 12, so the last quote of that time has the next price.
            (
                "the price is empty",
                &[quote_at(2, 99, 4), quote_at(2, 98, 30), sale_at(2, 99, 8), sale_at(2, 99, 4)],
                0,
                0,
            ),
            ("a later trade", &[quote_at(2, 99, 4), sale_at(3, 99, 8)], 4, 0),
        ];
        for (what, records, fills, left) in seen {
            let mut venues = twelve_ahead();
            records.iter().for_each(|record| all_see(&mut venues, record));
            assert_eq!((filled(&venues, 1), ahead(&venues)), ([fills; 3], [left; 3]), "{what}");
        }
    }

    #[test]
    fn an_order_that_joins_after_such_a_quote_is_not_filled_by_its_trade() {
        for next in [None, Some(quote_at(3, 99, 4))] {
            let mut venue = SimVenue::new(Venue::Okx, FEES);
            venue.market(TsNs(1), &quote_at(2, 99, 4));
            venue.request(TsNs(2), place(1, Side::Buy, 99, 5, TimeInForce::PostOnly));
            if let Some(quote) = &next {
                venue.market(TsNs(3), quote);
            }
            venue.market(TsNs(4), &sale_at(2, 99, 8));
            assert_eq!((state(&venue, 1).1, venue.orders[&OrderId(1)].ahead), (0, 4), "{next:?}");
        }
    }

    /// Random markets around several resting orders. One exchange gets each quote before the trade of the same time, the
    /// other one after it.
    #[test]
    fn a_quote_and_a_trade_of_one_exchange_time_fill_the_same_in_either_order() {
        let mut rng = tp_synth::Rng::new(13);
        for round in 0..600 {
            let queue = QueueAssumption::ALL[round % 3];
            let mut venues = [(); 2].map(|()| open_market().with_queue(queue));
            for step in 1..=40 {
                let qty = rng.between(1, 40);
                match rng.between(0, 6) {
                    0 | 1 => {
                        let price = rng.between(98, 100);
                        for venue in &mut venues {
                            venue.request(TsNs(4), place(step, Side::Buy, price, qty, TimeInForce::Gtc));
                        }
                    }
                    2 => {
                        for venue in &mut venues {
                            venue.quotes_missing(&"X".into(), TsNs(3));
                        }
                    }
                    _ => {
                        let quote = quote_at(step as i64, rng.between(98, 100), qty);
                        let sale = sale_at(step as i64, rng.between(98, 100), rng.between(1, 20));
                        let [quote_first, trade_first] = &mut venues;
                        for record in [&quote, &sale] {
                            quote_first.market(TsNs(3), record);
                        }
                        for record in [&sale, &quote] {
                            trade_first.market(TsNs(3), record);
                        }
                    }
                }
                let orders = |venue: &SimVenue| -> Vec<_> {
                    let queued = |h: &Held| h.status.is_open().then_some((h.ahead, h.level));
                    venue.orders.values().map(|h| (h.order.id, h.status, h.filled, queued(h))).collect()
                };
                let [quote_first, trade_first] = venues.each_ref().map(orders);
                assert_eq!(quote_first, trade_first, "round {round}, step {step}, {queue}");
            }
        }
    }

    /// Random markets around several resting orders. One exchange gets each trade in two parts.
    #[test]
    fn a_trade_in_two_parts_fills_the_same_as_in_one() {
        let mut rng = tp_synth::Rng::new(11);
        for round in 0..600 {
            let queue = QueueAssumption::ALL[round % 3];
            let mut whole = open_market().with_queue(queue);
            let mut parts = open_market().with_queue(queue);
            for id in 1..=40 {
                let qty = rng.between(1, 40);
                match rng.between(0, 6) {
                    0 | 1 => {
                        let first = rng.between(0, qty);
                        whole.market(TsNs(3), &trade(99, qty, Side::Sell));
                        parts.market(TsNs(3), &trade(99, first, Side::Sell));
                        parts.market(TsNs(3), &trade(99, qty - first, Side::Sell));
                    }
                    2 => {
                        let price = rng.between(98, 100);
                        for venue in [&mut whole, &mut parts] {
                            venue.request(TsNs(4), place(id, Side::Buy, price, qty, TimeInForce::Gtc));
                        }
                    }
                    3 => {
                        whole.quotes_missing(&"X".into(), TsNs(3));
                        parts.quotes_missing(&"X".into(), TsNs(3));
                    }
                    _ => {
                        whole.market(TsNs(3), &quote(99, qty, 101, 5));
                        parts.market(TsNs(3), &quote(99, qty, 101, 5));
                    }
                }
                let orders = |venue: &SimVenue| -> Vec<_> {
                    let queued = |h: &Held| h.status.is_open().then_some((h.ahead, h.level));
                    venue.orders.values().map(|h| (h.order.id, h.status, h.filled, queued(h))).collect()
                };
                assert_eq!(orders(&whole), orders(&parts), "round {round}, step {id}, {queue}");
            }
        }
    }

    #[test]
    fn a_negative_quantity_at_the_edge_of_the_range_does_not_overflow() {
        let mut venues = one_order_each(5);
        all_see(&mut venues, &quote(99, i64::MIN + 1, 101, 5));
        all_see(&mut venues, &quote(99, 30, 101, 5));
        all_see(&mut venues, &quote(99, 20, 101, 5));
        assert!(filled(&venues, 1).iter().all(|filled| *filled == 0));
    }

    /// Random quotes and trades around one resting order at a time. With several, the older one can take a trade that
    /// would have been the newer one's.
    #[test]
    fn the_more_optimistic_assumption_never_leaves_more_ahead_of_a_single_order() {
        let mut rng = tp_synth::Rng::new(7);
        let mut differed = 0;
        for _ in 0..400 {
            let mut venues = one_order_each(1_000_000);
            for step in 0..30 {
                match rng.between(0, 9) {
                    0 => miss_quotes(&mut venues),
                    1 => all_see(&mut venues, &quote(98, rng.between(1, 40), 101, 5)),
                    2 | 3 => all_see(&mut venues, &trade(99, rng.between(1, 3), Side::Sell)),
                    _ => all_see(&mut venues, &quote(99, rng.between(1, 40), 101, 5)),
                }
                let [conservative, pro_rata, optimistic] = ahead(&venues);
                let what = format!("step {step}: {conservative}, {pro_rata}, {optimistic}");
                assert!(conservative >= pro_rata && pro_rata >= optimistic, "{what}");
                differed += u32::from(conservative > pro_rata && pro_rata > optimistic);
            }
        }
        assert!(differed > 100, "all three differed only {differed} times");
    }
}
