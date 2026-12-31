//! Two example strategies. One shows how to place orders, the other how to compute a signal.

use crate::{Desk, Draft, Strategy};
use std::collections::VecDeque;
use tp_schema::*;

/// How long to wait after a refusal before ordering again.
const PAUSE_AFTER_REFUSAL_NS: i64 = time::NS_PER_S;

/// Buys a fixed quantity spread over time (TWAP). Each slice first rests at the bid. When its time is up, the
/// rest is bought immediately.
///
/// It goes by the position in the order engine, so it never buys more than the target even after restarts.
pub struct Slicer {
    pub id: StrategyId,
    pub venue: Venue,
    pub symbol: Symbol,
    pub start: TsNs,
    pub every_ns: i64,
    /// How long each slice rests at the bid. Shorter than `every_ns`.
    pub patience_ns: i64,
    pub slice: Qty,
    pub slices: i64,
    quote: Option<Quote>,
    paused_until: TsNs,
    decided_at: TsNs,
}

impl Slicer {
    /// Buys `slices` times `slice`, one slice every 5 minutes from `start`.
    pub fn new(id: &str, venue: Venue, symbol: &str, start: TsNs, slice: Qty, slices: i64) -> Self {
        Slicer {
            id: id.into(),
            venue,
            symbol: symbol.into(),
            start,
            every_ns: 5 * time::NS_PER_MINUTE,
            patience_ns: 4 * time::NS_PER_MINUTE,
            slice,
            slices,
            quote: None,
            paused_until: TsNs(0),
            decided_at: TsNs(i64::MIN),
        }
    }

    /// The whole quantity to buy.
    pub fn total(&self) -> Qty {
        Fixed(self.slice.0 * self.slices)
    }

    /// The quantity that should be bought by now, and whether this slice has to hurry.
    fn schedule(&self, now: TsNs) -> (Qty, bool) {
        let elapsed = now.since(self.start);
        if elapsed < 0 {
            return (Fixed(0), false);
        }
        let begun = (elapsed / self.every_ns + 1).min(self.slices);
        let into_slice = elapsed - (begun - 1) * self.every_ns;
        (Fixed(self.slice.0 * begun), into_slice >= self.patience_ns)
    }
}

impl Strategy for Slicer {
    fn id(&self) -> StrategyId {
        self.id.clone()
    }

    fn observe(&mut self, record: &Record) {
        if let Record::Quote(q) = record
            && q.venue == self.venue
            && q.symbol == self.symbol
        {
            self.quote = Some(q.clone());
        }
    }

    fn decide(&mut self, desk: &mut Desk<'_>) {
        self.decided_at = desk.now();
        let (due, hurry) = self.schedule(desk.now());
        let missing = due.0 - desk.position(self.venue, &self.symbol).0;
        let Some(quote) = self.quote.as_ref().filter(|_| missing > 0 && desk.now() >= self.paused_until)
        else {
            return;
        };
        let open = desk.open_orders(self.venue);
        if let Some(working) = open.first() {
            // Do not place the next order before the previous one is reported closed.
            if hurry && working.tif == TimeInForce::PostOnly {
                desk.cancel(self.venue, working.id);
            }
            return;
        }
        let (price, tif) = if hurry {
            (quote.ask_price, TimeInForce::Ioc)
        } else {
            (quote.bid_price, TimeInForce::PostOnly)
        };
        desk.submit(Draft {
            venue: self.venue,
            symbol: self.symbol.clone(),
            side: Side::Buy,
            price,
            qty: Fixed(missing),
            tif,
            reduce_only: false,
        });
    }

    fn on_order(&mut self, update: &OrderUpdate, now: TsNs) {
        if let OrderUpdate::Refused { .. } | OrderUpdate::Closed { status: OrderStatus::Rejected, .. } =
            update
        {
            self.paused_until = now.plus_ns(PAUSE_AFTER_REFUSAL_NS);
        }
    }

    /// The start of each slice, the end of its resting time and the end of a pause. Called even if there is no market
    /// data then.
    fn next_alarm(&self) -> Option<TsNs> {
        let starts = (0..self.slices).map(|n| self.start.plus_ns(n * self.every_ns));
        let times = starts.flat_map(|at| [at, at.plus_ns(self.patience_ns)]).chain([self.paused_until]);
        times.filter(|at| *at > self.decided_at).min()
    }
}

/// Buys when the fast moving average of 1-minute closes is above the slow one, and sells when it is below.
pub struct MovingAverageCross {
    pub id: StrategyId,
    pub venue: Venue,
    pub symbol: Symbol,
    pub fast: usize,
    pub slow: usize,
    pub size: Qty,
    closes: VecDeque<i64>,
    forming: Option<(TsNs, Price)>,
    quote: Option<Quote>,
    paused_until: TsNs,
}

impl MovingAverageCross {
    /// Trades the cross of a fast and a slow moving average of `fast` and `slow` 1-minute closes, with
    /// orders of `size`.
    pub fn new(id: &str, venue: Venue, symbol: &str, fast: usize, slow: usize, size: Qty) -> Self {
        assert!(0 < fast && fast < slow, "the fast period must be shorter than the slow period");
        MovingAverageCross {
            id: id.into(),
            venue,
            symbol: symbol.into(),
            fast,
            slow,
            size,
            closes: VecDeque::with_capacity(slow + 1),
            forming: None,
            quote: None,
            paused_until: TsNs(0),
        }
    }

    fn target(&self) -> Option<Qty> {
        if self.closes.len() < self.slow {
            return None;
        }
        let sum = |n: usize| self.closes.iter().rev().take(n).map(|c| i128::from(*c)).sum::<i128>();
        // Compares without dividing: fast sum ÷ fast length > slow sum ÷ slow length
        let (fast, slow) = (sum(self.fast) * self.slow as i128, sum(self.slow) * self.fast as i128);
        match fast.cmp(&slow) {
            std::cmp::Ordering::Greater => Some(self.size),
            std::cmp::Ordering::Less => Some(Fixed(-self.size.0)),
            std::cmp::Ordering::Equal => None,
        }
    }
}

impl Strategy for MovingAverageCross {
    fn id(&self) -> StrategyId {
        self.id.clone()
    }

    fn observe(&mut self, record: &Record) {
        match record {
            Record::Quote(q) if q.venue == self.venue && q.symbol == self.symbol => {
                self.quote = Some(q.clone());
            }
            Record::Trade(t) if t.venue == self.venue && t.symbol == self.symbol => {
                let minute = t.ts_recv.minute();
                if let Some((open, close)) = self.forming
                    && open != minute
                {
                    self.closes.push_back(close.0);
                    if self.closes.len() > self.slow {
                        self.closes.pop_front();
                    }
                }
                self.forming = Some((minute, t.price));
            }
            _ => {}
        }
    }

    fn decide(&mut self, desk: &mut Desk<'_>) {
        let (Some(target), Some(quote)) = (self.target(), &self.quote) else { return };
        if desk.now() < self.paused_until || !desk.open_orders(self.venue).is_empty() {
            return;
        }
        let change = target.0 - desk.position(self.venue, &self.symbol).0;
        if change == 0 {
            return;
        }
        let (side, price) =
            if change > 0 { (Side::Buy, quote.ask_price) } else { (Side::Sell, quote.bid_price) };
        desk.submit(Draft {
            venue: self.venue,
            symbol: self.symbol.clone(),
            side,
            price,
            qty: Fixed(change.abs()),
            tif: TimeInForce::Ioc,
            reduce_only: false,
        });
    }

    fn on_order(&mut self, update: &OrderUpdate, now: TsNs) {
        if let OrderUpdate::Refused { .. } | OrderUpdate::Closed { status: OrderStatus::Rejected, .. } =
            update
        {
            self.paused_until = now.plus_ns(PAUSE_AFTER_REFUSAL_NS);
        }
    }
}
