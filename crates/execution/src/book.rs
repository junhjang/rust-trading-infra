//! State that changes only through journal lines: orders, fills and positions per strategy.
//!
//! Live processing and recovery both go through [`Book::apply`], so the recovered state equals the live one.

use crate::log::LogLine;
use std::collections::{BTreeMap, BTreeSet};
use tp_schema::*;

/// How long closed orders, fills and payments are remembered, to recognize reports that arrive late.
const REMEMBER_NS: i64 = 6 * 3_600 * time::NS_PER_S;

/// One order and what is known about it. Two fields give its state:
///
/// - Unconfirmed: `confirmed` is false and `closed` is `None`. The exchange may or may not have the order.
/// - Live: `confirmed` is true and `closed` is `None`. The order has reached the exchange. Its end or some of
///   its fills are still to come.
/// - Closed: `closed` is set.
///
/// `cancel_wanted` is not a state. It can be set while the order is unconfirmed or live, and it stays set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderRecord {
    pub strategy: StrategyId,
    pub order: NewOrder,
    pub expires_at: TsNs,
    /// The order is known to have reached the exchange. If false, it may or may not exist there.
    pub confirmed: bool,
    /// A cancel was requested. The engine sends it once the order is confirmed.
    pub cancel_wanted: bool,
    pub filled: Qty,
    /// When the engine closed the order, and the final status.
    pub closed: Option<(TsNs, OrderStatus)>,
}

impl OrderRecord {
    pub fn is_open(&self) -> bool {
        self.closed.is_none()
    }

    /// The part of the order that has not been filled.
    pub fn remaining(&self) -> Qty {
        Fixed(self.order.qty.0 - self.filled.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SeenFill {
    ts_event: TsNs,
    signed: Qty,
}

/// Orders, positions and fills, built only from [`LogLine`]s, so the journal alone restores it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Book {
    orders: BTreeMap<OrderId, OrderRecord>,
    open: BTreeSet<OrderId>,
    /// By symbol and number, because some exchanges number the fills of each symbol separately.
    fills: BTreeMap<(Symbol, u64), SeenFill>,
    /// Funding payments by symbol and exchange time.
    fundings: BTreeSet<(Symbol, TsNs)>,
    positions: BTreeMap<(StrategyId, Symbol), Qty>,
    outside: BTreeMap<Symbol, Qty>,
    halted: bool,
    reconciled_to: TsNs,
}

impl Book {
    /// Changes the book according to a journal line.
    pub fn apply(&mut self, line: &LogLine) {
        match line {
            LogLine::Intent { strategy, order, expires_at, .. } => {
                let record = OrderRecord {
                    strategy: strategy.clone(),
                    order: order.clone(),
                    expires_at: *expires_at,
                    confirmed: false,
                    cancel_wanted: false,
                    filled: Fixed(0),
                    closed: None,
                };
                self.orders.insert(order.id, record);
                self.open.insert(order.id);
            }
            // This opens an order again that was closed as not being at the exchange.
            LogLine::Confirmed { id, .. } => {
                self.change(*id, |o| (o.confirmed, o.closed) = (true, None));
                self.open.insert(*id);
            }
            LogLine::CancelWanted { id, .. } => self.change(*id, |o| o.cancel_wanted = true),
            LogLine::Closed { ts, id, status, .. } => {
                self.open.remove(id);
                self.change(*id, |o| o.closed = Some((*ts, *status)));
            }
            LogLine::Filled { fill, .. } => self.apply_fill(fill),
            LogLine::Refused { .. } => {}
            LogLine::Reconciled { ts, as_of } => {
                self.reconciled_to = *as_of;
                self.forget(*ts);
            }
            LogLine::Adopted { symbol, qty, .. } => add(&mut self.outside, symbol.clone(), *qty),
            LogLine::Halted { on, .. } => self.halted = *on,
            LogLine::Funded { funding, .. } => {
                self.fundings.insert((funding.symbol.clone(), funding.ts_event));
            }
        }
    }

    fn change(&mut self, id: OrderId, change: impl FnOnce(&mut OrderRecord)) {
        if let Some(order) = self.orders.get_mut(&id) {
            change(order);
        }
    }

    fn apply_fill(&mut self, fill: &Fill) {
        let signed = fill.signed_qty();
        let seen = SeenFill { ts_event: fill.ts_event, signed };
        if self.fills.insert((fill.symbol.clone(), fill.fill_id), seen).is_some() {
            return;
        }
        match self.orders.get_mut(&fill.id) {
            Some(order) => {
                order.filled.0 += fill.qty.0;
                add(&mut self.positions, (order.strategy.clone(), fill.symbol.clone()), signed);
            }
            None => add(&mut self.outside, fill.symbol.clone(), signed),
        }
    }

    /// The engine closes orders by the clock of this machine, which `now` is from. The times of fills and payments are
    /// from the exchange, like that of the snapshot.
    fn forget(&mut self, now: TsNs) {
        let closed_before = now.plus_ns(-REMEMBER_NS);
        self.orders.retain(|_, o| o.closed.is_none_or(|(ts, _)| ts >= closed_before));
        let before = self.remembers_since();
        self.fills.retain(|_, f| f.ts_event >= before);
        self.fundings.retain(|(_, ts)| *ts >= before);
    }

    /// The order with this ID, open or closed.
    pub fn order(&self, id: OrderId) -> Option<&OrderRecord> {
        self.orders.get(&id)
    }

    /// The orders that are not closed.
    pub fn open_orders(&self) -> impl Iterator<Item = &OrderRecord> {
        self.open.iter().filter_map(|id| self.orders.get(id))
    }

    /// Whether the fill is older than what the book remembers. A fill that old was counted before it was
    /// forgotten, so it must not count a second time if the exchange sends it again.
    pub fn forgotten(&self, fill: &Fill) -> bool {
        fill.ts_event < self.remembers_since()
    }

    /// Fills and payments before this exchange time are forgotten.
    pub fn remembers_since(&self) -> TsNs {
        self.reconciled_to.plus_ns(-REMEMBER_NS)
    }

    /// Whether this fill was counted already.
    pub fn has_fill(&self, fill: &Fill) -> bool {
        self.fills.contains_key(&(fill.symbol.clone(), fill.fill_id))
    }

    /// Whether this payment was counted already, or is older than what the book remembers.
    pub fn knows_funding(&self, funding: &Funding) -> bool {
        funding.ts_event < self.remembers_since()
            || self.fundings.contains(&(funding.symbol.clone(), funding.ts_event))
    }

    /// The position of one strategy in a symbol.
    pub fn position(&self, strategy: &StrategyId, symbol: &Symbol) -> Qty {
        self.positions.get(&(strategy.clone(), symbol.clone())).copied().unwrap_or_default()
    }

    /// The position of every strategy and symbol.
    pub fn positions(&self) -> &BTreeMap<(StrategyId, Symbol), Qty> {
        &self.positions
    }

    /// Sum of all strategies' shares and the outside share. Must equal the position reported by the exchange.
    pub fn account_position(&self, symbol: &Symbol) -> Qty {
        let ours = self.positions.iter().filter(|((_, s), _)| s == symbol).map(|(_, q)| q.0);
        Fixed(ours.sum::<i64>() + self.outside.get(symbol).map_or(0, |q| q.0))
    }

    /// Position at exchange time `as_of`. Fills that are newer than the snapshot but
    /// arrived first are subtracted.
    pub fn account_position_at(&self, symbol: &Symbol, as_of: TsNs) -> Qty {
        let of_symbol = self.fills.range((symbol.clone(), 0)..=(symbol.clone(), u64::MAX));
        let later = of_symbol.map(|(_, f)| f).filter(|f| f.ts_event > as_of);
        Fixed(self.account_position(symbol).0 - later.map(|f| f.signed.0).sum::<i64>())
    }

    pub fn symbols(&self) -> impl Iterator<Item = &Symbol> {
        self.positions.keys().map(|(_, symbol)| symbol).chain(self.outside.keys())
    }

    pub fn halted(&self) -> bool {
        self.halted
    }

    /// The exchange time up to which the book agrees with the exchange.
    pub fn reconciled_to(&self) -> TsNs {
        self.reconciled_to
    }
}

fn add<K: Ord>(map: &mut BTreeMap<K, Qty>, key: K, qty: Qty) {
    map.entry(key).or_default().0 += qty.0;
}
