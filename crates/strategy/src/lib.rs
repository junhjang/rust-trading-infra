//! Strategy interface. The same implementation runs in paper trading and backtests. No real orders are placed.
//!
//! [`Strategy::observe`] only updates state from market data. [`Strategy::decide`] places
//! orders through [`Desk`].
//! After a restart, only `observe` is called while past data is fed again. See [`examples`].

pub mod examples;

use serde::{Deserialize, Serialize};
use tp_schema::*;

/// One trading strategy. It keeps its own state, and asks for orders through [`Desk`].
pub trait Strategy {
    fn id(&self) -> StrategyId;

    /// Updates the state from market data.
    fn observe(&mut self, record: &Record);

    /// Places orders if there is something to do. Called on market data, order updates and alarms.
    fn decide(&mut self, desk: &mut Desk<'_>);

    /// Called when the order engine reports on an order of this strategy.
    fn on_order(&mut self, _update: &OrderUpdate, _now: TsNs) {}

    /// Asks for a call to [`Strategy::decide`] at this time, even without market data.
    fn next_alarm(&self) -> Option<TsNs> {
        None
    }
}

/// What a strategy sees of its own account. The position and open orders come from the order engine.
pub trait AccountView {
    fn position(&self, strategy: &StrategyId, venue: Venue, symbol: &Symbol) -> Qty;
    fn open_orders(&self, strategy: &StrategyId, venue: Venue) -> Vec<NewOrder>;
}

/// Where a strategy places its orders.
pub struct Desk<'a> {
    now: TsNs,
    strategy: StrategyId,
    accounts: &'a dyn AccountView,
    ids: &'a mut OrderIds,
    commands: Vec<Command>,
}

/// An order that has no ID yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Draft {
    pub venue: Venue,
    pub symbol: Symbol,
    pub side: Side,
    pub price: Price,
    pub qty: Qty,
    pub tif: TimeInForce,
    pub reduce_only: bool,
}

impl<'a> Desk<'a> {
    /// Creates a desk for one call of a strategy.
    pub fn new(
        now: TsNs,
        strategy: StrategyId,
        accounts: &'a dyn AccountView,
        ids: &'a mut OrderIds,
    ) -> Self {
        Desk { now, strategy, accounts, ids, commands: Vec::new() }
    }

    pub fn now(&self) -> TsNs {
        self.now
    }

    /// The strategy's own position in a symbol.
    pub fn position(&self, venue: Venue, symbol: &Symbol) -> Qty {
        self.accounts.position(&self.strategy, venue, symbol)
    }

    /// The strategy's own orders that are still open.
    pub fn open_orders(&self, venue: Venue) -> Vec<NewOrder> {
        self.accounts.open_orders(&self.strategy, venue)
    }

    /// Asks for a new order and returns its ID. It is sent when the call of the strategy ends.
    pub fn submit(&mut self, draft: Draft) -> OrderId {
        let Draft { venue, symbol, side, price, qty, tif, reduce_only } = draft;
        let id = self.ids.next_id();
        self.commands.push(Command::Submit(NewOrder {
            id,
            venue,
            symbol,
            side,
            price,
            qty,
            tif,
            reduce_only,
        }));
        id
    }

    /// Asks to cancel an order of the strategy.
    pub fn cancel(&mut self, venue: Venue, id: OrderId) {
        self.commands.push(Command::Cancel { venue, id });
    }

    /// Everything that was asked for, in order.
    pub fn into_commands(self) -> Vec<Command> {
        self.commands
    }
}

/// Creates order IDs (SplitMix64). The same seed gives the same IDs, which makes backtests reproducible.
/// Use [`OrderIds::random`] for live trading and after restarts, because an ID must never be used again.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderIds(u64);

impl OrderIds {
    /// Always creates the same IDs for the same seed.
    pub fn seeded(seed: u64) -> Self {
        OrderIds(seed)
    }

    /// Creates IDs that differ from every earlier run.
    pub fn random() -> Self {
        use std::hash::{BuildHasher, Hasher};
        // This hasher from the standard library is seeded by the operating system.
        OrderIds(std::collections::hash_map::RandomState::new().build_hasher().finish())
    }

    /// The next ID.
    pub fn next_id(&mut self) -> OrderId {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        OrderId(z ^ (z >> 31))
    }
}
