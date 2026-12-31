//! [`Core`] combines strategies, order engines and ledgers.
//!
//! Feed an [`Input`] to [`Core`], and it returns [`Effect`]s in order. The same inputs give the same outputs.
//! Use [`Node`] to run it in real time, and `tp-backtest` for backtests. [`rerun`] feeds the inputs of an
//! earlier run again.

mod latency;
mod lines;
mod node;
mod recording;

pub use latency::{Answer, Cause, LatencyLine, LatencyLog, RequestKind, RequestTimes, read_latency};
pub use node::{AlertSink, Gateway, Journal, Node, NodeError, Wires};
pub use recording::{Difference, InputLog, Journals, Recorded, Rerun, RerunError, read_inputs, rerun};
pub use tp_inbox::{EventSender, FeedSender, Inbox, InboxConfig, Next, inbox};

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use tp_execution::{
    Action, ConfigError, EngineConfig, LogLine, Operator, OrderEngine, VenueEvent, VenueRequest,
};
use tp_portfolio::Ledger;
use tp_schema::*;
use tp_strategy::{AccountView, Desk, OrderIds, Strategy};

/// How many times strategies may decide per input. Beyond this, there is an alert, and they decide again on the
/// next input.
const MAX_DECISIONS: usize = 1_000;

/// Everything that can happen to the core. `Market` goes through a [`FeedSender`], everything else through an
/// [`EventSender`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Input {
    Market(Record),
    Venue(Venue, VenueEvent),
    /// Only time has passed. Call this at [`Core::next_deadline`].
    Time,
    Operator(Venue, Operator),
}

/// Something to do outside, in order. A `Log` must be written to the journal file before the `Send` after it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Effect {
    Log(Venue, LogLine),
    Send(Venue, VenueRequest),
    Alert(Venue, String),
}

/// One account and one engine per exchange.
struct Engines(BTreeMap<Venue, OrderEngine>);

impl AccountView for Engines {
    fn position(&self, strategy: &StrategyId, venue: Venue, symbol: &Symbol) -> Qty {
        self.0.get(&venue).map(|e| e.book().position(strategy, symbol)).unwrap_or_default()
    }

    fn open_orders(&self, strategy: &StrategyId, venue: Venue) -> Vec<NewOrder> {
        let orders = self.0.get(&venue).into_iter().flat_map(|e| e.book().open_orders());
        orders.filter(|o| o.strategy == *strategy).map(|o| o.order.clone()).collect()
    }
}

/// The strategies, one order engine per exchange and the ledger. It does no input or output itself.
pub struct Core {
    engines: Engines,
    strategies: Vec<Box<dyn Strategy>>,
    ids: OrderIds,
    ledger: Ledger,
}

impl Core {
    /// Restores the state from the journal of each account. A new account has an empty journal.
    pub fn restore(
        accounts: Vec<(EngineConfig, &[LogLine])>,
        strategies: Vec<Box<dyn Strategy>>,
        ids: OrderIds,
    ) -> Result<Core, ConfigError> {
        let mut ledger = Ledger::default();
        let mut engines = BTreeMap::new();
        for (config, lines) in accounts {
            restore_ledger(&mut ledger, lines);
            engines.insert(config.venue, OrderEngine::restore(config, lines)?);
        }
        Ok(Core { engines: Engines(engines), strategies, ids, ledger })
    }

    /// Feeds earlier market data of the day after a restart. No orders are sent on this path.
    pub fn warm_up(&mut self, record: &Record) {
        self.ledger.mark(record);
        self.strategies.iter_mut().for_each(|s| s.observe(record));
    }

    /// Positions and P&L of the strategies, from their fills.
    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    /// Lets the ledger keep only the sums of the fills and payments that are older than what the engines remember.
    /// The engines drop any that old, so none can come before them. No position and no P&L changes.
    pub fn settle(&mut self) {
        for (venue, engine) in &self.engines.0 {
            self.ledger.settle(*venue, engine.book().remembers_since());
        }
    }

    /// The order engine of an exchange.
    pub fn engine(&self, venue: Venue) -> Option<&OrderEngine> {
        self.engines.0.get(&venue)
    }

    /// When the core wants [`Input::Time`], or `None` if it does not.
    pub fn next_deadline(&self) -> Option<TsNs> {
        let engines = self.engines.0.values().filter_map(OrderEngine::next_deadline);
        engines.chain(self.strategies.iter().filter_map(|s| s.next_alarm())).min()
    }

    /// Feeds one input and returns what to do outside.
    pub fn handle(&mut self, now: TsNs, input: Input) -> Vec<Effect> {
        let mut turn = Turn::default();
        match input {
            Input::Market(record) => {
                self.warm_up(&record);
                turn.to_decide.extend(0..self.strategies.len());
            }
            Input::Venue(venue, event) => {
                self.with_engine(venue, &mut turn, |engine, out| engine.event(now, event, out));
            }
            Input::Operator(venue, command) => {
                self.with_engine(venue, &mut turn, |engine, out| engine.operator(now, command, out));
            }
            Input::Time => {
                let venues: Vec<_> = self.engines.0.keys().copied().collect();
                for venue in venues {
                    self.with_engine(venue, &mut turn, |engine, out| engine.on_time(now, out));
                }
                let due = |s: &dyn Strategy| s.next_alarm().is_some_and(|at| at <= now);
                let rung = (0..self.strategies.len()).filter(|who| due(self.strategies[*who].as_ref()));
                turn.to_decide.extend(rung);
            }
        }
        self.converse(now, &mut turn);
        turn.effects
    }

    /// Passes order updates to strategies and their commands to the engines, until neither has anything left.
    fn converse(&mut self, now: TsNs, turn: &mut Turn) {
        let mut decisions = 0;
        loop {
            if let Some((strategy, update)) = turn.news.pop_front() {
                // The order may belong to a strategy that is not running. The ledger already has it.
                if let Some(who) = self.strategies.iter().position(|s| s.id() == strategy) {
                    self.strategies[who].on_order(&update, now);
                    if !turn.to_decide.contains(&who) {
                        turn.to_decide.push_back(who);
                    }
                }
            } else if let Some(who) = turn.to_decide.pop_front() {
                decisions += 1;
                if decisions > MAX_DECISIONS {
                    let what = format!("strategies decided {MAX_DECISIONS} times on one input, stopped");
                    let venue = self.engines.0.keys().next();
                    turn.effects.extend(venue.map(|venue| Effect::Alert(*venue, what)));
                    return;
                }
                let id = self.strategies[who].id();
                let mut desk = Desk::new(now, id.clone(), &self.engines, &mut self.ids);
                self.strategies[who].decide(&mut desk);
                for command in desk.into_commands() {
                    let venue = match &command {
                        Command::Submit(order) => order.venue,
                        Command::Cancel { venue, .. } => *venue,
                    };
                    self.with_engine(venue, turn, |engine, out| engine.command(now, &id, command, out));
                }
            } else {
                return;
            }
        }
    }

    fn with_engine(
        &mut self,
        venue: Venue,
        turn: &mut Turn,
        act: impl FnOnce(&mut OrderEngine, &mut Vec<Action>),
    ) {
        let Some(engine) = self.engines.0.get_mut(&venue) else {
            turn.effects.push(Effect::Alert(venue, "no account configured for this exchange".into()));
            return;
        };
        let mut out = Vec::new();
        act(engine, &mut out);
        for action in out {
            match action {
                Action::Log(line) => turn.effects.push(Effect::Log(venue, line)),
                Action::Send(request) => turn.effects.push(Effect::Send(venue, request)),
                Action::Alert(what) => turn.effects.push(Effect::Alert(venue, what)),
                Action::Funded(funding) => self.ledger.fund(&funding),
                Action::Notify(strategy, update) => {
                    if let OrderUpdate::Filled(fill) = &update {
                        self.ledger.fill(&strategy, fill);
                    }
                    turn.news.push_back((strategy, update));
                }
            }
        }
    }
}

/// Effects collected while handling one input.
#[derive(Default)]
struct Turn {
    effects: Vec<Effect>,
    news: VecDeque<(StrategyId, OrderUpdate)>,
    to_decide: VecDeque<usize>,
}

fn restore_ledger(ledger: &mut Ledger, lines: &[LogLine]) {
    let mut owners = BTreeMap::new();
    for line in lines {
        match line {
            LogLine::Intent { strategy, order, .. } => {
                owners.insert(order.id, strategy);
            }
            LogLine::Filled { fill, outside: false, .. } => {
                if let Some(strategy) = owners.get(&fill.id) {
                    ledger.fill(strategy, fill);
                }
            }
            LogLine::Funded { funding, .. } => ledger.fund(funding),
            _ => {}
        }
    }
}
