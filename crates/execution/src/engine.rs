use crate::book::{Book, OrderRecord};
use crate::log::LogLine;
use crate::port::{AccountSnapshot, VenueEvent, VenueRequest};
use crate::rules;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use tp_limits::{BudgetConfig, Permit, RequestBudget, ResponseFacts};
use tp_schema::*;

/// What the engine wants done. Handle actions in order: do not run an [`Action::Send`] before the
/// [`Action::Log`] ahead of it is written to the journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Log(LogLine),
    Send(VenueRequest),
    Notify(StrategyId, OrderUpdate),
    /// A new funding payment, already in the journal. The ledger charges it.
    Funded(Funding),
    /// An alert for the operator. The engine has already taken the safe path.
    Alert(String),
}

/// A command from the operator.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operator {
    /// Cancels all open orders and from then on accepts only orders that reduce positions. Survives restarts.
    Halt,
    Resume,
    /// Accepts the difference to the exchange as a position outside the strategies.
    AdoptOutside {
        symbol: Symbol,
    },
}

/// Settings of the order engine of one account.
#[derive(Clone, Debug)]
pub struct EngineConfig {
    pub venue: Venue,
    pub instruments: Vec<Instrument>,
    /// Each request costs 1.
    pub budget: BudgetConfig,
    /// How long to wait for a response before querying the order.
    pub answer_timeout_ns: i64,
    /// How long an order request is valid. The exchange drops requests that arrive later.
    pub request_ttl_ns: i64,
    /// Delay before asking again after a "not found" response.
    pub lookup_every_ns: i64,
    pub reconcile_every_ns: i64,
    /// If not extended within this time, the exchange cancels all orders of the account (dead man's switch).
    /// `None` for exchanges that do not support it.
    pub dead_man_ns: Option<i64>,
}

impl EngineConfig {
    /// Defaults: wait 2 s for a response, requests valid for 5 s, reconcile every 60 s, dead man's switch after 30 s.
    pub fn new(venue: Venue, instruments: Vec<Instrument>, budget: BudgetConfig) -> Self {
        EngineConfig {
            venue,
            instruments,
            budget,
            answer_timeout_ns: 2 * time::NS_PER_S,
            request_ttl_ns: 5 * time::NS_PER_S,
            lookup_every_ns: time::NS_PER_S,
            reconcile_every_ns: 60 * time::NS_PER_S,
            dead_man_ns: Some(30 * time::NS_PER_S),
        }
    }
}

/// Why an engine cannot be created.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigError {
    /// No orders are sent to an exchange whose documented limit is not known.
    UnverifiedLimit,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigError::UnverifiedLimit => {
                f.write_str("the exchange's documented rate limit is missing from the config")
            }
        }
    }
}

impl std::error::Error for ConfigError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Link {
    Down,
    /// Connected, but not yet reconciled with the exchange.
    Reconciling,
    Up,
}

/// Timers of one open order. Not in the journal. Rebuilt from [`Book`] after a restart.
#[derive(Clone, Copy, Debug, Default)]
struct Watch {
    ask_at: Option<TsNs>,
    cancel_at: Option<TsNs>,
    /// Final status and cumulative filled quantity reported by the exchange. The order stays open until that
    /// many fills have arrived.
    ending: Option<(OrderStatus, Qty)>,
}

/// Order engine for one account on one exchange.
pub struct OrderEngine {
    config: EngineConfig,
    book: Book,
    link: Link,
    budget: RequestBudget,
    watches: BTreeMap<OrderId, Watch>,
    /// Requests waiting for the rate limit. New orders are never queued here.
    waiting: Vec<VenueRequest>,
    flush_at: Option<TsNs>,
    snapshot_at: TsNs,
    /// Number of the last requested snapshot.
    asked: u64,
    /// Number of the first snapshot requested on this connection. Responses with lower numbers are ignored.
    trust_from: u64,
    dead_man_at: Option<TsNs>,
    mismatched: BTreeMap<Symbol, Qty>,
    /// Time of the last snapshot that left nothing open: every position matched or was adopted, and it listed every
    /// open order with no more fills than arrived. Fills are requested since then, so one that a snapshot left out
    /// is requested again.
    matched_to: TsNs,
    strangers: BTreeSet<OrderId>,
}

impl OrderEngine {
    /// Creates an engine without orders. It has to connect and reconcile before it accepts orders.
    pub fn new(config: EngineConfig) -> Result<Self, ConfigError> {
        OrderEngine::restore(config, &[])
    }

    /// Restores the state from the journal. Orders that are not settled are queried right after connecting.
    pub fn restore(config: EngineConfig, lines: &[LogLine]) -> Result<Self, ConfigError> {
        if config.budget.official_limit.is_none() {
            return Err(ConfigError::UnverifiedLimit);
        }
        let mut book = Book::default();
        lines.iter().for_each(|line| book.apply(line));
        let watches = book.open_orders().map(|o| (o.order.id, Watch::default())).collect();
        Ok(OrderEngine {
            budget: RequestBudget::new(config.budget),
            config,
            matched_to: book.reconciled_to(),
            book,
            link: Link::Down,
            watches,
            waiting: Vec::new(),
            flush_at: None,
            snapshot_at: TsNs(0),
            asked: 0,
            trust_from: 0,
            dead_man_at: None,
            mismatched: BTreeMap::new(),
            strangers: BTreeSet::new(),
        })
    }

    pub fn book(&self) -> &Book {
        &self.book
    }

    pub fn venue(&self) -> Venue {
        self.config.venue
    }

    /// Whether new orders can be accepted.
    pub fn is_ready(&self) -> bool {
        self.link == Link::Up && !self.book.halted()
    }

    /// Symbols where the exchange has a position that nobody owns, and its size. [`Operator::AdoptOutside`] accepts it.
    pub fn mismatched(&self) -> &BTreeMap<Symbol, Qty> {
        &self.mismatched
    }

    // ── Strategies ────────────────────────────────────────

    /// Handles a command of a strategy. The orders of a strategy are checked against its own.
    pub fn command(&mut self, now: TsNs, from: &StrategyId, command: Command, out: &mut Vec<Action>) {
        match command {
            Command::Submit(order) => self.submit(now, from, order, out),
            Command::Cancel { id, .. } => self.cancel(now, from, id, out),
        }
    }

    fn submit(&mut self, now: TsNs, from: &StrategyId, order: NewOrder, out: &mut Vec<Action>) {
        let known = self.book.order(order.id).map(|known| known.strategy == *from && known.order == order);
        let verdict = match known {
            // The same request came in twice. It is already being handled.
            Some(true) => return,
            Some(false) => Err(Refusal::IdReused),
            None => self.may_submit(now, from, &order),
        };
        let id = order.id;
        if let Err(why) = verdict {
            out.push(Action::Log(LogLine::Refused { ts: now, strategy: from.clone(), id, why }));
            out.push(Action::Notify(from.clone(), OrderUpdate::Refused { id, why }));
            return;
        }
        let expires_at = now.plus_ns(self.config.request_ttl_ns);
        let intent = LogLine::Intent { ts: now, strategy: from.clone(), order: order.clone(), expires_at };
        self.record(intent, out);
        let ask_at = Some(now.plus_ns(self.config.answer_timeout_ns));
        self.watches.insert(id, Watch { ask_at, ..Watch::default() });
        self.send(now, VenueRequest::Place { order, expires_at }, out);
    }

    fn may_submit(&mut self, now: TsNs, from: &StrategyId, order: &NewOrder) -> Result<(), Refusal> {
        if self.book.halted() && !order.reduce_only {
            return Err(Refusal::Halted);
        }
        match self.link {
            Link::Down => return Err(Refusal::NotConnected),
            Link::Reconciling => return Err(Refusal::NotReconciled),
            Link::Up => {}
        }
        if self.mismatched.contains_key(&order.symbol) {
            return Err(Refusal::PositionMismatch);
        }
        rules::check(order, self.config.instruments.iter().find(|i| i.symbol == order.symbol))?;
        if order.reduce_only && !self.reduces(from, order) {
            return Err(Refusal::ExceedsOwnPosition);
        }
        // There must be enough budget left to cancel every open order including this one,
        // plus one dead man extension.
        let open = self.book.open_orders().count() as u32;
        let needed = 1 + (open + 1) + u32::from(self.config.dead_man_ns.is_some());
        if self.budget.remaining(now) < needed {
            return Err(Refusal::RateLimited);
        }
        Ok(())
    }

    /// Whether the orders already out on this side, plus this one, stay within the strategy's own position.
    fn reduces(&self, from: &StrategyId, order: &NewOrder) -> bool {
        let position = self.book.position(from, &order.symbol).0;
        let same = |o: &&OrderRecord| {
            o.strategy == *from && o.order.symbol == order.symbol && o.order.side == order.side
        };
        let already: i64 = self.book.open_orders().filter(same).map(|o| o.remaining().0).sum();
        let against = signed(order.side, Fixed(1)).0 * position < 0;
        against && already + order.qty.0 <= position.abs()
    }

    fn cancel(&mut self, now: TsNs, from: &StrategyId, id: OrderId, out: &mut Vec<Action>) {
        let refusal = match self.book.order(id) {
            None => Some(Refusal::UnknownOrder),
            Some(o) if o.strategy != *from => Some(Refusal::NotOwner),
            Some(o) if !o.is_open() => Some(Refusal::AlreadyClosed),
            Some(_) => None,
        };
        match refusal {
            Some(why) => {
                out.push(Action::Log(LogLine::Refused { ts: now, strategy: from.clone(), id, why }));
                out.push(Action::Notify(from.clone(), OrderUpdate::CancelRefused { id, why }));
            }
            None => self.want_cancel(now, |o| o.order.id == id, out),
        }
    }

    fn want_cancel(&mut self, now: TsNs, which: impl Fn(&OrderRecord) -> bool, out: &mut Vec<Action>) {
        let wanted = self.book.open_orders().filter(|o| !o.cancel_wanted && which(o));
        let ids: Vec<_> = wanted.map(|o| o.order.id).collect();
        for id in ids {
            self.record(LogLine::CancelWanted { ts: now, id }, out);
            self.watch(id).cancel_at = Some(now);
        }
        self.on_time(now, out);
    }

    // ── Operator ──────────────────────────────────────────

    /// Handles a command of the operator.
    pub fn operator(&mut self, now: TsNs, command: Operator, out: &mut Vec<Action>) {
        match command {
            Operator::Halt => {
                self.record(LogLine::Halted { ts: now, on: true }, out);
                self.want_cancel(now, |_| true, out);
            }
            Operator::Resume => self.record(LogLine::Halted { ts: now, on: false }, out),
            Operator::AdoptOutside { symbol } => {
                if let Some(qty) = self.mismatched.remove(&symbol) {
                    self.record(LogLine::Adopted { ts: now, symbol, qty }, out);
                    // Whatever made the difference is counted now, so its fills are not requested any more.
                    if self.mismatched.is_empty() {
                        self.matched_to = self.book.reconciled_to();
                    }
                }
            }
        }
    }

    // ── Exchange ──────────────────────────────────────────

    /// Handles something that the exchange or the connection did.
    pub fn event(&mut self, now: TsNs, event: VenueEvent, out: &mut Vec<Action>) {
        match event {
            VenueEvent::Connected => self.connected(now, out),
            VenueEvent::Disconnected => self.disconnected(now),
            VenueEvent::Placed { id, .. } => self.confirm(now, id, out),
            VenueEvent::Refused { id, reason } => self.refused(now, id, reason, out),
            VenueEvent::CancelRefused { id } => self.ask_now(now, id, out),
            VenueEvent::Found(report) | VenueEvent::Report(report) => self.report(now, report, out),
            VenueEvent::NotFound { id, as_of } => self.not_found(now, id, as_of, out),
            VenueEvent::Fill(fill) => self.fill(now, fill, out),
            VenueEvent::Funding(funding) => self.funding(now, funding, out),
            VenueEvent::Snapshot(snapshot) => self.reconcile(now, snapshot, out),
            VenueEvent::RateLimited { retry_after_s } => {
                self.budget.observe(now, ResponseFacts { status: 429, used_weight: None, retry_after_s });
                out.push(Action::Alert(format!("{}: rate limited (429)", self.config.venue)));
            }
        }
    }

    fn connected(&mut self, now: TsNs, out: &mut Vec<Action>) {
        self.link = Link::Reconciling;
        self.snapshot_at = now;
        self.trust_from = self.asked + 1;
        let unsettled: Vec<_> =
            self.book.open_orders().map(|o| (o.order.id, o.confirmed, o.cancel_wanted)).collect();
        for (id, confirmed, cancel_wanted) in unsettled {
            let watch = self.watch(id);
            watch.ask_at = (!confirmed).then_some(now);
            watch.cancel_at = cancel_wanted.then_some(now);
        }
        self.dead_man_at = None;
        self.guard_with_dead_man(now, out);
        self.on_time(now, out);
    }

    fn disconnected(&mut self, now: TsNs) {
        self.link = Link::Down;
        // Rebuilt from Book when reconnecting.
        self.waiting.clear();
        self.flush_at = None;
        self.snapshot_at = now;
    }

    fn confirm(&mut self, now: TsNs, id: OrderId, out: &mut Vec<Action>) {
        let Some(order) = self.book.order(id).filter(|o| o.is_open() && !o.confirmed) else { return };
        let strategy = order.strategy.clone();
        self.record(LogLine::Confirmed { ts: now, id }, out);
        self.watch(id).ask_at = None;
        out.push(Action::Notify(strategy, OrderUpdate::Accepted { id }));
        self.on_time(now, out);
    }

    fn refused(&mut self, now: TsNs, id: OrderId, reason: String, out: &mut Vec<Action>) {
        let Some(order) = self.book.order(id).filter(|o| o.is_open()) else { return };
        if order.confirmed {
            out.push(Action::Alert(format!(
                "{id}: refused after it was accepted ({reason}), querying again"
            )));
            self.ask_now(now, id, out);
        } else {
            self.close(now, id, OrderStatus::Rejected, Some(reason), out);
        }
    }

    fn report(&mut self, now: TsNs, report: OrderReport, out: &mut Vec<Action>) {
        let Some(order) = self.book.order(report.id) else {
            if report.status.is_open() && self.strangers.insert(report.id) {
                out.push(Action::Alert(format!(
                    "{}: open at the exchange but not in the journal",
                    report.id
                )));
            }
            return;
        };
        if order.filled < report.filled {
            // The fills usually follow soon. If not, they are fetched with a snapshot.
            let soon = now.plus_ns(self.config.answer_timeout_ns);
            self.snapshot_at = self.snapshot_at.min(soon);
        }
        if !order.is_open() {
            if order.confirmed || !report.status.is_open() {
                return;
            }
            let strategy = order.strategy.clone();
            // Its strategy was told that the order does not exist, and may have placed another one.
            out.push(Action::Alert(format!(
                "{}: open at the exchange, which had refused or not known it, canceling it",
                report.id
            )));
            self.record(LogLine::Confirmed { ts: now, id: report.id }, out);
            self.record(LogLine::CancelWanted { ts: now, id: report.id }, out);
            out.push(Action::Notify(strategy, OrderUpdate::Accepted { id: report.id }));
            self.watch(report.id).cancel_at = Some(now);
            self.on_time(now, out);
        }
        self.confirm(now, report.id, out);
        let watch = self.watch(report.id);
        watch.ask_at = None;
        if !report.status.is_open() && watch.ending.is_none() {
            watch.ending = Some((report.status, report.filled));
        }
        self.settle(now, report.id, out);
    }

    fn fill(&mut self, now: TsNs, fill: Fill, out: &mut Vec<Action>) {
        if self.book.has_fill(&fill) || self.book.forgotten(&fill) {
            return;
        }
        self.explain(&fill);
        let id = fill.id;
        let Some(order) = self.book.order(id) else {
            let what = format!("{} {:?} {} @{}", fill.symbol, fill.side, fill.qty, fill.price);
            out.push(Action::Alert(format!("fill of an order that this engine did not place: {what}")));
            self.record(LogLine::Filled { ts: now, fill, outside: true }, out);
            return;
        };
        let strategy = order.strategy.clone();
        if !order.is_open() {
            out.push(Action::Alert(format!("{id}: filled after it was closed, position updated")));
        }
        self.confirm(now, id, out);
        self.record(LogLine::Filled { ts: now, fill: fill.clone(), outside: false }, out);
        out.push(Action::Notify(strategy, OrderUpdate::Filled(fill)));
        self.settle(now, id, out);
    }

    /// A fill that the last snapshot counted in the position and did not list accounts for the difference.
    fn explain(&mut self, fill: &Fill) {
        if fill.ts_event <= self.book.reconciled_to()
            && let Some(difference) = self.mismatched.get_mut(&fill.symbol)
        {
            difference.0 -= fill.signed_qty().0;
            if difference.0 == 0 {
                self.mismatched.remove(&fill.symbol);
            }
        }
    }

    fn funding(&mut self, now: TsNs, funding: Funding, out: &mut Vec<Action>) {
        if !self.book.knows_funding(&funding) {
            self.record(LogLine::Funded { ts: now, funding: funding.clone() }, out);
            out.push(Action::Funded(funding));
        }
    }

    /// Closes only orders whose fills have all arrived. After [`OrderUpdate::Closed`], a strategy gets no
    /// more fills of that order.
    fn settle(&mut self, now: TsNs, id: OrderId, out: &mut Vec<Action>) {
        let Some(order) = self.book.order(id).filter(|o| o.is_open()) else { return };
        if order.remaining().0 <= 0 {
            return self.close(now, id, OrderStatus::Filled, None, out);
        }
        let ending = self.watches.get(&id).and_then(|w| w.ending);
        if let Some((status, filled)) = ending
            && order.filled >= filled
        {
            self.close(now, id, status, None, out);
        }
    }

    fn close(
        &mut self,
        now: TsNs,
        id: OrderId,
        status: OrderStatus,
        reason: Option<String>,
        out: &mut Vec<Action>,
    ) {
        let Some(order) = self.book.order(id) else { return };
        let (strategy, filled) = (order.strategy.clone(), order.filled);
        self.record(LogLine::Closed { ts: now, id, status, reason }, out);
        self.watches.remove(&id);
        out.push(Action::Notify(strategy, OrderUpdate::Closed { id, status, filled }));
    }

    fn not_found(&mut self, now: TsNs, id: OrderId, as_of: TsNs, out: &mut Vec<Action>) {
        let Some(order) = self.book.order(id).filter(|o| o.is_open()) else { return };
        if order.confirmed {
            out.push(Action::Alert(format!(
                "{id}: accepted order is unknown to the exchange, querying again"
            )));
        } else if as_of > order.expires_at {
            // Both times are read on the clock of the exchange. The request has expired there and the order is still
            // not there, so it will never appear.
            return self.close(now, id, OrderStatus::NotPlaced, None, out);
        }
        self.watch(id).ask_at = Some(now.plus_ns(self.config.lookup_every_ns));
    }

    fn ask_now(&mut self, now: TsNs, id: OrderId, out: &mut Vec<Action>) {
        if self.book.order(id).is_some_and(OrderRecord::is_open) {
            self.watch(id).ask_at = Some(now);
            self.on_time(now, out);
        }
    }

    // ── Reconciliation ────────────────────────────────────

    fn reconcile(&mut self, now: TsNs, snapshot: AccountSnapshot, out: &mut Vec<Action>) {
        let AccountSnapshot { ask, as_of, open_orders, positions, mut fills, mut fundings } = snapshot;
        if self.link == Link::Down || ask < self.trust_from || as_of < self.book.reconciled_to() {
            return;
        }
        self.snapshot_at = now.plus_ns(self.config.reconcile_every_ns);
        // Strategies hear about fills in the order in which they happened.
        fills.sort_by_key(|f| (f.ts_event, f.fill_id));
        fills.into_iter().for_each(|fill| self.fill(now, fill, out));
        fundings.sort_by_key(|f| f.ts_event);
        fundings.into_iter().for_each(|funding| self.funding(now, funding, out));
        let listed: BTreeMap<_, _> = open_orders.iter().map(|r| (r.id, r.filled)).collect();
        open_orders.into_iter().for_each(|report| self.report(now, report, out));
        let vanished = self.book.open_orders().filter(|o| o.confirmed && !listed.contains_key(&o.order.id));
        let vanished: Vec<_> = vanished.map(|o| o.order.id).collect();
        for id in vanished {
            self.watch(id).ask_at = Some(now);
        }

        let known = self.book.symbols().chain(self.mismatched.keys());
        let symbols: BTreeSet<_> = positions.keys().chain(known).cloned().collect();
        let mut newly_mismatched = false;
        for symbol in symbols {
            let theirs = positions.get(&symbol).copied().unwrap_or_default();
            let ours = self.book.account_position_at(&symbol, as_of);
            if theirs == ours {
                self.mismatched.remove(&symbol);
                continue;
            }
            let difference = Fixed(theirs.0 - ours.0);
            let before = self.mismatched.insert(symbol.clone(), difference);
            newly_mismatched |= before.is_none();
            if before != Some(difference) {
                out.push(Action::Alert(format!(
                    "{symbol}: exchange position {theirs}, journal position {ours}, no new orders until they match"
                )));
            }
        }
        self.record(LogLine::Reconciled { ts: now, as_of }, out);
        let is_complete = |o: &OrderRecord| listed.get(&o.order.id).is_some_and(|filled| o.filled >= *filled);
        if self.mismatched.is_empty() && self.book.open_orders().all(is_complete) {
            self.matched_to = as_of;
        }
        self.link = Link::Up;
        // An order that has ended but waits for fills keeps the short interval. A new mismatch gets it once: the
        // position and the fills can be apart for a moment. One that stays is checked at the normal interval.
        let waiting = self
            .book
            .open_orders()
            .any(|o| self.watches.get(&o.order.id).is_some_and(|w| w.ending.is_some()));
        if waiting || newly_mismatched {
            self.snapshot_at = self.snapshot_at.min(now.plus_ns(self.config.answer_timeout_ns));
        }
        self.on_time(now, out);
    }

    // ── Time ──────────────────────────────────────────────

    /// Call [`OrderEngine::on_time`] at this time.
    pub fn next_deadline(&self) -> Option<TsNs> {
        if self.link == Link::Down {
            return None;
        }
        let watches =
            self.watches.iter().flat_map(|(id, w)| [w.ask_at, w.cancel_at.filter(|_| self.exists(*id))]);
        watches.chain([self.flush_at, self.dead_man_at, Some(self.snapshot_at)]).flatten().min()
    }

    /// Does what is due at `now`. Call it at [`next_deadline`](Self::next_deadline).
    pub fn on_time(&mut self, now: TsNs, out: &mut Vec<Action>) {
        if self.link == Link::Down {
            return;
        }
        if self.flush_at.is_some_and(|at| at <= now) {
            self.flush(now, out);
        }
        let due = |at: Option<TsNs>| at.is_some_and(|at| at <= now);
        let watches: Vec<_> = self.watches.iter().map(|(id, w)| (*id, *w)).collect();
        for (id, watch) in watches {
            if self.exists(id) && due(watch.cancel_at) {
                self.watch(id).cancel_at = Some(now.plus_ns(self.config.answer_timeout_ns));
                self.send(now, VenueRequest::Cancel { id }, out);
            }
            if due(watch.ask_at) {
                self.watch(id).ask_at = Some(now.plus_ns(self.config.answer_timeout_ns));
                self.send(now, VenueRequest::Lookup { id }, out);
            }
        }
        if self.snapshot_at <= now {
            self.snapshot_at = now.plus_ns(self.config.answer_timeout_ns);
            self.asked += 1;
            let since = self.matched_to.max(self.book.remembers_since());
            let request = VenueRequest::Snapshot { ask: self.asked, since };
            self.send(now, request, out);
        }
        if due(self.dead_man_at) {
            self.dead_man_at = None;
            self.guard_with_dead_man(now, out);
        }
    }

    /// Whether the order is known to exist at the exchange. Cancels wait until this is true.
    fn exists(&self, id: OrderId) -> bool {
        self.book.order(id).is_some_and(|o| o.confirmed)
    }

    /// Extends the dead man's switch for as long as the link is up, with or without open orders. So the time that
    /// the exchange has is never close when an order arrives.
    fn guard_with_dead_man(&mut self, now: TsNs, out: &mut Vec<Action>) {
        let Some(length) = self.config.dead_man_ns else { return };
        if self.dead_man_at.is_some() {
            return;
        }
        self.dead_man_at = Some(now.plus_ns(length / 3));
        self.send(now, VenueRequest::ExtendDeadMan { until: now.plus_ns(length) }, out);
    }

    // ── Sending ───────────────────────────────────────────

    fn send(&mut self, now: TsNs, request: VenueRequest, out: &mut Vec<Action>) {
        match self.budget.acquire(now, 1) {
            Permit::Go => out.push(Action::Send(request)),
            Permit::WaitUntil(at) => {
                self.flush_at = Some(at);
                self.waiting.retain(|earlier| !replaces(&request, earlier));
                self.waiting.push(request);
            }
            Permit::Unverified | Permit::TooHeavy => {}
        }
    }

    fn flush(&mut self, now: TsNs, out: &mut Vec<Action>) {
        self.flush_at = None;
        let mut waiting = std::mem::take(&mut self.waiting);
        waiting.sort_by_key(rank);
        for request in waiting {
            // It counts as sent now, so its timer does not send it once more.
            let again = Some(now.plus_ns(self.config.answer_timeout_ns));
            match &request {
                VenueRequest::Cancel { id } => {
                    self.watches.entry(*id).and_modify(|w| w.cancel_at = again);
                }
                VenueRequest::Lookup { id } => {
                    self.watches.entry(*id).and_modify(|w| w.ask_at = again);
                }
                _ => {}
            }
            self.send(now, request, out);
        }
    }

    fn record(&mut self, line: LogLine, out: &mut Vec<Action>) {
        self.book.apply(&line);
        out.push(Action::Log(line));
    }

    fn watch(&mut self, id: OrderId) -> &mut Watch {
        self.watches.entry(id).or_default()
    }
}

/// Whether a queued request is no longer needed. Only the last dead man extension and the
/// last snapshot matter.
fn replaces(request: &VenueRequest, earlier: &VenueRequest) -> bool {
    use VenueRequest::{ExtendDeadMan, Snapshot};
    matches!(
        (request, earlier),
        (ExtendDeadMan { .. }, ExtendDeadMan { .. }) | (Snapshot { .. }, Snapshot { .. })
    ) || request == earlier
}

/// Sending priority when the budget is short. Requests that reduce exposure go first.
fn rank(request: &VenueRequest) -> u8 {
    match request {
        VenueRequest::Cancel { .. } => 0,
        VenueRequest::Lookup { .. } | VenueRequest::Place { .. } => 1,
        VenueRequest::ExtendDeadMan { .. } => 2,
        VenueRequest::Snapshot { .. } => 3,
    }
}
