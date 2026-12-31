//! Runs market data, exchange, network and core in order on a single timeline.
//!
//! Each market data record reaches the simulated exchange at its event time (`ts_event`) and the core at its
//! receive time (`ts_recv`).

use crate::network::{Leg, Network};
use crate::venue::{Fees, QueueAssumption, Said, SimVenue};
use sha2::{Digest, Sha256};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};
use tp_execution::{ConfigError, EngineConfig, LogLine, Operator, VenueEvent, VenueRequest};
use tp_portfolio::EquityCurve;
use tp_runtime::{Core, Effect, Input};
use tp_schema::*;
use tp_strategy::{OrderIds, Strategy};

/// Market data is read this far ahead of its receive time, so that the exchange can apply
/// it at its event time.
/// If a record was received even later than this, the exchange applies it when it is read.
const READ_AHEAD_NS: i64 = 5 * time::NS_PER_S;

/// Creates the strategies. Called again on every restart to create fresh ones.
pub type StrategyFactory = Box<dyn Fn() -> Vec<Box<dyn Strategy>>>;

/// A fault to inject.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Disruption {
    Disconnect(Venue),
    Connect(Venue),
    /// Dies after this many more effects, and starts again `down_ns` later.
    /// This can kill the process between writing the journal and sending the order.
    CrashAfter {
        effects: u64,
        down_ns: i64,
    },
    Operator(Venue, Operator),
}

/// What a [`Simulation`] needs.
pub struct Setup {
    pub accounts: Vec<(EngineConfig, Fees)>,
    pub strategies: StrategyFactory,
    pub network: Box<dyn Network>,
    /// Which canceled orders were ahead of a resting one.
    pub queue: QueueAssumption,
    pub seed: u64,
    /// Connects to every exchange at this time.
    pub start: TsNs,
    pub disruptions: Vec<(TsNs, Disruption)>,
    /// Gaps in the recorded market data. While quotes are missing, nothing is filled from the last one.
    pub gaps: Vec<Gap>,
}

enum Happening {
    /// The market moved at the exchange.
    Moved(Record),
    /// The recording has no quotes from here on.
    /// The last quote before was received at this time.
    QuotesMissing(Venue, Symbol, TsNs),
    Arrived(Venue, VenueRequest),
    /// Stream messages arrive only if their `connection` is still alive. Responses arrive
    /// even on a new connection.
    /// Neither arrives if the process has changed.
    Heard {
        venue: Venue,
        event: VenueEvent,
        connection: Option<u64>,
        process: u64,
    },
    /// The core received market data.
    Seen(Record),
    Disrupted(Disruption),
    Restarted,
}

struct Scheduled {
    /// Time first, then insertion order.
    key: (TsNs, u64),
    what: Happening,
}

impl PartialEq for Scheduled {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl Eq for Scheduled {}

impl PartialOrd for Scheduled {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Scheduled {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key.cmp(&other.key)
    }
}

/// What is going to happen, in order of time and then of insertion.
///
/// Market data comes in order of receive time, and nearly in order of event time, so almost all of it only has to go to
/// the end of a queue.
#[derive(Default)]
struct Schedule {
    moved: VecDeque<Scheduled>,
    seen: VecDeque<Scheduled>,
    /// Records that are out of order, and everything that is not market data.
    others: BinaryHeap<Reverse<Scheduled>>,
    inserted: u64,
}

impl Schedule {
    fn push(&mut self, at: TsNs, what: Happening) {
        self.inserted += 1;
        let scheduled = Scheduled { key: (at, self.inserted), what };
        let queue = match scheduled.what {
            Happening::Moved(_) => &mut self.moved,
            Happening::Seen(_) => &mut self.seen,
            _ => return self.others.push(Reverse(scheduled)),
        };
        if queue.back().is_none_or(|last| *last < scheduled) {
            queue.push_back(scheduled);
        } else {
            self.others.push(Reverse(scheduled));
        }
    }

    fn next_at(&self) -> Option<TsNs> {
        let first = [self.moved.front(), self.seen.front(), self.others.peek().map(|Reverse(first)| first)];
        first.into_iter().flatten().min().map(|first| first.key.0)
    }

    /// The next one, if its time has come.
    fn pop(&mut self, now: TsNs) -> Option<Happening> {
        let key = |first: Option<&Scheduled>| first.map_or((TsNs(i64::MAX), u64::MAX), |first| first.key);
        let moved = key(self.moved.front());
        let seen = key(self.seen.front());
        let other = key(self.others.peek().map(|Reverse(first)| first));
        let first = moved.min(seen).min(other);
        let scheduled = if first.0 > now {
            None
        } else if first == moved {
            self.moved.pop_front()
        } else if first == seen {
            self.seen.pop_front()
        } else {
            self.others.pop().map(|Reverse(other)| other)
        };
        Some(scheduled?.what)
    }
}

/// One account: the simulated exchange and the core's journal.
struct Account {
    config: EngineConfig,
    venue: SimVenue,
    journal: Vec<LogLine>,
    connected: bool,
    connection: u64,
    /// Within a stream, a later message never overtakes an earlier one.
    stream_until: TsNs,
}

/// A simulated exchange, network and core, driven by recorded market data.
pub struct Simulation {
    accounts: BTreeMap<Venue, Account>,
    strategies: StrategyFactory,
    network: Box<dyn Network>,
    seed: u64,
    /// `None` while the process is dead.
    core: Option<Core>,
    process: u64,
    disconnects: u64,
    crash: Option<(u64, i64)>,
    /// Market data to feed again to restarted strategies. Collected only if crashes are injected.
    history: Option<Vec<Record>>,
    schedule: Schedule,
    now: TsNs,
    curve: EquityCurve,
    alerts: Vec<(TsNs, Venue, String)>,
}

impl Simulation {
    /// Creates the simulation and starts the core.
    pub fn new(setup: Setup) -> Result<Simulation, ConfigError> {
        let Setup { accounts, strategies, network, queue, seed, start, disruptions, gaps } = setup;
        let account = |(config, fees): (EngineConfig, Fees)| {
            let venue = config.venue;
            let account = Account {
                venue: SimVenue::new(venue, fees).with_queue(queue).with_lots(&config.instruments),
                config,
                journal: Vec::new(),
                connected: false,
                connection: 0,
                stream_until: start,
            };
            (venue, account)
        };
        let crashes = disruptions.iter().any(|(_, d)| matches!(d, Disruption::CrashAfter { .. }));
        let mut simulation = Simulation {
            accounts: accounts.into_iter().map(account).collect(),
            strategies,
            network,
            seed,
            core: None,
            process: 0,
            disconnects: 0,
            crash: None,
            history: crashes.then(Vec::new),
            schedule: Schedule::default(),
            now: start,
            curve: EquityCurve::default(),
            alerts: Vec::new(),
        };
        simulation.core = Some(simulation.start_process()?);
        let venues: Vec<_> = simulation.accounts.keys().copied().collect();
        for venue in venues {
            simulation.schedule.push(start, Happening::Disrupted(Disruption::Connect(venue)));
        }
        for (at, disruption) in disruptions {
            simulation.schedule.push(at, Happening::Disrupted(disruption));
        }
        for Gap { stream, from, .. } in gaps {
            if stream.channel == Channel::Quotes {
                // The last quote before the gap was received at `from`. The one after it is at the exchange earlier
                // than it is received, which can be before this.
                if let Some(account) = simulation.accounts.get_mut(&stream.venue) {
                    account.venue.expect_gap(stream.symbol.clone(), from);
                }
                let missing = Happening::QuotesMissing(stream.venue, stream.symbol, from);
                simulation.schedule.push(from.max(start).plus_ns(1), missing);
            }
        }
        Ok(simulation)
    }

    /// Runs through all market data, then handles what is left until `until`. Errors from reading market data
    /// are returned as they are.
    pub fn run<E>(
        &mut self,
        market: impl IntoIterator<Item = Result<Record, E>>,
        until: TsNs,
    ) -> Result<(), E> {
        let mut market = market.into_iter();
        let mut unread = market.next().transpose()?;
        loop {
            let mut next = self.next_time();
            while let Some(record) = unread.take() {
                if next.is_some_and(|at| record.ts_recv().plus_ns(-READ_AHEAD_NS) > at) {
                    unread = Some(record);
                    break;
                }
                let moved = self.expect(record);
                next = Some(next.map_or(moved, |at| at.min(moved)));
                unread = market.next().transpose()?;
            }
            match next {
                Some(at) if at <= until => self.step(at),
                _ => return Ok(()),
            }
        }
    }

    /// Schedules a record as two events (moved at the exchange, seen by the core). Returns
    /// the time of the first.
    fn expect(&mut self, record: Record) -> TsNs {
        let seen = record.ts_recv().max(self.now);
        // If the exchange's clock runs ahead and `ts_event` is later than `ts_recv`, use `ts_recv`.
        let moved = record.ts_event().map_or(seen, |at| at.max(self.now).min(seen));
        self.schedule.push(moved, Happening::Moved(record.clone()));
        self.schedule.push(seen, Happening::Seen(record));
        moved
    }

    fn next_time(&self) -> Option<TsNs> {
        let venues = self.accounts.values().filter_map(|a| a.venue.next_deadline());
        let core = self.core.as_ref().and_then(Core::next_deadline);
        venues.chain(self.schedule.next_at()).chain(core).min()
    }

    fn step(&mut self, at: TsNs) {
        let at = at.max(self.now);
        if at.minute() > self.now.minute()
            && let Some(core) = &self.core
        {
            self.curve.push(at.minute(), core.ledger().total_equity());
        }
        self.now = at;
        let due = self.accounts.iter_mut().find(|(_, a)| a.venue.next_deadline().is_some_and(|d| d <= at));
        if let Some((venue, account)) = due {
            let (venue, said) = (*venue, account.venue.on_time(at));
            return self.spread(venue, said);
        }
        match self.schedule.pop(at) {
            Some(what) => self.happen(what),
            None => self.feed(Input::Time),
        }
    }

    fn happen(&mut self, what: Happening) {
        let now = self.now;
        match what {
            Happening::Moved(record) => {
                let venue = record.stream().venue;
                if let Some(account) = self.accounts.get_mut(&venue) {
                    let said = account.venue.market(now, &record);
                    self.spread(venue, said);
                }
            }
            Happening::QuotesMissing(venue, symbol, last) => {
                if let Some(account) = self.accounts.get_mut(&venue) {
                    account.venue.quotes_missing(&symbol, last);
                }
            }
            Happening::Arrived(venue, request) => {
                if let Some(account) = self.accounts.get_mut(&venue) {
                    let said = account.venue.request(now, request);
                    self.spread(venue, said);
                }
            }
            Happening::Heard { venue, event, connection, process } => {
                let current = self.accounts.get(&venue).filter(|a| a.connected).map(|a| a.connection);
                if process == self.process && (connection.is_none() || connection == current) {
                    self.feed(Input::Venue(venue, event));
                }
            }
            Happening::Seen(record) => {
                if let Some(history) = &mut self.history {
                    history.push(record.clone());
                }
                self.feed(Input::Market(record));
            }
            Happening::Disrupted(disruption) => self.disrupt(disruption),
            Happening::Restarted => self.restart(),
        }
    }

    fn disrupt(&mut self, disruption: Disruption) {
        match disruption {
            Disruption::Disconnect(venue) => {
                if let Some(account) = self.accounts.get_mut(&venue).filter(|a| a.connected) {
                    account.connected = false;
                    self.disconnects += 1;
                    self.feed(Input::Venue(venue, VenueEvent::Disconnected));
                }
            }
            Disruption::Connect(venue) => {
                if let Some(account) = self.accounts.get_mut(&venue).filter(|a| !a.connected) {
                    account.connected = true;
                    account.connection += 1;
                    self.feed(Input::Venue(venue, VenueEvent::Connected));
                }
            }
            Disruption::CrashAfter { effects, down_ns } => self.crash = Some((effects, down_ns)),
            Disruption::Operator(venue, command) => self.feed(Input::Operator(venue, command)),
        }
    }

    /// Feeds one input to the core and handles its effects in order.
    fn feed(&mut self, input: Input) {
        let Some(core) = &mut self.core else { return };
        for effect in core.handle(self.now, input) {
            if let Some((left, down_ns)) = &mut self.crash {
                if *left == 0 {
                    let up_at = self.now.plus_ns(*down_ns);
                    (self.core, self.crash) = (None, None);
                    self.process += 1;
                    return self.schedule.push(up_at, Happening::Restarted);
                }
                *left -= 1;
            }
            match effect {
                Effect::Log(venue, line) => {
                    if let Some(account) = self.accounts.get_mut(&venue) {
                        account.journal.push(line);
                    }
                }
                Effect::Send(venue, request) => {
                    for at in self.network.carry(Leg::Request, self.now) {
                        self.schedule.push(at, Happening::Arrived(venue, request.clone()));
                    }
                }
                Effect::Alert(venue, what) => self.alerts.push((self.now, venue, what)),
            }
        }
    }

    /// Puts a message from the exchange on the network.
    fn spread(&mut self, venue: Venue, said: Said) {
        let process = self.process;
        let hear = |event, connection| Happening::Heard { venue, event, connection, process };
        if let Some(answer) = said.answer {
            for at in self.network.carry(Leg::Answer, self.now) {
                self.schedule.push(at, hear(answer.clone(), None));
            }
        }
        let Some(account) = self.accounts.get(&venue).filter(|a| a.connected) else { return };
        let (connection, mut until) = (Some(account.connection), account.stream_until);
        for event in said.stream {
            for at in self.network.carry(Leg::Stream, self.now) {
                until = until.max(at);
                self.schedule.push(until, hear(event.clone(), connection));
            }
        }
        if let Some(account) = self.accounts.get_mut(&venue) {
            account.stream_until = until;
        }
    }

    fn start_process(&self) -> Result<Core, ConfigError> {
        let accounts = self.accounts.values().map(|a| (a.config.clone(), &a.journal[..])).collect();
        // Use a different seed, so that order IDs of the previous process are not reused.
        let ids = OrderIds::seeded(self.seed ^ self.process.rotate_right(8));
        let mut core = Core::restore(accounts, (self.strategies)(), ids)?;
        self.history.iter().flatten().for_each(|record| core.warm_up(record));
        Ok(core)
    }

    fn restart(&mut self) {
        // The configuration was already checked at the first start.
        self.core = self.start_process().ok();
        let connected = self.accounts.iter().filter(|(_, a)| a.connected).map(|(venue, _)| *venue);
        for venue in connected.collect::<Vec<_>>() {
            self.feed(Input::Venue(venue, VenueEvent::Connected));
        }
    }

    // ── Results ───────────────────────────────────────────

    pub fn now(&self) -> TsNs {
        self.now
    }

    /// The core. `None` only while a process killed by [`Disruption::CrashAfter`] has not come back yet.
    pub fn core(&self) -> Option<&Core> {
        self.core.as_ref()
    }

    /// The simulated exchange, which knows the true positions and fills.
    pub fn venue(&self, venue: Venue) -> Option<&SimVenue> {
        self.accounts.get(&venue).map(|a| &a.venue)
    }

    /// The order journal of an exchange.
    pub fn journal(&self, venue: Venue) -> &[LogLine] {
        self.accounts.get(&venue).map_or(&[], |a| &a.journal)
    }

    /// P&L over time after fees, one point per minute.
    pub fn curve(&self) -> &EquityCurve {
        &self.curve
    }

    /// Alerts that the core raised.
    pub fn alerts(&self) -> &[(TsNs, Venue, String)] {
        &self.alerts
    }

    /// Number of restarts.
    pub fn restarts(&self) -> u64 {
        self.process
    }

    /// Number of times a live connection was cut.
    pub fn disconnects(&self) -> u64 {
        self.disconnects
    }

    /// The sha256 of all serialized journals. Any difference in price, quantity or order of
    /// the orders changes it.
    pub fn digest(&self) -> String {
        let mut hasher = Sha256::new();
        for line in self.accounts.values().flat_map(|a| &a.journal) {
            // Journal lines contain only strings and integers, so serialization cannot fail.
            hasher.update(serde_json::to_vec(line).unwrap_or_default());
            hasher.update(b"\n");
        }
        hasher.finalize().iter().map(|byte| format!("{byte:02x}")).collect()
    }
}
