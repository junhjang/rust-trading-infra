use crate::{Fees, Network, QueueAssumption, Setup, SimVenue, Simulation, StrategyFactory};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use tp_execution::{ConfigError, EngineConfig, LogLine};
use tp_portfolio::{DailyPnl, RoundTrip, round_trips};
use tp_replay::symbol_events;
use tp_schema::*;
use tp_store::{Catalog, StoreError};

/// What strategies did on one stored day.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DayResult {
    pub day: UtcDay,
    #[serde(flatten)]
    pub pnl: DailyPnl,
    pub fees: Money,
    /// Funding paid, negative if received. It is part of the P&L, and not of `trips`.
    #[serde(default)]
    pub funding: Money,
    /// How often a position was held at a funding time and nothing was charged, because the rate or the mark price is
    /// not stored.
    #[serde(default)]
    pub uncharged: u64,
    /// Symbols that were traded although the day has no funding rate of them at all. Right for a spot symbol, but a
    /// perpetual has no funding in its P&L then.
    #[serde(default)]
    pub without_rates: Vec<Symbol>,
    pub turnover: Money,
    /// Positions that were opened and closed again.
    pub trips: Vec<RoundTrip>,
    pub refused: RefusedOrders,
    /// Hash of the order journal.
    pub digest: String,
}

/// Orders that the order engine did not send because they break the rules of the symbol. If there are any, the
/// strategy did not do what it wanted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefusedOrders {
    pub off_tick: u64,
    pub off_lot: u64,
    pub too_small: u64,
}

impl RefusedOrders {
    fn count(journal: &[LogLine]) -> Self {
        let mut refused = RefusedOrders::default();
        for line in journal {
            match line {
                LogLine::Refused { why: Refusal::OffTick, .. } => refused.off_tick += 1,
                LogLine::Refused { why: Refusal::OffLot, .. } => refused.off_lot += 1,
                LogLine::Refused { why: Refusal::TooSmall, .. } => refused.too_small += 1,
                _ => {}
            }
        }
        refused
    }
}

/// Why a day could not be run.
#[derive(Debug)]
pub enum BacktestError {
    NotClosed(Venue, UtcDay),
    Store(StoreError),
    Config(ConfigError),
}

impl fmt::Display for BacktestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BacktestError::NotClosed(venue, day) => write!(f, "{venue} {day} is not in the store"),
            BacktestError::Store(e) => write!(f, "{e}"),
            BacktestError::Config(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for BacktestError {}

impl From<StoreError> for BacktestError {
    fn from(error: StoreError) -> Self {
        BacktestError::Store(error)
    }
}

/// Runs strategies on one stored day of one exchange. They start without a position, so the payment at 00:00 is never
/// charged. One that is still open at the end of the day is valued at the mid price.
pub fn backtest_day(
    catalog: &Catalog,
    account: (EngineConfig, Fees),
    network: Box<dyn Network>,
    queue: QueueAssumption,
    strategies: StrategyFactory,
    day: UtcDay,
) -> Result<DayResult, BacktestError> {
    let venue = account.0.venue;
    let symbols: Vec<Symbol> = account.0.instruments.iter().map(|i| i.symbol.clone()).collect();
    let gaps = catalog.gaps(venue, day)?.ok_or(BacktestError::NotClosed(venue, day))?;
    let setup = Setup {
        accounts: vec![account],
        strategies,
        network,
        queue,
        seed: day.0 as u64,
        start: day.start(),
        disruptions: Vec::new(),
        gaps,
    };
    let mut simulation = Simulation::new(setup).map_err(BacktestError::Config)?;
    let events = symbol_events(catalog, &[venue], day, &|symbol| symbols.contains(symbol))?;
    let market = events.map(|event| event.map(|e| e.record));
    // When funding was due: what the stream said, and what the exchange listed afterwards.
    let mut due: BTreeMap<Symbol, BTreeSet<TsNs>> = BTreeMap::new();
    for symbol in &symbols {
        for row in catalog.rows::<Settlement>(venue, day, symbol)? {
            due.entry(symbol.clone()).or_default().insert(row?.funding_time);
        }
    }
    let note = |record: &Result<Record, _>| {
        if let Ok(Record::Mark(Mark { symbol, funding_rate: Some(_), funding_time: Some(time), .. })) = record
            && !due.get(symbol).is_some_and(|times| times.contains(time))
        {
            due.entry(symbol.clone()).or_default().insert(*time);
        }
    };
    simulation.run(market.inspect(note), day.end())?;

    let mut result = DayResult {
        day,
        pnl: DailyPnl::default(),
        fees: Money::ZERO,
        funding: Money::ZERO,
        uncharged: 0,
        without_rates: Vec::new(),
        turnover: Money::ZERO,
        trips: Vec::new(),
        refused: RefusedOrders::count(simulation.journal(venue)),
        digest: simulation.digest(),
    };
    let mut curve = simulation.curve().clone();
    if let Some(ledger) = simulation.core().map(tp_runtime::Core::ledger) {
        curve.push(day.end(), ledger.total_equity());
        for (key, account) in ledger.accounts() {
            result.fees += account.fees;
            result.funding += account.funding;
            result.turnover += account.turnover;
            result.trips.extend(round_trips(ledger.fills(key)));
        }
        let charged = simulation.venue(venue).map(SimVenue::fundings).unwrap_or_default();
        for symbol in &symbols {
            let keys = ledger.accounts().map(|(key, _)| key).filter(|key| key.2 == *symbol);
            let fills: Vec<&Fill> = keys.flat_map(|key| ledger.fills(key)).collect();
            let held = |time: TsNs| -> i64 {
                fills.iter().filter(|f| f.ts_event < time).map(|f| f.signed_qty().0).sum()
            };
            let is_charged = |time: TsNs| {
                let at_once = time..time.plus_s(60);
                charged.iter().any(|f| f.symbol == *symbol && at_once.contains(&f.ts_event))
            };
            match due.get(symbol) {
                Some(times) => {
                    let times = times.iter().filter(|time| **time < day.end());
                    result.uncharged += times.filter(|t| held(**t) != 0 && !is_charged(**t)).count() as u64;
                }
                None if fills.is_empty() => {}
                None => result.without_rates.push(symbol.clone()),
            }
        }
    }
    result.pnl = DailyPnl::of(&curve);
    result.trips.sort_by_key(|trip| (trip.closed, trip.opened));
    Ok(result)
}
