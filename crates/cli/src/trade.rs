//! The trading part of the demo. Runs two example strategies on the day stored by the earlier steps.
//! The market is synthetic, so the size of the P&L means nothing. The point is that the ledger is exact.

use crate::demo::Claim;
use serde::Serialize;
use std::path::Path;
use tp_backtest::*;
use tp_execution::{EngineConfig, Operator};
use tp_limits::BudgetConfig;
use tp_replay::day_events;
use tp_schema::*;
use tp_store::Catalog;
use tp_strategy::Strategy;
use tp_strategy::examples::{MovingAverageCross, Slicer};
use tp_synth::{Rng, default_symbols};

const FEES: Fees = Fees { maker_ppm: 200, taker_ppm: 500 };
const HOUR: i64 = 60 * time::NS_PER_MINUTE;

#[derive(Serialize)]
pub struct AccountReport {
    strategy: StrategyId,
    venue: Venue,
    symbol: Symbol,
    position: Qty,
    fills: u64,
    turnover: Money,
    fees: Money,
    equity: Money,
}

pub struct Traded {
    pub accounts: Vec<AccountReport>,
    pub claims: Vec<Claim>,
}

fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// In units of 0.001.
fn milli(n: i64) -> Qty {
    Fixed(n * Qty::ONE / 1_000)
}

/// The exchange's rules for a symbol, made from the demo's symbol definition.
pub fn engine_config(venue: Venue) -> EngineConfig {
    let specs = default_symbols().into_iter().filter(|spec| spec.venue == venue);
    let instrument = |spec: tp_synth::SymbolSpec| Instrument {
        venue,
        symbol: spec.symbol,
        tick: spec.tick,
        lot: milli(1),
        min_notional: Money::of(Fixed(5 * Price::ONE), Fixed(Qty::ONE)),
    };
    let budget = BudgetConfig { official_limit: Some(1_200), window_ns: time::NS_PER_MINUTE };
    EngineConfig::new(venue, specs.map(instrument).collect(), budget)
}

/// Two strategies share one Binance account. Checks that their shares do not mix.
fn strategies(day: UtcDay) -> Vec<Box<dyn Strategy>> {
    let mut slicer =
        Slicer::new("slicer", Venue::BinanceUsdm, "BTCUSDT", day.start().plus_ns(HOUR), milli(20), 20);
    (slicer.every_ns, slicer.patience_ns) = (HOUR, HOUR / 2);
    let cross = |id, venue, symbol| MovingAverageCross::new(id, venue, symbol, 10, 30, milli(50));
    vec![
        Box::new(slicer),
        Box::new(cross("cross_binance", Venue::BinanceUsdm, "BTCUSDT")),
        Box::new(cross("cross_okx", Venue::Okx, "BTC-USDT-SWAP")),
    ]
}

fn simulate(
    store: &Path,
    day: UtcDay,
    seed: u64,
    network: Box<dyn Network>,
    disruptions: Vec<(TsNs, Disruption)>,
) -> Result<Simulation, String> {
    let catalog = Catalog::new(store);
    let mut gaps = Vec::new();
    for venue in Venue::ALL {
        gaps.extend(catalog.gaps(venue, day).map_err(text)?.ok_or("the day is not closed")?);
    }
    let mut simulation = Simulation::new(Setup {
        accounts: Venue::ALL.map(|venue| (engine_config(venue), FEES)).into(),
        strategies: Box::new(move || strategies(day)),
        network,
        queue: QueueAssumption::default(),
        seed,
        start: day.start(),
        disruptions,
        gaps,
    })
    .map_err(text)?;
    let events = day_events(&catalog, &Venue::ALL, day).map_err(text)?;
    simulation.run(events.map(|e| e.map(|e| e.record)), day.end().plus_s(120)).map_err(text)?;
    Ok(simulation)
}

const LATENCY: FixedLatency =
    FixedLatency { request_ns: 2 * time::NS_PER_MS, answer_ns: 2 * time::NS_PER_MS };

/// Disconnects each exchange 12 times and crashes 12 times during the day. The network is healthy from 23:30, and the
/// operator halts at 23:50.
fn bad_day(day: UtcDay, seed: u64) -> (Box<dyn Network>, Vec<(TsNs, Disruption)>) {
    let mut rng = Rng::new(seed);
    let mut disruptions = Vec::new();
    for nth in 0..12 {
        let from = day.start().plus_ns(HOUR + nth * 105 * time::NS_PER_MINUTE);
        for venue in Venue::ALL {
            let at = from.plus_s(rng.between(0, 3_000));
            let back = at.plus_ms(rng.between(50, 90_000));
            disruptions.extend([(at, Disruption::Disconnect(venue)), (back, Disruption::Connect(venue))]);
        }
        let crash = Disruption::CrashAfter {
            effects: rng.between(0, 9) as u64,
            down_ns: rng.between(500, 60_000) * time::NS_PER_MS,
        };
        disruptions.push((from.plus_s(rng.between(0, 3_000)), crash));
    }
    let halt_at = day.end().plus_s(-600);
    disruptions.extend(Venue::ALL.map(|venue| (halt_at, Disruption::Operator(venue, Operator::Halt))));
    let network = FaultyNetwork {
        random: Box::new(move || rng.next_u64()),
        lose_one_in: 6,
        late_one_in: 10,
        heals_at: day.end().plus_s(-1_800),
    };
    (Box::new(network), disruptions)
}

struct Graded {
    digest: String,
    audits: Vec<Audit>,
    restarts: u64,
    disconnects: u64,
    accounts: Vec<AccountReport>,
}

fn grade(simulation: &Simulation) -> Graded {
    let ledger = simulation.core().map(tp_runtime::Core::ledger);
    let accounts = ledger.into_iter().flat_map(|ledger| {
        ledger.accounts().map(|((strategy, venue, symbol), account)| AccountReport {
            strategy: strategy.clone(),
            venue: *venue,
            symbol: symbol.clone(),
            position: account.position,
            fills: account.fills,
            turnover: account.turnover,
            fees: account.fees,
            equity: ledger.equity(strategy),
        })
    });
    Graded {
        digest: simulation.digest(),
        audits: Venue::ALL.map(|venue| simulation.audit(venue)).into(),
        restarts: simulation.restarts(),
        disconnects: simulation.disconnects(),
        accounts: accounts.collect(),
    }
}

pub fn run(store: &Path, day: UtcDay, seed: u64) -> Result<Traded, String> {
    let clean = || simulate(store, day, seed, Box::new(LATENCY), halt_at_the_end(day)).map(|s| grade(&s));
    let broken = || {
        let (network, disruptions) = bad_day(day, seed);
        simulate(store, day, seed, network, disruptions).map(|s| grade(&s))
    };
    let (first, second, broken) = std::thread::scope(|scope| {
        let (first, second, broken) = (scope.spawn(clean), scope.spawn(clean), scope.spawn(broken));
        let join = |t: std::thread::ScopedJoinHandle<'_, Result<Graded, String>>| {
            t.join().unwrap_or_else(|_| Err("a backtest thread panicked".into()))
        };
        (join(first), join(second), join(broken))
    });
    let (first, second, broken) = (first?, second?, broken?);
    let right = |graded: &Graded| graded.audits.iter().all(|a| a.wrong.is_empty());
    let sum = |graded: &Graded, f: fn(&Audit) -> usize| graded.audits.iter().map(f).sum::<usize>();
    let wrong =
        |graded: &Graded| graded.audits.iter().flat_map(|a| a.wrong.clone()).collect::<Vec<_>>().join(" / ");
    let (orders, fills) = (sum(&first, |a| a.orders), sum(&first, |a| a.fills));
    let claims = vec![
        Claim {
            says: "Running the same day again gives the same order journal, byte for byte".into(),
            holds: orders > 0 && first.digest == second.digest,
            evidence: format!("{orders} orders, {fills} fills, hash {}", &first.digest[..16]),
        },
        Claim {
            says: "Strategy ledgers add up to the exchange account, to the smallest unit".into(),
            holds: fills > 0 && right(&first),
            evidence: if right(&first) {
                "position, cash and fees at both exchanges".into()
            } else {
                wrong(&first)
            },
        },
        Claim {
            says: "Lost responses, disconnects and crashes cause no duplicate orders, and the ledger matches in the end".into(),
            holds: right(&broken)
                && broken.restarts > 0
                && broken.disconnects > 0
                && sum(&broken, |a| a.fills) > 0
                && sum(&broken, |a| a.not_placed) > 0,
            evidence: if right(&broken) {
                let lost = sum(&broken, |a| a.not_placed);
                format!(
                    "{} orders, {} fills, {lost} never reached the exchange, {} crashes, {} disconnects",
                    sum(&broken, |a| a.orders),
                    sum(&broken, |a| a.fills),
                    broken.restarts,
                    broken.disconnects
                )
            } else {
                wrong(&broken)
            },
        },
    ];
    Ok(Traded { accounts: first.accounts, claims })
}

fn halt_at_the_end(day: UtcDay) -> Vec<(TsNs, Disruption)> {
    let at = day.end().plus_s(-60);
    Venue::ALL.map(|venue| (at, Disruption::Operator(venue, Operator::Halt))).into()
}

pub fn print(accounts: &[AccountReport]) {
    say!("Ledger per strategy (example strategies on synthetic data, the P&L itself means nothing)");
    for a in accounts {
        say!(
            "  {:<14} {:<13} position {:>6}, fills {:>3}, turnover {:>9.0}, fees {:>7.2}, P&L {:>8.2}",
            a.strategy.to_string(),
            a.symbol.to_string(),
            a.position.to_string(),
            a.fills,
            a.turnover.as_f64(),
            a.fees.as_f64(),
            a.equity.as_f64()
        );
    }
}
