//! How fast a day is stored, read and used in a backtest, and how much memory each of them takes.
//!
//! Run it with `cargo run --release -p tp-cli --example throughput`. It makes synthetic days of raw Binance messages
//! in a temporary directory and takes about two minutes. For another load, pass the number of symbols and of hours, such as `-- 100 24`.
//!
//! Each step is a process of its own, so that its memory can be told apart. The memory is what `ps` reports,
//! looked at every 20 ms.

use std::error::Error;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tp_backtest::{Fees, FixedLatency, QueueAssumption, backtest_day};
use tp_collector::{Clock, Hooks, Session, SessionConfig, run};
use tp_execution::EngineConfig;
use tp_journal::{JournalConfig, JournalWriter};
use tp_limits::BudgetConfig;
use tp_normalize::codec_for;
use tp_replay::{day_events, symbol_events};
use tp_schema::*;
use tp_store::{Catalog, CloseOutcome, CloseRequest, close_day};
use tp_strategy::Strategy;
use tp_strategy::examples::MovingAverageCross;
use tp_synth::{Market, SimClock, SimExchange, SymbolSpec, default_symbols};

type Outcome<T> = Result<T, Box<dyn Error>>;

const VENUE: Venue = Venue::BinanceUsdm;
const ENDPOINT: &str = "binance_usdm_ws";
/// Symbols and hours. Compared with the first one, the second is a longer day and the third has more symbols.
const LOADS: [(usize, i64); 3] = [(20, 12), (20, 24), (40, 12)];
/// Milliseconds between two quotes and between two trades of a symbol, on average.
const GAPS: (i64, i64) = (200, 800);

const DAY: UtcDay = TsNs::from_s(1_767_571_200).day();

fn specs(symbols: usize) -> Vec<SymbolSpec> {
    let base = default_symbols().remove(0);
    let named = |i| SymbolSpec {
        symbol: format!("C{i:03}USDT").as_str().into(),
        quote_gap_ms: GAPS.0,
        trade_gap_ms: GAPS.1,
        ..base.clone()
    };
    (0..symbols).map(named).collect()
}

/// Receives a day from a simulated exchange and writes the raw messages, as the collector does.
fn make(root: &Path, symbols: usize, hours: i64) -> Outcome<()> {
    let specs = specs(symbols);
    let (from, to) = (DAY.start(), DAY.start().plus_s(hours * 3_600));
    let clock = SimClock::starting_at(from);
    let market = Arc::new(Market::generate(1, VENUE, &specs, from, to));
    let mut exchange = SimExchange::new(market, clock.clone(), vec![]);
    let channels = [Channel::Trades, Channel::Quotes];
    let streams = specs.iter().flat_map(|s| channels.map(|c| StreamKey::new(VENUE, c, s.symbol.clone())));
    let mut session = Session::new(codec_for(VENUE), streams.collect(), SessionConfig::default());
    let mut journal = JournalWriter::new(&root.join("journal"), ENDPOINT, JournalConfig::default());
    let done = || clock.now() >= to;
    run(&mut session, &clock, &mut exchange, |entry| journal.append(&entry), &Hooks::alone(&done))?;
    journal.seal_day()?;
    Ok(())
}

/// Raw messages to Parquet. Returns the records and the seconds, like the steps below.
fn store(root: &Path) -> Outcome<(u64, f64)> {
    let started = Instant::now();
    let outcome = close_day(&CloseRequest {
        journal_root: &root.join("journal"),
        store_root: &root.join("store"),
        endpoints: &[ENDPOINT],
        venue: VENUE,
        day: DAY,
        quiet_ns: time::NS_PER_MINUTE,
    })?;
    match outcome {
        CloseOutcome::Closed(report) => Ok((report.stats.records, started.elapsed().as_secs_f64())),
        CloseOutcome::NotReady(why) => Err(why.to_string().into()),
    }
}

/// All symbols as one stream, in order of receive time.
fn read(root: &Path) -> Outcome<(u64, f64)> {
    let started = Instant::now();
    let mut records = 0;
    for event in day_events(&Catalog::new(root.join("store")), &[VENUE], DAY)? {
        event?;
        records += 1;
    }
    Ok((records, started.elapsed().as_secs_f64()))
}

/// The moving average example on one symbol, with the order engine and the simulated exchange.
fn backtest(root: &Path) -> Outcome<(u64, f64)> {
    let catalog = Catalog::new(root.join("store"));
    let spec = specs(1).remove(0);
    let records = symbol_events(&catalog, &[VENUE], DAY, &|symbol| *symbol == spec.symbol)?.count();

    let started = Instant::now();
    let lot = Fixed(Qty::ONE / 1_000);
    let rules = Instrument {
        venue: VENUE,
        symbol: spec.symbol.clone(),
        tick: spec.tick,
        lot,
        min_notional: Money::of(Fixed(5 * Price::ONE), Fixed(Qty::ONE)),
    };
    let budget = BudgetConfig { official_limit: Some(1_200), window_ns: time::NS_PER_MINUTE };
    let account = (EngineConfig::new(VENUE, vec![rules], budget), Fees { maker_ppm: 200, taker_ppm: 500 });
    let network = FixedLatency { request_ns: 2 * time::NS_PER_MS, answer_ns: 2 * time::NS_PER_MS };
    let strategies = Box::new(move || -> Vec<Box<dyn Strategy>> {
        vec![Box::new(MovingAverageCross::new("cross", VENUE, spec.symbol.as_str(), 5, 20, lot))]
    });
    let queue = QueueAssumption::default();
    let result = backtest_day(&catalog, account, Box::new(network), queue, strategies, DAY)?;
    if result.trips.is_empty() {
        return Err("the strategy did not trade".into());
    }
    Ok((records as u64, started.elapsed().as_secs_f64()))
}

/// Resident memory of a process in bytes.
fn memory_of(process: u32) -> Option<u64> {
    let output = Command::new("ps").args(["-o", "rss=", "-p", &process.to_string()]).output().ok()?;
    let kib: u64 = String::from_utf8(output.stdout).ok()?.trim().parse().ok()?;
    Some(kib * 1_024)
}

/// Runs one step in a process of its own. Returns the records, the seconds and the highest memory use.
fn measured(step: &str, root: &Path, symbols: usize, hours: i64) -> Outcome<(u64, f64, u64)> {
    let mut child = Command::new(std::env::current_exe()?)
        .arg(step)
        .arg(root)
        .args([symbols.to_string(), hours.to_string()])
        .stdout(Stdio::piped())
        .spawn()?;
    let mut peak = 0;
    while child.try_wait()?.is_none() {
        peak = peak.max(memory_of(child.id()).unwrap_or(0));
        std::thread::sleep(Duration::from_millis(20));
    }
    let output = child.wait_with_output()?;
    let text = String::from_utf8(output.stdout)?;
    match text.split_whitespace().collect::<Vec<_>>()[..] {
        [records, seconds] if output.status.success() => Ok((records.parse()?, seconds.parse()?, peak)),
        _ => Err(format!("the step {step} failed").into()),
    }
}

/// The other end of [`measured`].
fn step(name: &str, root: &Path, symbols: usize, hours: i64) -> Outcome<()> {
    let (records, seconds) = match name {
        "make" => make(root, symbols, hours).map(|()| (0, 0.0)),
        "store" => store(root),
        "read" => read(root),
        "backtest" => backtest(root),
        _ => Err("no such step".into()),
    }?;
    println!("{records} {seconds}");
    Ok(())
}

fn size_of(folder: &Path) -> Outcome<u64> {
    let mut size = 0;
    for entry in std::fs::read_dir(folder)? {
        let entry = entry?;
        size += if entry.file_type()?.is_dir() { size_of(&entry.path())? } else { entry.metadata()?.len() };
    }
    Ok(size)
}

fn main() -> Outcome<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let loads = match args[..] {
        [] => LOADS.to_vec(),
        [symbols, hours] => vec![(symbols.parse()?, hours.parse()?)],
        [name, root, symbols, hours] => return step(name, Path::new(root), symbols.parse()?, hours.parse()?),
        _ => return Err("pass the number of symbols and of hours, or nothing".into()),
    };
    if loads.iter().any(|(symbols, hours)| !(1..=1_000).contains(symbols) || !(1..=24).contains(hours)) {
        return Err("1 to 1000 symbols and 1 to 24 hours".into());
    }

    const MB: f64 = 1e6;
    println!("symbols  hours  step        records  seconds  records/s  peak MB");
    for (symbols, hours) in loads {
        let folder = std::env::temp_dir().join(format!("tp-throughput-{}", std::process::id()));
        std::fs::create_dir_all(&folder)?;
        let steps = || -> Outcome<()> {
            measured("make", &folder, symbols, hours)?;
            for step in ["store", "read", "backtest"] {
                let (records, seconds, peak) = measured(step, &folder, symbols, hours)?;
                let (rate, peak) = (records as f64 / seconds / 1e3, peak as f64 / MB);
                println!(
                    "{symbols:>7}  {hours:>5}  {step:<8}  {records:>9}  {seconds:>7.1}  {rate:>8.0}k  {peak:>7.0}"
                );
            }
            let raw = size_of(&folder.join("journal"))? as f64 / MB;
            let parquet = size_of(&folder.join("store/normalized"))? as f64 / MB;
            println!("{:>14}  raw messages {raw:.0} MB, Parquet {parquet:.0} MB", "");
            Ok(())
        };
        let done = steps();
        std::fs::remove_dir_all(&folder)?;
        done?;
    }
    Ok(())
}
