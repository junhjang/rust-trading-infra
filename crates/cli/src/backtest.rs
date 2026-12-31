//! `tp backtest`: runs a strategy with several settings on stored days.
//!
//! Each setting and day is one run. Finished runs are kept in a file, so an interrupted backtest goes on where
//! it stopped.

use crate::strategies::{Settings, Strategies, StrategyConfig};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use tp_backtest::{DayResult, Fees, FixedLatency, QueueAssumption, RefusedOrders, backtest_day};
use tp_execution::EngineConfig;
use tp_limits::BudgetConfig;
use tp_normalize::codec_for;
use tp_portfolio::{DailyPnl, Performance};
use tp_schema::*;
use tp_store::{Catalog, Dataset};

/// Changes when a run gives other results or more of them, so that results of an older version are not used.
const RESULT_FORM: u32 = 3;

fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Directory with the stored days. Relative paths start at the directory of the configuration file.
    root: PathBuf,
    from: UtcDay,
    to: UtcDay,
    pub instrument: InstrumentConfig,
    pub strategy: StrategyConfig,
}

/// Rules and costs of the exchange.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InstrumentConfig {
    pub venue: Venue,
    pub symbol: Symbol,
    /// If `tick`, `lot` or `min_notional` is left out, the one that the store has for each day is used.
    tick: Option<String>,
    lot: Option<String>,
    min_notional: Option<Money>,
    maker_ppm: i64,
    taker_ppm: i64,
    order_limit_per_minute: u32,
    latency_ms: LatencyMs,
    /// The default is not written, so that it is no part of the key of a result.
    #[serde(default, skip_serializing_if = "is_default")]
    queue: QueueAssumption,
}

fn is_default(queue: &QueueAssumption) -> bool {
    *queue == QueueAssumption::default()
}

/// Delay of a request to the exchange, and of its answer.
#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(untagged, deny_unknown_fields, expecting = "expected milliseconds, or { order = 1, ack = 2 }")]
enum LatencyMs {
    Same(u32),
    Each { order: u32, ack: u32 },
}

impl From<LatencyMs> for FixedLatency {
    fn from(ms: LatencyMs) -> FixedLatency {
        let (order, ack) = match ms {
            LatencyMs::Same(ms) => (ms, ms),
            LatencyMs::Each { order, ack } => (order, ack),
        };
        let ns = |ms| i64::from(ms) * time::NS_PER_MS;
        FixedLatency { request_ns: ns(order), answer_ns: ns(ack) }
    }
}

/// One line of the results file.
#[derive(Serialize, Deserialize)]
struct Finished {
    /// Hash of everything that decides the result, except the code.
    key: String,
    settings: Settings,
    #[serde(flatten)]
    result: DayResult,
}

struct Job {
    key: String,
    settings: Settings,
    day: UtcDay,
    instrument: Instrument,
}

impl Config {
    pub fn load(path: &Path) -> Result<Config, String> {
        let wrong = |e: String| format!("{}: {e}", path.display());
        let mut config: Config = toml::from_str(&std::fs::read_to_string(path).map_err(|e| wrong(text(e)))?)
            .map_err(|e| wrong(text(e)))?;
        config.root = path.parent().unwrap_or(Path::new("")).join(&config.root);
        if config.from > config.to {
            return Err(wrong(format!("{} is after {}", config.from, config.to)));
        }
        Ok(config)
    }

    /// The combinations of settings that the strategy does not leave out, and the names of those with several values.
    pub fn settings(&self, strategies: &Strategies) -> Result<(Vec<Settings>, Vec<String>), String> {
        let (all, names) = self.strategy.combinations()?;
        let traded = (self.instrument.venue, &self.instrument.symbol);
        let mut kept = Vec::new();
        for settings in all {
            if strategies.make(&self.strategy.name, traded, &settings)?.is_some() {
                kept.push(settings);
            }
        }
        if kept.is_empty() {
            return Err(format!("{} leaves out every combination of these settings", self.strategy.name));
        }
        Ok((kept, names))
    }

    /// The rules of the symbol on a day. Those in the configuration win over those in the store.
    fn rules(&self, catalog: &Catalog, day: UtcDay) -> Result<Instrument, String> {
        let InstrumentConfig { venue, symbol, tick, lot, min_notional, .. } = &self.instrument;
        let known = catalog.instrument(*venue, symbol, day).map_err(text)?.map(|i| i.rules());
        let missing = |name: &str| {
            format!(
                "{venue} {symbol} {day}: {name} is not known. Set {name} in the configuration file, or use days \
                 collected by `tp run`, which stores it"
            )
        };
        let known = |name: &str| known.as_ref().ok_or_else(|| missing(name));
        Ok(Instrument {
            venue: *venue,
            symbol: symbol.clone(),
            tick: match tick {
                Some(tick) => Price::parse(tick).map_err(|e| format!("tick: {e}"))?,
                None => known("tick")?.tick,
            },
            lot: match lot {
                Some(lot) => Qty::parse(lot).map_err(|e| format!("lot: {e}"))?,
                None => known("lot")?.lot,
            },
            min_notional: match min_notional {
                Some(min_notional) => *min_notional,
                None => known("min_notional")?.min_notional,
            },
        })
    }

    /// Every setting on every day.
    fn jobs(&self, catalog: &Catalog, all: &[Settings]) -> Result<Vec<Job>, String> {
        let mut jobs = Vec::new();
        for day in (self.from.0..=self.to.0).map(UtcDay) {
            let venue = self.instrument.venue;
            let manifest = catalog.manifest(Dataset::Market, venue, day).map_err(text)?;
            let files = manifest.ok_or_else(|| format!("{venue} {day} is not in the store"))?.files;
            let symbol = &self.instrument.symbol;
            if !files.iter().any(|f| f.symbol.as_ref() == Some(symbol)) {
                return Err(format!("{venue} {day} is in the store, but without {symbol}"));
            }
            let funding = catalog.manifest(Dataset::Funding, venue, day).map_err(text)?;
            let files = files.iter().chain(funding.iter().flat_map(|m| &m.files));
            let data: Vec<&str> = files.map(|f| f.sha256.as_str()).collect();
            let rules = self.rules(catalog, day)?;
            for settings in all {
                let strategy = (&self.strategy.name, settings);
                let decides = (RESULT_FORM, &self.instrument, &rules, strategy, day, &data);
                let key = tp_journal::sha256_hex(&serde_json::to_vec(&decides).map_err(text)?);
                jobs.push(Job { key, settings: settings.clone(), day, instrument: rules.clone() });
            }
        }
        Ok(jobs)
    }

    fn run(&self, catalog: &Catalog, job: &Job, strategies: &Strategies) -> Result<DayResult, String> {
        let InstrumentConfig { venue, maker_ppm, taker_ppm, latency_ms, queue, .. } = self.instrument;
        let budget = BudgetConfig {
            official_limit: Some(self.instrument.order_limit_per_minute),
            window_ns: time::NS_PER_MINUTE,
        };
        let account =
            (EngineConfig::new(venue, vec![job.instrument.clone()], budget), Fees { maker_ppm, taker_ppm });
        let network = Box::new(FixedLatency::from(latency_ms));
        let (strategies, name) = (strategies.clone(), self.strategy.name.clone());
        let (symbol, settings) = (job.instrument.symbol.clone(), job.settings.clone());
        // It was made with the same settings before, to see whether it leaves them out.
        let make =
            move || strategies.make(&name, (venue, &symbol), &settings).ok().flatten().into_iter().collect();
        backtest_day(catalog, account, network, queue, Box::new(make), job.day).map_err(text)
    }
}

pub fn run(config: &Path, out: &Path, strategies: &Strategies) -> Result<bool, String> {
    let config = Config::load(config)?;
    let catalog = Catalog::new(config.root.join("store"));
    let (settings, names) = config.settings(strategies)?;
    let jobs = config.jobs(&catalog, &settings)?;
    let mut finished = read_results(out)?;
    let open: Vec<&Job> = jobs.iter().filter(|job| !finished.contains_key(&job.key)).collect();
    let InstrumentConfig { venue, symbol, queue, .. } = &config.instrument;
    let assumed = if is_default(queue) { String::new() } else { format!(", queue {queue}") };
    say!("{venue} {symbol}, {} – {}: {} settings{assumed}", config.from, config.to, settings.len());
    say!("{} runs, {} of them already in {}", jobs.len(), jobs.len() - open.len(), out.display());

    if let Some(directory) = out.parent() {
        std::fs::create_dir_all(directory).map_err(text)?;
    }
    let mut file = OpenOptions::new().create(true).append(true).open(out).map_err(text)?;
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let (sender, results) = channel();
        for _ in 0..std::thread::available_parallelism().map_or(1, usize::from).min(open.len()) {
            let (sender, catalog, config, open, next) = (sender.clone(), &catalog, &config, &open, &next);
            scope.spawn(move || {
                while let Some(job) = open.get(next.fetch_add(1, Ordering::Relaxed)) {
                    if sender.send((*job, config.run(catalog, job, strategies))).is_err() {
                        return;
                    }
                }
            });
        }
        drop(sender);
        // Returning early drops `results`, and the threads stop after the run they are in.
        for (job, result) in results {
            let one = Finished { key: job.key.clone(), settings: job.settings.clone(), result: result? };
            let mut line = serde_json::to_vec(&one).map_err(text)?;
            line.push(b'\n');
            file.write_all(&line).map_err(text)?;
            finished.insert(one.key, one.result);
        }
        Ok::<(), String>(())
    })?;
    let refused = refused(jobs.iter().filter_map(|job| finished.get(&job.key)));
    let results = || jobs.iter().filter_map(|job| finished.get(&job.key));
    let notes = if codec_for(*venue).is_perpetual(symbol) { uncharged(results(), symbol) } else { vec![] };
    print((&settings, &names), &jobs, &finished, notes.iter().chain(&refused));
    Ok(refused.is_none())
}

/// Results by key. A last line that was cut off is left out, and that run is made again.
fn read_results(path: &Path) -> Result<BTreeMap<String, DayResult>, String> {
    let wrong = |e: String| format!("{}: {e}", path.display());
    let mut bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(e) => return Err(wrong(text(e))),
    };
    let whole = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |at| at + 1);
    if whole < bytes.len() {
        bytes.truncate(whole);
        std::fs::write(path, &bytes).map_err(|e| wrong(text(e)))?;
    }
    let lines = serde_json::Deserializer::from_slice(&bytes).into_iter::<Finished>();
    lines.map(|line| line.map(|one| (one.key, one.result)).map_err(|e| wrong(text(e)))).collect()
}

/// How many orders were not sent because they break the rules of the symbol, and why.
fn refused<'a>(days: impl Iterator<Item = &'a DayResult>) -> Option<String> {
    let days: Vec<&RefusedOrders> = days.map(|day| &day.refused).collect();
    let count = |of: fn(&RefusedOrders) -> u64| days.iter().map(|day| of(day)).sum::<u64>();
    let reasons = [
        (count(|day| day.off_tick), "off the tick size"),
        (count(|day| day.off_lot), "off the lot size"),
        (count(|day| day.too_small), "below the minimum order value"),
    ];
    let found: Vec<_> = reasons.iter().filter(|(n, _)| *n > 0).map(|(n, why)| format!("{n} {why}")).collect();
    (!found.is_empty()).then(|| format!("Orders refused by the order engine: {}", found.join(", ")))
}

/// What is missing from the funding of a perpetual contract.
fn uncharged<'a>(results: impl Iterator<Item = &'a DayResult>, symbol: &Symbol) -> Vec<String> {
    let (mut days, mut unknown, mut runs, mut times) = (BTreeSet::new(), BTreeSet::new(), 0, 0);
    for result in results {
        runs += 1;
        days.insert(result.day);
        times += result.uncharged;
        if result.without_rates.contains(symbol) {
            unknown.insert(result.day);
        }
    }
    let mut notes = Vec::new();
    if let Some(first) = unknown.first() {
        let (n, of) = (unknown.len(), days.len());
        notes.push(format!(
            "No funding rate is stored for {n} of {of} days (the first is {first}), so their P&L is without funding."
        ));
    }
    if times > 0 {
        notes.push(format!(
            "{times} times in all {runs} runs together, a position was held at a funding time and nothing was charged, \
             because the rate or the mark price is not stored."
        ));
    }
    notes
}

/// The middle value, or the mean of the two middle ones.
fn median(values: &mut [Money]) -> f64 {
    values.sort();
    let (below, above) = (values[(values.len() - 1) / 2], values[values.len() / 2]);
    (below + above).as_f64() / 2.0
}

fn print<'a>(
    (settings, names): (&[Settings], &[String]),
    jobs: &[Job],
    finished: &BTreeMap<String, DayResult>,
    notes: impl Iterator<Item = &'a String>,
) {
    // The settings that are not the same for all runs.
    let width =
        |name: &String| settings.iter().map(|s| s[name].len()).max().unwrap_or(0).max(name.len()).max(5);
    let widths: Vec<usize> = names.iter().map(width).collect();
    let row = |values: Vec<&str>, cells: [&str; 7]| {
        let values: String =
            values.iter().zip(&widths).map(|(value, width)| format!("{value:>width$} ")).collect();
        let [trades, won, pnl, funding, per_trade, drawdown, sharpe] = cells;
        let line = format!(
            "{values}{trades:>7} {won:>6} {pnl:>12} {funding:>10} {per_trade:>10} {drawdown:>13} {sharpe:>7}"
        );
        say!("{}", line.trim_end());
    };
    say!("");
    let is_one_day = jobs.iter().all(|job| job.day == jobs[0].day);
    let sharpe_name = if is_one_day { "" } else { "Sharpe" };
    let columns = ["trades", "won", "P&L", "funding", "per trade", "max drawdown", sharpe_name];
    row(names.iter().map(String::as_str).collect(), columns);
    let mut totals = Vec::new();
    for one in settings {
        let of_setting = jobs.iter().filter(|job| job.settings == *one);
        let days: Vec<&DayResult> = of_setting.filter_map(|job| finished.get(&job.key)).collect();
        let all = Performance::of(&days.iter().map(|d| d.pnl).collect::<Vec<DailyPnl>>());
        let trips: Vec<Money> = days.iter().flat_map(|d| &d.trips).map(|trip| trip.pnl).collect();
        let count = trips.len() as f64;
        let won = trips.iter().filter(|pnl| **pnl > Money::ZERO).count() as f64 / count;
        let per_trade = trips.iter().copied().sum::<Money>().as_f64() / count;
        let funding: Money = days.iter().map(|d| d.funding).sum();
        let or_dash = |known: bool, shown: String| if known { shown } else { "-".into() };
        let values = names.iter().map(|name| one[name].as_str()).collect();
        let cells = [
            &trips.len().to_string(),
            &or_dash(!trips.is_empty(), format!("{:.0}%", won * 100.0)),
            &format!("{:.2}", all.pnl.as_f64()),
            // Adding 0 to -0 gives 0.
            &format!("{:.2}", (funding.as_f64() * 100.0).round() / 100.0 + 0.0),
            &or_dash(!trips.is_empty(), format!("{per_trade:.2}")),
            &format!("{:.2}", all.max_drawdown.as_f64()),
            &all.sharpe.map_or(if is_one_day { "" } else { "-" }.into(), |s| format!("{s:.2}")),
        ];
        row(values, cells.map(String::as_str));
        totals.push(all.pnl);
    }
    say!("");
    say!("P&L is after fees and funding. Funding is what was paid, so a negative number was received.");
    say!("trades, won and per trade count round trips, which are without funding.");
    notes.for_each(|note| say!("{note}"));
    say!("Median P&L of the {} settings: {:.2}", totals.len(), median(&mut totals));
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn config() -> Config {
        Config {
            root: "x".into(),
            from: UtcDay(0),
            to: UtcDay(0),
            instrument: InstrumentConfig {
                venue: Venue::Okx,
                symbol: "X".into(),
                tick: None,
                lot: None,
                min_notional: None,
                maker_ppm: 0,
                taker_ppm: 0,
                order_limit_per_minute: 60,
                latency_ms: LatencyMs::Same(1),
                queue: QueueAssumption::default(),
            },
            strategy: toml::from_str("name = \"moving_averages\"\nfast = [20]\nslow = [10]\nsize = 1")
                .unwrap(),
        }
    }

    #[test]
    fn the_median_of_an_even_number_of_values_is_the_mean_of_the_middle_two() {
        let median = |coins: &[i64]| {
            let one = |n: &i64| Money::of(Fixed(n * Price::ONE), Fixed(Qty::ONE));
            median(&mut coins.iter().map(one).collect::<Vec<_>>())
        };
        assert_eq!(median(&[10, -1, 4, 3]), 3.5);
        assert_eq!(median(&[10, -1, 3]), 3.0);
        assert_eq!(median(&[2]), 2.0);
    }

    /// The key of a result is a hash of these settings.
    #[test]
    fn the_queue_assumption_is_written_only_if_it_is_not_the_default() {
        let written = |queue| {
            let instrument = InstrumentConfig { queue, ..config().instrument };
            serde_json::to_value(instrument).unwrap().get("queue").cloned()
        };
        assert_eq!(written(QueueAssumption::Conservative), None);
        assert_eq!(written(QueueAssumption::ProRata), Some("pro_rata".into()));

        let file = |line: &str| {
            let rest = "venue = \"okx\"\nsymbol = \"X\"\nmaker_ppm = 0\ntaker_ppm = 0\n\
                        order_limit_per_minute = 60\nlatency_ms = 1\n";
            toml::from_str::<InstrumentConfig>(&format!("{rest}{line}")).map(|instrument| instrument.queue)
        };
        assert_eq!(file("").unwrap(), QueueAssumption::Conservative);
        assert_eq!(file("queue = \"optimistic\"").unwrap(), QueueAssumption::Optimistic);
        let why = file("queue = \"first\"").unwrap_err().to_string();
        assert!(why.contains("`conservative`, `pro_rata`, `optimistic`"), "{why}");
    }

    #[test]
    fn rules_come_from_the_store_unless_the_configuration_has_them() {
        let root = tempfile::tempdir().unwrap();
        let catalog = Catalog::new(root.path());
        let snapshot = InstrumentSnapshot {
            ts_recv: UtcDay(1).start(),
            venue: Venue::Okx,
            symbol: "X".into(),
            status: "live".into(),
            tick: Price::parse("0.1").unwrap(),
            lot: Qty::parse("0.01").unwrap(),
            min_notional: None,
            contract_size: None,
        };
        let rows = BTreeMap::from([("X".into(), vec![snapshot])]);
        catalog.commit(Venue::Okx, UtcDay(1), vec![], rows, BTreeMap::new()).unwrap();

        let mut config = config();
        let rules = |config: &Config, day| {
            let rules = config.rules(&catalog, UtcDay(day));
            rules.map(|r| [r.tick.to_string(), r.lot.to_string(), r.min_notional.to_string()])
        };
        assert_eq!(rules(&config, 2).unwrap(), ["0.1", "0.01", "0"]);
        config.instrument.tick = Some("0.5".into());
        assert_eq!(rules(&config, 2).unwrap(), ["0.5", "0.01", "0"]);
        let error = rules(&config, 0).unwrap_err();
        assert!(error.contains("Set lot in the configuration") && error.contains("`tp run`"), "{error}");
        config.instrument.lot = Some("0.02".into());
        config.instrument.min_notional = Some(Money::ZERO);
        assert_eq!(rules(&config, 0).unwrap(), ["0.5", "0.02", "0"]);
    }

    /// One number was the only form before, and results that were made with it stay valid.
    #[test]
    fn the_latency_is_one_number_or_one_for_each_way() {
        #[derive(Deserialize, Serialize)]
        struct File {
            latency_ms: LatencyMs,
        }
        let ways = |text: &str| {
            let FixedLatency { request_ns, answer_ns } =
                toml::from_str::<File>(text).unwrap().latency_ms.into();
            [request_ns / time::NS_PER_MS, answer_ns / time::NS_PER_MS]
        };
        assert_eq!(ways("latency_ms = 20"), [20, 20]);
        assert_eq!(ways("latency_ms = { order = 1, ack = 2 }"), [1, 2]);
        assert_eq!(serde_json::to_string(&LatencyMs::Same(20)).unwrap(), "20");
        for wrong in
            ["latency_ms = -1", "latency_ms = { order = 1 }", "latency_ms = { order = 1, ack = 2, x = 1 }"]
        {
            let why = toml::from_str::<File>(wrong).err().unwrap().to_string();
            assert!(why.contains("{ order = 1, ack = 2 }"), "{why}");
        }
    }
}
