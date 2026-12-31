//! The `tp` command, with room for strategies of your own.
//!
//! A program that calls [`run`] has all commands of `tp`. Strategies that are added to [`Strategies`] can be named in
//! the configuration file of `tp backtest` and `tp paper`. `examples/my_strategy.rs` is such a program.

#[macro_use]
mod say;
mod backtest;
mod book;
mod burst;
mod collect;
mod config;
mod connections;
mod cpus;
mod daemon;
mod dashboard;
mod demo;
mod demo_sources;
mod grade;
mod latency;
mod live;
mod notices;
mod operate;
mod paper;
mod print;
mod push;
mod simulated;
mod sources;
mod sql;
mod stop;
mod strategies;
mod table;
mod trade;
mod watch;

pub use strategies::{Setup, Strategies};

use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;
use tp_collector::{Clock, SystemClock};
use tp_schema::{UtcDay, Venue};

/// Collect, store and backtest market data.
#[derive(Parser)]
#[command(name = "tp", version, max_term_width = 100)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run everything from collection to backtest on a simulated exchange, and verify the results
    Demo {
        /// Directory for the results. Must be empty or from an earlier demo
        #[arg(long, default_value = "demo-out")]
        out: PathBuf,
        /// Another number gives another day
        #[arg(long, default_value_t = 7)]
        seed: u64,
    },
    /// Collect market data continuously, and finish each day once it is over
    Run {
        #[arg(long, default_value = "tp.toml")]
        config: PathBuf,
    },
    /// Show what `tp run` would do, without connecting to an exchange. Sends a test message if alerts are configured
    Check {
        #[arg(long, default_value = "tp.toml")]
        config: PathBuf,
    },
    /// Receive public market data for a while and store it
    Collect {
        /// Confirms that this connects to a real exchange
        #[arg(long, required = true)]
        live: bool,
        #[arg(long, default_value = "binance_usdm", value_parser = venue)]
        venue: Venue,
        /// Symbols as the exchange writes them, separated by commas. BTC perpetual by default
        #[arg(long, value_delimiter = ',')]
        symbol: Vec<String>,
        /// Also receive the order book
        #[arg(long)]
        depth: bool,
        #[arg(long, default_value_t = 60)]
        seconds: u64,
        /// Continues in the same directory if it has an earlier recording
        #[arg(long, default_value = "live-out")]
        out: PathBuf,
    },
    /// Request data of finished days that no exchange streams: stablecoin supply and exchange rates
    Fetch {
        #[arg(long, default_value = "sources.toml")]
        config: PathBuf,
        /// Stop once every day until yesterday is stored
        #[arg(long, conflicts_with = "day")]
        once: bool,
        /// Only this day, YYYY-MM-DD in UTC
        #[arg(long)]
        day: Option<UtcDay>,
        /// Make the day again from the stored answers, without connecting to anything
        #[arg(long, requires = "day")]
        rebuild: bool,
    },
    /// Run a strategy with several settings on stored days
    Backtest {
        #[arg(long, default_value = "backtest.toml")]
        config: PathBuf,
        /// Finished runs. They are not run again
        #[arg(long, default_value = "backtest-results.jsonl")]
        out: PathBuf,
    },
    /// Trade with simulated fills in real time
    Paper {
        /// At least 8
        #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u64).range(8..))]
        seconds: u64,
        /// Directory for the order journal and the recorded inputs. Must not contain an earlier run
        #[arg(long, default_value = "paper-out")]
        out: PathBuf,
        /// Use live market data from OKX instead of synthetic data
        #[arg(long)]
        live: bool,
        /// Trade the strategy of this configuration file of `tp backtest` instead of the example
        #[arg(long)]
        config: Option<PathBuf>,
        /// Keep looking for input this long before the core sleeps, so that it does not have to wake up. Helps only if
        /// it is longer than most pauses in the market data. Takes a whole CPU, and on a busy machine the slowest
        /// orders can take longer. On Linux, use it with --core-cpu
        #[arg(long = "spin-ms", value_name = "SPIN_MS", default_value = "0", value_parser = milliseconds)]
        spin: Duration,
        #[command(flatten)]
        cpus: cpus::Cpus,
    },
    /// Send orders while market data floods the core, and show how long quotes and orders wait
    Burst(burst::Options),
    /// Feed the recorded inputs of `tp paper` to a new core and compare the orders
    Rerun {
        #[arg(long, default_value = "paper-out")]
        out: PathBuf,
    },
    /// Show where the time went in a run of `tp paper`: market data, the core, the order and its answer
    Latency {
        /// Directory with a `latency.jsonl`
        #[arg(long, default_value = "paper-out")]
        out: PathBuf,
        /// Compare with this earlier run. Exits with 1 if something is slower now
        #[arg(long)]
        against: Option<PathBuf>,
        /// How many times as long a p99 has to be to count as slower
        #[arg(long, default_value_t = 2.0, requires = "against")]
        slow_ratio: f64,
    },
    /// Show for each stored day whether its data is complete, and the connections of `tp run` if it is running
    Status(Root),
    /// Show the same in the browser, with the prices and interruptions of each day
    Dashboard {
        #[command(flatten)]
        root: Root,
        /// Only this machine can open it
        #[arg(long, default_value_t = 8080)]
        port: u16,
    },
    /// Rebuild one day from the stored raw messages
    Close {
        #[command(flatten)]
        day: Day,
        /// Close what is there, although the day was cut off. Not while something is still collecting it
        #[arg(long)]
        seal: bool,
    },
    /// Show what interrupted the collection of one day
    Incidents(Day),
    /// Check the sha256 of all stored files
    Verify(Root),
    /// Show the order book of one symbol at one time
    Book {
        #[command(flatten)]
        root: Root,
        #[arg(value_parser = venue)]
        venue: Venue,
        /// As the exchange writes it
        symbol: String,
        /// UTC, such as 2026-01-05T12:00:00.250
        time: String,
        /// How many levels of each side
        #[arg(long, default_value_t = 10)]
        levels: usize,
    },
    /// Print DuckDB views to read the stored days with SQL
    Sql(Root),
}

#[derive(Args)]
struct Root {
    /// Directory made by `demo`, `run`, `collect` or `fetch`
    #[arg(long, default_value = "demo-out")]
    root: PathBuf,
}

#[derive(Args)]
struct Day {
    #[command(flatten)]
    root: Root,
    #[arg(long, value_parser = venue)]
    venue: Venue,
    /// YYYY-MM-DD, in UTC
    #[arg(long)]
    day: UtcDay,
}

fn venue(name: &str) -> Result<Venue, String> {
    let known = || Venue::ALL.map(|v| v.to_string()).join(", ");
    let found = Venue::ALL.into_iter().find(|v| v.to_string() == name);
    found.ok_or_else(|| format!("expected one of: {}", known()))
}

fn milliseconds(text: &str) -> Result<Duration, std::num::ParseIntError> {
    text.parse().map(Duration::from_millis)
}

/// Runs the command that the program was started with, and returns its exit code.
pub fn run(strategies: Strategies) -> ExitCode {
    let result = match Cli::parse().command {
        Command::Demo { out, seed } => demo::run(&out, seed),
        Command::Run { config } => config::Config::load(&config).and_then(|c| daemon::run(&c)),
        Command::Check { config } => config::Config::load(&config).and_then(|c| daemon::check(&c)),
        Command::Collect { venue, mut symbol, depth, seconds, out, live: _ } => {
            if symbol.is_empty() {
                symbol.push(live::default_symbol(venue).into());
            }
            config::check_symbols(venue, &symbol).and_then(|()| {
                let symbols = symbol.iter().map(|s| s.as_str().into()).collect();
                live::run(&out, collect::Source { depth, ..collect::Source::new(venue, symbols) }, seconds)
            })
        }
        Command::Fetch { config, once, day, rebuild } => {
            let days = match day {
                Some(day) if rebuild => sources::Days::Rebuild(day),
                Some(day) => sources::Days::Only(day),
                None if once => sources::Days::Once,
                None => sources::Days::Always,
            };
            sources::Config::load(&config).and_then(|c| sources::run(&c, days))
        }
        Command::Backtest { config, out } => backtest::run(&config, &out, &strategies),
        Command::Paper { seconds, out, live, config, spin, cpus } => {
            paper::run(&out, seconds, live.then(paper::okx), config.as_deref(), &strategies, &cpus, spin)
        }
        Command::Burst(options) => burst::run(&options),
        Command::Rerun { out } => paper::rerun(&out, &strategies),
        Command::Latency { out, against, slow_ratio } => latency::run(&out, against.as_deref(), slow_ratio),
        Command::Status(Root { root }) => operate::status(&root).and_then(|has_days| {
            let is_fine = connections::show(&root, SystemClock.now())?;
            Ok(has_days && is_fine)
        }),
        Command::Dashboard { root: Root { root }, port } => dashboard::run(&root, port),
        Command::Close { day: Day { root, venue, day }, seal } => {
            operate::close(&root.root, venue, day, seal)
        }
        Command::Incidents(Day { root, venue, day }) => operate::incidents(&root.root, venue, day),
        Command::Verify(Root { root }) => operate::verify(&root),
        Command::Book { root: Root { root }, venue, symbol, time, levels } => {
            book::run(&root, venue, &symbol, &time, levels)
        }
        Command::Sql(Root { root }) => sql::run(&root),
    };
    match result {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::from(2)
        }
    }
}
