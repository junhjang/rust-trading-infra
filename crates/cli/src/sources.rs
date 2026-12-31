//! `tp fetch`: requests data of finished days that no exchange streams, such as the supply of stablecoins.
//!
//! It is a process of its own. If a source does not answer, or this process ends, `tp run` does not notice.

use crate::notices::Notices;
use crate::push::AlertConfig;
use crate::stop;
use crate::table;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tp_collector::{BudgetConfig, Clock, Fetcher, Http, SharedBudget, SystemClock};
use tp_schema::{UtcDay, time};
use tp_sources::{ECB, Fetch, FxRates, Outcome, Source, TokenSupply, rebuild, tokens};
use tp_store::{Check, SourceDay};

/// How long it waits before it looks for days that are still missing.
const LOOK_EVERY_NS: i64 = 10 * time::NS_PER_MINUTE;
/// Requests that fail for this long after the day has ended are an alert.
const FAILS_FOR_NS: i64 = 6 * 3_600 * time::NS_PER_S;
/// A source that is not ready for this long is one too. A central bank has holidays.
const WAITS_FOR_NS: i64 = 5 * time::NS_PER_DAY;
/// An address with a key in it does not have to be in the file.
const RPC_VARIABLE: &str = "ETH_RPC_URL";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Can be the same as that of `tp run`. Relative paths start at the directory of the configuration file.
    root: PathBuf,
    sources: Vec<SourceConfig>,
    alerts: Option<AlertConfig>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum SourceConfig {
    TokenSupply {
        tokens: Vec<String>,
        /// The address of an Ethereum node.
        rpc: Option<String>,
        #[serde(default = "one")]
        requests_per_second: u32,
        /// The first day. Without it, the first one is the day before the first start.
        from: Option<UtcDay>,
    },
    FxRates {
        currencies: Vec<String>,
        url: Option<String>,
        from: Option<UtcDay>,
    },
}

fn one() -> u32 {
    1
}

/// One source, and how to reach it.
struct Job {
    source: Box<dyn Source>,
    address: Address,
    budget: SharedBudget,
    from: Option<UtcDay>,
}

#[derive(Clone)]
#[cfg_attr(not(feature = "tls"), allow(dead_code))]
enum Address {
    Rest(String),
    JsonRpc(String),
}

impl Address {
    #[cfg(feature = "tls")]
    fn open(&self) -> Result<Box<dyn Http>, String> {
        Ok(match self {
            Address::Rest(url) => Box::new(tp_collector::HttpClient::new(url)),
            Address::JsonRpc(url) => Box::new(tp_collector::JsonRpcClient::new(url)),
        })
    }

    #[cfg(not(feature = "tls"))]
    fn open(&self) -> Result<Box<dyn Http>, String> {
        Err(crate::collect::NEEDS_TLS.into())
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Config, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let config: Config = toml::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))?;
        Ok(Config { root: path.parent().unwrap_or(Path::new("")).join(&config.root), ..config })
    }

    fn jobs(&self) -> Result<Vec<Job>, String> {
        let mut jobs = Vec::new();
        for source in &self.sources {
            match source {
                SourceConfig::TokenSupply { tokens: names, rpc, requests_per_second, from } => {
                    let variable = || std::env::var(RPC_VARIABLE).ok();
                    let rpc = rpc.clone().or_else(variable).ok_or_else(|| {
                        format!("token_supply needs a node: set `rpc`, or {RPC_VARIABLE} in the environment")
                    })?;
                    let budget = per_second(*requests_per_second);
                    for name in names {
                        let source = TokenSupply::new(name).ok_or_else(|| {
                            let known: Vec<_> = tokens().iter().map(|token| token.name).collect();
                            format!("unknown token {name}, expected one of: {}", known.join(", "))
                        })?;
                        let address = Address::JsonRpc(rpc.clone());
                        jobs.push(Job {
                            source: Box::new(source),
                            address,
                            budget: budget.clone(),
                            from: *from,
                        });
                    }
                }
                SourceConfig::FxRates { currencies, url, from } => {
                    let source = Box::new(FxRates::new(currencies.clone()));
                    let address = Address::Rest(url.clone().unwrap_or_else(|| ECB.into()));
                    jobs.push(Job { source, address, budget: per_second(1), from: *from });
                }
            }
        }
        if jobs.is_empty() { Err("no sources".into()) } else { Ok(jobs) }
    }
}

fn per_second(requests: u32) -> SharedBudget {
    SharedBudget::new(BudgetConfig { official_limit: Some(requests), window_ns: time::NS_PER_S })
}

/// Which days to work on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Days {
    /// Every day once it has ended, until it is stopped.
    Always,
    /// Every day that has ended by now.
    Once,
    Only(UtcDay),
    /// Makes this day again from the stored answers.
    Rebuild(UtcDay),
}

/// Returns whether every day that was wanted is stored and passed its check.
pub fn run(config: &Config, days: Days) -> Result<bool, String> {
    let (journal, store) = (config.root.join("journal"), config.root.join("store"));
    let mut jobs = config.jobs()?;
    if let Days::Rebuild(day) = days {
        let mut all_well = true;
        for job in &jobs {
            let outcome = rebuild(job.source.as_ref(), day, &journal, &store);
            all_well &= is_well(&outcome);
            say!("{} {day}: {}", job.source.id(), describe(&outcome));
        }
        return Ok(all_well);
    }
    let asked = stop::when_asked()?;
    let notices = Notices::open(&config.root.join("sources"))?.sending_to(config.alerts.as_ref())?;
    loop {
        let mut all_well = true;
        for job in &mut jobs {
            all_well &= job.work(&journal, &store, days, &notices, &asked)?;
        }
        notices.flush();
        let next = SystemClock.now().plus_ns(LOOK_EVERY_NS);
        while days == Days::Always && SystemClock.now() < next && !asked() {
            std::thread::sleep(Duration::from_millis(200));
        }
        if days != Days::Always || asked() {
            notices.finish(if asked() { "stopped" } else { "done" });
            return Ok(all_well);
        }
    }
}

impl Job {
    /// Fetches the days that are missing, oldest first.
    fn work(
        &mut self,
        journal: &Path,
        store: &Path,
        days: Days,
        notices: &Notices,
        asked: &dyn Fn() -> bool,
    ) -> Result<bool, String> {
        let mut http = self.address.open()?;
        let key = self.source.id().to_string();
        let mut all_well = true;
        let mut stored = self.stored(store)?;
        for day in self.wanted(&stored, days) {
            if asked() {
                return Ok(false);
            }
            let fetcher = Fetcher { http: http.as_mut(), clock: &SystemClock, budget: &self.budget };
            let outcome =
                Fetch { journal_root: journal, store_root: store, fetcher }.day(self.source.as_ref(), day);
            let late = SystemClock.now().since(day.end());
            let not_stored = match &outcome {
                Ok(Outcome::Stored(new)) => {
                    stored.insert(day, new.check.clone());
                    None
                }
                Ok(Outcome::NotYet(why)) => (late > WAITS_FOR_NS).then(|| format!("{day}: {why}")),
                Err(why) => (late > FAILS_FOR_NS).then(|| format!("{day}: {why}")),
            };
            // One day that is well does not end the alert about another one.
            let problem = not_stored.or_else(|| self.wrong(&stored));
            all_well &= is_well(&outcome);
            match &outcome {
                Err(why) => notices.failed("request", &format!("{key} {day}"), why),
                Ok(Outcome::NotYet(_)) if days == Days::Always => {}
                Ok(_) => notices.say(&format!("{key} {day}: {}", describe(&outcome))),
            }
            notices.check(&key, problem.as_deref());
            // The days after it are not ready either, or fail the same way.
            if !matches!(outcome, Ok(Outcome::Stored(_))) {
                break;
            }
        }
        Ok(all_well)
    }

    fn stored(&self, store: &Path) -> Result<BTreeMap<UtcDay, Check>, String> {
        let id = self.source.id();
        let stored = SourceDay::all(store).map_err(|e| e.to_string())?.into_iter();
        let stored = stored.filter(|d| (d.source.as_str(), d.item.as_str()) == (&id.source, &id.item));
        Ok(stored.map(|d| (d.day, d.check)).collect())
    }

    fn wanted(&self, stored: &BTreeMap<UtcDay, Check>, days: Days) -> Vec<UtcDay> {
        match days {
            Days::Only(day) => vec![day],
            _ => missing_days(self.from, stored, SystemClock.now().day().prev()),
        }
    }

    /// The first stored day that did not pass its check, and why.
    fn wrong(&self, stored: &BTreeMap<UtcDay, Check>) -> Option<String> {
        stored.iter().filter(|(day, _)| Some(**day) >= self.from).find_map(|(day, check)| match check {
            Check::Failed(why) => Some(format!("{day}: {why}")),
            _ => None,
        })
    }
}

/// The days until `last` that are not stored, or did not pass their check.
fn missing_days(from: Option<UtcDay>, stored: &BTreeMap<UtcDay, Check>, last: UtcDay) -> Vec<UtcDay> {
    let first = from.or(stored.keys().next().copied()).unwrap_or(last);
    let is_missing = |day: &UtcDay| stored.get(day).is_none_or(|check| matches!(check, Check::Failed(_)));
    (first.0..=last.0).map(UtcDay).filter(is_missing).collect()
}

fn is_well(outcome: &Result<Outcome, String>) -> bool {
    matches!(outcome, Ok(Outcome::Stored(day)) if !matches!(day.check, Check::Failed(_)))
}

fn describe(outcome: &Result<Outcome, String>) -> String {
    match outcome {
        Ok(Outcome::Stored(day)) => format!("{} rows, {}", rows(day), check(day)),
        Ok(Outcome::NotYet(why)) => format!("not yet, {why}"),
        Err(why) => why.clone(),
    }
}

fn rows(day: &SourceDay) -> String {
    table::count(day.file.as_ref().map_or(0, |file| file.rows))
}

fn check(day: &SourceDay) -> String {
    match &day.check {
        Check::Passed(what) => format!("ok: {what}"),
        Check::Failed(why) => format!("WRONG: {why}"),
        Check::NotPossible(why) => format!("not checked: {why}"),
    }
}

/// The part of `tp status` about these days.
pub fn status(days: &[SourceDay]) {
    let lines: Vec<_> = std::iter::once(COLUMNS.map(String::from)).chain(days.iter().map(cells)).collect();
    table::print(&lines, [true, true, false, true]);
}

pub const COLUMNS: [&str; 4] = ["source", "day", "rows", "check"];

pub fn cells(day: &SourceDay) -> [String; 4] {
    [format!("{} {}", day.source, day.item), day.day.to_string(), rows(day), check(day)]
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn jobs(sources: &str) -> Result<Vec<Job>, String> {
        let config: Config =
            toml::from_str(&format!("root = \"data\"\n{sources}")).map_err(|e| e.to_string())?;
        config.jobs()
    }

    #[test]
    fn each_token_is_a_source_and_they_share_the_limit() {
        let jobs = jobs(
            "[[sources]]\nkind = \"token_supply\"\ntokens = [\"USDT\", \"USDC\"]\nrpc = \"http://node\"\n\
             [[sources]]\nkind = \"fx_rates\"\ncurrencies = [\"KRW\"]\nfrom = \"2026-01-05\"",
        );
        let jobs = jobs.unwrap();
        let ids: Vec<_> = jobs.iter().map(|job| job.source.id().to_string()).collect();
        assert_eq!(ids, ["ethereum USDT", "ethereum USDC", "ecb EUR"]);
        assert_eq!(jobs[2].from, Some(UtcDay(20_458)));
        let now = tp_schema::TsNs(0);
        assert_eq!(jobs[0].budget.acquire(now, 1), tp_collector::Permit::Go);
        assert!(matches!(jobs[1].budget.acquire(now, 1), tp_collector::Permit::WaitUntil(_)));
    }

    #[test]
    fn mistakes_in_the_file_are_named() {
        let supply =
            |more: &str| format!("[[sources]]\nkind = \"token_supply\"\nrpc = \"http://node\"\n{more}");
        for (sources, message) in [
            (supply("tokens = [\"DOGE\"]"), "unknown token DOGE, expected one of: USDT, USDC"),
            (supply("tokens = [\"USDT\"]\nrcp = 1"), "rcp"),
            ("[[sources]]\nkind = \"weather\"".into(), "weather"),
            ("sources = []".into(), "no sources"),
        ] {
            let error = jobs(&sources).err().unwrap();
            assert!(error.contains(message), "{error}");
        }
    }

    #[test]
    fn days_that_were_missed_or_did_not_pass_are_fetched_again() {
        let passed = || Check::Passed(String::new());
        let day = |n| UtcDay(20_458 + n);
        assert_eq!(missing_days(None, &BTreeMap::new(), day(5)), [day(5)]);
        assert_eq!(missing_days(Some(day(3)), &BTreeMap::new(), day(5)), [day(3), day(4), day(5)]);
        let unchecked = Check::NotPossible(String::new());
        let stored = [(day(1), passed()), (day(3), Check::Failed(String::new())), (day(4), unchecked)];
        assert_eq!(missing_days(None, &BTreeMap::from(stored), day(5)), [day(2), day(3), day(5)]);
    }
}
