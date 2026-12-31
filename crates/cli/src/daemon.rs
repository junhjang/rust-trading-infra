//! `tp run`: collects continuously, and finishes each day once it is over.

use crate::collect::{Loud, NEEDS_TLS, News, Source, collect};
use crate::config::{Config, FeedConfig, ReplicaConfig};
use crate::notices::Notices;
use crate::operate::{
    QUIET_NS, alerts, backfill_endpoint, bars_endpoint, endpoints_of, in_one_line, instruments_endpoint,
    ws_endpoints,
};
use crate::stop;
use crate::watch::Watcher;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Mutex, PoisonError, mpsc};
use std::time::Duration;
use tp_collector::{Clock, Fetcher, RENEWED, SystemClock};
use tp_journal::{DayFiles, list_days};
use tp_ops::live::{LiveFile, missing_trades_key};
use tp_ops::{DailyJob, DayStatus, Finished, JobError};
use tp_schema::*;
use tp_store::DayDecision;

/// The collector seals earlier days with its first entry. Give it time for that.
const FIRST_DAILY: Duration = Duration::from_secs(3);
/// How often to look for finished days.
const DAILY_EVERY: Duration = Duration::from_secs(60);
/// Failed work is tried again after a minute, and then after pauses that double up to this. Each time the day is
/// built again, which can take minutes.
const LONGEST_PAUSE: Duration = Duration::from_secs(3_600);
/// Reconnects within this time are normal.
const DOWN_IS_A_PROBLEM_NS: i64 = time::NS_PER_MINUTE;
const PAUSE: Duration = Duration::from_millis(200);
/// Names the daily request for the rules of the symbols in alerts.
const RULES: &str = "instruments";

pub fn run(config: &Config) -> Result<bool, String> {
    let sources: Vec<Source> = config.feeds.iter().map(FeedConfig::source).collect();
    let secure = sources.iter().any(|s| s.websocket.starts_with("wss") || s.rest.starts_with("https"));
    if secure && !cfg!(feature = "tls") {
        return Err(NEEDS_TLS.into());
    }
    let notices = Notices::open(&config.root)?.sending_to(config.alerts.as_ref())?;
    end_unused_alerts(&notices, &sources);
    let asked = stop::when_asked()?;
    let started = SystemClock.now();
    // Since when each connection has been down, and why.
    let down: BTreeMap<_, _> = sources
        .iter()
        .flat_map(Source::connections)
        .map(|c| (c.endpoint, (started, "starting".to_string())))
        .collect();
    let down = Mutex::new(down);
    let tell = |endpoint: &str, news: News| {
        let mut down = down.lock().unwrap_or_else(PoisonError::into_inner);
        match news {
            News::Connected => {
                down.remove(endpoint);
                notices.say(&format!("{endpoint} connected"));
                notices.check(&connection_key(endpoint), None);
            }
            News::Renewed => {
                down.insert(endpoint.into(), (SystemClock.now(), RENEWED.into()));
                notices.say(&format!("{endpoint} {RENEWED}"));
            }
            News::NoSizes(why) => notices.failed("contract sizes", endpoint, why),
            News::NoBook(why) => notices.failed("order book", endpoint, why),
            News::Lost(why) => {
                let since = down.get(endpoint).map_or(SystemClock.now(), |(since, _)| *since);
                down.insert(endpoint.into(), (since, why.into()));
                notices.failed("connection", endpoint, why);
            }
        }
    };
    let journal = &config.root.join("journal");
    let mut watchers = Vec::new();
    let mut inboxes = Vec::new();
    for (feed, source) in config.feeds.iter().zip(&sources) {
        let (watcher, inbox) = Watcher::new(journal, source, feed.daily_requests, started)?;
        watchers.push(watcher);
        inboxes.push(inbox);
    }
    for source in &sources {
        tell_unreadable_seals(&notices, journal, source.venue)?;
    }
    let watchers = &watchers;
    let wire = |endpoint: &str| watchers.iter().find_map(|w| w.wire(endpoint));
    let mut live = LiveFile::new(&config.root, started);
    std::thread::scope(|scope| {
        let collector = scope.spawn(|| collect(journal, &sources, &asked, &tell, &wire));
        for (((feed, source), watcher), inbox) in config.feeds.iter().zip(&sources).zip(watchers).zip(inboxes)
        {
            let notices = &notices;
            let (gaps, missing) = mpsc::channel();
            scope.spawn(move || watcher.run(inbox, notices, &gaps));
            if feed.daily_requests {
                scope.spawn(move || watcher.refill(journal, source, &missing, notices));
            }
            scope.spawn(move || {
                // Raw days become old with the days, so there is nothing new to delete until one was finished.
                let mut look_for_old = true;
                std::thread::sleep(FIRST_DAILY);
                let mut failures = 0;
                loop {
                    let done = daily_work(config, feed, source, notices, &mut look_for_old);
                    failures = if done { 0 } else { failures + 1 };
                    std::thread::sleep(pause_after(failures));
                }
            });
        }
        while !collector.is_finished() {
            let now = SystemClock.now();
            for (endpoint, (since, why)) in &*down.lock().unwrap_or_else(PoisonError::into_inner) {
                if now.since(*since) > DOWN_IS_A_PROBLEM_NS {
                    let problem = format!("not connected since {since}: {why}");
                    notices.check(&connection_key(endpoint), Some(&problem));
                }
            }
            if let Err(e) = live.write(now, || watchers.iter().map(|w| w.status(now)).collect()) {
                notices.failed("write", LiveFile::NAME, &e.to_string());
            }
            notices.flush();
            std::thread::sleep(PAUSE);
        }
        let result = collector.join().unwrap_or_else(|_| Err("the collector panicked".into()));
        if let Err(e) = live.end(SystemClock.now()) {
            notices.failed("write", LiveFile::NAME, &e.to_string());
        }
        let (last, code) = match result {
            Ok(_) => ("stopped. Run the same command again to continue.".to_string(), 0),
            Err(why) => (format!("stopped, because collecting failed: {why}"), 2),
        };
        notices.finish(&last);
        // Daily work may be waiting for an exchange. It can be cut off at any point and is done again next time.
        std::process::exit(code)
    })
}

/// `failures` is how often the daily work failed in a row.
fn pause_after(failures: u32) -> Duration {
    let doubled = 2_u32.saturating_pow(failures.saturating_sub(1));
    DAILY_EVERY.saturating_mul(doubled).min(LONGEST_PAUSE)
}

fn connection_key(endpoint: &str) -> String {
    format!("{endpoint} connection")
}

/// Ends the alerts of an earlier process about connections and exchanges that are no longer configured. Nothing
/// checks those any more.
fn end_unused_alerts(notices: &Notices, sources: &[Source]) {
    let connections = sources.iter().flat_map(Source::connections);
    let mut used: BTreeSet<String> = connections.flat_map(|c| [c.endpoint, c.group.into()]).collect();
    used.extend(sources.iter().map(|s| s.venue.to_string()));
    let streams = sources.iter().flat_map(Source::connections).flat_map(|c| c.streams);
    let books = streams.filter(|stream| stream.channel == Channel::Depth);
    used.extend(books.map(|stream| format!("{} {}", stream.venue, stream.symbol)));
    let checks = [" book", " connection", " streams", " subscription", " daily work", " instruments"];
    for key in notices.open_alerts() {
        let of = checks.iter().find_map(|check| key.strip_suffix(check));
        if of.is_some_and(|of| !used.contains(of)) {
            notices.check(&key, None);
        }
    }
}

/// Names the days whose seal cannot be read. The collector seals them again when it starts and after midnight.
fn tell_unreadable_seals(notices: &Notices, journal: &Path, venue: Venue) -> Result<(), String> {
    for endpoint in ws_endpoints(journal, venue)? {
        for day in list_days(journal, &endpoint).map_err(|e| e.to_string())? {
            let why = DayFiles::new(journal, &endpoint, day).seal().err().map(|e| e.to_string());
            notices.check(&format!("{endpoint} {day} seal"), why.as_deref());
        }
    }
    Ok(())
}

/// Does the daily work of one exchange that is left to do. Old raw days are deleted if `look_for_old` is set or a
/// day was finished. Checking them reads all their files. Returns whether no day is left, except for one that is
/// not over.
fn daily_work(
    config: &Config,
    feed: &FeedConfig,
    source: &Source,
    notices: &Notices,
    look_for_old: &mut bool,
) -> bool {
    let (journal, store) = (config.root.join("journal"), config.root.join("store"));
    let venue = feed.venue;
    let mut work = || -> Result<(), JobError> {
        let list = |why| JobError { step: "list journals", why };
        tell_unreadable_seals(notices, &journal, venue).map_err(list)?;
        let endpoints = ws_endpoints(&journal, venue).map_err(list)?;
        let job = DailyJob {
            journal_root: &journal,
            store_root: &store,
            venue,
            endpoints: &endpoints_of(&endpoints),
            bars_endpoint: &bars_endpoint(venue),
            backfill_endpoint: &backfill_endpoint(venue),
            instruments_endpoint: &instruments_endpoint(venue),
            symbols: &source.symbols,
            quiet_ns: QUIET_NS,
            replica: config.replica.as_ref().map(|r| r.path.as_path()),
            raw_days: config.replica.as_ref().and_then(|r| r.keep_raw_days),
        };
        if !feed.daily_requests {
            tell_work(notices, venue, RULES, Ok(()));
            return finish_days(&job, None, notices, look_for_old);
        }
        let http = source.http().map_err(|why| JobError { step: "connect", why })?;
        let mut http = Loud { http, tell: &|why| notices.failed("request", &venue.to_string(), why) };
        let mut fetcher = Fetcher { http: &mut http, clock: &SystemClock, budget: &source.budget };
        let finished = finish_days(&job, Some(&mut fetcher), notices, look_for_old);
        // The rules of today cannot be requested tomorrow, so a finished day that fails does not hold them up.
        let changed = job.refresh_instruments(SystemClock.now().day(), &mut fetcher);
        for (old, new) in changed.iter().flatten() {
            notices.say(&rule_changes(old, new));
        }
        tell_work(notices, venue, RULES, changed.map(drop));
        finished
    };
    let finished = work();
    let done = finished.is_ok();
    tell_work(notices, venue, "daily work", finished);
    done
}

/// `what` has an alert of its own.
fn tell_work(notices: &Notices, venue: Venue, what: &str, result: Result<(), JobError>) {
    let key = format!("{venue} {what}");
    match result {
        Ok(()) => notices.check(&key, None),
        Err(e) => {
            notices.failed(e.step, &venue.to_string(), &e.why);
            notices.check(&key, Some(&e.to_string()));
        }
    }
}

/// The missed trades of a day can be requested only for a short time, so the later days are worked on even if one
/// fails. Only if it could not be closed do they fail, too, because each goes on from the state of the one before.
/// Returns the first failure and writes down the others.
fn finish_days(
    job: &DailyJob,
    mut fetcher: Option<&mut Fetcher>,
    notices: &Notices,
    look_for_old: &mut bool,
) -> Result<(), JobError> {
    let mut failures = Vec::new();
    for day in job.due()? {
        match job.finish(day, fetcher.as_deref_mut()) {
            Ok(finished) => {
                tell_finished(notices, &finished);
                *look_for_old = true;
            }
            Err(JobError { step, why }) => failures.push(JobError { step, why: format!("{day}: {why}") }),
        }
    }
    // Days that were finished before the replica was set up, while it was gone, or before its disk was replaced.
    let (copied, failed) = job.replicate_finished();
    for DayStatus { venue, day, .. } in &copied {
        notices.say(&format!("{venue} {day} copied to the replica"));
    }
    *look_for_old |= !copied.is_empty();
    failures.extend(failed);
    if *look_for_old {
        match job.delete_old_raw(SystemClock.now().day()) {
            Ok(decisions) => {
                for (endpoint, DayDecision { day, keep, .. }) in decisions {
                    if keep.is_empty() {
                        notices.say(&format!("{endpoint} {day}: raw journal deleted"));
                    } else if let Some(why) = keep.iter().find_map(|reason| reason.problem()) {
                        notices.failed("delete old raw data", &endpoint, &format!("{day} is kept: {why}"));
                    }
                }
                *look_for_old = false;
            }
            Err(e) => failures.push(e),
        }
    }
    let mut failures = failures.into_iter();
    let first = failures.next();
    failures.for_each(|e| notices.failed(e.step, &job.venue.to_string(), &e.why));
    first.map_or(Ok(()), Err)
}

/// Says what differs, such as `binance_usdm BTCUSDT: tick 0.1 -> 0.01`.
fn rule_changes(old: &InstrumentSnapshot, new: &InstrumentSnapshot) -> String {
    let rules = |i: &InstrumentSnapshot| {
        let min_notional = i.min_notional.map_or("none".into(), |n| n.to_string());
        let contract_size = i.contract_size.map_or("none".into(), |n| n.to_string());
        [
            ("status", i.status.clone()),
            ("tick", i.tick.to_string()),
            ("lot", i.lot.to_string()),
            ("min_notional", min_notional),
            ("contract_size", contract_size),
        ]
    };
    let differ = rules(old).into_iter().zip(rules(new)).filter(|(old, new)| old != new);
    let shown: Vec<_> = differ.map(|((name, old), (_, new))| format!("{name} {old} -> {new}")).collect();
    format!("{} {}: {}", new.venue, new.symbol, shown.join(", "))
}

fn tell_finished(notices: &Notices, Finished { status, earlier }: &Finished) {
    let DayStatus { venue, day, .. } = status;
    notices.say(&format!("{venue} {day} finished: {}", in_one_line(status)));
    // Trades that were backfilled now can complete an earlier day, which ends its alert.
    for status in earlier.iter().chain([status]) {
        let problems = alerts(status).join(", ");
        let problem = (!problems.is_empty()).then_some(problems.as_str());
        notices.check(&format!("{venue} {}", status.day), problem);
        if status.missing_trades == status.backfilled_trades {
            notices.check(&missing_trades_key(*venue, status.day), None);
        }
    }
}

/// `tp check`: shows what `tp run` would do, without connecting to an exchange. Sends a test message if alerts are
/// configured.
pub fn check(config: &Config) -> Result<bool, String> {
    say!("Everything goes to {}", config.root.display());
    let probe = config.root.join(".tp-check");
    std::fs::create_dir_all(&config.root)
        .and_then(|()| std::fs::write(&probe, ""))
        .and_then(|()| std::fs::remove_file(&probe))
        .map_err(|e| format!("cannot write to {}: {e}", config.root.display()))?;
    for feed in &config.feeds {
        for connection in feed.source().connections() {
            say!("{} {}", connection.endpoint, connection.url);
            for stream in &connection.streams {
                say!("  {stream}");
            }
        }
        let requests = if feed.daily_requests {
            ["at once, and again after each day", "after each day", "after each day", "once a day"]
        } else {
            ["not requested"; 4]
        };
        let subjects = [
            "missed trades",
            "official bars",
            "settled funding rates of perpetuals",
            "rules of the symbols, such as the tick size",
        ];
        for (what, when) in subjects.into_iter().zip(requests) {
            say!("{} {what}: {when}", feed.venue);
        }
        if feed.depth && feed.venue == Venue::BinanceUsdm {
            say!("{} whole order books: after each new connection", feed.venue);
        }
    }
    if let Some(alerts) = &config.alerts {
        let sent = alerts.open()?(&format!("{} This is a test of tp check", SystemClock.now()));
        sent.map_err(|not| format!("cannot send a test alert: {}", not.why))?;
        say!("Alerts are sent. A test has just arrived at their address");
    }
    match &config.replica {
        None => say!("No replica. Raw journals are kept."),
        Some(ReplicaConfig { path, keep_raw_days }) => {
            let reachable = path.is_dir();
            let state = if reachable { "" } else { " (does not exist)" };
            say!("Finished days are copied to {}{state}", path.display());
            match keep_raw_days {
                Some(days) => say!("Raw journals older than {days} days are deleted once copied"),
                None => say!("Raw journals are kept"),
            }
            return Ok(reachable);
        }
    }
    Ok(true)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use tp_journal::{JournalConfig, JournalWriter};
    use tp_quality::{MinuteVerdict, Shape, ShapeReport};
    use tp_store::{Catalog, Dataset};
    use tp_telemetry::{AlertLine, AlertState};

    fn alerts(root: &Path) -> Vec<(String, AlertState)> {
        let text = std::fs::read_to_string(root.join("alerts.jsonl")).unwrap();
        let lines = text.lines().map(|line| serde_json::from_str::<AlertLine>(line).unwrap());
        lines.map(|line| (line.key, line.state)).collect()
    }

    fn status(day: i32, unexplained: u32) -> DayStatus {
        DayStatus {
            venue: Venue::Okx,
            day: UtcDay(day),
            revision: 1,
            rows: 1,
            unparsed: 0,
            damage: None,
            completeness: None,
            missing_trades: 0,
            backfilled_trades: 0,
            trade_delay: Default::default(),
            minutes: BTreeMap::from([(MinuteVerdict::Unexplained, unexplained)]),
            fundings: BTreeMap::new(),
            funding_gap: None,
            unusable: BTreeMap::new(),
            format: ShapeReport { passed: true, problems: vec![] },
            shape: Shape::default(),
            tables: BTreeMap::new(),
            replicated: false,
        }
    }

    #[test]
    fn the_alert_of_a_day_ends_when_a_later_day_completes_it() {
        let root = tempfile::tempdir().unwrap();
        let notices = Notices::open(root.path()).unwrap();
        tell_finished(&notices, &Finished { status: status(0, 10), earlier: vec![] });
        tell_finished(&notices, &Finished { status: status(1, 0), earlier: vec![status(0, 0)] });
        let key = "okx 1970-01-01".to_string();
        assert_eq!(alerts(root.path()), [(key.clone(), AlertState::Raised), (key, AlertState::Resolved)]);
    }

    /// While the day was collected, the exchange did not have them.
    #[test]
    fn the_alert_for_missing_trades_ends_when_the_daily_job_has_them() {
        let root = tempfile::tempdir().unwrap();
        let notices = Notices::open(root.path()).unwrap();
        let key = missing_trades_key(Venue::Okx, UtcDay(0));
        notices.check(&key, Some("3 trades not received"));
        let finish = |backfilled_trades| {
            let status = DayStatus { missing_trades: 3, backfilled_trades, ..status(0, 0) };
            tell_finished(&notices, &Finished { status, earlier: vec![] });
            alerts(root.path()).len()
        };
        assert_eq!([finish(2), finish(3)], [1, 2]);
    }

    /// The second connections were down for long, and then `connections = 1` was set. OKX was removed.
    #[test]
    fn alerts_about_what_is_no_longer_configured_end_at_the_start() {
        let root = tempfile::tempdir().unwrap();
        let keep = [
            "binance_usdm 2026-01-05",
            "binance_usdm_market_ws connection",
            "binance_usdm_public_ws streams",
            "okx 2026-01-05 missing trades",
        ];
        let end = [
            "binance_usdm BTCUSDT book",
            "binance_usdm_market_ws.b connection",
            "okx_ws streams",
            "okx instruments",
        ];
        let notices = Notices::open(root.path()).unwrap();
        keep.iter().chain(&end).for_each(|key| notices.check(key, Some("a problem")));
        let source = Source { lines: 1, ..Source::new(Venue::BinanceUsdm, vec!["BTCUSDT".into()]) };
        let notices = Notices::open(root.path()).unwrap();
        end_unused_alerts(&notices, &[source]);
        assert_eq!(notices.open_alerts(), keep);
    }

    /// Answers every request with 404.
    #[cfg(feature = "tls")]
    fn server_without_anything() -> String {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let _ = stream.read(&mut [0; 4_096]).unwrap();
                stream
                    .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .unwrap();
            }
        });
        address
    }

    /// The backup disk is missing at first, and the exchange refuses to tell the rules all the time.
    #[cfg(feature = "tls")]
    #[test]
    fn finished_days_and_the_rules_of_the_symbols_have_alerts_of_their_own() {
        let dir = tempfile::tempdir().unwrap();
        let (root, replica) = (dir.path().join("data"), dir.path().join("replica"));
        let feed = FeedConfig {
            venue: Venue::Okx,
            symbols: vec!["BTC-USDT-SWAP".to_string()],
            daily_requests: true,
            connections: 2,
            depth: false,
            websocket: None,
            rest: Some(server_without_anything()),
        };
        let source = feed.source();
        let config = Config {
            root: root.clone(),
            feeds: vec![feed],
            replica: Some(ReplicaConfig { path: replica.clone(), keep_raw_days: None }),
            alerts: None,
        };
        old_day(&root, 10);
        let notices = Notices::open(&root).unwrap();
        let run = || daily_work(&config, &config.feeds[0], &source, &notices, &mut false);
        let (days, rules) = ("okx daily work".to_string(), "okx instruments".to_string());
        run();
        let raised = [(rules, AlertState::Raised), (days.clone(), AlertState::Raised)];
        assert_eq!(alerts(&root), raised);
        let failures = std::fs::read_to_string(root.join("failures.jsonl")).unwrap();
        assert!(["replicate", "fetch instruments"].iter().all(|step| failures.contains(step)), "{failures}");

        std::fs::create_dir(&replica).unwrap();
        run();
        let since = alerts(&root).split_off(raised.len());
        assert!(since.contains(&(days, AlertState::Resolved)), "{since:?}");
        assert!(!since.iter().any(|(key, _)| key.contains("instruments")), "{since:?}");
    }

    /// A finished day without any stream. Returns the directory with its raw data.
    fn old_day(root: &Path, days_ago: i32) -> PathBuf {
        let old = UtcDay(SystemClock.now().day().0 - days_ago);
        let mut writer = JournalWriter::new(&root.join("journal"), "okx_ws", JournalConfig::default());
        let signal = Signal { ts_recv: old.start(), kind: SignalKind::ProcessStart { streams: vec![] } };
        writer.append(&JournalEntry::Signal(signal)).unwrap();
        writer.seal_day().unwrap();
        DayFiles::new(&root.join("journal"), "okx_ws", old).dir().to_path_buf()
    }

    #[test]
    fn failed_work_is_tried_again_after_a_minute_and_then_less_and_less_often() {
        let minutes = [0, 1, 2, 3, 7, 1_000].map(|failures| pause_after(failures).as_secs() / 60);
        assert_eq!(minutes, [1, 1, 2, 4, 60, 60]);
    }

    /// The backup disk is missing. The trades that a later day misses can be requested only for a short time, so
    /// that day must not wait for the disk.
    #[test]
    fn a_day_that_fails_does_not_hold_up_the_later_ones() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("data");
        let symbols = vec!["BTC-USDT-SWAP".to_string()];
        let feed = FeedConfig {
            venue: Venue::Okx,
            symbols,
            daily_requests: false,
            connections: 2,
            depth: false,
            websocket: None,
            rest: None,
        };
        let source = feed.source();
        let replica = Some(ReplicaConfig { path: dir.path().join("replica"), keep_raw_days: None });
        let config = Config { root: root.clone(), feeds: vec![feed], replica, alerts: None };
        old_day(&root, 10);
        old_day(&root, 9);
        let notices = Notices::open(&root).unwrap();
        daily_work(&config, &config.feeds[0], &source, &notices, &mut false);
        let closed = Catalog::new(root.join("store")).days(Dataset::Market, Venue::Okx).unwrap();
        assert_eq!(closed.len(), 2, "both were built and reached the last step");
        let failures = std::fs::read_to_string(root.join("failures.jsonl")).unwrap();
        assert!(closed.iter().all(|day| failures.contains(&day.to_string())), "{failures}");
        assert_eq!(alerts(&root), [("okx daily work".to_string(), AlertState::Raised)]);
    }

    /// Neither a damaged seal nor a damaged file stops anything, but both are told.
    #[test]
    fn damaged_files_of_old_days_are_told() {
        let dir = tempfile::tempdir().unwrap();
        let (root, replica) = (dir.path().join("data"), dir.path().join("replica"));
        std::fs::create_dir(&replica).unwrap();
        let feed = FeedConfig {
            venue: Venue::Okx,
            symbols: vec!["BTC-USDT-SWAP".to_string()],
            daily_requests: false,
            connections: 2,
            depth: false,
            websocket: None,
            rest: None,
        };
        let source = feed.source();
        let replica = Some(ReplicaConfig { path: replica, keep_raw_days: Some(1) });
        let config = Config { root: root.clone(), feeds: vec![feed], replica, alerts: None };
        let raw = old_day(&root, 10);
        let notices = Notices::open(&root).unwrap();
        let run = || assert!(daily_work(&config, &config.feeds[0], &source, &notices, &mut true));

        std::fs::write(raw.join("SEALED.json"), "{").unwrap();
        run();
        // The next process seals it again.
        old_day(&root, 9);
        let old = UtcDay(SystemClock.now().day().0 - 10);
        let key = format!("okx_ws {old} seal");
        std::fs::write(raw.join("HOLD"), "").unwrap();
        run();
        let of_seal: Vec<_> = alerts(&root).into_iter().filter(|(of, _)| *of == key).collect();
        assert_eq!(
            of_seal.iter().map(|a| a.1).collect::<Vec<_>>(),
            [AlertState::Raised, AlertState::Resolved]
        );

        std::fs::remove_file(raw.join("HOLD")).unwrap();
        std::fs::write(raw.join("0000_000000.journal.zst"), "damaged").unwrap();
        run();
        let failures = std::fs::read_to_string(root.join("failures.jsonl")).unwrap();
        assert!(failures.contains(&format!("{old} is kept: its files are damaged")), "{failures}");
        assert!(raw.exists());
    }

    /// Checking it reads all files, so it is not done every minute.
    #[test]
    fn old_raw_data_is_looked_for_at_the_start_and_after_a_finished_day() {
        let dir = tempfile::tempdir().unwrap();
        let (root, replica) = (dir.path().join("data"), dir.path().join("replica"));
        std::fs::create_dir(&replica).unwrap();
        let symbols = vec!["BTC-USDT-SWAP".to_string()];
        let feed = FeedConfig {
            venue: Venue::Okx,
            symbols,
            daily_requests: false,
            connections: 2,
            depth: false,
            websocket: None,
            rest: None,
        };
        let source = feed.source();
        let replica = Some(ReplicaConfig { path: replica, keep_raw_days: Some(1) });
        let config = Config { root: root.clone(), feeds: vec![feed], replica, alerts: None };

        let raw = old_day(&root, 10);
        std::fs::write(raw.join("HOLD"), "").unwrap();

        let notices = Notices::open(&root).unwrap();
        let run = |look_for_old: &mut bool| {
            daily_work(&config, &config.feeds[0], &source, &notices, look_for_old);
            raw.exists()
        };
        let mut look_for_old = false;
        assert!(run(&mut look_for_old), "it is on hold");
        std::fs::remove_file(raw.join("HOLD")).unwrap();
        assert!(run(&mut look_for_old), "no day was finished");
        look_for_old = true;
        assert!(!run(&mut look_for_old) && !look_for_old);
    }
}
