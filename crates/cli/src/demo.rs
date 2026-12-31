use crate::collect::Source;
use crate::demo_sources;
use crate::grade::{Lost, QuoteCount, TradeCount, Truth};
use crate::operate::{QUIET_NS, backfill_endpoint, bars_endpoint, endpoints_of, instruments_endpoint};
use crate::simulated::{self, End, Exchange, endpoints};
use crate::table::{self, count, span};
use crate::trade;
use serde::Serialize;
use std::collections::BTreeMap;
use std::fmt::{Display, Write as _};
use std::fs;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use tp_collector::{Fetcher, SessionConfig};
use tp_journal::{DayFiles, seal_days};
use tp_ops::{DailyJob, DayStatus, FundingVerdict};
use tp_quality::MinuteVerdict;
use tp_replay::{Event, OutputLog, day_events, digest};
use tp_schema::*;
use tp_store::*;
use tp_synth::*;

const DAY: UtcDay = UtcDay(20_458); // 2026-01-05
const KEEP_RAW_DAYS: i32 = 7;

fn text(e: impl Display) -> String {
    e.to_string()
}

/// Hour and minute.
type Time = (i64, i64);

fn at((hour, minute): Time) -> TsNs {
    DAY.start().plus_s(3_600 * hour + 60 * minute)
}

/// Each connection delays all messages by its own time, up to this.
const MOST_DELAY_MS: i64 = 3;

// What is broken on purpose at each exchange. The collector does not know it.

/// Every half an hour, one of the two connections is cut, in turn.
const CUT_S: i64 = 20;
/// The second connection stays open, but nothing arrives on it any more.
const SILENCE: Time = (10, 20);
const SILENCE_S: i64 = 300;
/// The first connection does not get the trades of the busy symbol.
const INCOMPLETE: Time = (12, 20);
const INCOMPLETE_S: i64 = 60;
const BOTH_CUT: Time = (3, 25);
const BOTH_CUT_S: i64 = 3;
/// No connection gets the trades of the busy symbol.
const SKIP: Time = (17, 25);
const SKIP_S: i64 = 10;
/// The collector loses what it has in memory within a second or two after this time, and a new one starts.
const CRASH: Time = (14, 21);
const RESTART_S: i64 = 5;
/// Added to the last file of each connection, as if the crash came in the middle of a write.
const HALF_FRAME_BYTES: usize = 50;

/// The faults of each connection.
fn faults(venue: Venue, busy: &Symbol) -> [Vec<Fault>; 2] {
    let times = |from: Time, seconds| (at(from), at(from).plus_s(seconds));
    let cut = |from, seconds| {
        let (from, to) = times(from, seconds);
        Fault::Outage { from, to }
    };
    let skip = |from, seconds| {
        let (from, to) = times(from, seconds);
        Fault::DropTrades { symbol: busy.clone(), from, to }
    };
    let (from, to) = times(SILENCE, SILENCE_S);
    let of_one = [(10, skip(INCOMPLETE, INCOMPLETE_S)), (40, Fault::Freeze { from, to })];
    of_one.map(|(minute, fault)| {
        let mut faults: Vec<Fault> = (0..24).map(|hour| cut((hour, minute), CUT_S)).collect();
        faults.extend([fault, cut(BOTH_CUT, BOTH_CUT_S), skip(SKIP, SKIP_S)]);
        faults.push(Fault::Resend { after: at(BOTH_CUT), count: 50 });
        if venue == Venue::Okx {
            faults.push(Fault::UnknownMessage { at: at((20, 0)) });
        }
        faults
    })
}

/// The times in which no connection could get everything: from the last messages that were not on disk or still on
/// their way, until a connection is back.
fn broken_for_both() -> [Range<TsNs>; 3] {
    [(BOTH_CUT, BOTH_CUT_S), (SKIP, SKIP_S), (CRASH, RESTART_S)]
        .map(|(from, seconds)| at(from).plus_s(-5)..at(from).plus_s(seconds + 5))
}

struct Dirs {
    out: PathBuf,
}

impl Dirs {
    fn journal(&self) -> PathBuf {
        self.out.join("journal")
    }
    fn store(&self) -> PathBuf {
        self.out.join("store")
    }
    fn replica(&self) -> PathBuf {
        self.out.join("replica")
    }
    fn rebuilt(&self) -> PathBuf {
        self.out.join("rebuilt")
    }

    fn job<T>(&self, venue: Venue, use_job: impl FnOnce(DailyJob) -> Result<T, String>) -> Result<T, String> {
        let endpoints = endpoints(venue);
        use_job(DailyJob {
            journal_root: &self.journal(),
            store_root: &self.store(),
            venue,
            endpoints: &endpoints_of(&endpoints),
            bars_endpoint: &bars_endpoint(venue),
            backfill_endpoint: &backfill_endpoint(venue),
            instruments_endpoint: &instruments_endpoint(venue),
            symbols: &source(venue).symbols,
            quiet_ns: QUIET_NS,
            replica: Some(&self.replica()),
            raw_days: Some(KEEP_RAW_DAYS),
        })
    }
}

/// What `tp run` would collect from this exchange.
fn source(venue: Venue) -> Source {
    Source::new(venue, specs(venue).into_iter().map(|s| s.symbol).collect())
}

/// One thing the demo verifies, and whether it holds.
#[derive(Serialize)]
pub struct Claim {
    pub says: String,
    pub holds: bool,
    pub evidence: String,
}

/// The demo report. Contains nothing that depends on the machine or the time, so the same
/// seed gives the same bytes.
#[derive(Serialize)]
struct Report {
    day: UtcDay,
    seed: u64,
    venues: Vec<VenueReport>,
    replay_events: u64,
    replay_digest: String,
    accounts: Vec<trade::AccountReport>,
    claims: Vec<Claim>,
}

/// The stored day of one exchange, compared with what the exchange had.
#[derive(Default, Serialize)]
struct VenueReport {
    venue: String,
    messages: u64,
    rows: u64,
    raw_bytes: u64,
    stored_bytes: u64,
    /// How often the exchange cut one connection while the other one was up.
    single_cuts: u64,
    /// How long after its last message the silent connection was closed.
    silence_ns: Option<i64>,
    without_connection_ns: i64,
    /// Trades that the exchange sent again.
    resent: u64,
    /// The half-written ends of the files.
    torn_bytes: u64,
    trades: BTreeMap<Symbol, TradeCount>,
    quotes: BTreeMap<Symbol, QuoteCount>,
    minutes: BTreeMap<MinuteVerdict, u32>,
    funding: FundingCount,
}

/// The funding times of the day, and for how many of them both stored rates are the one that the exchange settled.
#[derive(Default, Serialize)]
struct FundingCount {
    times: u64,
    equal: u64,
    /// The times that the daily job found equal.
    matched: u64,
}

impl VenueReport {
    fn trades(&self, of: impl Fn(&TradeCount) -> u64) -> u64 {
        self.trades.values().map(of).sum()
    }

    fn quotes(&self, of: impl Fn(&QuoteCount) -> u64) -> u64 {
        self.quotes.values().map(of).sum()
    }

    fn lost(&self) -> Lost {
        let lost = self.trades.values().map(|t| t.lost).chain(self.quotes.values().map(|q| q.lost));
        lost.fold(Lost::default(), |all, one| Lost {
            count: all.count + one.count,
            before_ns: all.before_ns.max(one.before_ns),
        })
    }
}

pub fn run(out: &Path, seed: u64) -> Result<bool, String> {
    let dirs = Dirs { out: out.to_path_buf() };
    prepare(out)?;
    say!("{DAY}, {} exchanges, seed {seed}. A simulation in one process.", Venue::ALL.len());
    say!(
        "In a crash, everything in memory is lost, and a new collector or order engine starts from the journal.\n"
    );

    let started = Instant::now();
    let collected = on_each_venue(|venue| collect(&dirs, venue, seed))?;
    say!("collect  {:>6.1}s  on two connections per exchange, which are cut on purpose", secs(started));

    let started = Instant::now();
    let closed = on_each_venue(|venue| finish_days(&dirs, of(venue, &collected)?))?;
    fs::remove_dir_all(dirs.rebuilt()).map_err(text)?;
    say!(
        "close    {:>6.1}s  raw messages to normalized data, comparison with official bars, replica",
        secs(started)
    );

    let started = Instant::now();
    let (events, first) = replay(&dirs, &out.join("replay.txt"), None)?;
    let speed = events as f64 / secs(started);
    say!("replay   {:>6.1}s  {events} records, {:.0}k per second", secs(started), speed / 1e3);

    let started = Instant::now();
    let traded = trade::run(&dirs.store(), DAY, seed)?;
    say!("backtest {:>6.1}s  two runs on the stored day, and one with injected faults", secs(started));

    let started = Instant::now();
    let books = book_claim(&dirs, seed)?;
    say!(
        "books    {:>6.1}s  order books of one symbol per exchange, checked after every message",
        secs(started)
    );

    let started = Instant::now();
    let requested = demo_sources::run(&dirs.journal(), &dirs.store(), DAY, seed)?;
    say!(
        "fetch    {:>6.1}s  stablecoin supply and exchange rates of the day, from simulated servers\n",
        secs(started)
    );

    let mut claims = Vec::new();
    let venues = on_each_venue(|venue| venue_report(&dirs, of(venue, &collected)?, &closed))?;
    claims.extend(claims_about_the_day(&venues));
    claims.push(unknown_messages_claim(&closed));
    claims.push(rebuild_claim(&closed));
    claims.push(replay_claim(&dirs, events, &first)?);
    claims.push(books);
    claims.push(requested);
    claims.push(retention_claim(&dirs, &closed)?);
    claims.extend(traded.claims);

    let report = Report {
        day: DAY,
        seed,
        venues,
        replay_events: events,
        replay_digest: first,
        accounts: traded.accounts,
        claims,
    };
    print_report(&report);
    let path = out.join("report.json");
    let json = serde_json::to_vec_pretty(&report).map_err(text)?;
    fs::write(&path, json).map_err(text)?;
    say!("\nFull report: {}", path.display());
    Ok(report.claims.iter().all(|c| c.holds))
}

fn secs(since: Instant) -> f64 {
    since.elapsed().as_secs_f64()
}

/// Deletes only what an earlier demo made in `out`. Never touches a directory that the demo did not create, and
/// leaves the other files in it alone.
fn prepare(out: &Path) -> Result<(), String> {
    const MARK: &str = ".tp-demo";
    const MADE: [&str; 8] = [
        "journal",
        "store",
        "replica",
        "rebuilt",
        "books",
        "replay.txt",
        "replay-interrupted.txt",
        "report.json",
    ];
    let used = out.exists() && fs::read_dir(out).map_err(text)?.next().is_some();
    if used && !out.join(MARK).exists() {
        return Err(format!("{} was not created by the demo, choose another --out", out.display()));
    }
    for name in MADE {
        let path = out.join(name);
        if path.is_dir() {
            fs::remove_dir_all(&path).map_err(text)?;
        } else if path.exists() {
            fs::remove_file(&path).map_err(text)?;
        }
    }
    fs::create_dir_all(out.join("replica")).map_err(text)?;
    fs::write(out.join(MARK), "").map_err(text)
}

/// Runs one thread per exchange. Results are always in the order of [`Venue::ALL`].
fn on_each_venue<T: Send>(work: impl Fn(Venue) -> Result<T, String> + Sync) -> Result<Vec<T>, String> {
    let work = &work;
    std::thread::scope(|scope| {
        let threads: Vec<_> = Venue::ALL.map(|venue| scope.spawn(move || work(venue))).into();
        let join = |t: std::thread::ScopedJoinHandle<'_, Result<T, String>>| {
            t.join().unwrap_or_else(|_| Err("a thread panicked".into()))
        };
        threads.into_iter().map(join).collect()
    })
}

fn specs(venue: Venue) -> Vec<SymbolSpec> {
    default_symbols().into_iter().filter(|s| s.venue == venue).collect()
}

/// Starts one hour before the day, and ends two minutes after it.
fn collect(dirs: &Dirs, venue: Venue, seed: u64) -> Result<Truth, String> {
    let specs = specs(venue);
    let (start, end) = (DAY.start().plus_s(-3_600), DAY.end().plus_s(120));
    let market = Arc::new(Market::generate(seed, venue, &specs, start, end));
    // The collector is already connected when the market data begins.
    let start = start.plus_s(-5);
    let mut exchange = Exchange::new(&market, faults(venue, &specs[0].symbol), MOST_DELAY_MS, seed, start);
    let (journal, source) = (dirs.journal(), source(venue));
    let mut collect =
        |from, until, how| simulated::collect(&journal, &source, &mut exchange, from, until, how);
    let crashed_at = collect(start, at(CRASH), End::Crash)?;
    add_half_frames(dirs, venue)?;
    collect(crashed_at.plus_s(RESTART_S), end, End::Orderly)?;
    Ok(Truth { market, sent: exchange.into_sent(), crashed_at })
}

/// Adds the beginning of a frame to the last file of each connection.
fn add_half_frames(dirs: &Dirs, venue: Venue) -> Result<(), String> {
    for endpoint in endpoints(venue) {
        let segments = DayFiles::new(&dirs.journal(), &endpoint, DAY).segments().map_err(text)?;
        let last = segments.last().ok_or("the journal is empty")?;
        let mut bytes = fs::read(last).map_err(text)?;
        bytes.extend_from_within(..HALF_FRAME_BYTES);
        fs::write(last, bytes).map_err(text)?;
    }
    Ok(())
}

fn of(venue: Venue, collected: &[Truth]) -> Result<&Truth, String> {
    collected.iter().find(|truth| truth.market.venue == venue).ok_or("no market".into())
}

struct ClosedDay {
    venue: Venue,
    manifest: Manifest,
    gaps: Vec<Gap>,
    status: DayStatus,
    /// The same day closed once more in another directory, from the raw journals alone.
    rebuilt: CloseReport,
}

/// Runs the daily job on every finished day. It fetches the official bars from the exchange, after midnight.
fn finish_days(dirs: &Dirs, truth: &Truth) -> Result<ClosedDay, String> {
    let market = &truth.market;
    let venue = market.venue;
    // The collector was stopped two minutes into the next day.
    for endpoint in endpoints(venue) {
        seal_days(&dirs.journal(), &endpoint, DAY.next().next(), &|| false).map_err(text)?;
    }
    let clock = SimClock::starting_at(market.from);
    let too_many = Fault::HttpStatus { status: 429, retry_after_s: Some(5), times: 1 };
    let mut exchange = SimExchange::new(market.clone(), clock.clone(), vec![too_many]);
    let budget = source(venue).budget;
    let mut fetcher = Fetcher { http: &mut exchange, clock: &clock, budget: &budget };
    let rebuilt = std::thread::scope(|scope| {
        // Needs nothing but the raw journals, so it does not have to wait.
        let rebuilt = scope.spawn(|| {
            close_elsewhere(dirs, venue, DAY.prev())?;
            close_elsewhere(dirs, venue, DAY)
        });
        dirs.job(venue, |job| {
            // `tp run` does this when it starts and within a minute after each midnight.
            for now in [market.from, DAY.start().plus_s(60), market.to] {
                clock.advance_to(now);
                job.refresh_instruments(now.day(), &mut fetcher).map_err(text)?;
            }
            for day in job.due().map_err(text)? {
                job.finish(day, Some(&mut fetcher)).map_err(text)?;
            }
            Ok(())
        })?;
        rebuilt.join().unwrap_or_else(|_| Err("a thread panicked".into()))
    })?;
    let catalog = Catalog::new(dirs.store());
    Ok(ClosedDay {
        venue,
        manifest: catalog.manifest(Dataset::Market, venue, DAY).map_err(text)?.ok_or("not closed")?,
        gaps: catalog.gaps(venue, DAY).map_err(text)?.ok_or("not closed")?,
        status: DayStatus::load(&dirs.store(), venue, DAY).map_err(text)?.ok_or("not finished")?,
        rebuilt,
    })
}

fn close_elsewhere(dirs: &Dirs, venue: Venue, day: UtcDay) -> Result<CloseReport, String> {
    let endpoints = endpoints(venue);
    let request = CloseRequest {
        journal_root: &dirs.journal(),
        store_root: &dirs.rebuilt(),
        endpoints: &endpoints_of(&endpoints),
        venue,
        day,
        quiet_ns: QUIET_NS,
    };
    match close_day(&request).map_err(text)? {
        CloseOutcome::Closed(report) => Ok(*report),
        CloseOutcome::NotReady(why) => Err(format!("cannot close {venue} {day}: {why}")),
    }
}

fn venue_report(dirs: &Dirs, truth: &Truth, closed: &[ClosedDay]) -> Result<VenueReport, String> {
    let catalog = Catalog::new(dirs.store());
    let venue = truth.market.venue;
    let closed = closed.iter().find(|c| c.venue == venue).ok_or("not closed")?;
    let (mut trades, mut quotes) = (BTreeMap::new(), BTreeMap::new());
    for symbol in source(venue).symbols {
        let streamed = rows::<Arrived<Trade>, _>(&catalog, venue, &symbol, |r| r.row)?;
        let requested = rows::<Backfilled, _>(&catalog, venue, &symbol, |r| r.0)?;
        let count = truth.count_trades(DAY, &symbol, &streamed, &requested, &broken_for_both());
        trades.insert(symbol.clone(), count);

        let stored = rows::<Arrived<Quote>, _>(&catalog, venue, &symbol, |r| r.row)?;
        let stream = StreamKey::new(venue, Channel::Quotes, symbol.clone());
        let gaps: Vec<Gap> = closed.gaps.iter().filter(|g| g.stream == stream).cloned().collect();
        let count = truth.count_quotes(DAY, &symbol, &stored, &gaps, &broken_for_both());
        quotes.insert(symbol, count);
    }
    let manifest = &closed.manifest;
    let number = |name: &str| manifest.counts.get(name).copied().unwrap_or(0);
    Ok(VenueReport {
        venue: venue.to_string(),
        messages: number("frames"),
        rows: number("records"),
        raw_bytes: manifest.inputs.iter().filter(|i| i.day == DAY).map(|i| i.size).sum(),
        stored_bytes: manifest.files.iter().map(|f| f.bytes).sum(),
        single_cuts: truth.single_cuts(DAY),
        silence_ns: truth.silent_for(1, at(SILENCE)),
        without_connection_ns: truth.without_connection_ns(DAY),
        resent: truth.sent.iter().map(|sent| sent.resent).sum(),
        torn_bytes: closed.rebuilt.torn_tail_bytes,
        trades,
        quotes,
        minutes: closed.status.minutes.clone(),
        funding: funding_count(&catalog, truth, closed)?,
    })
}

/// Compares the stored rates with the exchange's own, which the simulated market knows.
fn funding_count(catalog: &Catalog, truth: &Truth, closed: &ClosedDay) -> Result<FundingCount, String> {
    let venue = truth.market.venue;
    let matched = closed.status.fundings.get(&FundingVerdict::Match).copied().unwrap_or(0);
    let mut count = FundingCount { matched: u64::from(matched), ..Default::default() };
    for symbol in source(venue).symbols {
        let stored = rows::<Settlement, _>(catalog, venue, &symbol, |r| r)?;
        for (time, rate, _) in truth.market.settled(&symbol, DAY.start(), DAY.end()) {
            let of = |source| stored.iter().find(|r| r.funding_time == time && r.source == source);
            let equal = |source| of(source).is_some_and(|r| r.rate == rate);
            count.times += 1;
            count.equal += u64::from(equal(SettlementSource::Official) && equal(SettlementSource::Stream));
        }
    }
    Ok(count)
}

fn rows<R: Row, T>(
    catalog: &Catalog,
    venue: Venue,
    symbol: &Symbol,
    of: impl Fn(R) -> T,
) -> Result<Vec<T>, String> {
    let rows = catalog.rows::<R>(venue, DAY, symbol).map_err(text)?;
    rows.map(|row| row.map(&of).map_err(text)).collect()
}

/// What is said about the data is compared with the exchange, see [`Truth`].
fn claims_about_the_day(venues: &[VenueReport]) -> Vec<Claim> {
    let claim = |says: &str, holds, evidence| Claim { says: says.into(), holds, evidence };
    let trades = |of: fn(&TradeCount) -> u64| venues.iter().map(|v| v.trades(of)).sum::<u64>();
    let quotes = |of: fn(&QuoteCount) -> u64| venues.iter().map(|v| v.quotes(of)).sum::<u64>();
    let all = |of: fn(&VenueReport) -> u64| venues.iter().map(of).sum::<u64>();
    let funding = |of: fn(&FundingCount) -> u64| venues.iter().map(|v| of(&v.funding)).sum::<u64>();

    let (made, stored) = (trades(|t| t.made), trades(|t| t.streamed + t.requested));
    let (twice, requested) = (trades(|t| t.twice), trades(|t| t.requested));
    let avoidable = trades(|t| t.avoidable) + quotes(|q| q.avoidable);
    let back_after = venues.iter().flat_map(|v| v.trades.values()).flat_map(|t| &t.back_after_ns).max();
    let back_after = back_after.copied().unwrap_or(0);
    let silences: Vec<i64> = venues.iter().filter_map(|v| v.silence_ns).collect();
    let lost: Vec<Lost> = venues.iter().map(VenueReport::lost).collect();
    let lost_ns = lost.iter().map(|l| l.before_ns).max().unwrap_or(0);
    let minutes = |v| venues.iter().map(|r| u64::from(r.minutes.get(&v).copied().unwrap_or(0))).sum::<u64>();
    let (matched, quiet) = (minutes(MinuteVerdict::Match), minutes(MinuteVerdict::NoTrade));
    let differ = minutes(MinuteVerdict::ExplainedByGap)
        + minutes(MinuteVerdict::Unexplained)
        + minutes(MinuteVerdict::Unknown);
    vec![
        claim(
            "Every trade of the day is stored exactly once, as it was at the exchange",
            made > 0 && stored == made && trades(|t| t.missing + t.twice + t.wrong) == 0,
            format!(
                "{} of {}. {twice} are there twice, although both connections receive them and the exchange sent {} again",
                count(stored),
                count(made),
                all(|v| v.resent)
            ),
        ),
        claim(
            "While one connection was cut, silent or incomplete, the other one received every trade and quote",
            all(|v| v.single_cuts) > 0 && avoidable == 0,
            format!(
                "{} cuts of one connection, {avoidable} trades and quotes missed",
                all(|v| v.single_cuts)
            ),
        ),
        claim(
            "Trades that neither connection stored are requested by ID, and are back within seconds of the next trade",
            requested > 0 && back_after < 5 * time::NS_PER_S,
            format!(
                "{requested} trades after the cut of both connections, the crash and the skip by the exchange. The \
                 slowest took {}",
                span(back_after)
            ),
        ),
        claim(
            "Except in the recorded times without quotes, the best quote is always the newest that has arrived",
            quotes(|q| q.stored) > 0 && quotes(|q| q.missing + q.wrong) == 0,
            format!(
                "{} of {} quotes are stored, {} fall into these times, {} arrived after a newer one",
                count(quotes(|q| q.stored)),
                count(quotes(|q| q.made)),
                quotes(|q| q.in_gaps),
                quotes(|q| q.overtaken)
            ),
        ),
        // On its own, a connection takes longer to notice.
        claim(
            "A silent connection is found by comparing it with the other one, and is replaced",
            silences.len() == venues.len()
                && silences.iter().all(|ns| *ns < SessionConfig::default().silence_ns),
            format!(
                "{} after its last message",
                silences.iter().map(|ns| span(*ns)).collect::<Vec<_>>().join(" and ")
            ),
        ),
        claim(
            "A collector that crashes loses only what it has not written yet, which is less than 2 seconds",
            venues.iter().all(|v| v.torn_bytes == 2 * HALF_FRAME_BYTES as u64)
                && lost.iter().any(|l| l.count > 0)
                && lost_ns < 2 * time::NS_PER_S,
            format!(
                "{} trades and quotes of the last {}. The demo also adds half-written ends to the files, and these {} \
                 bytes are skipped",
                lost.iter().map(|l| l.count).sum::<u64>(),
                span(lost_ns),
                all(|v| v.torn_bytes)
            ),
        ),
        claim(
            "The funding rate that was streamed last before each funding time is the one that the exchange settled",
            funding(|f| f.times) > 0
                && funding(|f| f.equal) == funding(|f| f.times)
                && funding(|f| f.matched) == funding(|f| f.times),
            format!(
                "{} of {} funding times, the stored streamed rate and the stored settled rate are both the exchange's",
                funding(|f| f.equal),
                funding(|f| f.times)
            ),
        ),
        claim(
            "With the requested trades, every 1-minute bar equals the official one",
            matched > 0 && differ == 0,
            format!("{} match, {} without trades, {} differ", count(matched), count(quiet), count(differ)),
        ),
    ]
}

fn unknown_messages_claim(closed: &[ClosedDay]) -> Claim {
    let unparsed: Vec<_> = closed.iter().flat_map(|c| &c.rebuilt.unparsed).collect();
    Claim {
        says: "Unknown messages are kept as raw messages, not dropped".into(),
        // Once from each connection.
        holds: unparsed.len() == 1 && unparsed[0].count == 2,
        evidence: unparsed.first().map_or("none".into(), |g| g.sample.clone()),
    }
}

fn rebuild_claim(closed: &[ClosedDay]) -> Claim {
    let before: Vec<_> = closed.iter().flat_map(|c| &c.manifest.files).collect();
    let again = closed.iter().flat_map(|c| &c.rebuilt.manifest.files);
    let same = again.filter(|f| before.contains(f)).count();
    Claim {
        says: "Rebuilding from the raw journals of both connections gives the same bytes".into(),
        holds: closed.iter().all(|c| c.rebuilt.manifest == c.manifest),
        evidence: format!("sha256 is the same for {same} of {} files", before.len()),
    }
}

fn replay_claim(dirs: &Dirs, events: u64, first: &str) -> Result<Claim, String> {
    let path = dirs.out.join("replay-interrupted.txt");
    let half = events / 2;
    let (stopped, _) = replay(dirs, &path, Some(half))?;
    // Cuts the last line in the middle.
    let bytes = fs::read(&path).map_err(text)?;
    fs::write(&path, &bytes[..bytes.len().saturating_sub(17)]).map_err(text)?;
    let (_, second) = replay(dirs, &path, None)?;
    fs::remove_file(&path).map_err(text)?;
    Ok(Claim {
        says: "A replay that is stopped in the middle of a line and started again gives the same output"
            .into(),
        holds: second == first,
        evidence: format!("stopped after {stopped} records, hash {}", &second[..16]),
    })
}

/// How often the book of the symbol changes, on average. The ladder is small, so the demo stays quick.
const BOOK_GAP_MS: i64 = 3_000;
const BOOK_HOURS: i64 = 2;

/// Two hours of the order book of one symbol per exchange, with the same kinds of trouble. After every stored
/// message the book is the exchange's, and the book is unknown only inside gaps.
fn book_claim(dirs: &Dirs, seed: u64) -> Result<Claim, String> {
    let checked = on_each_venue(|venue| books_of(dirs, venue, seed))?;
    let holds = checked.iter().all(|c| c.wrong == 0 && c.messages > 100 && c.unknown_s > 0);
    let one = |c: &BookCheck| {
        format!(
            "{} {} messages, {} whole books, unknown for {} s",
            c.venue, c.messages, c.snapshots, c.unknown_s
        )
    };
    let evidence: Vec<String> = checked.iter().map(one).collect();
    Ok(Claim {
        says: "The stored order book equals the exchange's after every message".into(),
        holds,
        evidence: evidence.join("; "),
    })
}

struct BookCheck {
    venue: Venue,
    messages: u64,
    snapshots: u64,
    wrong: u64,
    unknown_s: i64,
}

fn books_of(dirs: &Dirs, venue: Venue, seed: u64) -> Result<BookCheck, String> {
    let spec = specs(venue).swap_remove(0);
    let (start, end) = (DAY.start(), DAY.start().plus_s(BOOK_HOURS * 3_600));
    let mut market = Market::generate(seed, venue, std::slice::from_ref(&spec), start, end);
    market.add_depth(seed, &spec, BOOK_GAP_MS);
    let market = Arc::new(market);
    let minute = |m: i64| start.plus_s(60 * m);
    let outage = |m: i64, seconds: i64| Fault::Outage { from: minute(m), to: minute(m).plus_s(seconds) };
    let drop = |m: i64| Fault::DropDepth { symbol: spec.symbol.clone(), at: minute(m) };
    // One connection at a time is cut or frozen, and a message is missing on one, and later on both.
    let faults = [
        vec![outage(20, 30), drop(50), drop(90)],
        vec![outage(35, 30), Fault::Freeze { from: minute(60), to: minute(62) }, drop(90)],
    ];
    let mut exchange = Exchange::new(&market, faults, MOST_DELAY_MS, seed, start.plus_s(-5));
    let (root, source) = (dirs.out.join("books"), Source::new(venue, vec![spec.symbol.clone()]));
    let journal = root.join("journal");
    simulated::collect_books(&journal, &source, &mut exchange, (start.plus_s(-5), end), End::Orderly)?;
    let names = simulated::book_endpoints(venue);
    // The collector was connected a few seconds before the day, so that has to be closed first.
    for day in [DAY.prev(), DAY] {
        for name in &names {
            seal_days(&journal, name, day.next(), &|| false).map_err(text)?;
        }
        let request = CloseRequest {
            journal_root: &journal,
            store_root: &root.join("store"),
            endpoints: &endpoints_of(&names),
            venue,
            day,
            quiet_ns: QUIET_NS,
        };
        if let CloseOutcome::NotReady(why) = close_day(&request).map_err(text)? {
            return Err(format!("cannot close the books of {venue}: {why}"));
        }
    }
    compare_books(&Catalog::new(root.join("store")), &market, &spec.symbol)
}

/// Every message that is stored, applied to the book, gives the book that the exchange had at that moment. Messages
/// that were received at the same time cannot be told apart by time, so the book is compared after the last of them.
fn compare_books(catalog: &Catalog, market: &Market, symbol: &Symbol) -> Result<BookCheck, String> {
    let venue = market.venue;
    let mut reader = BookReader::open(catalog, venue, DAY, symbol).map_err(text)?;
    let mut found = BookCheck { venue, messages: 0, snapshots: 0, wrong: 0, unknown_s: 0 };
    // The receive time and the time at the exchange of the last message so far.
    let mut last: Option<(TsNs, Option<TsNs>, u64)> = None;
    let mut first = None;
    let compare = |reader: &mut BookReader, (recv, event): (TsNs, Option<TsNs>)| -> Result<u64, String> {
        let book = reader.at(recv).map_err(text)?.cloned();
        Ok(u64::from(book != event.and_then(|ts| market.book(symbol, ts))))
    };
    let rows = catalog.rows::<LevelRow>(venue, DAY, symbol).map_err(text)?;
    for row in rows {
        let row = row.map_err(text)?;
        if last.is_some_and(|(_, _, index)| index == row.arrival_index) {
            continue;
        }
        if let Some((recv, event, _)) = last.filter(|(recv, _, _)| *recv != row.ts_recv) {
            found.wrong += compare(&mut reader, (recv, event))?;
        }
        last = Some((row.ts_recv, row.ts_event, row.arrival_index));
        first.get_or_insert(row.ts_recv);
        found.messages += 1;
        found.snapshots += u64::from(row.flags.has(Flags::SNAPSHOT));
    }
    if let Some((recv, event, _)) = last {
        found.wrong += compare(&mut reader, (recv, event))?;
    }
    let gaps = catalog.gaps(venue, DAY).map_err(text)?.unwrap_or_default();
    let in_gaps = |gap: &&Gap| gap.stream.channel == Channel::Depth && gap.stream.symbol == *symbol;
    // Only the time that was collected counts, not the rest of the day.
    let (from, to) = (first.unwrap_or(DAY.start()), last.map_or(DAY.start(), |(recv, ..)| recv));
    let unknown: i64 = gaps.iter().filter(in_gaps).map(|g| g.to.min(to).since(g.from.max(from)).max(0)).sum();
    found.unknown_s = unknown / time::NS_PER_S;
    Ok(found)
}

fn retention_claim(dirs: &Dirs, closed: &[ClosedDay]) -> Result<Claim, String> {
    let mut lines = Vec::new();
    let mut holds = true;
    for day in closed {
        let today = UtcDay(DAY.0 + KEEP_RAW_DAYS + 1);
        let plan = dirs.job(day.venue, |job| job.plan_retention(today).map_err(text))?;
        let (_, of_day) =
            plan.iter().find(|(_, d)| d.day == DAY).ok_or("the day is missing from the retention plan")?;
        let passed = day.status.format.passed;
        let expected: &[KeepReason] = if passed { &[] } else { &[KeepReason::ShapeNotPassed] };
        holds &= of_day.keep == expected;
        let decision = match of_day.keep.as_slice() {
            [] => "can be deleted".into(),
            [KeepReason::ShapeNotPassed] => format!("kept because of {}", day.status.problems().join(", ")),
            other => format!("kept because of {other:?}"),
        };
        lines.push(format!("{} {decision}", day.venue));
    }
    let passed = |c: &ClosedDay| c.status.format.passed;
    Ok(Claim {
        says: format!(
            "Raw data older than {KEEP_RAW_DAYS} days is deleted only if every condition holds (plan only)"
        ),
        holds: holds && closed.iter().any(passed) && !closed.iter().all(passed),
        evidence: lines.join(", "),
    })
}

/// An example consumer. Writes trade count, volume and last mid price per symbol every minute.
#[derive(Default)]
struct MinuteTape {
    minute: Option<TsNs>,
    symbols: BTreeMap<(Venue, Symbol), (u32, i64, i64)>,
}

impl MinuteTape {
    fn feed(&mut self, event: &Event, out: &mut OutputLog) -> Result<(), String> {
        let minute = event.record.ts_recv().minute();
        if self.minute.is_some_and(|m| m != minute) {
            self.write(out)?;
        }
        self.minute = Some(minute);
        let stream = event.record.stream();
        let entry = self.symbols.entry((stream.venue, stream.symbol)).or_default();
        match &event.record {
            Record::Trade(t) => {
                entry.0 += 1;
                entry.1 += t.qty.0;
            }
            Record::Quote(q) => entry.2 = (q.bid_price.0 + q.ask_price.0) / 2,
            Record::Mark(_) => {}
            Record::Depth(_) => {}
        }
        Ok(())
    }

    fn write(&mut self, out: &mut OutputLog) -> Result<(), String> {
        let Some(minute) = self.minute else { return Ok(()) };
        let mut line = minute.to_string();
        for ((venue, symbol), (trades, volume, middle)) in &mut self.symbols {
            let (qty, price): (Qty, Price) = (Fixed(*volume), Fixed(*middle));
            let _ = write!(line, "\t{venue}:{symbol} {trades} trades {qty} @{price}");
            (*trades, *volume) = (0, 0);
        }
        line.push('\n');
        out.write(line.as_bytes()).map_err(text)
    }
}

/// Replays one day of both exchanges as one stream. With `stop_after`, stops after that
/// many records.
fn replay(dirs: &Dirs, out: &Path, stop_after: Option<u64>) -> Result<(u64, String), String> {
    let mut log = OutputLog::open(out).map_err(text)?;
    let mut tape = MinuteTape::default();
    let mut count = 0;
    for event in day_events(&Catalog::new(dirs.store()), &Venue::ALL, DAY).map_err(text)? {
        tape.feed(&event.map_err(text)?, &mut log)?;
        count += 1;
        if Some(count) == stop_after {
            log.flush().map_err(text)?;
            return Ok((count, String::new()));
        }
    }
    tape.write(&mut log)?;
    log.finish().map_err(text)?;
    Ok((count, digest(&fs::read(out).map_err(text)?)))
}

fn print_report(report: &Report) {
    say!("Broken on purpose at each exchange");
    say!(
        "  one connection  cut every half an hour for {CUT_S}s, once silent for {} min, once without some trades for {} min",
        SILENCE_S / 60,
        INCOMPLETE_S / 60
    );
    say!("  both            cut once for {BOTH_CUT_S}s, once without some trades for {SKIP_S}s");
    say!("  the collector   crashes once, and a new one starts after {RESTART_S}s\n");
    say!("What is stored, compared with the exchange");
    let row = |v: &VenueReport| {
        let made = count(v.trades(|t| t.made));
        let stored = count(v.trades(|t| t.streamed + t.requested));
        [
            format!("  {}", v.venue),
            format!("{stored} of {made}"),
            count(v.trades(|t| t.requested)),
            count(v.trades(|t| t.missing)),
            span(v.without_connection_ns),
        ]
    };
    let names = ["  exchange", "trades", "recovered", "lost", "no connection"].map(String::from);
    let rows: Vec<_> = std::iter::once(names).chain(report.venues.iter().map(row)).collect();
    table::print(&rows, [true, false, false, false, false]);
    say!("");
    trade::print(&report.accounts);
    say!("");
    for claim in &report.claims {
        let mark = if claim.holds { " OK " } else { "FAIL" };
        say!("[{mark}] {}\n       {}", claim.says, claim.evidence);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_demo_deletes_only_what_the_last_one_made() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        fs::create_dir_all(&out).unwrap();
        fs::write(out.join("mine.txt"), "mine").unwrap();
        assert!(prepare(&out).unwrap_err().contains("was not created by the demo"));
        fs::remove_file(out.join("mine.txt")).unwrap();

        prepare(&out).unwrap();
        fs::create_dir_all(out.join("mine/deep")).unwrap();
        fs::write(out.join("mine.txt"), "mine").unwrap();
        fs::create_dir_all(out.join("store/venue=okx")).unwrap();
        fs::write(out.join("report.json"), "{}").unwrap();
        prepare(&out).unwrap();
        assert!(out.join("mine/deep").is_dir() && out.join("mine.txt").is_file());
        assert!(!out.join("store").exists() && !out.join("report.json").exists());
        assert!(out.join("replica").is_dir());
    }

    #[test]
    fn minutes_without_an_official_bar_do_not_count_as_checked() {
        let grade = |unknown| {
            let minutes = BTreeMap::from([(MinuteVerdict::Match, 10), (MinuteVerdict::Unknown, unknown)]);
            let claims = claims_about_the_day(&[VenueReport { minutes, ..Default::default() }]);
            claims.iter().find(|claim| claim.says.contains("1-minute bar")).is_some_and(|claim| claim.holds)
        };
        assert!(grade(0) && !grade(1));
    }
}
