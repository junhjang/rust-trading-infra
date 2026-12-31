//! Shared helpers that collect from a simulated exchange into a journal.
#![allow(dead_code)]

use std::path::Path;
use tp_collector::*;
use tp_journal::{JournalConfig, JournalWriter};
use tp_normalize::codec_for;
use tp_schema::*;
use tp_store::*;
use tp_synth::*;

pub const ENDPOINT: &str = "binance_usdm_ws";
pub const VENUE: Venue = Venue::BinanceUsdm;
pub const QUIET_NS: i64 = 60 * time::NS_PER_S;

pub fn day() -> UtcDay {
    "2026-01-05".parse().unwrap()
}

pub fn market(from: TsNs, to: TsNs) -> Market {
    Market::generate(11, VENUE, &default_symbols(), from, to)
}

pub fn streams() -> Vec<StreamKey> {
    let specs = default_symbols().into_iter().filter(|s| s.venue == VENUE);
    specs
        .flat_map(|s| [Channel::Trades, Channel::Quotes].map(|c| StreamKey::new(VENUE, c, s.symbol.clone())))
        .collect()
}

pub fn small_chunks() -> JournalConfig {
    JournalConfig { chunk_bytes: 8 << 10, segment_bytes: 200 << 10, ..Default::default() }
}

/// Runs one collector process during `[from, to)`.
pub fn collect(root: &Path, market: &Market, from: TsNs, to: TsNs, faults: Vec<Fault>) {
    collect_on(ENDPOINT, root, market, from, to, faults);
}

pub fn collect_on(endpoint: &str, root: &Path, market: &Market, from: TsNs, to: TsNs, faults: Vec<Fault>) {
    collect_with(small_chunks(), endpoint, root, market, from, to, faults);
}

pub fn collect_with(
    config: JournalConfig,
    endpoint: &str,
    root: &Path,
    market: &Market,
    from: TsNs,
    to: TsNs,
    faults: Vec<Fault>,
) {
    collect_streams(streams(), config, endpoint, root, market, from, to, faults);
}

/// Like [`collect_with`], with the mark price of every symbol.
pub fn collect_marks(root: &Path, market: &Market, from: TsNs, to: TsNs, faults: Vec<Fault>) {
    let mut streams = streams();
    let specs = default_symbols().into_iter().filter(|s| s.venue == VENUE);
    streams.extend(specs.map(|s| StreamKey::new(VENUE, Channel::Marks, s.symbol)));
    collect_streams(streams, small_chunks(), ENDPOINT, root, market, from, to, faults);
}

#[allow(clippy::too_many_arguments)]
fn collect_streams(
    mut streams: Vec<StreamKey>,
    config: JournalConfig,
    endpoint: &str,
    root: &Path,
    market: &Market,
    from: TsNs,
    to: TsNs,
    faults: Vec<Fault>,
) {
    let clock = SimClock::starting_at(from);
    let mut exchange = SimExchange::new(market.clone(), clock.clone(), faults);
    // Subscribes only to what this connection carries.
    streams.retain(|s| match s.channel {
        Channel::Trades => !market.trades.is_empty(),
        Channel::Quotes => !market.quotes.is_empty(),
        Channel::Marks | Channel::Funding => !market.marks.is_empty(),
        Channel::Depth => false,
    });
    let mut session = Session::new(codec_for(VENUE), streams, SessionConfig::default());
    let mut writer = JournalWriter::new(root, endpoint, config);
    let stop = || clock.now() >= to;
    run(&mut session, &clock, &mut exchange, |e| writer.append(&e), &Hooks::alone(&stop)).unwrap();
}

/// The gaps with this cause.
pub fn caused_by(cause: GapCause, report: &CloseReport) -> Vec<&Gap> {
    let gaps = report.gaps.iter().zip(&report.breaks);
    gaps.filter(|(_, why)| why.cause == cause).map(|(gap, _)| gap).collect()
}

pub fn close(journal: &Path, store: &Path, day: UtcDay) -> CloseOutcome {
    close_from(&[ENDPOINT], journal, store, day)
}

pub fn close_from(endpoints: &[&str], journal: &Path, store: &Path, day: UtcDay) -> CloseOutcome {
    close_day(&CloseRequest {
        journal_root: journal,
        store_root: store,
        endpoints,
        venue: VENUE,
        day,
        quiet_ns: QUIET_NS,
    })
    .unwrap()
}

pub fn closed(journal: &Path, store: &Path, day: UtcDay) -> CloseReport {
    match close(journal, store, day) {
        CloseOutcome::Closed(report) => *report,
        CloseOutcome::NotReady(why) => panic!("{why:?}"),
    }
}

/// Runs one collector process during `[from, to)` on the order books of the symbols that have one. After each
/// connection to Binance the whole book is requested, and every 20 seconds again as long as the book is not whole,
/// which is what the watcher's reconnects lead to.
pub fn collect_books(
    endpoint: &str,
    root: &Path,
    market: &Market,
    (from, to): (TsNs, TsNs),
    faults: Vec<Fault>,
    lag: u64,
) {
    let clock = SimClock::starting_at(from);
    let mut exchange = SimExchange::new(market.clone(), clock.clone(), faults).with_snapshot_lag(lag, lag);
    let streams: Vec<StreamKey> = market
        .depths
        .iter()
        .map(|d| d.symbol.clone())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .map(|symbol| StreamKey::new(market.venue, Channel::Depth, symbol))
        .collect();
    let codec = codec_for(market.venue);
    let mut session = Session::new(codec, streams.clone(), SessionConfig::default());
    let mut writer = JournalWriter::new(root, endpoint, small_chunks());
    let budget =
        SharedBudget::new(BudgetConfig { official_limit: Some(2_400), window_ns: 60 * time::NS_PER_S });
    let mut record = |entry: JournalEntry| writer.append(&entry);
    record(session.started(clock.now())).unwrap();
    Fetcher { http: &mut exchange, clock: &clock, budget: &budget }
        .contract_sizes(codec, &streams, &mut record)
        .unwrap();
    let hooks_stop = || false;
    let hooks = Hooks::alone(&hooks_stop);
    let mut request_at: Option<TsNs> = None;
    let mut was_open = false;
    while clock.now() < to {
        step_once(&mut session, &clock, &mut exchange, &mut record, &hooks).unwrap();
        let now = clock.now();
        if session.is_open() && !was_open {
            request_at = Some(now.plus_s(2));
        }
        was_open = session.is_open();
        if market.venue == Venue::BinanceUsdm && session.is_open() && request_at.is_some_and(|at| at <= now) {
            let symbols: Vec<Symbol> = streams.iter().map(|s| s.symbol.clone()).collect();
            let requests = codec.book_requests(&symbols);
            Fetcher { http: &mut exchange, clock: &clock, budget: &budget }
                .fetch(requests, &mut record)
                .unwrap();
            request_at = Some(clock.now().plus_s(20));
        }
    }
}
