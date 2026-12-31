//! A full day: injects faults and checks that the quality report shows them.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use tp_collector::*;
use tp_journal::{DayFiles, JournalConfig, JournalWriter};
use tp_normalize::codec_for;
use tp_quality::*;
use tp_schema::*;
use tp_store::*;
use tp_synth::*;

const WS: &str = "ws";
const BARS: &str = "bars";
const QUIET_NS: i64 = 60 * time::NS_PER_S;

fn day() -> UtcDay {
    "2026-01-05".parse().unwrap()
}

fn at_minute(n: i64) -> TsNs {
    day().start().plus_s(60 * n)
}

struct Outcome {
    quality: DayQuality,
    close: CloseReport,
    shape: Shape,
    root: tempfile::TempDir,
}

/// Two minutes into the next day.
fn the_end() -> TsNs {
    day().end().plus_s(120)
}

fn specs(venue: Venue) -> Vec<SymbolSpec> {
    default_symbols().into_iter().filter(|s| s.venue == venue).collect()
}

fn one_day(venue: Venue, faults: Vec<Fault>, fetch_bars: bool) -> Outcome {
    let market = Market::generate(5, venue, &specs(venue), day().start(), the_end());
    play(market, faults, fetch_bars, true)
}

fn budget() -> SharedBudget {
    SharedBudget::new(BudgetConfig { official_limit: Some(2_400), window_ns: time::NS_PER_MINUTE })
}

/// Collects one day, closes it, fetches the official bars of the next day and compares.
fn play(market: Market, faults: Vec<Fault>, fetch_bars: bool, close_next_day: bool) -> Outcome {
    let root = tempfile::tempdir().unwrap();
    let (journal, store) = (root.path().join("journal"), root.path().join("store"));
    let (venue, end) = (market.venue, the_end());
    let specs = specs(venue);
    // Starts shortly before midnight, so that it is already receiving when the day begins.
    let start = day().start().plus_s(-1);
    let clock = SimClock::starting_at(start);
    let mut exchange = SimExchange::new(market, clock.clone(), faults);
    let streams: Vec<_> = specs
        .iter()
        .flat_map(|s| [Channel::Trades, Channel::Quotes].map(|c| StreamKey::new(venue, c, s.symbol.clone())))
        .collect();
    let mut writer = JournalWriter::new(&journal, WS, JournalConfig::default());
    Fetcher { http: &mut exchange, clock: &clock, budget: &budget() }
        .contract_sizes(codec_for(venue), &streams, |e| writer.append(&e))
        .unwrap();
    let mut session = Session::new(codec_for(venue), streams, SessionConfig::default());
    let stop = || clock.now() >= end;
    run(&mut session, &clock, &mut exchange, |e| writer.append(&e), &Hooks::alone(&stop)).unwrap();

    if fetch_bars {
        let mut writer = JournalWriter::new(&journal, BARS, JournalConfig::default());
        let budget = budget();
        let mut fetcher = Fetcher { http: &mut exchange, clock: &clock, budget: &budget };
        for spec in &specs {
            let day = (day().start(), day().end());
            fetcher.official_bars(codec_for(venue), &spec.symbol, day, |e| writer.append(&e)).unwrap();
        }
    }
    let close = |day| {
        let request = CloseRequest {
            journal_root: &journal,
            store_root: &store,
            endpoints: &[WS],
            venue,
            day,
            quiet_ns: QUIET_NS,
        };
        let CloseOutcome::Closed(close) = close_day(&request).unwrap() else { panic!() };
        close
    };
    close(day().prev());
    let closed = close(day());
    if close_next_day {
        DayFiles::new(&journal, WS, day().next()).write_seal().unwrap();
        close(day().next());
    }
    let (quality, _) =
        reconcile_day(&Catalog::new(&store), &journal, BARS, venue, day(), &BTreeMap::new()).unwrap();
    let shape = load_shape(&journal, WS, venue, day(), &ShapeLimits::default()).unwrap();
    Outcome { quality, close: *closed, shape, root }
}

/// Runs each exchange in parallel.
fn on_each_venue(check: impl Fn(Venue) + Sync) {
    let check = &check;
    std::thread::scope(|scope| {
        for venue in Venue::ALL {
            scope.spawn(move || check(venue));
        }
    });
}

#[test]
fn a_clean_day_matches_the_exchange_minute_by_minute() {
    on_each_venue(|venue| {
        let outcome = one_day(venue, vec![], true);
        let catalog = Catalog::new(outcome.root.path().join("store"));
        let stored = catalog.symbols::<Bar>(venue, day()).unwrap();
        assert_eq!(stored, catalog.symbols::<Arrived<Trade>>(venue, day()).unwrap(), "{venue}: stored bars");
        let got = outcome.quality;
        assert_eq!(got.count(MinuteVerdict::Unexplained), 0, "{venue}: {:?}", got.symbols);
        assert_eq!(got.count(MinuteVerdict::Unknown), 0, "{venue}");
        assert_eq!(got.count(MinuteVerdict::Match) + got.count(MinuteVerdict::NoTrade), 2 * 1_440, "{venue}");
        assert!(got.count(MinuteVerdict::NoTrade) > 100, "a rarely traded symbol has minutes without trades");
    });
}

/// The last trade of the day, at 23:59:59.995, reaches the collector at 00:00:00.003.
fn market_with_a_trade_across_midnight(venue: Venue) -> (Market, Symbol) {
    let mut market = Market::generate(5, venue, &specs(venue), day().start(), the_end());
    let busy = specs(venue)[0].symbol.clone();
    let mut of_busy =
        market.trades.iter_mut().filter(|t| t.symbol == busy).skip_while(|t| t.ts_event < at_minute(1_439));
    let late = of_busy.next().unwrap();
    (late.ts_event, late.arrives) = (day().end().plus_ms(-5), day().end().plus_ms(3));
    for next in of_busy {
        next.ts_event = next.ts_event.max(day().end().plus_ms(10));
        next.arrives = next.arrives.max(day().end().plus_ms(20));
    }
    (market, busy)
}

/// It is stored on the day it arrived, but counts in the bar of the day it happened.
#[test]
fn a_trade_that_arrives_after_midnight_counts_in_the_bar_before_midnight() {
    on_each_venue(|venue| {
        let (market, busy) = market_with_a_trade_across_midnight(venue);
        let got = play(market, vec![], true, true).quality;
        assert_eq!(got.symbols[&busy].unexplained, [], "{venue}");
        assert_eq!(got.count(MinuteVerdict::Unknown), 0, "{venue}");
    });
}

/// Until the next day is closed, the last minute may still lack trades. That is not a mismatch.
#[test]
fn the_last_minute_is_unknown_until_the_next_day_is_closed() {
    let (market, busy) = market_with_a_trade_across_midnight(Venue::Okx);
    let got = play(market, vec![], true, false).quality;
    assert_eq!(got.symbols[&busy].unexplained, []);
    assert_eq!(got.symbols[&busy].count(MinuteVerdict::Unknown), 1);
}

#[test]
fn faults_show_up_as_explained_minutes_and_nothing_is_left_unexplained() {
    on_each_venue(|venue| {
        let busy = default_symbols().into_iter().find(|s| s.venue == venue).unwrap().symbol;
        let faults = vec![
            Fault::Outage { from: at_minute(100), to: at_minute(105) },
            Fault::DropTrades { symbol: busy.clone(), from: at_minute(300), to: at_minute(303) },
            Fault::Freeze { from: at_minute(600), to: at_minute(620) },
        ];
        let got = one_day(venue, faults, true).quality;
        assert_eq!(got.count(MinuteVerdict::Unexplained), 0, "{venue}: {:?}", got.symbols);
        let explained = got.symbols[&busy].count(MinuteVerdict::ExplainedByGap);
        assert!((8..=14).contains(&explained), "{venue}: {explained} minutes");
    });
}

#[test]
fn without_official_bars_every_minute_is_unknown_not_fine() {
    let got = one_day(Venue::Okx, vec![], false).quality;
    assert_eq!(got.count(MinuteVerdict::Unknown), 2 * 1_440);
}

#[test]
fn a_renamed_field_fails_the_shape_check_and_an_ordinary_day_passes() {
    let venue = Venue::BinanceUsdm;
    let limits = ShapeLimits::default();
    let usual = one_day(venue, vec![], false);
    let same = ShapeCheck {
        today: &usual.shape,
        baseline: Some(&usual.shape),
        unparsed: usual.close.stats.unparsed,
        rows: &[("trades".into(), 1_000, vec![900, 1_100, 1_050])],
    };
    assert_eq!(check_shape(&same, &limits), ShapeReport { passed: true, problems: vec![] });

    let faults = vec![Fault::RenamePrice { from: at_minute(5) }, Fault::UnknownMessage { at: at_minute(7) }];
    let changed = one_day(venue, faults, false);
    let check = ShapeCheck {
        today: &changed.shape,
        baseline: Some(&usual.shape),
        unparsed: changed.close.stats.unparsed,
        rows: &[("trades".into(), 3, vec![900, 1_100, 1_050])],
    };
    let report = check_shape(&check, &limits);
    assert!(!report.passed);
    let expected = |p: &ShapeProblem| match p {
        ShapeProblem::Unparsed { count } => *count > 1_000,
        ShapeProblem::NewKind { kind } => kind == "venueNotice",
        ShapeProblem::KeysChanged { kind, added, removed } => {
            kind == "aggTrade" && added == &["price:string"] && removed.is_empty()
        }
        ShapeProblem::RowCount { today: 3, usual: 1_050, .. } => true,
        ShapeProblem::RowCount { .. } => false,
    };
    assert_eq!(report.problems.len(), 4, "{:?}", report.problems);
    assert!(report.problems.iter().all(expected), "{:?}", report.problems);
}
