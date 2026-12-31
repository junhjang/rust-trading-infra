//! The funding rates that were streamed against the ones that the exchange settled.

#![allow(clippy::unwrap_used)]

use std::path::PathBuf;
use tp_collector::*;
use tp_journal::{DayFiles, JournalConfig, JournalWriter};
use tp_normalize::codec_for;
use tp_ops::*;
use tp_schema::*;
use tp_store::{Catalog, Dataset};
use tp_synth::*;

const VENUE: Venue = Venue::BinanceUsdm;
const JOURNAL: &str = "binance_usdm_ws";

fn day(n: i32) -> UtcDay {
    UtcDay(20_458 + n)
}

struct Bench {
    root: tempfile::TempDir,
    symbols: Vec<Symbol>,
    clock: SimClock,
    exchange: SimExchange,
    budget: SharedBudget,
}

/// Collects marks from 22:00 of day 0 until shortly after the start of day 3, so days 1 and 2 are complete.
fn bench(faults: Vec<Fault>) -> Bench {
    bench_from(faults, day(0).start())
}

/// Like [`bench`], but before `marks_from` only trades are collected.
fn bench_from(faults: Vec<Fault>, marks_from: TsNs) -> Bench {
    let spec = default_symbols()[1].clone();
    let (from, to) = (day(0).start().plus_s(22 * 3_600), day(3).start().plus_s(300));
    let market = Market::generate(5, VENUE, std::slice::from_ref(&spec), from, to);
    let clock = SimClock::starting_at(from.plus_s(-1));
    let exchange = SimExchange::new(market, clock.clone(), faults);
    let budget =
        SharedBudget::new(BudgetConfig { official_limit: Some(2_400), window_ns: time::NS_PER_MINUTE });
    let mut bench =
        Bench { root: tempfile::tempdir().unwrap(), symbols: vec![spec.symbol], clock, exchange, budget };
    let marks_from = marks_from.max(from.plus_s(60));
    bench.collect(&[Channel::Trades], marks_from);
    bench.collect(&[Channel::Trades, Channel::Marks], to);
    DayFiles::new(&bench.path("journal"), JOURNAL, day(3)).write_seal().unwrap();
    bench
}

impl Bench {
    fn collect(&mut self, channels: &[Channel], until: TsNs) {
        let streams = channels.iter().map(|c| StreamKey::new(VENUE, *c, self.symbols[0].clone()));
        let mut session = Session::new(codec_for(VENUE), streams.collect(), SessionConfig::default());
        let mut writer = JournalWriter::new(&self.path("journal"), JOURNAL, JournalConfig::default());
        let stop = || self.clock.now() >= until;
        run(&mut session, &self.clock, &mut self.exchange, |e| writer.append(&e), &Hooks::alone(&stop))
            .unwrap();
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    /// Finishes the days before `n`, too, and returns the status of day `n`.
    fn finish(&mut self, n: i32, fetch: bool) -> DayStatus {
        (0..n).for_each(|before| _ = self.finish_day(before, fetch));
        self.finish_day(n, fetch)
    }

    fn finish_day(&mut self, n: i32, fetch: bool) -> DayStatus {
        let (journal, store) = (self.path("journal"), self.path("store"));
        let job = DailyJob {
            journal_root: &journal,
            store_root: &store,
            venue: VENUE,
            endpoints: &[JOURNAL],
            bars_endpoint: "binance_usdm_bars",
            backfill_endpoint: "binance_usdm_backfill",
            instruments_endpoint: "binance_usdm_instruments",
            symbols: &self.symbols,
            quiet_ns: time::NS_PER_MINUTE,
            replica: None,
            raw_days: None,
        };
        let mut fetcher = Fetcher { http: &mut self.exchange, clock: &self.clock, budget: &self.budget };
        job.finish(day(n), fetch.then_some(&mut fetcher)).unwrap().status
    }

    fn stored(&self, n: i32) -> Vec<Settlement> {
        let catalog = Catalog::new(self.path("store"));
        catalog.rows(VENUE, day(n), &self.symbols[0]).unwrap().collect::<Result<_, _>>().unwrap()
    }
}

#[test]
fn a_streamed_rate_equal_to_the_settled_one_is_a_match() {
    let mut bench = bench(vec![]);
    let status = bench.finish(1, true);
    assert_eq!(status.problems(), [""; 0]);
    assert_eq!(status.fundings, [(FundingVerdict::Match, 3)].into());
    let rows = bench.stored(1);
    assert_eq!(rows.len(), 6, "three times, each with the streamed and the settled rate");
    for pair in rows.chunks(2) {
        assert_eq!(
            (pair[0].funding_time, pair[0].source),
            (pair[1].funding_time, SettlementSource::Official)
        );
        assert_eq!(pair[0].rate, pair[1].rate);
    }
}

/// The settled rate of midnight is streamed on the day before. A day that is not closed does not need it.
#[test]
fn the_rate_for_midnight_comes_from_the_day_before() {
    let mut bench = bench(vec![]);
    let status = bench.finish(1, true);
    let midnight = day(1).start();
    let streamed = bench
        .stored(1)
        .into_iter()
        .find(|r| r.funding_time == midnight && r.source == SettlementSource::Stream);
    assert!(streamed.unwrap().ts_recv < midnight);
    assert_eq!(status.fundings[&FundingVerdict::Match], 3);
}

#[test]
fn no_rate_during_a_gap_is_explained_by_the_gap() {
    let outage = Fault::Outage {
        from: day(1).start().plus_s(7 * 3_600 + 3_000),
        to: day(1).start().plus_s(8 * 3_600 + 600),
    };
    let mut bench = bench(vec![outage]);
    let status = bench.finish(1, true);
    assert_eq!(status.problems(), [""; 0]);
    assert_eq!(status.fundings[&FundingVerdict::Match], 2);
    assert_eq!(status.fundings[&FundingVerdict::ExplainedByGap], 1);
}

#[test]
fn a_day_finished_without_requests_has_no_comparison_and_no_problem() {
    let mut bench = bench(vec![]);
    let status = bench.finish(1, false);
    assert!(status.fundings.is_empty() && status.problems().is_empty());
    assert!(bench.stored(1).iter().all(|r| r.source == SettlementSource::Stream));
    let catalog = Catalog::new(bench.path("store"));
    assert!(catalog.manifest(Dataset::Funding, VENUE, day(1)).unwrap().is_some());
}

#[test]
fn a_refused_request_is_named_and_the_day_has_no_verdicts() {
    let refuse = Fault::HttpStatus { status: 400, retry_after_s: None, times: 1_000 };
    let mut bench = bench(vec![refuse]);
    let status = bench.finish(1, true);
    assert!(status.fundings.is_empty());
    assert!(status.unusable.keys().any(|k| k.contains("fundingRate")), "{:?}", status.unusable);
}

/// The first day with marks has message kinds and a table that no earlier day has. That is no change of format.
#[test]
fn the_first_day_with_marks_is_no_change_of_format() {
    let mut bench = bench_from(vec![], day(1).start().plus_s(6 * 3_600));
    let status = bench.finish(1, true);
    assert!(status.format.passed);
    assert_eq!(status.problems(), [""; 0]);
    assert!(status.fundings.values().sum::<u32>() > 0);
}

/// The rate for the next funding time is streamed long before the exchange settles it.
#[test]
fn a_time_that_is_not_over_when_collection_ends_has_no_settled_rate_and_no_problem() {
    let mut bench = bench(vec![]);
    let status = bench.finish(3, true);
    assert_eq!(status.problems(), [""; 0]);
    assert_eq!(status.fundings, [(FundingVerdict::Match, 1)].into(), "only midnight is over");
}
