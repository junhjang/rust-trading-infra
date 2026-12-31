//! Several days of collection, finished one after the other, with failures in between.

#![allow(clippy::unwrap_used)]

use std::path::PathBuf;
use tp_collector::*;
use tp_journal::{DayFiles, JournalConfig, JournalWriter, list_days};
use tp_normalize::codec_for;
use tp_ops::*;
use tp_quality::MinuteVerdict;
use tp_schema::*;
use tp_store::{Arrived, Catalog, Dataset, Manifest};
use tp_synth::*;

const VENUE: Venue = Venue::BinanceUsdm;
const JOURNAL: &str = "binance_usdm_ws";
const BARS: &str = "binance_usdm_bars";
const BACKFILL: &str = "binance_usdm_backfill";
const INSTRUMENTS: &str = "binance_usdm_instruments";

fn day(n: i32) -> UtcDay {
    UtcDay(20_458 + n)
}

struct Bench {
    root: tempfile::TempDir,
    symbols: Vec<Symbol>,
    clock: SimClock,
    exchange: SimExchange,
    budget: SharedBudget,
    use_replica: bool,
}

/// Collects one quiet symbol from the evening of day 0 until shortly after the start of day 3.
fn bench(faults: Vec<Fault>) -> Bench {
    bench_until(day(3), faults)
}

fn bench_until(last: UtcDay, faults: Vec<Fault>) -> Bench {
    let spec = default_symbols()[1].clone();
    let (from, to) = (day(0).start().plus_s(20 * 3_600), last.start().plus_s(300));
    let market = Market::generate(3, VENUE, std::slice::from_ref(&spec), from, to);
    let clock = SimClock::starting_at(from.plus_s(-1));
    let exchange = SimExchange::new(market, clock.clone(), faults);
    let budget = budget();
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("replica")).unwrap();
    let mut bench = Bench { root, symbols: vec![spec.symbol], clock, exchange, budget, use_replica: true };
    bench.collect_until(to);
    bench
}

fn budget() -> SharedBudget {
    SharedBudget::new(BudgetConfig { official_limit: Some(2_400), window_ns: time::NS_PER_MINUTE })
}

impl Bench {
    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn collect_until(&mut self, to: TsNs) {
        let symbol = &self.symbols[0];
        let streams = [Channel::Trades, Channel::Quotes].map(|c| StreamKey::new(VENUE, c, symbol.clone()));
        let mut session = Session::new(codec_for(VENUE), streams.into(), SessionConfig::default());
        let mut writer = JournalWriter::new(&self.path("journal"), JOURNAL, JournalConfig::default());
        let stop = || self.clock.now() >= to;
        let hooks = Hooks::alone(&stop);
        run(&mut session, &self.clock, &mut self.exchange, |e| writer.append(&e), &hooks).unwrap();
    }

    fn job<T>(&mut self, work: impl FnOnce(DailyJob, &mut Fetcher) -> T) -> T {
        let (journal, store, replica) = (self.path("journal"), self.path("store"), self.path("replica"));
        let job = DailyJob {
            journal_root: &journal,
            store_root: &store,
            venue: VENUE,
            endpoints: &[JOURNAL],
            bars_endpoint: BARS,
            backfill_endpoint: BACKFILL,
            instruments_endpoint: INSTRUMENTS,
            symbols: &self.symbols,
            quiet_ns: time::NS_PER_MINUTE,
            replica: self.use_replica.then_some(replica.as_path()),
            raw_days: Some(1),
        };
        let mut fetcher = Fetcher { http: &mut self.exchange, clock: &self.clock, budget: &self.budget };
        work(job, &mut fetcher)
    }

    /// Returns the days that were deleted.
    fn delete_old_raw(&mut self, today: i32) -> Vec<UtcDay> {
        let decisions = self.job(|job, _| job.delete_old_raw(day(today)).unwrap());
        decisions.into_iter().filter(|(_, d)| d.keep.is_empty()).map(|(_, d)| d.day).collect()
    }

    /// Fills the second half of the last raw file of a day with zeros.
    fn damage(&self, endpoint: &str, n: i32) {
        let path = DayFiles::new(&self.path("journal"), endpoint, day(n)).segments().unwrap().pop().unwrap();
        let mut bytes = std::fs::read(&path).unwrap();
        let middle = bytes.len() / 2;
        bytes[middle..].fill(0);
        std::fs::write(&path, bytes).unwrap();
    }

    /// Leaves the day as another version would have: its tables of trades have another form.
    fn make_old(&self, n: i32) {
        let quotes = {
            let manifest = self.manifest(Dataset::Market, n).unwrap();
            manifest.files.into_iter().find(|f| f.table == "quotes").unwrap().path
        };
        for dataset in [Dataset::Market, Dataset::Backfill] {
            let Some(mut manifest) = self.manifest(dataset, n) else { continue };
            manifest.schema_version = "1.0.0".into();
            let trades = manifest.files.iter_mut().filter(|f| f.table.starts_with("trades"));
            trades.for_each(|file| file.path = quotes.clone());
            let path = Manifest::path(&self.path("store"), dataset, VENUE, day(n));
            std::fs::write(path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        }
    }

    fn manifest(&self, dataset: Dataset, n: i32) -> Option<Manifest> {
        Catalog::new(self.path("store")).manifest(dataset, VENUE, day(n)).unwrap()
    }

    fn status(&self, n: i32) -> DayStatus {
        DayStatus::load(&self.path("store"), VENUE, day(n)).unwrap().unwrap()
    }
}

#[test]
fn finished_days_are_checked_replicated_and_then_their_raw_data_goes() {
    let mut bench = bench(vec![]);
    bench.job(|job, fetcher| {
        assert_eq!(job.due().unwrap(), [day(0), day(1), day(2)], "day 3 is still being collected");
        for day in job.due().unwrap() {
            job.finish(day, Some(fetcher)).unwrap();
        }
        assert_eq!(job.due().unwrap(), []);
    });
    for n in 0..3 {
        let status = bench.status(n);
        assert_eq!(status.problems(), [""; 0], "day {n}");
        assert!(status.replicated && status.minutes[&MinuteVerdict::Match] > 100);
        let delay_us = status.trade_delay.p50_ns.unwrap() / 1_000;
        assert!(
            status.trade_delay.count > 100 && (500..=2_500).contains(&delay_us),
            "{:?}",
            status.trade_delay
        );
        let unknown = status.minutes.get(&MinuteVerdict::Unknown).copied().unwrap_or(0);
        assert!(unknown == 0 || n == 2, "the last minute of a day is known once the next day is closed");
    }
    assert_eq!([0, 1].map(|n| bench.status(n).tables.len()), [0, 2], "day 0 began in the evening");

    assert_eq!(bench.delete_old_raw(3), [day(0), day(1)]);
    assert_eq!(list_days(&bench.path("journal"), JOURNAL).unwrap(), [day(2), day(3)]);
    assert_eq!(bench.job(|job, _| job.due().unwrap()), [], "deleting raw data leaves nothing to do");
}

/// The collector is offline for two hours around midnight, and later misses trades without any sign.
#[test]
fn missing_trades_are_requested_again_and_complete_the_bars() {
    let midnight = day(1).start();
    let offline = Fault::Outage { from: midnight.plus_s(-3_600), to: midnight.plus_s(3_600) };
    let symbol = default_symbols()[1].symbol.clone();
    let dropped = Fault::DropTrades { symbol, from: midnight.plus_s(40_000), to: midnight.plus_s(42_000) };
    let mut bench = bench_until(day(2), vec![offline, dropped]);
    let incomplete = bench.job(|job, _| {
        job.finish(day(0), None).unwrap();
        job.finish(day(1), None).unwrap().status
    });
    assert!(incomplete.missing_trades > 100 && incomplete.backfilled_trades == 0);

    bench.job(|job, fetcher| {
        job.finish(day(0), Some(fetcher)).unwrap();
        job.finish(day(1), Some(fetcher)).unwrap();
    });
    for n in 0..2 {
        let status = bench.status(n);
        assert_eq!(status.backfilled_trades, status.missing_trades, "day {n}");
        let differ = [MinuteVerdict::ExplainedByGap, MinuteVerdict::Unexplained]
            .map(|v| status.minutes.get(&v).copied().unwrap_or(0));
        assert_eq!(differ, [0, 0], "day {n}: {:?}", status.minutes);
    }
    let journal = bench.path("journal");
    let files = || DayFiles::new(&journal, BACKFILL, day(2)).segments().unwrap();
    let before = files();
    assert_eq!(before.len(), 1);
    bench.job(|job, fetcher| job.finish(day(1), Some(fetcher)).unwrap());
    assert_eq!(files(), before, "what was answered is not requested again");
}

/// Binance has the trades of the last 48 hours only. The minutes stay explained by the gap.
#[test]
fn trades_that_are_too_old_stay_missing_and_do_not_hold_up_the_day() {
    let symbol = default_symbols()[1].symbol.clone();
    let from = day(0).start().plus_s(22 * 3_600);
    let dropped = Fault::DropTrades { symbol, from, to: from.plus_s(1_800) };
    let mut bench = bench(vec![dropped]);
    let status = bench.job(|job, fetcher| job.finish(day(0), Some(fetcher)).unwrap().status);
    assert!(status.missing_trades > 0 && status.backfilled_trades == 0);
    assert!(status.minutes[&MinuteVerdict::ExplainedByGap] > 0);
    assert_eq!(status.minutes.get(&MinuteVerdict::Unexplained), None);
}

/// The exchange changes the tick size from day 1 to day 2.
#[test]
fn the_rules_of_the_symbols_are_requested_once_a_day_and_stored() {
    let mut bench = bench_until(day(1), vec![]);
    let spec = default_symbols()[1].clone();
    let (journal, catalog) = (bench.path("journal"), Catalog::new(bench.path("store")));
    let known = |n: i32| catalog.instrument(VENUE, &spec.symbol, day(n)).unwrap();
    let refresh = |bench: &mut Bench, n: i32| {
        bench.job(|job, fetcher| job.refresh_instruments(day(n), fetcher).unwrap())
    };
    for _ in 0..2 {
        assert_eq!(refresh(&mut bench, 1), [], "nothing was known before");
        assert_eq!(DayFiles::new(&journal, INSTRUMENTS, day(1)).segments().unwrap().len(), 1);
    }
    let first = known(1).unwrap();
    assert_eq!((first.tick, first.lot.to_string()), (spec.tick, "0.001".into()));
    assert_eq!(first.min_notional, Some(Price::parse("5").unwrap()));

    DayFiles::new(&journal, JOURNAL, day(1)).write_seal().unwrap();
    bench.job(|job, _| job.due().unwrap().into_iter().for_each(|d| drop(job.finish(d, None).unwrap())));
    let manifest = catalog.manifest(Dataset::Reference, VENUE, day(1)).unwrap().unwrap();
    assert_eq!((manifest.revision, manifest.inputs.len(), manifest.files.len()), (1, 1, 1));
    assert!(bench.path("replica").join(&manifest.files[0].path).exists());

    let mut market = bench.exchange.market().clone();
    let tick = Price::parse("0.0001").unwrap();
    market.ticks.insert(spec.symbol.clone(), tick);
    bench.exchange = SimExchange::new(market, bench.clock.clone(), vec![]);
    bench.clock.advance_to(day(2).start().plus_s(30));
    let changed = refresh(&mut bench, 2);
    let [(old, new)] = changed.as_slice() else { panic!("{changed:?}") };
    assert_eq!((old, new.tick), (&first, tick));
    assert_eq!((known(1), known(2).unwrap().tick), (Some(first.clone()), tick));
}

/// A mistake in the configuration, or a symbol that the exchange has taken off its list. Binance leaves it out,
/// and OKX refuses the request.
#[test]
fn a_symbol_that_is_not_listed_is_named_and_the_others_are_stored() {
    let now = day(1).start().plus_s(60);
    for (venue, unknown, why) in [
        (Venue::BinanceUsdm, "NOPEUSDT", "binance_usdm does not list NOPEUSDT"),
        (Venue::Okx, "NOPE-USDT-SWAP", "rejected by the exchange: 51001"),
    ] {
        let (root, clock) = (tempfile::tempdir().unwrap(), SimClock::starting_at(now));
        let market = Market::generate(3, venue, &default_symbols(), now, now.plus_s(60));
        let mut exchange = SimExchange::new(market, clock.clone(), vec![]);
        let specs = default_symbols().into_iter().filter(|s| s.venue == venue);
        let listed: Vec<Symbol> = specs.map(|s| s.symbol).collect();
        let symbols = [vec![unknown.into()], listed.clone()].concat();
        let (journal, store) = (root.path().join("journal"), root.path().join("store"));
        let job = DailyJob {
            journal_root: &journal,
            store_root: &store,
            venue,
            endpoints: &[],
            bars_endpoint: BARS,
            backfill_endpoint: BACKFILL,
            instruments_endpoint: INSTRUMENTS,
            symbols: &symbols,
            quiet_ns: time::NS_PER_MINUTE,
            replica: None,
            raw_days: None,
        };
        let budget = budget();
        let mut fetcher = Fetcher { http: &mut exchange, clock: &clock, budget: &budget };
        for _ in 0..2 {
            let error = job.refresh_instruments(day(1), &mut fetcher).unwrap_err();
            assert!(error.why.contains(why), "{error}");
        }
        let files = DayFiles::new(&journal, INSTRUMENTS, day(1)).segments().unwrap();
        assert_eq!(files.len(), 1, "answered requests are not made again");
        assert_eq!(Catalog::new(&store).symbols::<InstrumentSnapshot>(venue, day(1)).unwrap(), listed);
    }
}

/// The connection is fine and quotes keep coming, but the exchange sends no trades. Only a look at the usual
/// number of rows shows it on the same day.
#[test]
fn a_stream_that_is_silent_all_day_is_reported() {
    let silent = Fault::DropTrades {
        symbol: default_symbols()[1].symbol.clone(),
        from: day(2).start(),
        to: day(3).start(),
    };
    let mut bench = bench(vec![silent]);
    bench.job(|job, _| job.due().unwrap().into_iter().for_each(|d| drop(job.finish(d, None).unwrap())));
    assert_eq!(bench.status(1).problems(), [""; 0]);
    let problems = bench.status(2).problems();
    assert!(problems.len() == 1 && problems[0].starts_with("0 rows of trades/XYZUSDT"), "{problems:?}");
}

/// The replica is set up after some days were finished. Those days are copied without being worked on again.
#[test]
fn days_finished_before_the_replica_was_set_up_are_copied_later() {
    let mut bench = bench(vec![]);
    bench.use_replica = false;
    bench.job(|job, fetcher| {
        job.due().unwrap().into_iter().for_each(|d| drop(job.finish(d, Some(fetcher)).unwrap()))
    });
    assert!((0..3).all(|n| !bench.status(n).replicated));
    let requested = |bench: &Bench| std::fs::read_dir(bench.path("journal")).unwrap().count();
    let (before, store) = (requested(&bench), Catalog::new(bench.path("store")));
    let revisions: Vec<_> = (0..3).map(|n| store.manifest(Dataset::Market, VENUE, day(n)).unwrap()).collect();
    assert_eq!(bench.job(|job, _| job.replicate_finished()), (vec![], vec![]), "no replica");

    bench.use_replica = true;
    // Other content where the copy of one day belongs.
    let quotes = |m: &tp_store::Manifest| m.files.iter().find(|f| f.table == "quotes").unwrap().path.clone();
    let there = bench.path("replica").join(quotes(&revisions[1].clone().unwrap()));
    std::fs::create_dir_all(there.parent().unwrap()).unwrap();
    std::fs::write(&there, b"other").unwrap();
    let (copied, failed) = bench.job(|job, _| job.replicate_finished());
    assert_eq!(copied.iter().map(|s| s.day).collect::<Vec<_>>(), [day(0), day(2)], "{failed:?}");
    assert!(failed.len() == 1 && failed[0].why.starts_with(&day(1).to_string()), "{failed:?}");
    assert!(bench.status(0).replicated && !bench.status(1).replicated && bench.status(2).replicated);

    std::fs::remove_file(&there).unwrap();
    let (copied, failed) = bench.job(|job, _| job.replicate_finished());
    assert_eq!((copied.len(), failed.len()), (1, 0));
    assert_eq!(bench.job(|job, _| job.replicate_finished()), (vec![], vec![]), "nothing is left");

    // The disk is replaced by an empty one.
    std::fs::remove_dir_all(bench.path("replica")).unwrap();
    assert_eq!(bench.job(|job, _| job.replicate_finished()), (vec![], vec![]), "it is not mounted");
    std::fs::create_dir(bench.path("replica")).unwrap();
    let (copied, failed) = bench.job(|job, _| job.replicate_finished());
    assert_eq!((copied.len(), failed), (3, vec![]));
    assert_eq!(bench.job(|job, _| job.replicate_finished()), (vec![], vec![]));
    assert_eq!(bench.job(|job, _| job.due().unwrap()), []);
    let after: Vec<_> = (0..3).map(|n| store.manifest(Dataset::Market, VENUE, day(n)).unwrap()).collect();
    assert_eq!((requested(&bench), after), (before, revisions), "the days were not worked on again");
    assert_eq!(bench.delete_old_raw(3), [day(0), day(1)]);
}

/// The backup disk is not mounted. Creating its directory would put the copy on the same disk as the original.
#[test]
fn a_missing_replica_directory_is_an_error_and_no_raw_data_is_deleted() {
    let mut bench = bench(vec![]);
    std::fs::remove_dir(bench.path("replica")).unwrap();
    bench.job(|job, _| {
        let error = job.finish(day(0), None).unwrap_err();
        assert_eq!(error.step, "replicate");
        assert_eq!(job.due().unwrap()[0], day(0));
    });
    assert_eq!(bench.delete_old_raw(9), []);
    assert!(!bench.path("replica").exists());
}

/// Collection ends five minutes into day 3. Its gaps say that it has few rows because it is not complete.
#[test]
fn a_day_that_was_not_collected_to_the_end_is_not_compared_by_row_count() {
    let mut bench = bench(vec![]);
    DayFiles::new(&bench.path("journal"), JOURNAL, day(3)).write_seal().unwrap();
    bench.job(|job, _| job.due().unwrap().into_iter().for_each(|d| drop(job.finish(d, None).unwrap())));
    assert!(bench.status(3).tables.is_empty());
    assert_eq!(bench.status(3).problems(), [""; 0]);
}

/// The exchange answers 500 to every attempt for the first request.
#[test]
fn a_failed_step_is_named_and_done_again() {
    let refused = Fault::HttpStatus { status: 500, retry_after_s: None, times: 4 };
    let mut bench = bench(vec![refused]);
    bench.job(|job, fetcher| {
        let error = job.finish(day(0), Some(fetcher)).unwrap_err();
        assert_eq!(error.step, "fetch official bars");
        assert!(error.why.contains("HTTP 500 slow down"), "{error}");
        assert_eq!(job.due().unwrap()[0], day(0));
    });
    assert_eq!(bench.delete_old_raw(9), [], "nothing is deleted before the day is finished");
    bench.job(|job, fetcher| {
        job.finish(day(0), Some(fetcher)).unwrap();
        assert_eq!(job.due().unwrap()[0], day(1));
    });
}

/// Somebody closes the day by hand, and the result is a different one, for example after a fix in the parser.
#[test]
fn a_day_that_was_closed_again_with_another_result_is_checked_again() {
    let mut bench = bench(vec![]);
    bench.job(|job, _| job.finish(day(0), None).unwrap());
    let path = bench.path("store").join(format!("manifest/market/venue={VENUE}/date={}.json", day(0)));
    let text = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, text.replace("\"revision\": 1", "\"revision\": 2")).unwrap();
    assert_eq!(bench.job(|job, _| job.due().unwrap())[0], day(0));
}

/// `tp collect` can seal a day and later add to it.
#[test]
fn a_day_that_got_more_data_is_finished_again() {
    let mut bench = bench(vec![]);
    let today = day(3);
    DayFiles::new(&bench.path("journal"), JOURNAL, today).write_seal().unwrap();
    bench.job(|job, _| job.due().unwrap().into_iter().for_each(|d| drop(job.finish(d, None).unwrap())));
    assert_eq!(bench.status(3).revision, 1);

    bench.collect_until(today.start().plus_s(600));
    assert_eq!(bench.job(|job, _| job.due().unwrap()), [], "it is open again");
    DayFiles::new(&bench.path("journal"), JOURNAL, today).write_seal().unwrap();
    assert_eq!(bench.job(|job, _| job.due().unwrap()), [today]);
    bench.job(|job, _| job.finish(today, None).unwrap());
    assert_eq!(bench.status(3).revision, 2);
}

/// The stored days look like those of a version with other columns: this one cannot read their trades.
#[test]
fn days_of_another_version_are_built_again_from_the_raw_messages() {
    let midnight = day(1).start();
    let offline = Fault::Outage { from: midnight.plus_s(-3_600), to: midnight.plus_s(3_600) };
    let mut bench = bench(vec![offline]);
    let finish = |job: DailyJob, fetcher: &mut Fetcher| {
        job.due().unwrap().into_iter().for_each(|d| drop(job.finish(d, Some(fetcher)).unwrap()));
        assert_eq!(job.due().unwrap(), []);
    };
    bench.job(finish);
    let trades = |bench: &Bench, n| {
        let catalog = Catalog::new(bench.path("store"));
        let rows = catalog.rows::<Arrived<Trade>>(VENUE, day(n), &bench.symbols[0])?;
        rows.collect::<Result<Vec<_>, _>>()
    };
    let before = [0, 1, 2].map(|n| (trades(&bench, n).unwrap(), bench.status(n).minutes));

    (0..3).for_each(|n| bench.make_old(n));
    assert!([0, 1, 2].iter().all(|n| trades(&bench, *n).is_err()));
    assert_eq!(bench.job(|job, _| job.due().unwrap()), [day(0), day(1), day(2)]);
    bench.job(finish);
    assert_eq!([0, 1, 2].map(|n| (trades(&bench, n).unwrap(), bench.status(n).minutes)), before);

    // Without raw messages a day stays as it is, and does not hold up the ones after it.
    assert_eq!(bench.delete_old_raw(3), [day(0), day(1)]);
    (0..3).for_each(|n| bench.make_old(n));
    assert_eq!(bench.job(|job, _| job.due().unwrap()), [day(2)]);
    bench.job(finish);
    assert_eq!((trades(&bench, 2).unwrap(), bench.status(2).minutes), before[2]);
    assert!(trades(&bench, 1).is_err_and(|e| e.to_string().contains("another version")));
}

/// Day 1 is damaged before it is closed. Only its own results show it, and only its raw data is kept.
#[test]
fn a_damaged_day_holds_up_no_other_day() {
    let mut bench = bench(vec![]);
    bench.damage(JOURNAL, 1);
    bench.job(|job, fetcher| {
        job.due().unwrap().into_iter().for_each(|d| drop(job.finish(d, Some(fetcher)).unwrap()));
        assert_eq!(job.due().unwrap(), []);
    });
    let problems = bench.status(1).problems().join("; ");
    assert!(problems.contains("could not be read: ") && problems.contains("differed from their seal: 1"));
    assert!([0, 2].iter().all(|n| bench.status(*n).damage.is_none()));
    assert_eq!(bench.delete_old_raw(9), [day(0), day(2)]);
}

/// The bars are requested again. The notes name the file, because nobody knows what else it held.
#[test]
fn a_damaged_file_with_responses_is_named_and_the_day_is_finished() {
    let mut bench = bench(vec![]);
    let finish = |bench: &mut Bench| {
        bench.job(|job, fetcher| job.finish(day(0), Some(fetcher)).unwrap());
        bench.status(0)
    };
    let before = finish(&mut bench);
    let fetched = *list_days(&bench.path("journal"), BARS).unwrap().last().unwrap();
    bench.damage(BARS, fetched.0 - day(0).0);
    let after = finish(&mut bench);
    assert_eq!(after.minutes, before.minutes);
    let named: Vec<_> = after.unusable.keys().cloned().collect();
    assert_eq!((before.unusable.len(), named), (0, vec![format!("{BARS}/date={fetched}")]));
}

#[test]
fn a_day_whose_results_cannot_be_read_is_finished_again() {
    let mut bench = bench(vec![]);
    bench.job(|job, _| job.due().unwrap().into_iter().for_each(|d| drop(job.finish(d, None).unwrap())));
    let path = bench.path("store").join(format!("status/venue={VENUE}/date={}.json", day(1)));
    std::fs::write(path, "{").unwrap();
    assert_eq!(bench.job(|job, _| job.due().unwrap()), [day(1)]);
    bench.job(|job, _| job.finish(day(1), None).unwrap());
    assert_eq!(bench.job(|job, _| job.due().unwrap()), []);
}
