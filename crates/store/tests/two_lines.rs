//! Streams that are collected on two connections ("lines"), each with its own journal: one day is made from both.

#![allow(clippy::unwrap_used)]

mod common;

use common::*;
use std::path::Path;
use tempfile::TempDir;
use tp_journal::{DayFiles, JournalWriter, line_journal};
use tp_schema::*;
use tp_store::*;
use tp_synth::{Fault, Market};

const HOUR: i64 = 3_600;

/// Seconds after the start of the first day.
fn at(s: i64) -> TsNs {
    day().start().plus_s(s)
}

fn outage(from: i64, to: i64) -> Fault {
    Fault::Outage { from: at(from), to: at(to) }
}

fn line_b() -> String {
    line_journal(ENDPOINT, 1)
}

/// One process that collects during `[from, to)` seconds. Each line has its own faults.
fn collect_lines(journal: &Path, market: &Market, (from, to): (i64, i64), faults: [Vec<Fault>; 2]) {
    for (line, faults) in faults.into_iter().enumerate() {
        collect_on(&line_journal(ENDPOINT, line as u8), journal, market, at(from), at(to), faults);
    }
}

fn seal(journal: &Path, day: UtcDay) {
    for endpoint in [ENDPOINT, &line_b()] {
        let files = DayFiles::new(journal, endpoint, day);
        if !files.segments().unwrap().is_empty() {
            files.write_seal().unwrap();
        }
    }
}

/// Seals and closes a day from the journals of both lines.
fn close_both(journal: &Path, store: &Path, day: UtcDay) -> CloseReport {
    seal(journal, day);
    match close_from(&[ENDPOINT, &line_b()], journal, store, day) {
        CloseOutcome::Closed(report) => *report,
        CloseOutcome::NotReady(why) => panic!("{why:?}"),
    }
}

/// Collects the first hours of a day on two lines and closes it.
fn day_of(hours: i64, faults: [Vec<Fault>; 2]) -> CloseReport {
    let (journal, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let to = hours * HOUR;
    collect_lines(journal.path(), &market(at(0), at(to)), (0, to), faults);
    close_both(journal.path(), store.path(), day())
}

/// Path and sha256 of the Parquet files.
fn tables(report: &CloseReport) -> Vec<(&str, &str)> {
    let files = report.manifest.files.iter().filter(|f| f.symbol.is_some());
    files.map(|f| (f.path.as_str(), f.sha256.as_str())).collect()
}

/// Gaps after the first connection of the day and before the last entry, and their causes.
fn gaps_inside(report: &CloseReport) -> Vec<(&Gap, GapCause)> {
    let gaps = report.gaps.iter().zip(report.breaks.iter().map(|why| why.cause));
    gaps.filter(|(_, cause)| *cause != GapCause::CollectorDown).collect()
}

/// The lines take turns to drop, and there is always one that delivers everything.
#[test]
fn a_day_with_one_line_cut_equals_the_day_without_cuts() {
    let symbol = streams()[0].symbol.clone();
    let mut a: Vec<Fault> = (0..11).map(|n| outage(600 + n * 1_800, 630 + n * 1_800)).collect();
    a.push(Fault::DropTrades { symbol, from: at(2_600), to: at(3_200) });
    let mut b: Vec<Fault> = (0..11).map(|n| outage(1_500 + n * 1_800, 1_530 + n * 1_800)).collect();
    b.push(Fault::Freeze { from: at(4_500), to: at(4_800) });
    let whole = day_of(6, [vec![], vec![]]);
    let cut = day_of(6, [a, b]);
    assert!(whole.stats.records > 20_000);
    assert_eq!(tables(&cut), tables(&whole));
    assert_eq!(cut.gaps, whole.gaps);
    assert_eq!((whole.stats.line_breaks, cut.stats.line_breaks, cut.stats.covered_breaks), (0, 23, 23));

    let single = {
        let (journal, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        collect(journal.path(), &market(at(0), at(6 * HOUR)), at(0), at(6 * HOUR), vec![]);
        seal(journal.path(), day());
        closed(journal.path(), store.path(), day())
    };
    assert_eq!((tables(&whole), &whole.gaps), (tables(&single), &single.gaps));
    assert_eq!(whole.stats.duplicates, single.stats.records);
}

#[test]
fn rebuilding_from_both_journals_gives_the_same_bytes() {
    let journal = tempfile::tempdir().unwrap();
    let (here, there) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let faults = [vec![outage(600, 700), outage(1_800, 1_900)], vec![outage(650, 750), outage(2_400, 2_500)]];
    collect_lines(journal.path(), &market(at(0), at(HOUR)), (0, HOUR), faults);
    let first = close_both(journal.path(), here.path(), day());
    assert_eq!(gaps_inside(&first).len(), streams().len(), "both lines were down once");
    assert_eq!(first.manifest, close_both(journal.path(), here.path(), day()).manifest);
    let b = line_b();
    let swapped = close_from(&[&b, ENDPOINT], journal.path(), there.path(), day());
    let CloseOutcome::Closed(swapped) = swapped else { panic!("{swapped:?}") };
    assert_eq!(first.manifest, swapped.manifest);
    let inputs: Vec<&str> = first.manifest.inputs.iter().map(|i| i.endpoint.as_str()).collect();
    assert!(inputs.contains(&ENDPOINT) && inputs.contains(&b.as_str()));
}

/// Line B is down from 23:50 to 00:20. Line A breaks shortly before or after that is over.
#[test]
fn a_line_down_at_midnight_is_still_down_the_next_day() {
    for (a_breaks, covered) in [(25 * HOUR - 3_000, false), (25 * HOUR - 1_800, true)] {
        let (journal, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let market = market(at(23 * HOUR), at(25 * HOUR));
        let faults =
            [vec![outage(a_breaks, a_breaks + 60)], vec![outage(24 * HOUR - 600, 24 * HOUR + 1_200)]];
        collect_lines(journal.path(), &market, (23 * HOUR, 25 * HOUR), faults);
        let before = close_both(journal.path(), store.path(), day());
        assert!(gaps_inside(&before).is_empty(), "{:?}", before.gaps);
        let after = close_both(journal.path(), store.path(), day().next());
        let gaps = gaps_inside(&after);
        assert_eq!(gaps.len(), if covered { 0 } else { streams().len() }, "{gaps:?}");
        assert!(gaps.iter().all(|(gap, cause)| *cause == GapCause::Disconnected && gap.to > at(a_breaks)));
    }
}

#[test]
fn a_day_with_two_lines_goes_on_after_one_with_one_line() {
    let (journal, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let market = market(at(23 * HOUR), at(25 * HOUR));
    let midnight = 24 * HOUR;
    collect(journal.path(), &market, at(23 * HOUR), at(midnight - 5), vec![]);
    seal(journal.path(), day());
    closed(journal.path(), store.path(), day());

    collect_lines(journal.path(), &market, (midnight + 60, 25 * HOUR), [vec![], vec![]]);
    let after = close_both(journal.path(), store.path(), day().next());
    let gaps = gaps_inside(&after);
    assert_eq!(gaps.len(), streams().len());
    for (gap, cause) in gaps {
        assert_eq!((gap.from, cause), (day().end(), GapCause::ProcessRestart));
        // The last trade ID of the day before is known.
        assert_eq!(gap.missing.is_some(), gap.stream.channel == Channel::Trades, "{gap:?}");
    }
}

/// Both lines were up when the process ended. The next one opens only line A.
#[test]
fn after_a_start_with_one_line_the_other_one_hides_no_break() {
    let (journal, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let market = market(at(0), at(2 * HOUR));
    collect_lines(journal.path(), &market, (0, HOUR), [vec![], vec![]]);
    let cut = vec![outage(HOUR + 1_800, HOUR + 1_860)];
    collect(journal.path(), &market, at(HOUR + 10), at(2 * HOUR), cut);
    let report = close_both(journal.path(), store.path(), day());
    for stream in streams() {
        let causes: Vec<_> = gaps_inside(&report)
            .iter()
            .filter(|(gap, _)| gap.stream == stream)
            .map(|(_, cause)| *cause)
            .collect();
        assert_eq!(causes, [GapCause::ProcessRestart, GapCause::Disconnected], "{stream}");
    }
}

fn signal(s: i64, kind: SignalKind) -> JournalEntry {
    JournalEntry::Signal(Signal { ts_recv: at(s), kind })
}

fn quote(s: i64, id: u64) -> JournalEntry {
    let payload = format!(
        r#"{{"e":"bookTicker","u":{id},"E":1,"T":1,"s":"BTCUSDT","b":"100.4","B":"3","a":"100.6","A":"2"}}"#
    );
    let origin = Origin::Ws { conn: 1, seq: id };
    JournalEntry::Frame(RawFrame { ts_recv: at(s), origin, payload: payload.into_bytes() })
}

fn write(journal: &TempDir, line: u8, entries: &[JournalEntry]) {
    let mut writer = JournalWriter::new(journal.path(), &line_journal(ENDPOINT, line), small_chunks());
    entries.iter().for_each(|e| writer.append(e).unwrap());
}

/// Line A is back, and has the first quote, before line B is.
#[test]
fn a_restart_is_a_gap_of_the_quotes_until_the_first_line_is_back() {
    let (journal, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let stream = StreamKey::new(VENUE, Channel::Quotes, "BTCUSDT");
    let start = |s| signal(s, SignalKind::ProcessStart { streams: vec![stream.clone()] });
    let up = |s| signal(s, SignalKind::Connected { conn: 1 });
    write(&journal, 0, &[start(0), up(1), quote(10, 1)]);
    write(&journal, 1, &[start(0), up(3), quote(10, 1)]);
    write(&journal, 0, &[start(20), up(21), quote(22, 5), quote(23, 6), quote(24, 7)]);
    write(&journal, 1, &[start(20), up(23), quote(24, 7)]);
    let report = close_both(journal.path(), store.path(), day());
    let gaps: Vec<_> = gaps_inside(&report).iter().map(|(gap, cause)| (gap.from, gap.to, *cause)).collect();
    assert_eq!(gaps, [(at(10), at(22), GapCause::ProcessRestart)]);
    assert_eq!((report.stats.records, report.stats.duplicates), (4, 2));
}

#[test]
fn a_damaged_file_costs_nothing_if_the_other_line_has_it() {
    let (journal, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let market = market(at(0), at(HOUR));
    collect_lines(journal.path(), &market, (0, HOUR), [vec![], vec![]]);
    let segments = DayFiles::new(journal.path(), ENDPOINT, day()).segments().unwrap();
    let mut bytes = std::fs::read(&segments[1]).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle..].fill(0);
    std::fs::write(&segments[1], bytes).unwrap();

    let report = close_both(journal.path(), store.path(), day());
    let whole = day_of(1, [vec![], vec![]]);
    assert!(report.manifest.damage().is_some() && whole.manifest.damage().is_none());
    assert_eq!(report.stats.records, whole.stats.records);
    assert_eq!(gaps_inside(&report), []);
}

/// Each of these messages has one row, is counted as something else, or answers one of the two subscriptions.
#[test]
fn the_counts_of_the_manifest_explain_every_message() {
    let strange = vec![Fault::UnknownMessage { at: at(600) }];
    let counts = day_of(1, [strange, vec![]]).manifest.counts;
    let [records, duplicates, unparsed] = ["records", "duplicates", "unparsed"].map(|name| counts[name]);
    assert_eq!((duplicates, unparsed), (records, 1));
    assert_eq!(counts["frames"], records + duplicates + unparsed + 2);
}

/// The count is of messages as received. There is one group and one sample, whatever the number of lines.
#[test]
fn an_unreadable_message_on_both_lines_is_one_group() {
    let strange = || vec![Fault::UnknownMessage { at: at(600) }];
    let report = day_of(1, [strange(), strange()]);
    let [group] = report.unparsed.as_slice() else { panic!("{:?}", report.unparsed) };
    assert_eq!((group.count, group.first, group.last), (2, at(600), at(600)));
    assert_eq!(report.stats.unparsed, 2);
}
