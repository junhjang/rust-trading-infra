//! Data that is missing around the edges of a day: a late start, a collector that never connects, midnight.

#![allow(clippy::unwrap_used)]

mod common;

use common::*;
use std::path::Path;
use tempfile::TempDir;
use tp_journal::DayFiles;
use tp_schema::*;
use tp_store::*;
use tp_synth::{Fault, Market};

const HOUR: i64 = 3_600;

fn at(s: i64) -> TsNs {
    day().start().plus_s(s)
}

fn seal(journal: &Path, day: UtcDay) {
    DayFiles::new(journal, ENDPOINT, day).write_seal().unwrap();
}

/// Collects `[from, to)` seconds of the day and closes it.
fn day_of(from: i64, to: i64, faults: Vec<Fault>) -> CloseReport {
    let (journal, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    collect(journal.path(), &market(at(0), at(to)), at(from), at(to), faults);
    seal(journal.path(), day());
    closed(journal.path(), store.path(), day())
}

/// Until when the recorded gaps of this stream cover the start of the day without a hole.
fn unknown_until(report: &CloseReport, stream: &StreamKey) -> TsNs {
    let mut gaps: Vec<&Gap> = report.gaps.iter().filter(|g| g.stream == *stream).collect();
    gaps.sort_by_key(|g| g.from);
    gaps.iter().fold(day().start(), |until, g| if g.from <= until { until.max(g.to) } else { until })
}

#[test]
fn a_start_half_a_minute_after_midnight_is_a_gap() {
    let report = day_of(30, HOUR, vec![]);
    for stream in streams() {
        let until = unknown_until(&report, &stream);
        assert!(until >= at(30) && until < at(40), "{stream}: {until}");
    }
}

/// The process starts at 00:10 but gets its first connection at 05:00.
#[test]
fn a_late_first_connection_is_a_gap_up_to_the_connection() {
    let outage = Fault::Outage { from: at(0), to: at(5 * HOUR) };
    let report = day_of(600, 6 * HOUR, vec![outage]);
    for stream in streams() {
        let until = unknown_until(&report, &stream);
        assert!(until >= at(5 * HOUR) && until < at(5 * HOUR + 600), "{stream}: {until}");
    }
}

#[test]
fn a_collector_that_never_connects_leaves_a_gap_of_the_whole_day() {
    let outage = Fault::Outage { from: at(0), to: at(25 * HOUR) };
    let report = day_of(0, 24 * HOUR + 1, vec![outage]);
    assert_eq!(report.stats.records, 0);
    for stream in streams() {
        assert_eq!(unknown_until(&report, &stream), day().end(), "{stream}");
    }
}

/// An outage over midnight. The journal of the first day is split into many files, and the last one has no
/// message of the rarely traded symbol.
fn outage_over_midnight() -> (TempDir, Market) {
    let journal = tempfile::tempdir().unwrap();
    let (from, to) = (at(23 * HOUR), at(25 * HOUR));
    let market = market(from, to);
    let outage = Fault::Outage { from: at(24 * HOUR - 30), to: at(24 * HOUR + 600) };
    let config = tp_journal::JournalConfig { chunk_bytes: 512, segment_bytes: 1_024, ..Default::default() };
    collect_with(config, ENDPOINT, journal.path(), &market, from, to, vec![outage]);
    assert!(DayFiles::new(journal.path(), ENDPOINT, day()).segments().unwrap().len() > 20);
    seal(journal.path(), day().next());
    (journal, market)
}

#[test]
fn every_stream_keeps_its_gap_over_midnight_however_the_journal_was_split() {
    let (journal, market) = outage_over_midnight();
    let store = tempfile::tempdir().unwrap();
    closed(journal.path(), store.path(), day());
    let after = closed(journal.path(), store.path(), day().next());
    for stream in streams() {
        let mut disconnected = caused_by(GapCause::Disconnected, &after).into_iter();
        let gap = disconnected.find(|g| g.stream == stream && g.from == day().end());
        let gap = gap.unwrap_or_else(|| panic!("{stream}: no gap after midnight"));
        if stream.channel == Channel::Trades {
            let of_symbol = || market.trades.iter().filter(|t| t.symbol == stream.symbol);
            let received = |t: &&tp_synth::TruthTrade| t.arrives < at(24 * HOUR - 30);
            let last_before = of_symbol().rfind(received).unwrap().last_id;
            let rows = Catalog::new(store.path());
            let mut rows = rows.rows::<Arrived<Trade>>(VENUE, day().next(), &stream.symbol).unwrap();
            let first_after = rows.next().unwrap().unwrap().row.trade_id;
            assert_eq!(gap.missing, Some(first_after - last_before - 1), "{stream}");
        }
    }
}

/// Old raw journals are deleted after a while. A day can still be rebuilt without the raw journal of the day
/// before it.
#[test]
fn rebuilding_a_day_does_not_need_the_raw_journal_of_the_day_before() {
    let (journal, _) = outage_over_midnight();
    let store = tempfile::tempdir().unwrap();
    closed(journal.path(), store.path(), day());
    let first = closed(journal.path(), store.path(), day().next());
    std::fs::remove_dir_all(DayFiles::new(journal.path(), ENDPOINT, day()).dir()).unwrap();
    let again = closed(journal.path(), store.path(), day().next());
    assert_eq!(first.gaps, again.gaps);
    assert_eq!(again.manifest.revision, 1);
}

/// There was no collector for two days. The next one still continues from the last one before.
#[test]
fn a_day_continues_from_the_last_one_with_raw_data() {
    let (journal, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let market = market(at(23 * HOUR), at(73 * HOUR));
    collect(journal.path(), &market, at(23 * HOUR), at(23 * HOUR + 600), vec![]);
    collect(journal.path(), &market, at(72 * HOUR + 60), at(73 * HOUR), vec![]);
    let last = UtcDay(day().0 + 3);
    seal(journal.path(), last);
    let early = close(journal.path(), store.path(), last);
    assert!(matches!(early, CloseOutcome::NotReady(NotReady::PreviousDayNotClosed(d)) if d == day()));
    closed(journal.path(), store.path(), day());
    let report = closed(journal.path(), store.path(), last);
    assert_eq!(
        (report.manifest.inputs[0].endpoint.as_str(), report.manifest.inputs[0].day),
        ("state", day())
    );
    for stream in streams().into_iter().filter(|s| s.channel == Channel::Trades) {
        let restart = caused_by(GapCause::ProcessRestart, &report);
        let first = restart.into_iter().find(|g| g.stream == stream).unwrap();
        assert_eq!(first.from, last.start(), "{stream}");
        assert!(first.missing.unwrap() > 1_000, "{stream}");
    }
}

#[test]
fn the_manifest_shows_when_the_first_gap_starts() {
    let report = day_of(30, HOUR, vec![Fault::Outage { from: at(900), to: at(960) }]);
    let entry = report.manifest.files.iter().find(|f| f.table == "gaps").unwrap();
    assert_eq!(entry.first_ts, report.gaps.iter().map(|g| g.from).min());
    assert_eq!(entry.last_ts, report.gaps.iter().map(|g| g.to).max());
}
