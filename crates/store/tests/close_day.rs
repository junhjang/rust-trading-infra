#![allow(clippy::unwrap_used)]

mod common;

use common::*;
use std::fs;
use std::path::Path;
use tp_journal::{DayFiles, JournalWriter};
use tp_schema::*;
use tp_store::*;
use tp_synth::Fault;

/// A journal with one hour on each side of midnight.
fn around_midnight(faults: Vec<Fault>) -> (tempfile::TempDir, tp_synth::Market) {
    let root = tempfile::tempdir().unwrap();
    let (from, to) = (day().end().plus_s(-3_600), day().end().plus_s(3_600));
    let market = market(from, to);
    collect(root.path(), &market, from, to, faults);
    (root, market)
}

fn hashes(manifest: &Manifest) -> Vec<(String, String)> {
    manifest.files.iter().map(|f| (f.path.clone(), f.sha256.clone())).collect()
}

#[test]
fn stored_trades_equal_the_market_and_come_back_sorted() {
    let (journal, market) = around_midnight(vec![]);
    let store = tempfile::tempdir().unwrap();
    let report = closed(journal.path(), store.path(), day());
    let catalog = Catalog::new(store.path());
    catalog.verify(&report.manifest).unwrap();
    assert!(report.manifest.files.iter().any(|f| f.rows > 1_000));
    for symbol in catalog.symbols::<Arrived<Trade>>(VENUE, day()).unwrap() {
        let rows: Vec<Arrived<Trade>> =
            catalog.rows(VENUE, day(), &symbol).unwrap().collect::<Result<_, _>>().unwrap();
        assert!(rows.is_sorted_by_key(|r| (r.row.ts_recv, r.arrival_index)));
        let truth: Vec<_> = market
            .trades
            .iter()
            .filter(|t| t.symbol == symbol && t.arrives.day() == day() && t.last_id >= rows[0].row.trade_id)
            .map(|t| (t.last_id, t.arrives, Some(t.ts_event), t.price, t.qty, t.aggressor))
            .collect();
        let stored: Vec<_> = rows
            .iter()
            .map(|r| (r.row.trade_id, r.row.ts_recv, r.row.ts_event, r.row.price, r.row.qty, r.row.aggressor))
            .collect();
        assert_eq!(stored, truth, "{symbol}");
    }
}

/// Replay order depends on this number. It must be unique and gapless across all tables and symbols.
#[test]
fn arrival_indexes_number_every_row_of_the_day_once() {
    let (journal, _) = around_midnight(vec![]);
    let store = tempfile::tempdir().unwrap();
    let report = closed(journal.path(), store.path(), day());
    let catalog = Catalog::new(store.path());
    let mut indexes = Vec::new();
    for symbol in catalog.symbols::<Arrived<Trade>>(VENUE, day()).unwrap() {
        let rows = catalog.rows::<Arrived<Trade>>(VENUE, day(), &symbol).unwrap();
        indexes.extend(rows.map(|r| r.unwrap().arrival_index));
        let rows = catalog.rows::<Arrived<Quote>>(VENUE, day(), &symbol).unwrap();
        indexes.extend(rows.map(|r| r.unwrap().arrival_index));
    }
    indexes.sort_unstable();
    assert!(indexes.into_iter().eq(0..report.stats.records));
}

#[test]
fn a_day_still_being_written_is_not_closed() {
    let (journal, _) = around_midnight(vec![]);
    let store = tempfile::tempdir().unwrap();
    let open = close(journal.path(), store.path(), day().next());
    assert!(matches!(open, CloseOutcome::NotReady(NotReady::NotSealed)));
    let never = close(journal.path(), store.path(), day().prev());
    assert!(matches!(never, CloseOutcome::NotReady(NotReady::NoJournal)));
    assert!(!store.path().join("manifest").exists(), "a day that is not closed leaves no trace");
}

#[test]
fn closing_twice_or_elsewhere_gives_the_same_bytes_and_no_new_revision() {
    let (journal, _) = around_midnight(vec![]);
    let (here, there) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let first = closed(journal.path(), here.path(), day()).manifest;
    let again = closed(journal.path(), here.path(), day()).manifest;
    let elsewhere = closed(journal.path(), there.path(), day()).manifest;
    assert_eq!(first, again);
    assert_eq!(first, elsewhere);
    assert_eq!(first.revision, 1);
}

/// A day continues from the end of the previous one, so the first row after midnight is not "the
/// first row after a gap".
#[test]
fn midnight_alone_is_not_a_gap() {
    let (journal, _) = around_midnight(vec![]);
    seal_last_day(journal.path());
    let store = tempfile::tempdir().unwrap();
    let early = close(journal.path(), store.path(), day().next());
    assert!(matches!(early, CloseOutcome::NotReady(NotReady::PreviousDayNotClosed(d)) if d == day()));
    closed(journal.path(), store.path(), day());
    let report = closed(journal.path(), store.path(), day().next());
    let stopped = caused_by(GapCause::CollectorDown, &report);
    assert_eq!(stopped.len(), report.gaps.len(), "{:?}", report.gaps);
    let catalog = Catalog::new(store.path());
    let symbol = &streams()[0].symbol;
    let first = catalog.rows::<Arrived<Trade>>(VENUE, day().next(), symbol).unwrap().next().unwrap().unwrap();
    assert!(!first.row.flags.has(Flags::FIRST_AFTER_GAP));
    let state = &report.manifest.inputs[0];
    assert_eq!((state.endpoint.as_str(), state.day), ("state", day()), "what it continued from is an input");
}

/// A break across midnight is recorded on both days, and each day's record covers only that day.
#[test]
fn an_outage_over_midnight_is_split_between_the_two_days() {
    let outage = Fault::Outage { from: day().end().plus_s(-120), to: day().end().plus_s(120) };
    let (journal, _) = around_midnight(vec![outage]);
    seal_last_day(journal.path());
    let store = tempfile::tempdir().unwrap();
    let of = |day| -> Gap {
        let report = closed(journal.path(), store.path(), day);
        let mut disconnected = caused_by(GapCause::Disconnected, &report).into_iter();
        disconnected.find(|g| g.stream == streams()[0]).unwrap().clone()
    };
    let (before, after) = (of(day()), of(day().next()));
    assert_eq!(
        (before.to, before.missing),
        (day().end(), None),
        "the first day cannot know the missing count yet"
    );
    assert_eq!(after.from, day().end());
    assert!(after.missing.unwrap() > 50);
}

/// A day that starts late and stops early: the time without a collector is recorded as gaps.
#[test]
fn hours_without_a_collector_are_gaps() {
    let root = tempfile::tempdir().unwrap();
    let noon = day().start().plus_s(12 * 3_600);
    collect(root.path(), &market(noon, noon.plus_s(600)), noon, noon.plus_s(600), vec![]);
    seal_last_day(root.path());
    let store = tempfile::tempdir().unwrap();
    let report = closed(root.path(), store.path(), day());
    let mut own = caused_by(GapCause::CollectorDown, &report);
    assert_eq!(own.len(), report.gaps.len());
    own.retain(|g| g.stream == streams()[0]);
    assert_eq!(own.len(), 2);
    assert_eq!((own[0].from, own[1].to), (day().start(), day().end()));
    let covered: i64 = own.iter().map(|g| g.to.since(g.from)).sum();
    assert!(covered > 23 * 3_600 * time::NS_PER_S);
}

/// A process dies while writing the journal and starts again. `end` changes the end of its last file.
fn after_a_crash(
    end_of_file: impl FnOnce(&mut Vec<u8>),
) -> (tempfile::TempDir, tempfile::TempDir, CloseReport) {
    let root = tempfile::tempdir().unwrap();
    let (from, crash) = (day().start(), day().start().plus_s(1_200));
    let (back, end) = (crash.plus_s(30), day().end().plus_s(120));
    let market = market(from, from.plus_s(3_600));
    collect(root.path(), &market, from, crash, vec![]);
    let last = DayFiles::new(root.path(), ENDPOINT, day()).segments().unwrap().pop().unwrap();
    let mut bytes = fs::read(&last).unwrap();
    end_of_file(&mut bytes);
    fs::write(&last, bytes).unwrap();
    collect(root.path(), &market, back, end, vec![]);
    let store = tempfile::tempdir().unwrap();
    let report = closed(root.path(), store.path(), day());
    (root, store, report)
}

/// Checks that the gap records say how many trades are not stored.
fn check_missing_trades(store: &Path, report: &CloseReport) {
    // Missing trades = missing count in the gap records.
    let symbol = &streams()[0].symbol;
    let rows: Vec<_> = Catalog::new(store)
        .rows::<Arrived<Trade>>(VENUE, day(), symbol)
        .unwrap()
        .map(|r| r.unwrap().row.trade_id)
        .collect();
    assert!(rows.is_sorted_by(|a, b| a < b));
    let lost = rows[rows.len() - 1] - rows[0] + 1 - rows.len() as u64;
    let told: u64 = report.gaps.iter().filter(|g| g.stream == streams()[0]).filter_map(|g| g.missing).sum();
    assert!(lost > 0);
    assert_eq!(lost, told);
}

#[test]
fn a_crash_mid_write_costs_only_the_torn_tail_and_is_recorded() {
    let (_journal, store, report) = after_a_crash(|bytes| bytes.truncate(bytes.len() - 7));
    assert!(report.torn_tail_bytes > 0);
    assert_eq!(report.manifest.damage(), None);
    let restart = caused_by(GapCause::ProcessRestart, &report);
    assert_eq!(restart.len(), streams().len(), "every stream is recorded as broken");
    check_missing_trades(store.path(), &report);
}

/// After a power failure, the end of a file can be there without its content.
#[test]
fn a_file_that_ends_in_zeros_costs_only_what_was_there_and_the_next_day_is_closed() {
    let (journal, store, report) = after_a_crash(|bytes| {
        let written = bytes.len() - 7;
        bytes.truncate(written);
        bytes.resize(written + 5_000, 0);
    });
    let damaged = report.manifest.counts["damaged_bytes"];
    assert!((5_000..5_000 + (8 << 10)).contains(&damaged), "{damaged}");
    let told = format!("bytes of raw messages that could not be read: {damaged}");
    assert_eq!(report.manifest.damage(), Some(told));
    let mut broken = caused_by(GapCause::Disconnected, &report);
    // Later that day, the connection is renewed.
    broken.retain(|gap| gap.from < day().start().plus_s(1_200));
    assert_eq!(broken.len(), streams().len(), "every stream is recorded as broken");
    check_missing_trades(store.path(), &report);

    seal_last_day(journal.path());
    assert_eq!(closed(journal.path(), store.path(), day().next()).manifest.damage(), None);
}

/// The process goes on after the damaged file, so nothing in the journal says that something is missing. Quotes
/// have no numbers that would show it.
#[test]
fn what_a_damaged_file_held_is_a_gap_of_the_quotes_too() {
    let (journal, _) = around_midnight(vec![]);
    let store = tempfile::tempdir().unwrap();
    let segments = DayFiles::new(journal.path(), ENDPOINT, day()).segments().unwrap();
    let mut bytes = fs::read(&segments[1]).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle..].fill(0);
    fs::write(&segments[1], bytes).unwrap();
    assert!(segments.len() > 2);
    DayFiles::new(journal.path(), ENDPOINT, day()).write_seal().unwrap();

    let report = closed(journal.path(), store.path(), day());
    let mut broken: Vec<_> =
        caused_by(GapCause::Disconnected, &report).iter().map(|gap| gap.stream.clone()).collect();
    broken.sort();
    let mut all = streams();
    all.sort();
    assert_eq!(broken, all);
}

/// Once it is closed, the stored day is from before the files changed, and is worth more than they are.
#[test]
fn a_day_that_differs_from_its_seal_is_closed_from_what_is_there_and_then_stays() {
    let (journal, _) = around_midnight(vec![]);
    let store = tempfile::tempdir().unwrap();
    let segments = DayFiles::new(journal.path(), ENDPOINT, day()).segments().unwrap();
    let shorten = |path: &Path| {
        let bytes = fs::read(path).unwrap();
        fs::write(path, &bytes[..bytes.len() - 1]).unwrap();
    };
    shorten(&segments[0]);
    let request = CloseRequest {
        journal_root: journal.path(),
        store_root: store.path(),
        endpoints: &[ENDPOINT],
        venue: VENUE,
        day: day(),
        quiet_ns: QUIET_NS,
    };
    let first = closed(journal.path(), store.path(), day());
    assert_eq!(first.manifest.damage().unwrap(), "raw files that differed from their seal: 1");
    assert!(first.stats.records > 0 && is_current(&request).unwrap());
    assert_eq!(closed(journal.path(), store.path(), day()).manifest, first.manifest);

    shorten(&segments[1]);
    let again = close_day(&request);
    assert!(matches!(again, Err(StoreError::Journal(tp_journal::JournalError::SealMismatch { .. }))));
    let stored = Catalog::new(store.path()).manifest(Dataset::Market, VENUE, day()).unwrap().unwrap();
    assert_eq!(stored, first.manifest);
}

#[test]
fn a_changed_result_raises_the_revision_and_says_what_changed() {
    let (journal, _) = around_midnight(vec![]);
    let store = tempfile::tempdir().unwrap();
    let first = closed(journal.path(), store.path(), day()).manifest;
    // The previous day's journal arrives late: the first row's flags and the gaps change.
    let earlier = day().prev();
    let from = earlier.end().plus_s(-60);
    collect(journal.path(), &market(from, earlier.end()), from, earlier.end(), vec![]);
    DayFiles::new(journal.path(), ENDPOINT, earlier).write_seal().unwrap();
    closed(journal.path(), store.path(), earlier);
    let second = closed(journal.path(), store.path(), day()).manifest;
    assert_eq!(second.revision, 2);
    assert!(!second.changes.is_empty());
    for change in &second.changes {
        assert!(change.before != change.after && change.revision == 2);
    }
    let on_disk = |m: &Manifest| m.files.iter().all(|f| store.path().join(&f.path).exists());
    assert!(on_disk(&second));
    let replaced: Vec<_> =
        first.files.iter().filter(|f| !hashes(&second).iter().any(|(p, _)| *p == f.path)).collect();
    assert!(!replaced.is_empty() && replaced.iter().all(|f| !store.path().join(&f.path).exists()));
}

/// The exchange changes a format. Every message then has a problem with other values in it.
#[test]
fn messages_with_the_same_kind_of_problem_are_one_group() {
    let root = tempfile::tempdir().unwrap();
    let mut writer = JournalWriter::new(root.path(), ENDPOINT, Default::default());
    let mut write = |s: i64, payload: String| {
        let origin = Origin::Ws { conn: 1, seq: s as u64 };
        let ts_recv = day().start().plus_s(s);
        writer.append(&JournalEntry::Frame(RawFrame { ts_recv, origin, payload: payload.into() })).unwrap();
    };
    for n in 0..50 {
        let trade = |price: &str| {
            format!(r#"{{"e":"aggTrade","E":1,"s":"BTCUSDT","a":{n},"p":{price},"q":"1","T":1,"m":true}}"#)
        };
        write(4 * n, trade(&format!(r#""4.{n}e4""#)));
        write(4 * n + 1, trade(&"9".repeat(n as usize + 1)));
        write(4 * n + 2, format!(r#"{{"e":"new{n}"}}"#));
        write(4 * n + 3, format!(r#"{{"error":{{"code":{n}}},"id":1}}"#));
    }
    writer.seal_day().unwrap();
    let store = tempfile::tempdir().unwrap();
    let report = closed(root.path(), store.path(), day());
    let groups: Vec<_> = report.unparsed.iter().map(|g| (g.problem.as_str(), g.count)).collect();
    assert_eq!(
        groups,
        [("malformed aggTrade", 100), ("rejected by the exchange", 50), ("unknown message kind", 50)]
    );
    assert!(report.unparsed[0].sample.contains("4.0e4") && report.unparsed[0].reason.contains("4.0e4"));
}

#[test]
fn unreadable_messages_are_grouped_with_one_sample() {
    let at = |s| Fault::UnknownMessage { at: day().end().plus_s(s) };
    let (journal, _) = around_midnight(vec![at(-600), at(-500), at(-400)]);
    let store = tempfile::tempdir().unwrap();
    let report = closed(journal.path(), store.path(), day());
    let [group] = report.unparsed.as_slice() else { panic!("{:?}", report.unparsed) };
    assert_eq!(group.count, 3);
    assert_eq!(group.last.since(group.first), 200 * time::NS_PER_S);
    assert!(group.sample.contains("venueNotice"));
}

#[test]
fn a_file_with_another_table_form_is_refused() {
    let (journal, _) = around_midnight(vec![]);
    let store = tempfile::tempdir().unwrap();
    let mut manifest = closed(journal.path(), store.path(), day()).manifest;
    // Make the trades table point to a quotes file.
    let quotes = manifest.files.iter().find(|f| f.table == "quotes").unwrap().path.clone();
    let trades = manifest.files.iter_mut().find(|f| f.table == "trades").unwrap();
    trades.path = quotes;
    let symbol = trades.symbol.clone().unwrap();
    let path = Manifest::path(store.path(), Dataset::Market, VENUE, day());
    fs::write(path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let read = Catalog::new(store.path()).rows::<Arrived<Trade>>(VENUE, day(), &symbol);
    assert!(matches!(read.err(), Some(StoreError::WrongForm { .. })));
}

fn seal_last_day(root: &Path) {
    let last = *tp_journal::list_days(root, ENDPOINT).unwrap().last().unwrap();
    DayFiles::new(root, ENDPOINT, last).write_seal().unwrap();
}

#[test]
fn an_explicit_seal_finishes_the_last_day() {
    let root = tempfile::tempdir().unwrap();
    let mut writer = JournalWriter::new(root.path(), ENDPOINT, small_chunks());
    let signal = Signal { ts_recv: day().start(), kind: SignalKind::ProcessStart { streams: vec![] } };
    writer.append(&JournalEntry::Signal(signal)).unwrap();
    writer.seal_day().unwrap();
    let store = tempfile::tempdir().unwrap();
    let report = closed(root.path(), store.path(), day());
    assert_eq!(report.stats.records, 0);
    let tables: Vec<_> = report.manifest.files.iter().map(|f| f.table.as_str()).collect();
    assert_eq!(tables, ["gaps", "state"], "a day without data still has gap records");
}
