//! An exchange that sends trades and quotes over different connections: one day is made from two journals.

#![allow(clippy::unwrap_used)]

mod common;

use common::*;
use std::collections::BTreeSet;
use tempfile::TempDir;
use tp_journal::{DayFiles, list_days};
use tp_schema::*;
use tp_store::*;
use tp_synth::Fault;

const TRADES: &str = "binance_usdm_market_ws";
const QUOTES: &str = "binance_usdm_public_ws";
const BOTH: [&str; 2] = [TRADES, QUOTES];

/// Separate journals for trades and quotes, one hour on each side of midnight. Only the
/// trade connection has faults.
fn split_around_midnight(trade_faults: Vec<Fault>) -> TempDir {
    let root = tempfile::tempdir().unwrap();
    let (from, to) = (day().end().plus_s(-3_600), day().end().plus_s(3_600));
    let (mut trades, mut quotes) = (market(from, to), market(from, to));
    trades.quotes.clear();
    quotes.trades.clear();
    collect_on(TRADES, root.path(), &trades, from, to, trade_faults);
    collect_on(QUOTES, root.path(), &quotes, from, to, vec![]);
    root
}

fn closed_from(endpoints: &[&str], journal: &TempDir, store: &TempDir, day: UtcDay) -> CloseReport {
    match close_from(endpoints, journal.path(), store.path(), day) {
        CloseOutcome::Closed(report) => *report,
        CloseOutcome::NotReady(why) => panic!("{why:?}"),
    }
}

/// (arrival index, receive time, ID) per channel.
fn stored(store: &TempDir) -> [Vec<(u64, TsNs, u64)>; 2] {
    let catalog = Catalog::new(store.path());
    let (mut trades, mut quotes) = (vec![], vec![]);
    for symbol in catalog.symbols::<Arrived<Trade>>(VENUE, day()).unwrap() {
        let rows = catalog.rows::<Arrived<Trade>>(VENUE, day(), &symbol).unwrap().map(Result::unwrap);
        trades.extend(rows.map(|r| (r.arrival_index, r.row.ts_recv, r.row.trade_id)));
        let rows = catalog.rows::<Arrived<Quote>>(VENUE, day(), &symbol).unwrap().map(Result::unwrap);
        quotes.extend(rows.map(|r| (r.arrival_index, r.row.ts_recv, r.row.update_id)));
    }
    [trades, quotes]
}

#[test]
fn rows_of_both_journals_are_numbered_in_receive_order() {
    let journal = split_around_midnight(vec![]);
    let store = tempfile::tempdir().unwrap();
    let report = closed_from(&BOTH, &journal, &store, day());
    let [trades, quotes] = stored(&store);
    assert!(trades.len() > 1_000 && quotes.len() > 1_000);
    let mut all = [trades, quotes].concat();
    all.sort_unstable();
    assert!(all.iter().map(|r| r.0).eq(0..report.stats.records), "indexes are unique and gapless");
    assert!(all.is_sorted_by_key(|r| r.1), "index order is receive time order");
}

/// The rows are the same as with a single connection, and the order in which journals are
/// listed does not matter.
#[test]
fn the_result_does_not_depend_on_how_the_feed_was_split() {
    let journal = split_around_midnight(vec![]);
    let (store, swapped, single) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let report = closed_from(&BOTH, &journal, &store, day());
    assert_eq!(report.manifest, closed_from(&[QUOTES, TRADES], &journal, &swapped, day()).manifest);
    let inputs: BTreeSet<&str> = report.manifest.inputs.iter().map(|i| i.endpoint.as_str()).collect();
    assert!(inputs.into_iter().eq(BOTH), "both journals are recorded as inputs");

    let whole = tempfile::tempdir().unwrap();
    let (from, to) = (day().end().plus_s(-3_600), day().end().plus_s(3_600));
    collect(whole.path(), &market(from, to), from, to, vec![]);
    closed(whole.path(), single.path(), day());
    let rows = |store| stored(store).map(|rows| rows.into_iter().map(|r| (r.1, r.2)).collect::<Vec<_>>());
    assert_eq!(rows(&store), rows(&single));
}

#[test]
fn a_disconnect_breaks_only_the_streams_of_its_own_connection() {
    let outage = Fault::Outage { from: day().end().plus_s(-1_800), to: day().end().plus_s(-1_700) };
    let journal = split_around_midnight(vec![outage]);
    let store = tempfile::tempdir().unwrap();
    let report = closed_from(&BOTH, &journal, &store, day());
    let broken: BTreeSet<Channel> =
        caused_by(GapCause::Disconnected, &report).iter().map(|g| g.stream.channel).collect();
    assert!(broken.into_iter().eq([Channel::Trades]), "{:?}", report.gaps);
}

#[test]
fn a_day_is_closed_only_when_every_journal_is_sealed() {
    let journal = split_around_midnight(vec![]);
    let store = tempfile::tempdir().unwrap();
    let last = day().next();
    closed_from(&BOTH, &journal, &store, day());
    DayFiles::new(journal.path(), TRADES, last).write_seal().unwrap();
    let open = close_from(&BOTH, journal.path(), store.path(), last);
    assert!(matches!(open, CloseOutcome::NotReady(NotReady::NotSealed)));
    DayFiles::new(journal.path(), QUOTES, last).write_seal().unwrap();
    closed_from(&BOTH, &journal, &store, last);
}

/// Raw data is deleted per journal, and one of them can be kept. From that one alone, the day would lose rows.
#[test]
fn a_day_is_not_rebuilt_once_some_of_its_raw_data_is_deleted() {
    let journal = split_around_midnight(vec![]);
    let store = tempfile::tempdir().unwrap();
    let stored = closed_from(&BOTH, &journal, &store, day()).manifest;
    let (journal_root, store_root) = (journal.path(), store.path());
    let request = CloseRequest {
        journal_root,
        store_root,
        endpoints: &BOTH,
        venue: VENUE,
        day: day(),
        quiet_ns: QUIET_NS,
    };
    for endpoint in [QUOTES, TRADES] {
        std::fs::remove_dir_all(DayFiles::new(journal_root, endpoint, day()).dir()).unwrap();
        assert!(is_current(&request).unwrap());
        assert!(matches!(close_day(&request).unwrap(), CloseOutcome::NotReady(NotReady::RawDeleted)));
        let after = Catalog::new(store_root).manifest(Dataset::Market, VENUE, day()).unwrap();
        assert_eq!(after.as_ref(), Some(&stored));
    }
}

/// If one collector was down all day, the streams it carried on the previous day become
/// gaps of the whole day.
#[test]
fn a_journal_silent_for_a_whole_day_becomes_a_gap() {
    let journal = split_around_midnight(vec![]);
    let store = tempfile::tempdir().unwrap();
    let silent = day().next();
    DayFiles::new(journal.path(), TRADES, silent).write_seal().unwrap();
    std::fs::remove_dir_all(DayFiles::new(journal.path(), QUOTES, silent).dir()).unwrap();
    assert_eq!(list_days(journal.path(), QUOTES).unwrap(), [day()]);
    closed_from(&BOTH, &journal, &store, day());
    let report = closed_from(&BOTH, &journal, &store, silent);
    let mut quotes = caused_by(GapCause::CollectorDown, &report);
    quotes.retain(|g| g.stream.channel == Channel::Quotes);
    assert_eq!(quotes.len(), streams().len() / 2);
    let whole = |g: &&Gap| (g.from, g.to) == (silent.start(), silent.end());
    assert!(quotes.iter().all(whole), "{quotes:?}");
}
