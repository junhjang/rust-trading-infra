//! The order book in the store, against the book that the exchange had.

#![allow(clippy::unwrap_used)]

mod common;

use common::*;
use tempfile::TempDir;
use tp_journal::{DayFiles, JournalConfig, JournalWriter, line_journal};
use tp_schema::*;
use tp_store::*;
use tp_synth::{Fault, Market, SymbolSpec, default_symbols};

const HOUR: i64 = 3_600;

fn at(s: i64) -> TsNs {
    day().start().plus_s(s)
}

fn spec(venue: Venue) -> SymbolSpec {
    default_symbols().into_iter().find(|s| s.venue == venue).unwrap()
}

fn endpoint(venue: Venue, line: u8) -> String {
    line_journal(&format!("{venue}_depth_ws"), line)
}

/// A symbol whose book changes every 20 ms on average, for `hours`.
fn market_of(venue: Venue, seed: u64, hours: i64) -> Market {
    let spec = spec(venue);
    let mut market = Market::generate(seed, venue, std::slice::from_ref(&spec), at(0), at(hours * HOUR));
    market.add_depth(seed, &spec, 20);
    market
}

struct Stored {
    journal: TempDir,
    store: TempDir,
    report: CloseReport,
}

fn request<'a>(
    stored: &'a Stored,
    names: &'a [&'a str],
    venue: Venue,
    store: &'a std::path::Path,
    day: UtcDay,
) -> CloseRequest<'a> {
    CloseRequest {
        journal_root: stored.journal.path(),
        store_root: store,
        endpoints: names,
        venue,
        day,
        quiet_ns: QUIET_NS,
    }
}

/// Collects on two lines, with these faults, and closes the day.
fn stored(market: &Market, hours: i64, faults: [Vec<Fault>; 2], lag: u64) -> Stored {
    let (journal, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let venue = market.venue;
    let names = [endpoint(venue, 0), endpoint(venue, 1)];
    for (name, faults) in names.iter().zip(faults) {
        collect_books(name, journal.path(), market, (at(0), at(hours * HOUR)), faults, lag);
        DayFiles::new(journal.path(), name, day()).write_seal().unwrap();
    }
    let request = CloseRequest {
        journal_root: journal.path(),
        store_root: store.path(),
        endpoints: &[&names[0], &names[1]],
        venue,
        day: day(),
        quiet_ns: QUIET_NS,
    };
    match close_day(&request).unwrap() {
        CloseOutcome::Closed(report) => Stored { journal, store, report: *report },
        CloseOutcome::NotReady(why) => panic!("{why:?}"),
    }
}

/// The messages of the day in the order they were stored, as the rows of each.
fn messages(catalog: &Catalog, venue: Venue, symbol: &Symbol) -> Vec<Vec<LevelRow>> {
    let rows = catalog.rows::<LevelRow>(venue, day(), symbol).unwrap();
    let mut messages: Vec<Vec<LevelRow>> = Vec::new();
    for row in rows {
        let row = row.unwrap();
        match messages.last_mut() {
            Some(last) if last[0].arrival_index == row.arrival_index => last.push(row),
            _ => messages.push(vec![row]),
        }
    }
    messages
}

/// What the check found.
#[derive(Debug, Default)]
struct Checked {
    messages: usize,
    snapshots: usize,
    /// Times that were asked for, and how many of them were inside a gap.
    asked: usize,
    unknown: usize,
}

/// After every stored message, and at times in between, the stored book is the exchange's. Messages that were
/// received at the same time cannot be told apart by time, so the book is compared after the last of them.
fn check(market: &Market, stored: &Stored, seed: u64) -> Checked {
    let catalog = Catalog::new(stored.store.path());
    let symbol = market.depths[0].symbol.clone();
    let messages = messages(&catalog, market.venue, &symbol);
    let mut reader = BookReader::open(&catalog, market.venue, day(), &symbol).unwrap();
    let mut checked = Checked { messages: messages.len(), ..Default::default() };
    let mut rng = tp_synth::Rng::new(seed);
    let truth = |ts_event: Option<TsNs>| market.book(&symbol, ts_event.unwrap());
    let mut last: Option<&Vec<LevelRow>> = None;
    for (n, message) in messages.iter().enumerate() {
        checked.snapshots += usize::from(message[0].flags.has(Flags::SNAPSHOT));
        let next = messages.get(n + 1).map(|m| m[0].ts_recv);
        if next == Some(message[0].ts_recv) {
            continue;
        }
        // Times between the last message and this one: the book is the one of the last message, or unknown.
        let from = last.map_or(at(0), |l| l[0].ts_recv);
        // In order, because the reader starts over when it goes back in time.
        let span = message[0].ts_recv.since(from).max(1) - 1;
        let mut times = [0; 3].map(|_| from.plus_ns(rng.between(0, span)));
        times.sort();
        for t in times {
            checked.asked += 1;
            match (reader.at(t).unwrap().cloned(), last) {
                (Some(book), Some(last)) => assert_eq!(Some(book), truth(last[0].ts_event), "at {t:?}"),
                (Some(book), None) => panic!("a book before the first message: {book:?}"),
                (None, _) => checked.unknown += 1,
            }
        }
        // The message itself: exactly the exchange's book.
        let book = reader.at(message[0].ts_recv).unwrap().cloned();
        let (id, time) = (message[0].update_id, message[0].ts_recv);
        assert_eq!(book, truth(message[0].ts_event), "after message {id} at {time:?}");
        last = Some(message);
    }
    checked
}

fn faults_of(venue: Venue, seed: u64, hours: i64) -> [Vec<Fault>; 2] {
    let symbol = spec(venue).symbol;
    let mut rng = tp_synth::Rng::new(seed ^ 0x51);
    let mut lines: [Vec<Fault>; 2] = Default::default();
    let mut s = 120;
    while s < hours * HOUR - 300 {
        s += rng.between(30, 600);
        let line = rng.between(0, 1) as usize;
        let to = s + rng.between(1, 40);
        let at_s = at(s);
        let fault = match rng.between(0, 5) {
            0 => Fault::Outage { from: at_s, to: at(to) },
            1 => Fault::Freeze { from: at_s, to: at(to) },
            2 | 3 => Fault::DropDepth { symbol: symbol.clone(), at: at_s },
            4 => Fault::DropDepth { symbol: symbol.clone(), at: at_s },
            _ => Fault::Outage { from: at_s, to: at(s + 3) },
        };
        // Sometimes the same message is missing on both lines, or both are down.
        if rng.one_in(5) {
            lines[1 - line].push(fault.clone());
        }
        lines[line].push(fault);
        if rng.one_in(4) {
            lines[0].push(Fault::Outage { from: at(s + 100), to: at(s + 130) });
            lines[1].push(Fault::Outage { from: at(s + 110), to: at(s + 125) });
        }
    }
    if venue == Venue::Okx {
        lines[0].push(Fault::ResetSeq { at: at(hours * HOUR / 2) });
        lines[1].push(Fault::ResetSeq { at: at(hours * HOUR / 2) });
    }
    lines
}

fn run(venue: Venue, seed: u64, hours: i64) -> Checked {
    let market = market_of(venue, seed, hours);
    let stored = stored(&market, hours, faults_of(venue, seed, hours), 1 + seed % 6);
    check(&market, &stored, seed)
}

/// Seeds that run in the test. `BOOK_SEEDS=n` runs the first `n` seeds, which takes long.
fn seeds() -> u64 {
    std::env::var("BOOK_SEEDS").ok().and_then(|n| n.parse().ok()).unwrap_or(2)
}

fn depth_hashes(report: &CloseReport) -> Vec<(String, String)> {
    let files = report.manifest.files.iter().filter(|f| f.table == "depth");
    files.map(|f| (f.path.clone(), f.sha256.clone())).collect()
}

#[test]
fn closing_a_day_twice_gives_the_same_depth_bytes() {
    let market = market_of(Venue::Okx, 3, 1);
    let first = stored(&market, 1, faults_of(Venue::Okx, 3, 1), 2);
    let again = tempfile::tempdir().unwrap();
    let names = [endpoint(Venue::Okx, 0), endpoint(Venue::Okx, 1)];
    let names = [names[0].as_str(), names[1].as_str()];
    let second = match close_day(&request(&first, &names, Venue::Okx, again.path(), day())).unwrap() {
        CloseOutcome::Closed(report) => *report,
        CloseOutcome::NotReady(why) => panic!("{why:?}"),
    };
    assert!(!depth_hashes(&first.report).is_empty());
    assert_eq!(depth_hashes(&first.report), depth_hashes(&second));
}

#[test]
fn no_book_is_read_inside_a_gap() {
    for venue in [Venue::BinanceUsdm, Venue::Okx] {
        let market = market_of(venue, 5, 1);
        let stored = stored(&market, 1, faults_of(venue, 5, 1), 3);
        let catalog = Catalog::new(stored.store.path());
        let symbol = market.depths[0].symbol.clone();
        let stream = StreamKey::new(venue, Channel::Depth, symbol.clone());
        let gaps: Vec<Gap> =
            catalog.gaps(venue, day()).unwrap().unwrap().into_iter().filter(|g| g.stream == stream).collect();
        let inside: Vec<&Gap> =
            gaps.iter().filter(|g| g.from > at(0) && g.to < at(HOUR) && g.to.since(g.from) > 2).collect();
        assert!(!inside.is_empty(), "{venue}: {gaps:?}");
        let mut reader = BookReader::open(&catalog, venue, day(), &symbol).unwrap();
        for gap in inside {
            let middle = gap.from.plus_ns(gap.to.since(gap.from) / 2);
            assert!(reader.at(gap.from).unwrap().is_some(), "{venue} at the start of {gap:?}");
            assert_eq!(reader.at(middle).unwrap(), None, "{venue} in {gap:?}");
            assert!(reader.at(gap.to).unwrap().is_some(), "{venue} at the end of {gap:?}");
        }
    }
}

#[test]
fn a_day_starts_with_the_book_of_the_day_before() {
    for venue in [Venue::BinanceUsdm, Venue::Okx] {
        let spec = spec(venue);
        let (from, to) = (at(-HOUR), at(HOUR));
        let mut market = Market::generate(9, venue, std::slice::from_ref(&spec), from, to);
        market.add_depth(9, &spec, 50);
        let (journal, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let names = [endpoint(venue, 0), endpoint(venue, 1)];
        for name in &names {
            collect_books(name, journal.path(), &market, (from, to), vec![], 2);
            for d in [day().prev(), day()] {
                DayFiles::new(journal.path(), name, d).write_seal().unwrap();
            }
        }
        let names = [names[0].as_str(), names[1].as_str()];
        for d in [day().prev(), day()] {
            let request = CloseRequest {
                journal_root: journal.path(),
                store_root: store.path(),
                endpoints: &names,
                venue,
                day: d,
                quiet_ns: QUIET_NS,
            };
            assert!(matches!(close_day(&request).unwrap(), CloseOutcome::Closed(_)));
        }
        let catalog = Catalog::new(store.path());
        let symbol = market.depths[0].symbol.clone();
        let first = messages(&catalog, venue, &symbol).remove(0);
        assert_eq!((first[0].ts_recv, first[0].flags.has(Flags::SNAPSHOT)), (at(0), true), "{venue}");
        // It is the book that the exchange had just before midnight, and the day goes on from it.
        let mut reader = BookReader::open(&catalog, venue, day(), &symbol).unwrap();
        let before = market.book(&symbol, at(0).plus_ns(-1)).unwrap();
        assert_eq!(reader.at(at(0)).unwrap(), Some(&before), "{venue}");
        let last = messages(&catalog, venue, &symbol).into_iter().rfind(|m| m[0].ts_recv <= at(600)).unwrap();
        assert_eq!(market.book(&symbol, last[0].ts_event.unwrap()), reader.at(at(600)).unwrap().cloned());
    }
}

#[test]
fn the_stored_book_equals_the_exchanges_after_every_message() {
    for venue in [Venue::BinanceUsdm, Venue::Okx] {
        let (mut repairs, mut unknown) = (0, 0);
        for seed in 1..=seeds() {
            let checked = run(venue, seed, 1);
            assert!(checked.messages > 10_000, "{venue} {seed}: {checked:?}");
            assert!(checked.unknown * 4 < checked.asked, "{venue} {seed}: {checked:?}");
            // Each seed has its own faults. The first whole book of a day is not a repair.
            repairs += checked.snapshots - 1;
            unknown += checked.unknown;
        }
        // Over all seeds the faults broke the book, and it was made right again.
        assert!(repairs > 0 && unknown > 0, "{venue}: {repairs} repairs, {unknown} samples without a book");
    }
}

/// The collector stops ten minutes before midnight and starts again five minutes after it.
#[test]
fn a_day_that_begins_with_a_new_process_has_no_book_at_midnight() {
    for venue in [Venue::BinanceUsdm, Venue::Okx] {
        let spec = spec(venue);
        let mut market = Market::generate(9, venue, std::slice::from_ref(&spec), at(-HOUR), at(HOUR));
        market.add_depth(9, &spec, 50);
        let (journal, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let name = endpoint(venue, 0);
        for part in [(at(-HOUR), at(-600)), (at(300), at(HOUR))] {
            collect_books(&name, journal.path(), &market, part, vec![], 2);
        }
        for day in [day().prev(), day()] {
            DayFiles::new(journal.path(), &name, day).write_seal().unwrap();
            let request = CloseRequest {
                journal_root: journal.path(),
                store_root: store.path(),
                endpoints: &[&name],
                venue,
                day,
                quiet_ns: QUIET_NS,
            };
            assert!(matches!(close_day(&request).unwrap(), CloseOutcome::Closed(_)));
        }
        let catalog = Catalog::new(store.path());
        let mut reader = BookReader::open(&catalog, venue, day(), &market.depths[0].symbol).unwrap();
        let known = [0, 299, 600].map(|s| reader.at(at(s)).unwrap().is_some());
        assert_eq!(known, [false, false, true], "{venue}");
    }
}

/// After a gap, every order of the symbol is gone, and there is no new one until the next day.
#[test]
fn an_empty_book_is_stored_as_one() {
    let (journal, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (name, symbol) = (endpoint(Venue::Okx, 0), Symbol::from("BTC-USDT"));
    let stream = StreamKey::new(Venue::Okx, Channel::Depth, symbol.clone());
    let signal = |s, kind| JournalEntry::Signal(Signal { ts_recv: at(s), kind });
    // Received at `s`, and made by the exchange `ago` seconds before.
    let books = |(s, ago): (i64, i64), action: &str, (prev, seq): (i64, u64), bids: &str, asks: &str| {
        let ts = at(s - ago).ms();
        let payload = format!(
            r#"{{"arg":{{"channel":"books","instId":"BTC-USDT"}},"action":"{action}","data":[{{"asks":[{asks}],"bids":[{bids}],"ts":"{ts}","checksum":0,"prevSeqId":{prev},"seqId":{seq}}}]}}"#
        );
        let origin = Origin::Ws { conn: 1, seq };
        JournalEntry::Frame(RawFrame { ts_recv: at(s), origin, payload: payload.into_bytes() })
    };
    let mut writer = JournalWriter::new(journal.path(), &name, JournalConfig::default());
    for entry in [
        signal(-50, SignalKind::ProcessStart { streams: vec![stream] }),
        signal(-50, SignalKind::Connected { conn: 1 }),
        books((-40, 0), "snapshot", (-1, 10), r#"["100","5","0","1"]"#, ""),
        books((-30, 0), "update", (20, 21), r#"["100","0","0","0"]"#, ""),
        books((-29, 2), "snapshot", (-1, 20), r#"["100","5","0","1"]"#, ""),
        signal(-10, SignalKind::Alive { conn: 1 }),
        signal(10, SignalKind::Alive { conn: 1 }),
        books((20, 0), "update", (21, 22), "", r#"["101","2","0","1"]"#),
    ] {
        writer.append(&entry).unwrap();
    }
    writer.flush().unwrap();
    for day in [day().prev(), day()] {
        DayFiles::new(journal.path(), &name, day).write_seal().unwrap();
        let request = CloseRequest {
            journal_root: journal.path(),
            store_root: store.path(),
            endpoints: &[&name],
            venue: Venue::Okx,
            day,
            quiet_ns: QUIET_NS,
        };
        assert!(matches!(close_day(&request).unwrap(), CloseOutcome::Closed(_)));
    }
    let catalog = Catalog::new(store.path());
    let levels = |day, s| {
        let mut reader = BookReader::open(&catalog, Venue::Okx, day, &symbol).unwrap();
        reader.at(at(s)).unwrap().map(|book| (book.bids.len(), book.asks.len()))
    };
    let evening = [-40, -35, -29].map(|s| levels(day().prev(), s));
    assert_eq!(evening, [Some((1, 0)), None, Some((0, 0))]);
    assert_eq!([0, 20].map(|s| levels(day(), s)), [Some((0, 0)), Some((0, 1))]);
}
