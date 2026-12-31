//! What a day says about its own completeness, on days written message by message.
//!
//! BTCUSDT has a trade and a quote every 10 seconds, XYZUSDT every 10 minutes.

#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use tp_journal::{JournalConfig, JournalWriter};
use tp_ops::*;
use tp_schema::*;
use tp_store::*;

const BTC: &str = "BTCUSDT";
const XYZ: &str = "XYZUSDT";
const EVERY_S: [(&str, i64); 2] = [(BTC, 10), (XYZ, 600)];
const TRADES: &str = "binance_usdm_market_ws";
const QUOTES: &str = "binance_usdm_public_ws";

fn day(n: i32) -> UtcDay {
    UtcDay(20_458 + n)
}

fn at(n: i32, hour: i64, minute: i64) -> TsNs {
    day(n).start().plus_s(3_600 * hour + 60 * minute)
}

/// When a message arrives that the exchange sent at `ts`.
fn received(ts: TsNs) -> TsNs {
    ts.plus_ms(5)
}

/// The ID of the trade or quote at a time that has one.
fn id(symbol: &str, ts: TsNs) -> u64 {
    let (_, every) = EVERY_S.into_iter().find(|(s, _)| *s == symbol).unwrap();
    (ts.since(at(-1, 0, 0)) / time::NS_PER_S / every) as u64
}

fn signal(ts_recv: TsNs, kind: SignalKind) -> JournalEntry {
    JournalEntry::Signal(Signal { ts_recv, kind })
}

fn start(ts: TsNs, symbols: &[&str], channels: &[Channel]) -> Vec<JournalEntry> {
    let of =
        |s: &&str| channels.iter().map(|c| StreamKey::new(Venue::BinanceUsdm, *c, *s)).collect::<Vec<_>>();
    vec![signal(ts, SignalKind::ProcessStart { streams: symbols.iter().flat_map(of).collect() })]
}

fn up(ts: TsNs) -> JournalEntry {
    signal(ts, SignalKind::Connected { conn: 1 })
}

/// Nothing arrives from `from` on. The connection is given up 20 seconds later, and tried again until `to`.
fn cut(from: TsNs, to: TsNs) -> Vec<JournalEntry> {
    let tries = (1..).map(|n| from.plus_s(20 * n)).take_while(|ts| *ts < to);
    let failed = |ts| signal(ts, SignalKind::Disconnected { conn: 1, reason: "test".into() });
    tries.map(failed).chain([up(to)]).collect()
}

fn message(channel: Channel, symbol: &str, id: u64, ts: TsNs) -> JournalEntry {
    let ms = ts.ms();
    let text = match channel {
        Channel::Trades => format!(
            r#"{{"e":"aggTrade","E":{ms},"s":"{symbol}","a":{id},"p":"100","q":"1","f":1,"l":1,"T":{ms},"m":false}}"#
        ),
        Channel::Quotes => format!(
            r#"{{"e":"bookTicker","u":{id},"E":{ms},"T":{ms},"s":"{symbol}","b":"99","B":"1","a":"101","A":"1"}}"#
        ),
        Channel::Marks | Channel::Funding => unreachable!("not subscribed here"),
        Channel::Depth => unreachable!("no order books here"),
    };
    let origin = Origin::Ws { conn: 1, seq: 0 };
    JournalEntry::Frame(RawFrame { ts_recv: received(ts), origin, payload: text.into_bytes() })
}

/// Everything that the exchange sends from `from` to just before `to`.
fn market(from: TsNs, to: TsNs, symbols: &[&str], channels: &[Channel]) -> Vec<JournalEntry> {
    let mut entries = Vec::new();
    for ts in (0..to.since(from) / time::NS_PER_S / 10).map(|n| from.plus_s(10 * n)) {
        for (symbol, every) in EVERY_S {
            if symbols.contains(&symbol) && ts.since(day(0).start()) % (every * time::NS_PER_S) == 0 {
                entries.extend(channels.iter().map(|c| message(*c, symbol, id(symbol, ts), ts)));
            }
        }
    }
    entries
}

const BOTH: [&str; 2] = [BTC, XYZ];
const ALL: [Channel; 2] = [Channel::Trades, Channel::Quotes];

/// Writes the journals and closes the days from 0 on.
fn close(journals: &[(&str, Vec<JournalEntry>)], days: i32) -> Vec<CloseReport> {
    let root = tempfile::tempdir().unwrap();
    let (journal, store) = (root.path().join("journal"), root.path().join("store"));
    for (endpoint, entries) in journals {
        let mut writer = JournalWriter::new(&journal, endpoint, JournalConfig::default());
        entries.iter().for_each(|entry| writer.append(entry).unwrap());
        writer.seal_day().unwrap();
    }
    let endpoints: Vec<&str> = journals.iter().map(|(endpoint, _)| *endpoint).collect();
    let of_day = |n| {
        let request = CloseRequest {
            journal_root: &journal,
            store_root: &store,
            endpoints: &endpoints,
            venue: Venue::BinanceUsdm,
            day: day(n),
            quiet_ns: 35 * time::NS_PER_S,
        };
        match close_day(&request).unwrap() {
            CloseOutcome::Closed(report) => *report,
            CloseOutcome::NotReady(why) => panic!("{why:?}"),
        }
    };
    (0..days).map(of_day).collect()
}

/// Day 1 of a collector that has run since the evening before and goes on until midnight, except for `cuts`.
fn day_with_cuts(cuts: &[(TsNs, TsNs)]) -> CloseReport {
    let from = at(0, 23, 0);
    let mut entries = start(from, &BOTH, &ALL);
    entries.push(up(from));
    let mut next = from;
    for (cut_from, cut_to) in cuts {
        entries.extend(market(next, *cut_from, &BOTH, &ALL));
        entries.extend(cut(*cut_from, *cut_to));
        next = *cut_to;
    }
    entries.extend(market(next, at(2, 0, 0), &BOTH, &ALL));
    close(&[(TRADES, entries)], 2).pop().unwrap()
}

fn found(report: &CloseReport) -> Completeness {
    Completeness::of(report, &Recovered::new())
}

fn symbols(of: &[&str]) -> BTreeSet<Symbol> {
    of.iter().map(|s| (*s).into()).collect()
}

const WHOLE_DAY_NS: i64 = 86_400 * time::NS_PER_S;

#[test]
fn one_cut_of_four_streams_is_one_incident() {
    let report = day_with_cuts(&[(at(1, 3, 10), at(1, 3, 14))]);
    assert_eq!(report.gaps.len(), 4);
    let last = received(at(1, 3, 10).plus_s(-10));
    // The next quote of XYZUSDT comes long after that of BTCUSDT. The time before it counts once.
    let no_quote_ns = received(at(1, 3, 20)).since(last);
    let incident = Incident {
        from: last,
        to: at(1, 3, 14),
        causes: [GapCause::Disconnected].into(),
        symbols: symbols(&[]),
        restarted: symbols(&[]),
        taken_out: symbols(&[]),
        began: None,
        missed_trades: 24 + 1,
        uncounted: false,
        recovered_trades: 0,
        recovered_after_ns: None,
        no_quote_ns,
        books: symbols(&[]),
        no_book_ns: 0,
    };
    assert_eq!(incident.what(), "no connection");
    let day = found(&report);
    assert_eq!(day.incidents, [incident]);
    assert_eq!((day.collected_ns(), day.no_quote_ns), (WHOLE_DAY_NS, no_quote_ns));
    assert_eq!(day.received_trades, 8_640 + 144 - 25);
    assert!(day.part_of_day.is_empty() && day.uncounted.is_empty() && day.counted_later.is_empty());
}

#[test]
fn recovered_trades_count_from_the_trade_that_showed_the_gap() {
    let report = day_with_cuts(&[(at(1, 3, 10), at(1, 3, 14)), (at(1, 5, 0), at(1, 5, 1))]);
    let arrived = |symbol, from: TsNs, n: u64, at: TsNs| {
        let first = id(symbol, from);
        (Symbol::from(symbol), (first..first + n).map(|id| (id, at)).collect::<BTreeMap<_, _>>())
    };
    let of_btc = arrived(BTC, at(1, 3, 10), 24, received(at(1, 3, 14)).plus_ms(400));
    let of_xyz = arrived(XYZ, at(1, 3, 10), 1, received(at(1, 3, 20)).plus_ms(300));
    let day = Completeness::of(&report, &Recovered::from([of_btc, of_xyz]));
    let recovered = |i: &Incident| (i.missed_trades, i.recovered_trades, i.recovered_after_ns);
    let ms = |ms| Some(ms * time::NS_PER_MS);
    assert!(day.incidents.iter().map(recovered).eq([(25, 25, ms(400)), (7, 0, None)]));
}

#[test]
fn time_before_the_first_start_is_not_an_incident() {
    let mut entries = start(at(0, 9, 0), &[BTC], &ALL);
    entries.push(up(at(0, 9, 0)));
    entries.extend(market(at(0, 9, 0), at(0, 14, 0), &[BTC], &ALL));
    entries.extend(start(at(0, 14, 0).plus_s(3), &BOTH, &ALL));
    entries.push(up(at(0, 14, 0).plus_s(5)));
    entries.extend(market(at(0, 14, 0).plus_s(10), at(0, 18, 0), &BOTH, &ALL));
    let day = found(&close(&[(TRADES, entries)], 1)[0]);

    let stopped = received(at(0, 18, 0).plus_s(-10));
    let restart = (received(at(0, 14, 0).plus_s(-10)), at(0, 14, 0).plus_s(5));
    assert_eq!(day.collected, [(at(0, 9, 0), restart.0), (restart.1, stopped)]);
    let part = [(BTC, (at(0, 9, 0), stopped)), (XYZ, (restart.1, stopped))];
    assert!(day.part_of_day.into_iter().eq(part.map(|(symbol, times)| (symbol.into(), times))));
    let [incident] = day.incidents.as_slice() else { panic!("{:?}", day.incidents) };
    assert_eq!(((incident.from, incident.to), incident.missed_trades), (restart, 1));
    assert_eq!(incident.what(), "collector restarted");
    assert_eq!(day.no_quote_ns, 20 * time::NS_PER_S);
    // The collector is not there at midnight.
    assert_eq!((day.open_since, day.uncounted.len(), day.counted_later.len()), (Some(stopped), 0, 0));
}

#[test]
fn a_start_shortly_before_midnight_is_no_incident_of_the_next_day() {
    let mut entries = start(at(1, 0, 0).plus_s(-2), &[BTC], &ALL);
    entries.push(up(at(1, 0, 0).plus_s(1)));
    entries.extend(market(at(1, 0, 0).plus_s(10), at(2, 0, 0), &[BTC], &ALL));
    let [before, after] = [0, 1].map(|n| found(&close(&[(TRADES, entries.clone())], 2)[n]));
    assert_eq!((before.collected, before.incidents.len()), (vec![], 0));
    let part = (at(1, 0, 0).plus_s(1), at(2, 0, 0));
    assert_eq!(after.part_of_day, BTreeMap::from([(BTC.into(), part)]));
    assert_eq!((after.incidents.len(), after.uncounted.len()), (0, 0));
}

/// Of the two connections to this exchange, the one for trades works only half an hour later.
#[test]
fn a_symbol_begins_with_the_last_of_its_streams() {
    let journal = |connected: TsNs, channel| {
        let mut entries = start(at(0, 9, 0), &[BTC], &[channel]);
        entries.extend(cut(at(0, 9, 0), connected));
        entries.extend(market(connected, at(1, 0, 0), &[BTC], &[channel]));
        entries
    };
    let trades = (TRADES, journal(at(0, 9, 30), Channel::Trades));
    let day = found(&close(&[trades, (QUOTES, journal(at(0, 9, 0), Channel::Quotes))], 1)[0]);
    assert_eq!(day.collected, [(at(0, 9, 0), at(1, 0, 0))]);
    assert_eq!(day.part_of_day, BTreeMap::from([(BTC.into(), (at(0, 9, 30), at(1, 0, 0)))]));
    assert_eq!((day.incidents.len(), day.no_quote_ns, day.uncounted.len()), (0, 0, 0));
}

#[test]
fn a_gap_open_at_midnight_counts_on_the_day_it_ends() {
    let mut entries = start(at(0, 9, 0), &BOTH, &ALL);
    entries.push(up(at(0, 9, 0)));
    entries.extend(market(at(0, 9, 0), at(0, 23, 50), &BOTH, &ALL));
    entries.extend(cut(at(0, 23, 50), at(1, 0, 10)));
    entries.extend(market(at(1, 0, 10), at(2, 0, 0), &BOTH, &ALL));
    let reports = close(&[(TRADES, entries)], 2);

    let last = received(at(0, 23, 50).plus_s(-10));
    let before = found(&reports[0]);
    assert_eq!((before.incidents.len(), before.open_since), (0, Some(last)));
    assert!(before.counted_later.iter().eq([(&BTC.into(), &last), (&XYZ.into(), &last)]));
    assert_eq!(before.no_quote_ns, at(1, 0, 0).since(last));

    let after = found(&reports[1]);
    let [incident] = after.incidents.as_slice() else { panic!("{:?}", after.incidents) };
    assert_eq!((incident.from, incident.to), (at(1, 0, 0), at(1, 0, 10)));
    assert_eq!((incident.missed_trades, incident.uncounted), (120 + 2, false));
    assert_eq!((after.open_since, after.counted_later.len()), (None, 0));
}

/// The connection is back before midnight, but XYZUSDT has no trade until then.
#[test]
fn a_quiet_symbol_leaves_its_count_to_the_next_day() {
    let report = day_with_cuts(&[(at(1, 23, 50), at(1, 23, 54))]);
    let day = found(&report);
    let last = received(at(1, 23, 50).plus_s(-10));
    assert!(day.counted_later.iter().eq([(&XYZ.into(), &last)]));
    let [incident] = day.incidents.as_slice() else { panic!("{:?}", day.incidents) };
    assert_eq!((incident.missed_trades, incident.uncounted), (24, true));
    assert_eq!((incident.from, incident.to, day.open_since), (last, at(1, 23, 54), None));
}

/// XYZUSDT has no row between the two, so its gap covers both.
#[test]
fn a_quiet_symbol_does_not_join_two_incidents() {
    let day = found(&day_with_cuts(&[(at(1, 3, 1), at(1, 3, 2)), (at(1, 3, 5), at(1, 3, 6))]));
    let last = |minute| received(at(1, 3, minute).plus_s(-10));
    let times = [(last(1), at(1, 3, 2)), (last(5), at(1, 3, 6))];
    assert!(day.incidents.iter().map(|i| (i.from, i.to)).eq(times), "{:?}", day.incidents);
    assert_eq!(day.no_quote_ns, received(at(1, 3, 10)).since(last(1)));
}

#[test]
fn trades_that_nobody_can_count_are_not_zero() {
    let from = at(0, 9, 0);
    let mut entries = start(from, &[BTC], &ALL);
    entries.push(up(from));
    entries.extend(market(from, at(0, 10, 0), &[BTC], &ALL));
    entries.extend((1..=3).map(|id| message(Channel::Trades, BTC, id, at(0, 10, 0).plus_s(10 * id as i64))));
    let day = found(&close(&[(TRADES, entries)], 1)[0]);
    assert_eq!(day.uncounted, symbols(&[BTC]));
    let [incident] = day.incidents.as_slice() else { panic!("{:?}", day.incidents) };
    assert_eq!((incident.missed_trades, incident.uncounted), (0, true));
    assert_eq!(incident.what(), "numbering started over (BTCUSDT)");
}

#[test]
fn skipped_trades_name_the_symbol() {
    let from = at(0, 9, 0);
    let mut entries = start(from, &BOTH, &ALL);
    entries.push(up(from));
    entries.extend(market(from, at(0, 10, 0), &BOTH, &ALL));
    entries.extend(market(at(0, 10, 0), at(0, 10, 2), &BOTH, &[Channel::Quotes]));
    entries.extend(market(at(0, 10, 2), at(0, 11, 0), &[BTC], &ALL));
    let day = found(&close(&[(TRADES, entries)], 1)[0]);
    let [incident] = day.incidents.as_slice() else { panic!("{:?}", day.incidents) };
    assert_eq!(incident.what(), "trades skipped (BTCUSDT)");
    assert_eq!((incident.missed_trades, incident.no_quote_ns, day.no_quote_ns), (12, 0, 0));
}

#[test]
fn a_status_of_an_older_version_can_be_read() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("status/venue=okx");
    fs::create_dir_all(&dir).unwrap();
    let old = r#"{"venue":"okx","day":"2026-01-05","revision":1,"rows":5,"gaps":14,"unparsed":0,
        "missing_trades":3,"backfilled_trades":3,"trade_delay":DELAY,"minutes":{"match":2},"unusable":{},
        "format":{"passed":true,"problems":[]},"shape":{"kinds":{}},"tables":{},"replicated":true}"#;
    let delay = serde_json::to_string(&tp_telemetry::LatencySummary::default()).unwrap();
    fs::write(dir.join("date=2026-01-05.json"), old.replace("DELAY", &delay)).unwrap();
    let status = DayStatus::load(root.path(), Venue::Okx, "2026-01-05".parse().unwrap()).unwrap().unwrap();
    assert_eq!((status.rows, status.completeness), (5, None));
}
