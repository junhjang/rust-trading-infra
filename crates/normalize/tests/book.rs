//! The order book of a symbol that two connections ("lines") deliver: which messages are stored, when the book is
//! right, and when it is not known.

#![allow(clippy::unwrap_used)]

use tp_normalize::{Break, Normalizer, NormalizerState, codec_for};
use tp_schema::*;

const A: u8 = 0;
const B: u8 = 1;
const BTC: &str = "BTCUSDT";
const SWAP: &str = "BTC-USDT-SWAP";

type Entry = (u8, JournalEntry);

fn at(ms: i64) -> TsNs {
    "2026-01-05".parse::<UtcDay>().unwrap().start().plus_ns(ms * 1_000_000)
}

fn stream(venue: Venue, symbol: &str) -> StreamKey {
    StreamKey::new(venue, Channel::Depth, symbol)
}

fn signal(ms: i64, line: u8, kind: SignalKind) -> Entry {
    (line, JournalEntry::Signal(Signal { ts_recv: at(ms), kind }))
}

fn up(ms: i64, line: u8) -> Entry {
    signal(ms, line, SignalKind::Connected { conn: 1 })
}

fn down(ms: i64, line: u8) -> Entry {
    signal(ms, line, SignalKind::Disconnected { conn: 1, reason: "test".into() })
}

fn started(ms: i64, line: u8, venue: Venue, symbol: &str) -> Entry {
    signal(ms, line, SignalKind::ProcessStart { streams: vec![stream(venue, symbol)] })
}

/// Levels as the exchanges write them.
fn json(levels: &[(&str, &str)], extra: &str) -> String {
    let level = |(price, qty): &(&str, &str)| format!(r#"["{price}","{qty}"{extra}]"#);
    format!("[{}]", levels.iter().map(level).collect::<Vec<_>>().join(","))
}

fn frame(ms: i64, line: u8, payload: String) -> Entry {
    let origin = Origin::Ws { conn: 1, seq: 0 };
    (line, JournalEntry::Frame(RawFrame { ts_recv: at(ms), origin, payload: payload.into_bytes() }))
}

type Levels<'a> = &'a [(&'a str, &'a str)];

/// A Binance change from `pu` to `u`, which the exchange made at time `t`.
fn bn(ms: i64, line: u8, (pu, u, t): (u64, u64, i64), bids: Levels, asks: Levels) -> Entry {
    let (b, a, t) = (json(bids, ""), json(asks, ""), at(t).ms());
    frame(
        ms,
        line,
        format!(
            r#"{{"stream":"btcusdt@depth@100ms","data":{{"e":"depthUpdate","E":{t},"T":{t},"s":"BTCUSDT","U":{},"u":{u},"pu":{pu},"b":{b},"a":{a}}}}}"#,
            pu + 1
        ),
    )
}

/// The answer to a request for the book, which has the changes up to `id`.
fn rest(ms: i64, line: u8, (id, t): (u64, i64), bids: Levels, asks: Levels) -> Entry {
    let (b, a, t) = (json(bids, ""), json(asks, ""), at(t).ms());
    let request = "/fapi/v1/depth?symbol=BTCUSDT&limit=1000".to_string();
    let payload = format!(r#"{{"lastUpdateId":{id},"E":{t},"T":{t},"bids":{b},"asks":{a}}}"#);
    (
        line,
        JournalEntry::Frame(RawFrame {
            ts_recv: at(ms),
            origin: Origin::Rest { request },
            payload: payload.into_bytes(),
        }),
    )
}

/// An OKX message: the whole book, or changes from `prev` to `seq`.
fn okx(
    ms: i64,
    line: u8,
    action: &str,
    (prev, seq, t): (i64, u64, i64),
    bids: Levels,
    asks: Levels,
) -> Entry {
    let (b, a, t) = (json(bids, r#","0","1""#), json(asks, r#","0","1""#), at(t).ms());
    frame(
        ms,
        line,
        format!(
            r#"{{"arg":{{"channel":"books","instId":"{SWAP}"}},"action":"{action}","data":[{{"asks":{a},"bids":{b},"ts":"{t}","checksum":0,"prevSeqId":{prev},"seqId":{seq}}}]}}"#
        ),
    )
}

struct Run {
    /// What was stored, with the book that the exchange has after each message.
    stored: Vec<Depth>,
    /// The book that results from everything stored.
    book: Book,
    gaps: Vec<(Gap, Break)>,
    normalizer: Normalizer,
}

impl Run {
    fn new(venue: Venue) -> Self {
        Run::resume(venue, NormalizerState::default())
    }

    fn resume(venue: Venue, state: NormalizerState) -> Self {
        Run {
            stored: vec![],
            book: Book::default(),
            gaps: vec![],
            normalizer: Normalizer::resume(venue, state),
        }
    }

    fn feed(mut self, entries: &[Entry]) -> Self {
        for (line, entry) in entries {
            let out = self.normalizer.feed(*line, entry);
            assert_eq!(out.unparsed, None);
            for record in out.records {
                let Record::Depth(depth) = record else { panic!("{record:?}") };
                assert_eq!(depth.ts_recv, entry.ts_recv());
                self.book.apply(&depth);
                self.stored.push(depth);
            }
            self.gaps.extend(out.gaps);
        }
        self
    }

    /// The numbers of the stored messages, and whether each holds the whole book.
    fn ids(&self) -> Vec<(u64, bool)> {
        self.stored.iter().map(|d| (d.update_id, d.flags.has(Flags::SNAPSHOT))).collect()
    }
}

fn book(bids: Levels, asks: Levels) -> Book {
    let side = |levels: Levels| {
        levels.iter().map(|(p, q)| (Price::parse(p).unwrap(), Qty::parse(q).unwrap())).collect()
    };
    Book { bids: side(bids), asks: side(asks) }
}

/// Both lines start, and the first snapshot gives the book up to change 10.
fn binance() -> Run {
    let streams = |line| started(0, line, Venue::BinanceUsdm, BTC);
    let first = rest(30, A, (10, 20), &[("100", "1"), ("99", "2")], &[("101", "3")]);
    Run::new(Venue::BinanceUsdm).feed(&[streams(A), streams(B), up(10, A), up(10, B), first])
}

#[test]
fn the_documented_messages_are_read() {
    let run = Run::new(Venue::BinanceUsdm).feed(&[
        rest(1, A, (1_027_024, 0), &[("4.00000000", "431.00000000")], &[("4.00000200", "12.00000000")]),
        bn(2, A, (1_027_024, 1_027_030, 5), &[("4.0", "0")], &[("4.0000020", "13")]),
    ]);
    assert_eq!(run.book, book(&[], &[("4.000002", "13")]));
    assert_eq!(run.ids(), [(1_027_024, true), (1_027_030, false)]);
}

#[test]
fn a_stream_that_is_new_has_a_gap_until_its_first_book() {
    let run = binance();
    let [(gap, why)] = run.gaps.as_slice() else { panic!("{:?}", run.gaps) };
    assert_eq!((gap.from, gap.to, why.cause), (TsNs(i64::MIN), at(30), GapCause::CollectorDown));
    assert_eq!(run.ids(), [(10, true)]);
    assert_eq!(run.stored[0].flags, Flags::SNAPSHOT.with(Flags::FIRST_AFTER_GAP));
    assert_eq!(run.stored[0].ts_event, Some(at(20)));
    assert_eq!(run.book, book(&[("100", "1"), ("99", "2")], &[("101", "3")]));
}

#[test]
fn a_message_missing_on_one_line_comes_from_the_other() {
    let run = binance().feed(&[
        bn(100, A, (10, 12, 100), &[("100", "5")], &[]),
        bn(101, B, (10, 12, 100), &[("100", "5")], &[]),
        // B is ahead here, because it did not get 12 to 15 yet.
        bn(150, B, (15, 20, 150), &[], &[("101", "0")]),
        bn(160, A, (12, 15, 120), &[("98", "1")], &[]),
        bn(161, A, (15, 20, 150), &[], &[("101", "0")]),
        bn(170, B, (20, 22, 170), &[("99", "0")], &[]),
        bn(171, A, (20, 22, 170), &[("99", "0")], &[]),
    ]);
    assert_eq!(run.ids(), [(10, true), (12, false), (15, false), (20, false), (22, false)]);
    assert_eq!(run.book, book(&[("100", "5"), ("98", "1")], &[]));
    assert_eq!((run.normalizer.stats().book_breaks, run.gaps.len()), (0, 1));
}

#[test]
fn a_message_missing_on_both_lines_breaks_the_book() {
    let run = binance().feed(&[
        bn(100, A, (10, 12, 100), &[("100", "5")], &[]),
        bn(101, B, (10, 12, 100), &[("100", "5")], &[]),
        // Nobody has 12 to 15.
        bn(150, A, (15, 20, 150), &[("100", "6")], &[]),
        bn(151, B, (15, 20, 150), &[("100", "6")], &[]),
        bn(160, A, (20, 25, 160), &[("100", "7")], &[]),
    ]);
    assert_eq!(run.ids(), [(10, true), (12, false)]);
    assert_eq!(run.normalizer.stats().book_breaks, 1);
    // The book is right again when a snapshot fits what waited: 15 to 20 and 20 to 25.
    let run = run.feed(&[rest(200, A, (17, 155), &[("100", "6"), ("98", "9")], &[("101", "3")])]);
    assert_eq!(run.ids(), [(10, true), (12, false), (25, true)]);
    assert_eq!(run.book, book(&[("100", "7"), ("98", "9")], &[("101", "3")]));
    let [_, (gap, why)] = run.gaps.as_slice() else { panic!("{:?}", run.gaps) };
    assert_eq!((gap.from, gap.to, why.cause), (at(100), at(200), GapCause::SequenceJump));
    assert_eq!(run.stored[2].flags, Flags::SNAPSHOT.with(Flags::FIRST_AFTER_GAP));
}

#[test]
fn while_one_line_is_ahead_the_other_can_still_fill_in() {
    let run = binance().feed(&[
        bn(100, A, (10, 12, 100), &[("100", "5")], &[]),
        bn(150, A, (15, 20, 150), &[("100", "6")], &[]),
        bn(160, A, (20, 25, 160), &[("100", "7")], &[]),
        // B gets what A skipped, but B's journal is late.
        bn(170, B, (10, 12, 100), &[("100", "5")], &[]),
        bn(171, B, (12, 15, 120), &[("100", "8")], &[]),
        bn(172, B, (15, 20, 150), &[("100", "6")], &[]),
        bn(173, B, (20, 25, 160), &[("100", "7")], &[]),
    ]);
    assert_eq!(run.ids(), [(10, true), (12, false), (15, false), (20, false), (25, false)]);
    assert_eq!(run.normalizer.stats().book_breaks, 0);
}

#[test]
fn a_line_that_breaks_while_it_holds_the_only_piece_breaks_the_book() {
    let run = binance().feed(&[
        bn(100, A, (10, 12, 100), &[("100", "5")], &[]),
        bn(101, B, (10, 12, 100), &[("100", "5")], &[]),
        bn(150, B, (15, 20, 150), &[("100", "6")], &[]),
        // Line A had 12 to 15, and has not delivered it.
        down(160, A),
    ]);
    assert_eq!(run.normalizer.stats().book_breaks, 1);
    let run = run.feed(&[
        bn(170, B, (20, 25, 170), &[("100", "7")], &[]),
        rest(210, B, (22, 171), &[("100", "7")], &[("101", "3")]),
    ]);
    assert_eq!(run.ids(), [(10, true), (12, false), (25, true)]);
    assert_eq!(run.book, book(&[("100", "7")], &[("101", "3")]));
    assert_eq!(run.gaps.last().unwrap().1.cause, GapCause::SequenceJump);
}

#[test]
fn a_line_that_breaks_while_the_other_has_everything_changes_nothing() {
    let run = binance().feed(&[
        bn(100, A, (10, 12, 100), &[("100", "5")], &[]),
        bn(101, B, (10, 12, 100), &[("100", "5")], &[]),
        down(110, B),
        bn(150, A, (12, 15, 150), &[("100", "6")], &[]),
        up(160, B),
        bn(170, B, (15, 20, 170), &[("100", "7")], &[]),
        bn(171, A, (15, 20, 170), &[("100", "7")], &[]),
    ]);
    assert_eq!(run.ids(), [(10, true), (12, false), (15, false), (20, false)]);
    assert_eq!(run.normalizer.stats().book_breaks, 0);
}

#[test]
fn both_lines_down_is_a_gap_until_the_next_snapshot() {
    let run = binance().feed(&[
        bn(100, A, (10, 12, 100), &[("100", "5")], &[]),
        down(110, A),
        down(111, B),
        up(120, A),
        bn(130, A, (13, 14, 130), &[("100", "9")], &[]),
        rest(2_100, A, (14, 130), &[("100", "9")], &[("101", "1")]),
    ]);
    assert_eq!(run.ids(), [(10, true), (12, false), (14, true)]);
    let (gap, why) = run.gaps.last().unwrap();
    assert_eq!((gap.from, gap.to, why.cause), (at(100), at(2_100), GapCause::Disconnected));
}

#[test]
fn binance_snapshot_behind_the_stream_replays_what_waited() {
    let run = Run::new(Venue::BinanceUsdm).feed(&[
        started(0, A, Venue::BinanceUsdm, BTC),
        up(1, A),
        bn(10, A, (100, 105, 50), &[("100", "2")], &[]),
        bn(11, A, (105, 110, 60), &[("99", "4")], &[("101", "0")]),
        bn(12, A, (110, 120, 70), &[("100", "0")], &[("102", "8")]),
        rest(30, A, (107, 55), &[("100", "1"), ("98", "1")], &[("101", "1")]),
        bn(40, A, (120, 125, 80), &[("97", "1")], &[]),
    ]);
    // 100 to 105 is in the snapshot. 105 to 110 and 110 to 120 are not.
    assert_eq!(run.ids(), [(120, true), (125, false)]);
    assert_eq!(run.book, book(&[("99", "4"), ("98", "1"), ("97", "1")], &[("102", "8")]));
    assert_eq!(run.stored[0].ts_event, Some(at(70)));
}

#[test]
fn binance_snapshot_ahead_of_the_stream_starts_the_chain() {
    let run = Run::new(Venue::BinanceUsdm).feed(&[
        started(0, A, Venue::BinanceUsdm, BTC),
        up(1, A),
        bn(10, A, (100, 105, 50), &[("100", "2")], &[]),
        rest(30, A, (108, 60), &[("100", "3")], &[("101", "1")]),
        // 105 to 108 is old, the next one continues.
        bn(40, A, (105, 108, 60), &[("100", "3")], &[]),
        bn(41, A, (108, 110, 70), &[("99", "1")], &[]),
    ]);
    assert_eq!(run.ids(), [(108, true), (110, false)]);
    assert_eq!(run.book, book(&[("100", "3"), ("99", "1")], &[("101", "1")]));
    assert_eq!(run.normalizer.stats().stale_snapshots, 0);
}

#[test]
fn a_snapshot_older_than_the_chain_is_not_used() {
    let run = Run::new(Venue::BinanceUsdm).feed(&[
        started(0, A, Venue::BinanceUsdm, BTC),
        up(1, A),
        bn(10, A, (200, 205, 50), &[("100", "2")], &[]),
        rest(30, A, (100, 20), &[("100", "1")], &[("101", "1")]),
    ]);
    assert!(run.stored.is_empty());
    assert_eq!(run.normalizer.stats().stale_snapshots, 1);
    // The next one fits.
    let run = run.feed(&[rest(60, A, (203, 45), &[("100", "1")], &[("101", "1")])]);
    assert_eq!(run.ids(), [(205, true)]);
    assert_eq!(run.book, book(&[("100", "2")], &[("101", "1")]));
}

#[test]
fn a_valid_book_is_not_replaced_by_a_snapshot() {
    let run = binance().feed(&[
        bn(100, A, (10, 12, 100), &[("100", "5")], &[]),
        // It has 1,000 levels, and the book more than that from older changes.
        rest(110, B, (12, 100), &[("100", "5")], &[("101", "3"), ("105", "1")]),
    ]);
    assert_eq!(run.ids(), [(10, true), (12, false)]);
    assert_eq!(run.book, book(&[("100", "5"), ("99", "2")], &[("101", "3")]));
}

#[test]
fn a_snapshot_without_levels_is_not_used() {
    let run = Run::new(Venue::BinanceUsdm).feed(&[
        started(0, A, Venue::BinanceUsdm, BTC),
        up(1, A),
        rest(10, A, (5, 5), &[], &[]),
    ]);
    assert!(run.stored.is_empty());
    assert_eq!(run.normalizer.stats().stale_snapshots, 1);
}

#[test]
fn a_side_that_is_empty_is_a_book() {
    let run = binance().feed(&[
        bn(100, A, (10, 12, 100), &[("100", "0"), ("99", "0")], &[]),
        bn(110, A, (12, 13, 110), &[], &[("101", "0")]),
        bn(120, A, (13, 14, 120), &[("98", "1")], &[]),
    ]);
    assert_eq!(run.ids().len(), 4);
    assert_eq!(run.book, book(&[("98", "1")], &[]));
    assert_eq!(run.normalizer.stats().book_breaks, 0);
}

fn okx_run() -> Run {
    let size = vec![(SWAP.into(), Qty::parse("0.01").unwrap())];
    let state = NormalizerState::with_contracts(size);
    let start = [started(0, A, Venue::Okx, SWAP), up(1, A)];
    Run::resume(Venue::Okx, state).feed(&start)
}

#[test]
fn okx_levels_in_contracts_are_stored_as_coins() {
    let run = okx_run().feed(&[
        okx(10, A, "snapshot", (-1, 100, 10), &[("8476.97", "256")], &[("8476.98", "415")]),
        okx(20, A, "update", (100, 101, 20), &[("8476.97", "0"), ("8476.96", "1.5")], &[]),
    ]);
    assert_eq!(run.book, book(&[("8476.96", "0.015")], &[("8476.98", "4.15")]));
    assert_eq!(run.ids(), [(100, true), (101, false)]);
}

#[test]
fn okx_sequence_reset_continues_the_book() {
    let run = okx_run().feed(&[
        okx(10, A, "snapshot", (-1, 100, 10), &[("100", "1")], &[("101", "1")]),
        okx(20, A, "update", (100, 101, 20), &[("100", "2")], &[]),
        // Maintenance: the number is smaller than the one before it.
        okx(30, A, "update", (101, 2, 30), &[("99", "3")], &[]),
        okx(40, A, "update", (2, 3, 40), &[], &[("101", "0")]),
        // The copy of the message that came first on the other line.
        okx(41, B, "update", (101, 2, 30), &[("99", "3")], &[]),
        okx(42, B, "update", (2, 3, 40), &[], &[("101", "0")]),
    ]);
    assert_eq!(run.ids(), [(100, true), (101, false), (2, false), (3, false)]);
    assert_eq!(run.book, book(&[("100", "0.02"), ("99", "0.03")], &[]));
    assert_eq!(run.normalizer.stats().book_breaks, 0);
}

#[test]
fn okx_message_without_changes_stores_nothing() {
    let run = okx_run().feed(&[
        okx(10, A, "snapshot", (-1, 100, 10), &[("100", "1")], &[("101", "1")]),
        // A minute later: nothing changed, and the number is the same.
        okx(60_010, A, "update", (100, 100, 60_010), &[], &[]),
        okx(60_020, A, "update", (100, 101, 60_020), &[("100", "2")], &[]),
    ]);
    assert_eq!(run.ids(), [(100, true), (101, false)]);
    assert_eq!(run.normalizer.stats().book_breaks, 0);
}

#[test]
fn okx_snapshot_on_a_second_line_changes_nothing_and_its_updates_are_copies() {
    let run = okx_run().feed(&[
        up(2, B),
        okx(10, A, "snapshot", (-1, 100, 10), &[("100", "1")], &[("101", "1")]),
        okx(11, B, "snapshot", (-1, 101, 11), &[("100", "2")], &[("101", "1")]),
        okx(20, A, "update", (100, 101, 11), &[("100", "2")], &[]),
        okx(21, A, "update", (101, 102, 21), &[("101", "5")], &[]),
        okx(22, B, "update", (101, 102, 21), &[("101", "5")], &[]),
    ]);
    assert_eq!(run.ids(), [(100, true), (101, false), (102, false)]);
}

#[test]
fn okx_snapshot_that_arrives_after_the_first_changes_uses_them() {
    // A line reconnects while the other has been delivering: the changes come first.
    let run = okx_run().feed(&[
        okx(10, A, "update", (100, 101, 10), &[("100", "2")], &[]),
        okx(11, A, "update", (101, 102, 11), &[("99", "2")], &[]),
        okx(12, A, "snapshot", (-1, 101, 10), &[("100", "2")], &[("101", "1")]),
        okx(13, A, "update", (102, 103, 13), &[("100", "3")], &[]),
    ]);
    assert_eq!(run.ids(), [(102, true), (103, false)]);
    assert_eq!(run.book, book(&[("100", "0.03"), ("99", "0.02")], &[("101", "0.01")]));
}

#[test]
fn a_restart_ends_the_book_and_a_new_day_continues_it() {
    let run = binance().feed(&[bn(100, A, (10, 12, 100), &[("100", "5")], &[])]);
    let before = run.book.clone();
    let state = run.normalizer.state();
    let day = |run: &Run| run.normalizer.books(at(1_000));
    // The same process goes on: the day starts with the book.
    let next = Run::resume(Venue::BinanceUsdm, state.clone());
    let whole = day(&next);
    let [Record::Depth(first)] = whole.as_slice() else { panic!() };
    let mut book = Book::default();
    book.apply(first);
    assert_eq!((book, first.ts_recv, first.update_id, first.flags), (before, at(1_000), 12, Flags::SNAPSHOT));
    // A new process knows nothing about the lines.
    let restarted =
        next.feed(&[started(2_000, A, Venue::BinanceUsdm, BTC), started(2_000, B, Venue::BinanceUsdm, BTC)]);
    assert!(day(&restarted).is_empty());
    let restarted = restarted.feed(&[up(2_001, A), rest(2_100, A, (30, 2_050), &[("100", "9")], &[])]);
    assert_eq!(restarted.ids(), [(30, true)]);
    let (gap, why) = restarted.gaps.last().unwrap();
    assert_eq!((gap.from, gap.to, why.cause), (at(100), at(2_100), GapCause::ProcessRestart));
}

#[test]
fn a_book_that_waits_at_midnight_is_finished_the_next_day() {
    let run = Run::new(Venue::BinanceUsdm).feed(&[
        started(0, A, Venue::BinanceUsdm, BTC),
        up(1, A),
        bn(10, A, (100, 105, 50), &[("100", "2")], &[]),
        bn(11, A, (105, 110, 60), &[("99", "4")], &[]),
    ]);
    let state = run.normalizer.state();
    let json = serde_json::to_string(&state).unwrap();
    let next = Run::resume(Venue::BinanceUsdm, serde_json::from_str(&json).unwrap());
    assert!(next.normalizer.books(at(1_000)).is_empty(), "nothing is valid");
    let next = next.feed(&[rest(1_100, A, (107, 55), &[("100", "1")], &[("101", "1")])]);
    assert_eq!(next.ids(), [(110, true)]);
    assert_eq!(next.book, book(&[("100", "1"), ("99", "4")], &[("101", "1")]));
}

/// The state is saved and read, as between two days.
fn next_day(run: &Run, venue: Venue) -> Run {
    let json = serde_json::to_string(&run.normalizer.state()).unwrap();
    Run::resume(venue, serde_json::from_str(&json).unwrap())
}

/// The only line is up at midnight while its book waits for a snapshot, and breaks after it.
#[test]
fn a_line_that_was_up_at_midnight_breaks_the_next_day() {
    let run = Run::new(Venue::BinanceUsdm).feed(&[
        started(0, A, Venue::BinanceUsdm, BTC),
        up(1, A),
        bn(10, A, (100, 105, 50), &[("100", "2")], &[]),
    ]);
    let run = next_day(&run, Venue::BinanceUsdm);
    let run = run.feed(&[rest(1_100, A, (105, 55), &[("100", "1")], &[("101", "1")]), down(1_200, A)]);
    assert!(!run.normalizer.book_states().next().unwrap().1);
    let open = run.normalizer.open_gaps(at(2_000), i64::MAX);
    assert_eq!(
        open.iter().map(|(gap, why)| (gap.from, why.cause)).collect::<Vec<_>>(),
        [(at(1_100), GapCause::Disconnected)]
    );
}

/// Line B is ahead at midnight, and line A breaks after it. So what B skipped is lost.
#[test]
fn a_line_that_was_ahead_at_midnight_is_ahead_the_next_day() {
    let run = binance().feed(&[bn(100, B, (12, 15, 100), &[("100", "7")], &[])]);
    let run = next_day(&run, Venue::BinanceUsdm);
    assert!(run.normalizer.book_states().next().unwrap().1);
    let run = run.feed(&[down(1_000, A)]);
    assert!(!run.normalizer.book_states().next().unwrap().1);
}

/// The snapshot and the change after the missing ones have the same time.
#[test]
fn a_jump_within_a_millisecond_breaks_the_book() {
    let run = Run::new(Venue::BinanceUsdm).feed(&[
        started(0, A, Venue::BinanceUsdm, BTC),
        up(1, A),
        rest(10, A, (10, 5), &[("100", "1")], &[("101", "1")]),
        bn(20, A, (12, 15, 5), &[], &[("101", "9")]),
    ]);
    assert_eq!((run.normalizer.stats().book_breaks, run.ids()), (1, vec![(10, true)]));
}

#[test]
fn state_of_a_group_without_depth_has_no_book() {
    let trades = StreamKey::new(Venue::BinanceUsdm, Channel::Trades, BTC);
    let mut normalizer = Normalizer::resume(Venue::BinanceUsdm, NormalizerState::default());
    let start = JournalEntry::Signal(Signal {
        ts_recv: at(0),
        kind: SignalKind::ProcessStart { streams: vec![trades] },
    });
    normalizer.feed(A, &start);
    let json = serde_json::to_string(&normalizer.state()).unwrap();
    assert!(!json.contains("book"), "{json}");
}

#[test]
fn the_messages_of_a_new_depth_stream_are_not_a_new_kind() {
    assert_eq!(codec_for(Venue::BinanceUsdm).kind_table("depthUpdate"), Some("depth"));
    assert_eq!(codec_for(Venue::Okx).kind_table("books"), Some("depth"));
}
