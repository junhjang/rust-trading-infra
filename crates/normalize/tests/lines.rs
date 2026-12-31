//! A stream that is received over two connections ("lines"): which rows are stored, and when one is missing.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeSet;
use tp_normalize::{Arbitrated, Break, Decoding, LineArbiter, Normalizer, NormalizerState};
use tp_schema::*;

const A: u8 = 0;
const B: u8 = 1;
/// No silence is long enough to count as a collector that is down.
const NEVER_DOWN: i64 = i64::MAX;

type Entry = (u8, JournalEntry);

fn at(ms: i64) -> TsNs {
    "2026-01-05".parse::<UtcDay>().unwrap().start().plus_ns(ms * 1_000_000)
}

fn streams() -> Vec<StreamKey> {
    [Channel::Trades, Channel::Quotes].map(|c| StreamKey::new(Venue::Okx, c, "BTC-USDT")).into()
}

fn frame(ms: i64, line: u8, payload: String) -> Entry {
    let origin = Origin::Ws { conn: 1, seq: 0 };
    (line, JournalEntry::Frame(RawFrame { ts_recv: at(ms), origin, payload: payload.into_bytes() }))
}

/// One message for the trades `first..=last`, which happened at `made`.
fn trades(ms: i64, line: u8, first: u64, last: u64, made: i64) -> Entry {
    let (count, ts) = (last - first + 1, at(made).ms());
    frame(
        ms,
        line,
        format!(
            r#"{{"arg":{{"channel":"trades","instId":"BTC-USDT"}},"data":[{{"instId":"BTC-USDT","tradeId":"{last}","px":"100","sz":"1","side":"buy","ts":"{ts}","count":"{count}"}}]}}"#
        ),
    )
}

/// The exchange time of a trade follows from its ID, so both lines tell the same.
fn trade(ms: i64, line: u8, id: u64) -> Entry {
    trades(ms, line, id, id, id as i64)
}

fn quote_made(ms: i64, line: u8, id: u64, made: i64) -> Entry {
    let ts = at(made).ms();
    frame(
        ms,
        line,
        format!(
            r#"{{"arg":{{"channel":"bbo-tbt","instId":"BTC-USDT"}},"data":[{{"asks":[["101","1","0","1"]],"bids":[["99","1","0","1"]],"ts":"{ts}","seqId":{id}}}]}}"#
        ),
    )
}

/// A quote without asks, as OKX sends it when one side of the book is empty.
fn empty_quote(ms: i64, line: u8, id: u64, made: i64) -> Entry {
    let ts = at(made).ms();
    frame(
        ms,
        line,
        format!(
            r#"{{"arg":{{"channel":"bbo-tbt","instId":"BTC-USDT"}},"data":[{{"asks":[],"bids":[["99","1","0","1"]],"ts":"{ts}","seqId":{id}}}]}}"#
        ),
    )
}

fn quote(ms: i64, line: u8, id: u64) -> Entry {
    quote_made(ms, line, id, id as i64)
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

fn started(ms: i64, line: u8, streams: Vec<StreamKey>) -> Entry {
    signal(ms, line, SignalKind::ProcessStart { streams })
}

/// The process starts, and both lines connect.
fn start() -> Vec<Entry> {
    vec![started(0, A, streams()), started(0, B, streams()), up(0, A), up(0, B)]
}

struct Run {
    /// (ID, whether it is the first row after a gap)
    trades: Vec<(u64, bool)>,
    quotes: Vec<(u64, bool)>,
    /// Without those that the first connection ended.
    gaps: Vec<(Gap, Break)>,
    normalizer: Normalizer,
}

impl Run {
    fn new(state: NormalizerState) -> Self {
        Run {
            trades: vec![],
            quotes: vec![],
            gaps: vec![],
            normalizer: Normalizer::resume(Venue::Okx, state),
        }
    }

    fn feed(mut self, entries: &[Entry]) -> Self {
        for (line, entry) in entries {
            let out = self.normalizer.feed(*line, entry);
            assert_eq!(out.unparsed, None);
            for mut record in out.records {
                assert_eq!(record.ts_recv(), entry.ts_recv());
                let first = record.flags_mut().has(Flags::FIRST_AFTER_GAP);
                match record {
                    Record::Trade(t) => self.trades.push((t.trade_id, first)),
                    Record::Quote(q) => self.quotes.push((q.update_id, first)),
                    Record::Mark(_) => unreachable!("not subscribed here"),
                    Record::Depth(_) => unreachable!("no order books here"),
                }
            }
            self.gaps.extend(out.gaps.into_iter().filter(|(gap, _)| gap.from != TsNs(i64::MIN)));
        }
        self
    }

    fn trade_ids(&self) -> Vec<u64> {
        self.trades.iter().map(|(id, _)| *id).collect()
    }

    /// The missing IDs of all gaps, including those that are still open.
    fn missing_ids(&self) -> Vec<u64> {
        let open = self.normalizer.open_gaps(at(1_000_000), NEVER_DOWN);
        let gaps = self.gaps.iter().chain(&open);
        let mut ids: Vec<u64> = gaps.flat_map(|(gap, _)| gap.missing_ids()).collect();
        ids.sort();
        ids
    }
}

/// Both lines are up. The entries after that are the test.
fn run(entries: &[Entry]) -> Run {
    Run::new(NormalizerState::default()).feed(&start()).feed(entries)
}

/// (from, to, cause, first missing ID, missing count)
type Short = (i64, i64, GapCause, Option<u64>, Option<u64>);

fn short((gap, why): &(Gap, Break)) -> Short {
    let ms = |ts: TsNs| ts.since(at(0)) / 1_000_000;
    (ms(gap.from), ms(gap.to), why.cause, gap.first_missing, gap.missing)
}

fn shorts(gaps: &[(Gap, Break)]) -> Vec<Short> {
    gaps.iter().map(short).collect()
}

#[test]
fn a_late_lower_id_fills_the_hole_and_is_no_gap() {
    let run = run(&[
        trade(10, A, 10),
        trade(11, B, 10),
        // One message for 3 trades. Line A lost it.
        trade(20, A, 14),
        trades(21, B, 11, 13, 13),
        trade(22, B, 14),
        trade(30, A, 15),
    ]);
    assert_eq!(run.trades, [(10, true), (14, false), (13, false), (15, false)]);
    assert_eq!((run.gaps.as_slice(), run.missing_ids()), (&[][..], vec![]));
    let stats = run.normalizer.stats();
    assert_eq!((stats.duplicates, stats.replayed, stats.trade_ids), (2, 0, 6));
}

/// Exchange times can go back by 1 ms, so a late row can be later than the latest one stored.
#[test]
fn a_late_row_is_not_mistaken_for_restarted_numbering() {
    let late = |ms| trades(ms, B, 11, 11, 13);
    let run = run(&[trade(10, A, 10), trade(20, A, 12), late(21), late(22), trade(23, B, 12)]);
    assert_eq!(run.trade_ids(), [10, 12, 11]);
    assert_eq!(run.gaps, []);
    assert_eq!((run.normalizer.stats().replayed, run.normalizer.stats().duplicates), (1, 1));
}

#[test]
fn a_hole_becomes_a_gap_when_the_other_line_has_passed_it_or_broke() {
    use GapCause::SequenceJump;
    let hole = [trade(10, A, 10), trade(11, B, 10), trade(20, A, 15)];
    let after = |entries: &[Entry]| run(&hole).feed(entries);

    let passed = after(&[trade(21, B, 12), trade(22, B, 15), trade(30, B, 16)]);
    assert_eq!(passed.trades, [(10, true), (15, false), (12, true), (16, true)]);
    assert_eq!(
        shorts(&passed.gaps),
        [(10, 20, SequenceJump, Some(11), Some(1)), (10, 20, SequenceJump, Some(13), Some(2))]
    );

    // The line that skipped them does not matter any more.
    let other_broke = after(&[down(21, A), trade(22, B, 11)]);
    assert_eq!((other_broke.trade_ids(), other_broke.gaps.len()), (vec![10, 15, 11], 0));

    let broke = after(&[down(21, B), trade(30, A, 16), trade(31, A, 17)]);
    assert_eq!(broke.trades, [(10, true), (15, false), (16, true), (17, false)]);
    assert_eq!(shorts(&broke.gaps), [(10, 20, SequenceJump, Some(11), Some(4))]);

    let day_over = after(&[]).normalizer;
    let open = day_over.open_gaps(at(100), NEVER_DOWN);
    assert_eq!(shorts(&open), [(10, 20, SequenceJump, Some(11), Some(4))]);
    // It belongs to that day. What arrives after midnight does not change it.
    let next_day = Run::new(day_over.state()).feed(&[trade(101, B, 11), trade(110, A, 16)]);
    assert_eq!((next_day.trades.as_slice(), next_day.missing_ids()), (&[(16, true)][..], vec![]));
}

/// The first row does not have to come from the line that is ahead by ID.
#[test]
fn lower_ids_than_the_first_one_are_stored_but_never_missing() {
    let run = run(&[trade(20, A, 15), trade(21, B, 12), trade(22, B, 14), trade(23, B, 15)]);
    assert_eq!(run.trades, [(15, true), (12, false), (14, true)]);
    assert_eq!(run.missing_ids(), [13], "nobody knows whether there was anything before 12");
}

#[test]
fn a_quote_with_an_empty_side_is_a_gap_until_the_next_quote() {
    let one_first = |first: u8, second: u8| {
        run(&[
            quote(10, A, 5),
            quote(11, B, 5),
            empty_quote(20, first, 6, 6),
            empty_quote(21, second, 6, 6),
            quote(30, second, 7),
            quote(31, first, 7),
        ])
    };
    for (first, second) in [(A, B), (B, A)] {
        let run = one_first(first, second);
        assert_eq!(run.quotes, [(5, true), (7, true)]);
        assert_eq!(shorts(&run.gaps), [(10, 30, GapCause::EmptySide, None, None)]);
        assert_eq!(run.gaps[0].1.from, at(20));
        assert_eq!(run.normalizer.stats().empty_sides, 1);
    }
}

#[test]
fn an_empty_side_that_is_still_there_at_the_end_is_an_open_gap() {
    let run = run(&[quote(10, A, 5), empty_quote(20, A, 6, 6)]);
    let open = run.normalizer.open_gaps(at(1_000_000), NEVER_DOWN);
    let [(gap, why)] = open.as_slice() else { panic!("{open:?}") };
    assert_eq!(
        (gap.stream.channel, gap.from, why.cause, why.from),
        (Channel::Quotes, at(10), GapCause::EmptySide, at(20))
    );
}

#[test]
fn an_empty_side_that_arrives_late_hides_nothing() {
    let run = run(&[quote(10, A, 5), quote(20, B, 7), empty_quote(25, A, 6, 6)]);
    assert_eq!(run.quotes, [(5, true), (7, false)]);
    assert!(run.gaps.is_empty());
}

#[test]
fn quotes_never_go_back() {
    let run = run(&[
        quote(10, A, 5),
        quote(11, B, 5),
        quote(20, A, 9),
        // Line A skipped 7, but a newer one is stored already.
        quote(21, B, 7),
        quote(22, B, 9),
        quote(30, B, 12),
        quote(31, A, 12),
    ]);
    assert_eq!(run.quotes, [(5, true), (9, false), (12, false)]);
    assert_eq!((run.gaps.len(), run.normalizer.stats().duplicates), (0, 4));
}

#[test]
fn both_lines_down_is_one_gap() {
    use GapCause::Disconnected;
    let before = [trade(10, A, 10), quote(10, A, 10), down(20, A), down(30, B)];
    let expected = [(10, 50, Disconnected, Some(11), Some(4)), (10, 50, Disconnected, None, None)];

    let one_back = [up(40, A), trade(50, A, 15), quote(50, A, 15), up(60, B)];
    let same = [trade(70, A, 16), trade(71, B, 16), quote(70, A, 16), quote(71, B, 16)];
    let run_one = run(&before).feed(&one_back).feed(&same);
    assert_eq!(shorts(&run_one.gaps), expected);
    let stats = run_one.normalizer.stats();
    assert_eq!((stats.line_breaks, stats.covered_breaks), (2, 1), "line B was up when A broke");
    assert_eq!(run_one.trades, [(10, true), (15, true), (16, false)]);
    assert_eq!(run_one.quotes, [(10, true), (15, true), (16, false)]);

    // If both are back before the first row, line B could still have sent something before 15.
    let both_back = [up(40, A), up(40, B), quote(50, A, 15), trade(50, A, 15), trade(51, B, 15)];
    let run_both = run(&before).feed(&both_back).feed(&same);
    assert_eq!(shorts(&run_both.gaps), [expected[1], expected[0]]);
    assert_eq!(run_both.trades, [(10, true), (15, true), (16, false)]);

    // The day ends before line B has delivered anything.
    let evening = run(&before).feed(&both_back[..4]).normalizer;
    let next_day = Run::new(evening.state()).feed(&[trade(101, A, 16)]);
    assert_eq!(next_day.trades, [(16, false)]);
}

#[test]
fn a_line_that_comes_back_late_does_not_change_a_gap() {
    let run = run(&[
        trade(10, A, 10),
        down(20, A),
        down(20, B),
        up(30, A),
        trade(40, A, 15),
        // Its server is behind.
        up(41, B),
        trade(42, B, 14),
        trade(43, B, 15),
    ]);
    assert_eq!(run.trades, [(10, true), (15, true)]);
    assert_eq!(run.missing_ids(), [11, 12, 13, 14]);
}

#[test]
fn a_jump_that_no_interruption_explains_has_no_count() {
    use GapCause::SequenceJump;
    let limit = 1_000_000_000;
    for (next, first_missing, missing) in
        [(11 + limit, Some(11), Some(limit)), (12 + limit, None, None), (u64::MAX / 2, None, None)]
    {
        let gap = [(10, 20, SequenceJump, first_missing, missing)];
        let jump = |ms, line| trades(ms, line, next, next, 20);
        let after = |ms, line| trades(ms, line, next + 1, next + 1, 30);
        let one = run(&[down(1, B), trade(10, A, 10), jump(20, A), after(30, A)]);
        assert_eq!(shorts(&one.gaps), gap);
        assert_eq!(one.trades, [(10, true), (next, true), (next + 1, false)]);

        let both = run(&[
            trade(9, A, 9),
            trade(10, A, 10),
            jump(20, A),
            trade(21, B, 9),
            trade(22, B, 10),
            jump(23, B),
            after(30, B),
        ]);
        assert_eq!(shorts(&both.gaps), gap);
        assert_eq!(both.trades, [(9, true), (10, false), (next, false), (next + 1, true)]);
    }
}

/// The new process does not subscribe to quotes any more.
#[test]
fn a_new_process_starts_both_lines_again() {
    let only_trades = |line| started(20, line, streams()[..1].to_vec());
    let before = [trade(10, A, 10), quote(10, A, 10), trade(11, B, 10)];
    let run = run(&before).feed(&[only_trades(A), only_trades(B), up(30, A), up(31, B), trade(40, A, 11)]);
    assert_eq!(shorts(&run.gaps), [(10, 40, GapCause::ProcessRestart, None, Some(0))]);
    let open = run.normalizer.open_gaps(at(100), NEVER_DOWN);
    assert_eq!(shorts(&open), [(10, 100, GapCause::CollectorDown, None, None)]);
    assert_eq!(run.normalizer.state().symbols().count(), 1);
    assert_eq!(run.normalizer.stats().line_breaks, 2);
}

/// Line B was up when the old process ended, and the new one does not open it.
#[test]
fn a_new_process_may_have_fewer_lines() {
    let run = run(&[
        trade(10, A, 10),
        trade(11, B, 10),
        started(20, A, streams()),
        up(30, A),
        trade(40, A, 12),
        down(50, A),
        up(60, A),
        trade(70, A, 13),
    ]);
    let expected = [
        (10, 40, GapCause::ProcessRestart, Some(11), Some(1)),
        (40, 70, GapCause::Disconnected, None, Some(0)),
    ];
    let of_trades = run.gaps.iter().filter(|(gap, _)| gap.stream.channel == Channel::Trades);
    let of_trades: Vec<_> = of_trades.cloned().collect();
    assert_eq!(shorts(&of_trades), expected);
    assert_eq!(run.normalizer.stats().line_breaks, 3);
}

/// The exchange restarts its numbering, and line B is behind.
#[test]
fn the_slower_line_does_not_bring_back_old_numbers() {
    let run = run(&[
        trade(1_000, A, 1_000),
        trade(1_001, B, 1_000),
        quote(1_002, A, 1_000),
        trades(5_000, A, 3, 3, 5_000),
        quote_made(5_000, A, 3, 5_000),
        trade(5_001, B, 1_001),
        quote(5_001, B, 1_001),
        // From before the first one that line A delivered with the new numbers.
        trades(5_002, B, 2, 2, 4_999),
        trades(5_003, B, 3, 3, 5_000),
        trades(5_010, B, 4, 4, 5_010),
        trades(5_011, A, 4, 4, 5_010),
        quote_made(5_011, B, 4, 5_010),
    ]);
    assert_eq!(run.trades, [(1_000, true), (3, true), (2, false), (4, false)]);
    assert_eq!(run.quotes.iter().map(|(id, _)| *id).collect::<Vec<_>>(), [1_000, 3, 4]);
    assert_eq!(shorts(&run.gaps), [(1_000, 5_000, GapCause::SequenceJump, None, None)]);
    assert!(run.missing_ids().is_empty());
}

/// Line B delivers its first row after the restart. It is not a late one from before the first row of line A.
#[test]
fn restarted_numbers_are_not_late_ones() {
    let new = |ms, line, id| trades(ms, line, id, id, ms);
    let run = run(&[trade(1_000, A, 1_000), new(5_000, B, 3), new(5_000, A, 3), new(5_010, A, 4)]);
    assert_eq!(run.trades, [(1_000, true), (3, true), (4, false)]);
    assert_eq!(shorts(&run.gaps), [(1_000, 5_000, GapCause::SequenceJump, None, None)]);
}

/// The first message with a restarted number is a quote with an empty side, and line B is behind.
#[test]
fn old_quotes_do_not_come_back_after_an_empty_side_with_a_restarted_number() {
    let before = [quote_made(10, A, 1_000, 10), empty_quote(20, A, 3, 20)];
    let run_one = run(&before).feed(&[quote_made(21, B, 1_001, 11), quote_made(22, A, 4, 22)]);
    assert_eq!(run_one.quotes, [(1_000, true), (4, true)]);
    assert_eq!(shorts(&run_one.gaps), [(10, 22, GapCause::EmptySide, None, None)]);
    let stats = run_one.normalizer.stats();
    assert_eq!((stats.empty_sides, stats.duplicates), (1, 1));

    // An old empty side does not hide the new quote either.
    let restarted = [quote_made(10, A, 1_000, 10), quote_made(20, A, 3, 20)];
    let run_two = run(&restarted).feed(&[empty_quote(21, B, 1_001, 11), quote_made(22, B, 4, 22)]);
    assert_eq!(run_two.quotes, [(1_000, true), (3, false), (4, false)]);
    assert_eq!((run_two.gaps.len(), run_two.normalizer.stats().empty_sides), (0, 0));
}

/// Both lines send the last messages from before the restart again, also after others with new numbers.
#[test]
fn copies_from_before_a_restart_are_dropped_on_every_line() {
    let new = |ms, line, id| [trades(ms, line, id, id, ms), quote_made(ms, line, id, ms)];
    let copy = |ms, line, id, made| [trades(ms, line, id, id, made), quote_made(ms, line, id, made)];
    for again in [A, B] {
        let run = run(&[
            new(620, A, 999),
            new(640, A, 1_000),
            new(660, A, 3),
            copy(670, again, 999, 620),
            new(700, A, 4),
            copy(710, again, 999, 620),
            copy(720, again, 1_000, 640),
            new(730, A, 5),
        ]
        .concat());
        assert_eq!(run.trade_ids(), [999, 1_000, 3, 4, 5]);
        assert_eq!(run.quotes.iter().map(|(id, _)| *id).collect::<Vec<_>>(), [999, 1_000, 3, 4, 5]);
        assert!(run.missing_ids().is_empty());
    }
    // The old numbers are no higher than the new ones, so only the time tells.
    let low = [new(10, A, 1), new(12, A, 2), new(20, A, 1), copy(21, A, 2, 12), new(22, A, 2)];
    assert_eq!(run(&low.concat()).trade_ids(), [1, 2, 1, 2]);
    let hole = [new(10, A, 1), new(12, A, 9), new(20, A, 3), copy(21, B, 1, 10), copy(22, B, 2, 19)];
    assert_eq!(run(&hole.concat()).trade_ids(), [1, 9, 3, 2], "the new 2 was made before the 3");
}

/// The two lines combined the trades 10 to 14 in different ways.
#[test]
fn a_row_that_repeats_a_part_of_an_earlier_one_is_not_used() {
    let batch = |ms, line, first, last| trades(ms, line, first, last, last as i64);
    let feed = |entries: &[Entry]| {
        let mut normalizer = Normalizer::new(Venue::Okx);
        let (mut ids, mut missing, mut reasons) = (vec![], vec![], vec![]);
        for (line, entry) in start().iter().chain(entries) {
            let out = normalizer.feed(*line, entry);
            ids.extend(out.records.iter().map(|record| match record {
                Record::Trade(trade) => (trade.first_trade_id, trade.trade_id),
                other => panic!("{other:?}"),
            }));
            let of_trades = out.gaps.iter().filter(|(gap, _)| gap.stream.channel == Channel::Trades);
            missing.extend(of_trades.flat_map(|(gap, _)| gap.missing_ids()));
            reasons.extend(out.unparsed.map(|u| u.reason));
        }
        (ids, missing, reasons, normalizer.stats().trade_ids)
    };
    let overlap = [batch(20, A, 10, 12), batch(21, B, 12, 14)];
    let reason = "malformed trades: the numbers 12 to 14 overlap with those of an earlier row".to_string();
    let after = |rest: &[Entry]| feed(&[&overlap[..], rest].concat());

    let alone = after(&[batch(30, A, 13, 14), batch(31, B, 15, 15), batch(32, A, 15, 15)]);
    assert_eq!(alone, (vec![(10, 12), (13, 14), (15, 15)], vec![], vec![reason.clone()], 6));
    let lost = after(&[batch(31, B, 15, 15), batch(32, A, 15, 15)]);
    assert_eq!(lost, (vec![(10, 12), (15, 15)], vec![13, 14], vec![reason], 4));
    // Other sizes without an overlap are fine.
    let fits = feed(&[batch(20, A, 10, 12), batch(21, B, 13, 14)]);
    assert_eq!(fits, (vec![(10, 12), (13, 14)], vec![], vec![], 5));
}

/// The last quote must not be used any more once the newest one has an empty side. A late copy tells nothing new.
#[test]
fn the_arbiter_tells_that_there_is_no_valid_quote() {
    let mut arbiter = LineArbiter::new(Venue::Okx);
    let mut told = |entry: Entry| {
        let Arbitrated { records, all_down, empty_side, .. } = arbiter.feed(entry.0, &entry.1);
        assert!(!all_down);
        (records.len(), empty_side.map(|symbol| symbol.to_string()))
    };
    start().into_iter().for_each(|entry| assert_eq!(told(entry), (0, None)));
    let empty = Some("BTC-USDT".to_string());
    assert_eq!(told(quote(10, A, 5)), (1, None));
    assert_eq!(told(empty_quote(20, A, 6, 6)), (0, empty.clone()));
    assert_eq!(told(quote(21, A, 7)), (1, None));
    assert_eq!(told(empty_quote(22, B, 6, 6)), (0, None), "late");
    assert_eq!(told(empty_quote(23, B, 8, 8)), (0, empty));
    assert_eq!(told(empty_quote(24, A, 8, 8)), (0, None), "the second copy");
}

/// Lines that are up at midnight are still up after it, and the same for lines that are down.
#[test]
fn the_state_tells_which_lines_are_up() {
    let next_day = |evening: &[Entry], morning: &[Entry]| {
        let state = serde_json::to_vec(&run(evening).normalizer.state()).unwrap();
        Run::new(serde_json::from_slice(&state).unwrap()).feed(morning)
    };
    let rows = [trade(10, A, 5), quote(10, A, 5), trade(11, B, 5), quote(11, B, 5)];
    let after = [down(100, A), quote(110, B, 6)];
    assert_eq!(next_day(&rows, &after).gaps, []);
    let one_down = [&rows[..], &[down(12, B)]].concat();
    let gaps = next_day(&one_down, &[&[down(100, A), up(101, B)], &after[1..]].concat()).gaps;
    assert_eq!(shorts(&gaps), [(10, 110, GapCause::Disconnected, None, None)]);
}

/// xorshift64
struct Rng(u64);

impl Rng {
    /// Uniform in `low..=high`.
    fn between(&mut self, low: i64, high: i64) -> i64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        low + (self.0 % (high - low + 1) as u64) as i64
    }

    fn one_in(&mut self, n: i64) -> bool {
        self.between(1, n) == 1
    }
}

/// A message of the exchange, in the order in which it was sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Sent {
    /// 1 after the exchange restarted its numbering.
    numbering: u32,
    first: u64,
    last: u64,
    channel: Channel,
    made: i64,
    /// A quote with one side of the book empty.
    empty: bool,
}

#[derive(Clone, Copy, Debug)]
enum Received {
    Message(Sent),
    Up,
    Down,
}

/// The longest that a message is on its way.
const MAX_DELAY_MS: i64 = 40;

/// Everything the exchange sends. In half of the runs the numbering restarts, after a pause in which all messages
/// with old numbers arrive.
fn exchange(rng: &mut Rng) -> Vec<Sent> {
    let restart = rng.between(1, 600);
    let (mut numbering, mut made, mut trade, mut quote) = (0, 0, 5_000, 5_000);
    let mut sent = vec![];
    for i in 0..300 {
        made += rng.between(0, 5);
        if i == restart {
            made += MAX_DELAY_MS + 1;
            (numbering, trade, quote) = (1, 0, 0);
        }
        let (channel, first, last) = if rng.one_in(3) {
            quote += rng.between(1, 3) as u64;
            (Channel::Quotes, quote, quote)
        } else {
            let first = trade + 1;
            trade += if rng.one_in(3) { rng.between(2, 5) as u64 } else { 1 };
            (Channel::Trades, first, trade)
        };
        let empty = channel == Channel::Quotes && rng.one_in(6);
        sent.push(Sent { numbering, first, last, channel, made, empty });
    }
    sent
}

/// What one line receives, and when. It disconnects, and loses, delays and repeats messages.
fn receive(rng: &mut Rng, sent: &[Sent]) -> Vec<(i64, Received)> {
    let lost_one_in = rng.between(2, 40);
    let mut received: Vec<(i64, Received)> = vec![];
    let mut is_up = true;
    for message in sent {
        let now = message.made;
        if rng.one_in(25) {
            is_up = !is_up;
            // Messages on their way are lost with the connection.
            received.retain(|(ms, _)| *ms <= now);
            received.push((now, if is_up { Received::Up } else { Received::Down }));
        }
        if !is_up || rng.one_in(lost_one_in) {
            continue;
        }
        let ms = received.last().map_or(now, |(ms, _)| *ms).max(now + rng.between(1, MAX_DELAY_MS));
        received.push((ms, Received::Message(*message)));
        let (_, again) = received[rng.between(0, received.len() as i64 - 1) as usize];
        if rng.one_in(10) && matches!(again, Received::Message(_)) {
            received.push((ms, again));
        }
    }
    received
}

/// What both lines receive, in the order in which it arrives.
fn both_lines(seed: u64) -> Vec<(i64, u8, Received)> {
    let mut rng = Rng(seed);
    let sent = exchange(&mut rng);
    let mut all = vec![];
    for line in [A, B] {
        all.extend(receive(&mut rng, &sent).into_iter().map(|(ms, what)| (ms, line, what)));
    }
    all.sort_by_key(|(ms, line, _)| (*ms, *line));
    all
}

fn entry(ms: i64, line: u8, what: Received) -> Entry {
    match what {
        Received::Up => up(ms, line),
        Received::Down => down(ms, line),
        Received::Message(m) => match m.channel {
            Channel::Trades => trades(ms, line, m.first, m.last, m.made),
            Channel::Quotes if m.empty => empty_quote(ms, line, m.last, m.made),
            Channel::Quotes => quote_made(ms, line, m.last, m.made),
            Channel::Marks | Channel::Funding => unreachable!("not subscribed here"),
            Channel::Depth => unreachable!("no order books here"),
        },
    }
}

/// What follows directly from the messages that arrived.
#[derive(Default)]
struct Expected {
    /// Every trade that arrived on either line, once.
    trades: BTreeSet<Sent>,
    /// IDs of the first trades after a time without a line.
    after_break: BTreeSet<u64>,
    /// Every quote with two sides that was newer than all before it, empty ones included.
    quotes: Vec<Sent>,
    /// (from, to) of the times without a line, up to the next quote. Before the first quote, up to the next
    /// connection.
    without_line: Vec<(i64, i64)>,
}

impl Expected {
    fn of(received: &[(i64, u8, Received)]) -> Self {
        let mut expected = Expected::default();
        let (mut is_up, mut no_line, mut since) = ([true, true], false, 0);
        let (mut broken, mut empty) = (false, false);
        for (ms, line, what) in received {
            let quotes = &mut expected.quotes;
            let ends_here = match what {
                Received::Message(m) if m.channel == Channel::Trades => {
                    if expected.trades.insert(*m) && std::mem::take(&mut broken) {
                        expected.after_break.insert(m.last);
                    }
                    false
                }
                Received::Message(m) => {
                    let newer = quotes.last().is_none_or(|last| last < m);
                    quotes.extend(newer.then_some(*m));
                    // From an empty side until the next quote there is no valid quote.
                    empty |= newer && m.empty;
                    newer && !m.empty
                }
                Received::Up | Received::Down => {
                    is_up[*line as usize] = matches!(what, Received::Up);
                    is_up != [false, false] && no_line && quotes.is_empty() && !empty
                }
            };
            if ends_here {
                if no_line || empty {
                    expected.without_line.push((since, *ms));
                }
                (no_line, empty, since) = (false, false, *ms);
            }
            no_line |= is_up == [false, false];
            broken |= is_up == [false, false];
        }
        expected
    }

    fn stored_quotes(&self) -> impl Iterator<Item = &Sent> {
        self.quotes.iter().filter(|q| !q.empty)
    }

    /// The numbers between two trades that nobody received. Around a restart of the numbering, they are unknown.
    fn missing_ids(&self) -> BTreeSet<u64> {
        let pairs = self.trades.iter().zip(self.trades.iter().skip(1));
        let same_numbering = pairs.filter(|(before, after)| before.numbering == after.numbering);
        same_numbering.flat_map(|(before, after)| before.last + 1..after.first).collect()
    }
}

const SEEDS: std::ops::RangeInclusive<u64> = 1..=500;

#[test]
fn random_losses_match_a_simple_model() {
    let (mut late, mut missing, mut restarts) = (0, 0, 0);
    for seed in SEEDS {
        let received = both_lines(seed);
        let expected = Expected::of(&received);
        let run = run(&received.iter().map(|(ms, line, what)| entry(*ms, *line, *what)).collect::<Vec<_>>());

        let ids: BTreeSet<u64> = expected.trades.iter().map(|t| t.last).collect();
        let mut stored = run.trade_ids();
        late += stored.windows(2).filter(|pair| pair[1] < pair[0] && pair[0] - pair[1] < 1_000).count();
        stored.sort();
        assert!(stored.iter().eq(&ids), "seed {seed}: stored {stored:?}, expected {ids:?}");
        assert!(run.missing_ids().iter().eq(&expected.missing_ids()), "seed {seed}: {:?}", run.gaps);
        missing += expected.missing_ids().len();
        let flagged: BTreeSet<u64> =
            run.trades.iter().filter(|(_, first)| *first).map(|(id, _)| *id).collect();
        assert!(flagged.is_superset(&expected.after_break), "seed {seed}: {:?}", expected.after_break);
        restarts +=
            usize::from(expected.trades.first().unwrap().numbering == 0 && ids.first() < Some(&5_000));

        assert!(
            run.quotes.iter().map(|(id, _)| *id).eq(expected.stored_quotes().map(|q| q.last)),
            "seed {seed}"
        );
        let of_quotes = run.gaps.iter().filter(|(gap, _)| gap.stream.channel == Channel::Quotes).map(short);
        let of_quotes: Vec<_> = of_quotes.map(|(from, to, ..)| (from, to)).collect();
        assert_eq!(of_quotes, expected.without_line, "seed {seed}");

        let stats = run.normalizer.stats();
        assert_eq!(stats.records, (ids.len() + expected.stored_quotes().count()) as u64);
        assert_eq!(stats.empty_sides, expected.quotes.iter().filter(|q| q.empty).count() as u64);
        assert_eq!(stats.frames, stats.records + stats.empty_sides + stats.replayed + stats.duplicates);
        assert_eq!(stats.trade_ids, expected.trades.iter().map(|t| t.last - t.first + 1).sum::<u64>());
    }
    assert!(
        late > 1_000 && missing > 1_000 && restarts > 100,
        "{late} late, {missing} missing, {restarts} restarts"
    );
}

/// Entries that arrive at other times but in the same order give the same rows, flags and missing IDs.
#[test]
fn the_result_depends_only_on_the_order_of_entries() {
    for seed in SEEDS {
        let received = both_lines(seed);
        let feed = |time: fn(usize, i64) -> i64| {
            let entries = received.iter().enumerate();
            let run = run(&entries
                .map(|(i, (ms, line, what))| entry(time(i, *ms), *line, *what))
                .collect::<Vec<_>>());
            let state = serde_json::to_string(&run.normalizer.state()).unwrap();
            let gaps: Vec<_> = run
                .gaps
                .iter()
                .map(|(gap, why)| (gap.stream.clone(), why.cause, gap.missing_ids(), gap.missing))
                .collect();
            ((run.gaps.clone(), state), (run.trades, run.quotes, gaps, run.normalizer.stats()))
        };
        let usual = feed(|_, ms| ms);
        assert!(usual == feed(|_, ms| ms), "seed {seed}");
        assert!(usual.1 == feed(|_, _| 0).1, "seed {seed}");
        assert!(usual.1 == feed(|i, _| i as i64 * 60_000).1, "seed {seed}");
    }
}

/// The entry has the bytes of no message at all, so its row can only be the one that was decoded.
#[test]
fn a_decoded_message_is_not_decoded_again() {
    let mut normalizer = run(&[]).normalizer;
    let mut decoding = Decoding::default();
    decoding.of(Venue::Okx, &trade(10, A, 7).1);
    let (line, unreadable) = frame(10, A, "not JSON".into());
    let out = normalizer.feed_decoded(line, &unreadable, &mut decoding);
    assert_eq!(out.unparsed, None);
    assert!(matches!(&out.records[..], [Record::Trade(t)] if t.trade_id == 7), "{:?}", out.records);

    let mut arbiter = LineArbiter::new(Venue::Okx);
    start().iter().for_each(|(line, entry)| _ = arbiter.feed(*line, entry));
    decoding.of(Venue::Okx, &trade(10, A, 7).1);
    assert_eq!(arbiter.feed_decoded(line, &unreadable, &mut decoding).records, out.records);
}

/// Each line decodes with its own [`Decoding`], as two threads do. Among the entries are messages that cannot be read
/// and answers to requests.
#[test]
fn feed_and_feed_decoded_give_the_same() {
    for seed in SEEDS {
        let mut entries = start();
        for (nth, (ms, line, what)) in both_lines(seed).into_iter().enumerate() {
            entries.push(entry(ms, line, what));
            match nth % 50 {
                10 => entries.push(frame(ms, line, "not JSON".into())),
                // The second trade has no ID, so the first one is not used either.
                20 => entries.push(frame(ms, line, r#"{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","tradeId":"9000","px":"100","sz":"1","side":"buy","ts":"1","count":"1"},{}]}"#.into())),
                30 => {
                    let origin = Origin::Rest { request: "/api/v5/public/time".into() };
                    let answer = RawFrame { ts_recv: at(ms), origin, payload: b"{}".to_vec() };
                    entries.push((line, JournalEntry::Frame(answer)));
                }
                _ => {}
            }
        }
        let (mut whole, mut apart) = (Normalizer::new(Venue::Okx), Normalizer::new(Venue::Okx));
        let (mut arbiter, mut arbiter_apart) = (LineArbiter::new(Venue::Okx), LineArbiter::new(Venue::Okx));
        let mut decodings = [Decoding::default(), Decoding::default()];
        for (line, entry) in &entries {
            let decoding = &mut decodings[usize::from(*line)];
            decoding.of(Venue::Okx, entry);
            assert_eq!(whole.feed(*line, entry), apart.feed_decoded(*line, entry, decoding), "seed {seed}");
            decoding.of(Venue::Okx, entry);
            let passed = arbiter_apart.feed_decoded(*line, entry, decoding);
            assert_eq!(arbiter.feed(*line, entry), passed, "seed {seed}");
        }
        assert!(whole.stats().unparsed > 0);
        assert_eq!(whole.stats(), apart.stats());
        assert_eq!((arbiter.stats(), arbiter.lines()), (arbiter_apart.stats(), arbiter_apart.lines()));
    }
}

/// A line can be closed while the other one delivers rows, also if they are second copies. That it is connected does not
/// mean yet that it receives anything.
#[test]
fn the_other_line_covers_for_one_once_it_delivers() {
    let mut arbiter = LineArbiter::new(Venue::Okx);
    let mut after = |entries: Vec<Entry>| {
        entries.iter().for_each(|(line, entry)| _ = arbiter.feed(*line, entry));
        [A, B].map(|line| arbiter.peer_is_up(line))
    };
    assert_eq!(after(start()), [false, false]);
    assert_eq!(after(vec![trade(1, A, 1)]), [false, true]);
    assert_eq!(after(vec![trade(2, B, 1)]), [true, true]);
    assert_eq!(after(vec![down(3, B)]), [false, true]);
    assert_eq!(after(vec![up(4, B)]), [false, true]);
    assert_eq!(after(vec![quote(5, B, 1)]), [true, true]);
    assert_eq!(after(vec![started(6, A, streams())]), [false, false]);
}

#[test]
#[should_panic(expected = "two lines")]
fn there_is_no_third_line() {
    let (_, entry) = up(0, A);
    LineArbiter::new(Venue::Okx).feed(2, &entry);
}
