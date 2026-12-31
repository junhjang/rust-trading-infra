//! How disconnects, sequence jumps and resends show up as gaps and flags.

#![allow(clippy::unwrap_used)]

use tp_normalize::{Break, Normalizer};
use tp_schema::*;

fn at(s: i64) -> TsNs {
    "2026-01-05".parse::<UtcDay>().unwrap().start().plus_s(s)
}

fn trade(s: i64, id: u64) -> JournalEntry {
    resent_trade(s, id, s)
}

/// A trade that happened at `made_s` and was received at `s`. A resent message keeps its
/// original exchange time.
fn resent_trade(s: i64, id: u64, made_s: i64) -> JournalEntry {
    let ms = at(made_s).ms();
    let payload = format!(
        r#"{{"e":"aggTrade","E":{ms},"s":"BTCUSDT","a":{id},"p":"100","q":"1","f":1,"l":1,"T":{ms},"m":false}}"#
    );
    frame(s, payload)
}

fn quote(s: i64, id: u64) -> JournalEntry {
    let payload =
        format!(r#"{{"e":"bookTicker","u":{id},"s":"BTCUSDT","b":"99","B":"1","a":"101","A":"1"}}"#);
    frame(s, payload)
}

fn frame(s: i64, payload: String) -> JournalEntry {
    JournalEntry::Frame(RawFrame {
        ts_recv: at(s),
        origin: Origin::Ws { conn: 1, seq: 0 },
        payload: payload.into_bytes(),
    })
}

fn signal(s: i64, kind: SignalKind) -> JournalEntry {
    JournalEntry::Signal(Signal { ts_recv: at(s), kind })
}

fn lost(s: i64) -> JournalEntry {
    signal(s, SignalKind::Disconnected { conn: 1, reason: "test".into() })
}

struct Run {
    /// (receive second, whether it is the first row after a gap)
    rows: Vec<(i64, bool)>,
    /// (stream, from second, to second, cause, missing count)
    gaps: Vec<(Channel, i64, i64, GapCause, Option<u64>)>,
    normalizer: Normalizer,
}

fn seconds(ts: TsNs) -> i64 {
    ts.since(at(0)) / time::NS_PER_S
}

fn short((gap, why): (Gap, Break)) -> (Channel, i64, i64, GapCause, Option<u64>) {
    (gap.stream.channel, seconds(gap.from), seconds(gap.to), why.cause, gap.missing)
}

fn run(entries: &[JournalEntry]) -> Run {
    let mut run = Run { rows: vec![], gaps: vec![], normalizer: Normalizer::new(Venue::BinanceUsdm) };
    for entry in entries {
        let out = run.normalizer.feed(0, entry);
        assert_eq!(out.unparsed, None);
        for mut record in out.records {
            let first = record.flags_mut().has(Flags::FIRST_AFTER_GAP);
            run.rows.push((seconds(record.ts_recv()), first));
        }
        run.gaps.extend(out.gaps.into_iter().map(short));
    }
    run
}

#[test]
fn a_disconnect_marks_every_stream_once_it_comes_back() {
    let run = run(&[trade(1, 10), quote(2, 500), lost(3), trade(8, 14), trade(9, 15), quote(9, 510)]);
    assert_eq!(run.rows, [(1, true), (2, true), (8, true), (9, false), (9, true)]);
    use GapCause::Disconnected;
    // Trade IDs show that 3 trades were missed. For quotes the count is unknown.
    assert_eq!(
        run.gaps,
        [(Channel::Trades, 1, 8, Disconnected, Some(3)), (Channel::Quotes, 2, 9, Disconnected, None)]
    );
}

#[test]
fn a_silent_drop_is_found_by_the_exchange_sequence_alone() {
    let run = run(&[trade(1, 10), trade(2, 11), trade(3, 14), trade(4, 15)]);
    assert_eq!(run.rows, [(1, true), (2, false), (3, true), (4, false)]);
    assert_eq!(run.gaps, [(Channel::Trades, 2, 3, GapCause::SequenceJump, Some(2))]);
}

/// The exchange resends old trades after a reconnect. Rows are stored once, and the gap
/// ends at the first new trade.
#[test]
fn replayed_messages_are_dropped_and_do_not_close_the_gap() {
    let resent = [resent_trade(6, 10, 1), resent_trade(6, 11, 2)];
    let run = run(&[&[trade(1, 10), trade(2, 11), lost(3)], &resent[..], &[trade(7, 12)]].concat());
    assert_eq!(run.rows, [(1, true), (2, false), (7, true)]);
    assert_eq!(run.gaps, [(Channel::Trades, 2, 7, GapCause::Disconnected, Some(0))]);
    assert_eq!(run.normalizer.stats().replayed, 2);
}

#[test]
fn a_restart_is_a_gap_even_without_a_disconnect_line() {
    let streams = vec![StreamKey::new(Venue::BinanceUsdm, Channel::Trades, "BTCUSDT")];
    let run = run(&[trade(1, 10), signal(9, SignalKind::ProcessStart { streams }), trade(10, 20)]);
    assert_eq!(run.gaps, [(Channel::Trades, 1, 10, GapCause::ProcessRestart, Some(9))]);
}

#[test]
fn streams_that_never_came_back_are_open_until_the_end_of_day() {
    let quiet = 60 * time::NS_PER_S;
    let ends_at = |entries: &[JournalEntry], end: i64| -> Vec<_> {
        run(entries).normalizer.open_gaps(at(end), quiet).into_iter().map(short).collect()
    };
    assert_eq!(
        ends_at(&[trade(1, 10), quote(50, 5)], 100),
        [],
        "a recent last entry means there were no trades"
    );
    assert_eq!(
        ends_at(&[trade(1, 10), quote(50, 5), lost(60)], 100),
        [
            (Channel::Trades, 1, 100, GapCause::Disconnected, None),
            (Channel::Quotes, 50, 100, GapCause::Disconnected, None)
        ]
    );
    assert_eq!(ends_at(&[trade(1, 10)], 100), [(Channel::Trades, 1, 100, GapCause::CollectorDown, None)]);
    let alive = signal(80, SignalKind::Alive { conn: 1 });
    assert_eq!(ends_at(&[trade(1, 10), alive], 100), [], "the exchange answered, there was nothing to send");
}

/// Waiting for the next attempt to connect leaves no entry for up to 30 seconds. It is still the same break.
#[test]
fn a_connection_that_is_not_back_by_the_end_of_the_day_is_one_gap() {
    let normalizer = run(&[trade(1, 10), lost(60)]).normalizer;
    let gaps: Vec<_> = normalizer.open_gaps(at(100), 35 * time::NS_PER_S).into_iter().map(short).collect();
    assert_eq!(gaps, [(Channel::Trades, 1, 100, GapCause::Disconnected, None)]);
}

/// The process starts again with another configuration.
#[test]
fn a_stream_that_is_no_longer_subscribed_is_a_gap_until_the_end_of_the_day() {
    let quiet = 60 * time::NS_PER_S;
    let start = |s, channels: &[Channel]| {
        let streams = channels.iter().map(|c| StreamKey::new(Venue::BinanceUsdm, *c, "BTCUSDT")).collect();
        [signal(s, SignalKind::ProcessStart { streams }), signal(s, SignalKind::Connected { conn: 1 })]
    };
    let both = [trade(1, 10), quote(2, 5)];
    let without = [&both[..], &start(50, &[Channel::Quotes]), &start(60, &[Channel::Quotes])].concat();
    let evening = run(&[&without[..], &[quote(61, 6)]].concat()).normalizer;
    let open = |normalizer: &Normalizer, end| -> Vec<_> {
        normalizer.open_gaps(at(end), quiet).into_iter().map(short).collect()
    };
    assert_eq!(open(&evening, 100), [(Channel::Trades, 1, 100, GapCause::CollectorDown, None)]);
    let next_day = Normalizer::resume(Venue::BinanceUsdm, evening.state());
    assert_eq!(open(&next_day, 110), [], "it is not expected any more");

    // If it is subscribed again on the same day, the gap ends there and the missing trades are known.
    let again =
        run(&[&without[..], &start(70, &[Channel::Trades, Channel::Quotes]), &[trade(71, 14)]].concat());
    assert_eq!(again.gaps.last(), Some(&(Channel::Trades, 1, 71, GapCause::CollectorDown, Some(3))));
}

#[test]
fn an_unreadable_frame_is_reported_with_its_text_and_yields_no_rows() {
    let mut normalizer = Normalizer::new(Venue::BinanceUsdm);
    let out = normalizer.feed(0, &frame(1, r#"{"e":"newThing","x":1}"#.into()));
    assert!(out.records.is_empty());
    let unparsed = out.unparsed.unwrap();
    assert!(unparsed.reason.contains("newThing") && unparsed.payload.contains("\"x\":1"));
    assert_eq!(normalizer.stats().unparsed, 1);
}

/// If the exchange restarts its numbering after maintenance, lower numbers are still stored as new events.
#[test]
fn ids_that_start_over_are_new_data_not_a_resend() {
    let quote = |s: i64, id: u64| {
        let ms = at(s).ms();
        frame(
            s,
            format!(
                r#"{{"e":"bookTicker","u":{id},"s":"BTCUSDT","b":"99","B":"1","a":"101","A":"1","T":{ms}}}"#
            ),
        )
    };
    let run =
        run(&[trade(1, 900), quote(1, 7_000), lost(2), trade(5, 1), quote(5, 3), trade(6, 2), quote(6, 4)]);
    assert_eq!(run.rows.len(), 6);
    assert_eq!(run.normalizer.stats().replayed, 0);
    use GapCause::Disconnected;
    assert_eq!(
        run.gaps,
        [(Channel::Trades, 1, 5, Disconnected, None), (Channel::Quotes, 1, 5, Disconnected, None)],
        "we cannot know how many more there were before the numbering restarted"
    );
}

/// The same holds when numbers go down on a live connection. If they increase by one, the
/// change is recorded as a gap.
#[test]
fn ids_that_start_over_mid_connection_leave_a_gap_of_unknown_size() {
    let run = run(&[trade(1, 900), trade(5, 1), trade(6, 2)]);
    assert_eq!(run.rows, [(1, true), (5, true), (6, false)]);
    assert_eq!(run.gaps, [(Channel::Trades, 1, 5, GapCause::SequenceJump, None)]);
}
