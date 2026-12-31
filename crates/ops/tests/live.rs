//! What the watcher says while the collector runs.

#![allow(clippy::unwrap_used)]

use std::cell::Cell;
use std::collections::BTreeSet;
use std::convert::Infallible;
use tp_collector::*;
use tp_normalize::{Normalizer, codec_for};
use tp_ops::Refilled;
use tp_ops::live::*;
use tp_schema::*;
use tp_synth::*;

const A: usize = 0;
const B: usize = 1;
const S: i64 = 1_000;
const HOUR: i64 = 3_600 * S;

/// Milliseconds since the start of the test.
fn at(ms: i64) -> TsNs {
    "2026-01-05".parse::<UtcDay>().unwrap().start().plus_ms(ms)
}

fn stream(channel: Channel, symbol: &str) -> StreamKey {
    StreamKey::new(Venue::Okx, channel, symbol)
}

fn streams() -> Vec<StreamKey> {
    vec![stream(Channel::Trades, "BTC-USDT"), stream(Channel::Quotes, "BTC-USDT")]
}

fn frame(ms: i64, conn: u32, payload: String) -> Tapped {
    let origin = Origin::Ws { conn, seq: 0 };
    Tapped::Entry(JournalEntry::Frame(RawFrame { ts_recv: at(ms), origin, payload: payload.into_bytes() }))
}

fn trade_of(symbol: &str, ms: i64, conn: u32, id: u64) -> Tapped {
    // The exchange time only has to grow with the ID.
    let ts = at(id as i64).ms();
    frame(
        ms,
        conn,
        format!(
            r#"{{"arg":{{"channel":"trades","instId":"{symbol}"}},"data":[{{"instId":"{symbol}","tradeId":"{id}","px":"100","sz":"1","side":"buy","ts":"{ts}","count":"1"}}]}}"#
        ),
    )
}

fn trade(ms: i64, id: u64) -> Tapped {
    trade_of("BTC-USDT", ms, 1, id)
}

fn quote(ms: i64, id: u64) -> Tapped {
    quote_made(ms, id, id as i64)
}

fn quote_made(ms: i64, id: u64, made: i64) -> Tapped {
    let ts = at(made).ms();
    frame(
        ms,
        1,
        format!(
            r#"{{"arg":{{"channel":"bbo-tbt","instId":"BTC-USDT"}},"data":[{{"asks":[["101","1","0","1"]],"bids":[["99","1","0","1"]],"ts":"{ts}","seqId":{id}}}]}}"#
        ),
    )
}

fn signal(ms: i64, kind: SignalKind) -> Tapped {
    Tapped::Entry(JournalEntry::Signal(Signal { ts_recv: at(ms), kind }))
}

fn up(ms: i64, conn: u32) -> Tapped {
    signal(ms, SignalKind::Connected { conn })
}

fn down(ms: i64, reason: &str) -> Tapped {
    signal(ms, SignalKind::Disconnected { conn: 1, reason: reason.into() })
}

fn started(ms: i64) -> Tapped {
    signal(ms, SignalKind::ProcessStart { streams: streams() })
}

/// Two lines for the same streams.
struct Bench {
    watch: Watch,
    /// Everything that the watcher wanted, except that an alert is over.
    actions: Vec<Action>,
}

impl Bench {
    fn starting() -> Self {
        let lines = [A, B].map(|_| ("okx_ws".to_string(), streams()));
        Bench { watch: Watch::new(Venue::Okx, at(0), lines), actions: vec![] }
    }

    /// Both lines are up from the start.
    fn new() -> Self {
        let mut bench = Bench::starting();
        bench.both(0, |_| started(0));
        bench.both(0, |_| up(0, 1));
        bench
    }

    fn feed(&mut self, line: usize, all: &[Tapped]) {
        for tapped in all {
            let actions = self.watch.feed(line, tapped);
            self.actions
                .extend(actions.into_iter().filter(|a| !matches!(a, Action::Alert { problem: None, .. })));
        }
    }

    /// Both lines receive this, line B so much later.
    fn both(&mut self, b_is_late: i64, make: impl Fn(i64) -> Tapped) {
        self.feed(A, &[make(0)]);
        self.feed(B, &[make(b_is_late)]);
    }

    /// Nothing arrives until then. The journals say so every second.
    fn quiet(&mut self, from: i64, to: i64) {
        for ms in (from..=to).step_by(S as usize) {
            self.both(0, |_| Tapped::Quiet(at(ms)));
        }
    }

    fn line(&self, line: usize) -> LineStatus {
        self.watch.status(at(0)).lines.swap_remove(line)
    }

    fn reconnects(&self) -> Vec<(usize, u32)> {
        let only = |a: &Action| match a {
            Action::Reconnect { line, conn, .. } => (*line, *conn),
            other => panic!("{other:?}"),
        };
        self.actions.iter().map(only).collect()
    }
}

/// Line B goes silent after 20 s. It works for trades, whose numbers increase by one, and for quotes, whose
/// numbers skip.
#[test]
fn a_silent_line_is_told_to_reconnect_once() {
    for make in [trade as fn(i64, u64) -> Tapped, |ms, id| quote(ms, id * id)] {
        let mut bench = Bench::new();
        let mut told_at = None;
        for n in 1..=400 {
            let ms = n * 100;
            bench.feed(A, &[make(ms, n as u64)]);
            let what = if ms <= 20 * S { make(ms + 30, n as u64) } else { Tapped::Quiet(at(ms + 30)) };
            bench.feed(B, &[what]);
            if told_at.is_none() && !bench.actions.is_empty() {
                told_at = Some(ms);
            }
        }
        assert!((25 * S..=25 * S + 400).contains(&told_at.unwrap()), "{told_at:?}");
        assert_eq!(bench.reconnects(), [(B, 1)], "it has not reconnected, but it was told already");
        assert!(bench.line(B).behind_ns > 15 * time::NS_PER_S && bench.line(A).behind_ns == 0);
    }
}

/// After it reconnected it is watched like a new line, and the reason is in its status.
#[test]
fn a_line_that_goes_silent_again_is_told_again() {
    let mut bench = Bench::new();
    let mut conn = 1;
    for n in 1..=600 {
        let ms = n * 100;
        bench.feed(A, &[trade(ms, n as u64)]);
        // It does as it is told, and never delivers anything.
        if bench.actions.len() == conn as usize {
            conn += 1;
            bench.feed(B, &[down(ms, "asked to reconnect"), up(ms + 50, conn)]);
        } else {
            bench.feed(B, &[Tapped::Quiet(at(ms))]);
        }
    }
    // Every time, what arrives in the first 5 seconds is not expected of it.
    let expected: Vec<_> = (1..=5).map(|conn| (B, conn)).collect();
    assert_eq!(bench.reconnects(), expected);
    let reason = bench.line(B).last_break.unwrap().reason;
    assert_eq!(reason, "5.0 s behind the other connection in okx/trades/BTC-USDT");
}

#[test]
fn a_quiet_market_is_not_a_silent_line() {
    let mut bench = Bench::new();
    bench.both(20, |late| trade(100 + late, 1));
    bench.both(20, |late| quote(110 + late, 1));
    bench.quiet(S, HOUR);
    assert_eq!(bench.actions, []);
    assert_eq!([A, B].map(|line| bench.line(line).behind_ns), [0, 0]);
}

/// Nobody has traded for an hour when the trade comes, and again for an hour after it.
#[test]
fn a_symbol_that_trades_once_an_hour_does_not_cost_a_connection() {
    let mut bench = Bench::new();
    for hour in 0..5 {
        let traded = hour * HOUR + 30 * S;
        bench.feed(A, &[trade(traded, hour as u64)]);
        // The lines are compared before line B has it.
        bench.feed(A, &[Tapped::Quiet(at(traded + 400))]);
        bench.feed(B, &[trade(traded + 450, hour as u64)]);
        bench.quiet(traded + S, traded + HOUR - S);
    }
    assert_eq!(bench.actions, []);
}

/// It is always the last to bring anything, so nothing that it delivers is stored.
#[test]
fn a_line_that_is_always_a_little_slower_is_left_alone() {
    let mut bench = Bench::new();
    let (mut a, mut b) = (0, 0);
    for ms in (0..60 * S).step_by(10) {
        a += 1;
        bench.feed(A, &[trade(ms, a), quote(ms, a * 7)]);
        if ms >= 800 {
            b += 1;
            bench.feed(B, &[trade(ms, b), quote(ms, b * 7)]);
        }
        // The lines are compared 5 times a second.
        let behind = bench.line(B).behind_ns / time::NS_PER_MS;
        assert!((0..1_000).contains(&behind), "{behind} ms at {ms}");
    }
    assert_eq!(bench.actions, []);
}

/// Line B lost one trade on its way, and there is no other trade that would show it.
#[test]
fn a_single_row_that_never_comes_is_enough() {
    let mut bench = Bench::new();
    bench.both(0, |_| trade(S, 1));
    bench.quiet(S, 9 * S);
    bench.feed(A, &[trade(10 * S, 2)]);
    bench.quiet(10 * S, 14 * S);
    assert_eq!(bench.actions, []);
    bench.quiet(15 * S, 40 * S);
    assert_eq!(bench.reconnects(), [(B, 1)]);
}

/// The other stream of the same line works.
#[test]
fn one_silent_stream_is_enough_and_a_stream_without_rows_is_not() {
    let mut bench = Bench::new();
    for n in 1..=100 {
        bench.both(10, |late| quote(n * 200 + late, n as u64));
    }
    assert_eq!(bench.actions, [], "there are no trades");
    for n in 101..=200 {
        bench.both(10, |late| quote(n * 200 + late, n as u64));
        bench.feed(A, &[trade(n * 200 + 20, n as u64)]);
    }
    assert_eq!(bench.reconnects(), [(B, 1)]);
}

/// The other line has several rows while this one connects and subscribes. They never arrive here.
#[test]
fn what_came_before_the_subscription_is_not_expected() {
    let mut bench = Bench::new();
    bench.both(0, |_| trade(10 * S, 1));
    bench.feed(B, &[down(20 * S, "reset"), up(21 * S, 2)]);
    bench.feed(A, &[trade(20 * S + 500, 2), trade(21 * S + 200, 3)]);
    bench.quiet(22 * S, HOUR);
    assert_eq!(bench.actions, []);
}

/// OKX sends the current quote first on a new connection. Its number can be higher than that of the last change,
/// and the line that was there before does not get it.
#[test]
fn the_first_quote_of_a_new_connection_is_not_expected_of_the_other_line() {
    let mut bench = Bench::new();
    bench.both(20, |late| quote(10 * S + late, 100));
    bench.quiet(11 * S, 19 * S);
    bench.feed(A, &[down(20 * S, "reset"), up(20 * S + 300, 2), quote(20 * S + 400, 107)]);
    bench.quiet(21 * S, HOUR);
    assert_eq!(bench.actions, []);
}

/// Line B is down for an hour. Line A is alone then, so nothing can be said about it.
#[test]
fn a_line_that_is_down_for_long_is_not_told_to_reconnect() {
    let mut bench = Bench::new();
    bench.both(0, |_| trade(10 * S, 10));
    bench.feed(B, &[down(11 * S, "reset")]);
    for n in 11..3_600 {
        bench.feed(A, &[trade(n * S, n as u64)]);
        let failed = down(n * S, "cannot connect: refused");
        bench.feed(B, &[if n % 30 == 0 { failed } else { Tapped::Quiet(at(n * S)) }]);
    }
    let status = bench.watch.status(at(HOUR));
    assert!(status.without_connection.is_empty() && status.streams == 2);
    let line = bench.line(B);
    assert_eq!((line.up, line.since, line.behind_ns), (false, at(11 * S), 0));
    assert_eq!(line.last_break.unwrap().reason, "cannot connect: refused");

    bench.feed(B, &[up(HOUR, 2)]);
    for n in 3_600..3_700 {
        bench.both(0, |_| trade_of("BTC-USDT", n * S, 2, n as u64));
    }
    assert_eq!(bench.actions, []);
}

/// Each line has lost the trades of one symbol. If both reconnected at once, nothing would be received.
#[test]
fn both_lines_do_not_reconnect_at_the_same_time() {
    let mut bench = Bench::new();
    bench.both(0, |_| trade(6 * S, 1));
    let trade_on = |line: usize, ms, conn, id| trade_of(["A-USDT", "B-USDT"][line], ms, conn, id);
    let mut conns = [1, 1];
    let mut told = vec![];
    for n in 70..=400 {
        let ms = n * 100;
        for line in [A, B] {
            // After it reconnected, a line gets everything.
            bench.feed(line, &[trade_on(line, ms, conns[line], n as u64)]);
            if conns[line] == 2 {
                bench.feed(line, &[trade_on(1 - line, ms, 2, n as u64)]);
            }
        }
        if let Some(Action::Reconnect { line, .. }) = bench.actions.pop() {
            told.push((line, ms));
            conns[line] = 2;
            bench.feed(line, &[down(ms, "asked to reconnect"), up(ms + 50, 2)]);
        }
    }
    let [(first, at_first), (second, at_second)] = told[..] else { panic!("{told:?}") };
    assert!(first != second && at_second - at_first >= 5 * S, "{told:?}");
}

/// At midnight, the journal of line B calculates checksums for a while. What it receives comes later, also a trade
/// that line A has lost.
#[test]
fn a_line_whose_journal_is_late_is_not_behind() {
    let mut bench = Bench::new();
    for n in 1..=50 {
        bench.both(20, |late| trade(n * 100 + late, n as u64));
    }
    (51..=250).filter(|n| *n != 52).for_each(|n| bench.feed(A, &[trade(n * 100, n as u64)]));
    assert_eq!(bench.line(B).heard, Some(at(5_020)));
    for n in 51..=250 {
        bench.feed(B, &[trade(n * 100 + 20, n as u64)]);
        assert!(bench.line(B).behind_ns <= 200 * time::NS_PER_MS);
    }
    assert_eq!(bench.actions, []);
}

/// As above, but both lines are down when the journal gets stuck, and one of them connects at once.
#[test]
fn a_line_that_connected_while_its_journal_is_late_is_no_alert() {
    let mut bench = Bench::new();
    bench.feed(A, &[down(10 * S, "reset")]);
    bench.feed(B, &[down(10 * S, "reset")]);
    (11..30).for_each(|n| bench.feed(A, &[Tapped::Quiet(at(n * S))]));
    bench.feed(B, &[up(10 * S + 300, 2), Tapped::Quiet(at(30 * S))]);
    assert_eq!(bench.actions, []);
}

/// The exchange starts to count from 1 again. The numbers from before cannot be reached any more.
#[test]
fn restarted_numbers_are_compared_with_each_other() {
    let trade_made = |ms, id| {
        let Tapped::Entry(JournalEntry::Frame(mut f)) = trade(ms, id) else { panic!() };
        let text = String::from_utf8(f.payload).unwrap();
        f.payload = text.replace(&at(id as i64).ms().to_string(), &at(ms).ms().to_string()).into();
        Tapped::Entry(JournalEntry::Frame(f))
    };
    let mut bench = Bench::new();
    // Line B is at 9 000 when line A goes on with 1.
    bench.both(0, |_| trade_made(6 * S, 9_000));
    bench.both(0, |_| quote_made(6 * S, 9_000, 6 * S));
    bench.feed(A, &[trade_made(7 * S, 9_001), quote_made(7 * S, 9_005, 7 * S)]);
    bench.feed(A, &[Tapped::Quiet(at(7 * S + 500))]);
    for n in 1..=300 {
        let ms = 8 * S + n * 100;
        bench.feed(A, &[trade_made(ms, n as u64), quote_made(ms, n as u64 * 3, ms)]);
        if n > 5 {
            let (made, n) = (ms - 500, n as u64 - 5);
            let Tapped::Entry(JournalEntry::Frame(mut f)) = trade_made(made, n) else { panic!() };
            f.ts_recv = at(ms);
            bench.feed(B, &[Tapped::Entry(JournalEntry::Frame(f)), quote_made(ms, n * 3, made)]);
        }
    }
    assert_eq!(bench.actions, []);
    assert!(bench.line(B).behind_ns <= time::NS_PER_S);
}

fn alerts(actions: &[Action]) -> Vec<(&str, Option<&str>)> {
    let only = |a: &'_ Action| matches!(a, Action::Alert { .. });
    assert!(actions.iter().all(only), "{actions:?}");
    let alert = actions.iter().filter_map(|a| match a {
        Action::Alert { key, problem } => Some((key.as_str(), problem.as_deref())),
        _ => None,
    });
    alert.collect()
}

#[test]
fn a_stream_without_any_line_raises_an_alert_and_ends_it() {
    let mut bench = Bench::new();
    let mut actions = vec![];
    let mut feed = |watch: &mut Watch, line, tapped| actions.extend(watch.feed(line, &tapped));
    let watch = &mut bench.watch;
    for n in 1..=9 {
        feed(watch, A, Tapped::Quiet(at(n * S)));
        feed(watch, B, Tapped::Quiet(at(n * S)));
    }
    feed(watch, A, down(10 * S, "reset by peer"));
    feed(watch, B, down(12 * S, "closed after a long silence"));
    assert_eq!(watch.status(at(12 * S)).without_connection, streams(), "known at once");
    for n in 12..=30 {
        feed(watch, A, Tapped::Quiet(at(n * S)));
        // It connects for a moment, which changes nothing.
        feed(watch, B, if n == 20 { up(n * S, 2) } else { Tapped::Quiet(at(n * S)) });
        if n == 20 {
            feed(watch, B, down(n * S + 100, "reset by peer"));
        }
    }
    feed(watch, A, up(31 * S, 2));
    assert_eq!(watch.status(at(31 * S)).without_connection, []);
    for n in 32..=40 {
        feed(watch, A, Tapped::Quiet(at(n * S)));
        feed(watch, B, Tapped::Quiet(at(n * S)));
    }
    let problem = "no connection since 2026-01-05T00:00:12.000Z: closed after a long silence";
    let (key, ended) = ("okx_ws streams", None);
    // The first ones end what an earlier process may have left.
    let first = [(key, ended), ("okx_ws subscription", ended)];
    assert_eq!(alerts(&actions), [&first[..], &[(key, Some(problem)), (key, ended)]].concat());
}

/// The exchange refuses one symbol and confirms the other one after that. Later it knows both.
#[test]
fn refused_streams_raise_an_alert_until_a_new_connection_has_them() {
    let both = ["TYPO-USDT", "BTC-USDT"].map(|symbol| stream(Channel::Trades, symbol));
    let confirmed = |ms, conn, symbol: &str| {
        let arg = format!(r#"{{"channel":"trades","instId":"{symbol}"}}"#);
        frame(ms, conn, format!(r#"{{"event":"subscribe","arg":{arg},"connId":"a"}}"#))
    };
    let refusal = r#"{"event":"error","code":"60018","msg":"Wrong URL or channel:trades,instId:TYPO-USDT"}"#;
    let lines = [A, B].map(|_| ("okx_ws".to_string(), both.to_vec()));
    let mut bench = Bench { watch: Watch::new(Venue::Okx, at(0), lines), actions: vec![] };
    let started = signal(0, SignalKind::ProcessStart { streams: both.to_vec() });
    bench.both(0, |_| started.clone());
    for (line, ms) in [(A, 0), (B, 2 * S)] {
        bench.feed(line, &[up(ms, 1), frame(ms + 1, 1, refusal.into()), confirmed(ms + 2, 1, "BTC-USDT")]);
        assert_eq!(bench.actions.pop(), Some(Action::Refused { line, why: refusal.into() }));
    }
    assert_eq!(bench.watch.status(at(2 * S)).without_connection, both[..1], "known at once");
    bench.quiet(3 * S, 6 * S);
    assert_eq!(bench.actions, [], "the second connection may still get it");
    bench.quiet(7 * S, 20 * S);
    let problem = format!("refused by the exchange: {refusal}");
    assert_eq!(alerts(&bench.actions), [("okx_ws subscription", Some(problem.as_str()))]);

    let mut ended = vec![];
    bench.feed(A, &[down(21 * S, "reset by peer"), up(22 * S, 2)]);
    bench.feed(A, &both.each_ref().map(|s| confirmed(22 * S, 2, s.symbol.as_str())));
    assert_eq!(bench.watch.status(at(22 * S)).without_connection, []);
    for n in 23..=30 {
        for line in [A, B] {
            ended.extend(bench.watch.feed(line, &Tapped::Quiet(at(n * S))).into_iter().map(|a| (n, a)));
        }
    }
    let end = Action::Alert { key: "okx_ws subscription".into(), problem: None };
    assert_eq!(ended, [(27, end)], "once the new connection has been up for a while");
}

/// Binance does not say which one is wrong, and sends none of them.
#[test]
fn a_refusal_without_confirmations_is_about_all_streams() {
    let streams = ["BTCUSDT", "ETHUSDT"].map(|s| StreamKey::new(Venue::BinanceUsdm, Channel::Trades, s));
    let mut watch =
        Watch::new(Venue::BinanceUsdm, at(0), [("binance_usdm_market_ws".into(), streams.to_vec())]);
    watch.feed(0, &up(0, 1));
    assert_eq!(watch.status(at(0)).without_connection, []);
    watch.feed(0, &frame(1, 1, r#"{"error":{"code":2,"msg":"Invalid request"},"id":1}"#.into()));
    assert_eq!(watch.status(at(1)).without_connection, streams);
}

/// The lines connect one after the other. Whether one never does is for `tp run` to say.
#[test]
fn nothing_is_wrong_at_the_start() {
    let mut bench = Bench::starting();
    let status = bench.watch.status(at(0));
    assert_eq!((status.streams, status.without_connection), (2, streams()));
    assert!(status.lines.iter().all(|l| !l.up && l.heard.is_none() && l.since == at(0)));
    bench.both(0, |_| started(0));
    bench.quiet(0, 20 * S);
    bench.feed(A, &[up(20 * S, 1), trade(20 * S, 1)]);
    bench.quiet(21 * S, 40 * S);
    bench.feed(B, &[up(40 * S, 1)]);
    bench.quiet(41 * S, 80 * S);
    assert_eq!(bench.actions, []);
}

fn missing(action: &Action) -> Vec<u64> {
    let Action::Request(gap) = action else { panic!("{action:?}") };
    gap.missing_ids().collect()
}

#[test]
fn trades_that_neither_line_delivered_are_requested_once() {
    let mut bench = Bench::new();
    bench.both(0, |_| trade(6 * S, 10));
    // Line A lost 11 to 14. Line B still has 12.
    bench.feed(A, &[trade(7 * S, 15)]);
    assert_eq!(bench.actions, []);
    bench.feed(B, &[trade(7 * S + 10, 12), trade(7 * S + 20, 15)]);
    bench.both(0, |_| trade(8 * S, 16));
    let requests: Vec<_> = bench.actions.iter().map(missing).collect();
    assert_eq!(requests, [vec![11], vec![13, 14]]);

    let status = bench.watch.status(at(9 * S));
    assert_eq!((status.requested_trades, status.missing_since), (3, Some(at(7 * S))));
    let refilled = |n: usize, left: Option<std::ops::Range<u64>>, took_ns, failure: Option<&str>| Refilled {
        gap: gap_of(&bench.actions[n]).clone(),
        left: left.into_iter().collect(),
        took_ns,
        failure: failure.map(Into::into),
    };
    assert_eq!(bench.watch.refilled(at(8 * S), &refilled(0, None, 1, None)), None);
    let one_left = refilled(1, Some(14..15), 31, Some("HTTP 500"));
    let alert = bench.watch.refilled(at(38 * S), &one_left).unwrap();
    let problem = Some("1 of okx/trades/BTC-USDT not received: HTTP 500");
    assert_eq!(alerts(&[alert]), [("okx 2026-01-05 missing trades", problem)]);
    let status = bench.watch.status(at(40 * S));
    assert_eq!((status.requested_trades, status.given_up_trades), (0, 1));
    assert_eq!(status.last_refill, Some(LastRefill { ts: at(38 * S), trades: 1, took_ns: 31 }));
    let tomorrow = bench.watch.status(at(24 * HOUR));
    assert_eq!((tomorrow.given_up_trades, tomorrow.missing_since), (0, None), "the daily job takes over");
}

fn gap_of(action: &Action) -> &Gap {
    let Action::Request(gap) = action else { panic!("{action:?}") };
    gap
}

/// Line B does not say that it is silent, so it could still deliver the trade that line A lost. Once it is told to
/// reconnect, it cannot any more.
#[test]
fn a_trade_that_only_a_silent_line_could_have_is_requested_when_it_reconnects() {
    let mut bench = Bench::new();
    bench.both(0, |_| trade(6 * S, 10));
    bench.feed(A, &[trade(7 * S, 12)]);
    for n in 8..=12 {
        bench.feed(B, &[Tapped::Quiet(at(n * S))]);
        bench.feed(A, &[Tapped::Quiet(at(n * S))]);
    }
    assert_eq!(bench.reconnects(), [(B, 1)]);
    bench.feed(B, &[down(12 * S, "asked to reconnect")]);
    assert_eq!(missing(&bench.actions[1]), [11]);
}

#[test]
fn trades_between_two_processes_are_requested() {
    let mut bench = Bench::starting();
    // Line A lost 103. Line B can still deliver it when the process ends, which is for the daily job to find out.
    let old = [(A, trade(-9 * S, 102)), (B, trade(-9 * S, 102)), (A, trade(-8 * S, 104))];
    let entry = |(line, tapped)| match tapped {
        Tapped::Entry(entry) => (line, entry),
        other => panic!("{other:?}"),
    };
    bench.watch.remember(old.map(entry));
    assert!(bench.watch.status(at(0)).lines.iter().all(|l| !l.up && l.heard.is_none()));
    bench.both(0, |_| started(0));
    bench.feed(A, &[up(100, 1), trade(200, 108)]);
    assert_eq!(bench.actions.iter().map(missing).collect::<Vec<_>>(), [[105, 106, 107]]);
    bench.feed(B, &[up(2 * S, 1), trade(2 * S + 200, 109)]);
    assert_eq!(bench.actions.len(), 1);
}

#[test]
fn nothing_is_said_about_missing_trades_if_they_are_not_requested() {
    let mut watch = Watch::new(Venue::Okx, at(0), [("okx_ws".to_string(), streams())]).without_requests();
    let all = [up(0, 1), trade(S, 1), trade(2 * S, 3)];
    assert_eq!(all.iter().flat_map(|tapped| watch.feed(A, tapped)).collect::<Vec<_>>(), []);
    let status = watch.status(at(HOUR));
    assert_eq!((status.requested_trades, status.missing_since), (0, None));
}

/// There is no other connection to compare it with.
#[test]
fn a_single_line_is_watched_too() {
    let mut watch = Watch::new(Venue::Okx, at(0), [("okx_ws".to_string(), streams())]);
    let mut all = vec![up(0, 1), trade(S, 1), trade(2 * S, 3)];
    all.extend((3..60).map(|n| Tapped::Quiet(at(n * S))));
    all.extend([trade(HOUR, 4), down(HOUR + S, "reset"), Tapped::Quiet(at(HOUR + 6 * S))]);
    let actions: Vec<_> = all.iter().flat_map(|tapped| watch.feed(A, tapped)).collect();
    assert_eq!(missing(&actions[0]), [2]);
    let problem = "no connection since 2026-01-05T01:00:01.000Z: reset";
    let first = [("okx_ws streams", None), ("okx_ws subscription", None)];
    assert_eq!(alerts(&actions[1..]), [&first[..], &[("okx_ws streams", Some(problem))]].concat());
    assert_eq!(watch.status(at(HOUR + 6 * S)).without_connection, streams());
}

/// The watcher was too slow, and entries of line A were left out.
#[test]
fn entries_that_were_left_out_are_not_missing_trades() {
    let mut bench = Bench::new();
    bench.both(0, |_| trade(6 * S, 10));
    bench.feed(A, &[Tapped::Missed, trade(9 * S, 20)]);
    bench.feed(B, &[Tapped::Missed, trade(9 * S, 20)]);
    assert_eq!(bench.actions, []);
    // It goes on as before.
    bench.both(0, |_| trade(10 * S, 22));
    assert_eq!(bench.actions.drain(..).map(|a| missing(&a)).collect::<Vec<_>>(), [[21]]);
    for n in 11..=40 {
        bench.feed(A, &[trade(n * S, 12 + n as u64)]);
        bench.feed(B, &[Tapped::Quiet(at(n * S))]);
    }
    assert_eq!(bench.reconnects(), [(B, 1)]);
}

/// The signals of a new connection were left out.
#[test]
fn a_new_connection_is_noticed_by_its_number() {
    let mut bench = Bench::new();
    bench.both(0, |_| trade(6 * S, 10));
    bench.feed(B, &[Tapped::Missed, trade_of("BTC-USDT", 30 * S, 3, 30)]);
    let line = bench.line(B);
    assert_eq!((line.up, line.since), (true, at(30 * S)));
}

/// OKX counts contracts. The size of one comes only once, at the start of the journal, so it can be left out.
#[test]
fn the_size_of_a_contract_does_not_matter() {
    let symbol = "BTC-USDT-SWAP";
    let mut watch =
        Watch::new(Venue::Okx, at(0), [("okx_ws".to_string(), vec![stream(Channel::Trades, symbol)])]);
    let trade = |ms, id| trade_of(symbol, ms, 1, id);
    let all = [up(0, 1), trade(S, 1), trade(S, 3), Tapped::Missed, trade(2 * S, 5), trade(3 * S, 7)];
    let actions: Vec<_> = all.iter().flat_map(|tapped| watch.feed(0, tapped)).collect();
    assert_eq!(actions.iter().map(missing).collect::<Vec<_>>(), [[2], [6]]);
}

/// One of the two connections of the Binance trades is gone, and both of the quotes.
#[test]
fn groups_of_streams_are_watched_apart() {
    let [trades, quotes] = [Channel::Trades, Channel::Quotes].map(|channel| {
        let stream = StreamKey::new(Venue::BinanceUsdm, channel, "BTCUSDT");
        (format!("binance_usdm_{}_ws", channel.as_str()), vec![stream])
    });
    let lines = [trades.clone(), trades, quotes.clone(), quotes.clone()];
    let mut watch = Watch::new(Venue::BinanceUsdm, at(0), lines);
    let mut actions = vec![];
    for line in 0..4 {
        actions.extend(watch.feed(line, &up(0, 1)));
        actions.extend(watch.feed(line, &Tapped::Quiet(at(6 * S))));
    }
    (1..4).for_each(|line| actions.extend(watch.feed(line, &down(7 * S, "reset"))));
    (0..4).for_each(|line| actions.extend(watch.feed(line, &Tapped::Quiet(at(13 * S)))));
    let status = watch.status(at(13 * S));
    assert_eq!((status.streams, status.without_connection), (2, quotes.1));
    let lines: Vec<_> = status.lines.iter().map(|l| (l.group.as_str(), l.line, l.up)).collect();
    let (trades, quotes) = ("binance_usdm_trades_ws", "binance_usdm_quotes_ws");
    assert_eq!(lines, [(trades, 0, true), (trades, 1, false), (quotes, 0, false), (quotes, 1, false)]);
    let raised: Vec<_> = alerts(&actions).into_iter().filter(|(_, problem)| problem.is_some()).collect();
    let problem = "no connection since 2026-01-05T00:00:07.000Z: reset";
    assert_eq!(raised, [("binance_usdm_quotes_ws streams", Some(problem))]);
}

#[test]
fn the_file_is_replaced_once_a_second() {
    let root = tempfile::tempdir().unwrap();
    let load = || LiveStatus::load(root.path()).unwrap();
    assert_eq!(load(), None);
    let mut file = LiveFile::new(root.path(), at(0));
    let bench = Bench::new();
    let mut write = |ms| {
        file.write(at(ms), || vec![bench.watch.status(at(ms))]).unwrap();
        load().unwrap().ts
    };
    assert_eq!([0, 999, 1_000, 1_500].map(&mut write), [0, 0, 1_000, 1_000].map(at));
    assert_eq!(write(-HOUR), at(-HOUR), "the clock went back");
    let status = load().unwrap();
    assert_eq!([5_000, 5_001].map(|ms| status.is_running(at(ms - HOUR))), [true, false]);
    assert_eq!((status.started, status.exchanges), (at(0), vec![bench.watch.status(at(0))]));
    let files = std::fs::read_dir(root.path()).unwrap();
    assert_eq!(files.count(), 1, "no other file is left");
}

/// One of two connections to the same simulated exchange, with a clock of its own.
struct Connection {
    session: Session,
    clock: SimClock,
    exchange: SimExchange,
    entries: Vec<JournalEntry>,
    asked: Cell<bool>,
}

/// Runs two connections and a watcher that can make them reconnect. Returns the entries of both and what the
/// watcher wanted, with the seconds since the start.
fn simulate(
    venue: Venue,
    minutes: i64,
    faults: [Vec<Fault>; 2],
) -> ([Vec<JournalEntry>; 2], Vec<(i64, Action)>) {
    let end = at(minutes * 60 * S);
    let market = Market::generate(42, venue, &default_symbols(), at(0), end);
    let symbols: BTreeSet<_> = market.quotes.iter().map(|q| q.symbol.clone()).collect();
    let channels = [Channel::Trades, Channel::Quotes];
    let streams: Vec<_> =
        symbols.into_iter().flat_map(|s| channels.map(|c| StreamKey::new(venue, c, s.clone()))).collect();
    let mut lines = faults.map(|faults| {
        let clock = SimClock::starting_at(at(0));
        Connection {
            session: Session::new(codec_for(venue), streams.clone(), SessionConfig::default()),
            exchange: SimExchange::new(market.clone(), clock.clone(), faults),
            clock,
            entries: vec![],
            asked: Cell::new(false),
        }
    });
    let mut watch = Watch::new(venue, at(0), [A, B].map(|_| ("ws".to_string(), streams.clone())));
    let mut wanted = vec![];
    let mut started = [false, false];
    loop {
        // The one whose clock is behind.
        let n = usize::from(lines[B].clock.now() < lines[A].clock.now());
        let line = &mut lines[n];
        if line.clock.now() >= end {
            break;
        }
        let known = line.entries.len();
        let record = |entry| {
            line.entries.push(entry);
            Ok::<_, Infallible>(())
        };
        if !std::mem::replace(&mut started[n], true) {
            let budget = &SharedBudget::new(BudgetConfig {
                official_limit: Some(2_400),
                window_ns: time::NS_PER_MINUTE,
            });
            let mut fetcher = Fetcher { http: &mut line.exchange, clock: &line.clock, budget };
            fetcher.contract_sizes(codec_for(venue), &streams, record).unwrap();
            line.entries.push(line.session.started(line.clock.now()));
        } else {
            let asked = || line.asked.take();
            let hooks = Hooks { kicked: &asked, ..Hooks::alone(&|| false) };
            // Looks at the clock at least every 200 ms, as `tp run` does.
            let mut transport = Polling(&mut line.exchange, &line.clock);
            let clock = Impatient(&line.clock);
            let Ok(()) = step_once(&mut line.session, &clock, &mut transport, record, &hooks);
        }
        let mut heard: Vec<_> = line.entries[known..].iter().cloned().map(Tapped::Entry).collect();
        let now = line.clock.now();
        heard.push(Tapped::Quiet(now));
        for action in heard.iter().flat_map(|tapped| watch.feed(n, tapped)) {
            if let Action::Reconnect { line, .. } = &action {
                lines[*line].asked.set(true);
            }
            wanted.push((now.since(at(0)) / time::NS_PER_S, action));
        }
    }
    (lines.map(|line| line.entries), wanted)
}

struct Impatient<'a>(&'a SimClock);

impl Clock for Impatient<'_> {
    fn now(&self) -> TsNs {
        self.0.now()
    }

    fn sleep_until(&self, until: TsNs) {
        self.0.sleep_until(until.min(self.now().plus_ms(200)));
    }
}

struct Polling<'a>(&'a mut SimExchange, &'a SimClock);

impl Transport for Polling<'_> {
    fn connect(&mut self) -> Result<(), String> {
        self.0.connect()
    }

    fn send(&mut self, text: &str) -> Result<(), String> {
        self.0.send(text)
    }

    fn ping(&mut self) -> Result<(), String> {
        self.0.ping()
    }

    fn receive(&mut self, deadline: TsNs) -> Received {
        self.0.receive(deadline.min(self.1.now().plus_ms(200)))
    }

    fn close(&mut self) {
        self.0.close();
    }
}

/// The rows of both journals together, as they are stored once the day is over.
fn stored(venue: Venue, journals: &[Vec<JournalEntry>]) -> (Vec<(StreamKey, u64)>, Vec<Gap>) {
    let mut entries: Vec<_> =
        journals.iter().enumerate().flat_map(|(n, all)| all.iter().map(move |e| (n as u8, e))).collect();
    entries.sort_by_key(|(line, entry)| (entry.ts_recv(), *line));
    let mut normalizer = Normalizer::new(venue);
    let (mut rows, mut gaps) = (vec![], vec![]);
    for (line, entry) in entries {
        let out = normalizer.feed(line, entry);
        rows.extend(out.records.into_iter().map(|r| match r {
            Record::Trade(t) => (StreamKey::new(venue, Channel::Trades, t.symbol), t.trade_id),
            Record::Quote(q) => (StreamKey::new(venue, Channel::Quotes, q.symbol), q.update_id),
            Record::Mark(_) => unreachable!("not subscribed here"),
            Record::Depth(_) => unreachable!("no order books here"),
        }));
        gaps.extend(out.gaps.into_iter().map(|(gap, _)| gap).filter(|g| g.from != TsNs(i64::MIN)));
    }
    rows.sort();
    (rows, gaps)
}

/// Line B is frozen from minute 5 on: open, but without messages and without answers. Later it loses the trades
/// of one symbol without a sign, while everything else goes on.
#[test]
fn a_line_that_falls_behind_is_reconnected() {
    for venue in Venue::ALL {
        let symbol = default_symbols().into_iter().find(|s| s.venue == venue).unwrap().symbol;
        let minute = |n: i64| at(n * 60 * S);
        let faults = vec![
            Fault::Freeze { from: minute(5), to: minute(20) },
            Fault::DropTrades { symbol: symbol.clone(), from: minute(30), to: minute(31) },
        ];
        let (journals, wanted) = simulate(venue, 40, [vec![], faults]);
        let reconnects: Vec<_> = wanted
            .iter()
            .filter_map(|(second, action)| match action {
                Action::Reconnect { line, conn, why } => Some((*second, *line, *conn, why.as_str())),
                Action::Alert { problem: None, .. } => None,
                other => panic!("{venue}: {other:?}"),
            })
            .collect();
        assert!(reconnects.len() >= 2 && reconnects.iter().all(|(_, line, ..)| *line == B), "{reconnects:?}");
        assert!((305..=309).contains(&reconnects[0].0), "{reconnects:?}");
        assert!(reconnects[1..].iter().all(|(second, ..)| (1_805..1_880).contains(second)), "{reconnects:?}");
        assert!(reconnects[1].3.ends_with(&format!("in {venue}/trades/{symbol}")), "{reconnects:?}");

        let (healthy, _) = simulate(venue, 40, [vec![], vec![]]);
        let (rows, gaps) = stored(venue, &journals);
        assert_eq!((rows, gaps), stored(venue, &healthy), "{venue}: nothing is lost meanwhile");
    }
}

/// Both lines are fine for two hours in a market in which minutes pass without a message.
#[test]
fn healthy_lines_are_left_alone() {
    for venue in Venue::ALL {
        let (_, wanted) = simulate(venue, 120, [vec![], vec![]]);
        assert!(wanted.iter().all(|(_, a)| matches!(a, Action::Alert { problem: None, .. })), "{wanted:?}");
    }
}

/// Both lines are cut off for 1 second, and later for 20.
#[test]
fn a_hole_on_both_lines_is_known_at_the_next_trade() {
    let venue = Venue::BinanceUsdm;
    let cut = |from: i64, to: i64| Fault::Outage { from: at(from * S), to: at(to * S) };
    let faults = [vec![cut(600, 601), cut(1_200, 1_230)], vec![cut(590, 610), cut(1_210, 1_240)]];
    let (journals, wanted) = simulate(venue, 30, faults);
    let (_, gaps) = stored(venue, &journals);
    let expected: Vec<_> = gaps.iter().filter(|g| !g.missing_ids().is_empty()).collect();
    let requested: Vec<_> = wanted.iter().filter(|(_, a)| matches!(a, Action::Request(_))).collect();
    assert!(expected.len() >= 2, "{gaps:?}");
    assert!(requested.iter().map(|(_, a)| gap_of(a)).eq(expected), "the same as when the day is closed");
    for (second, action) in requested {
        let next_trade = gap_of(action).to.since(at(0)) / time::NS_PER_S;
        assert!((next_trade..=next_trade + 1).contains(second), "{second}");
    }
    let raised = wanted.iter().filter_map(|(second, a)| match a {
        Action::Alert { problem: Some(_), .. } => Some(*second),
        _ => None,
    });
    assert_eq!(raised.collect::<Vec<_>>(), [1_215], "the first time was too short");
}

/// Both connections deliver the same quotes, the last one without a seller. Nothing comes after it.
#[test]
fn a_quote_with_an_empty_side_does_not_cost_a_connection() {
    let mut bench = Bench::new();
    let half = |ms: i64| {
        let ts = at(ms).ms();
        let text = format!(
            r#"{{"arg":{{"channel":"bbo-tbt","instId":"BTC-USDT"}},"data":[{{"asks":[],"bids":[["99","1","0","1"]],"ts":"{ts}","seqId":12}}]}}"#
        );
        frame(ms, 1, text)
    };
    bench.both(0, |_| quote(7 * S, 10));
    bench.both(0, |_| quote(8 * S, 11));
    bench.both(0, |_| half(9 * S));
    bench.quiet(10 * S, 40 * S);
    assert_eq!(bench.reconnects(), []);
}

fn books() -> Vec<StreamKey> {
    vec![stream(Channel::Depth, "BTC-USDT")]
}

fn book_message(ms: i64, conn: u32, action: &str, prev: i64, seq: u64) -> Tapped {
    let ts = at(ms).ms();
    frame(
        ms,
        conn,
        format!(
            r#"{{"arg":{{"channel":"books","instId":"BTC-USDT"}},"action":"{action}","data":[{{"asks":[["101","1","0","1"]],"bids":[["99","1","0","1"]],"ts":"{ts}","checksum":0,"prevSeqId":{prev},"seqId":{seq}}}]}}"#
        ),
    )
}

#[test]
fn a_broken_book_reconnects_one_line_once() {
    let lines = [A, B].map(|_| ("okx_depth_ws".to_string(), books()));
    let mut bench = Bench { watch: Watch::new(Venue::Okx, at(0), lines), actions: vec![] };
    let signal = |ms| signal(ms, SignalKind::ProcessStart { streams: books() });
    bench.both(0, signal);
    bench.both(0, |_| up(0, 1));
    // Both connections get the whole book, and then changes of it.
    bench.both(0, |_| book_message(100, 1, "snapshot", -1, 10));
    bench.both(0, |_| book_message(7 * S, 1, "update", 10, 11));
    bench.quiet(8 * S, 12 * S);
    assert_eq!(bench.actions, []);
    // Both lines miss 11 to 12.
    bench.both(0, |_| book_message(13 * S, 1, "update", 12, 13));
    bench.quiet(14 * S, 17 * S);
    assert_eq!(bench.actions, []);
    bench.quiet(18 * S, 20 * S);
    let reconnects = |bench: &Bench| {
        let line = |a: &Action| {
            if let Action::Reconnect { line, conn, .. } = a { Some((*line, *conn)) } else { None }
        };
        bench.actions.iter().filter_map(line).collect::<Vec<_>>()
    };
    assert_eq!(reconnects(&bench), [(A, 1)]);
    let alerts: Vec<_> = bench
        .actions
        .iter()
        .filter(|a| matches!(a, Action::Alert { key, .. } if key == "okx BTC-USDT book"))
        .collect();
    assert_eq!(alerts.len(), 1);
    // It is not repeated until a new one could have been made.
    bench.actions.clear();
    bench.quiet(21 * S, 40 * S);
    assert_eq!(bench.actions.len(), 0, "{:?}", bench.actions);
    assert_eq!(bench.watch.status(at(0)).without_book, books());
    // The new connection brings the whole book.
    bench.feed(A, &[down(41 * S, "asked"), up(41 * S + 1, 2)]);
    bench.feed(A, &[book_message(42 * S, 2, "snapshot", -1, 20)]);
    bench.feed(B, &[Tapped::Quiet(at(42 * S))]);
    bench.quiet(43 * S, 44 * S);
    assert!(bench.watch.status(at(0)).without_book.is_empty());
}

/// The request for the whole book fails, for example. Without a pause, the lines would be replaced all the time.
#[test]
fn a_book_that_stays_broken_replaces_a_line_every_half_minute() {
    let lines = [A, B].map(|_| ("okx_depth_ws".to_string(), books()));
    let mut bench = Bench { watch: Watch::new(Venue::Okx, at(0), lines), actions: vec![] };
    bench.both(0, |ms| signal(ms, SignalKind::ProcessStart { streams: books() }));
    bench.both(0, |_| up(0, 1));
    let mut conns = [1, 1];
    let mut reconnects = vec![];
    for second in 1..100 {
        bench.quiet(second * S, second * S);
        for action in std::mem::take(&mut bench.actions) {
            let Action::Reconnect { line, .. } = action else { continue };
            reconnects.push(second);
            conns[line] += 1;
            bench.feed(line, &[down(second * S + 1, "asked"), up(second * S + 2, conns[line])]);
        }
    }
    assert!((3..=4).contains(&reconnects.len()), "{reconnects:?}");
    assert!(reconnects.windows(2).all(|pair| pair[1] - pair[0] >= 30), "{reconnects:?}");
}

#[test]
fn a_book_that_the_other_line_has_is_no_problem() {
    let lines = [A, B].map(|_| ("okx_depth_ws".to_string(), books()));
    let mut bench = Bench { watch: Watch::new(Venue::Okx, at(0), lines), actions: vec![] };
    let signal = |ms| signal(ms, SignalKind::ProcessStart { streams: books() });
    bench.both(0, signal);
    bench.both(0, |_| up(0, 1));
    bench.both(0, |_| book_message(100, 1, "snapshot", -1, 10));
    // Line A gets what B lacks, and the other way round.
    bench.feed(A, &[book_message(2 * S, 1, "update", 10, 11), book_message(3 * S, 1, "update", 11, 12)]);
    bench.feed(B, &[book_message(2 * S, 1, "update", 10, 11), book_message(3 * S, 1, "update", 11, 12)]);
    bench.quiet(4 * S, 30 * S);
    assert_eq!(bench.actions, []);
}

/// One connection. The watcher is late and misses entries, but the book in the journal is right.
#[test]
fn the_only_connection_is_not_replaced_because_the_watcher_missed_entries() {
    let mut bench =
        Bench { watch: Watch::new(Venue::Okx, at(0), [("okx_depth_ws".into(), books())]), actions: vec![] };
    let update = |s: i64| book_message(s * S, 1, "update", 10 + s, 11 + s as u64);
    let start = signal(0, SignalKind::ProcessStart { streams: books() });
    bench.feed(A, &[start, up(0, 1), book_message(100, 1, "snapshot", -1, 11), Tapped::Missed]);
    (3..20).for_each(|s| bench.feed(A, &[update(s)]));
    assert_eq!(bench.actions, []);
    // After a new connection it knows the book, and a jump is a problem again.
    bench.feed(A, &[down(20 * S, "asked"), up(20 * S + 1, 2), book_message(21 * S, 2, "snapshot", -1, 50)]);
    bench.feed(A, &[Tapped::Quiet(at(27 * S)), book_message(28 * S, 2, "update", 60, 61)]);
    bench.feed(A, &[Tapped::Quiet(at(29 * S)), Tapped::Quiet(at(40 * S))]);
    let wanted = |a: &Action| matches!(a, Action::Reconnect { conn: 2, .. });
    assert_eq!(bench.actions.iter().filter(|a| wanted(a)).count(), 1, "{:?}", bench.actions);
}

/// An earlier process raised it. Nothing is said about it before the book is there.
#[test]
fn the_alert_for_a_book_ends_with_the_first_book_of_a_new_process() {
    let mut watch = Watch::new(Venue::Okx, at(0), [("okx_depth_ws".into(), books())]);
    let mut feed = |tapped| {
        let ended =
            |a: &Action| matches!(a, Action::Alert { key, problem: None } if key == "okx BTC-USDT book");
        watch.feed(A, &tapped).iter().filter(|a| ended(a)).count()
    };
    let start = signal(0, SignalKind::ProcessStart { streams: books() });
    assert_eq!([start, up(0, 1), Tapped::Quiet(at(S))].map(&mut feed), [0; 3]);
    let snapshot = book_message(2 * S, 1, "snapshot", -1, 10);
    assert_eq!([snapshot, Tapped::Quiet(at(3 * S))].map(&mut feed), [1, 0]);
}
