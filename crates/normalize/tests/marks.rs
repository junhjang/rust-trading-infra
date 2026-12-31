//! Mark prices and funding rates, received over two connections ("lines").

#![allow(clippy::unwrap_used)]

use tp_normalize::Normalizer;
use tp_schema::*;

fn at(s: i64) -> TsNs {
    "2026-01-05".parse::<UtcDay>().unwrap().start().plus_s(s)
}

fn streams() -> Vec<StreamKey> {
    [Channel::Marks, Channel::Funding].map(|c| StreamKey::new(Venue::Okx, c, "BTC-USDT-SWAP")).into()
}

fn signal(s: i64, kind: SignalKind) -> JournalEntry {
    JournalEntry::Signal(Signal { ts_recv: at(s), kind })
}

fn frame(s: i64, payload: String) -> JournalEntry {
    let origin = Origin::Ws { conn: 1, seq: 0 };
    JournalEntry::Frame(RawFrame { ts_recv: at(s), origin, payload: payload.into_bytes() })
}

fn mark(s: i64, made: i64, price: &str) -> JournalEntry {
    let ts = at(made).ms();
    frame(
        s,
        format!(
            r#"{{"arg":{{"channel":"mark-price","instId":"BTC-USDT-SWAP"}},"data":[{{"instId":"BTC-USDT-SWAP","markPx":"{price}","ts":"{ts}"}}]}}"#
        ),
    )
}

fn rate(s: i64, made: i64, rate: &str) -> JournalEntry {
    let (ts, time) = (at(made).ms(), at(28_800).ms());
    frame(
        s,
        format!(
            r#"{{"arg":{{"channel":"funding-rate","instId":"BTC-USDT-SWAP"}},"data":[{{"fundingRate":"{rate}","fundingTime":"{time}","ts":"{ts}"}}]}}"#
        ),
    )
}

/// Both lines start and connect. Then each entry goes to the line given with it.
fn run(entries: Vec<(u8, JournalEntry)>) -> (Vec<Record>, Normalizer) {
    let mut normalizer = Normalizer::new(Venue::Okx);
    let start = [
        (0, signal(0, SignalKind::ProcessStart { streams: streams() })),
        (1, signal(0, SignalKind::ProcessStart { streams: streams() })),
        (0, signal(0, SignalKind::Connected { conn: 1 })),
        (1, signal(0, SignalKind::Connected { conn: 1 })),
    ];
    let mut records = Vec::new();
    for (line, entry) in start.into_iter().chain(entries) {
        let out = normalizer.feed(line, &entry);
        assert_eq!(out.unparsed, None);
        records.extend(out.records);
    }
    (records, normalizer)
}

#[test]
fn the_second_copy_of_a_mark_is_dropped() {
    let (records, normalizer) = run(vec![
        (0, mark(10, 9, "100")),
        (1, mark(11, 9, "100")),
        (1, mark(20, 19, "101")),
        (0, mark(21, 19, "101")),
    ]);
    let prices: Vec<_> =
        records.iter().map(|r| matches!(r, Record::Mark(m) if m.mark_price.is_some())).collect();
    assert_eq!(prices.len(), 2);
    assert_eq!(normalizer.stats().duplicates, 2);
}

/// The two streams of one instrument have numbers of their own: a rate stamped before the last mark price is no
/// older message.
#[test]
fn a_funding_rate_is_not_older_than_a_mark_price_of_the_same_symbol() {
    let (records, _) =
        run(vec![(0, mark(10, 10, "100")), (0, rate(11, 9, "0.0001")), (0, rate(12, 8, "0.0002"))]);
    let kinds: Vec<_> = records.iter().map(|r| r.stream().channel).collect();
    assert_eq!(kinds, [Channel::Marks, Channel::Funding]);
}

/// A stream that sends nothing is not a gap, as long as a connection is up.
#[test]
fn a_connected_stream_without_messages_has_no_gap() {
    let (records, normalizer) = run(vec![(0, mark(10, 10, "100"))]);
    assert_eq!(records.len(), 1);
    assert!(normalizer.open_gaps(at(86_400), i64::MAX).is_empty());
}
