//! Receives part of a day from a simulated exchange with injected faults, and checks the
//! gap records against the truth.

#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::time::Duration;
use tp_collector::*;
use tp_journal::{DayFiles, JournalConfig, JournalWriter, SegmentReader};
use tp_normalize::{Break, Normalizer, codec_for};
use tp_schema::*;
use tp_synth::*;

fn start() -> TsNs {
    "2026-01-05".parse::<UtcDay>().unwrap().start().plus_s(3 * 3600)
}

fn minutes(n: i64) -> TsNs {
    start().plus_s(60 * n)
}

struct Collected {
    entries: Vec<JournalEntry>,
    trades: Vec<Trade>,
    gaps: Vec<(Gap, Break)>,
    replayed: u64,
    unparsed: Vec<String>,
    market: Market,
}

fn streams(venue: Venue) -> Vec<StreamKey> {
    let specs = default_symbols().into_iter().filter(|s| s.venue == venue);
    specs
        .flat_map(|s| [Channel::Trades, Channel::Quotes].map(|c| StreamKey::new(venue, c, s.symbol.clone())))
        .collect()
}

fn collect(venue: Venue, length_min: i64, faults: Vec<Fault>) -> Collected {
    collect_symbols(venue, &default_symbols(), length_min, faults)
}

fn collect_symbols(venue: Venue, specs: &[SymbolSpec], length_min: i64, faults: Vec<Fault>) -> Collected {
    let end = minutes(length_min);
    let market = Market::generate(42, venue, specs, start(), end);
    let clock = SimClock::starting_at(start());
    let mut exchange = SimExchange::new(market.clone(), clock.clone(), faults);
    let mut session = Session::new(codec_for(venue), streams(venue), SessionConfig::default());
    let mut entries = Vec::new();
    let mut keep = |entry| {
        entries.push(entry);
        Ok::<_, Infallible>(())
    };
    let budget = budget(Some(2_400));
    let mut fetcher = Fetcher { http: &mut exchange, clock: &clock, budget: &budget };
    fetcher.contract_sizes(codec_for(venue), &streams(venue), &mut keep).unwrap();
    let stop = || clock.now() >= end;
    let Ok(()) = run(&mut session, &clock, &mut exchange, keep, &Hooks::alone(&stop));
    normalize(venue, entries, market)
}

fn normalize(venue: Venue, entries: Vec<JournalEntry>, market: Market) -> Collected {
    let mut normalizer = Normalizer::new(venue);
    let (mut trades, mut gaps, mut unparsed) = (vec![], vec![], vec![]);
    for entry in &entries {
        let out = normalizer.feed(0, entry);
        trades.extend(out.records.into_iter().filter_map(|r| match r {
            Record::Trade(t) => Some(t),
            Record::Quote(_) | Record::Mark(_) | Record::Depth(_) => None,
        }));
        // Nothing is known about the time before the first connection.
        gaps.extend(out.gaps.into_iter().filter(|(gap, _)| gap.from != TsNs(i64::MIN)));
        unparsed.extend(out.unparsed.map(|u| u.reason));
    }
    Collected { entries, trades, gaps, replayed: normalizer.stats().replayed, unparsed, market }
}

impl Collected {
    /// Between the first and the last trade received: true IDs we did not receive = missing
    /// count in the gap records.
    fn assert_every_lost_trade_is_accounted_for(&self) -> u64 {
        let mut received: BTreeMap<&Symbol, Vec<u64>> = BTreeMap::new();
        for t in &self.trades {
            received.entry(&t.symbol).or_default().push(t.trade_id);
        }
        let mut lost_in_total = 0;
        for (symbol, ids) in &received {
            assert!(ids.is_sorted_by(|a, b| a < b), "{symbol}: duplicate or out-of-order IDs");
            let range = ids[0]..=ids[ids.len() - 1];
            let truth =
                self.market.trades.iter().filter(|t| t.symbol == **symbol && range.contains(&t.last_id));
            let lost: u64 = truth
                .filter(|t| ids.binary_search(&t.last_id).is_err())
                .map(|t| t.last_id - t.first_id + 1)
                .sum();
            let trade_gaps = self
                .gaps
                .iter()
                .filter(|(gap, _)| gap.stream.channel == Channel::Trades && gap.stream.symbol == **symbol);
            let reported: u64 = trade_gaps.filter_map(|(gap, _)| gap.missing).sum();
            assert_eq!(lost, reported, "{symbol}: missing trades do not match the gap records");
            lost_in_total += lost;
        }
        lost_in_total
    }

    fn causes(&self) -> Vec<GapCause> {
        let mut causes: Vec<_> = self.gaps.iter().map(|(_, why)| why.cause).collect();
        causes.sort();
        causes.dedup();
        causes
    }
}

#[test]
fn a_clean_hour_has_every_trade_and_no_gaps() {
    for venue in Venue::ALL {
        let got = collect(venue, 60, vec![]);
        assert_eq!(got.gaps, [], "{venue}");
        assert_eq!(got.assert_every_lost_trade_is_accounted_for(), 0);
        assert!(
            got.trades.len() + 3 >= got.market.trades.len(),
            "only the first few may be missed while connecting"
        );
    }
}

/// Minutes pass without a message. That is a quiet market, not a dead connection.
#[test]
fn a_quiet_market_does_not_cost_the_connection() {
    for venue in Venue::ALL {
        let mut specs = default_symbols();
        specs.iter_mut().for_each(|s| (s.trade_gap_ms, s.quote_gap_ms) = (80_000, 70_000));
        let got = collect_symbols(venue, &specs, 120, vec![]);
        assert!(got.trades.len() > 100);
        assert_eq!((got.gaps, got.unparsed), (vec![], vec![]), "{venue}");
    }
}

#[test]
fn every_kind_of_loss_is_counted_exactly() {
    for venue in Venue::ALL {
        let symbol = streams(venue)[0].symbol.clone();
        let got = collect(
            venue,
            60,
            vec![
                Fault::Outage { from: minutes(10), to: minutes(12) },
                Fault::DropTrades { symbol, from: minutes(20), to: minutes(21) },
                Fault::Freeze { from: minutes(30), to: minutes(40) },
            ],
        );
        assert!(
            got.assert_every_lost_trade_is_accounted_for() > 50,
            "{venue}: the faults must actually cause data loss"
        );
        assert_eq!(got.causes(), [GapCause::Disconnected, GapCause::SequenceJump], "{venue}");
        // Silence is detected within 10 seconds, so the 10 minutes are not lost entirely.
        let longest = got
            .gaps
            .iter()
            .filter(|(g, _)| g.stream == streams(venue)[0])
            .map(|(g, _)| g.to.since(g.from))
            .max();
        assert!(longest.unwrap() < 200 * time::NS_PER_S, "{venue}");
    }
}

#[test]
fn trades_sent_again_after_a_reconnect_are_kept_once() {
    for venue in Venue::ALL {
        let faults = vec![
            Fault::Outage { from: minutes(10), to: minutes(11) },
            Fault::Resend { after: minutes(10), count: 50 },
        ];
        let got = collect(venue, 20, faults);
        assert_eq!(got.replayed, 50, "{venue}");
        got.assert_every_lost_trade_is_accounted_for();
    }
}

/// When these signals were journaled, in seconds since the start.
fn seconds_of(entries: &[JournalEntry], wanted: impl Fn(&SignalKind) -> bool) -> Vec<i64> {
    let signals = entries.iter().filter_map(|e| match e {
        JournalEntry::Signal(s) if wanted(&s.kind) => Some(s.ts_recv.since(start()) / time::NS_PER_S),
        _ => None,
    });
    signals.collect()
}

/// Someone asks for a new connection again and again from minute 5 to minute 15, no matter what happens.
#[test]
fn a_kicked_line_reconnects_with_backoff() {
    let (venue, end) = (Venue::Okx, minutes(20));
    let market = Market::generate(42, venue, &default_symbols(), start(), end);
    let clock = SimClock::starting_at(start());
    let mut exchange = SimExchange::new(market, clock.clone(), vec![]);
    let mut session = Session::new(codec_for(venue), streams(venue), SessionConfig::default());
    let mut entries = vec![];
    let record = |entry| {
        entries.push(entry);
        Ok::<_, Infallible>(())
    };
    let kicked = || (minutes(5)..minutes(15)).contains(&clock.now());
    let stop = || clock.now() >= end;
    let hooks = Hooks { kicked: &kicked, ..Hooks::alone(&stop) };
    let Ok(()) = run(&mut session, &clock, &mut exchange, record, &hooks);

    let lost = seconds_of(&entries, |kind| matches!(kind, SignalKind::Disconnected { .. }));
    let connected = seconds_of(&entries, |kind| matches!(kind, SignalKind::Connected { .. }));
    assert_eq!(lost[0], 300);
    assert_eq!(connected[1], 300, "the first time it hardly waits");
    assert_eq!(connected.len(), lost.len() + 1, "a kick between two connections changes nothing");
    assert!((20..100).contains(&lost.len()), "{} connections in 10 minutes", lost.len());
    assert!(lost.is_sorted() && *lost.last().unwrap() < 900);
    let last = entries.iter().rfind(|e| matches!(e, JournalEntry::Frame(_))).unwrap();
    assert!(last.ts_recv() > minutes(19), "it receives again afterwards");
}

/// One of two connections for the same streams. Each has its own clock.
struct Line {
    session: Session,
    clock: SimClock,
    exchange: SimExchange,
    entries: Vec<JournalEntry>,
    up_since: Option<TsNs>,
}

impl Line {
    fn new(market: &Market, renew: Renew, faults: Vec<Fault>) -> Self {
        let clock = SimClock::starting_at(start());
        let config = SessionConfig { renew: Some(renew), ..Default::default() };
        Line {
            session: Session::new(codec_for(market.venue), streams(market.venue), config),
            exchange: SimExchange::new(market.clone(), clock.clone(), faults),
            clock,
            entries: vec![],
            up_since: None,
        }
    }

    fn step(&mut self, peer: &Line) {
        let record = |entry: JournalEntry| {
            if let JournalEntry::Signal(Signal { kind, ts_recv }) = &entry {
                match kind {
                    SignalKind::Connected { .. } => self.up_since = Some(*ts_recv),
                    SignalKind::Disconnected { .. } => self.up_since = None,
                    _ => {}
                }
            }
            self.entries.push(entry);
            Ok::<_, Infallible>(())
        };
        let clock = &self.clock;
        let peer_up = || peer.up_since.is_some_and(|since| clock.now() > since.plus_s(1));
        let hooks = Hooks { peer_up: &peer_up, ..Hooks::alone(&|| false) };
        let Ok(()) = step_once(&mut self.session, clock, &mut self.exchange, record, &hooks);
    }

    fn renewed(&self) -> Vec<i64> {
        seconds_of(
            &self.entries,
            |kind| matches!(kind, SignalKind::Disconnected { reason, .. } if reason.starts_with("renewed")),
        )
    }
}

fn messages(entries: &[JournalEntry]) -> BTreeSet<&[u8]> {
    let frames = entries.iter().filter_map(|e| match e {
        JournalEntry::Frame(frame) => Some(frame.payload.as_slice()),
        JournalEntry::Signal(_) => None,
    });
    frames.collect()
}

/// The first line is due at minute 6, while the second one is down.
#[test]
fn two_lines_that_renew_in_turn_miss_nothing_together() {
    let (venue, end) = (Venue::BinanceUsdm, minutes(18));
    let spec = SymbolSpec { trade_gap_ms: 20, quote_gap_ms: 20, ..default_symbols().remove(0) };
    let market = Market::generate(42, venue, std::slice::from_ref(&spec), start(), end);
    let outage = Fault::Outage { from: minutes(5), to: minutes(6).plus_s(30) };
    let renew = |offset| Renew { every_ns: 6 * time::NS_PER_MINUTE, offset_ns: offset * time::NS_PER_MINUTE };
    let mut a = Line::new(&market, renew(0), vec![]);
    let mut b = Line::new(&market, renew(3), vec![outage]);
    while a.clock.now().min(b.clock.now()) < end {
        // The one that is behind.
        if a.clock.now() <= b.clock.now() { a.step(&b) } else { b.step(&a) }
    }
    let [waited, on_time] = a.renewed()[..] else { panic!("{:?}", a.renewed()) };
    assert!((391..425).contains(&waited), "{waited}: once the other line has been back for a second");
    assert_eq!((on_time, b.renewed()), (720, vec![180, 540, 900]));

    let clean = collect_symbols(venue, &[spec], 18, vec![]);
    let (all, from_a, from_b) = (messages(&clean.entries), messages(&a.entries), messages(&b.entries));
    assert!(all.difference(&from_a).count() > 0 && all.difference(&from_b).count() > 0);
    assert_eq!(all.iter().filter(|m| !from_a.contains(*m) && !from_b.contains(*m)).count(), 0);
}

#[test]
fn an_unknown_message_is_reported_and_costs_nothing_else() {
    let faults = vec![Fault::UnknownMessage { at: minutes(5) }];
    let (with, without) = (collect(Venue::BinanceUsdm, 10, faults), collect(Venue::BinanceUsdm, 10, vec![]));
    assert_eq!(with.unparsed, ["unknown message kind 'venueNotice'"]);
    assert_eq!(with.trades, without.trades);
    let kept = with
        .entries
        .iter()
        .any(|e| matches!(e, JournalEntry::Frame(f) if f.payload.starts_with(br#"{"e":"venueNotice""#)));
    assert!(kept, "raw messages that cannot be parsed stay in the journal");
}

/// Records read back from the journal equal the records made while receiving.
#[test]
fn records_rebuilt_from_disk_equal_the_live_ones() {
    let live = collect(Venue::Okx, 30, vec![Fault::Outage { from: minutes(7), to: minutes(8) }]);
    let root = tempfile::tempdir().unwrap();
    let config = JournalConfig { chunk_bytes: 4 << 10, segment_bytes: 64 << 10, ..Default::default() };
    let writer = JournalWriter::new(root.path(), "okx_ws", config);
    let mut thread = JournalThread::spawn(writer, 8, Duration::MAX).unwrap();
    for entry in &live.entries {
        thread.push(entry.clone()).unwrap();
    }
    thread.finish().unwrap();
    let segments = DayFiles::new(root.path(), "okx_ws", start().day()).segments().unwrap();
    assert!(segments.len() > 1);
    let entries = segments.iter().flat_map(|p| SegmentReader::open(p).unwrap().map(Result::unwrap)).collect();
    let rebuilt = normalize(Venue::Okx, entries, live.market.clone());
    assert_eq!((rebuilt.trades, rebuilt.gaps), (live.trades, live.gaps));
}

/// The last message before a quiet hour must not wait in memory for the next one.
#[test]
fn a_message_reaches_the_disk_even_if_no_other_follows() {
    let root = tempfile::tempdir().unwrap();
    let writer = JournalWriter::new(root.path(), "okx_ws", JournalConfig::default());
    let mut thread = JournalThread::spawn(writer, 8, Duration::from_millis(50)).unwrap();
    let origin = Origin::Ws { conn: 1, seq: 1 };
    let frame = RawFrame { ts_recv: start(), origin, payload: b"last".to_vec() };
    thread.push(JournalEntry::Frame(frame)).unwrap();
    let files = DayFiles::new(root.path(), "okx_ws", start().day());
    let on_disk = || files.segments().unwrap().iter().any(|p| SegmentReader::open(p).unwrap().count() == 1);
    let started = std::time::Instant::now();
    while !on_disk() {
        assert!(started.elapsed() < Duration::from_secs(10), "still in memory");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn budget(official_limit: Option<u32>) -> SharedBudget {
    SharedBudget::new(BudgetConfig { official_limit, window_ns: time::NS_PER_MINUTE })
}

/// Fetches the bars of one day. Returns the result and the seconds it took.
fn fetch(faults: Vec<Fault>, limit: Option<u32>) -> (Result<FetchReport, FetchError<Infallible>>, i64) {
    let venue = Venue::BinanceUsdm;
    let end = minutes(24 * 60);
    let market = Market::generate(1, venue, &default_symbols()[1..2], start(), end);
    let clock = SimClock::starting_at(end);
    let mut exchange = SimExchange::new(market, clock.clone(), faults);
    let mut fetcher = Fetcher { http: &mut exchange, clock: &clock, budget: &budget(limit) };
    let symbol = default_symbols()[1].symbol.clone();
    let result = fetcher.official_bars(codec_for(venue), &symbol, (start(), end), |_| Ok(()));
    (result, clock.now().since(end) / time::NS_PER_S)
}

#[test]
fn bar_fetching_obeys_the_exchange() {
    let answered = |answered, given_up, throttled| {
        Ok(FetchReport { answered, given_up, throttled, ..Default::default() })
    };
    let failed = |answered, given_up, throttled, why: &str| {
        let last_failure = Some(why.into());
        Ok(FetchReport { answered, given_up, throttled, last_failure, ..Default::default() })
    };
    assert_eq!(fetch(vec![], Some(2_400)), (answered(2, 0, 0), 0));
    let (result, waited_s) = fetch(vec![], Some(5));
    assert_eq!(result, answered(2, 0, 0));
    assert_eq!(waited_s, 60, "if a window fits one request, the next one waits for the next window");

    let throttle = |status, times| vec![Fault::HttpStatus { status, retry_after_s: Some(120), times }];
    let (result, waited_s) = fetch(throttle(429, 1), Some(2_400));
    assert_eq!((result, waited_s), (failed(2, 0, 1, "HTTP 429 slow down"), 120));
    let (result, waited_s) = fetch(throttle(403, 1), Some(2_400));
    assert_eq!((result, waited_s), (failed(2, 0, 1, "HTTP 403 slow down"), 120));
    let (result, waited_s) = fetch(throttle(418, 1), Some(2_400));
    assert!(matches!(result, Err(FetchError::Banned { .. })) && waited_s == 0, "a ban stops at once");
    assert_eq!(
        fetch(throttle(500, 99), Some(2_400)).0,
        failed(0, 1, 0, "HTTP 500 slow down"),
        "the other requests are not made while the exchange does not answer"
    );
    let (result, waited_s) = fetch(throttle(400, 1), Some(2_400));
    let result = result.unwrap();
    assert_eq!((result.answered, result.given_up, waited_s), (1, 0, 0), "a refusal is not retried");
    assert!(result.rejected.values().eq(["HTTP 400 slow down"]), "{:?}", result.rejected);
    assert_eq!(fetch(throttle(408, 1), Some(2_400)).0, failed(2, 0, 0, "HTTP 408 slow down"));
    assert_eq!(fetch(vec![], None).0, Err(FetchError::NotAllowed(Permit::Unverified)));
}
