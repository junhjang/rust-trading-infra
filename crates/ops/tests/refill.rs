//! Missing trades are requested again while the collector runs, and the daily job gets the rest.

#![allow(clippy::unwrap_used, clippy::single_range_in_vec_init)]

use std::collections::VecDeque;
use std::fs;
use std::ops::Range;
use tp_collector::*;
use tp_journal::{DayFiles, JournalConfig, JournalWriter};
use tp_ops::*;
use tp_schema::*;
use tp_store::*;
use tp_synth::SimClock;

type Answer = Result<HttpResponse, String>;

fn day(n: i32) -> UtcDay {
    UtcDay(20_458 + n)
}

/// The ID of the first trade of day 1.
const MIDNIGHT: u64 = 86_400;

/// There is one trade per second. Its ID is the number of seconds since day 0 began.
fn when(id: u64) -> TsNs {
    day(0).start().plus_s(id as i64)
}

/// When a trade reaches the collector.
fn received(id: u64) -> TsNs {
    when(id).plus_ms(5)
}

fn stream(venue: Venue) -> StreamKey {
    let symbol = if venue == Venue::Okx { "BTC-USDT-SWAP" } else { "BTCUSDT" };
    StreamKey::new(venue, Channel::Trades, symbol)
}

/// The collector misses these trades and receives the next one.
fn gap(venue: Venue, ids: Range<u64>) -> Gap {
    Gap {
        stream: stream(venue),
        from: received(ids.start - 1),
        to: received(ids.end),
        missing: Some(ids.end - ids.start),
        first_missing: Some(ids.start),
    }
}

/// One coin at a price of 100, as in the stream and in the trade history.
fn trade(venue: Venue, id: u64) -> String {
    let (symbol, ms) = (stream(venue).symbol, when(id).ms());
    match venue {
        Venue::BinanceUsdm => format!(
            r#"{{"e":"aggTrade","E":{ms},"s":"{symbol}","a":{id},"p":"100","q":"1","f":{id},"l":{id},"T":{ms},"m":false}}"#
        ),
        Venue::Okx => format!(
            r#"{{"instId":"{symbol}","tradeId":"{id}","px":"100","sz":"1","side":"buy","ts":"{ms}"}}"#
        ),
    }
}

const SIZE: &str = r#"{"code":"0","msg":"","data":[{"instId":"BTC-USDT-SWAP","ctType":"linear","ctVal":"1","ctMult":"1","tickSz":"1","lotSz":"1","state":"live"}]}"#;

fn reply(status: u16, retry_after_s: Option<u32>, body: impl Into<String>) -> Answer {
    Ok(HttpResponse { status, retry_after_s, body: body.into().into_bytes(), used_weight: None })
}

/// Answers after 30 ms.
struct Exchange {
    venue: Venue,
    clock: SimClock,
    /// How long after a trade the history has it.
    behind_ms: i64,
    /// A trade that the history does not have.
    lacks: Option<u64>,
    /// Answers to the next requests for trades, instead of the right ones.
    faults: VecDeque<Answer>,
    /// The IDs that were requested.
    asked: Vec<Range<u64>>,
    /// How often the contract size was requested.
    sizes: u32,
    /// The documented limit and its window.
    limit: BudgetConfig,
    /// Time and weight of each request.
    seen: Vec<(TsNs, u32)>,
}

impl Http for Exchange {
    fn get(&mut self, path: &str) -> Answer {
        let okx = self.venue == Venue::Okx;
        self.clock.advance_to(self.clock.now().plus_ms(30));
        let now = self.clock.now();
        let trades = path.contains("aggTrades") || path.contains("history-trades");
        let cost = match self.venue {
            Venue::Okx => 1,
            Venue::BinanceUsdm if trades => 20,
            Venue::BinanceUsdm => 5,
        };
        self.seen.push((now, cost));
        // OKX does not report usage in headers.
        let window = |ts: TsNs| ts.0 / self.limit.window_ns;
        let used = || self.seen.iter().rev().take_while(|(ts, _)| window(*ts) == window(now));
        let used_weight = (!okx).then(|| used().map(|(_, cost)| cost).sum());
        let body = if trades {
            let number = |name| {
                let mut pairs = path.split(['?', '&']).filter_map(|p| p.split_once('='));
                pairs.find(|(key, _)| *key == name).unwrap().1.parse::<u64>().unwrap()
            };
            let limit = number("limit");
            let from = if okx { number("after") - limit } else { number("fromId") };
            self.asked.push(from..from + limit);
            if let Some(fault) = self.faults.pop_front() {
                return fault;
            }
            let there = |id: &u64| when(*id).plus_ms(self.behind_ms) <= now && self.lacks != Some(*id);
            let row = |id| trade(self.venue, id);
            // OKX sends the last trades before an ID, the newest first.
            let rows: Vec<_> = if okx {
                (1..from + limit).rev().filter(there).take(limit as usize).map(row).collect()
            } else {
                (from..from + limit).filter(there).map(row).collect()
            };
            rows.join(",")
        } else if path.contains("instruments") {
            self.sizes += 1;
            return reply(200, None, SIZE);
        } else {
            // Official bars are not needed here.
            String::new()
        };
        let body =
            if okx { format!(r#"{{"code":"0","msg":"","data":[{body}]}}"#) } else { format!("[{body}]") };
        Ok(HttpResponse { status: 200, used_weight, retry_after_s: None, body: body.into_bytes() })
    }
}

/// While the daily job waits for an answer, a refill makes a request too.
struct Both<'a> {
    exchange: &'a mut Exchange,
    refill: &'a mut Refill,
    budget: &'a SharedBudget,
}

impl Http for Both<'_> {
    fn get(&mut self, path: &str) -> Answer {
        let clock = self.exchange.clock.clone();
        self.refill.step(&mut Fetcher { http: self.exchange, clock: &clock, budget: self.budget });
        self.exchange.get(path)
    }
}

struct Bench {
    root: tempfile::TempDir,
    venue: Venue,
    clock: SimClock,
    exchange: Exchange,
    refill: Refill,
    /// The refill and the daily job share it.
    budget: SharedBudget,
}

impl Bench {
    fn new(venue: Venue, now: TsNs) -> Bench {
        let (limit, window_ns) = match venue {
            Venue::BinanceUsdm => (2_400, time::NS_PER_MINUTE),
            Venue::Okx => (20, 2 * time::NS_PER_S),
        };
        let limit = BudgetConfig { official_limit: Some(limit), window_ns };
        let (root, clock) = (tempfile::tempdir().unwrap(), SimClock::starting_at(now));
        let exchange = Exchange {
            venue,
            clock: clock.clone(),
            behind_ms: 0,
            lacks: None,
            faults: VecDeque::new(),
            asked: Vec::new(),
            sizes: 0,
            limit,
            seen: Vec::new(),
        };
        let refill = Refill::new(&root.path().join("journal"), venue);
        Bench { root, venue, clock, exchange, refill, budget: SharedBudget::new(limit) }
    }

    fn step(&mut self) -> Option<Refilled> {
        let budget = &self.budget;
        self.refill.step(&mut Fetcher { http: &mut self.exchange, clock: &self.clock, budget })
    }

    /// Takes steps until something came of a gap, like a thread that gets no new ones.
    fn wait(&mut self) -> Refilled {
        loop {
            self.clock.sleep_until(self.refill.next_at().unwrap());
            if let Some(done) = self.step() {
                return done;
            }
        }
    }

    /// What the collector received. Seals every day.
    fn collect(&self, ids: impl Iterator<Item = u64>) {
        let (journal, streams) = (self.root.path().join("journal"), vec![stream(self.venue)]);
        let mut ids = ids.peekable();
        let start = when(*ids.peek().unwrap());
        let mut writer =
            JournalWriter::new(&journal, &format!("{}_ws", self.venue), JournalConfig::default());
        let mut write = |entry| writer.append(&entry).unwrap();
        let frame = |ts_recv, origin, payload: String| {
            JournalEntry::Frame(RawFrame { ts_recv, origin, payload: payload.into_bytes() })
        };
        if self.venue == Venue::Okx {
            let request = "/api/v5/public/instruments?instType=SWAP&instId=BTC-USDT-SWAP".into();
            write(frame(start, Origin::Rest { request }, SIZE.into()));
        }
        for kind in [SignalKind::ProcessStart { streams }, SignalKind::Connected { conn: 1 }] {
            write(JournalEntry::Signal(Signal { ts_recv: start, kind }));
        }
        for id in ids {
            let row = trade(self.venue, id);
            let message = match self.venue {
                Venue::BinanceUsdm => row,
                Venue::Okx => {
                    format!(r#"{{"arg":{{"channel":"trades","instId":"BTC-USDT-SWAP"}},"data":[{row}]}}"#)
                }
            };
            write(frame(received(id), Origin::Ws { conn: 1, seq: 0 }, message));
        }
        writer.seal_day().unwrap();
    }

    /// Runs the daily job after the day is over. `refilling` goes on with the refill at the same time.
    fn finish_with(&mut self, n: i32, refilling: bool) -> DayStatus {
        self.clock.advance_to(day(n).end().plus_s(60));
        let (journal, store) = (self.root.path().join("journal"), self.root.path().join("store"));
        let job = DailyJob {
            journal_root: &journal,
            store_root: &store,
            venue: self.venue,
            endpoints: &[&format!("{}_ws", self.venue)],
            bars_endpoint: &format!("{}_bars", self.venue),
            backfill_endpoint: &format!("{}_backfill", self.venue),
            instruments_endpoint: &format!("{}_instruments", self.venue),
            symbols: &[stream(self.venue).symbol],
            quiet_ns: 35 * time::NS_PER_S,
            replica: None,
            raw_days: None,
        };
        let budget = &self.budget;
        let mut both = Both { exchange: &mut self.exchange, refill: &mut self.refill, budget };
        let http: &mut dyn Http = if refilling { &mut both } else { both.exchange };
        let mut fetcher = Fetcher { http, clock: &self.clock, budget };
        job.finish(day(n), Some(&mut fetcher)).unwrap().status
    }

    /// Returns how many trades were missing and how many of them were recovered.
    fn finish(&mut self, n: i32) -> (u64, u64) {
        let status = self.finish_with(n, false);
        assert!(status.unusable.is_empty(), "{:?}", status.unusable);
        (status.missing_trades, status.backfilled_trades)
    }

    /// The IDs that were requested since the last call.
    fn asked(&mut self) -> Vec<Range<u64>> {
        std::mem::take(&mut self.exchange.asked)
    }

    fn catalog(&self) -> Catalog {
        Catalog::new(self.root.path().join("store"))
    }
}

fn without(ids: Range<u64>, missing: Range<u64>) -> impl Iterator<Item = u64> {
    ids.filter(move |id| !missing.contains(id))
}

#[test]
fn a_hole_on_both_lines_is_requested_at_once() {
    for venue in Venue::ALL {
        let okx = venue == Venue::Okx;
        let mut bench = Bench::new(venue, received(13));
        let quotes = Gap { missing: None, first_missing: None, ..gap(venue, 10..13) };
        bench.refill.add(quotes);
        assert_eq!((bench.refill.missing(), bench.refill.next_at()), (0, None));

        bench.refill.add(gap(venue, 10..13));
        assert_eq!((bench.refill.missing(), bench.refill.next_at()), (3, Some(received(13))));
        // OKX is asked for the contract size first.
        let took_ns = if okx { 60 } else { 30 } * time::NS_PER_MS;
        let complete = Refilled { gap: gap(venue, 10..13), left: vec![], took_ns, failure: None };
        assert_eq!(bench.step(), Some(complete));
        assert_eq!((bench.refill.missing(), bench.refill.next_at()), (0, None));
        assert_eq!((bench.asked(), bench.exchange.sizes), (vec![10..13], u32::from(okx)));

        bench.collect(without(1..20, 10..13));
        assert_eq!(bench.finish(0), (3, 3));
        assert_eq!((bench.asked(), bench.exchange.sizes), (vec![], u32::from(okx)), "nothing is left to ask");
        let stored = bench.catalog().rows::<Backfilled>(venue, day(0), &stream(venue).symbol).unwrap();
        let stored: Vec<_> = stored.map(|row| row.unwrap().0).map(|t| (t.trade_id, t.ts_recv)).collect();
        assert_eq!(stored, [10, 11, 12].map(|id| (id, received(13).plus_ns(took_ns))));
    }
}

/// The history lacks trade 11 until the day is over.
#[test]
fn an_incomplete_answer_is_asked_again_and_then_left_to_the_daily_job() {
    for venue in Venue::ALL {
        let mut bench = Bench::new(venue, received(13));
        bench.exchange.lacks = Some(11);
        bench.refill.add(gap(venue, 10..13));
        let done = bench.wait();
        assert_eq!((done.left, done.failure), (vec![11..12], None));
        assert_eq!(done.took_ns / time::NS_PER_S, 1 + 2 + 4 + 8 + 16);
        assert_eq!(bench.refill.next_at(), None);
        assert_eq!(bench.asked(), [vec![10..13], vec![11..12; 5]].concat());

        bench.exchange.lacks = None;
        bench.collect(without(1..20, 10..13));
        assert_eq!(bench.finish(0), (3, 3));
        assert_eq!(bench.asked(), [11..12]);
    }
}

#[test]
fn a_history_that_is_behind_the_stream_is_asked_again_for_the_end() {
    for venue in Venue::ALL {
        let mut bench = Bench::new(venue, received(13));
        bench.exchange.behind_ms = 2_000;
        bench.refill.add(gap(venue, 10..13));
        let done = bench.wait();
        assert_eq!((done.left, done.took_ns / time::NS_PER_S), (vec![], 1));
        assert_eq!(bench.asked(), [10..13, 12..13]);
    }
}

#[test]
fn the_daily_job_asks_only_for_what_is_still_missing() {
    for venue in Venue::ALL {
        let mut bench = Bench::new(venue, received(13));
        bench.refill.add(gap(venue, 10..13));
        assert_eq!(bench.wait().left, []);
        // Nothing requested these while the collector ran.
        bench.collect(without(1..30, 10..13).filter(|id| !(20..25).contains(id)));
        bench.asked();
        assert_eq!(bench.finish(0), (8, 8));
        assert_eq!(bench.asked(), [20..25]);
        let manifest = bench.catalog().manifest(Dataset::Backfill, venue, day(0)).unwrap().unwrap();
        let journals: Vec<_> = manifest.inputs.iter().map(|input| input.endpoint.clone()).collect();
        assert_eq!(journals, [format!("{venue}_refill"), format!("{venue}_backfill")]);

        assert_eq!(bench.finish(0), (8, 8));
        assert_eq!(bench.asked(), [], "what was answered is not requested again");
        assert_eq!(bench.catalog().manifest(Dataset::Backfill, venue, day(0)).unwrap(), Some(manifest));
    }
}

/// The process is killed while it writes the second of three responses.
#[test]
fn a_refill_that_was_cut_off_is_finished_by_the_daily_job() {
    let venue = Venue::BinanceUsdm;
    let mut bench = Bench::new(venue, received(2_510));
    bench.refill.add(gap(venue, 10..2_510));
    assert_eq!((bench.step(), bench.step()), (None, None));
    let journal = bench.root.path().join("journal");
    bench.refill = Refill::new(&journal, venue);
    let written = DayFiles::new(&journal, &refill_endpoint(venue), day(0)).segments().unwrap().remove(0);
    let bytes = fs::read(&written).unwrap();
    fs::write(&written, &bytes[..bytes.len() - 10]).unwrap();

    bench.collect(without(1..2_520, 10..2_510));
    bench.asked();
    assert_eq!(bench.finish(0), (2_500, 2_500));
    assert_eq!(bench.asked(), [1_010..2_010, 2_010..2_510]);
}

#[test]
fn a_new_gap_does_not_wait_for_an_older_one() {
    let venue = Venue::BinanceUsdm;
    let mut bench = Bench::new(venue, received(13));
    // The older one waits for its next try.
    bench.exchange.lacks = Some(11);
    bench.refill.add(gap(venue, 10..13));
    let new = gap(venue, 15..16);
    while bench.refill.next_at().unwrap() < new.to {
        bench.clock.sleep_until(bench.refill.next_at().unwrap());
        assert_eq!(bench.step(), None);
    }
    bench.clock.advance_to(new.to);
    assert_eq!(bench.step(), None);
    bench.asked();
    bench.refill.add(new.clone());
    let done = bench.step().unwrap();
    assert_eq!((done.gap, done.took_ns), (new, 30 * time::NS_PER_MS));
    assert_eq!((bench.asked(), bench.refill.missing()), (vec![15..16], 1));

    // The older one is so long that it needs many requests.
    let mut bench = Bench::new(venue, received(4_010));
    bench.refill.add(gap(venue, 10..4_010));
    assert_eq!((bench.step(), bench.refill.missing()), (None, 3_000));
    let new = gap(venue, 4_011..4_012);
    bench.clock.advance_to(new.to);
    bench.refill.add(new.clone());
    let done = [bench.wait(), bench.wait()];
    assert_eq!([&done[0].gap, &done[1].gap], [&new, &gap(venue, 10..4_010)]);
    assert!(done.iter().all(|d| d.left.is_empty()));
    let asked = [10..1_010, 1_010..2_010, 4_011..4_012, 2_010..3_010, 3_010..4_010];
    assert_eq!(bench.asked(), asked);
}

#[test]
fn whatever_the_exchange_answers_first_the_trades_come_later() {
    let refused = r#"{"code":"50026","msg":"System error","data":[]}"#;
    let faults = [
        ("too many requests", vec![reply(429, Some(7), "slow down")], 7),
        ("banned", vec![reply(418, Some(120), "banned")], 120),
        // Four attempts with a second in between, and then a pause of one second.
        ("server error", vec![reply(503, None, "down"); 4], 5),
        ("no response", vec![Err("timed out".into())], 1),
        ("refused", vec![reply(400, None, "bad request")], 1),
        ("not readable", vec![reply(200, None, refused)], 1),
    ];
    for venue in Venue::ALL {
        for (what, faults, seconds) in &faults {
            let mut bench = Bench::new(venue, received(13));
            bench.exchange.faults.extend(faults.clone());
            bench.refill.add(gap(venue, 10..13));
            let done = bench.wait();
            assert_eq!((done.left, done.failure), (vec![], None), "{venue}: {what}");
            assert_eq!(done.took_ns / time::NS_PER_S, *seconds, "{venue}: {what}");
            bench.collect(without(1..20, 10..13));
            bench.asked();
            assert_eq!((bench.finish(0), bench.asked()), ((3, 3), vec![]), "{venue}: {what}");
        }
    }
}

#[test]
fn a_refill_that_fails_says_why_and_the_daily_job_does_it() {
    for venue in Venue::ALL {
        let mut bench = Bench::new(venue, received(13));
        bench.exchange.faults.extend(vec![reply(400, None, "bad request"); 6]);
        bench.refill.add(gap(venue, 10..13));
        let done = bench.wait();
        assert_eq!((done.left, done.failure), (vec![10..13], Some("HTTP 400 bad request".into())));
        bench.collect(without(1..20, 10..13));
        bench.asked();
        assert_eq!((bench.finish(0), bench.asked()), ((3, 3), vec![10..13]));
    }
}

/// Binance has the trades of the last 48 hours, and OKX those of the last three months.
#[test]
fn trades_that_are_too_old_are_not_requested() {
    for (venue, kept_days) in [(Venue::BinanceUsdm, 2), (Venue::Okx, 89)] {
        let mut bench = Bench::new(venue, received(13).plus_ns(kept_days * time::NS_PER_DAY));
        bench.refill.add(gap(venue, 10..13));
        let done = bench.step().unwrap();
        assert_eq!((done.left, bench.asked()), (vec![10..13], vec![]));
        assert_eq!(done.failure.unwrap(), "the exchange does not keep trades for that long");
    }
}

/// The first gap ends just before midnight, and the history lacks one of its trades until midnight. The second
/// one is across midnight.
/// The trade before the missing ones is older than what the exchange keeps, but they are new.
#[test]
fn trades_missed_in_a_symbol_that_trades_rarely_are_requested() {
    let mut bench = Bench::new(Venue::BinanceUsdm, received(13));
    let last = received(9).plus_ns(-3 * time::NS_PER_DAY);
    bench.refill.add(Gap { from: last, ..gap(Venue::BinanceUsdm, 10..13) });
    let done = bench.wait();
    assert_eq!((done.left, done.failure), (vec![], None));
}

#[test]
fn trades_missed_around_midnight_complete_both_days() {
    for venue in Venue::ALL {
        let (before, across) = (MIDNIGHT - 6..MIDNIGHT - 2, MIDNIGHT - 1..MIDNIGHT + 5);
        let mut bench = Bench::new(venue, received(before.end));
        bench.exchange.lacks = Some(before.start);
        bench.refill.add(gap(venue, before.clone()));
        while bench.refill.next_at().unwrap() < day(1).start() {
            bench.clock.sleep_until(bench.refill.next_at().unwrap());
            assert_eq!(bench.step(), None);
        }
        bench.exchange.lacks = None;
        assert_eq!(bench.wait().left, []);
        assert_eq!(bench.clock.now().day(), day(1));
        bench.clock.advance_to(received(across.end));
        bench.refill.add(gap(venue, across.clone()));
        assert_eq!(bench.wait().left, []);
        let once_a_day = if venue == Venue::Okx { 2 } else { 0 };
        assert_eq!(bench.exchange.sizes, once_a_day);

        let ids = without(MIDNIGHT - 100..MIDNIGHT + 100, before);
        bench.collect(ids.filter(|id| !across.contains(id)));
        bench.asked();
        assert_eq!([0, 1].map(|n| bench.finish(n)), [(4, 4), (6, 6)]);
        assert_eq!(bench.asked(), []);
        for n in [0, 1] {
            let bars = bench.catalog().rows::<Bar>(venue, day(n), &stream(venue).symbol).unwrap();
            let coins: i64 = bars.map(|bar| bar.unwrap().volume.0 / Qty::ONE).sum();
            assert_eq!(coins, 100, "{venue} day {n}");
        }
    }
}

/// Both have a long gap. Each request of one is followed by one of the other.
#[test]
fn both_users_together_stay_under_the_documented_limit() {
    for venue in Venue::ALL {
        let mut bench = Bench::new(venue, received(170_000));
        bench.collect((1..10).chain(70_010..70_020));
        bench.refill.add(gap(venue, 90_000..160_000));
        let status = bench.finish_with(0, true);
        assert_eq!((status.missing_trades, status.backfilled_trades), (70_000, 70_000));
        while bench.refill.next_at().is_some() {
            bench.step();
        }
        assert_eq!(bench.refill.missing(), 0);
        let BudgetConfig { official_limit, window_ns } = bench.exchange.limit;
        let seen = &bench.exchange.seen;
        let from = |n: usize| {
            let end = seen[n].0.plus_ns(window_ns);
            seen[n..].iter().take_while(|(ts, _)| *ts < end).map(|(_, cost)| cost).sum::<u32>()
        };
        let most = (0..seen.len()).map(from).max();
        assert_eq!(most, official_limit, "{venue}: all of it is used in some window, and never more");
    }
}
