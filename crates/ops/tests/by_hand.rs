//! Days written message by message, for cases that the simulated exchange does not have: long outages, answers
//! that cannot be used, changes of the configuration.

#![allow(clippy::unwrap_used)]

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::path::PathBuf;
use tp_collector::*;
use tp_journal::{DayFiles, JournalConfig, JournalWriter};
use tp_ops::*;
use tp_quality::MinuteVerdict;
use tp_schema::*;
use tp_store::*;
use tp_synth::SimClock;

const A: &str = "AAA-USDT-SWAP";
const B: &str = "BBB-USDT-SWAP";
const BTC: &str = "BTCUSDT";

fn day(n: i32) -> UtcDay {
    UtcDay(20_458 + n)
}

fn at(n: i32, hour: i64, minute: i64) -> TsNs {
    day(n).start().plus_s(3_600 * hour + 60 * minute)
}

fn frame(ts_recv: TsNs, origin: Origin, payload: String) -> JournalEntry {
    JournalEntry::Frame(RawFrame { ts_recv, origin, payload: payload.into_bytes() })
}

fn message(ts: TsNs, payload: String) -> JournalEntry {
    frame(ts, Origin::Ws { conn: 1, seq: 0 }, payload)
}

fn signal(ts_recv: TsNs, kind: SignalKind) -> JournalEntry {
    JournalEntry::Signal(Signal { ts_recv, kind })
}

/// A process that starts and connects.
fn start(ts: TsNs, venue: Venue, streams: &[(Channel, &str)]) -> Vec<JournalEntry> {
    let streams = streams.iter().map(|(c, s)| StreamKey::new(venue, *c, *s)).collect();
    vec![signal(ts, SignalKind::ProcessStart { streams }), signal(ts, SignalKind::Connected { conn: 1 })]
}

/// One contract is one coin.
fn size(symbol: &str) -> String {
    format!(
        r#"{{"code":"0","msg":"","data":[{{"instId":"{symbol}","ctType":"linear","ctVal":"1","ctMult":"1","tickSz":"1","lotSz":"1","state":"live"}}]}}"#
    )
}

/// The same for a collector of trades from OKX, which asks for the contract sizes first.
fn start_okx(ts: TsNs, symbols: &[&str]) -> Vec<JournalEntry> {
    let request = |s: &&str| format!("/api/v5/public/instruments?instType=SWAP&instId={s}");
    let sizes = symbols.iter().map(|s| frame(ts, Origin::Rest { request: request(s) }, size(s)));
    let streams: Vec<_> = symbols.iter().map(|s| (Channel::Trades, *s)).collect();
    sizes.chain(start(ts, Venue::Okx, &streams)).collect()
}

/// One coin at a price of 1.
fn okx_row(symbol: &str, id: u64, ts: TsNs) -> String {
    let ms = ts.ms();
    format!(r#"{{"instId":"{symbol}","tradeId":"{id}","px":"1","sz":"1","side":"buy","ts":"{ms}"}}"#)
}

fn okx_trade(symbol: &str, id: u64, ts: TsNs) -> JournalEntry {
    let row = okx_row(symbol, id, ts);
    message(ts.plus_ms(5), format!(r#"{{"arg":{{"channel":"trades","instId":"{symbol}"}},"data":[{row}]}}"#))
}

/// `price` is the name of the price field.
fn binance_trade(id: u64, ts: TsNs, price: &str) -> JournalEntry {
    let ms = ts.ms();
    let text = format!(
        r#"{{"e":"aggTrade","E":{ms},"s":"{BTC}","a":{id},"{price}":"100","q":"1","f":1,"l":1,"T":{ms},"m":false}}"#
    );
    message(ts.plus_ms(5), text)
}

fn binance_quote(id: u64, ts: TsNs) -> JournalEntry {
    let ms = ts.ms();
    let text = format!(
        r#"{{"e":"bookTicker","u":{id},"E":{ms},"T":{ms},"s":"{BTC}","b":"99","B":"1","a":"101","A":"1"}}"#
    );
    message(ts.plus_ms(5), text)
}

type Answer = Result<HttpResponse, String>;

fn ok(body: impl Into<String>) -> Answer {
    reply(200, body)
}

fn reply(status: u16, body: impl Into<String>) -> Answer {
    Ok(HttpResponse { status, body: body.into().into_bytes(), ..Default::default() })
}

/// An exchange that answers as told.
struct Told<'a>(Box<dyn FnMut(&str) -> Answer + 'a>);

impl Http for Told<'_> {
    fn get(&mut self, path: &str) -> Answer {
        (self.0)(path)
    }
}

fn query<'a>(path: &'a str, name: &str) -> &'a str {
    let mut pairs = path.split(['?', '&']).filter_map(|p| p.split_once('='));
    pairs.find(|(key, _)| *key == name).unwrap().1
}

/// An OKX without official bars. `when` is the time of each past trade.
fn okx(path: &str, when: impl Fn(u64) -> TsNs) -> Answer {
    let symbol = query(path, "instId");
    if path.contains("instruments") {
        return ok(size(symbol));
    }
    let mut rows = Vec::new();
    if path.contains("history-trades") {
        let [after, limit] = ["after", "limit"].map(|name| query(path, name).parse::<u64>().unwrap());
        rows.extend((after - limit..after).rev().map(|id| okx_row(symbol, id, when(id))));
    }
    ok(format!(r#"{{"code":"0","msg":"","data":[{}]}}"#, rows.join(",")))
}

struct Bench {
    root: tempfile::TempDir,
    venue: Venue,
    endpoints: &'static [&'static str],
    clock: SimClock,
}

impl Bench {
    /// `now` is the time at which days are finished.
    fn new(venue: Venue, endpoints: &'static [&'static str], now: TsNs) -> Bench {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("replica")).unwrap();
        Bench { root, venue, endpoints, clock: SimClock::starting_at(now) }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn raw(&self, endpoint: &str, n: i32) -> PathBuf {
        DayFiles::new(&self.path("journal"), endpoint, day(n)).dir().to_path_buf()
    }

    /// One collector process. Seals every day.
    fn record(&self, endpoint: &str, entries: &[JournalEntry]) {
        let mut writer = JournalWriter::new(&self.path("journal"), endpoint, JournalConfig::default());
        entries.iter().for_each(|e| writer.append(e).unwrap());
        writer.seal_day().unwrap();
    }

    fn job<T>(&self, symbols: &[&str], work: impl FnOnce(DailyJob) -> T) -> T {
        let symbols: Vec<Symbol> = symbols.iter().map(|s| (*s).into()).collect();
        work(DailyJob {
            journal_root: &self.path("journal"),
            store_root: &self.path("store"),
            venue: self.venue,
            endpoints: self.endpoints,
            bars_endpoint: &format!("{}_bars", self.venue),
            backfill_endpoint: &format!("{}_backfill", self.venue),
            instruments_endpoint: &format!("{}_instruments", self.venue),
            symbols: &symbols,
            quiet_ns: 35 * time::NS_PER_S,
            replica: Some(&self.path("replica")),
            raw_days: Some(1),
        })
    }

    /// The same with an exchange.
    fn job_with<T>(
        &self,
        symbols: &[&str],
        answer: impl FnMut(&str) -> Answer,
        work: impl FnOnce(DailyJob, &mut Fetcher) -> T,
    ) -> T {
        let mut http = Told(Box::new(answer));
        let config = BudgetConfig { official_limit: Some(2_400), window_ns: time::NS_PER_MINUTE };
        let budget = SharedBudget::new(config);
        let mut fetcher = Fetcher { http: &mut http, clock: &self.clock, budget: &budget };
        self.job(symbols, |job| work(job, &mut fetcher))
    }

    fn finish(
        &self,
        n: i32,
        symbols: &[&str],
        answer: impl FnMut(&str) -> Answer,
    ) -> Result<DayStatus, JobError> {
        let finished = self.job_with(symbols, answer, |job, fetcher| job.finish(day(n), Some(fetcher)));
        finished.map(|finished| finished.status)
    }

    fn catalog(&self) -> Catalog {
        Catalog::new(self.path("store"))
    }

    fn count<R: Row>(&self, n: i32, symbol: &str) -> usize {
        self.catalog().rows::<R>(self.venue, day(n), &symbol.into()).unwrap().count()
    }

    /// The volume of all own bars of a day in coins.
    fn own_volume(&self, n: i32, symbol: &str) -> i64 {
        let bars = self.catalog().rows::<Bar>(self.venue, day(n), &symbol.into()).unwrap();
        bars.map(Result::unwrap).filter(|b| b.source == BarSource::Own).map(|b| b.volume.0 / Qty::ONE).sum()
    }
}

/// Of each symbol, the trades 1, 2 and 6 arrived. 3, 4 and 5 are missing.
fn okx_day_with_a_gap(symbols: &[&str]) -> Bench {
    let bench = Bench::new(Venue::Okx, &["okx_ws"], at(1, 0, 1));
    let mut entries = start_okx(at(0, 9, 0), symbols);
    for id in [1, 2, 6] {
        entries.extend(symbols.iter().map(|s| okx_trade(s, id, minute_of(id))));
    }
    bench.record("okx_ws", &entries);
    bench
}

/// When a trade of that day happened.
fn minute_of(id: u64) -> TsNs {
    at(0, 9, id as i64)
}

const REJECTED: &str = r#"{"code":"51001","msg":"Instrument ID does not exist","data":[]}"#;

/// Binance has two raw directories per day. A file named `HOLD` keeps only the one it is in.
#[test]
fn a_day_with_one_of_two_journals_on_hold_stays_as_it_is() {
    const MARKET: &str = "binance_usdm_market_ws";
    const PUBLIC: &str = "binance_usdm_public_ws";
    let bench = Bench::new(Venue::BinanceUsdm, &[MARKET, PUBLIC], at(9, 0, 1));
    let mut trades = start(at(0, 9, 0), Venue::BinanceUsdm, &[(Channel::Trades, BTC)]);
    trades.extend((1..=3).map(|id| binance_trade(id, minute_of(id), "p")));
    bench.record(MARKET, &trades);
    let mut quotes = start(at(0, 9, 0), Venue::BinanceUsdm, &[(Channel::Quotes, BTC)]);
    quotes.extend((1..=3).map(|id| binance_quote(id, minute_of(id))));
    bench.record(PUBLIC, &quotes);
    bench.job(&[BTC], |job| {
        job.finish(day(0), None).unwrap();
        std::fs::write(bench.raw(MARKET, 0).join("HOLD"), "").unwrap();
        let decisions = job.delete_old_raw(day(9)).unwrap();
        let deleted: Vec<_> = decisions.iter().filter(|(_, d)| d.keep.is_empty()).collect();
        assert_eq!(deleted.iter().map(|(endpoint, _)| endpoint.as_str()).collect::<Vec<_>>(), [PUBLIC]);
        assert_eq!(job.due().unwrap(), []);
        assert_eq!(job.finish(day(0), None).unwrap_err().step, "close");
    });
    assert_eq!(bench.count::<Arrived<Quote>>(0, BTC), 3);
}

/// One level of each side changes with every message.
fn binance_book(n: u64, ts: TsNs) -> JournalEntry {
    let (ms, first, last, before) = (ts.ms(), 10 * n + 1, 10 * n + 10, 10 * n);
    let text = format!(
        r#"{{"e":"depthUpdate","E":{ms},"T":{ms},"s":"{BTC}","U":{first},"u":{last},"pu":{before},"b":[["99","{n}"]],"a":[["101","{n}"]]}}"#
    );
    message(ts.plus_ms(5), text)
}

/// `depth` is set from noon of day 1 to noon of day 3. Every day has all trades and quotes.
#[test]
fn an_order_book_that_is_switched_on_and_off_does_not_make_a_day_look_incomplete() {
    const MARKET: &str = "binance_usdm_market_ws";
    const DEPTH: &str = "binance_usdm_depth_ws";
    let bench = Bench::new(Venue::BinanceUsdm, &[MARKET, DEPTH], at(6, 0, 1));
    let times = |from: TsNs, to: TsNs| {
        (0..to.since(from) / (30 * time::NS_PER_S)).map(move |n| (n, from.plus_s(30 * n)))
    };
    let mut market =
        start(at(0, 0, 0), Venue::BinanceUsdm, &[(Channel::Trades, BTC), (Channel::Quotes, BTC)]);
    for (n, ts) in times(at(0, 0, 0), at(6, 0, 0)) {
        market.extend([binance_trade(n as u64 + 1, ts, "p"), binance_quote(n as u64 + 1, ts)]);
    }
    bench.record(MARKET, &market);
    let (on, off) = (at(1, 12, 0), at(3, 12, 0));
    let mut depth = start(on, Venue::BinanceUsdm, &[(Channel::Depth, BTC)]);
    for (n, ts) in times(on, off) {
        depth.push(binance_book(n as u64, ts));
        if n == 0 {
            let request = format!("/fapi/v1/depth?symbol={BTC}&limit=1000");
            let book = r#"{"lastUpdateId":5,"E":1,"T":1,"bids":[["99","1"]],"asks":[["101","1"]]}"#;
            depth.push(frame(ts.plus_ms(9), Origin::Rest { request }, book.into()));
        }
    }
    depth.push(signal(off, SignalKind::ProcessStart { streams: vec![] }));
    bench.record(DEPTH, &depth);
    for n in 0..6 {
        let status = bench.job(&[BTC], |job| job.finish(day(n), None)).unwrap().status;
        let completeness = status.completeness.as_ref().unwrap();
        assert_eq!(completeness.part_of_day, [].into(), "day {n}");
        assert_eq!(completeness.silent, [].into(), "day {n}");
        assert_eq!(status.problems(), [""; 0], "day {n}");
        assert_eq!(bench.count::<LevelRow>(n, BTC) > 0, (1..=3).contains(&n), "day {n}");
    }
}

#[test]
fn trades_of_a_symbol_that_is_no_longer_configured_are_backfilled_too() {
    let bench = okx_day_with_a_gap(&[A, B]);
    let status = bench.finish(0, &[A], |path| okx(path, minute_of)).unwrap();
    assert_eq!((status.missing_trades, status.backfilled_trades), (6, 6));
    assert!(status.unusable.is_empty(), "{:?}", status.unusable);
    let stored = bench.catalog().manifest(Dataset::Backfill, Venue::Okx, day(0)).unwrap().unwrap();
    for file in stored.files {
        assert_eq!((file.first_ts, file.last_ts), (Some(minute_of(3)), Some(minute_of(5))));
    }
}

/// The exchange cannot be reached for the four attempts of one request, and works again after that.
#[test]
fn an_outage_during_the_backfill_loses_nothing() {
    for (request, what) in [(0, "contract size"), (1, "trades")] {
        let bench = okx_day_with_a_gap(&[A]);
        let mut attempts = 0;
        let first = bench.finish(0, &[A], |path| {
            attempts += 1;
            if (request + 1..=request + 4).contains(&attempts) {
                return Err("connection refused".into());
            }
            okx(path, minute_of)
        });
        assert_eq!(
            first.unwrap_err().to_string(),
            "backfill: a request failed, connection refused",
            "{what}"
        );
        assert_eq!(attempts, request + 4, "{what}: nothing else is requested");
        let second = bench.finish(0, &[A], |path| okx(path, minute_of)).unwrap();
        assert_eq!((second.backfilled_trades, second.unusable.len()), (3, 0), "{what}");
    }
}

/// The exchange answers one request with an error code, but HTTP 200.
#[test]
fn a_response_that_cannot_be_read_does_not_hold_up_the_day() {
    // (what fails, trades backfilled, minutes without a verdict, whether a later run asks again)
    for (what, backfilled, unknown, again) in
        [("history-candles", 3, 100, false), ("history-trades", 0, 0, false), ("instruments", 0, 0, true)]
    {
        let bench = okx_day_with_a_gap(&[A]);
        let mut failed = None;
        let first = bench.finish(0, &[A], |path| {
            if path.contains(what) && failed.is_none() {
                failed = Some(path.to_string());
                return ok(REJECTED);
            }
            okx(path, minute_of)
        });
        let (first, failed) = (first.unwrap(), failed.unwrap());
        let why = "rejected by the exchange: 51001 Instrument ID does not exist";
        assert!(first.unusable.iter().eq([(&failed, &why.to_string())]), "{what}: {:?}", first.unusable);
        assert!(first.problems().contains(&format!("no usable response to {failed}: {why}")), "{what}");
        assert_eq!(first.backfilled_trades, backfilled, "{what}");
        assert_eq!(first.minutes.get(&MinuteVerdict::Unknown).copied().unwrap_or(0), unknown, "{what}");
        assert_eq!(bench.job(&[A], |job| job.due().unwrap()), [], "{what}");

        let asked = RefCell::new(Vec::new());
        let second = bench.finish(0, &[A], |path| {
            asked.borrow_mut().push(path.to_string());
            okx(path, minute_of)
        });
        let second = second.unwrap();
        assert_eq!(!asked.borrow().is_empty(), again, "{what}: {asked:?}");
        assert_eq!(second.unusable.is_empty(), again, "{what}");
        assert_eq!(second.backfilled_trades, if again { 3 } else { backfilled }, "{what}");
    }
}

#[test]
fn a_refused_request_does_not_hold_up_the_day() {
    let bench = okx_day_with_a_gap(&[A]);
    let mut refused = 0;
    let status = bench.finish(0, &[A], |path| {
        if !path.contains("history-candles") {
            return okx(path, minute_of);
        }
        refused += 1;
        reply(400, "no such instrument")
    });
    let status = status.unwrap();
    assert_eq!(refused, 15, "the bars of a day are 15 requests, and none is repeated");
    assert_eq!(status.backfilled_trades, 3);
    let [note] = &status.problems()[..] else { panic!("{:?}", status.problems()) };
    assert!(note.contains(" and 14 more: HTTP 400 no such instrument"), "{note}");
}

/// Binance answers 403 if there were too many requests. Its trades are gone after 48 hours, so the day has to be
/// tried again.
#[test]
fn a_day_is_not_finished_while_the_exchange_blocks_requests() {
    let bench = okx_day_with_a_gap(&[A]);
    let blocked = bench.finish(0, &[A], |path| {
        if path.contains("history-trades") { reply(403, "blocked") } else { okx(path, minute_of) }
    });
    assert_eq!(blocked.unwrap_err().to_string(), "backfill: a request failed, HTTP 403 blocked");
    assert_eq!(bench.job(&[A], |job| job.due().unwrap()), [day(0)]);
    let status = bench.finish(0, &[A], |path| okx(path, minute_of)).unwrap();
    assert_eq!((status.backfilled_trades, status.unusable.len()), (3, 0));
}

/// Without the contract size, the answer with the trades could not be used.
#[test]
fn trades_are_not_requested_if_the_contract_size_is_refused() {
    let bench = okx_day_with_a_gap(&[A]);
    let mut asked = Vec::new();
    let failed = bench.finish(0, &[A], |path| {
        asked.push(path.to_string());
        reply(404, "not found")
    });
    assert_eq!(failed.unwrap_err().to_string(), "backfill: a request failed, HTTP 404 not found");
    assert_eq!(asked, ["/api/v5/public/instruments?instType=SWAP&instId=AAA-USDT-SWAP"]);
}

/// 1 million USDT at a price of 0.00001 are 100 billion coins.
#[test]
fn an_official_bar_that_is_too_large_does_not_hold_up_the_day() {
    let bench = okx_day_with_a_gap(&[A]);
    let status = bench.finish(0, &[A], |path| {
        let first_minute = (day(0).start().ms() - 1).to_string();
        if !path.contains("history-candles") || query(path, "before") != first_minute {
            return okx(path, minute_of);
        }
        let ms = at(0, 0, 30).ms();
        ok(format!(
            r#"{{"code":"0","msg":"","data":[["{ms}","0.00001","0.00001","0.00001","0.00001","10000","100000000000","1000000","1"]]}}"#
        ))
    });
    let status = status.unwrap();
    assert_eq!(status.minutes[&MinuteVerdict::Unknown], 100);
    let whys: Vec<_> = status.unusable.values().collect();
    assert!(whys.len() == 1 && whys[0].contains("'100000000000' is out of range"), "{whys:?}");
}

/// Trades that a parser could not read were backfilled. After a fix in the parser, the day is closed again and
/// has them. Here the messages change instead, to the field name that the parser knows.
#[test]
fn backfilled_trades_go_once_the_day_has_them() {
    const WS: &str = "binance_usdm_market_ws";
    let bench = Bench::new(Venue::BinanceUsdm, &[WS], at(1, 0, 1));
    let entries = |renamed: &str| {
        let mut entries = start(at(0, 9, 0), Venue::BinanceUsdm, &[(Channel::Trades, BTC)]);
        let price = |id| if (4..=6).contains(&id) { renamed } else { "p" };
        entries.extend((1..=10).map(|id| binance_trade(id, minute_of(id), price(id))));
        entries
    };
    let http = |path: &str| {
        let row = |id: u64| {
            let ms = minute_of(id).ms();
            format!(r#"{{"a":{id},"p":"100","q":"1","f":1,"l":1,"T":{ms},"m":false}}"#)
        };
        ok(if path.contains("aggTrades") {
            format!("[{},{},{}]", row(4), row(5), row(6))
        } else {
            "[]".into()
        })
    };
    bench.record(WS, &entries("price"));
    let before = bench.finish(0, &[BTC], http).unwrap();
    assert_eq!((before.unparsed, before.backfilled_trades, bench.own_volume(0, BTC)), (3, 3, 10));

    std::fs::remove_dir_all(bench.raw(WS, 0)).unwrap();
    bench.record(WS, &entries("p"));
    let after = bench.finish(0, &[BTC], http).unwrap();
    assert_eq!((after.unparsed, after.missing_trades), (0, 0));
    assert_eq!((bench.count::<Backfilled>(0, BTC), bench.own_volume(0, BTC)), (0, 10));
}

/// No process ran from the evening of day 0 until the morning of day 2, so day 1 has no raw data at all.
#[test]
fn a_day_without_a_collector_does_not_break_the_count_of_missing_trades() {
    let bench = Bench::new(Venue::Okx, &["okx_ws"], at(3, 0, 1));
    let run = |from: TsNs, ids: std::ops::Range<u64>| {
        let mut entries = start_okx(from, &[A]);
        entries.extend(ids.enumerate().map(|(n, id)| okx_trade(A, id, from.plus_s(60 * n as i64))));
        bench.record("okx_ws", &entries);
    };
    run(at(0, 20, 0), 1..4);
    run(at(2, 6, 0), 100..104);
    assert_eq!(bench.job(&[A], |job| job.due().unwrap()), [day(0), day(2)]);
    // One trade every 20 minutes. Trade 11 is the last one of day 0.
    let when = |id: u64| at(0, 20, 0).plus_s(id as i64 * 1_200);
    let finish = |n| bench.finish(n, &[A], |path| okx(path, when)).unwrap();
    finish(0);
    assert_eq!(bench.own_volume(0, A), 3);
    let status = finish(2);
    assert_eq!((status.missing_trades, status.backfilled_trades), (96, 96));
    assert_eq!(bench.own_volume(0, A), 3 + 8, "trades 4 to 11 are in the bars of day 0");
    assert_eq!(bench.job(&[A], |job| job.due().unwrap()), []);
}

/// The process ran, but could not reach the exchange from the evening of day 0 until the morning of day 2.
#[test]
fn trades_missed_over_a_whole_day_complete_the_bars_of_every_day() {
    let bench = Bench::new(Venue::Okx, &["okx_ws"], at(3, 0, 1));
    let mut entries = start_okx(at(0, 20, 0), &[A]);
    entries.push(okx_trade(A, 1, at(0, 22, 0)));
    let refused = |n: i64| {
        let kind = SignalKind::Disconnected { conn: 1, reason: "refused".into() };
        signal(at(0, 22, 1).plus_s(30 * n), kind)
    };
    entries.extend((0..28 * 120 - 10).map(refused));
    entries.push(signal(at(2, 2, 0), SignalKind::Connected { conn: 2 }));
    entries.push(okx_trade(A, 30, at(2, 2, 45)));
    bench.record("okx_ws", &entries);
    // One trade every hour. Trade 2 is of 23:30 on day 0.
    let when = |id: u64| at(0, 21, 30).plus_s(3_600 * id as i64);
    (0..3).for_each(|n| drop(bench.finish(n, &[A], |path| okx(path, when)).unwrap()));
    assert_eq!([0, 1, 2].map(|n| bench.own_volume(n, A)), [2, 24, 4]);
}

/// Binance has the trades of the last 48 hours. The gap record of day 2 begins at midnight, but the gap did not.
#[test]
fn trades_of_a_long_gap_are_not_requested_if_it_began_too_long_ago() {
    const WS: &str = "binance_usdm_market_ws";
    let bench = Bench::new(Venue::BinanceUsdm, &[WS], at(3, 0, 1));
    for (from, id) in [(at(0, 20, 0), 1), (at(2, 6, 0), 5_000_000)] {
        let mut entries = start(from, Venue::BinanceUsdm, &[(Channel::Trades, BTC)]);
        entries.push(binance_trade(id, from, "p"));
        bench.record(WS, &entries);
    }
    let http = |path: &str| {
        assert!(!path.contains("aggTrades"), "{path}");
        ok("[]")
    };
    bench.finish(0, &[BTC], http).unwrap();
    let status = bench.finish(2, &[BTC], http).unwrap();
    assert_eq!((status.missing_trades, status.backfilled_trades), (4_999_998, 0));
}

/// Nothing is traded for longer than the days that a day is compared with.
#[test]
fn a_message_kind_that_returns_after_more_than_a_week_is_not_new() {
    const WS: &str = "binance_usdm_ws";
    let bench = Bench::new(Venue::BinanceUsdm, &[WS], at(10, 0, 1));
    let mut entries =
        start(at(0, 0, 0), Venue::BinanceUsdm, &[(Channel::Trades, BTC), (Channel::Quotes, BTC)]);
    for n in 0..10 {
        entries.push(binance_quote(n as u64 + 1, at(n, 1, 0)));
        if n == 0 || n == 9 {
            entries.push(binance_trade(n as u64 + 1, at(n, 2, 0), "p"));
        }
    }
    bench.record(WS, &entries);
    bench.job(&[BTC], |job| {
        for n in 0..10 {
            assert_eq!(job.finish(day(n), None).unwrap().status.problems(), [""; 0], "day {n}");
        }
    });
}

/// OKX announces that it will close the connection. That says nothing about the format of the data, and the raw
/// data of the day can be deleted like that of any other.
#[test]
fn an_announced_reconnect_is_not_a_problem() {
    let bench = Bench::new(Venue::Okx, &["okx_ws"], at(2, 0, 1));
    let mut entries = start_okx(at(0, 9, 0), &[A]);
    entries.extend([okx_trade(A, 1, at(0, 9, 0)), okx_trade(A, 2, at(1, 9, 0))]);
    let notice = r#"{"event":"notice","code":"64008","msg":"The connection will soon be closed for a service upgrade. Please reconnect.","connId":"a4d3ae55"}"#;
    entries.push(message(at(1, 10, 0), notice.into()));
    bench.record("okx_ws", &entries);
    bench.job(&[A], |job| {
        job.finish(day(0), None).unwrap();
        let status = job.finish(day(1), None).unwrap().status;
        assert_eq!((status.unparsed, status.problems()), (0, vec![]));
        assert!(status.format.passed);
    });
}

/// OKX has one request per symbol, and Binance one for all.
#[test]
fn refused_rules_are_reported_and_do_not_hold_up_those_of_other_symbols() {
    let bench = Bench::new(Venue::Okx, &["okx_ws"], at(1, 0, 1));
    let mut asked = Vec::new();
    for _ in 0..2 {
        let answer = |path: &str| {
            let symbol = query(path, "instId");
            asked.push(symbol.to_string());
            if symbol == B { reply(404, "not found") } else { ok(size(symbol)) }
        };
        let refused =
            bench.job_with(&[A, B], answer, |job, fetcher| job.refresh_instruments(day(1), fetcher));
        let why =
            "response to '/api/v5/public/instruments?instType=SWAP&instId=BBB-USDT-SWAP': HTTP 404 not found";
        assert_eq!(refused.unwrap_err().why, why);
        let stored = bench.catalog().symbols::<InstrumentSnapshot>(Venue::Okx, day(1)).unwrap();
        assert_eq!(stored, [Symbol::from(A)]);
    }
    assert_eq!(asked, [A, B, B], "what was answered is not requested again");

    let bench = Bench::new(Venue::BinanceUsdm, &["binance_usdm_ws"], at(1, 0, 1));
    let answer = |_: &str| reply(451, "restricted location");
    let refused = bench.job_with(&[BTC], answer, |job, fetcher| job.refresh_instruments(day(1), fetcher));
    assert!(refused.unwrap_err().why.ends_with("HTTP 451 restricted location"));
}

/// When a collector process started, when it stopped, and its symbols.
type Process<'a> = (TsNs, TsNs, &'a [&'a str]);

/// Every symbol is traded every six minutes, for the last time ten seconds before midnight.
fn okx_processes(now: TsNs, processes: &[Process]) -> Bench {
    let bench = Bench::new(Venue::Okx, &["okx_ws"], now);
    for (from, to, symbols) in processes {
        let mut entries = start_okx(*from, symbols);
        let trades = (1..).map(|id| (id, every_six_minutes(id)));
        for (id, ts) in trades.skip_while(|(_, ts)| ts < from).take_while(|(_, ts)| ts < to) {
            entries.extend(symbols.iter().map(|symbol| okx_trade(symbol, id, ts)));
        }
        bench.record("okx_ws", &entries);
    }
    bench
}

fn every_six_minutes(id: u64) -> TsNs {
    day(0).start().plus_s(360 * id as i64 - 10)
}

/// Neither is such a day compared with others, nor are others compared with it.
#[test]
fn a_stream_that_was_missing_for_most_of_a_day_is_not_compared_by_row_count() {
    let (start, end) = (at(0, 0, 0), at(4, 0, 0));
    let (early, late) = (at(1, 2, 0), at(1, 22, 0));
    let removed: [Process; 2] = [(start, early, &[A, B]), (early, end, &[A])];
    let added: [Process; 2] = [(start, late, &[A]), (late, end, &[A, B])];
    let stopped: [Process; 2] = [(start, at(0, 23, 0), &[A]), (at(2, 22, 0), end, &[A])];
    for (what, processes) in [("removed", removed), ("added", added), ("stopped", stopped)] {
        let bench = okx_processes(at(4, 0, 1), &processes);
        bench.job(processes[1].2, |job| {
            for day in job.due().unwrap() {
                let status = job.finish(day, None).unwrap().status;
                assert_eq!((status.problems(), status.format.passed), (vec![], true), "{what}: {day}");
            }
        });
    }
}

/// Before day 0 is finished, B is taken out of the configuration and C is put in.
#[test]
fn official_bars_are_requested_for_the_symbols_of_that_day() {
    const C: &str = "CCC-USDT-SWAP";
    let processes: [Process; 2] = [(at(0, 0, 0), at(0, 20, 0), &[A, B]), (at(1, 9, 0), at(2, 0, 0), &[A, C])];
    let bench = okx_processes(at(2, 0, 1), &processes);
    let requested = |n| {
        let mut symbols = BTreeSet::new();
        let answer = |path: &str| {
            if path.contains("history-candles") {
                symbols.insert(query(path, "instId").to_string());
            }
            okx(path, every_six_minutes)
        };
        bench.finish(n, &[A, C], answer).unwrap();
        symbols.into_iter().collect::<Vec<_>>()
    };
    assert_eq!(requested(0), [A, B]);
    assert_eq!(requested(1), [A, B, C], "B has a gap on day 1");
}

/// The collector ran from 9:00 to 9:06, and there are official bars from 8:58 to 9:08.
#[test]
fn bars_from_before_the_start_and_after_the_end_are_not_compared() {
    let bench = Bench::new(Venue::Okx, &["okx_ws"], at(1, 0, 1));
    let mut entries = start_okx(at(0, 9, 0), &[A]);
    entries.extend((1..=6).map(|id| okx_trade(A, id, minute_of(id))));
    entries.extend((1..=12).map(|n| signal(at(0, 9, 0).plus_s(30 * n), SignalKind::Alive { conn: 1 })));
    entries.sort_by_key(JournalEntry::ts_recv);
    bench.record("okx_ws", &entries);
    let answer = |path: &str| {
        if !path.contains("history-candles") {
            return okx(path, minute_of);
        }
        let [from, to] = ["before", "after"].map(|name| query(path, name).parse::<i64>().unwrap());
        let opened = (-2..=8).rev().map(|n| at(0, 9, n).ms()).filter(|ms| from < *ms && *ms < to);
        let traded = opened.filter(|ms| *ms != at(0, 9, 0).ms());
        let rows: Vec<_> = traded.map(|ms| format!(r#"["{ms}","1","1","1","1","1","1","1","1"]"#)).collect();
        ok(format!(r#"{{"code":"0","msg":"","data":[{}]}}"#, rows.join(",")))
    };
    let minutes = bench.finish(0, &[A], answer).unwrap().minutes;
    use MinuteVerdict::*;
    assert_eq!(minutes, [(Match, 6), (NoTrade, 1_430), (Unknown, 4)].into());
}

/// Trades are lost around midnight without any sign, until the first one after that shows how many.
#[test]
fn an_earlier_day_that_is_complete_now_is_returned() {
    let bench = Bench::new(Venue::Okx, &["okx_ws"], at(2, 0, 1));
    // The trades 4 to 6 of day 0 and 7 and 8 of day 1 are lost.
    let when = |id: u64| at(0, 22, 55).plus_s(600 * id as i64);
    let mut entries = start_okx(at(0, 23, 0), &[A]);
    entries.extend([1, 2, 3].map(|id| okx_trade(A, id, when(id))));
    entries.extend((0..90).map(|n| signal(when(4).plus_s(30 * n), SignalKind::Alive { conn: 1 })));
    entries.extend([9, 10].map(|id| okx_trade(A, id, when(id))));
    bench.record("okx_ws", &entries);
    let finish = |n| {
        let answer = |path: &str| {
            if !path.contains("history-candles") {
                return okx(path, when);
            }
            let [from, to] = ["before", "after"].map(|name| query(path, name).parse::<i64>().unwrap());
            let opened = (1..=10).rev().map(|id| when(id).ms()).filter(|ms| from < *ms && *ms < to);
            let rows: Vec<_> =
                opened.map(|ms| format!(r#"["{ms}","1","1","1","1","1","1","1","1"]"#)).collect();
            ok(format!(r#"{{"code":"0","msg":"","data":[{}]}}"#, rows.join(",")))
        };
        bench.job_with(&[A], answer, |job, fetcher| job.finish(day(n), Some(fetcher)).unwrap())
    };
    let first = finish(0);
    assert_eq!(first.status.problems(), ["3 bars differ from the official ones for no known reason"]);
    let second = finish(1);
    let [day_0] = &second.earlier[..] else { panic!("{:?}", second.earlier) };
    assert_eq!((day_0.day, day_0.problems(), second.status.problems()), (day(0), vec![], vec![]));
}

/// OKX sends the mark price and the funding rate in messages of their own. A row with both was not known before the
/// later one of them arrived.
#[test]
fn a_funding_row_is_as_old_as_the_last_message_in_it() {
    let bench = Bench::new(Venue::Okx, &["okx_ws"], at(1, 0, 1));
    let mark = |symbol: &str, ts: TsNs, price: &str| {
        let row = format!(r#"{{"instId":"{symbol}","markPx":"{price}","ts":"{}"}}"#, ts.ms());
        message(ts, format!(r#"{{"arg":{{"channel":"mark-price","instId":"{symbol}"}},"data":[{row}]}}"#))
    };
    let (funding, quarter) = (at(0, 8, 0), at(0, 8, 0).plus_s(-15));
    let rate = |symbol: &str, ts: TsNs| {
        let (made, due) = (ts.ms(), funding.ms());
        let row = format!(r#"{{"fundingRate":"0.0001","fundingTime":"{due}","ts":"{made}"}}"#);
        message(ts, format!(r#"{{"arg":{{"channel":"funding-rate","instId":"{symbol}"}},"data":[{row}]}}"#))
    };
    let streams = [(Channel::Marks, A), (Channel::Funding, A), (Channel::Marks, B), (Channel::Funding, B)];
    let mut entries = start(at(0, 7, 0), Venue::Okx, &streams);
    entries.extend([
        mark(A, at(0, 7, 58), "100"),
        mark(B, at(0, 7, 58), "7"),
        rate(A, at(0, 7, 59)),
        rate(B, at(0, 7, 59)),
        mark(A, quarter, "101"),
        // Too late for this funding time.
        mark(A, funding.plus_s(1), "102"),
        mark(B, funding.plus_s(1), "8"),
    ]);
    bench.record("okx_ws", &entries);
    bench.finish(0, &[A, B], |path| okx(path, |_| at(0, 7, 0))).unwrap();

    for (symbol, price, known_at) in [(A, 101, quarter), (B, 7, at(0, 7, 59))] {
        let rows = bench.catalog().rows::<Settlement>(Venue::Okx, day(0), &symbol.into()).unwrap();
        let rows: Vec<Settlement> = rows.map(Result::unwrap).collect();
        let [row] = &rows[..] else { panic!("{symbol}: {rows:?}") };
        assert_eq!((row.funding_time, row.source), (funding, SettlementSource::Stream));
        assert_eq!((row.mark_price, row.ts_recv), (Some(Fixed(price * Price::ONE)), known_at), "{symbol}");
    }
}
