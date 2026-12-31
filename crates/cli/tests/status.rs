//! `tp status` and `tp incidents` on days made on purpose and finished by the daily job.
#![allow(clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::process::Command;
use tp_collector::*;
use tp_journal::{JournalConfig, JournalWriter};
use tp_ops::*;
use tp_schema::*;
use tp_store::{Catalog, Dataset};
use tp_synth::SimClock;

const VENUE: Venue = Venue::BinanceUsdm;
const TRADES: &str = "binance_usdm_market_ws";
const QUOTES: &str = "binance_usdm_public_ws";
const S: i64 = time::NS_PER_S;

fn day(n: i32) -> UtcDay {
    UtcDay(20_458 + n)
}

/// Seconds since the start of day 0.
fn at(s: i64) -> TsNs {
    day(0).start().plus_s(s)
}

fn hm(d: i64, h: i64, m: i64) -> i64 {
    86_400 * d + 3_600 * h + 60 * m
}

#[derive(Clone, Copy)]
struct Spec {
    name: &'static str,
    /// Seconds between two trades, and between two quotes. 0 for none at all.
    trade: i64,
    quote: i64,
    /// From this second on, the exchange numbers trades from 1 again.
    renumber: i64,
}

const NEVER: i64 = i64::MAX;
const BTC: Spec = Spec { name: "BTCUSDT", trade: 10, quote: 5, renumber: NEVER };
const XYZ: Spec = Spec { name: "XYZUSDT", trade: 600, quote: 600, renumber: NEVER };
const NONE: Spec = Spec { name: "BTCUSD", trade: 0, quote: 0, renumber: NEVER };

impl Spec {
    fn id(&self, s: i64) -> u64 {
        let since = if s >= self.renumber { self.renumber - self.trade } else { -86_400 };
        ((s - since) / self.trade) as u64
    }
}

#[derive(Clone, Copy)]
struct Cut {
    from: i64,
    to: i64,
    /// None for both connections.
    only: Option<Channel>,
}

fn cut(from: i64, to: i64) -> Cut {
    Cut { from, to, only: None }
}

struct Proc {
    from: i64,
    to: i64,
    symbols: Vec<Spec>,
    cuts: Vec<Cut>,
}

fn signal(ts: TsNs, kind: SignalKind) -> JournalEntry {
    JournalEntry::Signal(Signal { ts_recv: ts, kind })
}

fn message(channel: Channel, spec: &Spec, s: i64) -> JournalEntry {
    let (ts, name) = (at(s), spec.name);
    let ms = ts.ms();
    let text = match channel {
        Channel::Trades => format!(
            r#"{{"e":"aggTrade","E":{ms},"s":"{name}","a":{},"p":"100","q":"1","f":1,"l":1,"T":{ms},"m":false}}"#,
            spec.id(s)
        ),
        Channel::Quotes => format!(
            r#"{{"e":"bookTicker","u":{},"E":{ms},"T":{ms},"s":"{name}","b":"99","B":"1","a":"101","A":"1"}}"#,
            s + 100_000
        ),
        Channel::Marks | Channel::Funding => unreachable!("not subscribed here"),
        Channel::Depth => unreachable!("these tests have no order books"),
    };
    JournalEntry::Frame(RawFrame {
        ts_recv: ts.plus_ms(5),
        origin: Origin::Ws { conn: 1, seq: 0 },
        payload: text.into_bytes(),
    })
}

fn entries(p: &Proc, channel: Channel) -> Vec<JournalEntry> {
    let streams = p.symbols.iter().map(|s| StreamKey::new(VENUE, channel, s.name)).collect();
    let mut out = vec![signal(at(p.from), SignalKind::ProcessStart { streams })];
    let cuts: Vec<Cut> = p.cuts.iter().copied().filter(|c| c.only.is_none_or(|o| o == channel)).collect();
    let mut up = false;
    for s in p.from + 1..p.to {
        if let Some(c) = cuts.iter().find(|c| c.from <= s && s < c.to) {
            if (s - c.from).rem_euclid(20) == 10 {
                out.push(signal(at(s), SignalKind::Disconnected { conn: 1, reason: "test".into() }));
                up = false;
            }
            if s + 1 < c.to || s + 1 >= p.to {
                continue;
            }
            up = false;
            continue;
        }
        if !up {
            out.push(signal(at(s), SignalKind::Connected { conn: 1 }));
            up = true;
        }
        for spec in &p.symbols {
            let every = if channel == Channel::Trades { spec.trade } else { spec.quote };
            if every > 0 && s.rem_euclid(every) == 0 {
                out.push(message(channel, spec, s));
            }
        }
        if s.rem_euclid(20) == 7 {
            out.push(signal(at(s).plus_ms(500), SignalKind::Alive { conn: 1 }));
        }
    }
    out
}

struct World {
    root: tempfile::TempDir,
    market: Vec<Spec>,
    /// Which past trades the exchange still gives.
    gives: fn(u64) -> bool,
}

impl World {
    fn new(market: &[Spec]) -> World {
        World { root: tempfile::tempdir().unwrap(), market: market.into(), gives: |_| true }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn write(&self, endpoint: &str, entries: &[JournalEntry], seal: bool) {
        let mut writer = JournalWriter::new(&self.path("journal"), endpoint, JournalConfig::default());
        entries.iter().for_each(|e| writer.append(e).unwrap());
        if seal {
            writer.seal_day().unwrap();
        } else {
            writer.flush().unwrap();
        }
    }

    fn record(&self, procs: &[Proc], seal: bool) {
        for (endpoint, channel) in [(TRADES, Channel::Trades), (QUOTES, Channel::Quotes)] {
            for (n, p) in procs.iter().enumerate() {
                self.write(endpoint, &entries(p, channel), seal && n + 1 == procs.len());
            }
        }
    }

    fn get(&self, path: &str, now: TsNs) -> HttpResponse {
        let query = |name: &str| {
            let mut pairs = path.split(['?', '&']).filter_map(|p| p.split_once('='));
            pairs.find(|(k, _)| *k == name).unwrap().1.to_string()
        };
        let number = |name: &str| query(name).parse::<i64>().unwrap();
        let spec = *self.market.iter().find(|s| path.contains(&format!("symbol={}&", s.name))).unwrap();
        let all = |f: &mut dyn FnMut(i64)| {
            if spec.trade > 0 {
                let mut s = -86_400;
                while at(s) <= now {
                    f(s);
                    s += spec.trade;
                }
            }
        };
        let body = if path.contains("aggTrades") {
            let (first, limit) = (number("fromId") as u64, number("limit") as u64);
            let mut rows = Vec::new();
            all(&mut |s| {
                let id = spec.id(s);
                if (first..first + limit).contains(&id) && (self.gives)(id) {
                    let ms = at(s).ms();
                    rows.push(format!(r#"{{"a":{id},"p":"100","q":"1","f":1,"l":1,"T":{ms},"m":false}}"#));
                }
            });
            format!("[{}]", rows.join(","))
        } else {
            let (from, to) = (number("startTime"), number("endTime"));
            let mut minutes: std::collections::BTreeMap<i64, u64> = Default::default();
            all(&mut |s| {
                let ms = at(s).ms();
                if (from..=to).contains(&ms) {
                    *minutes.entry(at(s).minute().ms()).or_default() += 1;
                }
            });
            let row = |(ms, n): (&i64, &u64)| {
                format!(r#"[{ms},"100","100","100","100","{n}",{},"0",{n},"0","0","0"]"#, ms + 59_999)
            };
            format!("[{}]", minutes.iter().map(row).collect::<Vec<_>>().join(","))
        };
        HttpResponse { status: 200, body: body.into_bytes(), ..Default::default() }
    }

    /// Finishes these days, `requests` tells whether the exchange is asked.
    fn finish(&self, days: &[i32], now: i64, requests: bool) {
        self.finish_with(&[TRADES, QUOTES], days, now, requests);
    }

    fn finish_with(&self, endpoints: &[&str], days: &[i32], now: i64, requests: bool) {
        let clock = SimClock::starting_at(at(now));
        struct Ask<'a>(&'a World, &'a SimClock);
        impl Http for Ask<'_> {
            fn get(&mut self, path: &str) -> Result<HttpResponse, String> {
                Ok(self.0.get(path, self.1.now()))
            }
        }
        let mut http = Ask(self, &clock);
        let config = BudgetConfig { official_limit: Some(2_400), window_ns: time::NS_PER_MINUTE };
        let budget = SharedBudget::new(config);
        let mut fetcher = Fetcher { http: &mut http, clock: &clock, budget: &budget };
        let symbols: Vec<Symbol> = self.market.iter().map(|s| s.name.into()).collect();
        let job = DailyJob {
            journal_root: &self.path("journal"),
            store_root: &self.path("store"),
            venue: VENUE,
            endpoints,
            bars_endpoint: "binance_usdm_bars",
            backfill_endpoint: "binance_usdm_backfill",
            instruments_endpoint: "binance_usdm_instruments",
            symbols: &symbols,
            // As long as the collector's own limit.
            quiet_ns: 45 * S,
            replica: None,
            raw_days: None,
        };
        for n in days {
            job.finish(day(*n), requests.then_some(&mut fetcher)).unwrap();
        }
    }

    fn status(&self) -> String {
        tp(&["status", "--root", self.root.path().to_str().unwrap()])
    }

    fn incidents(&self, n: i32) -> String {
        let root = self.root.path().to_str().unwrap();
        tp(&["incidents", "--root", root, "--venue", "binance_usdm", "--day", &day(n).to_string()])
    }
}

fn tp(args: &[&str]) -> String {
    let out = Command::new(Path::new(env!("CARGO_BIN_EXE_tp"))).args(args).output().unwrap();
    format!(
        "{}{}(exit {})",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
        out.status.code().unwrap()
    )
}

fn proc(from: i64, to: i64, symbols: &[Spec], cuts: &[Cut]) -> Proc {
    Proc { from, to, symbols: symbols.into(), cuts: cuts.into() }
}
/// The incident lines of a day, without the table header.
fn incident_lines(w: &World, n: i32) -> Vec<String> {
    let all = w.incidents(n);
    all.lines().skip(1).map(String::from).collect()
}

#[test]
fn a_silent_stream_is_named_on_every_day_and_lost_is_unknown_only_on_the_first() {
    let still = Spec { trade: 0, quote: 5, ..XYZ };
    let w = World::new(&[BTC, NONE, still]);
    w.record(&[proc(hm(-1, 23, 0), hm(3, 0, 0), &[BTC, NONE, still], &[])], true);
    w.finish(&[-1, 0, 1, 2], hm(3, 0, 1), true);
    let status = w.status();
    let line = |n: i32| status.lines().find(|l| l.contains(&day(n).to_string())).unwrap().to_string();
    for n in [-1, 0, 1, 2] {
        let note = "no trades arrived for BTCUSD and 1 more; no quotes arrived for BTCUSD";
        assert!(line(n).contains(note), "{status}");
    }
    assert!(line(-1).contains("unknown"), "{status}");
    for n in [0, 1, 2] {
        assert!(!line(n).contains("unknown"), "{status}");
    }
}

/// Quotes of one symbol stop on day 4. Trades go on. Once the usual number of rows has fallen to 0, nothing is
/// compared with it any more, but the stream is still named, in the table.
#[test]
fn a_stream_that_has_been_silent_for_many_days_is_still_named_on_the_last_day() {
    let dead = Spec { quote: 0, ..BTC };
    let w = World::new(&[BTC]);
    let days: Vec<i32> = (-1..=13).collect();
    w.record(
        &[proc(hm(-1, 23, 0), hm(4, 0, 0), &[BTC], &[]), proc(hm(4, 0, 0), hm(14, 0, 0), &[dead], &[])],
        true,
    );
    w.finish(&days, hm(14, 0, 1), true);
    let status = w.status();
    let line = |n: i32| status.lines().find(|l| l.contains(&day(n).to_string())).unwrap().to_string();
    for n in 4..=13 {
        assert!(line(n).contains("no quotes arrived for BTCUSDT"), "day {n}: {status}");
    }
    assert!(!line(3).contains("no quotes arrived"), "{status}");
}

#[test]
fn a_stream_that_never_comes_up_is_named() {
    let w = World::new(&[BTC]);
    let never = Cut { from: 0, to: hm(5, 0, 0), only: Some(Channel::Trades) };
    w.record(&[proc(hm(0, 9, 0), hm(1, 0, 0), &[BTC], &[never])], true);
    w.finish(&[0], hm(1, 0, 1), true);
    let status = w.status();
    assert!(status.contains("unknown"), "{status}");
    assert!(status.contains("no trades arrived for BTCUSDT"), "{status}");
    assert!(!status.contains("without trades or quotes"), "{status}");
    let incidents = w.incidents(0);
    assert!(incidents.contains("No incidents.\nno trades arrived for BTCUSDT."), "{incidents}");
}

#[test]
fn a_symbol_that_was_taken_out_does_not_hide_an_outage() {
    let w = World::new(&[BTC, XYZ]);
    let outage = cut(hm(0, 12, 0), hm(0, 12, 5));
    w.record(
        &[
            proc(hm(-1, 23, 0), hm(0, 10, 0), &[BTC, XYZ], &[]),
            proc(hm(0, 10, 0) + 3, hm(0, 14, 0), &[BTC], &[outage]),
            proc(hm(0, 14, 0) + 3, hm(1, 0, 0), &[BTC, XYZ], &[]),
        ],
        true,
    );
    w.finish(&[-1, 0], hm(1, 0, 1), true);
    let lines = incident_lines(&w, 0);
    let has = |what: &str, time: &str| lines.iter().any(|l| l.contains(what) && l.starts_with(time));
    assert!(has("not subscribed (XYZUSDT)", "09:59:50"), "{lines:?}");
    assert!(has("no connection", "11:59:50"), "{lines:?}");
    assert!(lines.iter().all(|l| !l.contains("no connection, ")), "{lines:?}");
}

#[test]
fn symbols_are_named_with_their_own_cause() {
    let renumbered = Spec { renumber: hm(0, 12, 0), ..XYZ };
    let w = World::new(&[BTC, renumbered]);
    // The connection for trades leaves out two minutes of BTC, and XYZ starts over in that time.
    let mut all = entries(&proc(hm(-1, 23, 0), hm(1, 0, 0), &[BTC, renumbered], &[]), Channel::Trades);
    all.retain(|e| {
        let gone = at(hm(0, 11, 59)) < e.ts_recv() && e.ts_recv() < at(hm(0, 12, 1));
        !gone
            || !matches!(e, JournalEntry::Frame(f) if String::from_utf8_lossy(&f.payload).contains("BTCUSDT"))
    });
    w.write(TRADES, &all, true);
    w.write(
        QUOTES,
        &entries(&proc(hm(-1, 23, 0), hm(1, 0, 0), &[BTC, renumbered], &[]), Channel::Quotes),
        true,
    );
    w.finish(&[-1, 0], hm(1, 0, 1), true);
    let incidents = w.incidents(0);
    assert!(incidents.contains("trades skipped (BTCUSDT), numbering started over (XYZUSDT)"), "{incidents}");
}

#[test]
fn a_symbol_that_was_put_back_before_midnight_is_not_gone() {
    let xyz = Spec { quote: 5, trade: 1_800, ..XYZ };
    let w = World::new(&[BTC, xyz]);
    w.record(
        &[
            proc(hm(-1, 23, 0), hm(0, 20, 10), &[BTC, xyz], &[]),
            proc(hm(0, 20, 10) + 3, hm(0, 23, 35), &[BTC], &[]),
            proc(hm(0, 23, 35) + 3, hm(2, 0, 0), &[BTC, xyz], &[]),
        ],
        true,
    );
    w.finish(&[-1, 0], hm(1, 0, 1), true);
    let status = w.status();
    assert!(!status.contains("only until"), "{status}");
    let lines = incident_lines(&w, 0);
    assert!(
        lines.iter().any(|l| l.contains("not subscribed (XYZUSDT)") && l.contains("3h 25m")),
        "{lines:?}"
    );
}

#[test]
fn a_stop_over_midnight_is_said_and_a_long_one_says_since_when() {
    let w = World::new(&[BTC]);
    w.record(
        &[proc(hm(0, 9, 0), hm(0, 20, 0), &[BTC], &[]), proc(hm(3, 9, 0), hm(4, 0, 0), &[BTC], &[])],
        true,
    );
    w.finish(&[0, 3], hm(4, 0, 1), true);
    let first = w.incidents(0);
    assert!(first.contains("Nothing came in after 19:59:55 until the end of the day."), "{first}");
    let later = w.incidents(3);
    assert!(later.contains("collector restarted, since 2026-01-05"), "{later}");
    assert!(!later.contains("the day before"), "{later}");
}

#[test]
fn numbers_of_a_day_that_was_closed_again_are_marked() {
    let w = World::new(&[BTC]);
    w.record(&[proc(hm(0, 9, 0), hm(0, 12, 0), &[BTC], &[])], true);
    w.finish(&[0], hm(1, 0, 1), true);
    assert!(!w.status().contains("closed again"));
    w.record(&[proc(hm(0, 13, 0), hm(0, 15, 0), &[BTC], &[])], false);
    let root = w.root.path().to_str().unwrap();
    tp(&["close", "--seal", "--root", root, "--venue", "binance_usdm", "--day", &day(0).to_string()]);
    let status = w.status();
    assert!(status.contains("closed again since these numbers were made"), "{status}");
    w.finish(&[0], hm(1, 0, 1), true);
    assert!(!w.status().contains("closed again"));
}

#[test]
fn a_day_rebuilt_from_raw_messages_has_its_recovered_trades_again() {
    let w = World::new(&[BTC]);
    w.record(&[proc(hm(0, 9, 0), hm(0, 12, 0), &[BTC], &[cut(hm(0, 10, 0), hm(0, 10, 5))])], true);
    w.finish(&[0], hm(1, 0, 1), true);
    let store = w.path("store");
    let recovered =
        || Catalog::new(&store).manifest(Dataset::Backfill, VENUE, day(0)).unwrap().unwrap().files;
    let before = recovered();
    std::fs::remove_dir_all(&store).unwrap();

    let root = w.root.path().to_str().unwrap();
    let said = tp(&["close", "--root", root, "--venue", "binance_usdm", "--day", &day(0).to_string()]);
    assert_eq!(recovered(), before);
    assert!(said.contains(&format!("\n{} recovered trades\n", before[0].rows)), "{said}");
}

#[test]
fn a_quiet_symbol_taken_out_after_an_outage_is_not_lost_zero() {
    let w = World::new(&[BTC, XYZ]);
    w.record(
        &[
            proc(hm(-1, 23, 0), hm(0, 3, 5), &[BTC, XYZ], &[cut(hm(0, 3, 1), hm(0, 3, 2))]),
            proc(hm(0, 3, 5) + 3, hm(1, 0, 0), &[BTC], &[]),
        ],
        true,
    );
    w.finish(&[-1, 0], hm(1, 0, 1), true);
    let status = w.status();
    let line = status.lines().find(|l| l.contains("2026-01-05")).unwrap();
    assert!(line.contains("unknown"), "{status}");
    assert!(line.contains("not known how many trades XYZUSDT missed"), "{status}");
}
