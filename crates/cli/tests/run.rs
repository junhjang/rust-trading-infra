//! `tp run` against an exchange in this process: real sockets, real signals, real files.

#![cfg(feature = "tls")]
#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output};
use std::time::{Duration, Instant};
use tp_collector::{Clock, SystemClock};
use tp_journal::{DayFiles, JournalConfig, JournalWriter, SegmentReader, list_days, seal_days};
use tp_ops::DailyJob;
use tp_schema::*;
use tp_store::{Arrived, Backfilled, Catalog};
use tungstenite::Message;

const TRADES: &str = "binance_usdm_market_ws";

fn trade(id: u64, at: TsNs) -> String {
    let ms = at.ms();
    format!(
        r#"{{"stream":"btcusdt@aggTrade","data":{{"e":"aggTrade","E":{ms},"s":"BTCUSDT","a":{id},"p":"100.5","q":"1","f":1,"l":1,"T":{ms},"m":false}}}}"#
    )
}

/// An exchange that starts together with a test. There is one trade every 20 ms, and the IDs go on after those of
/// yesterday.
#[derive(Clone, Copy)]
struct Trades {
    start: TsNs,
}

const FIRST_ID: u64 = 4;

impl Trades {
    fn when(self, id: u64) -> TsNs {
        self.start.plus_ms(20 * (id - FIRST_ID) as i64)
    }

    /// The first trade after this time.
    fn after(self, now: TsNs) -> u64 {
        FIRST_ID + (now.since(self.start) / (20 * time::NS_PER_MS)) as u64 + 1
    }

    /// The answer to a request for past trades.
    fn past(self, from: u64, limit: u64) -> String {
        let there = (from..from + limit).filter(|id| self.when(*id) <= SystemClock.now());
        let row = |id| {
            format!(r#"{{"a":{id},"p":"100.5","q":"1","f":1,"l":1,"T":{},"m":false}}"#, self.when(id).ms())
        };
        format!("[{}]", there.map(row).collect::<Vec<_>>().join(","))
    }
}

/// The order book has one ask that never changes, and a bid that changes every 100 ms. Update `n` is made at
/// `n` * 100 ms since 1970.
fn bid(n: i64) -> String {
    format!(r#"["100.0","{}"]"#, n % 9 + 1)
}

fn send_depth(socket: &mut tungstenite::WebSocket<TcpStream>) -> Result<(), tungstenite::Error> {
    let mut n = SystemClock.now().ms() / 100;
    loop {
        n += 1;
        SystemClock.sleep_until(TsNs::from_ms(n * 100));
        let (ms, before, bid) = (n * 100, n - 1, bid(n));
        socket.send(Message::text(format!(
            r#"{{"stream":"btcusdt@depth@100ms","data":{{"e":"depthUpdate","E":{ms},"T":{ms},"s":"BTCUSDT","U":{n},"u":{n},"pu":{before},"b":[{bid}],"a":[]}}}}"#
        )))?;
    }
}

fn whole_book() -> String {
    let n = SystemClock.now().ms() / 100;
    let (ms, bid) = (n * 100, bid(n));
    format!(r#"{{"lastUpdateId":{n},"E":{ms},"T":{ms},"bids":[{bid}],"asks":[["101.0","7"]]}}"#)
}

/// Sends the trades or the order book to everyone who subscribes to them. There are no quotes.
fn websocket_server(trades: Trades) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("ws://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            std::thread::spawn(move || -> Result<(), tungstenite::Error> {
                let mut socket =
                    tungstenite::accept(stream?).map_err(|_| tungstenite::Error::ConnectionClosed)?;
                loop {
                    let message = socket.read()?;
                    let text = message.to_text()?;
                    if text.contains(r#""btcusdt@depth@100ms""#) {
                        return send_depth(&mut socket);
                    }
                    if text.contains(r#""btcusdt@aggTrade""#) {
                        break;
                    }
                }
                let mut id = trades.after(SystemClock.now());
                loop {
                    SystemClock.sleep_until(trades.when(id));
                    socket.send(Message::text(trade(id, trades.when(id))))?;
                    id += 1;
                }
            });
        }
    });
    address
}

/// The rules of BTCUSDT, past trades, and official bars: 3 coins were traded at 100.5 in the minute `traded`, and
/// nothing else.
fn rest_server(traded: TsNs, trades: Trades) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            answer(stream.unwrap(), traded, trades);
        }
    });
    address
}

fn answer(mut stream: TcpStream, traded: TsNs, trades: Trades) {
    let mut request = [0; 4_096];
    let length = stream.read(&mut request).unwrap();
    let request = String::from_utf8_lossy(&request[..length]).into_owned();
    let body = if request.contains("exchangeInfo") {
        RULES.into()
    } else if request.contains("/fapi/v1/depth?") {
        whole_book()
    } else if request.contains("aggTrades") {
        trades.past(query(&request, "fromId") as u64, query(&request, "limit") as u64)
    } else {
        bars(&request, traded)
    };
    write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
        .unwrap();
}

const RULES: &str = r#"{"symbols":[{"symbol":"BTCUSDT","status":"TRADING","filters":[{"filterType":"PRICE_FILTER","tickSize":"0.01"},{"filterType":"LOT_SIZE","stepSize":"0.001"},{"filterType":"MIN_NOTIONAL","notional":"5"}]}]}"#;

fn query(request: &str, name: &str) -> i64 {
    let from = request.find(name).unwrap() + name.len() + 1;
    request[from..].split(['&', ' ']).next().unwrap().parse().unwrap()
}

fn bars(request: &str, traded: TsNs) -> String {
    let (open, close) = (traded.ms(), traded.ms() + 59_999);
    let inside = query(request, "startTime") <= open && close <= query(request, "endTime");
    let bar = format!(r#"[{open},"100.5","100.5","100.5","100.5","3",{close},"0",3,"0","0","0"]"#);
    if inside { format!("[{bar}]") } else { "[]".into() }
}

/// The rules that were known yesterday. The tick was 0.1.
fn rules_of_yesterday(store: &Path, ts_recv: TsNs) {
    let symbol = Symbol::from("BTCUSDT");
    let rules = InstrumentSnapshot {
        ts_recv,
        venue: Venue::BinanceUsdm,
        symbol: symbol.clone(),
        status: "TRADING".into(),
        tick: Price::parse("0.1").unwrap(),
        lot: Qty::parse("0.001").unwrap(),
        min_notional: Some(Price::parse("5").unwrap()),
        contract_size: None,
    };
    let rows = BTreeMap::from([(symbol, vec![rules])]);
    Catalog::new(store).commit(Venue::BinanceUsdm, ts_recv.day(), vec![], rows, BTreeMap::new()).unwrap();
}

/// What a collector left that was killed yesterday: three trades within one minute.
fn yesterday(journal: &Path) -> TsNs {
    let noon = SystemClock.now().day().prev().start().plus_s(12 * 3_600);
    let mut writer = JournalWriter::new(journal, TRADES, JournalConfig::default());
    let streams = vec![StreamKey::new(Venue::BinanceUsdm, Channel::Trades, "BTCUSDT")];
    let mut keep = |entry| writer.append(&entry).unwrap();
    keep(JournalEntry::Signal(Signal { ts_recv: noon, kind: SignalKind::ProcessStart { streams } }));
    keep(JournalEntry::Signal(Signal { ts_recv: noon, kind: SignalKind::Connected { conn: 1 } }));
    for n in 1..=3 {
        let at = noon.plus_s(n as i64);
        let origin = Origin::Ws { conn: 1, seq: n };
        keep(JournalEntry::Frame(RawFrame { ts_recv: at, origin, payload: trade(n, at).into_bytes() }));
    }
    noon
}

fn tp(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_tp")).args(args).output().unwrap()
}

/// Kills the process if the test fails in between.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
    }
}

fn wait_for(what: &str, printed: impl Fn() -> String, mut ready: impl FnMut() -> bool) {
    let started = Instant::now();
    while !ready() {
        assert!(started.elapsed() < Duration::from_secs(60), "waited for {what}\n{}", printed());
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Asks it to stop as a service manager would, and checks that it ends in an orderly way.
fn stop(mut running: Running, printed: impl Fn() -> String) {
    let id = running.0.id().to_string();
    assert!(Command::new("kill").args(["-TERM", &id]).status().unwrap().success());
    let mut code = None;
    wait_for("the end", &printed, || {
        code = running.0.try_wait().unwrap();
        code.is_some()
    });
    assert!(code.unwrap().success(), "{}", printed());
}

/// Runs `tp run` until `ready`, and returns the process and the file with what it printed.
fn start_and_wait(config: &Path, what: &str, ready: impl FnMut() -> bool) -> (Running, PathBuf) {
    let output = config.with_extension("out");
    let mut command = Command::new(env!("CARGO_BIN_EXE_tp"));
    command.args(["run", "--config", config.to_str().unwrap()]);
    command.stdout(std::fs::File::create(&output).unwrap());
    let running = Running(command.spawn().unwrap());
    wait_for(what, || std::fs::read_to_string(&output).unwrap(), ready);
    (running, output)
}

/// Runs `tp run` until `ready`, stops it, and returns what it printed.
fn run_until(config: &Path, what: &str, ready: impl FnMut() -> bool) -> String {
    let (running, output) = start_and_wait(config, what, ready);
    let printed = || std::fs::read_to_string(&output).unwrap();
    stop(running, printed);
    printed()
}

/// A configuration for BTCUSDT that connects to servers in this process.
fn configure(dir: &Path, noon: TsNs, more: &str) -> PathBuf {
    configure_with(Trades { start: SystemClock.now() }, dir, noon, more)
}

fn configure_with(trades: Trades, dir: &Path, noon: TsNs, more: &str) -> PathBuf {
    let config = dir.join("tp.toml");
    let text = format!(
        "root = \"data\"\n[[feeds]]\nvenue = \"binance_usdm\"\nsymbols = [\"BTCUSDT\"]\nwebsocket = \"{}\"\nrest = \"{}\"\n{more}",
        websocket_server(trades),
        rest_server(noon, trades)
    );
    std::fs::write(&config, text).unwrap();
    config
}

/// As in `tp run | head -1`, or if the program that takes the output has crashed.
#[test]
fn it_goes_on_if_nobody_reads_its_output_any_more() {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    it_goes_on_with(writer);
}

/// As in a terminal after Ctrl-S. Whoever prints waits.
#[test]
fn it_goes_on_if_its_output_is_paused() {
    let (reader, writer) = std::io::pipe().unwrap();
    let mut other = writer.try_clone().unwrap();
    std::thread::spawn(move || other.write_all(&[b'\n'; 1 << 20]));
    it_goes_on_with(writer);
    drop(reader);
}

fn it_goes_on_with(output: std::io::PipeWriter) {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let noon = yesterday(&data.join("journal"));
    let config = configure(dir.path(), noon, "");
    let mut command = Command::new(env!("CARGO_BIN_EXE_tp"));
    command.args(["run", "--config", config.to_str().unwrap()]).stdout(output);
    let running = Running(command.spawn().unwrap());
    let finished = data.join(format!("store/status/venue=binance_usdm/date={}.json", noon.day()));
    let nothing = || String::new();
    wait_for("yesterday to be finished", nothing, || finished.exists());
    let size = || {
        let today = *list_days(&data.join("journal"), TRADES).unwrap().last().unwrap();
        let segments = DayFiles::new(&data.join("journal"), TRADES, today).segments().unwrap();
        segments.iter().map(|s| s.metadata().unwrap().len()).sum::<u64>()
    };
    let before = size();
    wait_for("more data", nothing, || size() > before);
    stop(running, nothing);
}

/// In the order in which the connections are opened.
const JOURNALS: [&str; 4] =
    [TRADES, "binance_usdm_public_ws", "binance_usdm_market_ws.b", "binance_usdm_public_ws.b"];

fn entries(journal: &Path, endpoint: &str, day: UtcDay) -> Vec<JournalEntry> {
    let segments = DayFiles::new(journal, endpoint, day).segments().unwrap();
    segments.iter().flat_map(|path| SegmentReader::open(path).unwrap().map(Result::unwrap)).collect()
}

fn signals(journal: &Path, endpoint: &str, day: UtcDay) -> Vec<Signal> {
    let signal = |entry| match entry {
        JournalEntry::Signal(signal) => Some(signal),
        JournalEntry::Frame(_) => None,
    };
    entries(journal, endpoint, day).into_iter().filter_map(signal).collect()
}

/// The IDs of the trades in all messages of a journal.
fn trade_ids(journal: &Path, endpoint: &str) -> Vec<u64> {
    let mut ids = vec![];
    for entry in
        list_days(journal, endpoint).unwrap().into_iter().flat_map(|day| entries(journal, endpoint, day))
    {
        let JournalEntry::Frame(RawFrame { payload, .. }) = entry else { continue };
        let text = String::from_utf8(payload).unwrap();
        ids.extend(
            text.split(r#""a":"#).skip(1).map(|rest| rest[..rest.find(',').unwrap()].parse::<u64>().unwrap()),
        );
    }
    ids
}

/// Checks the start of every process: first it is written to all journals, then one connection after the other is
/// opened.
fn check_starts(journal: &Path, day: UtcDay, processes: usize) {
    let of_journals = JOURNALS.map(|endpoint| signals(journal, endpoint, day));
    let is_start = |s: &Signal| matches!(s.kind, SignalKind::ProcessStart { .. });
    let mut all = of_journals.concat();
    all.sort_by_key(|s| s.ts_recv);
    let starts = all.chunk_by(|a, b| is_start(a) == is_start(b)).filter(|run| is_start(&run[0]));
    assert_eq!(starts.map(<[Signal]>::len).collect::<Vec<_>>(), vec![JOURNALS.len(); processes]);
    for (n, signals) in of_journals.iter().enumerate() {
        for pair in signals.windows(2).filter(|pair| is_start(&pair[0]) && !is_start(&pair[1])) {
            assert!(pair[1].ts_recv >= pair[0].ts_recv.plus_s(2 * n as i64), "{}: {pair:?}", JOURNALS[n]);
        }
    }
}

/// The process before was killed, and the exchange went on. That one also collected from OKX.
#[test]
fn it_requests_what_was_traded_in_between_and_shows_its_connections() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let journal = data.join("journal");
    let noon = yesterday(&journal);
    let config = configure(dir.path(), noon, "");
    let alert = r#"{"ts":1,"key":"okx_ws streams","state":"raised","text":"no connection"}"#;
    std::fs::write(data.join("alerts.jsonl"), format!("{alert}\n")).unwrap();
    let mut shown = String::new();
    run_until(&config, "the trades in between", || {
        let output = tp(&["status", "--root", data.to_str().unwrap()]);
        shown = String::from_utf8(output.stdout).unwrap();
        output.status.success() && shown.contains(", last: ") && shown.contains("market      b  up")
    });
    for line in ["tp run: collecting since", "binance_usdm public      a  up", "with a connection: 3 of 3"] {
        assert!(shown.contains(line), "{shown}");
    }
    let alerts = std::fs::read_to_string(data.join("alerts.jsonl")).unwrap();
    assert!(alerts.contains(r#""key":"okx_ws streams","state":"resolved""#), "{alerts}");
    let first = trade_ids(&journal, TRADES).into_iter().find(|id| *id >= FIRST_ID).unwrap();
    let mut requested = trade_ids(&journal, "binance_usdm_refill");
    requested.sort();
    assert!(first > FIRST_ID && requested.into_iter().eq(FIRST_ID..first));
}

/// Binance sends only changes. The ask is in the answer to the request for the whole book, and nowhere else.
#[test]
fn the_order_book_is_complete_although_the_stream_has_only_changes() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let config = configure(dir.path(), SystemClock.now(), "depth = true\n");
    let received = |is_wanted: fn(&Origin) -> bool| {
        let (journal, today) = (data.join("journal"), SystemClock.now().day());
        let entries = entries(&journal, "binance_usdm_depth_ws", today).into_iter();
        let frames = entries.filter_map(|entry| match entry {
            JournalEntry::Frame(frame) if is_wanted(&frame.origin) => Some(frame.ts_recv),
            _ => None,
        });
        frames.collect::<Vec<_>>()
    };
    let mut at = SystemClock.now();
    run_until(&config, "changes after the whole book", || {
        let whole = received(|origin| matches!(origin, Origin::Rest { .. }));
        at = whole.first().map_or(at, |arrived| arrived.plus_ms(500));
        !whole.is_empty() && received(|origin| matches!(origin, Origin::Ws { .. })).last() > Some(&at)
    });
    let (root, day) = (data.to_str().unwrap(), at.day().to_string());
    let closed = tp(&["close", "--root", root, "--venue", "binance_usdm", "--day", &day, "--seal"]);
    assert!(closed.status.success(), "{}", String::from_utf8_lossy(&closed.stderr));
    let shown = tp(&["book", "--root", root, "binance_usdm", "BTCUSDT", &at.to_string()]);
    let text = String::from_utf8(shown.stdout).unwrap();
    let level: Vec<&str> = text.lines().nth(2).unwrap_or_default().split_whitespace().collect();
    assert_eq!([&level[1..3], &level[3..]], [["100", "|"], ["101", "7"]], "{text}");
}

const REFILL: &str = "binance_usdm_refill";

/// Kills `tp run` while both connections deliver trades. Returns how long before that the first trade was made
/// that is in no journal.
fn kill_while_collecting(config: &Path, journal: &Path, trades: Trades) -> i64 {
    let newest = |endpoint: &str| trade_ids(journal, endpoint).last().copied().unwrap_or(0);
    let lines = [TRADES, "binance_usdm_market_ws.b"];
    let enough = trades.after(SystemClock.now().plus_s(3));
    let (mut running, _) = start_and_wait(config, "trades on both connections", || {
        lines.iter().all(|line| newest(line) > enough)
    });
    // The files have just grown. Without another write in this time, too much would be lost.
    std::thread::sleep(Duration::from_millis(2_500));
    let killed = SystemClock.now();
    running.0.kill().unwrap();
    assert_eq!(running.0.wait().unwrap().signal(), Some(9));
    killed.since(trades.when(lines.map(newest).into_iter().max().unwrap() + 1))
}

/// `docs/collecting.md` says that a crash costs up to about 2 seconds, and that the trades are requested then.
#[test]
fn a_kill_loses_about_two_seconds_and_the_next_process_gets_their_trades() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let journal = data.join("journal");
    let trades = Trades { start: SystemClock.now() };
    let config = configure_with(trades, dir.path(), trades.start, "");
    // A slow machine can be late once, but not every time.
    let mut lost = (0..5).map(|_| kill_while_collecting(&config, &journal, trades));
    assert!(lost.any(|ns| ns < 2 * time::NS_PER_S));

    let restarted = SystemClock.now();
    let all = || JOURNALS.into_iter().chain([REFILL]).flat_map(|name| trade_ids(&journal, name));
    let whole = |ids: BTreeSet<u64>| ids.last().unwrap() - ids.first().unwrap() + 1 == ids.len() as u64;
    run_until(&config, "all trades since the first one", || {
        all().any(|id| trades.when(id) > restarted) && whole(all().collect())
    });

    for endpoint in JOURNALS {
        seal_days(&journal, endpoint, SystemClock.now().day().next(), &|| false).unwrap();
    }
    let job = DailyJob {
        journal_root: &journal,
        store_root: &data.join("store"),
        venue: Venue::BinanceUsdm,
        endpoints: &JOURNALS,
        bars_endpoint: "binance_usdm_bars",
        backfill_endpoint: "binance_usdm_backfill",
        instruments_endpoint: "binance_usdm_instruments",
        symbols: &["BTCUSDT".into()],
        quiet_ns: 60 * time::NS_PER_S,
        replica: None,
        raw_days: None,
    };
    let catalog = Catalog::new(data.join("store"));
    let mut stored = vec![];
    for day in job.due().unwrap() {
        job.finish(day, None).unwrap();
        let symbol = Symbol::from("BTCUSDT");
        let received = catalog.rows::<Arrived<Trade>>(Venue::BinanceUsdm, day, &symbol).unwrap();
        stored.extend(received.map(|row| row.unwrap().row.trade_id));
        let requested = catalog.rows::<Backfilled>(Venue::BinanceUsdm, day, &symbol).unwrap();
        stored.extend(requested.map(|row| row.unwrap().0.trade_id));
    }
    stored.sort();
    assert!(!stored.is_empty() && stored.into_iter().eq(all().collect::<BTreeSet<_>>()));
}

/// Sends trades of BTC-USDT-SWAP, and refuses the other symbol.
fn okx_websocket_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("ws://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            std::thread::spawn(move || -> Result<(), tungstenite::Error> {
                let mut socket =
                    tungstenite::accept(stream?).map_err(|_| tungstenite::Error::ConnectionClosed)?;
                socket.read()?;
                for channel in ["trades", "bbo-tbt", "mark-price", "funding-rate"] {
                    let answers = [
                        format!(
                            r#"{{"event":"subscribe","arg":{{"channel":"{channel}","instId":"BTC-USDT-SWAP"}},"connId":"a4d3ae55"}}"#
                        ),
                        format!(
                            r#"{{"event":"error","code":"60018","msg":"Wrong URL or channel:{channel},instId:TYPO-USDT-SWAP doesn't exist.","connId":"a4d3ae55"}}"#
                        ),
                    ];
                    answers.into_iter().try_for_each(|text| socket.send(Message::text(text)))?;
                }
                for id in 1.. {
                    let ms = SystemClock.now().ms();
                    socket.send(Message::text(format!(
                        r#"{{"arg":{{"channel":"trades","instId":"BTC-USDT-SWAP"}},"data":[{{"instId":"BTC-USDT-SWAP","tradeId":"{id}","px":"100","sz":"1","side":"buy","ts":"{ms}"}}]}}"#
                    )))?;
                    std::thread::sleep(Duration::from_millis(20));
                }
                Ok(())
            });
        }
    });
    address
}

/// Allows no request for an hour.
fn closed_rest_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let _ = stream.read(&mut [0; 4_096]).unwrap();
            let head = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 3600\r\nContent-Length: 0\r\n";
            write!(stream, "{head}Connection: close\r\n\r\n").unwrap();
        }
    });
    address
}

/// Neither the contract sizes nor a symbol that the exchange refuses may hold up the others, or the end.
#[test]
fn okx_is_collected_while_it_allows_no_requests_and_refuses_a_symbol() {
    let dir = tempfile::tempdir().unwrap();
    let (data, config) = (dir.path().join("data"), dir.path().join("tp.toml"));
    let text = format!(
        "root = \"data\"\n[[feeds]]\nvenue = \"okx\"\nsymbols = [\"BTC-USDT-SWAP\", \"TYPO-USDT-SWAP\"]\nwebsocket = \"{}\"\nrest = \"{}\"\n",
        okx_websocket_server(),
        closed_rest_server()
    );
    std::fs::write(&config, text).unwrap();
    let shown = || String::from_utf8(tp(&["status", "--root", data.to_str().unwrap()]).stdout).unwrap();
    let lines = |name| std::fs::read_to_string(data.join(name)).unwrap_or_default();
    let printed = run_until(&config, "an alert about the refused symbol", || {
        lines("alerts.jsonl").contains(r#""key":"okx_ws subscription","state":"raised""#)
            && shown().contains("with a connection: 4 of 8, none for")
            && shown().contains("okx/trades/TYPO-USDT-SWAP")
    });
    for line in ["okx_ws subscription", "okx_ws.b subscription", "okx_ws contract sizes"] {
        assert!(printed.contains(line), "{printed}");
    }
    let of_trades = |endpoint| {
        let today = *list_days(&data.join("journal"), endpoint).unwrap().last().unwrap();
        let messages = entries(&data.join("journal"), endpoint, today).into_iter();
        messages.filter(|e| matches!(e, JournalEntry::Frame(f) if f.payload.ends_with(b"}]}"))).count()
    };
    assert!(["okx_ws", "okx_ws.b"].into_iter().all(|endpoint| of_trades(endpoint) > 10));
    assert!(shown().contains("tp run: not running since"), "it has just ended: {}", shown());
}

/// The order book was collected until the process of yesterday ended, and `depth` is not set any more.
#[test]
fn yesterday_is_finished_after_the_order_book_was_switched_off() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let noon = yesterday(&data.join("journal"));
    for endpoint in ["binance_usdm_depth_ws", "binance_usdm_depth_ws.b"] {
        let mut writer = JournalWriter::new(&data.join("journal"), endpoint, JournalConfig::default());
        let streams = vec![StreamKey::new(Venue::BinanceUsdm, Channel::Depth, "BTCUSDT")];
        for kind in [SignalKind::ProcessStart { streams }, SignalKind::Connected { conn: 1 }] {
            writer.append(&JournalEntry::Signal(Signal { ts_recv: noon, kind })).unwrap();
        }
    }
    let config = configure(dir.path(), noon, "daily_requests = false\n");
    let finished = data.join(format!("store/status/venue=binance_usdm/date={}.json", noon.day()));
    run_until(&config, "yesterday to be finished", || finished.exists());
    let is_sealed = |day| DayFiles::new(&data.join("journal"), "binance_usdm_depth_ws", day).is_sealed();
    let days = list_days(&data.join("journal"), "binance_usdm_depth_ws").unwrap();
    assert!(days.len() == 2 && days.into_iter().all(is_sealed), "its end is in the journal of today");
}

#[test]
fn it_finishes_yesterday_stops_on_a_signal_and_continues_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (data, replica) = (dir.path().join("data"), dir.path().join("replica"));
    std::fs::create_dir(&replica).unwrap();
    let journal = data.join("journal");
    let noon = yesterday(&journal);
    rules_of_yesterday(&data.join("store"), noon);
    let config = configure(dir.path(), noon, "[replica]\npath = \"replica\"\n");
    assert!(tp(&["check", "--config", config.to_str().unwrap()]).status.success());

    let finished = data.join(format!("store/status/venue=binance_usdm/date={}.json", noon.day()));
    let output = config.with_extension("out");
    let first = run_until(&config, "yesterday to be finished and the rules of today", || {
        let printed = std::fs::read_to_string(&output).unwrap();
        finished.exists() && printed.contains("binance_usdm BTCUSDT: tick 0.1 -> 0.01\n")
    });
    assert!(first.contains("bars = official 1 of 1"), "{first}");
    assert!(replica.join(format!("manifest/bars/venue=binance_usdm/date={}.r1.json", noon.day())).exists());

    let today = *list_days(&journal, TRADES).unwrap().last().unwrap();
    let segments = || DayFiles::new(&journal, TRADES, today).segments().unwrap();
    let before = segments().len();
    run_until(&config, "more data", || {
        segments().last().unwrap().metadata().unwrap().len() > 0 && segments().len() > before
    });

    check_starts(&journal, today, 2);

    let root = data.to_str().unwrap();
    let day = today.to_string();
    let of_day = |command: &str, more: &[&str]| {
        let args = [&[command, "--root", root, "--venue", "binance_usdm", "--day", &day], more].concat();
        let output = tp(&args);
        (output.status.success(), String::from_utf8_lossy(&output.stdout).into_owned())
    };
    let (closed, text) = of_day("close", &[]);
    assert!(!closed && text.contains("--seal"), "{text}");
    assert!(of_day("close", &["--seal"]).0);
    let (checked, text) = of_day("incidents", &[]);
    assert!(!checked && text.contains("not checked yet"), "{text}");
    let status = String::from_utf8_lossy(&tp(&["status", "--root", root]).stdout).into_owned();
    assert!(status.contains(&noon.day().to_string()), "{status}");
}
