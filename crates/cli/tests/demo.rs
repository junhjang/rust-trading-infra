//! Runs the whole demo twice. Every check must pass, and both reports must be the same bytes.

#![allow(clippy::unwrap_used)]

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

fn demo(out: &Path, seed: &str) -> Output {
    tp(&["demo", "--seed", seed, "--out", out.to_str().unwrap()])
}

fn tp(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_tp")).args(args).output().unwrap()
}

#[test]
fn every_claim_holds_and_the_report_is_the_same_bytes_every_time() {
    let dir = tempfile::tempdir().unwrap();
    let outs = [dir.path().join("one"), dir.path().join("two")];
    let results = std::thread::scope(|scope| {
        let runs: Vec<_> = outs.iter().map(|out| scope.spawn(|| demo(out, "7"))).collect();
        runs.into_iter().map(|r| r.join().unwrap()).collect::<Vec<_>>()
    });
    for result in &results {
        let text = String::from_utf8_lossy(&result.stdout);
        assert!(result.status.success(), "{text}{}", String::from_utf8_lossy(&result.stderr));
        assert!(!text.contains("[FAIL]"));
    }
    let report = |out: &Path| fs::read(out.join("report.json")).unwrap();
    assert!(report(&outs[0]) == report(&outs[1]));
    assert!(fs::read(outs[0].join("replay.txt")).unwrap() == fs::read(outs[1].join("replay.txt")).unwrap());
}

/// With this seed, a trade just before midnight arrives after midnight. The other commands work on the directory left
/// by the demo.
#[test]
fn another_seed_holds_too_and_the_folder_can_be_operated() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let result = demo(&out, "8");
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stdout));

    let root = out.to_str().unwrap();
    let of_day = |command| tp(&[command, "--root", root, "--venue", "okx", "--day", "2026-01-05"]);
    let text = |result: &Output| String::from_utf8_lossy(&result.stdout).into_owned();
    let again = of_day("close");
    assert!(again.status.success() && text(&again).contains("unchanged"), "{}", text(&again));
    let incidents = of_day("incidents");
    assert!(incidents.status.success(), "{}", text(&incidents));
    for what in ["no connection", "collector restarted", "trades skipped", "\n3 incidents."] {
        assert!(text(&incidents).contains(what), "{}", text(&incidents));
    }
    let at_once = text(&incidents).lines().filter(|line| line.contains(" in 0.")).count();
    assert_eq!(at_once, 3, "the missed trades came back in less than a second: {}", text(&incidents));
    let status = tp(&["status", "--root", root]);
    assert!(status.status.success() && text(&status).contains("bars = official"), "{}", text(&status));
    look_at_the_dashboard(root);
    fs::remove_dir_all(out.join("journal/okx_ws/date=2026-01-05")).unwrap();
    let too_late = of_day("close");
    assert_eq!(too_late.status.code(), Some(1));
    assert!(text(&too_late).contains("have been deleted"), "{}", text(&too_late));
    assert!(tp(&["verify", "--root", root]).status.success());

    let damaged = walk(&out.join("store/normalized")).pop().unwrap();
    fs::write(&damaged, "damaged").unwrap();
    let verify = tp(&["verify", "--root", root]);
    assert_eq!(verify.status.code(), Some(1));
    assert!(text(&verify).contains(damaged.file_name().unwrap().to_str().unwrap()));
}

fn walk(dir: &Path) -> Vec<PathBuf> {
    let paths = fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
    paths.flat_map(|p| if p.is_dir() { walk(&p) } else { vec![p] }).collect()
}

#[test]
fn a_folder_the_demo_did_not_make_is_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let mine = dir.path().join("precious file.txt");
    fs::write(&mine, "content").unwrap();
    assert_eq!(demo(dir.path(), "7").status.code(), Some(2));
    assert_eq!(fs::read_to_string(&mine).unwrap(), "content");
}

#[test]
fn connecting_to_an_exchange_needs_live() {
    assert_eq!(tp(&["collect"]).status.code(), Some(2));
}

#[test]
fn a_burst_of_market_data_holds_its_checks() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let burst = || tp(&["burst", "--orders", "300", "--waiting", "20000", "--out", out.to_str().unwrap()]);
    let result = burst();
    let text = String::from_utf8_lossy(&result.stdout).into_owned();
    assert!(result.status.success(), "{text}{}", String::from_utf8_lossy(&result.stderr));
    assert_eq!(text.matches("[ OK ]").count(), 3, "{text}");
    assert_eq!(burst().status.code(), Some(2), "there is a journal already");
}

#[test]
fn a_burst_that_would_measure_nothing_or_take_all_memory_is_refused() {
    // With the orders that are not counted, the large numbers are 0 and 1 beyond the range of the type.
    let wrong = [
        ["--orders", "0"],
        ["--orders", "18446744073709550616"],
        ["--orders", "18446744073709550617"],
        ["--feeds", "0"],
        ["--waiting", "0"],
        ["--waiting", "1000001"],
    ];
    for [option, value] in wrong {
        let result = tp(&["burst", option, value]);
        assert_eq!((result.status.code(), &result.stdout[..]), (Some(2), &b""[..]), "{option} {value}");
    }
}

/// Paper trading throws its core away halfway. Feeding the recorded inputs again gives the same orders.
#[test]
fn paper_trading_can_be_fed_again() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let paper = tp(&["paper", "--seconds", "8", "--out", out.to_str().unwrap()]);
    assert!(paper.status.success(), "{}", String::from_utf8_lossy(&paper.stdout));
    let again = tp(&["rerun", "--out", out.to_str().unwrap()]);
    let text = String::from_utf8_lossy(&again.stdout).into_owned();
    assert!(again.status.success() && text.contains("2 starts"), "{text}");

    let latency = tp(&["latency", "--out", out.to_str().unwrap()]);
    let text = String::from_utf8_lossy(&latency.stdout).into_owned();
    assert!(latency.status.success() && text.contains("simulated"), "{text}");
    for stage in ["feed trades", "feed quotes", "wait", "core", "order", "ack", "round trip"] {
        let row = text.lines().find(|line| line.starts_with(stage)).unwrap_or_default();
        assert!(row.contains(" us") || row.contains(" ms"), "{stage}:\n{text}");
    }
    // The simulated exchange answers 1 ms after it handled a request.
    let ack = text.lines().find(|line| line.starts_with("ack")).unwrap();
    assert!(!ack.contains(" us") && !ack.contains(" ns"), "{text}");
    assert_eq!(tp(&["latency", "--out", dir.path().to_str().unwrap()]).status.code(), Some(2));
    let itself = |ratio| {
        let out = out.to_str().unwrap();
        tp(&["latency", "--out", out, "--against", out, "--slow-ratio", ratio]).status.code()
    };
    assert_eq!([itself("1.01"), itself("1")], [Some(0), Some(1)]);
}

/// The demo stores BTCUSDT, whose lot size is 0.001.
/// Its pages show the numbers of `tp status` and `tp incidents`.
fn look_at_the_dashboard(root: &str) {
    let mut dashboard = Command::new(env!("CARGO_BIN_EXE_tp"))
        .args(["dashboard", "--root", root, "--port", "0"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(dashboard.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let address = line.split(' ').next().unwrap().strip_prefix("http://").unwrap().to_string();
    // Browsers open connections and leave them.
    let _unused = TcpStream::connect(&address).unwrap();
    let page = |path: &str| {
        let mut stream = TcpStream::connect(&address).unwrap();
        write!(stream, "GET {path} HTTP/1.1\r\nHost: {address}\r\n\r\n").unwrap();
        let mut page = String::new();
        stream.read_to_string(&mut page).unwrap();
        page
    };
    let overview = page("/");
    let day = page("/okx/2026-01-05");
    let nothing = page("/okx/2020-01-01");
    dashboard.kill().unwrap();
    dashboard.wait().unwrap();

    let status = tp(&["status", "--root", root]);
    let status = String::from_utf8_lossy(&status.stdout);
    assert!(overview.starts_with("HTTP/1.1 200 OK"), "{overview}");
    let okx = status.lines().find(|line| line.starts_with("okx") && line.contains("2026-01-05")).unwrap();
    let cells = okx.split("  ").map(str::trim).filter(|cell| cell.contains(" of "));
    for cell in cells.chain(["href=\"/okx/2026-01-05\"", "ethereum USDT"]) {
        assert!(overview.contains(cell), "{cell} is not in {overview}");
    }
    assert!(day.contains("no connection") && day.contains("BTC-USDT-SWAP") && day.contains("<path"), "{day}");
    assert!(nothing.starts_with("HTTP/1.1 404"), "{nothing}");
}

#[test]
fn a_backtest_without_data_or_with_refused_orders_does_not_pass_for_a_result() {
    let dir = tempfile::tempdir().unwrap();
    assert!(demo(&dir.path().join("out"), "7").status.success());
    let text = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../backtest.toml")).unwrap();
    let backtest = |name: &str, before: &str, after: &str| {
        assert!(text.contains(before));
        let config = dir.path().join(name).with_extension("toml");
        fs::write(&config, text.replace("demo-out", "out").replace(before, after)).unwrap();
        let results = config.with_extension("jsonl");
        tp(&["backtest", "--config", config.to_str().unwrap(), "--out", results.to_str().unwrap()])
    };
    let unknown = backtest("unknown", "BTCUSDT", "NOTSTORED");
    let error = String::from_utf8_lossy(&unknown.stderr).into_owned();
    assert_eq!(unknown.status.code(), Some(2), "{error}");
    assert!(error.contains("NOTSTORED") && error.contains("2026-01-05"), "{error}");

    // The second time, the runs are read from the results file.
    for _ in 0..2 {
        let refused = backtest("refused", "size = \"0.05\"", "size = \"0.0505\"");
        let table = String::from_utf8_lossy(&refused.stdout).into_owned();
        assert_eq!(refused.status.code(), Some(1), "{table}");
        let line = table.lines().find(|line| line.starts_with("Orders refused"));
        assert!(line.is_some_and(|line| line.ends_with(" off the lot size")), "{table}");
    }
}

/// The P&L of a day that was collected without mark prices is without funding, and the table must say so.
#[test]
fn a_backtest_says_which_funding_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    assert!(demo(&dir.path().join("out"), "7").status.success());
    let (config, results) = (dir.path().join("backtest.toml"), dir.path().join("results.jsonl"));
    let text = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../backtest.toml")).unwrap();
    fs::write(&config, text.replace("demo-out", "out")).unwrap();
    let notes = || {
        let paths = [&config, &results].map(|p| p.to_str().unwrap());
        let output = tp(&["backtest", "--config", paths[0], "--out", paths[1]]);
        let shown = String::from_utf8(output.stdout).unwrap();
        let of_funding =
            |line: &&str| line.contains(" is not stored.") || line.starts_with("No funding rate");
        shown.lines().filter(of_funding).map(str::to_string).collect::<Vec<_>>()
    };
    assert_eq!(notes(), [""; 0]);

    // The stream was not received, but the exchange listed its rates after the day.
    let manifest = |dataset: &str| {
        dir.path().join(format!("out/store/manifest/{dataset}/venue=binance_usdm/date=2026-01-05.json"))
    };
    let mut market: serde_json::Value =
        serde_json::from_slice(&fs::read(manifest("market")).unwrap()).unwrap();
    market["files"].as_array_mut().unwrap().retain(|file| file["table"] != "marks");
    fs::write(manifest("market"), market.to_string()).unwrap();
    let missing = notes();
    assert!(
        missing.len() == 1 && missing[0].contains(" times in all 9 runs together, a position"),
        "{missing:?}"
    );

    // Nothing at all is known, as if `tp collect` had received only trades and quotes.
    fs::remove_file(manifest("funding")).unwrap();
    let missing = notes();
    assert!(
        missing.len() == 1 && missing[0].contains("1 of 1 days (the first is 2026-01-05)"),
        "{missing:?}"
    );
}

/// Finished runs are kept, and a run that was cut off while it was written is made again.
#[test]
fn a_backtest_goes_on_where_it_stopped() {
    let dir = tempfile::tempdir().unwrap();
    assert!(demo(&dir.path().join("out"), "7").status.success());
    let (config, results) = (dir.path().join("backtest.toml"), dir.path().join("results.jsonl"));
    let text = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../backtest.toml")).unwrap();
    fs::write(&config, text.replace("demo-out", "out")).unwrap();
    let backtest = || {
        let paths = [&config, &results].map(|p| p.to_str().unwrap());
        let output = tp(&["backtest", "--config", paths[0], "--out", paths[1]]);
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        String::from_utf8(output.stdout).unwrap()
    };
    let table = |output: &str| output.split_once("\n\n").unwrap().1.to_string();
    let first = backtest();
    assert!(first.contains("9 runs, 0 of them already"), "{first}");

    let mut bytes = fs::read(&results).unwrap();
    bytes.truncate(bytes.len() - 10);
    fs::write(&results, bytes).unwrap();
    let second = backtest();
    assert!(second.contains("9 runs, 8 of them already"), "{second}");
    assert_eq!(table(&first), table(&second));
    assert!(backtest().contains("9 runs, 9 of them already"));

    // The files of other symbols are not read.
    let others = walk(dir.path()).into_iter().filter(|path| path.to_string_lossy().contains("/XYZUSDT-"));
    let damaged = others.map(|path| fs::write(path, "damaged").unwrap()).count();
    assert!(damaged >= 3, "{damaged}");
    fs::remove_file(&results).unwrap();
    assert_eq!(table(&first), table(&backtest()));
}
