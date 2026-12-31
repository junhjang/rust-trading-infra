//! `tp fetch` as a process, with a simulated node and central bank behind real HTTP.
#![cfg(feature = "tls")]
#![allow(clippy::unwrap_used)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use tp_collector::{Http, HttpResponse};
use tp_schema::{TableSpec, UtcDay};
use tp_sources::simulated::{SimBank, SimNode};
use tp_store::{Check, SourceDay, SourceId, SourceRows};
use tp_synth::SimClock;

const DAY: UtcDay = UtcDay(20_458); // 2026-01-05

/// Answers requests as long as the test runs. Returns its address.
fn serve(make: impl FnOnce() -> Box<dyn Http> + Send + 'static) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        let mut http = make();
        for stream in listener.incoming() {
            let mut reader = BufReader::new(stream.unwrap());
            // One connection can have several requests.
            while let Some((path, length)) = read_head(&mut reader) {
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let request = if length > 0 { String::from_utf8(body).unwrap() } else { path };
                let answer = http.get(&request).unwrap();
                let head =
                    format!("HTTP/1.1 {} X\r\nContent-Length: {}\r\n\r\n", answer.status, answer.body.len());
                let stream = reader.get_mut();
                stream.write_all(head.as_bytes()).and_then(|()| stream.write_all(&answer.body)).unwrap();
            }
        }
    });
    address
}

/// The path and the length of the body.
fn read_head(reader: &mut impl BufRead) -> Option<(String, usize)> {
    let (mut path, mut length) = (None, 0);
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).ok()? == 0 {
            return None;
        }
        let line = line.trim_end();
        if line.is_empty() {
            return path.map(|path| (path, length));
        }
        path = path.or_else(|| line.split(' ').nth(1).map(str::to_string));
        if let Some((name, value)) = line.split_once(": ")
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.parse().unwrap();
        }
    }
}

fn tp(dir: &Path, args: &[&str]) -> (Output, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_tp")).args(args).current_dir(dir).output().unwrap();
    let text = [&output.stdout[..], &output.stderr[..]].concat();
    (output, String::from_utf8(text).unwrap())
}

/// A push service that keeps what it gets. It refuses the first request.
struct Phone(Arc<Mutex<Vec<String>>>);

impl Http for Phone {
    fn get(&mut self, body: &str) -> Result<HttpResponse, String> {
        let mut got = self.0.lock().unwrap();
        got.push(body.into());
        Ok(HttpResponse { status: if got.len() == 1 { 503 } else { 200 }, ..Default::default() })
    }
}

fn setup() -> tempfile::TempDir {
    let node = serve(|| Box::new(SimNode::new(7, DAY, SimClock::starting_at(DAY.end().plus_s(3_000)))));
    let bank = serve(|| Box::new(SimBank::new(7, DAY.next())));
    let dir = tempfile::tempdir().unwrap();
    let config = format!(
        "root = \"data\"\n[[sources]]\nkind = \"token_supply\"\ntokens = [\"USDT\", \"USDC\"]\nrpc = \"{node}\"\n\
         requests_per_second = 1000\n[[sources]]\nkind = \"fx_rates\"\ncurrencies = [\"USD\", \"KRW\"]\nurl = \"{bank}\"\n"
    );
    std::fs::write(dir.path().join("sources.toml"), config).unwrap();
    dir
}

#[test]
fn a_day_is_fetched_checked_shown_and_made_again() {
    let dir = setup();
    let (output, text) = tp(dir.path(), &["fetch", "--day", "2026-01-05"]);
    assert!(output.status.success(), "{text}");
    let store = dir.path().join("data/store");
    let days = SourceDay::all(&store).unwrap();
    let names: Vec<_> = days.iter().map(|d| (d.table.as_str(), d.item.as_str(), d.day)).collect();
    assert_eq!(
        names,
        [("fx_rates", "EUR", DAY), ("token_supply", "USDC", DAY), ("token_supply", "USDT", DAY)]
    );
    assert!(days.iter().all(|day| matches!(day.check, Check::Passed(_))), "{days:?}");

    let (output, text) = tp(dir.path(), &["status", "--root", "data"]);
    assert!(output.status.success(), "{text}");
    let usdc = text.lines().find(|line| line.starts_with("ethereum USDC")).unwrap();
    assert!(usdc.contains("2026-01-05") && usdc.contains("ok: the events add up"), "{text}");
    let (_, text) = tp(dir.path(), &["verify", "--root", "data"]);
    assert_eq!(text, "3 files checked, 0 days with mismatches\n");
    let (_, text) = tp(dir.path(), &["sql", "--root", "data"]);
    assert!(text.contains("VIEW token_supply") && text.contains("VIEW fx_rates"), "{text}");

    std::fs::remove_dir_all(&store).unwrap();
    let (output, text) = tp(dir.path(), &["fetch", "--day", "2026-01-05", "--rebuild"]);
    assert!(output.status.success(), "{text}");
    assert_eq!(SourceDay::all(&store).unwrap(), days);
}

#[test]
fn a_source_that_does_not_answer_is_named_and_the_others_go_on() {
    let dir = setup();
    let path = dir.path().join("sources.toml");
    let nobody = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let config = std::fs::read_to_string(&path).unwrap();
    let node = config.split("rpc = \"").nth(1).unwrap().split('"').next().unwrap();
    std::fs::write(&path, config.replace(node, &format!("http://{nobody}/secret-key"))).unwrap();
    let (output, text) = tp(dir.path(), &["fetch", "--day", "2026-01-05"]);
    assert_eq!(output.status.code(), Some(1), "{text}");
    assert!(
        text.contains("ethereum USDT 2026-01-05 request:") && text.contains("ecb EUR 2026-01-05: 2 rows"),
        "{text}"
    );
    assert!(!text.contains("secret-key"), "{text}");
    let alerts = std::fs::read_to_string(dir.path().join("data/sources/alerts.jsonl")).unwrap();
    assert_eq!(alerts.lines().count(), 2, "one for each token: {alerts}");
    let (output, text) = tp(dir.path(), &["fetch", "--day", "2026-01-05", "--rebuild"]);
    assert_eq!(output.status.code(), Some(1), "{text}");
}

#[test]
fn an_alert_reaches_a_phone_although_the_first_attempt_is_refused() {
    let dir = setup();
    let got = Arc::new(Mutex::new(Vec::new()));
    let phone = Phone(got.clone());
    let phone = serve(|| Box::new(phone));
    let path = dir.path().join("sources.toml");
    let config = std::fs::read_to_string(&path).unwrap();
    let nobody = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let node = config.split("rpc = \"").nth(1).unwrap().split('"').next().unwrap();
    let config = config.replace(node, &format!("http://{nobody}")).replace(", \"USDC\"", "");
    std::fs::write(&path, format!("{config}[alerts]\nurl = \"{phone}/secret-key\"\n")).unwrap();
    let (output, text) = tp(dir.path(), &["fetch", "--day", "2026-01-05"]);
    assert_eq!(output.status.code(), Some(1), "{text}");
    let got = got.lock().unwrap();
    assert_eq!(got.len(), 2, "{got:?}");
    assert!(got[0] == got[1] && got[1].contains(" ALERT ethereum USDT: "), "{got:?}");
    assert!(!text.contains("secret-key"), "{text}");

    let config = config + "[alerts]\nformat = \"json\"\n";
    std::fs::write(&path, config).unwrap();
    let (output, text) = tp(dir.path(), &["fetch", "--day", "2026-01-05"]);
    assert_eq!(output.status.code(), Some(2), "{text}");
    assert!(text.contains("set `url`, or TP_ALERT_URL in the environment"), "{text}");
}

#[test]
fn an_alert_about_a_day_stays_until_that_day_is_right() {
    let dir = setup();
    let path = dir.path().join("sources.toml");
    let config = std::fs::read_to_string(&path).unwrap();
    let config = config
        .replace(&config[config.find("[[sources]]").unwrap()..config.rfind("[[sources]]").unwrap()], "");
    let bank = config.split("url = \"").nth(1).unwrap().split('"').next().unwrap();
    let nobody = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    std::fs::write(&path, config.replace(bank, &format!("http://{nobody}"))).unwrap();
    tp(dir.path(), &["fetch", "--day", "2026-01-05"]);
    let table = TableSpec::by_name("fx_rates").unwrap();
    let id = SourceId { table, source: "ecb".into(), item: "EUR".into() };
    let check = Check::Failed("a rate moved too much".into());
    let rows = SourceRows { rows: vec![], check, facts: Default::default() };
    SourceDay::commit(&dir.path().join("data/store"), &id, DAY, rows, vec![]).unwrap();

    std::fs::write(&path, config).unwrap();
    let is_open = |day: &str| {
        let (output, text) = tp(dir.path(), &["fetch", "--day", day]);
        assert!(output.status.success(), "{text}");
        let alerts = std::fs::read_to_string(dir.path().join("data/sources/alerts.jsonl")).unwrap();
        !alerts.lines().last().unwrap().contains("resolved")
    };
    assert!(is_open("2026-01-02"), "the day that is wrong is another one");
    assert!(!is_open("2026-01-05"));
}
