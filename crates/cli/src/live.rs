//! `tp collect --live`: receives public market data from an exchange for a while, and closes what it got.

use crate::collect::{NEEDS_TLS, News, Source, collect};
use crate::connections::{refuse_while_collecting, while_collecting};
use crate::operate::{QUIET_NS, endpoints_of, print_incidents, ws_endpoints};
use crate::print::Printer;
use crate::stop;
use crate::table::span;
use std::path::Path;
use tp_collector::{Clock, SystemClock};
use tp_journal::{DayFiles, list_days};
use tp_ops::{Completeness, Recovered};
use tp_schema::*;
use tp_store::{CloseOutcome, CloseReport, CloseRequest, close_day, is_current};

pub fn default_symbol(venue: Venue) -> &'static str {
    match venue {
        Venue::BinanceUsdm => "BTCUSDT",
        Venue::Okx => "BTC-USDT-SWAP",
    }
}

/// Continues in the same directory if it has an earlier recording.
pub fn run(out: &Path, source: Source, seconds: u64) -> Result<bool, String> {
    let instead = "Stop it first, or choose another directory with --out.";
    refuse_while_collecting(out, SystemClock.now(), instead)?;
    if !cfg!(feature = "tls") {
        return Err(NEEDS_TLS.into());
    }
    let symbols: Vec<_> = source.symbols.iter().map(ToString::to_string).collect();
    say!("Receiving {} {} for {seconds} seconds. Ctrl-C ends it earlier.", source.venue, symbols.join(", "));
    for connection in source.connections() {
        say!("  {} {}", connection.endpoint, connection.url);
    }
    let asked = stop::when_asked()?;
    let started = SystemClock.now();
    let until = started.plus_s(seconds as i64);
    let venue = source.venue;
    let printer = Printer::start(std::io::stderr());
    let tell = |endpoint: &str, news: News| match news {
        News::Connected | News::Renewed => {}
        News::Lost(why) | News::NoSizes(why) | News::NoBook(why) => {
            printer.line(format!("{endpoint}: {why}"))
        }
    };
    let done = || SystemClock.now() >= until || asked();
    let waits = while_collecting(out, || collect(&out.join("journal"), &[source], &done, &tell, &|_| None));
    printer.finish();
    let waits = waits?;
    let reports = close_all(out, venue)?;
    reports.iter().for_each(print_report);
    say!("\n{waits} waits on the journal. This is only what was received so far, not a full day.");
    Ok(all_well_since(started, &reports))
}

/// Whether anything about the market arrived since then, and every message could be read.
fn all_well_since(started: TsNs, reports: &[CloseReport]) -> bool {
    let mut rows = reports.iter().flat_map(|r| &r.manifest.files).filter(|file| file.symbol.is_some());
    let mut unparsed = reports.iter().flat_map(|r| &r.unparsed);
    rows.any(|file| file.last_ts >= Some(started)) && unparsed.all(|group| group.last < started)
}

/// Seals every day that was received, and closes the ones that changed.
fn close_all(out: &Path, venue: Venue) -> Result<Vec<CloseReport>, String> {
    let (journal, store) = (out.join("journal"), out.join("store"));
    let endpoints = ws_endpoints(&journal, venue)?;
    let endpoints = endpoints_of(&endpoints);
    let mut days = Vec::new();
    for endpoint in &endpoints {
        for day in list_days(&journal, endpoint).map_err(|e| e.to_string())? {
            let files = DayFiles::new(&journal, endpoint, day);
            if !files.is_sealed() {
                files.write_seal().map_err(|e| e.to_string())?;
            }
            days.push(day);
        }
    }
    days.sort();
    days.dedup();
    let mut reports = Vec::new();
    for day in days {
        let request = CloseRequest {
            journal_root: &journal,
            store_root: &store,
            endpoints: &endpoints,
            venue,
            day,
            quiet_ns: QUIET_NS,
        };
        if is_current(&request).map_err(|e| e.to_string())? {
            continue;
        }
        match close_day(&request).map_err(|e| e.to_string())? {
            CloseOutcome::Closed(report) => reports.push(*report),
            CloseOutcome::NotReady(why) => return Err(format!("cannot close {venue} {day}: {why}")),
        }
    }
    Ok(reports)
}

fn print_report(report: &CloseReport) {
    let CloseReport { manifest, stats, unparsed, .. } = report;
    say!(
        "\n{}: {} messages, {} rows, {} unparsed",
        manifest.day,
        stats.frames,
        stats.records,
        stats.unparsed
    );
    if let Some(damage) = manifest.damage() {
        say!("  {damage}");
    }
    for file in &manifest.files {
        say!("  {:>8} rows {:>10} bytes  {}", file.rows, file.bytes, file.path);
    }
    for group in unparsed {
        say!(
            "  {} unparsed: {} (for example {}: {})",
            group.count,
            group.problem,
            group.reason,
            group.sample
        );
    }
    // Nothing was requested again.
    let completeness = Completeness::of(report, &Recovered::new());
    say!("Collected for {}", span(completeness.collected_ns()));
    print_incidents(&completeness);
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tp_journal::{JournalConfig, JournalWriter};
    use tp_ops::live::LiveFile;
    use tp_store::{Arrived, Catalog};
    use tungstenite::Message;
    use tungstenite::handshake::server::{Request, Response};

    /// Waits for a connection, but not forever, so that a missing one fails the test instead of hanging it.
    fn accept(listener: &TcpListener) -> TcpStream {
        listener.set_nonblocking(true).unwrap();
        let started = SystemClock.now();
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    return stream;
                }
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(5)),
            }
            assert!(SystemClock.now().since(started) < 20 * time::NS_PER_S, "nobody connected");
        }
    }

    /// Accepts one connection, sends the messages for the address it was opened with, and increments `done`
    /// once the client has read them all.
    #[allow(clippy::result_large_err)]
    fn serve(listener: &TcpListener, done: &AtomicUsize) {
        let stream = accept(listener);
        stream.set_read_timeout(Some(std::time::Duration::from_secs(20))).unwrap();
        let mut path = String::new();
        let remember = |request: &Request, response: Response| {
            path = request.uri().path().into();
            Ok(response)
        };
        let mut socket = tungstenite::accept_hdr(stream, remember).unwrap();
        let (wants, rejects, messages) = match path.as_str() {
            "/market/stream" => ("btcusdt@aggTrade", "bookTicker", (100..103).map(trade).collect::<Vec<_>>()),
            "/public/stream" => ("btcusdt@bookTicker", "aggTrade", (7..9).map(quote).collect()),
            other => panic!("{other}"),
        };
        let subscribe = socket.read().unwrap();
        let subscribe = subscribe.to_text().unwrap();
        assert!(subscribe.contains(wants) && !subscribe.contains(rejects), "{subscribe}");
        socket.send(Message::text(r#"{"result":null,"id":1}"#)).unwrap();
        for message in messages {
            socket.send(Message::text(message)).unwrap();
        }
        socket.send(Message::Ping(Vec::new().into())).unwrap();
        while !matches!(socket.read(), Ok(Message::Pong(_)) | Err(_)) {}
        done.fetch_add(1, Ordering::Relaxed);
        while socket.read().is_ok() {}
    }

    fn trade(id: u64) -> String {
        format!(
            r#"{{"stream":"btcusdt@aggTrade","data":{{"e":"aggTrade","E":1,"s":"BTCUSDT","a":{id},"p":"100.5","q":"1","nq":"1","f":1,"l":1,"T":1,"m":false,"st":1}}}}"#
        )
    }

    fn quote(id: u64) -> String {
        format!(
            r#"{{"stream":"btcusdt@bookTicker","data":{{"e":"bookTicker","u":{id},"E":1,"T":1,"s":"BTCUSDT","ps":"BTCUSDT","b":"100.4","B":"3","a":"100.6","A":"2","st":1}}}}"#
        )
    }

    /// It would seal the day that `tp run` is still writing.
    #[test]
    fn it_does_not_collect_into_the_directory_of_a_running_process() {
        let out = tempfile::tempdir().unwrap();
        let later = SystemClock.now().plus_s(3_600);
        LiveFile::new(out.path(), later).write(later, Vec::new).unwrap();
        let mut source = Source::new(Venue::Okx, vec!["BTC-USDT-SWAP".into()]);
        source.websocket = "ws://127.0.0.1:1".into();
        source.rest = "http://127.0.0.1:1".into();
        let refused = run(out.path(), source, 0).unwrap_err();
        assert!(refused.contains("`tp run` is collecting") && refused.contains("--out"), "{refused}");
        assert!(!out.path().join("journal").exists());
    }

    /// Leaves two messages, the second one a second after the first.
    fn leave_recording(out: &Path, at: TsNs, messages: [String; 2]) {
        let mut writer =
            JournalWriter::new(&out.join("journal"), "binance_usdm_market_ws", JournalConfig::default());
        let streams = vec![StreamKey::new(Venue::BinanceUsdm, Channel::Trades, "BTCUSDT")];
        for kind in [SignalKind::ProcessStart { streams }, SignalKind::Connected { conn: 1 }] {
            writer.append(&JournalEntry::Signal(Signal { ts_recv: at, kind })).unwrap();
        }
        for (seq, payload) in (0..).zip(messages) {
            let (ts_recv, origin) = (at.plus_s(seq as i64), Origin::Ws { conn: 1, seq });
            let frame = RawFrame { ts_recv, origin, payload: payload.into_bytes() };
            writer.append(&JournalEntry::Frame(frame)).unwrap();
        }
    }

    #[cfg(feature = "tls")]
    #[test]
    fn what_was_received_earlier_on_that_day_does_not_count() {
        let out = tempfile::tempdir().unwrap();
        leave_recording(out.path(), SystemClock.now().plus_s(-1), [trade(99), trade(100)]);
        let mut source = Source::new(Venue::BinanceUsdm, vec!["BTCUSDT".into()]);
        // Nobody listens there any more.
        let closed = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        source.websocket = format!("ws://{closed}");
        assert_eq!(run(out.path(), source, 1), Ok(false));
    }

    #[test]
    fn all_is_well_if_there_are_rows_and_no_unreadable_messages_since_the_start() {
        let out = tempfile::tempdir().unwrap();
        let at = UtcDay(20_458).start().plus_s(60);
        leave_recording(out.path(), at, ["{}".into(), trade(100)]);
        let reports = close_all(out.path(), Venue::BinanceUsdm).unwrap();
        let since = |seconds| all_well_since(at.plus_s(seconds), &reports);
        assert_eq!([since(0), since(1), since(2)], [false, true, false]);
    }

    /// Binance serves trades and quotes on different addresses. Each connection subscribes to its own, and both
    /// close into one day. The second run continues in the same directory and gets the same trades again.
    #[test]
    fn two_connections_close_into_one_day_and_a_second_run_continues() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let out = tempfile::tempdir().unwrap();
        let mut source = Source::new(Venue::BinanceUsdm, vec!["BTCUSDT".into()]);
        source.websocket = format!("ws://{}", listener.local_addr().unwrap());
        source.lines = 1;
        let mut revisions = Vec::new();
        for _ in 0..2 {
            let done = AtomicUsize::new(0);
            std::thread::scope(|scope| {
                scope.spawn(|| serve(&listener, &done));
                scope.spawn(|| serve(&listener, &done));
                let started = SystemClock.now();
                let stop = || {
                    assert!(SystemClock.now().since(started) < 30 * time::NS_PER_S, "nothing arrived");
                    done.load(Ordering::Relaxed) == 2
                };
                let sources = std::slice::from_ref(&source);
                collect(&out.path().join("journal"), sources, &stop, &|_, _| {}, &|_| None).unwrap();
            });
            let reports = close_all(out.path(), Venue::BinanceUsdm).unwrap();
            assert!(reports.iter().all(|r| r.stats.unparsed == 0));
            revisions.extend(reports.iter().map(|r| (r.manifest.day, r.manifest.revision)));
        }
        assert!(revisions.len() >= 2, "the second run added data: {revisions:?}");

        let catalog = Catalog::new(out.path().join("store"));
        let symbol: Symbol = "BTCUSDT".into();
        let (mut ids, mut updates) = (vec![], vec![]);
        let days = list_days(&out.path().join("journal"), "binance_usdm_market_ws").unwrap();
        for day in days {
            let rows = catalog.rows::<Arrived<Trade>>(Venue::BinanceUsdm, day, &symbol).unwrap();
            ids.extend(rows.map(|r| r.unwrap().row.trade_id));
            let rows = catalog.rows::<Arrived<Quote>>(Venue::BinanceUsdm, day, &symbol).unwrap();
            updates.extend(rows.map(|r| r.unwrap().row.update_id));
        }
        assert_eq!((ids, updates), (vec![100, 101, 102], vec![7, 8]));
    }
}
