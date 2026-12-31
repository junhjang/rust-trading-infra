//! The real WebSocket path: connects to a server in this process, and reconnects when the server hangs up.

#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use tp_collector::*;
use tp_normalize::{Normalizer, codec_for};
use tp_schema::*;
use tungstenite::Message;

fn trade(id: u64) -> String {
    format!(
        r#"{{"e":"aggTrade","E":1,"s":"BTCUSDT","a":{id},"p":"100.5","q":"1","f":1,"l":1,"T":1,"m":false}}"#
    )
}

/// The server accepts the connection and then says nothing.
#[test]
fn a_server_that_does_not_answer_is_an_error_and_not_a_wait_forever() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (done, waiting) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut transport = WebSocketTransport::new(url);
        transport.timeout = std::time::Duration::from_millis(200);
        done.send(transport.connect()).unwrap();
    });
    let result = waiting.recv_timeout(std::time::Duration::from_secs(20)).expect("still waiting");
    assert!(result.is_err());
    drop(listener);
}

/// Connects, but the first subscription does not get through.
struct Broken {
    connects: usize,
}

impl Transport for Broken {
    fn connect(&mut self) -> Result<(), String> {
        self.connects += 1;
        Ok(())
    }
    fn send(&mut self, _: &str) -> Result<(), String> {
        if self.connects == 1 { Err("broken pipe".into()) } else { Ok(()) }
    }
    fn ping(&mut self) -> Result<(), String> {
        Ok(())
    }
    fn receive(&mut self, _: TsNs) -> Received {
        Received::Message(trade(1).into_bytes())
    }
    fn close(&mut self) {}
}

#[test]
fn a_subscription_that_could_not_be_sent_leads_to_a_new_connection() {
    let backoff = BackoffConfig { base_ns: 1_000_000, cap_ns: 1_000_000, seed: 1 };
    let stream = StreamKey::new(Venue::BinanceUsdm, Channel::Trades, "BTCUSDT");
    let config = SessionConfig { backoff, ..Default::default() };
    let mut session = Session::new(codec_for(Venue::BinanceUsdm), vec![stream], config);
    let entries = std::cell::RefCell::new(Vec::new());
    let record = |entry| {
        entries.borrow_mut().push(entry);
        Ok::<_, Infallible>(())
    };
    let stop = || entries.borrow().iter().any(|e| matches!(e, JournalEntry::Frame(_)));
    let mut transport = Broken { connects: 0 };
    run(&mut session, &SystemClock, &mut transport, record, &Hooks::alone(&stop)).unwrap();
    assert_eq!(transport.connects, 2);
    let reason = entries.borrow().iter().find_map(|e| match e {
        JournalEntry::Signal(Signal { kind: SignalKind::Disconnected { reason, .. }, .. }) => {
            Some(reason.clone())
        }
        _ => None,
    });
    assert!(reason.unwrap().contains("broken pipe"));
}

#[test]
fn reconnects_to_a_real_socket_and_reports_what_was_lost_between() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    // Each connection waits for the subscription, sends its trades and hangs up. Trades 13
    // and 14 are lost in between.
    let server = std::thread::spawn(move || {
        for ids in [10..=12, 15..=17] {
            let (stream, _) = listener.accept().unwrap();
            let mut socket = tungstenite::accept(stream).unwrap();
            assert!(socket.read().unwrap().to_text().unwrap().contains("btcusdt@aggTrade"));
            socket.send(Message::text(r#"{"result":null,"id":1}"#)).unwrap();
            socket.send(Message::Ping(Vec::new().into())).unwrap();
            for id in ids {
                socket.send(Message::text(trade(id))).unwrap();
            }
            socket.close(None).unwrap();
            while socket.read().is_ok() {}
        }
    });

    let config = SessionConfig {
        backoff: BackoffConfig { base_ns: 1_000_000, cap_ns: 10_000_000, seed: 1 },
        ..Default::default()
    };
    let stream = StreamKey::new(Venue::BinanceUsdm, Channel::Trades, "BTCUSDT");
    let mut session = Session::new(codec_for(Venue::BinanceUsdm), vec![stream], config);
    let mut normalizer = Normalizer::new(Venue::BinanceUsdm);
    let received = AtomicUsize::new(0);
    let (mut ids, mut gaps) = (vec![], vec![]);
    let record = |entry| {
        let out = normalizer.feed(0, &entry);
        for record in out.records {
            let Record::Trade(t) = record else { panic!() };
            ids.push(t.trade_id);
            received.fetch_add(1, Ordering::Relaxed);
        }
        gaps.extend(out.gaps);
        Ok::<_, Infallible>(())
    };
    let stop = || received.load(Ordering::Relaxed) >= 6;
    let hooks = Hooks::alone(&stop);
    let Ok(()) = run(&mut session, &SystemClock, &mut WebSocketTransport::new(url), record, &hooks);
    server.join().unwrap();

    assert_eq!(ids, [10, 11, 12, 15, 16, 17]);
    assert_eq!(
        gaps.iter().map(|(gap, why)| (why.cause, gap.missing)).collect::<Vec<_>>(),
        [(GapCause::CollectorDown, None), (GapCause::Disconnected, Some(2))],
        "nothing is known about the time before the first connection"
    );
}
