//! `wss://` connections: checks that a TLS handshake reaches a server in this process.

#![cfg(feature = "tls")]
#![allow(clippy::unwrap_used)]

use std::io::Read;
use std::net::TcpListener;
use tp_collector::{Transport, WebSocketTransport};

#[test]
fn a_wss_address_starts_a_tls_handshake_and_a_refusal_is_an_error() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("wss://{}", listener.local_addr().unwrap());
    // Reads the first bytes and hangs up.
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut first = [0; 2];
        stream.read_exact(&mut first).unwrap();
        first
    });
    assert!(WebSocketTransport::new(url).connect().is_err());
    assert_eq!(server.join().unwrap(), [0x16, 0x03], "starts with a TLS handshake record");
}
