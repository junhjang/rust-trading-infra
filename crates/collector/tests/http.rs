//! Real REST requests against a server in this process.

#![cfg(feature = "tls")]
#![allow(clippy::unwrap_used)]

use std::io::{Read, Write};
use std::net::TcpListener;
use tp_collector::{Http, HttpClient, HttpResponse, JsonRpcClient};

/// Answers one request with `reply` and returns what it was asked.
fn ask(reply: &'static str) -> (Result<HttpResponse, String>, String) {
    serve(reply, |base| HttpClient::new(base).get("/fapi/v1/klines?symbol=BTCUSDT"))
}

fn serve<T>(reply: &'static str, client: impl FnOnce(String) -> T) -> (T, String) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let (mut request, mut part) = (Vec::new(), [0; 4_096]);
        while !is_whole(&request) {
            let length = stream.read(&mut part).unwrap();
            request.extend(&part[..length]);
        }
        stream.write_all(reply.as_bytes()).unwrap();
        String::from_utf8(request).unwrap()
    });
    let answer = client(base);
    (answer, server.join().unwrap())
}

/// The body can arrive after the headers.
fn is_whole(request: &[u8]) -> bool {
    let text = String::from_utf8_lossy(request).to_lowercase();
    let Some((head, body)) = text.split_once("\r\n\r\n") else { return false };
    let length = head.lines().find_map(|line| line.strip_prefix("content-length: "));
    body.len() >= length.map_or(0, |n| n.parse().unwrap())
}

#[test]
fn an_answer_carries_the_body_and_the_reported_usage() {
    let reply = "HTTP/1.1 200 OK\r\nX-MBX-USED-WEIGHT-1M: 37\r\nContent-Length: 2\r\n\r\n[]";
    let (answer, request) = ask(reply);
    let expected =
        HttpResponse { status: 200, used_weight: Some(37), retry_after_s: None, body: b"[]".to_vec() };
    assert_eq!(answer, Ok(expected));
    assert!(request.starts_with("GET /fapi/v1/klines?symbol=BTCUSDT HTTP/1.1\r\n"), "{request}");
}

#[test]
fn an_error_status_is_an_answer_with_its_text() {
    let reply = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 9\r\nContent-Length: 4\r\n\r\nslow";
    let answer = ask(reply).0.unwrap();
    assert_eq!((answer.status, answer.retry_after_s, answer.body.as_slice()), (429, Some(9), &b"slow"[..]));
}

#[test]
fn a_json_rpc_request_is_the_body_of_a_post() {
    let reply = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
    let (answer, request) = serve(reply, |base| JsonRpcClient::new(base + "/key").get(r#"{"id":1}"#));
    assert_eq!(answer.unwrap().body, b"{}");
    assert!(request.starts_with("POST /key HTTP/1.1\r\n") && request.ends_with(r#"{"id":1}"#), "{request}");
    assert!(request.to_lowercase().contains("content-type: application/json\r\n"), "{request}");
}

/// 403 at an exchange means too many requests, and nothing is requested for a while. A node says it to one request.
#[test]
fn a_node_that_forbids_a_request_refuses_only_that_one() {
    let reply = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n";
    let (answer, _) = serve(reply, |base| JsonRpcClient::new(base).get("{}"));
    assert_eq!(answer.unwrap().status, 400);
}

#[test]
fn the_address_of_a_node_is_not_in_its_errors() {
    let nobody = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    for url in [format!("http://{nobody}/secret-key"), "no such scheme://secret-key".into()] {
        let error = JsonRpcClient::new(url).get("{}").unwrap_err();
        assert!(!error.contains("secret-key"), "{error}");
    }
}
