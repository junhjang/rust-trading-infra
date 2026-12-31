use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tp_schema::TsNs;

pub trait Clock {
    fn now(&self) -> TsNs;
    fn sleep_until(&self, until: TsNs);
}

#[derive(Debug, PartialEq, Eq)]
pub enum Received {
    Message(Vec<u8>),
    /// A ping or pong frame. The connection is alive, but there is no data.
    Alive,
    /// Nothing arrived before the deadline.
    Nothing,
    Closed(String),
}

/// One WebSocket connection.
pub trait Transport {
    fn connect(&mut self) -> Result<(), String>;
    fn send(&mut self, text: &str) -> Result<(), String>;
    /// Sends a WebSocket ping frame.
    fn ping(&mut self) -> Result<(), String>;
    fn receive(&mut self, deadline: TsNs) -> Received;
    fn close(&mut self);
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    /// Usage of the current window as reported by the exchange, for example in `X-MBX-USED-WEIGHT-1M`.
    pub used_weight: Option<u32>,
    pub retry_after_s: Option<u32>,
    pub body: Vec<u8>,
}

pub trait Http {
    fn get(&mut self, path: &str) -> Result<HttpResponse, String>;
}

pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> TsNs {
        let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO);
        TsNs(since_epoch.as_nanos() as i64)
    }

    fn sleep_until(&self, until: TsNs) {
        let wait = until.since(self.now());
        if wait > 0 {
            std::thread::sleep(Duration::from_nanos(wait as u64));
        }
    }
}
