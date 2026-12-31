//! The raw journal format. Bytes from the exchange are kept as they are, before parsing.

use crate::record::StreamKey;
use crate::time::TsNs;
use serde::{Deserialize, Serialize};

/// Where a raw message came from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Origin {
    /// WebSocket. `conn` counts connections within the process, `seq` counts messages within the connection.
    Ws { conn: u32, seq: u64 },
    /// A REST response and its request.
    Rest { request: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawFrame {
    pub ts_recv: TsNs,
    pub origin: Origin,
    #[serde(with = "serde_bytes")]
    pub payload: Vec<u8>,
}

/// Collector events recorded between raw messages. Normalization uses them to detect gaps.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SignalKind {
    /// The collector process started and wants these streams. All streams of the previous process are
    /// considered broken.
    ProcessStart {
        streams: Vec<StreamKey>,
    },
    Connected {
        conn: u32,
    },
    Disconnected {
        conn: u32,
        reason: String,
    },
    /// The connection answered a ping. Shows that silence came from the market and not from the collector.
    Alive {
        conn: u32,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Signal {
    pub ts_recv: TsNs,
    pub kind: SignalKind,
}

/// One journal entry: a raw message or a signal. Their order in the file is the order of events.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JournalEntry {
    Frame(RawFrame),
    Signal(Signal),
}

impl JournalEntry {
    pub fn ts_recv(&self) -> TsNs {
        match self {
            JournalEntry::Frame(f) => f.ts_recv,
            JournalEntry::Signal(s) => s.ts_recv,
        }
    }
}
