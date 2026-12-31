//! Gap records. A range we did not receive is kept as "unknown" and never filled with values.
//!
//! They have two uses: they list the trades to request again, and they tell a backtest when there was no valid
//! quote.

use crate::record::StreamKey;
use crate::time::TsNs;
use serde::{Deserialize, Serialize};

/// Why a stream has a gap. Not stored in the gap record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GapCause {
    /// The connection was lost.
    Disconnected,
    /// The connection stayed up, but the exchange's sequence numbers jumped.
    SequenceJump,
    /// The collector process died and started again.
    ProcessRestart,
    /// No collector was running, or it was not subscribed to the stream.
    CollectorDown,
    /// The exchange sent a quote with one side of the book empty. There is no valid quote until the next one.
    EmptySide,
}

/// A gap in one stream. `from` is the `ts_recv` of the last row before it, `to` that of the
/// first row after it.
///
/// For a stream without any row yet, `to` is the time of the connection that subscribed to it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Gap {
    pub stream: StreamKey,
    pub from: TsNs,
    pub to: TsNs,
    /// Number of missing messages according to sequence numbers. `None` if they cannot be counted.
    pub missing: Option<u64>,
    /// ID of the first missing message, if some are missing and their IDs are known. The others follow it one
    /// by one.
    #[serde(default)]
    pub first_missing: Option<u64>,
}

impl Gap {
    pub fn overlaps(&self, from: TsNs, to: TsNs) -> bool {
        self.from < to && from < self.to
    }

    /// IDs of the missing messages. Empty if nothing is missing or the IDs are not known.
    pub fn missing_ids(&self) -> std::ops::Range<u64> {
        let first = self.first_missing.unwrap_or(0);
        first..first + self.first_missing.and(self.missing).unwrap_or(0)
    }
}
