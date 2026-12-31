//! Replays recorded data in time order.
//!
//! - [`merge`]: the same recording always comes out in the same order.
//! - [`OutputLog`]: a process that dies and restarts leaves the same output file as one that never stopped.

mod merge;
mod output;

pub use merge::{Event, day_events, merge, symbol_events};
pub use output::{OutputError, OutputLog, digest};
