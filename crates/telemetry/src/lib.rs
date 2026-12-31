//! Telemetry.
//!
//! - [`Histogram`]: counts of values in buckets of the same relative width.
//! - [`Delays`]: delays between two points. Those of single minutes can be added up without distorting quantiles.
//! - [`FailureLog`]: folds repeats of the same failure into one line with first time, last time and count.
//! - [`AlertLedger`]: sends one alert when a problem starts and one when it ends, never the same alert twice.

mod alerts;
mod delays;
mod failures;
mod histogram;

pub use alerts::{AlertLedger, AlertLine, AlertState};
pub use delays::{Delays, LatencySummary};
pub use failures::{FailureLine, FailureLog};
pub use histogram::{Histogram, Layout};
