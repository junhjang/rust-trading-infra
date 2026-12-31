//! Daily quality checks.
//!
//! - [`BarBuilder`] and [`reconcile`]: compare 1-minute bars built from collected trades
//!   with the official ones.
//! - [`reconcile_day`]: does this for a whole day and stores both kinds of bars.
//! - [`Backfill`]: trades that were missing and requested again.
//! - [`Shape`] and [`check_shape`]: detect a changed message schema before it corrupts values.
//!
//! The checks only report. They never stop collection or storage.

mod backfill;
mod bars;
mod day;
mod reconcile;
mod shape;

pub use backfill::{Backfill, backfilled, ids_left, load_backfill, still_missing};
pub use bars::BarBuilder;
pub use day::{DayQuality, FetchedBars, QualityError, load_official_bars, reconcile_day};
pub use reconcile::{MinuteVerdict, OfficialDay, OwnDay, ReconcileReport, Reconciled, reconcile};
pub use shape::{Shape, ShapeCheck, ShapeLimits, ShapeProblem, ShapeReport, check_shape, load_shape};
