//! The normalized data store.
//!
//! ```text
//! <root>/normalized/<table>/venue=<exchange>/date=<UTC day>/<symbol>-<first 12 of sha256>.parquet
//!        gaps/venue=<exchange>/date=<day>-<first 12 of sha256>.jsonl   gap records
//!        state/venue=<exchange>/date=<day>-<first 12 of sha256>.json   what the next day continues from
//!        manifest/<dataset>/venue=<exchange>/date=<day>.json           files of the day, see [`Dataset`]
//! ```
//!
//! - Replacing one manifest file switches a whole day at once. Data file names contain a content hash, so
//!   existing files are never overwritten.
//! - The same input gives the same bytes. Files contain no write time, host name or library version.
//! - Readers open only files listed in the manifest and refuse files with a different table form hash.

mod book;
mod catalog;
mod close_day;
mod error;
mod manifest;
mod parquet_file;
mod replica;
mod retention;
mod rows;
mod running;
mod source_day;

pub use book::{BookReader, LevelRow};
pub use catalog::{Catalog, RowIter};
pub use close_day::{
    CloseOutcome, CloseReport, CloseRequest, NotReady, UnparsedGroup, close_day, is_current,
};
pub use error::StoreError;
pub use manifest::{Change, Dataset, FileEntry, InputFile, Manifest, commit_day};
pub use parquet_file::ROW_GROUP_ROWS;
pub use replica::{DirRemote, PublishReport, Remote, is_published, manifest_key, publish_day};
pub use retention::{DayDecision, KeepReason, RetentionInputs, apply_retention, plan_retention};
pub use rows::{Arrived, Backfilled, Row};
pub use source_day::{Cell, Check, SourceDay, SourceId, SourceRows};
