//! Raw journal: keeps every message from the exchange in append-only files, one directory per day.
//!
//! ```text
//! <root>/<endpoint>/date=<UTC day>/<number>_<HHMMSS>.journal.zst
//!                                  SEALED.json   marks the day as finished (file names, sizes, sha256)
//! ```
//!
//! - A file is a sequence of independent zstd frames, and a frame is a sequence of msgpack
//!   `JournalEntry` values.
//!   `zstd -dc` can decompress it.
//! - If the last frame is torn, everything before it is read and the torn byte count is reported. Any other
//!   damage is an error, after everything before it was read. What follows it in the file is not read.
//! - Two connections that receive the same streams have a journal each, `<name>` and `<name>.b`.
//! - The `ts_recv` of an entry selects the day directory. The first entry of the next day closes the previous
//!   day and writes `SEALED.json`. The hashes in it are of what the process has written. Only files of an earlier
//!   process have to be read for it.

mod day;
mod error;
mod files;
mod reader;
mod tail;
mod writer;

pub use day::{DayFiles, SEAL_NAME, Seal, SealedFile, group_and_line, line_journal, list_days, seal_days};
pub use error::JournalError;
pub use files::{replace_file, sha256_file, sha256_hex};
pub use reader::SegmentReader;
pub use tail::Tail;
pub use writer::{JournalConfig, JournalWriter};
