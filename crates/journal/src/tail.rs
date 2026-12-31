use crate::day::{DayFiles, list_days};
use crate::error::JournalError;
use crate::reader::SegmentReader;
use std::fs;
use std::path::{Path, PathBuf};
use tp_schema::JournalEntry;

/// The end of a journal, across files and days. A process that goes on with the journal writes new files, so what
/// was found before it starts stays the same.
pub struct Tail {
    files: Vec<PathBuf>,
    /// Bytes at the start of the first file that are left out.
    skip: u64,
}

impl Tail {
    /// Finds about the last `bytes` of the compressed journal, or all of it if there is less.
    pub fn find(root: &Path, endpoint: &str, bytes: u64) -> Result<Self, JournalError> {
        let mut tail = Tail { files: Vec::new(), skip: 0 };
        let mut found = 0;
        'days: for day in list_days(root, endpoint)?.into_iter().rev() {
            for path in DayFiles::new(root, endpoint, day).segments()?.into_iter().rev() {
                found += fs::metadata(&path).map_err(JournalError::io(&path))?.len();
                tail.files.push(path);
                if found >= bytes {
                    tail.skip = found - bytes;
                    break 'days;
                }
            }
        }
        tail.files.reverse();
        Ok(tail)
    }

    pub fn entries(self) -> impl Iterator<Item = Result<JournalEntry, JournalError>> {
        let mut skip = self.skip;
        self.files.into_iter().flat_map(move |path| -> Box<dyn Iterator<Item = _>> {
            match SegmentReader::open(&path) {
                Ok(mut reader) => {
                    reader.skip_bytes(std::mem::take(&mut skip));
                    Box::new(reader)
                }
                Err(e) => Box::new(std::iter::once(Err(e))),
            }
        })
    }
}
