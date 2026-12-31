use crate::error::JournalError;
use serde::Deserialize;
use std::fs;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use tp_schema::JournalEntry;

/// Reads one journal file entry by entry. Decompresses one frame at a time.
pub struct SegmentReader {
    path: PathBuf,
    bytes: Vec<u8>,
    offset: usize,
    entries: std::vec::IntoIter<JournalEntry>,
    torn_tail_bytes: usize,
    damaged_bytes: usize,
}

impl SegmentReader {
    pub fn open(path: &Path) -> Result<Self, JournalError> {
        let bytes = fs::read(path).map_err(JournalError::io(path))?;
        let entries = Vec::new().into_iter();
        let path = path.to_path_buf();
        Ok(SegmentReader { path, bytes, offset: 0, entries, torn_tail_bytes: 0, damaged_bytes: 0 })
    }

    /// Bytes in the torn tail left by a process that died while writing. Nonzero means
    /// those bytes were not read. Known once every entry has been read.
    pub fn torn_tail_bytes(&self) -> usize {
        self.torn_tail_bytes
    }

    /// Bytes from the first frame that cannot be read to the end of the file. The reader returns an error there
    /// and then ends.
    pub fn damaged_bytes(&self) -> usize {
        self.damaged_bytes
    }

    /// Leaves out the frames that begin in the first `bytes` of the file.
    pub(crate) fn skip_bytes(&mut self, bytes: u64) {
        while (self.offset as u64) < bytes
            && let Ok(size) = zstd_safe::find_frame_compressed_size(&self.bytes[self.offset..])
        {
            self.offset += size;
        }
    }

    /// Skips the frames that begin before `bytes` without reading them, and returns the next one: where it
    /// begins in the file, and its entries. `None` at the end of the file.
    pub fn frame_from(&mut self, bytes: u64) -> Result<Option<(u64, Vec<JournalEntry>)>, JournalError> {
        self.skip_bytes(bytes);
        let begin = self.offset as u64;
        let found = self.load_frame()?;
        Ok(found.then(|| (begin, std::mem::take(&mut self.entries).collect())))
    }

    /// Decompresses the next frame. Returns `false` at the end of the file.
    fn load_frame(&mut self) -> Result<bool, JournalError> {
        let (path, offset) = (&self.path, self.offset);
        let rest = &self.bytes[offset..];
        if rest.is_empty() {
            return Ok(false);
        }
        let corrupt = |detail: String| JournalError::Corrupt { path: path.clone(), offset, detail };
        let size = match zstd_safe::find_frame_compressed_size(rest) {
            Ok(size) => size,
            Err(code) if is_cut_short(rest, code) => {
                self.torn_tail_bytes = rest.len();
                self.offset = self.bytes.len();
                return Ok(false);
            }
            Err(code) => return Err(corrupt(zstd_safe::get_error_name(code).into())),
        };
        let plain = zstd::stream::decode_all(&rest[..size]).map_err(|e| corrupt(e.to_string()))?;
        let mut decoder = rmp_serde::Deserializer::new(Cursor::new(plain.as_slice()));
        let mut entries = Vec::new();
        while decoder.position() < plain.len() as u64 {
            entries.push(JournalEntry::deserialize(&mut decoder).map_err(|e| corrupt(e.to_string()))?);
        }
        self.entries = entries.into_iter();
        self.offset += size;
        Ok(true)
    }
}

impl Iterator for SegmentReader {
    type Item = Result<JournalEntry, JournalError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(entry) = self.entries.next() {
                return Some(Ok(entry));
            }
            match self.load_frame() {
                Ok(true) => {}
                Ok(false) => return None,
                Err(e) => {
                    self.damaged_bytes = self.bytes.len() - self.offset;
                    self.offset = self.bytes.len();
                    return Some(Err(e));
                }
            }
        }
    }
}

/// Whether a frame starts correctly but is too short. Includes a tail shorter than the 4-byte magic number.
fn is_cut_short(rest: &[u8], code: usize) -> bool {
    const MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];
    let head = rest.len().min(MAGIC.len());
    rest[..head] == MAGIC[..head] && zstd_safe::get_error_name(code).contains("Src size")
}
