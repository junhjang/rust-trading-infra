use sha2::{Digest, Sha256};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::path::Path;

/// An output file that a restart does not change.
///
/// A restarted process feeds the day's input again from the start. Up to the length already written, the
/// bytes are only compared. After that they are appended. A mismatch returns [`OutputError::Diverged`].
pub struct OutputLog {
    already: Vec<u8>,
    position: usize,
    file: BufWriter<File>,
}

#[derive(Debug)]
pub enum OutputError {
    Io(io::Error),
    /// The regenerated output differs from what was already written, starting at byte `offset`.
    Diverged {
        offset: usize,
    },
    /// The input ended before the regenerated output reached the length already written.
    Short {
        written: usize,
        regenerated: usize,
    },
}

impl fmt::Display for OutputError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OutputError::Io(e) => write!(f, "{e}"),
            OutputError::Diverged { offset } => {
                write!(f, "regenerated output differs from the existing file at byte {offset}")
            }
            OutputError::Short { written, regenerated } => {
                write!(f, "{written} bytes were already written, but only {regenerated} were regenerated")
            }
        }
    }
}

impl std::error::Error for OutputError {}

impl From<io::Error> for OutputError {
    fn from(e: io::Error) -> Self {
        OutputError::Io(e)
    }
}

impl OutputLog {
    pub fn open(path: &Path) -> Result<Self, OutputError> {
        let mut file = OpenOptions::new().read(true).append(true).create(true).open(path)?;
        let mut already = Vec::new();
        file.read_to_end(&mut already)?;
        Ok(OutputLog { already, position: 0, file: BufWriter::new(file) })
    }

    pub fn write(&mut self, bytes: &[u8]) -> Result<(), OutputError> {
        let known = &self.already[self.position.min(self.already.len())..];
        let overlap = known.len().min(bytes.len());
        if let Some(at) = (0..overlap).find(|i| known[*i] != bytes[*i]) {
            return Err(OutputError::Diverged { offset: self.position + at });
        }
        // If the process died in the middle of a line, continue with the rest of it.
        self.file.write_all(&bytes[overlap..])?;
        self.position += bytes.len();
        Ok(())
    }

    pub fn flush(&mut self) -> Result<(), OutputError> {
        Ok(self.file.flush()?)
    }

    /// The input has ended. Returns the total length.
    pub fn finish(mut self) -> Result<usize, OutputError> {
        if self.position < self.already.len() {
            return Err(OutputError::Short { written: self.already.len(), regenerated: self.position });
        }
        self.flush()?;
        Ok(self.position)
    }
}

/// Hash of the output. Comparing this one value tells whether two runs gave the same result.
pub fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const LINES: [&str; 4] = ["first line\n", "2nd\n", "the third line\n", "end\n"];

    /// Whichever byte the process died at, feeding everything again gives the same file as
    /// an uninterrupted run.
    #[test]
    fn a_restart_at_any_byte_ends_in_the_same_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out");
        let whole = LINES.concat().into_bytes();
        for cut in 0..=whole.len() {
            std::fs::write(&path, &whole[..cut]).unwrap();
            let mut log = OutputLog::open(&path).unwrap();
            LINES.iter().for_each(|l| log.write(l.as_bytes()).unwrap());
            assert_eq!(log.finish().unwrap(), whole.len());
            assert_eq!(std::fs::read(&path).unwrap(), whole, "died at byte {cut}");
        }
    }

    #[test]
    fn a_different_rerun_is_refused_and_the_file_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out");
        std::fs::write(&path, "abcdef").unwrap();
        let mut log = OutputLog::open(&path).unwrap();
        log.write(b"abc").unwrap();
        assert!(matches!(log.write(b"dXf"), Err(OutputError::Diverged { offset: 4 })));
        drop(log);
        let mut short = OutputLog::open(&path).unwrap();
        short.write(b"abc").unwrap();
        assert!(matches!(short.finish(), Err(OutputError::Short { written: 6, regenerated: 3 })));
        assert_eq!(std::fs::read(&path).unwrap(), b"abcdef");
    }
}
