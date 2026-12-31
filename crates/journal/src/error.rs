use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

#[derive(Debug)]
pub enum JournalError {
    Io {
        path: PathBuf,
        source: io::Error,
    },
    /// The damage is in the middle of the file, not a torn tail.
    Corrupt {
        path: PathBuf,
        offset: usize,
        detail: String,
    },
    /// The files in the directory do not match the seal.
    SealMismatch {
        path: PathBuf,
        detail: String,
    },
    Encode(String),
}

impl JournalError {
    pub(crate) fn io(path: &Path) -> impl FnOnce(io::Error) -> JournalError + '_ {
        move |source| JournalError::Io { path: path.to_path_buf(), source }
    }
}

impl fmt::Display for JournalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JournalError::Io { path, source } => write!(f, "{}: {source}", path.display()),
            JournalError::Corrupt { path, offset, detail } => {
                write!(f, "{}: damaged from byte {offset}: {detail}", path.display())
            }
            JournalError::SealMismatch { path, detail } => {
                write!(f, "{}: does not match the seal: {detail}", path.display())
            }
            JournalError::Encode(detail) => write!(f, "cannot encode a journal entry: {detail}"),
        }
    }
}

impl std::error::Error for JournalError {}
