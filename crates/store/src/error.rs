use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use tp_journal::JournalError;

#[derive(Debug)]
pub enum StoreError {
    Io {
        path: PathBuf,
        source: io::Error,
    },
    Journal(JournalError),
    Parquet {
        path: PathBuf,
        detail: String,
    },
    /// The table form of a file differs from the one this code knows.
    WrongForm {
        path: PathBuf,
        expected: String,
        found: Option<String>,
    },
    BadManifest {
        path: PathBuf,
        detail: String,
    },
    /// A file on disk differs from what the manifest says.
    Damaged {
        path: PathBuf,
        detail: String,
    },
}

impl StoreError {
    pub(crate) fn io(path: &Path) -> impl FnOnce(io::Error) -> StoreError + '_ {
        move |source| StoreError::Io { path: path.to_path_buf(), source }
    }

    pub(crate) fn parquet<E: fmt::Display>(path: &Path) -> impl Fn(E) -> StoreError + '_ {
        move |e| StoreError::Parquet { path: path.to_path_buf(), detail: e.to_string() }
    }
}

impl From<JournalError> for StoreError {
    fn from(e: JournalError) -> Self {
        StoreError::Journal(e)
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::Io { path, source } => write!(f, "{}: {source}", path.display()),
            StoreError::Journal(e) => write!(f, "{e}"),
            StoreError::Parquet { path, detail } => write!(f, "{}: parquet: {detail}", path.display()),
            StoreError::WrongForm { path, expected, found } => write!(
                f,
                "{}: another version of tp stored this table (form {}, this version reads {expected}). Closing the \
                 day again builds it from the raw messages.",
                path.display(),
                found.as_deref().unwrap_or("(none)")
            ),
            StoreError::BadManifest { path, detail } => {
                write!(f, "{}: cannot read the manifest: {detail}", path.display())
            }
            StoreError::Damaged { path, detail } => {
                write!(f, "{}: sha256 mismatch: {detail}", path.display())
            }
        }
    }
}

impl std::error::Error for StoreError {}
