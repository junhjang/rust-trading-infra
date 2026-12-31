use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::Path;

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

pub fn sha256_file(path: &Path) -> io::Result<String> {
    let mut hash = FileHash::open(path)?;
    while hash.read_part()? {}
    Ok(hash.finish().1)
}

/// Hashes a file part by part.
pub(crate) struct FileHash {
    file: File,
    hasher: Sha256,
    size: u64,
}

impl FileHash {
    /// Reading and hashing this much takes a few milliseconds.
    const PART: u64 = 1 << 20;

    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        Ok(FileHash { file: File::open(path)?, hasher: Sha256::new(), size: 0 })
    }

    /// Returns false at the end of the file.
    pub(crate) fn read_part(&mut self) -> io::Result<bool> {
        let mut part = Vec::with_capacity(Self::PART as usize);
        (&mut self.file).take(Self::PART).read_to_end(&mut part)?;
        self.hasher.update(&part);
        self.size += part.len() as u64;
        Ok(part.len() as u64 == Self::PART)
    }

    /// Size and sha256.
    pub(crate) fn finish(self) -> (u64, String) {
        (self.size, hex(&self.hasher.finalize()))
    }
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::with_capacity(bytes.len() * 2), |mut text, b| {
        let _ = write!(text, "{b:02x}");
        text
    })
}

/// Replaces a file atomically. Readers see either the old content or the new content.
pub fn replace_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".{}.part", std::process::id()));
    let part = path.with_file_name(name);
    let mut file = File::create(&part)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(&part, path)
}
