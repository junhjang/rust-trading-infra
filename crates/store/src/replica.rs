//! Copies the files of a day to another location. A location only has to implement the two
//! calls of [`Remote`].
//!
//! Data files have a content hash in their name and manifests get a new name per `revision`, so the replica
//! needs no permission to delete or overwrite.

use crate::catalog::Catalog;
use crate::error::StoreError;
use crate::manifest::Manifest;
use std::fs;
use std::path::PathBuf;
use tp_journal::{replace_file, sha256_file, sha256_hex};

pub trait Remote {
    /// The sha256 of the content, if it exists.
    fn sha256(&self, key: &str) -> Result<Option<String>, String>;
    fn put(&mut self, key: &str, bytes: &[u8]) -> Result<(), String>;
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PublishReport {
    pub uploaded: u32,
    pub already_there: u32,
}

/// Where the manifest of a day is in the replica. It is uploaded last.
pub fn manifest_key(manifest: &Manifest) -> String {
    let Manifest { dataset, venue, day, revision, .. } = manifest;
    format!("manifest/{}/venue={venue}/date={day}.r{revision}.json", dataset.as_str())
}

fn manifest_bytes(manifest: &Manifest) -> Result<Vec<u8>, String> {
    serde_json::to_vec_pretty(manifest).map_err(|e| e.to_string())
}

/// Uploads all files of the day, reads them back to verify, and uploads the manifest last.
/// If the manifest is there, the day is complete. After an interruption, call it again to continue.
pub fn publish_day(
    catalog: &Catalog,
    manifest: &Manifest,
    remote: &mut dyn Remote,
) -> Result<PublishReport, String> {
    let mut report = PublishReport::default();
    let mut upload = |key: &str, sha256: &str, read: &dyn Fn() -> Result<Vec<u8>, String>| {
        match remote.sha256(key)? {
            Some(there) if there == sha256 => report.already_there += 1,
            Some(there) => return Err(format!("{key}: refusing to overwrite other content ({there})")),
            None => {
                let bytes = read()?;
                if sha256_hex(&bytes) != sha256 {
                    return Err(format!("{key}: the file to upload does not match the manifest"));
                }
                remote.put(key, &bytes)?;
                if remote.sha256(key)?.as_deref() != Some(sha256) {
                    return Err(format!("{key}: the uploaded content does not match"));
                }
                report.uploaded += 1;
            }
        }
        Ok(())
    };
    for file in &manifest.files {
        let path = catalog.root().join(&file.path);
        let read = || fs::read(&path).map_err(|e| StoreError::io(&path)(e).to_string());
        upload(&file.path, &file.sha256, &read)?;
    }
    let bytes = manifest_bytes(manifest)?;
    upload(&manifest_key(manifest), &sha256_hex(&bytes), &|| Ok(bytes.clone()))?;
    Ok(report)
}

/// Whether the manifest of this `revision` and every file in it are at the replica now. Reads all of them.
pub fn is_published(manifest: &Manifest, remote: &dyn Remote) -> Result<bool, String> {
    let own = (manifest_key(manifest), sha256_hex(&manifest_bytes(manifest)?));
    let files = manifest.files.iter().map(|file| (file.path.clone(), file.sha256.clone()));
    for (key, sha256) in std::iter::once(own).chain(files) {
        if remote.sha256(&key)? != Some(sha256) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Uses a directory as the replica, such as another disk or a mounted drive.
pub struct DirRemote {
    root: PathBuf,
}

impl DirRemote {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        DirRemote { root: root.into() }
    }
}

impl Remote for DirRemote {
    fn sha256(&self, key: &str) -> Result<Option<String>, String> {
        let path = self.root.join(key);
        match sha256_file(&path) {
            Ok(hash) => Ok(Some(hash)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("{}: {e}", path.display())),
        }
    }

    fn put(&mut self, key: &str, bytes: &[u8]) -> Result<(), String> {
        let path = self.root.join(key);
        replace_file(&path, bytes).map_err(|e| format!("{}: {e}", path.display()))
    }
}
