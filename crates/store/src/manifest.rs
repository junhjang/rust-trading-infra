use crate::error::StoreError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use tp_journal::{replace_file, sha256_file};
use tp_schema::{SCHEMA_VERSION, Symbol, TsNs, UtcDay, Venue};

/// Tables that are made and replaced together.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Dataset {
    /// Trades, quotes and gaps received over WebSocket.
    Market,
    /// Own and official 1-minute bars.
    Bars,
    /// Trades that were missing and requested again.
    Backfill,
    /// The rules of the symbols, such as the tick size.
    Reference,
    /// The funding rates that the exchange settled, beside those that were streamed.
    Funding,
}

impl InputFile {
    /// Describes a segment of the raw journal as it is now.
    pub fn of(endpoint: &str, day: UtcDay, path: &Path) -> Result<InputFile, StoreError> {
        Ok(InputFile {
            endpoint: endpoint.into(),
            day,
            name: path.file_name().unwrap_or_default().to_string_lossy().into_owned(),
            size: path.metadata().map_err(StoreError::io(path))?.len(),
            sha256: sha256_file(path).map_err(StoreError::io(path))?,
        })
    }
}

impl Dataset {
    pub const ALL: [Dataset; 5] =
        [Dataset::Market, Dataset::Backfill, Dataset::Bars, Dataset::Reference, Dataset::Funding];

    pub const fn as_str(self) -> &'static str {
        match self {
            Dataset::Market => "market",
            Dataset::Bars => "bars",
            Dataset::Backfill => "backfill",
            Dataset::Reference => "reference",
            Dataset::Funding => "funding",
        }
    }
}

/// The raw input of this day. The raw journal may be deleted only while it still matches this.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputFile {
    pub endpoint: String,
    pub day: UtcDay,
    pub name: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileEntry {
    pub table: String,
    /// `None` for files that are not split by symbol (gap records).
    pub symbol: Option<Symbol>,
    /// Path relative to the store root.
    pub path: String,
    pub rows: u64,
    pub bytes: u64,
    pub sha256: String,
    pub first_ts: Option<TsNs>,
    pub last_ts: Option<TsNs>,
}

/// One item that changed when the day was rebuilt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    pub revision: u32,
    pub table: String,
    pub symbol: Option<Symbol>,
    pub before: Option<String>,
    pub after: Option<String>,
}

/// The manifest of one day. Only what is listed here is that day's data.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub schema_version: String,
    pub dataset: Dataset,
    pub venue: Venue,
    pub day: UtcDay,
    /// Increases only when the content changes. Rebuilding with the same result keeps it.
    pub revision: u32,
    pub inputs: Vec<InputFile>,
    pub files: Vec<FileEntry>,
    pub counts: BTreeMap<String, u64>,
    pub changes: Vec<Change>,
}

/// Entries of `counts` that are there only if they are not 0.
pub(crate) const DAMAGED_BYTES: &str = "damaged_bytes";
pub(crate) const CHANGED_FILES: &str = "changed_files";

impl Manifest {
    /// Whether this version stored the day. The tables of another one can have other columns.
    pub fn is_this_schema(&self) -> bool {
        self.schema_version == SCHEMA_VERSION
    }

    /// What was wrong with the raw files that the day was made from. `None` if nothing was.
    pub fn damage(&self) -> Option<String> {
        let names = [
            (DAMAGED_BYTES, "bytes of raw messages that could not be read"),
            (CHANGED_FILES, "raw files that differed from their seal"),
        ];
        let found =
            names.iter().filter_map(|(name, what)| Some(format!("{what}: {}", self.counts.get(*name)?)));
        let found: Vec<String> = found.collect();
        (!found.is_empty()).then(|| found.join(", "))
    }

    pub fn path(root: &Path, dataset: Dataset, venue: Venue, day: UtcDay) -> PathBuf {
        let dir = root.join("manifest").join(dataset.as_str()).join(format!("venue={venue}"));
        dir.join(format!("date={day}.json"))
    }

    pub fn load(
        root: &Path,
        dataset: Dataset,
        venue: Venue,
        day: UtcDay,
    ) -> Result<Option<Self>, StoreError> {
        let path = Self::path(root, dataset, venue, day);
        match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| StoreError::BadManifest { path, detail: e.to_string() }),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(StoreError::io(&path)(e)),
        }
    }
}

/// Publishes finished files as the day's data. This single replacement is all that readers can observe.
///
/// Writes nothing if the result is the same as before. Otherwise it increases `revision`, records what
/// changed, and deletes the old files once the new manifest is in place.
pub fn commit_day(
    root: &Path,
    dataset: Dataset,
    venue: Venue,
    day: UtcDay,
    inputs: Vec<InputFile>,
    mut files: Vec<FileEntry>,
    counts: BTreeMap<String, u64>,
) -> Result<Manifest, StoreError> {
    files.sort_by(|a, b| (&a.table, &a.symbol).cmp(&(&b.table, &b.symbol)));
    let previous = Manifest::load(root, dataset, venue, day)?;
    let mut manifest = Manifest {
        schema_version: SCHEMA_VERSION.into(),
        dataset,
        venue,
        day,
        revision: 1,
        inputs,
        files,
        counts,
        changes: Vec::new(),
    };
    if let Some(previous) = &previous {
        manifest.revision = previous.revision;
        manifest.changes = previous.changes.clone();
        if manifest == *previous {
            return Ok(manifest);
        }
        manifest.revision += 1;
        manifest.changes.extend(differences(previous, &manifest));
    }
    let path = Manifest::path(root, dataset, venue, day);
    let text = serde_json::to_vec_pretty(&manifest)
        .map_err(|e| StoreError::BadManifest { path: path.clone(), detail: e.to_string() })?;
    replace_file(&path, &text).map_err(StoreError::io(&path))?;
    for old in previous.iter().flat_map(|p| &p.files) {
        if !manifest.files.iter().any(|f| f.path == old.path) {
            let path = root.join(&old.path);
            match fs::remove_file(&path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(StoreError::io(&path)(e)),
                _ => {}
            }
        }
    }
    Ok(manifest)
}

fn differences(before: &Manifest, after: &Manifest) -> Vec<Change> {
    let index = |m: &Manifest| -> BTreeMap<(String, Option<Symbol>), String> {
        m.files.iter().map(|f| ((f.table.clone(), f.symbol.clone()), f.sha256.clone())).collect()
    };
    let (old, new) = (index(before), index(after));
    let mut keys: Vec<_> = old.keys().chain(new.keys()).cloned().collect();
    keys.sort();
    keys.dedup();
    keys.into_iter()
        .filter(|k| old.get(k) != new.get(k))
        .map(|key| Change {
            revision: after.revision,
            before: old.get(&key).cloned(),
            after: new.get(&key).cloned(),
            table: key.0,
            symbol: key.1,
        })
        .collect()
}
