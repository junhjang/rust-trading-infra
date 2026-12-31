use crate::error::JournalError;
use crate::files::{FileHash, replace_file, sha256_file};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use tp_schema::UtcDay;

pub const SEAL_NAME: &str = "SEALED.json";
pub(crate) const SEGMENT_SUFFIX: &str = ".journal.zst";
const SECOND_LINE: &str = ".b";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealedFile {
    pub name: String,
    pub size: u64,
    pub sha256: String,
}

fn named<'a>(files: &'a [SealedFile], name: &str) -> Option<&'a SealedFile> {
    files.iter().find(|f| f.name == name)
}

/// Marks a day as finished. A day can be normalized only when it has a seal and its files match the seal.
/// A day without a seal is still being collected.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seal {
    pub endpoint: String,
    pub day: UtcDay,
    pub files: Vec<SealedFile>,
    /// Names of the files that were not as an earlier seal said, see [`DayFiles::seal_again`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed: Vec<String>,
}

/// The journal of one of the connections ("lines") that receive the same streams: `group` for line 0, and
/// `<group>.b` for line 1.
pub fn line_journal(group: &str, line: u8) -> String {
    if line == 0 { group.into() } else { format!("{group}{SECOND_LINE}") }
}

/// The group and the line of a journal.
pub fn group_and_line(endpoint: &str) -> (&str, u8) {
    endpoint.strip_suffix(SECOND_LINE).map_or((endpoint, 0), |group| (group, 1))
}

/// The directory of one day.
#[derive(Clone, Debug)]
pub struct DayFiles {
    pub endpoint: String,
    pub day: UtcDay,
    dir: PathBuf,
}

impl DayFiles {
    pub fn new(root: &Path, endpoint: &str, day: UtcDay) -> Self {
        DayFiles { endpoint: endpoint.into(), day, dir: root.join(endpoint).join(format!("date={day}")) }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Segments in write order. Empty if the directory does not exist.
    pub fn segments(&self) -> Result<Vec<PathBuf>, JournalError> {
        let entries = match fs::read_dir(&self.dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(JournalError::io(&self.dir)(e)),
        };
        let mut found = Vec::new();
        for entry in entries {
            let path = entry.map_err(JournalError::io(&self.dir))?.path();
            if path.file_name().is_some_and(|n| n.to_string_lossy().ends_with(SEGMENT_SUFFIX)) {
                found.push(path);
            }
        }
        found.sort();
        Ok(found)
    }

    pub fn seal(&self) -> Result<Option<Seal>, JournalError> {
        let path = self.dir.join(SEAL_NAME);
        match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(|e| JournalError::Corrupt {
                path,
                offset: 0,
                detail: e.to_string(),
            }),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(JournalError::io(&path)(e)),
        }
    }

    /// Whether there is a seal. One that cannot be read does not count: the day has to be sealed again.
    pub fn is_sealed(&self) -> bool {
        matches!(self.seal(), Ok(Some(_)))
    }

    pub fn write_seal(&self) -> Result<Seal, JournalError> {
        self.write_seal_of(self.measure()?, Vec::new())
    }

    /// Seals the files as they are now. The new seal names those that the one before does not describe.
    pub fn seal_again(&self) -> Result<Seal, JournalError> {
        let before = self.seal()?.map(|seal| seal.files).unwrap_or_default();
        let files = self.measure()?;
        let gone = before.iter().filter(|file| !files.contains(file));
        let new = files.iter().filter(|file| !before.contains(file));
        let changed: BTreeSet<String> = gone.chain(new).map(|file| file.name.clone()).collect();
        self.write_seal_of(files, changed.into_iter().collect())
    }

    fn write_seal_of(&self, files: Vec<SealedFile>, changed: Vec<String>) -> Result<Seal, JournalError> {
        let seal = Seal { endpoint: self.endpoint.clone(), day: self.day, files, changed };
        let path = self.dir.join(SEAL_NAME);
        let text = serde_json::to_vec_pretty(&seal).map_err(|e| JournalError::Encode(e.to_string()))?;
        replace_file(&path, &text).map_err(JournalError::io(&path))?;
        Ok(seal)
    }

    pub(crate) fn remove_seal(&self) -> Result<(), JournalError> {
        let path = self.dir.join(SEAL_NAME);
        match fs::remove_file(&path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(JournalError::io(&path)(e)),
            _ => Ok(()),
        }
    }

    /// Reads the seal and checks that the files match it byte for byte. `None` if there is no seal.
    pub fn verified_seal(&self) -> Result<Option<Seal>, JournalError> {
        let Some(seal) = self.seal()? else { return Ok(None) };
        let actual = self.measure()?;
        if actual != seal.files {
            let mut differ = Vec::new();
            for file in &seal.files {
                match named(&actual, &file.name) {
                    None => differ.push(format!("{} is missing", file.name)),
                    Some(now) if now != file => differ.push(format!("{} has changed", file.name)),
                    Some(_) => {}
                }
            }
            let new = actual.iter().filter(|f| named(&seal.files, &f.name).is_none());
            differ.extend(new.map(|f| format!("{} is new", f.name)));
            let detail = differ.join(", ");
            return Err(JournalError::SealMismatch { path: self.dir.clone(), detail });
        }
        Ok(Some(seal))
    }

    fn measure(&self) -> Result<Vec<SealedFile>, JournalError> {
        let measure_one = |path: PathBuf| {
            Ok(SealedFile {
                name: name_of(&path),
                size: fs::metadata(&path).map_err(JournalError::io(&path))?.len(),
                sha256: sha256_file(&path).map_err(JournalError::io(&path))?,
            })
        };
        self.segments()?.into_iter().map(measure_one).collect()
    }
}

pub(crate) fn name_of(path: &Path) -> String {
    path.file_name().unwrap_or_default().to_string_lossy().into_owned()
}

/// A finished day that has no seal yet. Its files are hashed in small steps, so that other work can go on in
/// between.
pub(crate) struct Sealing {
    pub(crate) day: DayFiles,
    hashed: Vec<SealedFile>,
    left: VecDeque<PathBuf>,
    /// The first file of `left`, if it was read in part.
    started: Option<FileHash>,
}

impl Sealing {
    /// The days before `end` that have no seal, oldest first.
    pub(crate) fn before(root: &Path, endpoint: &str, end: UtcDay) -> Result<VecDeque<Self>, JournalError> {
        let mut open = VecDeque::new();
        for day in list_days(root, endpoint)?.into_iter().filter(|d| *d < end) {
            let day = DayFiles::new(root, endpoint, day);
            if !day.is_sealed() {
                let left = day.segments()?.into();
                open.push_back(Sealing { day, hashed: Vec::new(), left, started: None });
            }
        }
        Ok(open)
    }

    /// These files need not be read.
    pub(crate) fn know(&mut self, hashed: Vec<SealedFile>) {
        self.left.retain(|path| !hashed.iter().any(|file| file.name == name_of(path)));
        self.hashed.extend(hashed);
    }

    /// Whether the next step writes the seal without reading a file.
    pub(crate) fn is_hashed(&self) -> bool {
        self.left.is_empty()
    }

    /// Reads a part of a file. Writes the seal if it was the last one, and returns whether it did.
    pub(crate) fn step(&mut self) -> Result<bool, JournalError> {
        if let Some(path) = self.left.front() {
            let mut hash = match self.started.take() {
                Some(hash) => hash,
                None => FileHash::open(path).map_err(JournalError::io(path))?,
            };
            if hash.read_part().map_err(JournalError::io(path))? {
                self.started = Some(hash);
                return Ok(false);
            }
            let (size, sha256) = hash.finish();
            self.hashed.push(SealedFile { name: name_of(path), size, sha256 });
            self.left.pop_front();
        }
        if !self.is_hashed() {
            return Ok(false);
        }
        let mut files = std::mem::take(&mut self.hashed);
        files.sort_by(|a, b| a.name.cmp(&b.name));
        self.day.write_seal_of(files, Vec::new()).map(|_| true)
    }
}

/// Seals the days before `end` that a process has left open. Not while something still writes them. Once `stop`
/// returns true, the rest is left to the next call.
pub fn seal_days(
    root: &Path,
    endpoint: &str,
    end: UtcDay,
    stop: &dyn Fn() -> bool,
) -> Result<(), JournalError> {
    for mut day in Sealing::before(root, endpoint, end)? {
        while !day.step()? {
            if stop() {
                return Ok(());
            }
        }
    }
    Ok(())
}

/// Days that have a journal directory, oldest first.
pub fn list_days(root: &Path, endpoint: &str) -> Result<Vec<UtcDay>, JournalError> {
    let dir = root.join(endpoint);
    let entries = match fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(JournalError::io(&dir)(e)),
    };
    let mut days = Vec::new();
    for entry in entries {
        let name = entry.map_err(JournalError::io(&dir))?.file_name();
        if let Some(day) = name.to_str().and_then(|n| n.strip_prefix("date=")).and_then(|d| d.parse().ok()) {
            days.push(day);
        }
    }
    days.sort();
    Ok(days)
}
