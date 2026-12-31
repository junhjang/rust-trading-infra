use crate::close_day::write_table;
use crate::error::StoreError;
use crate::manifest::{Dataset, FileEntry, InputFile, Manifest, commit_day};
use crate::parquet_file::META_FORM;
use crate::rows::Row;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use tp_journal::sha256_file;
use tp_schema::{Gap, InstrumentSnapshot, Symbol, UtcDay, Venue};

const READ_BATCH_ROWS: usize = 8_192;

/// The only way to read the store. Opens the files listed in the manifest and never scans directories.
#[derive(Clone, Debug)]
pub struct Catalog {
    root: PathBuf,
}

impl Catalog {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Catalog { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn manifest(
        &self,
        dataset: Dataset,
        venue: Venue,
        day: UtcDay,
    ) -> Result<Option<Manifest>, StoreError> {
        Manifest::load(&self.root, dataset, venue, day)
    }

    /// Days that have a manifest of this dataset, oldest first.
    pub fn days(&self, dataset: Dataset, venue: Venue) -> Result<Vec<UtcDay>, StoreError> {
        let any = Manifest::path(&self.root, dataset, venue, UtcDay(0));
        let Some(dir) = any.parent().filter(|d| d.exists()) else { return Ok(Vec::new()) };
        let mut days = Vec::new();
        for entry in fs::read_dir(dir).map_err(StoreError::io(dir))? {
            let name = entry.map_err(StoreError::io(dir))?.file_name().to_string_lossy().into_owned();
            let day = name.strip_prefix("date=").and_then(|n| n.strip_suffix(".json"));
            days.extend(day.and_then(|d| d.parse::<UtcDay>().ok()));
        }
        days.sort();
        Ok(days)
    }

    /// The rules of a symbol as they were known on `day`: the first ones received on that day, or else the
    /// last ones from before it. `None` if there are only later ones.
    pub fn instrument(
        &self,
        venue: Venue,
        symbol: &Symbol,
        day: UtcDay,
    ) -> Result<Option<InstrumentSnapshot>, StoreError> {
        if let Some(first) = self.rows::<InstrumentSnapshot>(venue, day, symbol)?.next() {
            return first.map(Some);
        }
        let days = self.days(Dataset::Reference, venue)?;
        for earlier in days.into_iter().rev().filter(|d| *d < day) {
            if let Some(last) = self.rows::<InstrumentSnapshot>(venue, earlier, symbol)?.last() {
                return last.map(Some);
            }
        }
        Ok(None)
    }

    /// Reads one day of one symbol from table `R` in sort order. Empty if that day or symbol does not exist.
    pub fn rows<R: Row>(&self, venue: Venue, day: UtcDay, symbol: &Symbol) -> Result<RowIter<R>, StoreError> {
        let manifest = self.manifest(R::DATASET, venue, day)?;
        let files = manifest.map(|m| m.files).unwrap_or_default();
        let entry = files.iter().find(|f| f.table == R::TABLE.name && f.symbol.as_ref() == Some(symbol));
        entry.map_or(Ok(RowIter::empty(venue)), |e| RowIter::open(self.root.join(&e.path), venue))
    }

    /// Symbols that have a file in this table on that day.
    pub fn symbols<R: Row>(&self, venue: Venue, day: UtcDay) -> Result<Vec<Symbol>, StoreError> {
        let files = self.manifest(R::DATASET, venue, day)?.map(|m| m.files).unwrap_or_default();
        Ok(files.into_iter().filter(|f| f.table == R::TABLE.name).filter_map(|f| f.symbol).collect())
    }

    /// Gap records. `None` if the day has not been closed, which is different from "no gaps".
    pub fn gaps(&self, venue: Venue, day: UtcDay) -> Result<Option<Vec<Gap>>, StoreError> {
        let Some(manifest) = self.manifest(Dataset::Market, venue, day)? else { return Ok(None) };
        let Some(entry) = manifest.files.iter().find(|f| f.table == "gaps") else { return Ok(None) };
        let path = self.root.join(&entry.path);
        let text = fs::read_to_string(&path).map_err(StoreError::io(&path))?;
        let parsed: Result<Vec<Gap>, _> = text.lines().map(serde_json::from_str).collect();
        parsed.map(Some).map_err(|e| StoreError::BadManifest { path, detail: e.to_string() })
    }

    /// Writes one day of a dataset that has a single table.
    pub fn commit<R: Row>(
        &self,
        venue: Venue,
        day: UtcDay,
        inputs: Vec<InputFile>,
        rows: BTreeMap<Symbol, Vec<R>>,
        counts: BTreeMap<String, u64>,
    ) -> Result<Manifest, StoreError> {
        let files = write_table(&self.root, venue, day, rows)?;
        commit_day(&self.root, R::DATASET, venue, day, inputs, files, counts)
    }

    /// Checks the files listed in the manifest against the disk, including their hashes.
    pub fn verify(&self, manifest: &Manifest) -> Result<(), StoreError> {
        manifest.files.iter().try_for_each(|f| self.verify_file(f))
    }

    fn verify_file(&self, entry: &FileEntry) -> Result<(), StoreError> {
        let path = self.root.join(&entry.path);
        let actual = sha256_file(&path).map_err(StoreError::io(&path))?;
        if actual == entry.sha256 {
            return Ok(());
        }
        Err(StoreError::Damaged { path, detail: format!("expected {}, found {actual}", entry.sha256) })
    }
}

/// Returns rows while reading the file piece by piece. Never loads a whole day into memory.
pub struct RowIter<R> {
    source: Option<(PathBuf, ParquetRecordBatchReader)>,
    venue: Venue,
    batch: std::vec::IntoIter<R>,
}

impl<R: Row> RowIter<R> {
    fn empty(venue: Venue) -> Self {
        RowIter { source: None, venue, batch: Vec::new().into_iter() }
    }

    fn open(path: PathBuf, venue: Venue) -> Result<Self, StoreError> {
        let file = File::open(&path).map_err(StoreError::io(&path))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(StoreError::parquet(&path))?;
        let metadata = builder.metadata().file_metadata().key_value_metadata();
        let found = metadata.and_then(|m| m.iter().find(|kv| kv.key == META_FORM)?.value.clone());
        let expected = R::TABLE.form_hash();
        if found.as_ref() != Some(&expected) {
            return Err(StoreError::WrongForm { path, expected, found });
        }
        let reader = builder.with_batch_size(READ_BATCH_ROWS).build().map_err(StoreError::parquet(&path))?;
        Ok(RowIter { source: Some((path, reader)), venue, batch: Vec::new().into_iter() })
    }
}

impl<R: Row> Iterator for RowIter<R> {
    type Item = Result<R, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(row) = self.batch.next() {
                return Some(Ok(row));
            }
            let (path, reader) = self.source.as_mut()?;
            let read = reader.next()?.map_err(|e| e.to_string()).and_then(|b| R::read(&b, self.venue));
            match read {
                Ok(rows) => self.batch = rows.into_iter(),
                Err(detail) => {
                    let error = StoreError::Parquet { path: path.clone(), detail };
                    self.source = None;
                    return Some(Err(error));
                }
            }
        }
    }
}
