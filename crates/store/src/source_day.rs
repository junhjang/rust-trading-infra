//! Days of data that is requested instead of streamed, such as events of a blockchain or reference rates.
//!
//! ```text
//! <root>/normalized/<table>/source=<source>/date=<UTC day>/<item>-<first 12 of sha256>.parquet
//!        manifest/sources/<table>/source=<source>/<item>/date=<day>.json
//! ```
//!
//! The rows are [`Cell`]s in the order of the columns of the table, so a new table needs no code here.

use crate::close_day::relative;
use crate::error::StoreError;
use crate::manifest::{FileEntry, InputFile};
use crate::parquet_file::{HashingFile, META_FORM, ROW_GROUP_ROWS, arrow_schema, writer_properties};
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tp_journal::{replace_file, sha256_file};
use tp_schema::{Column, ColumnType, SCHEMA_VERSION, TableSpec, TsNs, Unit, UtcDay};

/// One value of a row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cell {
    Int(i64),
    Text(String),
    Null,
}

/// What a source makes, and under which names it is stored.
#[derive(Clone, Debug)]
pub struct SourceId {
    pub table: &'static TableSpec,
    /// Where it comes from, such as `ethereum`.
    pub source: String,
    /// What it is about, such as `USDC`.
    pub item: String,
}

impl fmt::Display for SourceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.source, self.item)
    }
}

/// Whether the rows of a day agree with something that does not come from the same answers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "result", content = "detail")]
pub enum Check {
    Passed(String),
    Failed(String),
    /// There was nothing to compare with.
    NotPossible(String),
}

/// The manifest of one source and day.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceDay {
    pub schema_version: String,
    pub table: String,
    pub source: String,
    pub item: String,
    pub day: UtcDay,
    /// Increases only when the content changes.
    pub revision: u32,
    pub check: Check,
    /// What else the source says about the day.
    pub facts: BTreeMap<String, String>,
    /// The raw files that the day was made from.
    pub inputs: Vec<InputFile>,
    /// `None` if the day has no rows.
    pub file: Option<FileEntry>,
}

/// What [`SourceDay::commit`] stores.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceRows {
    pub rows: Vec<Vec<Cell>>,
    pub check: Check,
    pub facts: BTreeMap<String, String>,
}

impl SourceDay {
    fn dir(root: &Path, id: &SourceId) -> PathBuf {
        let dir = root.join("manifest").join("sources").join(id.table.name);
        dir.join(format!("source={}", id.source)).join(&id.item)
    }

    fn path_of(root: &Path, id: &SourceId, day: UtcDay) -> PathBuf {
        Self::dir(root, id).join(format!("date={day}.json"))
    }

    /// Where the manifest of this day is.
    pub fn path(&self, root: &Path) -> PathBuf {
        let dir = root.join("manifest").join("sources").join(&self.table);
        dir.join(format!("source={}", self.source)).join(&self.item).join(format!("date={}.json", self.day))
    }

    pub fn load(root: &Path, id: &SourceId, day: UtcDay) -> Result<Option<Self>, StoreError> {
        Self::read(&Self::path_of(root, id, day))
    }

    fn read(path: &Path) -> Result<Option<Self>, StoreError> {
        match fs::read(path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| StoreError::BadManifest { path: path.into(), detail: e.to_string() }),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(StoreError::io(path)(e)),
        }
    }

    /// Every stored day of every source, by table, source, item and day.
    pub fn all(root: &Path) -> Result<Vec<Self>, StoreError> {
        let mut paths = vec![root.join("manifest").join("sources")];
        let mut days = Vec::new();
        while let Some(path) = paths.pop() {
            if path.is_dir() {
                for entry in fs::read_dir(&path).map_err(StoreError::io(&path))? {
                    paths.push(entry.map_err(StoreError::io(&path))?.path());
                }
            } else if path.extension().is_some_and(|e| e == "json") {
                days.extend(Self::read(&path)?);
            }
        }
        days.sort_by(|a, b| {
            (&a.table, &a.source, &a.item, a.day).cmp(&(&b.table, &b.source, &b.item, b.day))
        });
        Ok(days)
    }

    /// Stores the rows, which have to be in the order of the sort key. Changes nothing if they are stored already.
    pub fn commit(
        root: &Path,
        id: &SourceId,
        day: UtcDay,
        SourceRows { rows, check, facts }: SourceRows,
        inputs: Vec<InputFile>,
    ) -> Result<Self, StoreError> {
        let previous = Self::load(root, id, day)?;
        let mut new = SourceDay {
            schema_version: SCHEMA_VERSION.into(),
            table: id.table.name.into(),
            source: id.source.clone(),
            item: id.item.clone(),
            day,
            revision: previous.as_ref().map_or(1, |p| p.revision),
            check,
            facts,
            inputs,
            file: write(root, id, day, &rows)?,
        };
        let Some(previous) = previous else { return new.save(root) };
        if new == previous {
            return Ok(new);
        }
        new.revision += 1;
        let new = new.save(root)?;
        let old = previous.file.filter(|old| new.file.as_ref().is_none_or(|file| file.path != old.path));
        if let Some(old) = old {
            let path = root.join(&old.path);
            fs::remove_file(&path).map_err(StoreError::io(&path))?;
        }
        Ok(new)
    }

    fn save(self, root: &Path) -> Result<Self, StoreError> {
        let path = self.path(root);
        let text = serde_json::to_vec_pretty(&self)
            .map_err(|e| StoreError::BadManifest { path: path.clone(), detail: e.to_string() })?;
        replace_file(&path, &text).map_err(StoreError::io(&path))?;
        Ok(self)
    }

    /// The stored rows.
    pub fn rows(&self, root: &Path) -> Result<Vec<Vec<Cell>>, StoreError> {
        let Some(file) = &self.file else { return Ok(Vec::new()) };
        let path = root.join(&file.path);
        let table = TableSpec::by_name(&self.table).ok_or_else(|| StoreError::BadManifest {
            path: path.clone(),
            detail: format!("unknown table {}", self.table),
        })?;
        read(&path, table)
    }

    /// Checks the hash of the stored file.
    pub fn verify(&self, root: &Path) -> Result<(), StoreError> {
        let Some(file) = &self.file else { return Ok(()) };
        let path = root.join(&file.path);
        let actual = sha256_file(&path).map_err(StoreError::io(&path))?;
        if actual == file.sha256 {
            return Ok(());
        }
        Err(StoreError::Damaged { path, detail: format!("expected {}, found {actual}", file.sha256) })
    }
}

fn write(
    root: &Path,
    id: &SourceId,
    day: UtcDay,
    rows: &[Vec<Cell>],
) -> Result<Option<FileEntry>, StoreError> {
    if rows.is_empty() {
        return Ok(None);
    }
    let dir = root.join("normalized").join(id.table.name).join(format!("source={}", id.source));
    let dir = dir.join(format!("date={day}"));
    fs::create_dir_all(&dir).map_err(StoreError::io(&dir))?;
    let part = dir.join(format!(".{}.{}.part", id.item, std::process::id()));
    let schema = arrow_schema(id.table);
    let file = HashingFile::new(&part);
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(writer_properties(id.table)?))
        .map_err(StoreError::parquet(&part))?;
    for group in rows.chunks(ROW_GROUP_ROWS) {
        let columns = id.table.columns.iter().enumerate().map(|(n, column)| to_array(group, n, column));
        let columns = columns.collect::<Result<Vec<_>, _>>().map_err(StoreError::parquet(&part))?;
        let batch = RecordBatch::try_new(schema.clone(), columns).map_err(StoreError::parquet(&part))?;
        writer.write(&batch).map_err(StoreError::parquet(&part))?;
    }
    let file = writer.into_inner().map_err(StoreError::parquet(&part))?;
    let (bytes, sha256) = file.finish().map_err(StoreError::io(&part))?;
    let path = dir.join(format!("{}-{}.parquet", id.item, &sha256[..12]));
    fs::rename(&part, &path).map_err(StoreError::io(&path))?;
    // The first column that is a time.
    let time = id.table.columns.iter().position(|column| column.unit == Unit::NsUtc);
    let time_of = |row: Option<&Vec<Cell>>| match row?.get(time?)? {
        Cell::Int(ns) => Some(TsNs(*ns)),
        _ => None,
    };
    Ok(Some(FileEntry {
        table: id.table.name.into(),
        symbol: Some(id.item.as_str().into()),
        path: relative(root, &path),
        rows: rows.len() as u64,
        bytes,
        sha256,
        first_ts: time_of(rows.first()),
        last_ts: time_of(rows.last()),
    }))
}

/// The values of one column.
fn to_array(rows: &[Vec<Cell>], n: usize, column: &Column) -> Result<ArrayRef, String> {
    let wrong = |cell: Option<&Cell>| format!("column '{}' cannot hold {cell:?}", column.name);
    let ints = || {
        rows.iter().map(|row| match row.get(n) {
            Some(Cell::Int(value)) => Ok(Some(*value)),
            Some(Cell::Null) if column.nullable => Ok(None),
            other => Err(wrong(other)),
        })
    };
    Ok(match column.ty {
        ColumnType::Int64 => Arc::new(ints().collect::<Result<Int64Array, _>>()?),
        ColumnType::Int32 => {
            let small = |value: Option<i64>| value.map(i32::try_from).transpose().map_err(|e| e.to_string());
            Arc::new(ints().map(|value| small(value?)).collect::<Result<Int32Array, _>>()?)
        }
        ColumnType::Utf8 => {
            let texts = rows.iter().map(|row| match row.get(n) {
                Some(Cell::Text(value)) => Ok(Some(value.as_str())),
                Some(Cell::Null) if column.nullable => Ok(None),
                other => Err(wrong(other)),
            });
            Arc::new(texts.collect::<Result<StringArray, _>>()?)
        }
    })
}

fn read(path: &Path, table: &TableSpec) -> Result<Vec<Vec<Cell>>, StoreError> {
    let file = File::open(path).map_err(StoreError::io(path))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(StoreError::parquet(path))?;
    let metadata = builder.metadata().file_metadata().key_value_metadata();
    let found = metadata.and_then(|m| m.iter().find(|kv| kv.key == META_FORM)?.value.clone());
    let expected = table.form_hash();
    if found.as_ref() != Some(&expected) {
        return Err(StoreError::WrongForm { path: path.into(), expected, found });
    }
    let mut rows = Vec::new();
    for batch in builder.build().map_err(StoreError::parquet(path))? {
        let batch = batch.map_err(StoreError::parquet(path))?;
        for i in 0..batch.num_rows() {
            rows.push(batch.columns().iter().map(|column| cell(column, i)).collect());
        }
    }
    Ok(rows)
}

fn cell(column: &ArrayRef, i: usize) -> Cell {
    if column.is_null(i) {
        return Cell::Null;
    }
    if let Some(ints) = column.as_primitive_opt::<Int64Type>() {
        return Cell::Int(ints.value(i));
    }
    if let Some(ints) = column.as_primitive_opt::<Int32Type>() {
        return Cell::Int(ints.value(i).into());
    }
    column.as_string_opt::<i32>().map_or(Cell::Null, |texts| Cell::Text(texts.value(i).into()))
}
