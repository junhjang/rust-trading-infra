use crate::error::StoreError;
use crate::rows::Row;
use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tp_schema::{ColumnType, TableSpec, TsNs};

/// Rows per row group. Row groups are split by row count only, so the same rows give the same bytes.
pub const ROW_GROUP_ROWS: usize = 65_536;

/// Rows that a table holds as they are. More of them are held encoded and compressed until their row group is full,
/// which takes a fraction of the memory. This is a divisor of the row group and a multiple of the write batch size, so
/// that it does not change the bytes.
const HELD_ROWS: usize = 4_096;
const WRITE_BATCH_ROWS: usize = 1_024;
const _: () = assert!(ROW_GROUP_ROWS.is_multiple_of(HELD_ROWS) && HELD_ROWS.is_multiple_of(WRITE_BATCH_ROWS));

pub(crate) const META_TABLE: &str = "table";
pub(crate) const META_FORM: &str = "table_form";

/// A file that was written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WrittenFile {
    pub path: PathBuf,
    pub rows: u64,
    pub bytes: u64,
    pub sha256: String,
    /// Times of the first and last row.
    pub first_ts: Option<TsNs>,
    pub last_ts: Option<TsNs>,
}

pub(crate) fn arrow_schema(table: &TableSpec) -> SchemaRef {
    let fields: Vec<Field> = table
        .columns
        .iter()
        .map(|c| {
            let ty = match c.ty {
                ColumnType::Int64 => DataType::Int64,
                ColumnType::Int32 => DataType::Int32,
                ColumnType::Utf8 => DataType::Utf8,
            };
            // The unit of each column goes into the field metadata `unit`.
            let unit = HashMap::from([("unit".to_string(), c.unit.as_str().to_string())]);
            Field::new(c.name, ty, c.nullable).with_metadata(unit)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

/// Writer properties, with every setting that affects the bytes written out.
pub(crate) fn writer_properties(table: &TableSpec) -> Result<WriterProperties, StoreError> {
    let zstd = ZstdLevel::try_new(3).map_err(StoreError::parquet(Path::new(table.name)))?;
    let mut properties = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_created_by("rust-trading-infra".into())
        .set_compression(Compression::ZSTD(zstd))
        .set_max_row_group_size(ROW_GROUP_ROWS)
        .set_data_page_size_limit(1 << 20)
        .set_data_page_row_count_limit(20_000)
        .set_write_batch_size(WRITE_BATCH_ROWS)
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_key_value_metadata(Some(vec![
            KeyValue::new(META_TABLE.into(), table.name.to_string()),
            KeyValue::new(META_FORM.into(), table.form_hash()),
        ]));
    for column in table.columns {
        let path = ColumnPath::from(column.name);
        properties = match column.ty {
            ColumnType::Int64 | ColumnType::Int32 => {
                properties.set_column_encoding(path, Encoding::DELTA_BINARY_PACKED)
            }
            ColumnType::Utf8 => properties.set_column_dictionary_enabled(path, true),
        };
    }
    Ok(properties.build())
}

/// Writes `<dir>/<name>-<first 12 of sha256>.parquet` from rows that arrive in sort order. The same content
/// gets the same name.
///
/// Holds at most one row group, most of it compressed. The file is open only while a row group is written to it, so
/// that many symbols do not mean many open files.
pub(crate) struct TableWriter<R> {
    dir: PathBuf,
    name: String,
    open: Option<ArrowWriter<HashingFile>>,
    waiting: Vec<R>,
    rows: u64,
    last_key: Option<i64>,
    first_ts: Option<TsNs>,
    last_ts: Option<TsNs>,
}

impl<R: Row> TableWriter<R> {
    pub fn new(dir: &Path, name: &str) -> Self {
        TableWriter {
            dir: dir.to_path_buf(),
            name: name.into(),
            open: None,
            waiting: Vec::new(),
            rows: 0,
            last_key: None,
            first_ts: None,
            last_ts: None,
        }
    }

    pub fn push(&mut self, row: R) -> Result<(), StoreError> {
        let key = row.sort_key().0;
        debug_assert!(self.last_key.is_none_or(|last| last <= key), "rows must arrive in sort order");
        self.last_key = Some(key);
        self.first_ts = self.first_ts.or(row.time());
        self.last_ts = row.time().or(self.last_ts);
        self.rows += 1;
        self.waiting.push(row);
        if self.waiting.len() == HELD_ROWS { self.encode() } else { Ok(()) }
    }

    fn part(&self) -> PathBuf {
        self.dir.join(format!(".{}.{}.part", self.name, std::process::id()))
    }

    /// The writer writes a row group to the file once it has all of its rows.
    fn encode(&mut self) -> Result<(), StoreError> {
        let part = self.part();
        let schema = arrow_schema(R::TABLE);
        let mut writer = match self.open.take() {
            Some(writer) => writer,
            None => {
                fs::create_dir_all(&self.dir).map_err(StoreError::io(&self.dir))?;
                ArrowWriter::try_new(
                    HashingFile::new(&part),
                    schema.clone(),
                    Some(writer_properties(R::TABLE)?),
                )
                .map_err(StoreError::parquet(&part))?
            }
        };
        let batch =
            RecordBatch::try_new(schema, R::columns(&self.waiting)).map_err(StoreError::parquet(&part))?;
        writer.write(&batch).map_err(StoreError::parquet(&part))?;
        if writer.in_progress_rows() == 0 {
            writer.sync().map_err(StoreError::io(&part))?;
        }
        self.waiting.clear();
        self.open = Some(writer);
        Ok(())
    }

    /// Moves the file to its final name. `None` if there were no rows.
    pub fn finish(mut self) -> Result<Option<WrittenFile>, StoreError> {
        if !self.waiting.is_empty() {
            self.encode()?;
        }
        let part = self.part();
        let Some(writer) = self.open else { return Ok(None) };
        let file = writer.into_inner().map_err(StoreError::parquet(&part))?;
        let (bytes, sha256) = file.finish().map_err(StoreError::io(&part))?;
        let path = self.dir.join(format!("{}-{}.parquet", self.name, &sha256[..12]));
        fs::rename(&part, &path).map_err(StoreError::io(&path))?;
        let (rows, first_ts, last_ts) = (self.rows, self.first_ts, self.last_ts);
        Ok(Some(WrittenFile { path, rows, bytes, sha256, first_ts, last_ts }))
    }
}

/// Computes size and hash while writing, so the finished file is not read again.
pub(crate) struct HashingFile {
    path: PathBuf,
    /// Open from a write to the next flush.
    file: Option<File>,
    hasher: Sha256,
    bytes: u64,
}

impl HashingFile {
    /// The file is created with the first write.
    pub(crate) fn new(path: &Path) -> Self {
        HashingFile { path: path.to_path_buf(), file: None, hasher: Sha256::new(), bytes: 0 }
    }

    fn file(&mut self) -> io::Result<&mut File> {
        let file = match self.file.take() {
            Some(file) => file,
            None if self.bytes == 0 => File::create(&self.path)?,
            None => File::options().append(true).open(&self.path)?,
        };
        Ok(self.file.insert(file))
    }

    pub(crate) fn finish(mut self) -> io::Result<(u64, String)> {
        self.file()?.sync_all()?;
        let hex = self.hasher.finalize().iter().fold(String::new(), |mut hex, b| {
            let _ = write!(hex, "{b:02x}");
            hex
        });
        Ok((self.bytes, hex))
    }
}

impl Write for HashingFile {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let written = self.file()?.write(buffer)?;
        self.hasher.update(&buffer[..written]);
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rows::Arrived;
    use tp_schema::*;

    fn quote(n: u64) -> Arrived<Quote> {
        let row = Quote {
            venue: Venue::Okx,
            symbol: "X".into(),
            ts_event: Some(TsNs(n as i64)),
            ts_recv: TsNs(n as i64),
            update_id: n,
            bid_price: Fixed(99),
            bid_qty: Fixed(1),
            ask_price: Fixed(101),
            ask_qty: Fixed(1),
            flags: Flags::default(),
        };
        Arrived { arrival_index: n, row }
    }

    #[test]
    fn the_file_is_open_only_while_a_row_group_is_written() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = TableWriter::new(dir.path(), "x");
        let is_open = |w: &TableWriter<_>| w.open.as_ref().is_some_and(|w| w.inner().file.is_some());
        let group = ROW_GROUP_ROWS as u64;
        for n in 0..group - 1 {
            writer.push(quote(n)).unwrap();
        }
        assert!(!writer.part().exists(), "nothing is written before the row group is full");
        assert!(writer.waiting.len() < HELD_ROWS, "the other rows are held compressed");
        writer.push(quote(group - 1)).unwrap();
        assert!(writer.part().exists() && !is_open(&writer));
        for n in group..2 * group + 1 {
            writer.push(quote(n)).unwrap();
            assert!(!is_open(&writer));
        }
        let written = writer.finish().unwrap().unwrap();
        assert_eq!(written.bytes, fs::metadata(&written.path).unwrap().len());
        let hash = Sha256::digest(fs::read(&written.path).unwrap());
        assert_eq!(written.sha256, hash.iter().map(|b| format!("{b:02x}")).collect::<String>());
        let reader =
            parquet::file::reader::SerializedFileReader::new(File::open(&written.path).unwrap()).unwrap();
        let groups = parquet::file::reader::FileReader::metadata(&reader).row_groups().iter();
        assert_eq!(groups.map(|g| g.num_rows()).collect::<Vec<_>>(), [group as i64, group as i64, 1]);
    }
}
