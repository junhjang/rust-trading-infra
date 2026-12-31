//! Detects schema changes in raw messages.
//!
//! Takes the key paths and value types of a sample of the messages of each kind, spread evenly over the day, and
//! compares them with earlier days.
//! Reports new kinds, changed keys or types, parse failures and sudden changes in row counts.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::path::Path;
use tp_journal::{DayFiles, JournalError, SegmentReader};
use tp_normalize::{VenueCodec, codec_for};
use tp_schema::{JournalEntry, Origin, UtcDay, Venue};

#[derive(Clone, Copy, Debug)]
pub struct ShapeLimits {
    /// Number of messages to inspect per kind, divided evenly between the parts of the day.
    pub frames_per_kind: u64,
    /// Maximum number of messages to scan per day, from frames spread evenly over it. The cost of the check is
    /// proportional to this.
    pub frames_total: u64,
    /// Number of unparsed messages that is still acceptable.
    pub unparsed_max: u64,
    /// A row count is unusual if its ratio to the median of earlier days is outside this range.
    pub row_ratio: (f64, f64),
}

impl Default for ShapeLimits {
    fn default() -> Self {
        ShapeLimits { frames_per_kind: 1_000, frames_total: 400_000, unparsed_max: 0, row_ratio: (0.1, 10.0) }
    }
}

/// Message kind to a set of key paths with types, for example `data[].px:string`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shape {
    pub kinds: BTreeMap<String, BTreeSet<String>>,
}

impl Shape {
    pub fn add(&mut self, kind: String, message: &Value) {
        walk(message, String::new(), self.kinds.entry(kind).or_default());
    }

    /// Adds the kinds of earlier days that did not appear in this one, so that they stay known.
    pub fn carry_over(&mut self, earlier: &Shape) {
        for (kind, keys) in &earlier.kinds {
            self.kinds.entry(kind.clone()).or_insert_with(|| keys.clone());
        }
    }

    /// Merges the shapes of several days into one baseline. Kinds that do not appear every day stay in it.
    pub fn merge(&mut self, other: &Shape) {
        for (kind, keys) in &other.kinds {
            self.kinds.entry(kind.clone()).or_default().extend(keys.iter().cloned());
        }
    }
}

fn walk(value: &Value, path: String, keys: &mut BTreeSet<String>) {
    let ty = match value {
        Value::Object(map) => {
            for (key, inner) in map {
                let dot = if path.is_empty() { "" } else { "." };
                walk(inner, format!("{path}{dot}{key}"), keys);
            }
            return;
        }
        Value::Array(items) => {
            for item in items {
                walk(item, format!("{path}[]"), keys);
            }
            return;
        }
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
    };
    keys.insert(format!("{path}:{ty}"));
}

/// The day is divided into this many parts. Each kind has its share of messages in every part.
const PARTS: u64 = 24;

/// Extracts the shape of one day of raw messages from a sample: frames of the journal that are evenly spread
/// over the day, up to the limits. A day that is small enough is read completely. The same raw data give the same
/// shape.
pub fn load_shape(
    journal_root: &Path,
    endpoint: &str,
    venue: Venue,
    day: UtcDay,
    limits: &ShapeLimits,
) -> Result<Shape, JournalError> {
    let codec: &dyn VenueCodec = codec_for(venue);
    let files = DayFiles::new(journal_root, endpoint, day).segments()?;
    let sizes: Vec<u64> = files
        .iter()
        .map(|path| {
            let io = |source| JournalError::Io { path: path.clone(), source };
            fs::metadata(path).map(|m| m.len()).map_err(io)
        })
        .collect::<Result<_, _>>()?;
    let day_bytes = sizes.iter().sum::<u64>().max(1);
    let per_part = limits.frames_per_kind.div_ceil(PARTS);
    let mut shape = Shape::default();
    let mut seen: BTreeMap<(String, u64), u64> = BTreeMap::new();
    let (mut total, mut read, mut base, mut next) = (0, 0, 0, 0);
    for (path, size) in files.iter().zip(sizes) {
        let mut reader = SegmentReader::open(path)?;
        while next < base + size {
            // Closing the day says how much of a damaged file could not be read.
            let Ok(Some((begin, entries))) = reader.frame_from(next - base) else { break };
            let begin = base + begin;
            let part = u128::from(begin) * u128::from(PARTS) / u128::from(day_bytes);
            for entry in entries {
                let JournalEntry::Frame(frame) = entry else { continue };
                if !matches!(frame.origin, Origin::Ws { .. }) {
                    continue;
                }
                total += 1;
                if total > limits.frames_total {
                    return Ok(shape);
                }
                // Raw messages that are not JSON are counted by the unparsed check.
                let Ok(message) = serde_json::from_slice::<Value>(&frame.payload) else { continue };
                let Some(kind) = codec.kind(&message) else { continue };
                let count = seen.entry((kind.clone(), part as u64)).or_default();
                *count += 1;
                if *count <= per_part {
                    shape.add(kind, &message);
                }
            }
            read += 1;
            // Frames differ in size, so what is left of the limit is spread over the rest of the day each time.
            let per_frame = (total / read).max(1);
            let frames_left = (limits.frames_total - total) / per_frame;
            next = begin + (day_bytes.saturating_sub(begin) / (frames_left + 1)).max(1);
        }
        base += size;
        next = next.max(base);
    }
    Ok(shape)
}

/// Input of the comparison.
pub struct ShapeCheck<'a> {
    pub today: &'a Shape,
    /// Merged shape of earlier days. `None` on the first day, when shapes are not compared.
    pub baseline: Option<&'a Shape>,
    pub unparsed: u64,
    /// (table/symbol, rows today, rows on earlier days)
    pub rows: &'a [(String, u64, Vec<u64>)],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "problem", rename_all = "snake_case")]
pub enum ShapeProblem {
    Unparsed { count: u64 },
    NewKind { kind: String },
    KeysChanged { kind: String, added: Vec<String>, removed: Vec<String> },
    RowCount { stream: String, today: u64, usual: u64 },
}

impl fmt::Display for ShapeProblem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ShapeProblem::Unparsed { count: 1 } => {
                f.write_str("1 message could not be read (kept as raw data)")
            }
            ShapeProblem::Unparsed { count } => {
                write!(f, "{count} messages could not be read (kept as raw data)")
            }
            ShapeProblem::NewKind { kind } => write!(f, "new message kind {kind}"),
            ShapeProblem::KeysChanged { kind, added, removed } => {
                write!(f, "changed fields in {kind}: added {added:?}, removed {removed:?}")
            }
            ShapeProblem::RowCount { stream, today, usual } => {
                write!(f, "{today} rows of {stream} instead of about {usual}")
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShapeReport {
    pub passed: bool,
    pub problems: Vec<ShapeProblem>,
}

pub fn check_shape(check: &ShapeCheck, limits: &ShapeLimits) -> ShapeReport {
    let mut problems = Vec::new();
    if check.unparsed > limits.unparsed_max {
        problems.push(ShapeProblem::Unparsed { count: check.unparsed });
    }
    if let Some(baseline) = check.baseline {
        for (kind, keys) in &check.today.kinds {
            let Some(before) = baseline.kinds.get(kind) else {
                problems.push(ShapeProblem::NewKind { kind: kind.clone() });
                continue;
            };
            let added: Vec<_> = keys.difference(before).cloned().collect();
            let removed: Vec<_> = before.difference(keys).cloned().collect();
            if !added.is_empty() || !removed.is_empty() {
                problems.push(ShapeProblem::KeysChanged { kind: kind.clone(), added, removed });
            }
        }
    }
    for (stream, today, earlier) in check.rows {
        let mut earlier = earlier.clone();
        earlier.sort_unstable();
        let Some(usual) = earlier.get(earlier.len() / 2).copied().filter(|n| *n > 0) else { continue };
        let ratio = *today as f64 / usual as f64;
        if ratio < limits.row_ratio.0 || ratio > limits.row_ratio.1 {
            problems.push(ShapeProblem::RowCount { stream: stream.clone(), today: *today, usual });
        }
    }
    ShapeReport { passed: problems.is_empty(), problems }
}
