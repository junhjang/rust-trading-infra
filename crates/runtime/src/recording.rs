//! Records everything a core was fed, and feeds it again to a new core.
//!
//! A core has no other input than what is recorded here, so the second one has to place the same orders. This
//! shows afterwards why an order was sent, on another machine and with a debugger if needed.

use crate::lines::{self, Lines};
use crate::{Core, Effect, Input};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::path::Path;
use tp_execution::{ConfigError, LogLine};
use tp_schema::{Record, TsNs, Venue};
use tp_strategy::OrderIds;

/// One line of the file of recorded inputs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Recorded {
    /// A core was restored from the order journals, which had this many lines.
    Started {
        ids: OrderIds,
        lines: BTreeMap<Venue, usize>,
    },
    /// Earlier market data of the day, fed after a restart.
    WarmUp {
        record: Record,
    },
    Turn {
        now: TsNs,
        input: Input,
    },
    /// The log was closed, so nothing before this is missing. Not there if the process was killed.
    End,
}

/// Appends to a file with one JSON object per line, on a thread of its own.
pub struct InputLog(Lines<Recorded>);

impl InputLog {
    /// Opens the file, and cuts off a last line that a crash left half written.
    pub fn open(path: &Path) -> io::Result<InputLog> {
        // A start tells which journal lines belong to this process, so it does not wait.
        let is_start = |one: &Recorded| matches!(one, Recorded::Started { .. });
        Lines::open(path, is_start, Some(Recorded::End)).map(InputLog)
    }

    /// Returns false if the file can no longer be written.
    pub fn push(&self, one: Recorded) -> bool {
        self.0.push(one)
    }

    /// Writes what is left, and returns the first error if there was one.
    pub fn finish(mut self) -> io::Result<()> {
        self.0.close()
    }
}

/// Reads a file of recorded inputs, and returns the size of its complete lines. Leaves out a last line that was
/// cut off by a crash.
pub fn read_inputs(path: &Path) -> io::Result<(Vec<Recorded>, u64)> {
    lines::read(path)
}

/// The first line of an order journal that the new core did not write in the same way. `journal` is `None` if it
/// wrote more lines, and `again` if it wrote fewer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Difference {
    pub venue: Venue,
    /// Line number in the journal, from 1.
    pub line: usize,
    /// Which of the recorded inputs led to it, from 1.
    pub input: usize,
    pub journal: Option<LogLine>,
    pub again: Option<LogLine>,
}

/// The result of [`rerun`]: how many inputs were fed and whether the journal came out the same.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Rerun {
    pub starts: usize,
    pub inputs: usize,
    /// Journal lines that came out the same.
    pub same: usize,
    /// Journal lines whose inputs were lost when the process was killed.
    pub unchecked: usize,
    pub difference: Option<Difference>,
}

/// Why a recording cannot be fed again.
#[derive(Debug)]
pub enum RerunError {
    Config(ConfigError),
    /// The recording begins without a start, or an order journal is shorter than it was at a start.
    DoesNotFit(String),
}

impl fmt::Display for RerunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RerunError::Config(e) => write!(f, "{e}"),
            RerunError::DoesNotFit(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for RerunError {}

/// The order journals by exchange.
pub type Journals = BTreeMap<Venue, Vec<LogLine>>;

/// Feeds recorded inputs to new cores and compares the order journals line by line. `make` creates a core with
/// the same configuration and strategies, from the first lines of each journal.
pub fn rerun(
    recorded: &[Recorded],
    journals: &Journals,
    make: impl Fn(BTreeMap<Venue, &[LogLine]>, OrderIds) -> Result<Core, ConfigError>,
) -> Result<Rerun, RerunError> {
    let mut result = Rerun::default();
    let starts: Vec<_> = recorded.iter().enumerate().filter_map(|(at, r)| Some((at, r.start()?))).collect();
    if starts.first().is_none_or(|(at, _)| *at != 0) {
        return Err(RerunError::DoesNotFit("the recording does not begin with a start".into()));
    }
    for (nth, (first, (ids, lines))) in starts.iter().enumerate() {
        let next = starts.get(nth + 1);
        let inputs = &recorded[first + 1..next.map_or(recorded.len(), |(at, _)| *at)];
        // The lines that this process found, and those that it wrote.
        let (mut before, mut written) = (BTreeMap::new(), BTreeMap::new());
        for (venue, journal) in journals {
            let from = lines.get(venue).copied().unwrap_or(0);
            let to = next.map_or(journal.len(), |(_, (_, lines))| lines.get(venue).copied().unwrap_or(0));
            let shorter = || {
                RerunError::DoesNotFit(format!(
                    "{venue}: {} journal lines, but {to} at a start",
                    journal.len()
                ))
            };
            before.insert(*venue, journal.get(..from).ok_or_else(shorter)?);
            written.insert(*venue, journal.get(from..to).ok_or_else(shorter)?);
        }
        let core = make(before, (*ids).clone()).map_err(RerunError::Config)?;
        result.starts += 1;
        if let Some(mut difference) = compare(core, first + 1, inputs, written, &mut result) {
            difference.line += lines.get(&difference.venue).copied().unwrap_or(0);
            result.difference = Some(difference);
            break;
        }
    }
    Ok(result)
}

/// Feeds the inputs of one process. `written` are the journal lines that it wrote.
fn compare(
    mut core: Core,
    offset: usize,
    inputs: &[Recorded],
    mut written: BTreeMap<Venue, &[LogLine]>,
    result: &mut Rerun,
) -> Option<Difference> {
    let mut count: BTreeMap<Venue, usize> = BTreeMap::new();
    let complete = inputs.last() == Some(&Recorded::End);
    for (index, one) in inputs.iter().enumerate() {
        let input = offset + index + 1;
        let (now, turn) = match one {
            Recorded::WarmUp { record } => {
                core.warm_up(record);
                continue;
            }
            Recorded::Turn { now, input } => (*now, input.clone()),
            Recorded::Started { .. } | Recorded::End => continue,
        };
        result.inputs += 1;
        for effect in core.handle(now, turn) {
            let Effect::Log(venue, again) = effect else { continue };
            let journal = written.entry(venue).or_default().split_off_first();
            if journal.is_none() && !complete && index + 1 == inputs.len() {
                // The process was killed while it handled this input.
                continue;
            }
            let line = count.entry(venue).or_default();
            *line += 1;
            if journal != Some(&again) {
                let journal = journal.cloned();
                return Some(Difference { venue, line: *line, input, journal, again: Some(again) });
            }
            result.same += 1;
        }
    }
    for (venue, left) in written {
        match left.first() {
            Some(line) if complete => {
                let (journal, input) = (Some(line.clone()), offset + inputs.len());
                let line = count.get(&venue).copied().unwrap_or(0) + 1;
                return Some(Difference { venue, line, input, journal, again: None });
            }
            _ => result.unchecked += left.len(),
        }
    }
    None
}

impl Recorded {
    fn start(&self) -> Option<(&OrderIds, &BTreeMap<Venue, usize>)> {
        match self {
            Recorded::Started { ids, lines } => Some((ids, lines)),
            _ => None,
        }
    }
}
