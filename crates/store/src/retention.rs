//! Raw journal retention. Looks for reasons to keep each day ([`KeepReason`]) and deletes
//! only days without any.

use crate::catalog::Catalog;
use crate::error::StoreError;
use crate::manifest::{Dataset, InputFile, Manifest};
use crate::replica::{Remote, is_published};
use std::fs;
use std::path::Path;
use tp_journal::{DayFiles, Seal, list_days};
use tp_schema::{UtcDay, Venue};

/// If this file is in the directory, an operator has put the day on hold.
const HOLD_NAME: &str = "HOLD";

pub struct RetentionInputs<'a> {
    pub journal_root: &'a Path,
    pub catalog: &'a Catalog,
    pub endpoint: &'a str,
    pub venue: Venue,
    pub today: UtcDay,
    /// Raw journals of this many days before today are always kept.
    pub keep_days: i32,
    pub remote: &'a dyn Remote,
    /// Whether the raw messages of the day passed the schema check. `false` if they were not checked.
    pub shape_passed: &'a dyn Fn(UtcDay) -> bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum KeepReason {
    TooRecent,
    Held,
    NotSealed,
    NotNormalized,
    /// The raw journal differs from the one the normalized data was made from.
    InputsChanged,
    ShapeNotPassed,
    /// The day is not at the replica, or a file there is not what the manifest says.
    NotReplicated,
    /// A file about the day cannot be read or is not as sealed, or was so when the day was closed.
    Damaged,
}

impl KeepReason {
    /// What a person has to look at. `None` if it is meant to be so, or if the results of the day already say it.
    pub fn problem(self) -> Option<&'static str> {
        match self {
            KeepReason::InputsChanged => Some("the stored day was made from other files"),
            KeepReason::NotReplicated => Some("the copy is not complete"),
            KeepReason::Damaged => Some("its files are damaged"),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DayDecision {
    pub day: UtcDay,
    pub bytes: u64,
    /// Empty means the day will be deleted.
    pub keep: Vec<KeepReason>,
}

pub fn plan_retention(inputs: &RetentionInputs) -> Result<Vec<DayDecision>, StoreError> {
    let days = list_days(inputs.journal_root, inputs.endpoint)?;
    Ok(days.into_iter().map(|day| decide(inputs, day)).collect())
}

/// Whatever is wrong with the files of a day is a reason to keep it, and must not hold up the others.
fn decide(inputs: &RetentionInputs, day: UtcDay) -> DayDecision {
    let files = DayFiles::new(inputs.journal_root, inputs.endpoint, day);
    let size = |seal: Option<Seal>| seal.map_or(0, |s| s.files.iter().map(|f| f.size).sum());
    if inputs.today.days_since(day) <= inputs.keep_days {
        // The other checks hash all files.
        let bytes = size(files.seal().unwrap_or_default());
        return DayDecision { day, bytes, keep: vec![KeepReason::TooRecent] };
    }
    let mut keep = Vec::new();
    let mut check = |ok: bool, reason: KeepReason| {
        if !ok {
            keep.push(reason);
        }
    };
    check(!files.dir().join(HOLD_NAME).exists(), KeepReason::Held);
    let (seal, own) = (files.verified_seal(), inputs.catalog.manifest(Dataset::Market, inputs.venue, day));
    let was_damaged = matches!(&own, Ok(Some(own)) if own.damage().is_some());
    check(seal.is_ok() && own.is_ok() && !was_damaged, KeepReason::Damaged);
    check(!matches!(seal, Ok(None)), KeepReason::NotSealed);
    check(!matches!(own, Ok(None)), KeepReason::NotNormalized);
    let (seal, own) = (seal.unwrap_or_default(), own.unwrap_or_default());
    if let (Some(seal), Some(own)) = (&seal, &own) {
        check(same_inputs(own, inputs.endpoint, day, seal), KeepReason::InputsChanged);
        let replicated = is_published(own, inputs.remote).unwrap_or(false);
        check(replicated && inputs.catalog.verify(own).is_ok(), KeepReason::NotReplicated);
    }
    check((inputs.shape_passed)(day), KeepReason::ShapeNotPassed);
    DayDecision { day, bytes: size(seal), keep }
}

fn same_inputs(manifest: &Manifest, endpoint: &str, day: UtcDay, seal: &Seal) -> bool {
    let of_day = |i: &&InputFile| i.day == day && i.endpoint == endpoint;
    let used = manifest.inputs.iter().filter(of_day).map(|i| (&i.name, i.size, &i.sha256));
    used.eq(seal.files.iter().map(|f| (&f.name, f.size, &f.sha256)))
}

/// Deletes as planned and returns the deleted days. Checks again right before deleting, so that days that
/// changed after planning are kept.
pub fn apply_retention(inputs: &RetentionInputs, plan: &[DayDecision]) -> Result<Vec<UtcDay>, StoreError> {
    let mut deleted = Vec::new();
    for decision in plan.iter().filter(|d| d.keep.is_empty()) {
        if decide(inputs, decision.day).keep.is_empty() {
            let files = DayFiles::new(inputs.journal_root, inputs.endpoint, decision.day);
            fs::remove_dir_all(files.dir()).map_err(StoreError::io(files.dir()))?;
            deleted.push(decision.day);
        }
    }
    Ok(deleted)
}
