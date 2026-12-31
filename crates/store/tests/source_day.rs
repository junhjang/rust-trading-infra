//! Storing a day that was requested from a source.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::path::Path;
use tp_schema::UtcDay;
use tp_schema::table::FX_RATES;
use tp_store::{Cell, Check, SourceDay, SourceId, SourceRows};

const DAY: UtcDay = UtcDay(20_458); // 2026-01-05

fn id() -> SourceId {
    SourceId { table: &FX_RATES, source: "ecb".into(), item: "EUR".into() }
}

fn rows(rate: i64) -> SourceRows {
    let row = |currency: &str, rate| {
        let text = |text: &str| Cell::Text(text.into());
        vec![Cell::Int(DAY.start().0), Cell::Int(DAY.end().0), text("EUR"), text(currency), Cell::Int(rate)]
    };
    let rows = vec![row("KRW", 1_500_000_000_000), row("USD", rate)];
    SourceRows { rows, check: Check::Passed("ok".into()), facts: BTreeMap::new() }
}

fn commit(root: &Path, rows: SourceRows) -> SourceDay {
    SourceDay::commit(root, &id(), DAY, rows, Vec::new()).unwrap()
}

#[test]
fn a_day_reads_back_and_storing_it_again_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let first = commit(dir.path(), rows(1_040_000_000));
    assert_eq!(first.rows(dir.path()).unwrap(), rows(1_040_000_000).rows);
    assert_eq!(first.file.as_ref().unwrap().rows, 2);
    assert_eq!(commit(dir.path(), rows(1_040_000_000)), first);
    assert_eq!(SourceDay::all(dir.path()).unwrap(), [first]);
}

#[test]
fn a_correction_replaces_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let first = commit(dir.path(), rows(1_040_000_000));
    let second = commit(dir.path(), rows(1_050_000_000));
    assert_eq!((first.revision, second.revision), (1, 2));
    let path = |day: &SourceDay| dir.path().join(&day.file.as_ref().unwrap().path);
    assert!(!path(&first).exists() && path(&second).exists());
    assert_eq!(SourceDay::load(dir.path(), &id(), DAY).unwrap(), Some(second));
}

#[test]
fn a_day_without_rows_is_stored_without_a_file() {
    let dir = tempfile::tempdir().unwrap();
    commit(dir.path(), rows(1_040_000_000));
    let empty = commit(dir.path(), SourceRows { rows: Vec::new(), ..rows(0) });
    assert_eq!((&empty.file, empty.rows(dir.path()).unwrap().len()), (&None, 0));
    empty.verify(dir.path()).unwrap();
}

#[test]
fn a_damaged_file_is_found() {
    let dir = tempfile::tempdir().unwrap();
    let day = commit(dir.path(), rows(1_040_000_000));
    day.verify(dir.path()).unwrap();
    let path = dir.path().join(&day.file.as_ref().unwrap().path);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[100] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    assert!(day.verify(dir.path()).unwrap_err().to_string().contains("expected"));
}
