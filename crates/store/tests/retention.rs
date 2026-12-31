#![allow(clippy::unwrap_used)]

mod common;

use common::*;
use std::fs;
use std::path::Path;
use tp_journal::{DayFiles, list_days};
use tp_schema::UtcDay;
use tp_store::*;

struct Bench {
    journal: tempfile::TempDir,
    catalog: Catalog,
    remote_dir: tempfile::TempDir,
    _store: tempfile::TempDir,
}

/// Three days collected, the first two closed and replicated.
fn bench() -> Bench {
    let journal = tempfile::tempdir().unwrap();
    let from = day().end().plus_s(-300);
    let to = day().next().end().plus_s(300);
    // Collects only around midnight, not the full two days.
    let market = market(from, from.plus_s(600));
    collect(journal.path(), &market, from, to, vec![]);
    let store = tempfile::tempdir().unwrap();
    let remote_dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::new(store.path());
    for d in [day(), day().next()] {
        let manifest = closed(journal.path(), store.path(), d).manifest;
        publish_day(&catalog, &manifest, &mut DirRemote::new(remote_dir.path())).unwrap();
    }
    Bench { journal, catalog, remote_dir, _store: store }
}

impl Bench {
    fn plan(&self, today: UtcDay, shape_passed: bool) -> Vec<DayDecision> {
        self.with_inputs(today, shape_passed, |inputs| plan_retention(inputs).unwrap())
    }

    fn with_inputs<T>(&self, today: UtcDay, passed: bool, f: impl FnOnce(&RetentionInputs) -> T) -> T {
        let remote = DirRemote::new(self.remote_dir.path());
        f(&RetentionInputs {
            journal_root: self.journal.path(),
            catalog: &self.catalog,
            endpoint: ENDPOINT,
            venue: VENUE,
            today,
            keep_days: 7,
            remote: &remote,
            shape_passed: &|_| passed,
        })
    }

    fn reasons(&self, today: UtcDay, shape_passed: bool) -> Vec<KeepReason> {
        self.plan(today, shape_passed).remove(0).keep
    }

    fn day_dir(&self) -> std::path::PathBuf {
        DayFiles::new(self.journal.path(), ENDPOINT, day()).dir().to_path_buf()
    }
}

fn after(days: i32) -> UtcDay {
    UtcDay(day().0 + days)
}

#[test]
fn a_day_is_deleted_only_after_the_window_and_only_that_day() {
    let bench = bench();
    assert_eq!(bench.reasons(after(7), true), [KeepReason::TooRecent]);
    let plan = bench.plan(after(8), true);
    assert!(plan[0].keep.is_empty() && plan[0].bytes > 0);
    assert_eq!(plan[1].keep, [KeepReason::TooRecent]);
    let deleted = bench.with_inputs(after(8), true, |i| apply_retention(i, &plan).unwrap());
    assert_eq!(deleted, [day()]);
    assert_eq!(list_days(bench.journal.path(), ENDPOINT).unwrap(), [after(1), after(2)]);
}

/// Hashing all files of a day takes long.
#[test]
fn the_files_of_a_recent_day_are_not_even_read() {
    let bench = bench();
    let segments = DayFiles::new(bench.journal.path(), ENDPOINT, after(1)).segments().unwrap();
    fs::write(&segments[0], "not what the seal says").unwrap();
    assert_eq!(bench.plan(after(8), true)[1].keep, [KeepReason::TooRecent]);
}

#[test]
fn every_missing_proof_keeps_the_raw_data() {
    let bench = bench();
    assert_eq!(bench.reasons(after(30), false), [KeepReason::ShapeNotPassed]);

    fs::write(bench.day_dir().join("HOLD"), "under investigation").unwrap();
    assert_eq!(bench.reasons(after(30), true), [KeepReason::Held]);
    fs::remove_file(bench.day_dir().join("HOLD")).unwrap();

    let last = bench.plan(after(30), true).pop().unwrap();
    assert_eq!(last.keep, [KeepReason::NotSealed, KeepReason::NotNormalized]);

    fs::remove_dir_all(bench.remote_dir.path().join("manifest")).unwrap();
    assert_eq!(bench.reasons(after(30), true), [KeepReason::NotReplicated]);
}

/// The manifest at the replica is still there.
#[test]
fn raw_data_is_kept_if_the_replica_lost_a_file_or_has_another_one() {
    let bench = bench();
    let manifest = bench.catalog.manifest(Dataset::Market, VENUE, day()).unwrap().unwrap();
    let copy = bench.remote_dir.path().join(&manifest.files[0].path);
    fs::write(&copy, "damaged").unwrap();
    assert_eq!(bench.reasons(after(30), true), [KeepReason::NotReplicated]);
    fs::remove_file(&copy).unwrap();
    assert_eq!(bench.reasons(after(30), true), [KeepReason::NotReplicated]);
}

#[test]
fn a_damaged_day_is_kept_and_the_others_are_deleted() {
    let bench = bench();
    let segment = DayFiles::new(bench.journal.path(), ENDPOINT, day()).segments().unwrap().remove(0);
    let manifest = Manifest::path(bench.catalog.root(), Dataset::Market, VENUE, day());
    for path in [segment, bench.day_dir().join("SEALED.json"), manifest] {
        let whole = fs::read(&path).unwrap();
        fs::write(&path, "damaged").unwrap();
        let plan = bench.plan(after(30), true);
        assert_eq!(plan[0].keep, [KeepReason::Damaged], "{}", path.display());
        assert!(plan[1].keep.is_empty());
        fs::write(&path, whole).unwrap();
    }
    fs::write(bench.day_dir().join("SEALED.json"), "damaged").unwrap();
    assert_eq!(bench.plan(after(1), true)[0].keep, [KeepReason::TooRecent]);
    let plan = bench.plan(after(30), true);
    assert_eq!(bench.with_inputs(after(30), true, |i| apply_retention(i, &plan).unwrap()), [after(1)]);
}

/// The files are as sealed, but a part of them could not be read. It may be possible to repair them.
#[test]
fn a_day_that_was_closed_from_damaged_files_is_kept() {
    let bench = bench();
    let files = DayFiles::new(bench.journal.path(), ENDPOINT, day());
    let last = files.segments().unwrap().pop().unwrap();
    let mut bytes = fs::read(&last).unwrap();
    bytes.extend([0; 100]);
    fs::write(&last, bytes).unwrap();
    files.write_seal().unwrap();
    let manifest = closed(bench.journal.path(), bench.catalog.root(), day()).manifest;
    publish_day(&bench.catalog, &manifest, &mut DirRemote::new(bench.remote_dir.path())).unwrap();
    assert_eq!(bench.reasons(after(30), true), [KeepReason::Damaged]);
}

/// If the raw journal changed after normalization, the normalized data was not made from the current one.
#[test]
fn raw_data_that_changed_after_normalizing_is_kept() {
    let bench = bench();
    let files = DayFiles::new(bench.journal.path(), ENDPOINT, day());
    let segment = files.segments().unwrap().remove(0);
    fs::copy(&segment, segment.with_file_name("9999_235959.journal.zst")).unwrap();
    files.write_seal().unwrap();
    assert_eq!(bench.reasons(after(30), true), [KeepReason::InputsChanged]);
}

/// The next day continues from the stored state, not from the raw data.
#[test]
fn a_day_can_be_deleted_before_the_next_one_is_closed() {
    let bench = bench();
    fs::remove_file(Manifest::path(bench.catalog.root(), Dataset::Market, VENUE, after(1))).unwrap();
    let plan = bench.plan(after(8), true);
    let deleted = bench.with_inputs(after(8), true, |i| apply_retention(i, &plan).unwrap());
    assert_eq!(deleted, [day()]);
    closed(bench.journal.path(), bench.catalog.root(), after(1));
}

#[test]
fn a_plan_that_went_stale_deletes_nothing() {
    let bench = bench();
    let plan = bench.plan(after(30), true);
    fs::write(bench.day_dir().join("HOLD"), "").unwrap();
    let deleted = bench.with_inputs(after(30), true, |i| apply_retention(i, &plan).unwrap());
    assert!(!deleted.contains(&day()));
    assert!(bench.day_dir().exists());
}

#[test]
fn publishing_resumes_and_never_overwrites() {
    let bench = bench();
    let manifest = bench.catalog.manifest(Dataset::Market, VENUE, day()).unwrap().unwrap();
    let publish = |root: &Path| publish_day(&bench.catalog, &manifest, &mut DirRemote::new(root));
    let all = manifest.files.len() as u32 + 1;
    assert_eq!(publish(bench.remote_dir.path()), Ok(PublishReport { uploaded: 0, already_there: all }));

    let fresh = tempfile::tempdir().unwrap();
    assert_eq!(publish(fresh.path()), Ok(PublishReport { uploaded: all, already_there: 0 }));
    fs::remove_file(fresh.path().join(&manifest.files[0].path)).unwrap();
    assert_eq!(publish(fresh.path()), Ok(PublishReport { uploaded: 1, already_there: all - 1 }));

    fs::write(fresh.path().join(&manifest.files[0].path), "something else").unwrap();
    assert!(publish(fresh.path()).unwrap_err().contains("refusing to overwrite"));
}
