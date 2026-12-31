#![allow(clippy::unwrap_used)]

use std::fs;
use std::path::Path;
use tp_journal::*;
use tp_schema::{JournalEntry, Origin, RawFrame, Signal, SignalKind, TsNs, UtcDay};

const ENDPOINT: &str = "binance_usdm_ws";

fn day() -> UtcDay {
    "2026-01-05".parse().unwrap()
}

fn frame(ts: TsNs, seq: u64) -> JournalEntry {
    JournalEntry::Frame(RawFrame {
        ts_recv: ts,
        origin: Origin::Ws { conn: 1, seq },
        payload: format!("{{\"n\":{seq}}}").into_bytes(),
    })
}

fn read_day(root: &Path, day: UtcDay) -> (Vec<JournalEntry>, usize) {
    let mut entries = Vec::new();
    let mut torn = 0;
    for path in DayFiles::new(root, ENDPOINT, day).segments().unwrap() {
        let contents = read(&path).unwrap();
        entries.extend(contents.entries);
        torn += contents.torn_tail_bytes;
    }
    (entries, torn)
}

struct Contents {
    entries: Vec<JournalEntry>,
    torn_tail_bytes: usize,
}

fn read(path: &Path) -> Result<Contents, JournalError> {
    let mut reader = SegmentReader::open(path)?;
    let entries = reader.by_ref().collect::<Result<_, _>>()?;
    Ok(Contents { entries, torn_tail_bytes: reader.torn_tail_bytes() })
}

#[test]
fn entries_come_back_in_order_across_segments_and_days() {
    let root = tempfile::tempdir().unwrap();
    let config = JournalConfig { chunk_bytes: 200, segment_bytes: 600, ..Default::default() };
    let start = day().end().plus_s(-50);
    let written: Vec<_> = (0..100).map(|i| frame(start.plus_s(i), i as u64)).collect();
    let mut writer = JournalWriter::new(root.path(), ENDPOINT, config);
    for entry in &written {
        writer.append(entry).unwrap();
    }
    drop(writer);

    let (first, _) = read_day(root.path(), day());
    let (second, _) = read_day(root.path(), day().next());
    assert_eq!(first, written[..50]);
    assert_eq!(second, written[50..]);
    assert!(DayFiles::new(root.path(), ENDPOINT, day()).segments().unwrap().len() > 1);
}

#[test]
fn only_a_finished_day_is_sealed_and_the_seal_detects_changes() {
    let root = tempfile::tempdir().unwrap();
    let mut writer = JournalWriter::new(root.path(), ENDPOINT, JournalConfig::default());
    writer.append(&frame(day().end().plus_s(-1), 1)).unwrap();
    let today = DayFiles::new(root.path(), ENDPOINT, day());
    assert!(today.verified_seal().unwrap().is_none(), "a day that is still being collected is not closed");

    writer.append(&frame(day().end(), 2)).unwrap();
    let seal = today.verified_seal().unwrap().expect("an entry of the next day closes the previous day");
    assert_eq!(seal.files.len(), 1);
    assert!(DayFiles::new(root.path(), ENDPOINT, day().next()).seal().unwrap().is_none());

    let segment = &today.segments().unwrap()[0];
    let mut bytes = fs::read(segment).unwrap();
    bytes.push(0);
    fs::write(segment, bytes).unwrap();
    assert!(matches!(today.verified_seal(), Err(JournalError::SealMismatch { .. })));
}

#[test]
fn a_seal_that_does_not_match_names_the_file_that_differs() {
    let root = tempfile::tempdir().unwrap();
    let config = JournalConfig { chunk_bytes: 200, segment_bytes: 600, ..Default::default() };
    let mut writer = JournalWriter::new(root.path(), ENDPOINT, config);
    (0..50).for_each(|n| writer.append(&frame(day().start().plus_s(n), 1)).unwrap());
    writer.append(&frame(day().end(), 1)).unwrap();
    let files = DayFiles::new(root.path(), ENDPOINT, day());
    let segments = files.segments().unwrap();
    assert!(segments.len() > 2);
    let name = |path: &std::path::Path| path.file_name().unwrap().to_string_lossy().into_owned();
    let detail = |files: &DayFiles| match files.verified_seal() {
        Err(JournalError::SealMismatch { detail, .. }) => detail,
        other => panic!("{other:?}"),
    };
    let mut bytes = fs::read(&segments[0]).unwrap();
    bytes.push(0);
    fs::write(&segments[0], &bytes).unwrap();
    assert_eq!(detail(&files), format!("{} has changed", name(&segments[0])));

    fs::remove_file(&segments[1]).unwrap();
    let missing = format!("{} is missing", name(&segments[1]));
    assert_eq!(detail(&files), format!("{} has changed, {missing}", name(&segments[0])));

    fs::write(&segments[1], b"x").unwrap();
    let extra = segments[0].with_file_name("zzz.journal.zst");
    fs::write(&extra, b"x").unwrap();
    assert!(detail(&files).ends_with(&format!("{} is new", name(&extra))), "{}", detail(&files));
}

#[test]
fn a_new_process_seals_the_day_its_predecessor_left_open() {
    let root = tempfile::tempdir().unwrap();
    let mut first = JournalWriter::new(root.path(), ENDPOINT, JournalConfig::default());
    first.append(&frame(day().start(), 1)).unwrap();
    drop(first);
    assert!(DayFiles::new(root.path(), ENDPOINT, day()).seal().unwrap().is_none());

    let mut second = JournalWriter::new(root.path(), ENDPOINT, JournalConfig::default());
    second.append(&frame(day().next().start().plus_s(30), 1)).unwrap();
    assert!(DayFiles::new(root.path(), ENDPOINT, day()).verified_seal().unwrap().is_some());
}

/// Two processes wrote the day. The hashes come from writing for the second one, and from the files for the first.
#[test]
fn a_seal_does_not_depend_on_who_wrote_the_files() {
    let root = tempfile::tempdir().unwrap();
    let config = JournalConfig { chunk_bytes: 200, segment_bytes: 600, ..Default::default() };
    let files = DayFiles::new(root.path(), ENDPOINT, day());
    let mut written = 0;
    for part in 0..2 {
        let mut writer = JournalWriter::new(root.path(), ENDPOINT, config);
        (part * 100..part * 100 + 50)
            .for_each(|n| writer.append(&frame(day().start().plus_s(n), 1)).unwrap());
        let before = std::mem::replace(&mut written, files.segments().unwrap().len());
        assert!(written > before + 1);
        if part == 1 {
            writer.append(&frame(day().end(), 1)).unwrap();
        }
    }
    let seal = || fs::read(files.dir().join(SEAL_NAME)).unwrap();
    let of_writer = seal();
    files.write_seal().unwrap();
    assert_eq!(of_writer, seal());
}

/// Reading all files of a day when it ends would hold up the first entries of the next one.
#[test]
fn a_seal_has_the_hashes_of_what_was_written_not_of_what_is_there_now() {
    let root = tempfile::tempdir().unwrap();
    let config = JournalConfig { chunk_bytes: 200, segment_bytes: 600, ..Default::default() };
    let mut writer = JournalWriter::new(root.path(), ENDPOINT, config);
    (0..50).for_each(|n| writer.append(&frame(day().start().plus_s(n), 1)).unwrap());
    let files = DayFiles::new(root.path(), ENDPOINT, day());
    fs::write(&files.segments().unwrap()[0], "damaged by the disk").unwrap();
    writer.append(&frame(day().end(), 1)).unwrap();
    assert!(files.seal().unwrap().is_some());
    assert!(matches!(files.verified_seal(), Err(JournalError::SealMismatch { .. })));
}

#[test]
fn files_of_an_earlier_process_are_hashed_part_by_part_after_the_entry() {
    let root = tempfile::tempdir().unwrap();
    let files = DayFiles::new(root.path(), ENDPOINT, day());
    let config = JournalConfig { chunk_bytes: 200, segment_bytes: 600, ..Default::default() };
    let mut first = JournalWriter::new(root.path(), ENDPOINT, config);
    (0..50).for_each(|n| first.append(&frame(day().start().plus_s(n), 1)).unwrap());
    drop(first);

    let entry = frame(day().end(), 1);
    let mut second = JournalWriter::new(root.path(), ENDPOINT, config);
    second.append_before_sealing(&entry).unwrap();
    second.flush().unwrap();
    assert_eq!(read_day(root.path(), day().next()).0, [entry]);
    let mut parts = 0;
    while second.is_sealing() {
        assert!(files.seal().unwrap().is_none());
        second.seal_some().unwrap();
        parts += 1;
    }
    assert_eq!(parts, files.segments().unwrap().len());
    assert!(files.verified_seal().unwrap().is_some());
}

#[test]
fn a_seal_that_cannot_be_read_is_written_again_and_does_not_hold_up_the_next_day() {
    let root = tempfile::tempdir().unwrap();
    let mut writer = JournalWriter::new(root.path(), ENDPOINT, JournalConfig::default());
    writer.append(&frame(day().start(), 1)).unwrap();
    writer.seal_day().unwrap();
    let files = DayFiles::new(root.path(), ENDPOINT, day());
    fs::write(files.dir().join(SEAL_NAME), "\0\0\0").unwrap();
    assert!(files.seal().is_err() && !files.is_sealed());

    let mut writer = JournalWriter::new(root.path(), ENDPOINT, JournalConfig::default());
    writer.append(&frame(day().end(), 1)).unwrap();
    assert!(files.verified_seal().unwrap().is_some());
}

/// Such a seal does not describe what was written after it.
#[test]
fn a_seal_from_somebody_else_does_not_outlast_the_day() {
    let root = tempfile::tempdir().unwrap();
    let mut writer = JournalWriter::new(root.path(), ENDPOINT, JournalConfig::default());
    writer.append(&frame(day().start(), 1)).unwrap();
    writer.flush().unwrap();
    let files = DayFiles::new(root.path(), ENDPOINT, day());
    files.write_seal().unwrap();
    writer.append(&frame(day().start().plus_s(1), 2)).unwrap();
    writer.append(&frame(day().end(), 3)).unwrap();
    assert!(files.verified_seal().unwrap().is_some());
}

#[test]
fn sealing_can_be_stopped_and_done_later() {
    let root = tempfile::tempdir().unwrap();
    let config = JournalConfig { chunk_bytes: 200, segment_bytes: 600, ..Default::default() };
    let mut writer = JournalWriter::new(root.path(), ENDPOINT, config);
    (0..50).for_each(|n| writer.append(&frame(day().start().plus_s(n), 1)).unwrap());
    drop(writer);
    let files = DayFiles::new(root.path(), ENDPOINT, day());
    for stop in [true, false] {
        seal_days(root.path(), ENDPOINT, day().next(), &|| stop).unwrap();
        assert_eq!(files.verified_seal().unwrap().is_none(), stop);
    }
}

/// Collecting for a while, finishing the day, and collecting again on the same day.
#[test]
fn a_sealed_day_that_gets_more_data_is_open_again() {
    let root = tempfile::tempdir().unwrap();
    let files = DayFiles::new(root.path(), ENDPOINT, day());
    for n in 0..2 {
        let mut writer = JournalWriter::new(root.path(), ENDPOINT, JournalConfig::default());
        writer.append(&frame(day().start().plus_s(n), n as u64)).unwrap();
        assert!(files.seal().unwrap().is_none(), "not finished while it is being written");
        writer.seal_day().unwrap();
        assert_eq!(files.verified_seal().unwrap().unwrap().files.len(), n as usize + 1);
    }
}

/// Whichever byte the process dies at, every complete frame is read and the rest is reported as a byte count.
#[test]
fn a_tail_cut_at_any_byte_keeps_every_complete_chunk() {
    let root = tempfile::tempdir().unwrap();
    let config = JournalConfig { chunk_bytes: 1, ..Default::default() };
    let written: Vec<_> = (0..4).map(|i| frame(day().start().plus_s(i), i as u64)).collect();
    let mut writer = JournalWriter::new(root.path(), ENDPOINT, config);
    let mut chunk_ends = vec![0];
    for entry in &written {
        writer.append(entry).unwrap();
        let path = &DayFiles::new(root.path(), ENDPOINT, day()).segments().unwrap()[0];
        chunk_ends.push(fs::metadata(path).unwrap().len() as usize);
    }
    drop(writer);

    let path = DayFiles::new(root.path(), ENDPOINT, day()).segments().unwrap().remove(0);
    let whole = fs::read(&path).unwrap();
    for cut in 0..=whole.len() {
        fs::write(&path, &whole[..cut]).unwrap();
        let contents = read(&path).unwrap_or_else(|e| panic!("{cut}: {e}"));
        let complete = chunk_ends.iter().rposition(|end| *end <= cut).unwrap();
        assert_eq!(contents.entries, written[..complete], "cut at byte {cut}");
        assert_eq!(contents.torn_tail_bytes, cut - chunk_ends[complete], "cut at byte {cut}");
    }
}

#[test]
fn damage_in_the_middle_is_an_error_not_a_short_read() {
    let root = tempfile::tempdir().unwrap();
    let config = JournalConfig { chunk_bytes: 1, ..Default::default() };
    let mut writer = JournalWriter::new(root.path(), ENDPOINT, config);
    for i in 0..3 {
        writer.append(&frame(day().start().plus_s(i), i as u64)).unwrap();
    }
    drop(writer);
    let path = DayFiles::new(root.path(), ENDPOINT, day()).segments().unwrap().remove(0);
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 0xff;
    fs::write(&path, bytes).unwrap();
    assert!(matches!(read(&path), Err(JournalError::Corrupt { offset: 0, .. })));
}

#[test]
fn signals_share_the_same_order_as_frames() {
    let root = tempfile::tempdir().unwrap();
    let ts = day().start();
    let entries = [
        JournalEntry::Signal(Signal { ts_recv: ts, kind: SignalKind::ProcessStart { streams: vec![] } }),
        JournalEntry::Signal(Signal { ts_recv: ts, kind: SignalKind::Connected { conn: 1 } }),
        frame(ts, 0),
        JournalEntry::Signal(Signal {
            ts_recv: ts,
            kind: SignalKind::Disconnected { conn: 1, reason: "peer closed".into() },
        }),
    ];
    let mut writer = JournalWriter::new(root.path(), ENDPOINT, JournalConfig::default());
    for entry in &entries {
        writer.append(entry).unwrap();
    }
    drop(writer);
    assert_eq!(read_day(root.path(), day()).0, entries);
}

/// The process was killed while it wrote its last entry. The next one goes on with the same journal.
#[test]
fn the_tail_of_a_journal_is_what_was_there_before_the_next_process() {
    let root = tempfile::tempdir().unwrap();
    let config = JournalConfig { chunk_bytes: 200, segment_bytes: 600, ..Default::default() };
    let start = day().end().plus_s(-50);
    let written: Vec<_> = (0..101).map(|i| frame(start.plus_s(i), i as u64)).collect();
    let mut writer = JournalWriter::new(root.path(), ENDPOINT, config);
    written.iter().for_each(|entry| writer.append(entry).unwrap());
    drop(writer);
    let last = DayFiles::new(root.path(), ENDPOINT, day().next()).segments().unwrap().pop().unwrap();
    let bytes = fs::read(&last).unwrap();
    fs::write(&last, &bytes[..bytes.len() - 5]).unwrap();

    let find = |bytes| Tail::find(root.path(), ENDPOINT, bytes).unwrap();
    let tails = [find(0), find(1), find(700), find(u64::MAX)];
    JournalWriter::new(root.path(), ENDPOINT, config).append(&frame(start.plus_s(200), 200)).unwrap();
    let read = |tail: Tail| tail.entries().collect::<Result<Vec<_>, _>>().unwrap();
    let [none, torn, some, all] = tails.map(read);
    assert_eq!((none.len(), torn.len()), (0, 0));
    assert!(some.len() > 5 && some.len() < 100, "{}", some.len());
    assert!(all.len() < 101 && all == written[..all.len()] && all.ends_with(&some));
    assert!(Tail::find(root.path(), "okx_ws", 1).unwrap().entries().next().is_none(), "no such journal");
}
