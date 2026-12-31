//! The check of the message formats looks at a sample that is spread over the whole day.

#![allow(clippy::unwrap_used)]

use tp_journal::{DayFiles, JournalConfig, JournalWriter};
use tp_quality::{ShapeLimits, load_shape};
use tp_schema::*;

const WS: &str = "okx_ws";

fn day() -> UtcDay {
    "2026-01-05".parse().unwrap()
}

fn trade(i: i64, has_new_field: bool) -> RawFrame {
    let extra = if has_new_field { r#","new_field":"x""# } else { "" };
    let payload = format!(
        r#"{{"arg":{{"channel":"trades","instId":"BTC-USDT"}},"data":[{{"instId":"BTC-USDT","tradeId":"{i}","px":"100","sz":"1","side":"buy","ts":"1","count":"1"{extra}}}]}}"#
    );
    let origin = Origin::Ws { conn: 1, seq: i as u64 };
    RawFrame { ts_recv: day().start().plus_s(i), origin, payload: payload.into_bytes() }
}

/// `count` trade messages in many small frames. From the message `changed` on, they have a new field.
fn write_day(root: &std::path::Path, count: i64, changed: i64) {
    let config = JournalConfig { chunk_bytes: 4_000, ..Default::default() };
    let mut writer = JournalWriter::new(root, WS, config);
    for i in 0..count {
        writer.append(&JournalEntry::Frame(trade(i, i >= changed))).unwrap();
    }
    writer.seal_day().unwrap();
}

fn has_new_field(root: &std::path::Path, limits: &ShapeLimits) -> bool {
    let shape = load_shape(root, WS, Venue::Okx, day(), limits).unwrap();
    shape.kinds.values().flatten().any(|key| key.contains("new_field"))
}

#[test]
fn a_change_in_the_afternoon_is_found() {
    let root = tempfile::tempdir().unwrap();
    write_day(root.path(), 6_000, 4_500);
    assert!(DayFiles::new(root.path(), WS, day()).segments().unwrap().len() == 1);
    let limits = ShapeLimits { frames_per_kind: 240, frames_total: 1_500, ..Default::default() };
    assert!(has_new_field(root.path(), &limits), "the sample must reach the end of the day");
    // The same data give the same result.
    let first = load_shape(root.path(), WS, Venue::Okx, day(), &limits).unwrap();
    assert_eq!(first, load_shape(root.path(), WS, Venue::Okx, day(), &limits).unwrap());
}

/// The first frame after a start has only a few messages, and later ones have many.
#[test]
fn small_frames_at_the_start_of_the_day_do_not_use_up_the_sample() {
    let root = tempfile::tempdir().unwrap();
    let mut writer = JournalWriter::new(root.path(), WS, JournalConfig::default());
    let mut write = |from: i64, to: i64, frame: i64| {
        for i in from..to {
            writer.append(&JournalEntry::Frame(trade(i, i >= 11_000))).unwrap();
            if i % frame == frame - 1 {
                writer.flush().unwrap();
            }
        }
    };
    write(0, 10, 1);
    write(10, 12_000, 60);
    writer.seal_day().unwrap();
    let limits = ShapeLimits { frames_per_kind: 2_400, frames_total: 2_000, ..Default::default() };
    assert!(has_new_field(root.path(), &limits));
}

#[test]
fn a_small_day_is_read_completely() {
    let root = tempfile::tempdir().unwrap();
    write_day(root.path(), 300, 299);
    let limits = ShapeLimits { frames_per_kind: 1_000, frames_total: 400_000, ..Default::default() };
    assert!(has_new_field(root.path(), &limits));
}
