//! Pins the stored bytes. A failure means the storage format changed. If that is intended, increase
//! `SCHEMA_VERSION` and rewrite the pinned values with `UPDATE_GOLDEN=1 cargo test -p tp-schema`.

#![allow(clippy::unwrap_used)]

use tp_schema::*;

fn check_golden(name: &str, actual: &str) {
    let path = format!("{}/tests/golden/{name}", env!("CARGO_MANIFEST_DIR"));
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        std::fs::write(&path, actual).unwrap();
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(actual, expected, "{name} differs from the pinned value");
}

fn trade() -> Trade {
    Trade {
        venue: Venue::BinanceUsdm,
        symbol: "BTCUSDT".into(),
        ts_event: Some(TsNs::from_ms(1_767_571_200_123)),
        ts_recv: TsNs(1_767_571_200_130_456_789),
        first_trade_id: 5_933_012,
        trade_id: 5_933_014,
        price: Price::parse("42219.9").unwrap(),
        qty: Qty::parse("0.12060306").unwrap(),
        aggressor: Side::Sell,
        flags: Flags::FIRST_AFTER_GAP,
    }
}

#[test]
fn table_forms_are_pinned() {
    let mut text = format!("schema {SCHEMA_VERSION}\n");
    for table in table::TABLES {
        text += &format!("{}  hash {}\n", table.form_text(), table.form_hash());
    }
    check_golden("table_forms.txt", &text);
}

#[test]
fn journal_and_record_bytes_are_pinned() {
    let hex = |bytes: Vec<u8>| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let frame = JournalEntry::Frame(RawFrame {
        ts_recv: TsNs(1_767_571_200_130_456_789),
        origin: Origin::Ws { conn: 3, seq: 41 },
        payload: br#"{"e":"aggTrade"}"#.to_vec(),
    });
    let signal = JournalEntry::Signal(Signal {
        ts_recv: TsNs(1_767_571_200_130_456_789),
        kind: SignalKind::Disconnected { conn: 3, reason: "closed by peer".into() },
    });
    let mut text = String::new();
    for entry in [&frame, &signal] {
        let bytes = rmp_serde::to_vec(entry).unwrap();
        assert_eq!(&rmp_serde::from_slice::<JournalEntry>(&bytes).unwrap(), entry);
        text += &format!("{}\n", hex(bytes));
    }
    let record = Record::Trade(trade());
    let json = serde_json::to_string(&record).unwrap();
    assert_eq!(serde_json::from_str::<Record>(&json).unwrap(), record);
    text += &format!("{json}\n");
    let mark = Record::Mark(Mark {
        venue: Venue::Okx,
        symbol: "BTC-USDT-SWAP".into(),
        channel: Channel::Funding,
        ts_event: Some(TsNs::from_ms(1_767_571_200_123)),
        ts_recv: TsNs(1_767_571_200_130_456_789),
        mark_price: None,
        index_price: None,
        funding_rate: Some(Rate::parse("0.0001875391284828").unwrap()),
        funding_time: Some(TsNs::from_ms(1_767_600_000_000)),
        flags: Flags::NONE,
    });
    let json = serde_json::to_string(&mark).unwrap();
    assert_eq!(serde_json::from_str::<Record>(&json).unwrap(), mark);
    text += &format!("{json}\n");
    check_golden("bytes.txt", &text);
}

#[test]
fn every_table_key_names_a_real_column() {
    for table in table::TABLES {
        for key in table.sort_key.iter().chain(table.unique_key) {
            assert!(table.columns.iter().any(|c| c.name == *key), "{}.{key}", table.name);
        }
        assert_eq!(TableSpec::by_name(table.name).unwrap().form_hash(), table.form_hash());
    }
}

/// Older versions stored the cause too.
#[test]
fn a_gap_with_a_cause_can_still_be_read() {
    let old = r#"{"stream":{"venue":"okx","channel":"trades","symbol":"BTC-USDT-SWAP"},"from":10,"to":20,"cause":"sequence_jump","missing":2,"first_missing":7}"#;
    assert_eq!(serde_json::from_str::<Gap>(old).unwrap().missing_ids(), 7..9);
}

#[test]
fn gap_overlap_is_half_open() {
    let gap = Gap {
        stream: StreamKey::new(Venue::Okx, Channel::Trades, "BTC-USDT-SWAP"),
        from: TsNs(10),
        to: TsNs(20),
        missing: None,
        first_missing: None,
    };
    assert!(gap.overlaps(TsNs(19), TsNs(30)) && gap.overlaps(TsNs(0), TsNs(11)));
    assert!(!gap.overlaps(TsNs(20), TsNs(30)) && !gap.overlaps(TsNs(0), TsNs(10)));
}
