#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use tp_schema::*;
use tp_store::*;

fn row(arrival_index: u64, first: u64, last: u64) -> Arrived<Trade> {
    let row = Trade {
        venue: Venue::Okx,
        symbol: "BTC-USDT-SWAP".into(),
        ts_event: Some(TsNs(1_000 + arrival_index as i64)),
        ts_recv: TsNs(2_000 + arrival_index as i64),
        first_trade_id: first,
        trade_id: last,
        price: Fixed(1),
        qty: Fixed(1),
        aggressor: Side::Buy,
        flags: Flags::NONE,
    };
    Arrived { arrival_index, row }
}

/// OKX puts several trades in one row. The first ID of each row follows the last ID of the row before.
#[test]
fn a_row_with_several_trades_keeps_its_first_id() {
    let day: UtcDay = "2026-01-05".parse().unwrap();
    let symbol = Symbol::from("BTC-USDT-SWAP");
    let rows = vec![row(0, 98, 100), row(1, 101, 101), row(2, 102, 105)];
    let root = tempfile::tempdir().unwrap();
    let catalog = Catalog::new(root.path());
    let by_symbol = BTreeMap::from([(symbol.clone(), rows.clone())]);
    catalog.commit(Venue::Okx, day, vec![], by_symbol, BTreeMap::new()).unwrap();
    let back: Vec<Arrived<Trade>> =
        catalog.rows(Venue::Okx, day, &symbol).unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(back, rows);
    assert_eq!(back[0].row.first_trade_id, back[0].row.trade_id - 2);
    assert!(back.windows(2).all(|w| w[1].row.first_trade_id == w[0].row.trade_id + 1));
}
