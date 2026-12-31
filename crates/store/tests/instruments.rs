//! The rules of the symbols, day by day.

#![allow(clippy::unwrap_used)]

mod common;

use common::*;
use std::collections::BTreeMap;
use tp_schema::*;
use tp_store::*;

fn snapshot(ts_recv: TsNs, tick: &str) -> InstrumentSnapshot {
    InstrumentSnapshot {
        ts_recv,
        venue: VENUE,
        symbol: "BTCUSDT".into(),
        status: "TRADING".into(),
        tick: Price::parse(tick).unwrap(),
        lot: Qty::parse("0.001").unwrap(),
        min_notional: Some(Price::parse("5").unwrap()),
        contract_size: None,
    }
}

/// The tick changes between day 2 and day 5, and once more in the middle of day 5.
#[test]
fn a_day_has_the_rules_that_were_known_on_it() {
    let store = tempfile::tempdir().unwrap();
    let catalog = Catalog::new(store.path());
    let on = |n: i32| UtcDay(day().0 + n);
    let noon = |n: i32| on(n).start().plus_s(43_200);
    let first = snapshot(on(2).start().plus_s(5), "0.1");
    let changed = snapshot(on(5).start().plus_s(5), "0.01");
    let days = [(on(2), vec![first.clone()]), (on(5), vec![snapshot(noon(5), "0.5"), changed.clone()])];
    for (day, rows) in days {
        let rows = BTreeMap::from([("BTCUSDT".into(), rows)]);
        catalog.commit(VENUE, day, vec![], rows, BTreeMap::new()).unwrap();
    }
    assert_eq!(catalog.days(Dataset::Reference, VENUE).unwrap(), [on(2), on(5)]);
    let known = |n: i32| catalog.instrument(VENUE, &"BTCUSDT".into(), on(n)).unwrap();
    assert_eq!(known(1), None, "rules received later are not used");
    assert_eq!([known(2), known(3), known(4)], [1, 2, 3].map(|_| Some(first.clone())));
    assert_eq!(known(5), Some(changed), "the first ones of the day");
    assert_eq!(known(6), Some(snapshot(noon(5), "0.5")), "the last ones before the day");
    assert_eq!(catalog.instrument(VENUE, &"OTHER".into(), on(6)).unwrap(), None);
}
