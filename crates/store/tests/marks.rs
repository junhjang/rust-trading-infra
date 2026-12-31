//! Mark prices and funding rates in the store.

#![allow(clippy::unwrap_used)]

mod common;

use common::*;
use tp_schema::*;
use tp_store::*;
use tp_synth::Fault;

/// Three hours that end after the start of the day, with a funding time inside.
fn collected(faults: Vec<Fault>) -> (tempfile::TempDir, tp_synth::Market) {
    let root = tempfile::tempdir().unwrap();
    let (from, to) = (day().end().plus_s(-3_600), day().end().plus_s(3_600));
    let market = market(from, to);
    collect_marks(root.path(), &market, from, to, faults);
    (root, market)
}

fn stored(catalog: &Catalog, symbol: &Symbol) -> Vec<Arrived<Mark>> {
    catalog.rows(VENUE, day(), symbol).unwrap().collect::<Result<_, _>>().unwrap()
}

#[test]
fn stored_marks_equal_the_market_and_come_back_sorted() {
    let (journal, market) = collected(vec![]);
    let store = tempfile::tempdir().unwrap();
    let report = closed(journal.path(), store.path(), day());
    let catalog = Catalog::new(store.path());
    assert!(report.manifest.files.iter().any(|f| f.table == "marks"));
    let symbols = catalog.symbols::<Arrived<Mark>>(VENUE, day()).unwrap();
    assert_eq!(symbols.len(), 2);
    for symbol in symbols {
        let rows = stored(&catalog, &symbol);
        assert!(rows.len() > 100 && rows.is_sorted_by_key(|r| (r.row.ts_recv, r.arrival_index)));
        let truth = market.marks.iter().filter(|m| m.symbol == symbol && m.arrives.day() == day());
        let truth: Vec<_> = truth.map(|m| (m.arrives, m.mark, m.index, m.rate, m.funding_time)).collect();
        let found: Vec<_> = rows
            .iter()
            .map(|r| {
                (r.row.ts_recv, r.row.mark_price, r.row.index_price, r.row.funding_rate, r.row.funding_time)
            })
            .collect();
        assert_eq!(found, truth, "{symbol}");
        assert!(rows.iter().all(|r| r.row.channel == Channel::Marks && r.row.ts_event.is_some()));
    }
}
