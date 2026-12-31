use std::cmp::Reverse;
use std::collections::BinaryHeap;
use tp_schema::*;
use tp_store::{Arrived, Catalog, StoreError};

/// A replayed record and the key that orders it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub record: Record,
    pub arrival_index: u64,
}

impl Event {
    /// Receive time, then exchange, then arrival order at that exchange. No two records share all three.
    /// Neither the source file nor the order in which files were opened is part of the key.
    fn key(&self) -> (TsNs, Venue, u64) {
        (self.record.ts_recv(), self.record.stream().venue, self.arrival_index)
    }
}

type Source = Box<dyn Iterator<Item = Result<Event, StoreError>>>;

struct Head {
    key: (TsNs, Venue, u64),
    source: usize,
    event: Event,
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl Eq for Head {}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Head {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key.cmp(&other.key)
    }
}

/// Merges sorted streams into one. Keeps one row per stream in memory.
pub fn merge(mut sources: Vec<Source>) -> impl Iterator<Item = Result<Event, StoreError>> {
    let mut heap = BinaryHeap::with_capacity(sources.len());
    let mut failed = None;
    for source in 0..sources.len() {
        advance(&mut sources, source, &mut heap, &mut failed);
    }
    std::iter::from_fn(move || {
        // After an error the order can no longer be guaranteed, so the stream ends there.
        if let Some(error) = failed.take() {
            heap.clear();
            return Some(Err(error));
        }
        let Reverse(head) = heap.pop()?;
        advance(&mut sources, head.source, &mut heap, &mut failed);
        Some(Ok(head.event))
    })
}

fn advance(
    sources: &mut [Source],
    source: usize,
    heap: &mut BinaryHeap<Reverse<Head>>,
    failed: &mut Option<StoreError>,
) {
    match sources[source].next() {
        Some(Ok(event)) => heap.push(Reverse(Head { key: event.key(), source, event })),
        Some(Err(error)) => {
            failed.get_or_insert(error);
        }
        None => {}
    }
}

/// One day of several exchanges as a single stream: trades, quotes and marks. For order books, see
/// [`BookReader`](tp_store::BookReader).
pub fn day_events(
    catalog: &Catalog,
    venues: &[Venue],
    day: UtcDay,
) -> Result<impl Iterator<Item = Result<Event, StoreError>> + use<>, StoreError> {
    symbol_events(catalog, venues, day, &|_| true)
}

/// Like [`day_events`], but only the symbols that are wanted. The files of the others are not read.
pub fn symbol_events(
    catalog: &Catalog,
    venues: &[Venue],
    day: UtcDay,
    wanted: &dyn Fn(&Symbol) -> bool,
) -> Result<impl Iterator<Item = Result<Event, StoreError>> + use<>, StoreError> {
    let mut sources: Vec<Source> = Vec::new();
    for venue in venues {
        for symbol in catalog.symbols::<Arrived<Trade>>(*venue, day)?.into_iter().filter(|s| wanted(s)) {
            let rows = catalog.rows::<Arrived<Trade>>(*venue, day, &symbol)?;
            sources.push(Box::new(
                rows.map(|r| {
                    r.map(|r| Event { arrival_index: r.arrival_index, record: Record::Trade(r.row) })
                }),
            ));
        }
        for symbol in catalog.symbols::<Arrived<Quote>>(*venue, day)?.into_iter().filter(|s| wanted(s)) {
            let rows = catalog.rows::<Arrived<Quote>>(*venue, day, &symbol)?;
            sources.push(Box::new(
                rows.map(|r| {
                    r.map(|r| Event { arrival_index: r.arrival_index, record: Record::Quote(r.row) })
                }),
            ));
        }
        for symbol in catalog.symbols::<Arrived<Mark>>(*venue, day)?.into_iter().filter(|s| wanted(s)) {
            let rows = catalog.rows::<Arrived<Mark>>(*venue, day, &symbol)?;
            sources.push(Box::new(
                rows.map(|r| {
                    r.map(|r| Event { arrival_index: r.arrival_index, record: Record::Mark(r.row) })
                }),
            ));
        }
    }
    Ok(merge(sources))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(ts: i64, venue: Venue, arrival_index: u64) -> Event {
        let record = Record::Trade(Trade {
            venue,
            symbol: "X".into(),
            ts_event: None,
            ts_recv: TsNs(ts),
            first_trade_id: arrival_index,
            trade_id: arrival_index,
            price: Fixed(1),
            qty: Fixed(1),
            aggressor: Side::Buy,
            flags: Flags::NONE,
        });
        Event { record, arrival_index }
    }

    fn source(events: Vec<Event>) -> Source {
        Box::new(events.into_iter().map(Ok))
    }

    /// Even records received in the same nanosecond have a fixed order, regardless of how files were opened.
    #[test]
    fn order_does_not_depend_on_the_order_of_sources() {
        use Venue::{BinanceUsdm as B, Okx as O};
        let files = [
            vec![event(5, B, 0), event(7, B, 3), event(7, B, 4)],
            vec![event(5, B, 1), event(7, B, 2)],
            vec![event(5, O, 0), event(6, O, 1)],
        ];
        // Compares the records with expected values written out by hand.
        let run = |order: [usize; 3]| -> Vec<Event> {
            merge(order.map(|i| source(files[i].clone())).into()).map(Result::unwrap).collect()
        };
        let expected = [
            event(5, B, 0),
            event(5, B, 1),
            event(5, O, 0),
            event(6, O, 1),
            event(7, B, 2),
            event(7, B, 3),
            event(7, B, 4),
        ];
        assert_eq!(run([0, 1, 2]), expected);
        for order in [[2, 1, 0], [1, 0, 2], [1, 2, 0], [2, 0, 1], [0, 2, 1]] {
            assert_eq!(run(order), expected);
        }
    }

    #[test]
    fn an_error_ends_the_stream() {
        let bad = || StoreError::Damaged { path: "x".into(), detail: "y".into() };
        let broken: Source = Box::new([Ok(event(1, Venue::Okx, 0)), Err(bad())].into_iter());
        let results: Vec<_> = merge(vec![broken, source(vec![event(9, Venue::Okx, 9)])]).collect();
        assert_eq!(results.iter().map(Result::is_ok).collect::<Vec<_>>(), [true, false]);
    }
}
