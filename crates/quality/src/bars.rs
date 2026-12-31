use std::collections::BTreeMap;
use tp_schema::{Bar, BarSource, Trade, TsNs};

/// Groups the trades of one symbol into 1-minute bars by exchange time (`ts_event`), like the official bars.
///
/// Minutes without trades have no bar. Trades can be pushed in any order. The first and the last one of a
/// minute are the ones that the exchange numbered so.
#[derive(Debug, Default)]
pub struct BarBuilder {
    bars: BTreeMap<TsNs, Building>,
}

#[derive(Debug)]
struct Building {
    bar: Bar,
    /// Whether the volume is small enough to be stored.
    fits: bool,
    first: (TsNs, u64),
    last: (TsNs, u64),
}

impl BarBuilder {
    /// Trades without an exchange time are skipped, because their minute is unknown.
    pub fn push(&mut self, trade: &Trade) {
        let Some(ts_event) = trade.ts_event else { return };
        let when = (ts_event, trade.trade_id);
        let new = || {
            let bar = Bar {
                venue: trade.venue,
                symbol: trade.symbol.clone(),
                ts_open: ts_event.minute(),
                ts_recv: trade.ts_recv,
                source: BarSource::Own,
                open: trade.price,
                high: trade.price,
                low: trade.price,
                close: trade.price,
                volume: Default::default(),
            };
            Building { bar, fits: true, first: when, last: when }
        };
        let Building { bar, fits, first, last } = self.bars.entry(ts_event.minute()).or_insert_with(new);
        if when < *first {
            (*first, bar.open) = (when, trade.price);
        }
        if when >= *last {
            (*last, bar.close) = (when, trade.price);
        }
        bar.high = bar.high.max(trade.price);
        bar.low = bar.low.min(trade.price);
        match bar.volume.0.checked_add(trade.qty.0) {
            Some(volume) => bar.volume.0 = volume,
            None => *fits = false,
        }
        bar.ts_recv = bar.ts_recv.max(trade.ts_recv);
    }

    /// The bars in order of time. Leaves out minutes whose volume is too large to be stored.
    pub fn finish(self) -> Vec<Bar> {
        self.bars.into_values().filter(|b| b.fits).map(|b| b.bar).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tp_schema::*;

    fn trade(minute: i64, ms: i64, price: i64) -> Trade {
        Trade {
            venue: Venue::Okx,
            symbol: "X".into(),
            ts_event: Some(TsNs::from_ms(minute * 60_000 + ms)),
            ts_recv: TsNs(0),
            first_trade_id: 0,
            trade_id: 0,
            price: Fixed(price),
            qty: Fixed(1),
            aggressor: Side::Buy,
            flags: Flags::NONE,
        }
    }

    /// Exchange time can step back a little between two messages, also across a minute boundary.
    #[test]
    fn exchange_time_stepping_back_over_a_minute_still_gives_one_bar_per_minute() {
        let mut builder = BarBuilder::default();
        for t in [trade(0, 59_990, 10), trade(1, 1, 20), trade(0, 59_999, 12), trade(1, 2, 21)] {
            builder.push(&t);
        }
        let bars: Vec<_> =
            builder.finish().into_iter().map(|b| (b.ts_open.ms() / 60_000, b.close.0, b.volume.0)).collect();
        assert_eq!(bars, [(0, 12, 2), (1, 21, 2)]);
    }

    /// Of a coin with a tiny price, more than 92 billion can be traded in a minute.
    #[test]
    fn a_minute_whose_volume_cannot_be_stored_has_no_bar() {
        let mut builder = BarBuilder::default();
        let huge = Trade { qty: Fixed(50_000_000_000 * Qty::ONE), ..trade(1, 0, 10) };
        for t in [trade(0, 0, 10), huge.clone(), huge, trade(1, 5, 10), trade(2, 0, 10)] {
            builder.push(&t);
        }
        let minutes: Vec<_> = builder.finish().into_iter().map(|b| b.ts_open.ms() / 60_000).collect();
        assert_eq!(minutes, [0, 2]);
    }

    /// Backfilled trades come after all others. Within one millisecond, the ID tells the order.
    #[test]
    fn the_order_of_pushing_does_not_matter() {
        let trades = [(1, 100, 10), (2, 200, 14), (3, 200, 9), (4, 200, 12)]
            .map(|(id, ms, price)| Trade { trade_id: id, ..trade(0, ms, price) });
        for order in [[0, 1, 2, 3], [3, 1, 0, 2], [2, 3, 1, 0]] {
            let mut builder = BarBuilder::default();
            order.iter().for_each(|i| builder.push(&trades[*i]));
            let bar = builder.finish().remove(0);
            assert_eq!((bar.open.0, bar.high.0, bar.low.0, bar.close.0), (10, 14, 9, 12), "{order:?}");
        }
    }
}
