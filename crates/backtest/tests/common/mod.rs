#![allow(dead_code, clippy::unwrap_used)]

use std::convert::Infallible;
use tp_backtest::Fees;
use tp_execution::EngineConfig;
use tp_limits::BudgetConfig;
use tp_schema::*;
use tp_strategy::examples::{MovingAverageCross, Slicer};
use tp_strategy::{Desk, Draft, Strategy};
use tp_synth::{Market, SymbolSpec, default_symbols};

pub const VENUE: Venue = Venue::BinanceUsdm;
pub const START: TsNs = TsNs::from_s(1_767_571_200);
pub const MINUTES: i64 = 40;

pub fn spec() -> SymbolSpec {
    default_symbols().into_iter().find(|s| s.venue == VENUE).unwrap()
}

pub fn engine_config() -> EngineConfig {
    let spec = spec();
    let instrument = Instrument {
        venue: VENUE,
        symbol: spec.symbol,
        tick: spec.tick,
        lot: Fixed(1),
        min_notional: Money::ZERO,
    };
    let budget = BudgetConfig { official_limit: Some(600), window_ns: time::NS_PER_MINUTE };
    EngineConfig {
        reconcile_every_ns: 20 * time::NS_PER_S,
        ..EngineConfig::new(VENUE, vec![instrument], budget)
    }
}

pub const FEES: Fees = Fees { maker_ppm: 200, taker_ppm: 500 };

/// In units of 0.001.
pub fn milli(n: i64) -> Qty {
    Fixed(n * 100_000)
}

pub fn slicer() -> Slicer {
    let symbol = spec().symbol;
    let mut slicer = Slicer::new("slicer", VENUE, symbol.as_str(), START.plus_s(60), milli(7), 10);
    slicer.every_ns = 3 * time::NS_PER_MINUTE;
    slicer.patience_ns = 2 * time::NS_PER_MINUTE;
    slicer
}

/// Rests one order on each side of the market and moves them every few seconds.
#[derive(Default)]
pub struct BothSides {
    quote: Option<Quote>,
    moved: TsNs,
}

impl Strategy for BothSides {
    fn id(&self) -> StrategyId {
        "both_sides".into()
    }

    fn observe(&mut self, record: &Record) {
        if let Record::Quote(q) = record {
            self.quote = Some(q.clone());
        }
    }

    fn decide(&mut self, desk: &mut Desk<'_>) {
        let Some(quote) = &self.quote else { return };
        if desk.now().since(self.moved) < 5 * time::NS_PER_S {
            return;
        }
        self.moved = desk.now();
        for order in desk.open_orders(VENUE) {
            desk.cancel(VENUE, order.id);
        }
        for (side, price) in [(Side::Buy, quote.bid_price), (Side::Sell, quote.ask_price)] {
            desk.submit(Draft {
                venue: VENUE,
                symbol: quote.symbol.clone(),
                side,
                price,
                qty: milli(3),
                tif: TimeInForce::PostOnly,
                reduce_only: false,
            });
        }
    }
}

pub fn strategies() -> Vec<Box<dyn Strategy>> {
    let symbol = spec().symbol;
    let cross = MovingAverageCross::new("cross", VENUE, symbol.as_str(), 2, 5, milli(20));
    vec![Box::new(slicer()), Box::new(cross), Box::new(BothSides::default())]
}

pub fn market(seed: u64) -> Vec<Result<Record, Infallible>> {
    let end = START.plus_s(60 * MINUTES);
    let market = Market::generate(seed, VENUE, &[spec()], START, end);
    market.records().into_iter().map(Ok).collect()
}

/// Funding every 10 minutes from minute 10. The rate of the time at minute 20 is never streamed.
pub const FUNDING_TIMES: [i64; 3] = [10, 20, 30];

pub fn funding_time(n: usize) -> TsNs {
    START.plus_s(60 * FUNDING_TIMES[n])
}

/// `market` and, every 5 seconds, a mark price near the last quote with the next funding time and its rate (16
/// decimals, as OKX sends it). The stream names a time for 8 seconds after it has passed.
pub fn market_with_marks(seed: u64) -> Vec<Result<Record, Infallible>> {
    let mut records = market(seed);
    let symbol = spec().symbol;
    let mut rng = tp_synth::Rng::new(seed ^ 0xf00d);
    let mut price = None;
    let mut marks = Vec::new();
    let quote_prices: Vec<_> = records
        .iter()
        .filter_map(|r| match r {
            Ok(Record::Quote(q)) => Some((q.ts_recv, q.bid_price)),
            _ => None,
        })
        .collect();
    let mut quotes = quote_prices.iter().peekable();
    for second in (0..60 * MINUTES).step_by(5) {
        let at = START.plus_s(second);
        while let Some((_, bid)) = quotes.next_if(|(ts, _)| *ts <= at) {
            price = Some(*bid);
        }
        let Some(price) = price else { continue };
        let next = (0..FUNDING_TIMES.len()).map(funding_time).find(|time| *time > at.plus_s(-8));
        let rate = Fixed::<18>(rng.between(-3_000_000_000_000, 3_000_000_000_000) * 100 + 7);
        let streamed = next.filter(|time| *time != funding_time(1));
        marks.push(Ok(Record::Mark(Mark {
            venue: VENUE,
            symbol: symbol.clone(),
            channel: Channel::Marks,
            ts_event: Some(at),
            ts_recv: at.plus_ms(rng.between(1, 200)),
            mark_price: Some(Fixed(price.0 + rng.between(-1_000_000_000, 1_000_000_000))),
            index_price: None,
            funding_rate: streamed.map(|_| rate),
            funding_time: streamed,
            flags: Flags::NONE,
        })));
    }
    records.extend(marks);
    records.sort_by_key(|r| r.as_ref().map(Record::ts_recv).unwrap_or_default());
    records
}
