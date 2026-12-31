use crate::rng::Rng;
use std::collections::BTreeMap;
use tp_schema::*;

/// Levels on each side of a book that the exchange keeps in the ladder.
const LADDER: i64 = 6;
/// Books at every this many changes, so that the book after any of them takes a few steps to find.
const CHECKPOINT: usize = 32;

/// Characteristics of one symbol.
#[derive(Clone, Debug)]
pub struct SymbolSpec {
    pub venue: Venue,
    pub symbol: Symbol,
    pub start_price: Price,
    pub tick: Price,
    /// Coins in one contract. The exchange sends quantities as a number of contracts.
    pub contract: Qty,
    /// Mean time between trades (ms). Large values lead to minutes without trades.
    pub trade_gap_ms: i64,
    pub quote_gap_ms: i64,
}

/// One busy and one quiet symbol per exchange.
pub fn default_symbols() -> Vec<SymbolSpec> {
    let spec =
        |venue, symbol: &str, price: i64, tick: i64, contract, trade_gap_ms, quote_gap_ms| SymbolSpec {
            venue,
            symbol: symbol.into(),
            start_price: Fixed(price),
            tick: Fixed(tick),
            contract: Fixed(contract),
            trade_gap_ms,
            quote_gap_ms,
        };
    const ONE: i64 = Price::ONE;
    const COIN: i64 = Qty::ONE;
    vec![
        spec(Venue::BinanceUsdm, "BTCUSDT", 42_000 * ONE, ONE / 10, COIN, 1_500, 900),
        spec(Venue::BinanceUsdm, "XYZUSDT", ONE / 4, ONE / 100_000, COIN, 60_000, 9_000),
        spec(Venue::Okx, "BTC-USDT-SWAP", 42_005 * ONE, ONE / 10, COIN / 100, 2_000, 1_100),
        spec(Venue::Okx, "XYZ-USDT-SWAP", ONE / 4, ONE / 100_000, COIN * 10, 75_000, 11_000),
    ]
}

/// The price moves by up to this before each trade and quote. Over a day, that is about 2% for BTC.
const MOST_TICKS: i64 = 30;

/// All quantities are multiples of this.
pub(crate) const LOT: Qty = Fixed(Qty::ONE / 1_000);

/// A trade that really happened, whether or not the collector received it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TruthTrade {
    pub symbol: Symbol,
    pub ts_event: TsNs,
    pub arrives: TsNs,
    /// The exchange's trade IDs covered by this entry (`first_id..=last_id`).
    pub first_id: u64,
    pub last_id: u64,
    pub price: Price,
    pub qty: Qty,
    pub aggressor: Side,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TruthQuote {
    pub symbol: Symbol,
    pub ts_event: TsNs,
    pub arrives: TsNs,
    pub update_id: u64,
    pub bid_price: Price,
    pub bid_qty: Qty,
    pub ask_price: Price,
    pub ask_qty: Qty,
}

impl TruthTrade {
    /// The single trades behind this entry, as the trade history shows them: ID and quantity.
    pub fn parts(&self) -> impl Iterator<Item = (u64, Qty)> {
        let count = (self.last_id - self.first_id + 1) as i64;
        let (each, rest) = (self.qty.0 / LOT.0 / count, self.qty.0 / LOT.0 % count);
        let first = self.first_id;
        (first..=self.last_id)
            .map(move |id| (id, Fixed((each + i64::from(((id - first) as i64) < rest)) * LOT.0)))
    }
}

/// A message about the mark price or the funding rate. It has what the message of its stream has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TruthMark {
    pub symbol: Symbol,
    pub channel: Channel,
    pub ts_event: TsNs,
    pub arrives: TsNs,
    pub mark: Option<Price>,
    pub index: Option<Price>,
    /// What will be charged at `funding_time`, as the exchange knows it now.
    pub rate: Option<Rate>,
    pub funding_time: Option<TsNs>,
}

/// Funding is settled at 00:00, 08:00 and 16:00 UTC.
const FUNDING_EVERY_NS: i64 = 8 * 3_600 * time::NS_PER_S;
/// Time between two mark prices. Binance sends one every second, which would only make more rows here. OKX sends one
/// when the price changes, or else every 10 seconds.
const BINANCE_MARK_MS: i64 = 5_000;
const OKX_MARK_MS: i64 = 10_000;
/// OKX pushes the funding rate every 30 to 90 seconds.
const OKX_RATE_MS: i64 = 60_000;

/// The first funding time after `ts`.
pub(crate) fn next_funding(ts: TsNs) -> TsNs {
    TsNs((ts.0 / FUNDING_EVERY_NS + 1) * FUNDING_EVERY_NS)
}

/// A change of the order book that really happened, whether or not the collector received it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TruthDepth {
    pub symbol: Symbol,
    pub ts_event: TsNs,
    pub arrives: TsNs,
    /// The number of this change and of the one before it.
    pub id: u64,
    pub prev: u64,
    /// The levels that changed, best first. Quantity 0 removes a level.
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

/// The two sides of a book as plain numbers: price and quantity.
type Sides = [BTreeMap<i64, i64>; 2];

/// What is known about the books of one symbol.
#[derive(Clone, Debug)]
struct Depths {
    /// The number of the book before the first change.
    first_id: u64,
    /// The books before the first change, before the 32nd and so on.
    checkpoints: Vec<Sides>,
    changes: Vec<TruthDepth>,
}

/// The true market of one exchange during `[from, to)`.
#[derive(Clone, Debug)]
pub struct Market {
    pub venue: Venue,
    pub from: TsNs,
    pub to: TsNs,
    pub trades: Vec<TruthTrade>,
    pub quotes: Vec<TruthQuote>,
    pub marks: Vec<TruthMark>,
    /// Coins in one contract.
    pub contracts: BTreeMap<Symbol, Qty>,
    pub ticks: BTreeMap<Symbol, Price>,
    /// The changes of the order books, by symbol and then by time. Only symbols given to
    /// [`Market::add_depth`] have them.
    pub depths: Vec<TruthDepth>,
    books: BTreeMap<Symbol, Depths>,
}

impl Market {
    pub fn generate(seed: u64, venue: Venue, specs: &[SymbolSpec], from: TsNs, to: TsNs) -> Market {
        let (contracts, ticks) = (BTreeMap::new(), BTreeMap::new());
        let (trades, quotes, marks) = (Vec::new(), Vec::new(), Vec::new());
        let (depths, books) = (Vec::new(), BTreeMap::new());
        let mut market = Market { venue, from, to, trades, quotes, marks, contracts, ticks, depths, books };
        for (index, spec) in specs.iter().filter(|s| s.venue == venue).enumerate() {
            let stream = seed ^ ((venue as u64 + 1) << 32) ^ ((index as u64 + 1) << 8);
            market.contracts.insert(spec.symbol.clone(), spec.contract);
            market.ticks.insert(spec.symbol.clone(), spec.tick);
            market.add_symbol(&mut Rng::new(stream), spec);
        }
        market
    }

    fn add_symbol(&mut self, rng: &mut Rng, spec: &SymbolSpec) {
        let mut price = spec.start_price.0;
        let floor = spec.tick.0 * 100;
        let (mut trade_id, mut update_id) = (rng.between(1_000, 9_000_000) as u64, 1_000_u64);
        let mut next_trade = self.from.plus_ms(rng.between(1, 2 * spec.trade_gap_ms));
        let mut next_quote = self.from.plus_ms(rng.between(1, 2 * spec.quote_gap_ms));
        let (mut trade_arrival, mut quote_arrival) = (self.from, self.from);
        let first_quote = self.quotes.len();
        let lots = |rng: &mut Rng| Fixed(rng.between(1, 2_000) * LOT.0);
        while next_trade.min(next_quote) < self.to {
            price = (price + rng.between(-MOST_TICKS, MOST_TICKS) * spec.tick.0).max(floor);
            // Receiving lags behind by a varying delay, but the order within a stream is kept.
            if next_trade <= next_quote {
                let batch = if spec.venue == Venue::Okx { rng.between(1, 3) as u64 } else { 1 };
                trade_arrival = trade_arrival.plus_ns(1).max(arrival(rng, next_trade));
                let buy = rng.one_in(2);
                self.trades.push(TruthTrade {
                    symbol: spec.symbol.clone(),
                    ts_event: next_trade,
                    arrives: trade_arrival,
                    first_id: trade_id,
                    last_id: trade_id + batch - 1,
                    price: Fixed(if buy { price + spec.tick.0 } else { price }),
                    qty: Fixed(lots(rng).0.max(batch as i64 * LOT.0)),
                    aggressor: if buy { Side::Buy } else { Side::Sell },
                });
                trade_id += batch;
                // Trades sometimes come in bursts.
                let gap =
                    if rng.one_in(12) { rng.between(0, 3) } else { rng.between(1, 2 * spec.trade_gap_ms) };
                next_trade = next_trade.plus_ms(gap);
            } else {
                quote_arrival = quote_arrival.plus_ns(1).max(arrival(rng, next_quote));
                self.quotes.push(TruthQuote {
                    symbol: spec.symbol.clone(),
                    ts_event: next_quote,
                    arrives: quote_arrival,
                    update_id,
                    bid_price: Fixed(price),
                    bid_qty: lots(rng),
                    ask_price: Fixed(price + spec.tick.0),
                    ask_qty: lots(rng),
                });
                update_id += rng.between(1, 50) as u64;
                next_quote = next_quote.plus_ms(rng.between(1, 2 * spec.quote_gap_ms));
            }
        }
        self.add_marks(rng, spec, first_quote);
    }

    /// Mark prices from the middle of the best quote, and a funding rate that changes a little with each message.
    /// The rate of Binance has 8 decimals, that of OKX 16.
    fn add_marks(&mut self, rng: &mut Rng, spec: &SymbolSpec, first_quote: usize) {
        let quotes = self.quotes[first_quote..].to_vec();
        let binance = spec.venue == Venue::BinanceUsdm;
        let (mark_ms, rate_ms) =
            if binance { (BINANCE_MARK_MS, BINANCE_MARK_MS) } else { (OKX_MARK_MS, OKX_RATE_MS) };
        let in_units = |rng: &mut Rng, hundredths: i64| {
            let (whole, rest) =
                (hundredths * 10_000_000_000, if binance { 0 } else { rng.between(0, 99_999_999) * 100 });
            Fixed::<18>(whole + rest)
        };
        let mut hundredths = rng.between(-10_000, 30_000);
        let (mut mark_arrival, mut rate_arrival) = (self.from, self.from);
        let mut last = 0;
        let mut ts = TsNs((self.from.ms() / mark_ms + 1) * mark_ms * time::NS_PER_MS);
        while ts < self.to {
            // The quote that was the newest at this time.
            last += quotes[last..].iter().take_while(|q| q.ts_event <= ts).count();
            let Some(quote) = last.checked_sub(1).map(|i| &quotes[i]) else {
                ts = ts.plus_ms(mark_ms);
                continue;
            };
            let mark = Fixed((quote.bid_price.0 + quote.ask_price.0) / 2);
            mark_arrival = mark_arrival.plus_ns(1).max(arrival(rng, ts));
            let funding_time = next_funding(ts);
            let mut message = TruthMark {
                symbol: spec.symbol.clone(),
                channel: Channel::Marks,
                ts_event: ts,
                arrives: mark_arrival,
                mark: Some(mark),
                index: None,
                rate: None,
                funding_time: None,
            };
            if binance {
                hundredths += rng.between(-5, 5);
                message.index = Some(Fixed(mark.0 - spec.tick.0));
                message.rate = Some(in_units(rng, hundredths));
                message.funding_time = Some(funding_time);
            }
            self.marks.push(message.clone());
            if !binance && ts.ms() % rate_ms < mark_ms {
                hundredths += rng.between(-50, 50);
                rate_arrival = rate_arrival.plus_ns(1).max(arrival(rng, ts));
                let rate = TruthMark {
                    channel: Channel::Funding,
                    arrives: rate_arrival,
                    mark: None,
                    rate: Some(in_units(rng, hundredths)),
                    funding_time: Some(funding_time),
                    ..message
                };
                self.marks.push(rate);
            }
            ts = ts.plus_ms(mark_ms);
        }
    }

    /// The funding rates that the exchange settles in `[from, to)` for a symbol, and the mark price at that time:
    /// the last ones that it sent before each funding time.
    pub fn settled(&self, symbol: &Symbol, from: TsNs, to: TsNs) -> Vec<(TsNs, Rate, Option<Price>)> {
        let mut last: BTreeMap<TsNs, (Rate, Option<Price>)> = BTreeMap::new();
        let mut mark = None;
        for m in self.marks.iter().filter(|m| m.symbol == *symbol) {
            mark = m.mark.or(mark);
            if let Some((rate, time)) = m.rate.zip(m.funding_time) {
                last.insert(time, (rate, mark));
            }
        }
        let due = last.into_iter().filter(|(time, _)| (from..to).contains(time) && *time < self.to);
        due.map(|(time, (rate, mark))| (time, rate, mark)).collect()
    }

    /// Gives this symbol an order book that changes about every `gap_ms` milliseconds. Uses a random sequence of its
    /// own, so trades and quotes stay as they are.
    pub fn add_depth(&mut self, seed: u64, spec: &SymbolSpec, gap_ms: i64) {
        let mut rng = Rng::new(seed ^ ((self.venue as u64 + 1) << 40) ^ 0xd3f7_5a11);
        let tick = spec.tick.0;
        let mut mid = spec.start_price.0;
        let ladder = |mid: i64| -> Sides {
            let side = |from: i64, step: i64| (0..LADDER).map(|k| (from + step * k * tick, 0)).collect();
            [side(mid, -1), side(mid + tick, 1)]
        };
        let lots = |rng: &mut Rng| rng.between(1, 2_000) * LOT.0;
        let mut book: Sides = Default::default();
        for (side, wanted) in book.iter_mut().zip(ladder(mid)) {
            *side = wanted.into_keys().map(|price| (price, lots(&mut rng))).collect();
        }
        let first_id = 5_000 + rng.between(0, 1_000) as u64;
        let mut depths = Depths { first_id, checkpoints: vec![book.clone()], changes: Vec::new() };
        let (mut id, mut arrived) = (first_id, self.from);
        let mut next = self.from.plus_ms(rng.between(1, 2 * gap_ms));
        while next < self.to {
            let mut changed: Sides = Default::default();
            match rng.between(0, 5) {
                0 => mid += tick,
                1 => mid -= tick,
                _ => {}
            }
            let wipe = rng.one_in(400);
            for (n, wanted) in ladder(mid).into_iter().enumerate() {
                // The levels that left the ladder are gone, the new ones are there, and a few change.
                let left: Vec<i64> = book[n].keys().filter(|p| !wanted.contains_key(p)).copied().collect();
                for price in left {
                    book[n].remove(&price);
                    changed[n].insert(price, 0);
                }
                for price in wanted.into_keys() {
                    if !book[n].contains_key(&price) && (!wipe || n != 1) {
                        let qty = lots(&mut rng);
                        book[n].insert(price, qty);
                        changed[n].insert(price, qty);
                    }
                }
                if wipe && n == 1 {
                    changed[n].extend(book[n].keys().map(|price| (*price, 0)));
                    book[n].clear();
                }
                for _ in 0..rng.between(0, 2) {
                    let Some(price) = book[n].keys().nth(rng.between(0, LADDER - 1) as usize).copied() else {
                        continue;
                    };
                    let qty = if rng.one_in(6) { 0 } else { lots(&mut rng) };
                    changed[n].insert(price, qty);
                    if qty == 0 {
                        book[n].remove(&price);
                    } else {
                        book[n].insert(price, qty);
                    }
                }
            }
            let level = |(price, qty): (&i64, &i64)| Level { price: Fixed(*price), qty: Fixed(*qty) };
            let bids = changed[0].iter().rev().map(level).collect::<Vec<_>>();
            let asks = changed[1].iter().map(level).collect::<Vec<_>>();
            if !bids.is_empty() || !asks.is_empty() {
                let prev = id;
                id += rng.between(1, 4) as u64;
                arrived = arrived.plus_ns(1).max(arrival(&mut rng, next));
                let symbol = spec.symbol.clone();
                depths.changes.push(TruthDepth {
                    symbol,
                    ts_event: next,
                    arrives: arrived,
                    id,
                    prev,
                    bids,
                    asks,
                });
                if depths.changes.len().is_multiple_of(CHECKPOINT) {
                    depths.checkpoints.push(book.clone());
                }
            }
            next = next.plus_ms(rng.between(1, 2 * gap_ms));
        }
        self.depths.extend(depths.changes.iter().cloned());
        self.books.insert(spec.symbol.clone(), depths);
    }

    /// The number of the book before the first change, and the changes of this symbol.
    pub fn depth_changes(&self, symbol: &Symbol) -> Option<(u64, &[TruthDepth])> {
        let depths = self.books.get(symbol)?;
        Some((depths.first_id, &depths.changes))
    }

    /// The book after the last change that happened at `ts_event` or before, to the millisecond: the exchange's
    /// own book. It is built from the changes, one level at a time, and does not use [`Book::apply`].
    pub fn book(&self, symbol: &Symbol, ts_event: TsNs) -> Option<Book> {
        let depths = self.books.get(symbol)?;
        let count = depths.changes.partition_point(|c| c.ts_event.ms() <= ts_event.ms());
        let mut sides = depths.checkpoints[count / CHECKPOINT].clone();
        for change in &depths.changes[count / CHECKPOINT * CHECKPOINT..count] {
            for (side, levels) in sides.iter_mut().zip([&change.bids, &change.asks]) {
                for level in levels {
                    match level.qty.0 {
                        0 => _ = side.remove(&level.price.0),
                        qty => _ = side.insert(level.price.0, qty),
                    }
                }
            }
        }
        let [bids, asks] =
            sides.map(|side| side.into_iter().map(|(price, qty)| (Fixed(price), Fixed(qty))).collect());
        Some(Book { bids, asks })
    }

    /// The records as received without any loss, in order of receive time.
    pub fn records(&self) -> Vec<Record> {
        let (venue, flags) = (self.venue, Flags::NONE);
        let trades = self.trades.iter().map(|t| {
            Record::Trade(Trade {
                venue,
                symbol: t.symbol.clone(),
                ts_event: Some(t.ts_event),
                ts_recv: t.arrives,
                first_trade_id: t.first_id,
                trade_id: t.last_id,
                price: t.price,
                qty: t.qty,
                aggressor: t.aggressor,
                flags,
            })
        });
        let quotes = self.quotes.iter().map(|q| {
            Record::Quote(Quote {
                venue,
                symbol: q.symbol.clone(),
                ts_event: Some(q.ts_event),
                ts_recv: q.arrives,
                update_id: q.update_id,
                bid_price: q.bid_price,
                bid_qty: q.bid_qty,
                ask_price: q.ask_price,
                ask_qty: q.ask_qty,
                flags,
            })
        });
        let marks = self.marks.iter().map(|m| {
            Record::Mark(Mark {
                venue,
                symbol: m.symbol.clone(),
                channel: m.channel,
                ts_event: Some(m.ts_event),
                ts_recv: m.arrives,
                mark_price: m.mark,
                index_price: m.index,
                funding_rate: m.rate,
                funding_time: m.funding_time,
                flags,
            })
        });
        let mut records: Vec<Record> = trades.chain(quotes).chain(marks).collect();
        records.sort_by_key(Record::ts_recv);
        records
    }

    pub fn official_bars(&self, symbol: &Symbol) -> Vec<Bar> {
        let mut bars: Vec<Bar> = Vec::new();
        for t in self.trades.iter().filter(|t| t.symbol == *symbol) {
            let ts_open = t.ts_event.minute();
            match bars.last_mut().filter(|b| b.ts_open == ts_open) {
                Some(bar) => {
                    bar.high = bar.high.max(t.price);
                    bar.low = bar.low.min(t.price);
                    bar.close = t.price;
                    bar.volume.0 += t.qty.0;
                }
                None => bars.push(Bar {
                    venue: self.venue,
                    symbol: symbol.clone(),
                    ts_open,
                    ts_recv: ts_open,
                    source: BarSource::Official,
                    open: t.price,
                    high: t.price,
                    low: t.price,
                    close: t.price,
                    volume: t.qty,
                }),
            }
        }
        bars
    }
}

fn arrival(rng: &mut Rng, ts_event: TsNs) -> TsNs {
    let usual_us = rng.between(500, 2_500);
    let spike_us = if rng.one_in(200) { rng.between(2_000, 6_000) } else { 0 };
    ts_event.plus_ns((usual_us + spike_us) * time::NS_PER_US)
}
