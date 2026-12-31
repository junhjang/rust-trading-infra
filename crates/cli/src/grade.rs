//! Compares a stored day with what the simulated exchange had and what it really sent. Nothing that the collector
//! says about itself counts. Its gaps are checked too.

use serde::Serialize;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use tp_schema::*;
use tp_synth::{Market, Sent, TruthQuote, TruthTrade, Uptime};

/// The market of one exchange, and what went over each of the two connections.
pub struct Truth {
    pub market: Arc<Market>,
    pub sent: [Sent; 2],
    /// When the collector lost what it had in memory.
    pub crashed_at: TsNs,
}

/// The trades of one symbol, by the IDs of the exchange. One row can have several.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct TradeCount {
    /// All trades of the day at the exchange.
    pub made: u64,
    /// Stored as they arrived.
    pub streamed: u64,
    /// Stored after they were requested by ID.
    pub requested: u64,
    pub missing: u64,
    /// Rows that are stored once more.
    pub twice: u64,
    /// Rows that differ from the exchange.
    pub wrong: u64,
    /// Not stored as they arrived, at a time in which one connection could get everything.
    pub avoidable: u64,
    /// For each requested trade, the time from the arrival of the next trade to that of the response.
    pub back_after_ns: Vec<i64>,
    /// Those that arrived and were lost in the crash.
    pub lost: Lost,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Lost {
    pub count: u64,
    /// The time from the arrival of the first one to the crash.
    pub before_ns: i64,
}

/// The quotes of one symbol.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct QuoteCount {
    /// All quotes of the day at the exchange.
    pub made: u64,
    pub stored: u64,
    /// Not stored, because a newer one had already arrived on the other connection.
    pub overtaken: u64,
    /// Not stored, in a time that is recorded as one without quotes.
    pub in_gaps: u64,
    /// Not stored, and nothing tells it.
    pub missing: u64,
    /// Rows that differ from the exchange, or come after a newer one.
    pub wrong: u64,
    /// In a gap or missing, at a time in which one connection could get everything.
    pub avoidable: u64,
    /// Those that arrived and were lost in the crash.
    pub lost: Lost,
}

/// What a stored trade must say: price, quantity, side and time in milliseconds.
type Told = (Price, Qty, Side, i64);

fn told(t: &Trade) -> Told {
    (t.price, t.qty, t.aggressor, t.ts_event.unwrap_or_default().ms())
}

fn ids(t: &TruthTrade) -> u64 {
    t.last_id - t.first_id + 1
}

impl Truth {
    fn trade_arrived(&self, index: usize) -> Option<TsNs> {
        self.sent.iter().filter_map(|sent| sent.trades[index]).min()
    }

    fn quote_arrived(&self, index: usize) -> Option<TsNs> {
        self.sent.iter().filter_map(|sent| sent.quotes[index]).min()
    }

    fn lose(&self, lost: &mut Lost, count: u64, arrived: TsNs) {
        lost.count += count;
        lost.before_ns = lost.before_ns.max(self.crashed_at.since(arrived));
    }

    /// How often the exchange cut one connection on this day while the other one was up.
    pub fn single_cuts(&self, day: UtcDay) -> u64 {
        let is_up = |line: usize, at: TsNs| self.sent[line].sessions.iter().any(|s| s.from < at && at < s.to);
        let cuts = |line: usize| {
            let cuts = self.sent[line].sessions.iter().filter(|s| s.cut && s.to.day() == day);
            cuts.filter(|cut| is_up(1 - line, cut.to)).count() as u64
        };
        cuts(0) + cuts(1)
    }

    /// How long after its last message the collector closed the connection that was up at this time. `None` if the
    /// exchange cut it before.
    pub fn silent_for(&self, line: usize, at: TsNs) -> Option<i64> {
        let sent = &self.sent[line];
        let session = sent.sessions.iter().find(|s| s.from < at && at < s.to && !s.cut)?;
        let last = sent.trades.iter().chain(&sent.quotes).flatten().filter(|at| **at <= session.to).max()?;
        Some(session.to.since(*last))
    }

    /// How long no connection was up on this day.
    pub fn without_connection_ns(&self, day: UtcDay) -> i64 {
        let mut sessions: Vec<Uptime> = self.sent.iter().flat_map(|sent| sent.sessions.clone()).collect();
        sessions.sort_by_key(|s| s.from);
        let (mut total, mut up_to) = (0, day.start());
        for Uptime { from, to, .. } in sessions {
            total += from.min(day.end()).since(up_to).max(0);
            up_to = up_to.max(to);
        }
        total
    }

    /// Takes the stored rows of a symbol, those that came over a connection and those that were requested. In the
    /// `broken` times, no connection could get everything.
    pub fn count_trades(
        &self,
        day: UtcDay,
        symbol: &Symbol,
        streamed: &[Trade],
        requested: &[Trade],
        broken: &[Range<TsNs>],
    ) -> TradeCount {
        let all = self.market.trades.iter().enumerate().filter(|(_, t)| t.symbol == *symbol);
        // A trade is stored on the day on which it arrives.
        let of_day = all.filter(|(i, t)| self.trade_arrived(*i).unwrap_or(t.arrives).day() == day);
        let of_day: BTreeMap<u64, (usize, &TruthTrade)> = of_day.map(|(i, t)| (t.last_id, (i, t))).collect();
        let made = of_day.values().map(|(_, t)| ids(t)).sum();
        let mut count = TradeCount { made, ..Default::default() };

        let mut left = of_day.clone();
        for row in streamed {
            match left.remove(&row.trade_id) {
                Some((_, t)) if told(row) == (t.price, t.qty, t.aggressor, t.ts_event.ms()) => {
                    count.streamed += ids(t);
                }
                None if of_day.contains_key(&row.trade_id) => count.twice += 1,
                _ => count.wrong += 1,
            }
        }
        // The history of an exchange has every trade on its own.
        let mut wanted: BTreeMap<u64, Told> = BTreeMap::new();
        for (i, t) in left.values() {
            wanted.extend(t.parts().map(|(id, qty)| (id, (t.price, qty, t.aggressor, t.ts_event.ms()))));
            count.avoidable += if is_in(broken, t.arrives) { 0 } else { ids(t) };
            self.trade_arrived(*i).inspect(|at| self.lose(&mut count.lost, ids(t), *at));
        }

        let mut missing = wanted.clone();
        for row in requested {
            match missing.remove(&row.trade_id) {
                Some(trade) if told(row) == trade => {
                    count.requested += 1;
                    let mut later = of_day.range(row.trade_id..).filter(|(id, _)| !left.contains_key(id));
                    let next = later.next().and_then(|(_, (i, _))| self.trade_arrived(*i));
                    count.back_after_ns.extend(next.map(|next| row.ts_recv.since(next)));
                }
                None if wanted.contains_key(&row.trade_id) => count.twice += 1,
                _ => count.wrong += 1,
            }
        }
        count.missing = missing.len() as u64;
        count
    }

    /// Takes the stored rows of a symbol, and the gaps in them.
    pub fn count_quotes(
        &self,
        day: UtcDay,
        symbol: &Symbol,
        rows: &[Quote],
        gaps: &[Gap],
        broken: &[Range<TsNs>],
    ) -> QuoteCount {
        let all = self.market.quotes.iter().enumerate().filter(|(_, q)| q.symbol == *symbol);
        let all = all.map(|(i, quote)| (quote, self.quote_arrived(i)));
        let of_day: Vec<(&TruthQuote, Option<TsNs>)> =
            all.filter(|(quote, arrived)| arrived.unwrap_or(quote.arrives).day() == day).collect();
        let mut count = QuoteCount { made: of_day.len() as u64, ..Default::default() };

        // For each quote, when the first newer one arrived.
        let never = TsNs(i64::MAX);
        let mut newer = vec![never; of_day.len()];
        for n in (1..of_day.len()).rev() {
            newer[n - 1] = newer[n].min(of_day[n].1.unwrap_or(never));
        }
        let mut rows = rows.iter().peekable();
        // A gap has to go from the last stored quote to the next one.
        let (mut last, mut left) = (day.start(), 0);
        let is_gap = |from, to| gaps.iter().any(|gap| (gap.from, gap.to) == (from, to));
        for ((quote, arrived), newer) in of_day.iter().zip(newer) {
            if let Some(row) = rows.next_if(|row| row.update_id == quote.update_id) {
                let TruthQuote { bid_price, bid_qty, ask_price, ask_qty, ts_event, .. } = quote;
                let ms = row.ts_event.unwrap_or_default().ms();
                let is_same = (row.bid_price, row.bid_qty, row.ask_price, row.ask_qty, ms)
                    == (*bid_price, *bid_qty, *ask_price, *ask_qty, ts_event.ms());
                *(if is_same { &mut count.stored } else { &mut count.wrong }) += 1;
                let missed = std::mem::take(&mut left);
                *(if is_gap(last, row.ts_recv) { &mut count.in_gaps } else { &mut count.missing }) += missed;
                last = row.ts_recv;
            } else if arrived.is_some_and(|at| newer <= at) {
                count.overtaken += 1;
            } else {
                left += 1;
                count.avoidable += u64::from(!is_in(broken, quote.arrives));
                arrived.inspect(|at| self.lose(&mut count.lost, 1, *at));
            }
        }
        count.missing += left;
        // Not a quote of the exchange, or not in its order.
        count.wrong += rows.count() as u64;
        count
    }
}

fn is_in(times: &[Range<TsNs>], ts: TsNs) -> bool {
    times.iter().any(|time| time.contains(&ts))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use tp_synth::{SymbolSpec, default_symbols};

    const DAY: UtcDay = UtcDay(20_458);

    fn busy(venue: Venue) -> SymbolSpec {
        default_symbols().into_iter().find(|spec| spec.venue == venue).unwrap()
    }

    /// Two hours in which everything arrives on both connections, on the second one 50 ms later.
    fn truth(venue: Venue) -> Truth {
        let to = DAY.start().plus_s(7_200);
        let market = Market::generate(1, venue, &[busy(venue)], DAY.start(), to);
        let sent = [0, 50].map(|later| Sent {
            trades: market.trades.iter().map(|t| Some(t.arrives.plus_ms(later))).collect(),
            quotes: market.quotes.iter().map(|q| Some(q.arrives.plus_ms(later))).collect(),
            ..Default::default()
        });
        Truth { market: Arc::new(market), sent, crashed_at: to }
    }

    /// The rows that belong into the store.
    fn rows(truth: &Truth) -> (Vec<Trade>, Vec<Quote>) {
        let (mut trades, mut quotes) = (vec![], vec![]);
        for record in truth.market.records() {
            match record {
                Record::Trade(trade) => trades.push(trade),
                Record::Quote(quote) => quotes.push(quote),
                Record::Mark(_) => {}
                Record::Depth(_) => {}
            }
        }
        (trades, quotes)
    }

    #[test]
    fn a_trade_that_is_missing_twice_or_different_is_noticed() {
        let truth = truth(Venue::BinanceUsdm);
        let (trades, _) = rows(&truth);
        let made = trades.len() as u64;
        let grade = |damage: fn(&mut Vec<Trade>)| {
            let mut stored = trades.clone();
            damage(&mut stored);
            let count = truth.count_trades(DAY, &busy(Venue::BinanceUsdm).symbol, &stored, &[], &[]);
            assert_eq!(count.made, made);
            (count.streamed, count.missing, count.twice, count.wrong)
        };
        assert_eq!(grade(|_| {}), (made, 0, 0, 0));
        assert_eq!(grade(Vec::clear), (0, made, 0, 0));
        assert_eq!(grade(|rows| drop(rows.drain(..2_000))), (made - 2_000, 2_000, 0, 0));
        assert_eq!(grade(|rows| rows.push(rows[7].clone())), (made, 0, 1, 0));
        assert_eq!(grade(|rows| rows[8] = rows[7].clone()), (made - 1, 1, 1, 0));
        assert_eq!(grade(|rows| rows[8].price.0 += 1), (made - 1, 0, 0, 1));
        assert_eq!(grade(|rows| rows[8].trade_id = 1), (made - 1, 1, 0, 1));
    }

    /// One message of OKX has several trades, and the history has each on its own.
    #[test]
    fn requested_trades_count_from_the_next_trade_on() {
        let truth = truth(Venue::Okx);
        let symbol = busy(Venue::Okx).symbol;
        let (mut trades, _) = rows(&truth);
        let i = truth.market.trades.iter().position(|t| ids(t) == 3).unwrap();
        let (missed, next) = (&truth.market.trades[i], &truth.market.trades[i + 1]);
        let row = trades.remove(i);
        let part = |(trade_id, qty)| Trade {
            first_trade_id: trade_id,
            trade_id,
            qty,
            ts_recv: next.arrives.plus_ms(300),
            ..row.clone()
        };
        let mut parts: Vec<Trade> = missed.parts().map(part).collect();
        let all = missed.arrives..next.arrives;
        let count = truth.count_trades(DAY, &symbol, &trades, &parts, &[all]);
        assert_eq!((count.requested, count.missing, count.avoidable), (3, 0, 0));
        assert_eq!(count.back_after_ns, [300 * time::NS_PER_MS; 3]);
        assert_eq!(count.lost, Lost { count: 3, before_ns: truth.crashed_at.since(missed.arrives) });

        parts[1].qty.0 += 1;
        let count = truth.count_trades(DAY, &symbol, &trades, &parts[1..], &[]);
        assert_eq!((count.requested, count.missing, count.wrong, count.avoidable), (1, 1, 1, 3));
    }

    #[test]
    fn silence_starts_with_the_last_message() {
        let start = DAY.start();
        let after = |ms| start.plus_ms(ms);
        let sent = Sent {
            trades: vec![Some(after(900)), Some(after(12_000))],
            quotes: vec![None, Some(after(500))],
            sessions: vec![Uptime { from: start, to: after(10_900), cut: false }],
            ..Default::default()
        };
        let mut truth = Truth { sent: [sent.clone(), sent], ..truth(Venue::Okx) };
        assert_eq!(truth.silent_for(0, after(1_000)), Some(10 * time::NS_PER_S));
        truth.sent[0].sessions[0].cut = true;
        assert_eq!(truth.silent_for(0, after(1_000)), None);
    }

    #[test]
    fn a_quote_may_be_missing_only_in_a_gap_or_after_a_newer_one() {
        let mut truth = truth(Venue::Okx);
        let symbol = busy(Venue::Okx).symbol;
        let (_, mut quotes) = rows(&truth);
        // The first connection did not send it, and the second one was late.
        truth.sent[0].quotes[10] = None;
        truth.sent[1].quotes[10] = Some(quotes[11].ts_recv.plus_ns(1));
        quotes.remove(10);
        let gap = Gap {
            stream: StreamKey::new(Venue::Okx, Channel::Quotes, symbol.clone()),
            from: quotes[19].ts_recv,
            to: quotes[22].ts_recv,
            missing: None,
            first_missing: None,
        };
        let broken = quotes[20].ts_recv..quotes[22].ts_recv;
        quotes.drain(20..22);
        let made = truth.market.quotes.len() as u64;
        let grade = |quotes: &[Quote], gaps: &[Gap]| {
            let count = truth.count_quotes(DAY, &symbol, quotes, gaps, std::slice::from_ref(&broken));
            let QuoteCount { stored, overtaken, in_gaps, missing, wrong, avoidable, .. } = count;
            assert_eq!(count.made, made);
            [stored, overtaken, in_gaps, missing, wrong, avoidable]
        };
        assert_eq!(grade(&quotes, std::slice::from_ref(&gap)), [made - 3, 1, 2, 0, 0, 0]);
        assert_eq!(grade(&quotes, &[]), [made - 3, 1, 0, 2, 0, 0]);
        let shorter = Gap { to: gap.to.plus_ns(-1), ..gap.clone() };
        assert_eq!(grade(&quotes, &[shorter]), [made - 3, 1, 0, 2, 0, 0]);
        quotes.pop();
        quotes[30].ask_price.0 += 1;
        assert_eq!(grade(&quotes, &[gap]), [made - 5, 1, 2, 1, 1, 1]);
    }
}
