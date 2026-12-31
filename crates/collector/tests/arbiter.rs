//! Two connections to a simulated exchange deliver the same streams, with faults on either one. What the arbiter
//! passes on is compared with a single connection that has none.

#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::Arc;
use tp_collector::*;
use tp_normalize::{LineArbiter, LineCount, codec_for};
use tp_schema::*;
use tp_synth::*;

fn start() -> TsNs {
    "2026-01-05".parse::<UtcDay>().unwrap().start().plus_s(3 * 3600)
}

fn minutes(n: i64) -> TsNs {
    start().plus_s(60 * n)
}

const LENGTH_MIN: i64 = 12;

/// Starts once every connection is up, and ends before any is closed.
fn market(venue: Venue) -> Arc<Market> {
    let mut specs = default_symbols();
    specs.iter_mut().for_each(|s| (s.trade_gap_ms, s.quote_gap_ms) = (150, 100));
    Arc::new(Market::generate(7, venue, &specs, start().plus_s(5), minutes(LENGTH_MIN)))
}

fn streams(market: &Market) -> Vec<StreamKey> {
    let channels = [Channel::Trades, Channel::Quotes];
    let of = |symbol: &Symbol| channels.map(|c| StreamKey::new(market.venue, c, symbol.clone()));
    market.ticks.keys().flat_map(of).collect()
}

#[derive(Debug, PartialEq)]
struct Passed {
    records: Vec<Record>,
    /// When the last line went down.
    all_down: Vec<TsNs>,
    lines: [LineCount; 2],
    /// When each of the quotes of the market first arrived on either line.
    quotes: Vec<Option<TsNs>>,
}

/// Steps one connection for each list of faults on one clock. The one with the earliest event goes first. With a seed
/// for them, each new connection has a delay of its own.
fn receive(market: &Arc<Market>, faults: Vec<Vec<Fault>>, delays: Option<u64>) -> Passed {
    let (venue, clock) = (market.venue, SimClock::starting_at(start()));
    let end = minutes(LENGTH_MIN).plus_s(5);
    let mut arbiter = LineArbiter::new(venue);
    let mut lines = Vec::new();
    for (n, faults) in faults.into_iter().enumerate() {
        let backoff = BackoffConfig { seed: n as u64 + 1, ..Default::default() };
        let config = SessionConfig { backoff, ..Default::default() };
        let mut session = Session::new(codec_for(venue), streams(market), config);
        let mut exchange = SimExchange::new(market.clone(), clock.clone(), faults);
        if let Some(seed) = delays {
            exchange = exchange.with_delays(2 * seed + n as u64, 300 * time::NS_PER_MS);
        }
        arbiter.feed(n as u8, &session.started(clock.now()));
        lines.push((session, exchange));
    }
    let budget = SharedBudget::new(BudgetConfig { official_limit: Some(100), window_ns: time::NS_PER_S });
    Fetcher { http: &mut lines[0].1, clock: &clock, budget: &budget }
        .contract_sizes(codec_for(venue), &streams(market), |entry| {
            arbiter.feed(0, &entry);
            Ok::<_, Infallible>(())
        })
        .unwrap();

    let (mut records, mut all_down) = (Vec::new(), Vec::new());
    loop {
        let now = clock.now();
        let due = |(session, exchange): &mut (Session, SimExchange)| match session.step(now, false) {
            Step::Sleep { until } => until,
            Step::Receive { deadline } => exchange.next_at().map_or(deadline, |at| at.min(deadline)),
            _ => now,
        };
        let next = lines.iter_mut().map(due).enumerate().min_by_key(|(_, at)| *at);
        let (n, at) = next.unwrap();
        if at >= end {
            break;
        }
        clock.advance_to(at);
        let (session, exchange) = &mut lines[n];
        let pass_on = |entry: JournalEntry| {
            let passed = arbiter.feed(n as u8, &entry);
            all_down.extend(passed.all_down.then_some(entry.ts_recv()));
            records.extend(passed.records);
            Ok::<_, Infallible>(())
        };
        let Ok(()) = step_once(session, &clock, exchange, pass_on, &Hooks::alone(&|| false));
    }
    let sent: Vec<Sent> = lines.into_iter().map(|(_, exchange)| exchange.into_sent()).collect();
    let quotes = (0..market.quotes.len()).map(|i| sent.iter().filter_map(|s| s.quotes[i]).min()).collect();
    Passed { records, all_down, lines: arbiter.lines(), quotes }
}

/// The rows of one kind without what depends on the connection, in the order of the exchange.
fn rows(records: &[Record], channel: Channel) -> Vec<(Symbol, u64, Record)> {
    let of = |record: &Record| {
        let mut record = record.clone();
        *record.flags_mut() = Flags::NONE;
        let (symbol, id) = match &mut record {
            Record::Trade(trade) => {
                trade.ts_recv = TsNs(0);
                (trade.symbol.clone(), trade.trade_id)
            }
            Record::Quote(quote) => {
                quote.ts_recv = TsNs(0);
                (quote.symbol.clone(), quote.update_id)
            }
            other => panic!("not subscribed: {other:?}"),
        };
        (record.stream().channel == channel).then_some((symbol, id, record))
    };
    let mut rows: Vec<_> = records.iter().filter_map(of).collect();
    rows.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    rows
}

fn assert_no_quote_goes_back(market: &Market, records: &[Record]) {
    for symbol in market.ticks.keys() {
        let ids = records.iter().filter_map(|r| match r {
            Record::Quote(quote) if quote.symbol == *symbol => Some(quote.update_id),
            _ => None,
        });
        let ids: Vec<u64> = ids.collect();
        assert!(ids.len() > 1_000 && ids.is_sorted_by(|a, b| a < b), "{symbol}");
    }
}

/// Each line is cut, silent and sends trades again while the other one works.
fn in_turn() -> Vec<Vec<Fault>> {
    vec![
        vec![
            Fault::Outage { from: minutes(1), to: minutes(2) },
            Fault::Resend { after: minutes(1), count: 50 },
            Fault::Freeze { from: minutes(7), to: minutes(8) },
        ],
        vec![
            Fault::Freeze { from: minutes(3), to: minutes(4) },
            Fault::Outage { from: minutes(5), to: minutes(6) },
            Fault::Resend { after: minutes(5), count: 50 },
        ],
    ]
}

/// Both connections are equally fast, so the first message after a reconnect overtakes nothing.
#[test]
fn faults_on_one_line_at_a_time_change_nothing() {
    for venue in Venue::ALL {
        let market = market(venue);
        let clean = receive(&market, vec![vec![]], None);
        assert_eq!(clean.records.len(), market.trades.len() + market.quotes.len(), "{venue}");
        let got = receive(&market, in_turn(), None);
        for channel in [Channel::Trades, Channel::Quotes] {
            assert!(rows(&got.records, channel) == rows(&clean.records, channel), "{venue} {channel:?}");
        }
        assert_no_quote_goes_back(&market, &got.records);
    }
}

/// Each new connection has a delay of its own. When the faster one is back, its first quotes overtake the last ones
/// on the slower one.
#[test]
fn a_slower_line_brings_missing_trades_but_no_old_quotes() {
    for venue in Venue::ALL {
        let market = market(venue);
        let clean = receive(&market, vec![vec![]], None);
        let mut overtaken = 0;
        for seed in 1..=5 {
            let got = receive(&market, in_turn(), Some(seed));
            assert!(rows(&got.records, Channel::Trades) == rows(&clean.records, Channel::Trades), "{venue}");
            assert_no_quote_goes_back(&market, &got.records);
            overtaken += overtaken_quotes(&market, &got);
        }
        assert!(overtaken > 0, "{venue}: the delays must make a difference");
    }
}

/// How many quotes were not passed on. When each of them arrived, a newer one had been passed on already.
fn overtaken_quotes(market: &Market, got: &Passed) -> usize {
    let passed = rows(&got.records, Channel::Quotes);
    let id = |row: &(Symbol, u64, Record)| (row.0.clone(), row.1);
    let was_passed =
        |q: &TruthQuote| passed.binary_search_by_key(&(q.symbol.clone(), q.update_id), id).is_ok();
    let dropped = market.quotes.iter().zip(&got.quotes).filter(|(quote, _)| !was_passed(quote));
    let check = |(quote, arrived): (&TruthQuote, &Option<TsNs>)| {
        let is_newer = |r: &&Record| matches!(r, Record::Quote(q) if q.symbol == quote.symbol && q.update_id > quote.update_id);
        let newer = got.records.iter().find(is_newer).unwrap();
        assert!(newer.ts_recv() <= arrived.unwrap(), "{quote:?} was new when it arrived at {arrived:?}");
    };
    dropped.map(check).count()
}

#[test]
fn every_row_is_counted_for_the_line_that_was_first() {
    for venue in Venue::ALL {
        let got = receive(&market(venue), in_turn(), Some(1));
        let [a, b] = got.lines;
        assert_eq!(a.first + b.first, got.records.len() as u64, "{venue}");
        for line in [a, b] {
            assert!(line.first > line.alone && line.alone > 0 && line.second > 0, "{venue}: {line:?}");
            // One outage, and one silence that the collector ended.
            assert_eq!(line.breaks, 2, "{venue}");
        }
        assert_eq!(got.all_down, [], "{venue}");
    }
}

#[test]
fn one_line_goes_on_alone_while_the_other_one_is_cut() {
    for venue in Venue::ALL {
        let market = market(venue);
        let got =
            receive(&market, vec![vec![Fault::Outage { from: minutes(4), to: minutes(6) }], vec![]], None);
        let [a, b] = got.lines;
        assert_eq!((a.breaks, a.alone, b.breaks, got.all_down), (1, 0, 0, vec![]), "{venue}");
        let trades = market.trades.iter().map(|t| t.arrives);
        let during = trades.chain(market.quotes.iter().map(|q| q.arrives));
        let during = during.filter(|at| (minutes(4)..minutes(6)).contains(at)).count() as u64;
        assert!(b.alone >= during && during > 1_000, "{venue}: {} of {during}", b.alone);

        // A line that was never up is not one that was lost.
        let never = Fault::Outage { from: start(), to: minutes(LENGTH_MIN + 1) };
        let got = receive(&market, vec![vec![never], vec![]], None);
        assert_eq!((got.lines[0], got.lines[1].alone), (LineCount::default(), 0), "{venue}");
    }
}

#[test]
fn the_loss_of_both_lines_is_told_once() {
    for venue in Venue::ALL {
        let faults = vec![
            vec![Fault::Outage { from: minutes(4), to: minutes(7) }],
            vec![Fault::Outage { from: minutes(5), to: minutes(6) }],
        ];
        let got = receive(&market(venue), faults, Some(1));
        assert_eq!(got.all_down, [minutes(5)], "{venue}");
        assert_eq!(got.lines.map(|line| line.breaks), [1, 1], "{venue}");
    }
}
