//! `tp latency`: shows where the time goes between market data, an order and the answer to it.

use crate::{paper, table};
use std::collections::BTreeMap;
use std::path::Path;
use tp_runtime::{LatencyLine, RequestKind, RequestTimes, read_latency};
use tp_schema::{Channel, Venue};
use tp_telemetry::{Delays, LatencySummary};

pub const FILE: &str = "latency.jsonl";
/// With fewer values, the p99 is just the maximum. It is not shown, and two runs are not compared.
const ENOUGH: u64 = 100;

/// The way from the exchange and back, cut where one clock or one part of the program hands over to the next.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Stage {
    Feed(Channel),
    Wait,
    Core,
    Order(RequestKind),
    Ack(RequestKind),
    RoundTrip(RequestKind),
    Fill,
}

impl Stage {
    /// Whether this program took the time, and not the network or the exchange.
    fn is_own(self) -> bool {
        matches!(self, Stage::Wait | Stage::Core)
    }

    /// Its name, where it begins and where it ends.
    fn labels(self) -> [String; 3] {
        let named = |request, stage: &str| match request {
            RequestKind::Place => stage.to_string(),
            RequestKind::Cancel => format!("cancel {stage}"),
        };
        let (name, from, to) = match self {
            Stage::Feed(channel) => (format!("feed {}", channel.as_str()), "exchange", "received"),
            Stage::Wait => ("wait".into(), "received", "taken by the core"),
            Stage::Core => ("core".into(), "taken by the core", "request sent"),
            Stage::Order(request) => (named(request, "order"), "request sent", "handled by the exchange"),
            Stage::Ack(request) => (named(request, "ack"), "handled by the exchange", "answer taken"),
            Stage::RoundTrip(request) => (named(request, "round trip"), "request sent", "answer taken"),
            Stage::Fill => ("fill".into(), "filled at the exchange", "fill taken"),
        };
        [name, from.into(), to.into()]
    }
}

/// The delays of a run at one exchange.
#[derive(Default)]
struct Measured {
    stages: BTreeMap<Stage, Delays>,
    /// Why the exchange time of a request is not known, and how often.
    unknown: BTreeMap<&'static str, u64>,
}

impl Measured {
    fn at(&mut self, stage: Stage) -> &mut Delays {
        self.stages.entry(stage).or_default()
    }

    fn add(&mut self, times: &RequestTimes) {
        let RequestTimes { request, ts_taken, ts_sent, ts_venue, ts_answered, .. } = times;
        self.at(Stage::Core).record(*ts_taken, *ts_sent);
        self.at(Stage::Order(*request)).record(*ts_sent, *ts_venue);
        self.at(Stage::Ack(*request)).record(*ts_venue, *ts_answered);
        self.at(Stage::RoundTrip(*request)).record(*ts_sent, *ts_answered);
        let why = match times {
            RequestTimes { ts_venue: Some(_), .. } => return,
            RequestTimes { ts_answered: None, .. } => "without an answer",
            RequestTimes { is_from_lookup: true, .. } => {
                "known only from a query, because the answer was lost"
            }
            _ => "whose answer has no exchange time",
        };
        *self.unknown.entry(why).or_default() += 1;
    }
}

fn load(out: &Path) -> Result<BTreeMap<Venue, Measured>, String> {
    let path = out.join(FILE);
    let lines = read_latency(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut venues: BTreeMap<Venue, Measured> = BTreeMap::new();
    for line in &lines {
        match line {
            LatencyLine::Feed { venue, channel, feed, wait, .. } => {
                let measured = venues.entry(*venue).or_default();
                measured.at(Stage::Feed(*channel)).merge(feed);
                measured.at(Stage::Wait).merge(wait);
            }
            LatencyLine::Request(times) => venues.entry(times.venue).or_default().add(times),
            LatencyLine::Fill { venue, ts_event, ts_taken, .. } => {
                venues.entry(*venue).or_default().at(Stage::Fill).record(*ts_event, *ts_taken);
            }
        }
    }
    Ok(venues)
}

/// Shows the delays of a run. With `against`, compares them with those of an earlier one, and returns false if the
/// p99 of one is at least `slow_ratio` times as long.
pub fn run(out: &Path, against: Option<&Path>, slow_ratio: f64) -> Result<bool, String> {
    let venues = load(out)?;
    if venues.is_empty() {
        say!("{} has no delays yet", out.join(FILE).display());
        return Ok(false);
    }
    let is_paper = paper::is_run(out);
    let outside = match is_paper {
        true => {
            format!("Network and simulated exchange, which is set to answer after {} ms:", paper::ANSWER_MS)
        }
        false => "Network and exchange:".into(),
    };
    for (venue, measured) in &venues {
        say!("{venue}{}\n\nThis program:", if is_paper { ", paper trading" } else { "" });
        show(measured, Stage::is_own);
        say!("\n{outside}");
        show(measured, |stage| !stage.is_own());
        explain(measured);
        say!("");
    }
    let Some(before) = against else { return Ok(true) };
    say!("\nCompared with {}:", before.display());
    let earlier = load(before)?;
    let nothing = Measured::default();
    let mut is_fine = true;
    for (venue, measured) in &venues {
        say!("{venue}");
        let (rows, too_few) = compare(earlier.get(venue).unwrap_or(&nothing), measured, slow_ratio);
        is_fine &= !rows.iter().any(|(_, is_slower)| *is_slower);
        let rows: Vec<_> = rows.into_iter().map(|(row, _)| row).collect();
        table::print(&rows, [true, false, false, true]);
        if !too_few.is_empty() {
            say!("Not compared, with fewer than {ENOUGH} values: {}", too_few.join(", "));
        }
    }
    Ok(is_fine)
}

fn show(measured: &Measured, is_shown: impl Fn(Stage) -> bool) {
    let names = ["delay", "from", "to", "n", "p50", "p99", "p99.9", "max"].map(String::from);
    let shown = measured.stages.iter().filter(|(stage, _)| is_shown(**stage));
    let rows = shown.map(|(stage, delays)| {
        let [name, from, to] = stage.labels();
        let LatencySummary { count, p50_ns, p99_ns, p999_ns, max_ns, .. } = delays.summary();
        let max_ns = p50_ns.map(|_| max_ns);
        // The same for the p99.9.
        let (p99_ns, p999_ns) = (p99_ns.filter(|_| count >= ENOUGH), p999_ns.filter(|_| count >= 1_000));
        let [p50, p99, p999, max] = [p50_ns, p99_ns, p999_ns, max_ns].map(cell);
        [name, from, to, table::count(count), p50, p99, p999, max]
    });
    let rows: Vec<_> = std::iter::once(names).chain(rows).collect();
    table::print(&rows, [true, true, true, false, false, false, false, false]);
}

/// Which delays are missing or wrong, and the settings of a backtest with the others.
fn explain(measured: &Measured) {
    for (why, n) in &measured.unknown {
        say!("Requests {why}: {}", table::count(*n));
    }
    for (stage, delays) in &measured.stages {
        let negative = delays.summary().negative;
        if negative > 0 {
            let [name, ..] = stage.labels();
            say!("{} values of {name} are negative: the two clocks differ", table::count(negative));
        }
    }
    let median = |stage| measured.stages.get(&stage).and_then(|d| d.summary().p50_ns);
    let place = RequestKind::Place;
    if let (Some(order), Some(ack)) = (median(Stage::Order(place)), median(Stage::Ack(place))) {
        let [order, ack] = [order, ack].map(|ns| ns.div_ceil(1_000_000));
        say!("The medians for `tp backtest`: latency_ms = {{ order = {order}, ack = {ack} }}");
    }
}

fn cell(ns: Option<u64>) -> String {
    ns.map_or("-".into(), table::delay)
}

type Row = ([String; 4], bool);

/// A row for each delay of both runs, and whether it is slower now. Then the delays with too few values.
fn compare(before: &Measured, now: &Measured, slow_ratio: f64) -> (Vec<Row>, Vec<String>) {
    let names = ["delay", "p99 before", "p99 now", "change"].map(String::from);
    let (mut rows, mut too_few) = (vec![(names, false)], Vec::new());
    for (stage, delays) in &now.stages {
        let was = before.stages.get(stage).map(Delays::summary).unwrap_or_default();
        let is = delays.summary();
        let [name, ..] = stage.labels();
        match (was.p99_ns, is.p99_ns) {
            (Some(was_ns), Some(is_ns)) if was.count.min(is.count) >= ENOUGH => {
                let ratio = is_ns as f64 / was_ns.max(1) as f64;
                let is_slower = ratio >= slow_ratio;
                let change = format!("x {ratio:.2}{}", if is_slower { ", slower" } else { "" });
                rows.push(([name, cell(was.p99_ns), cell(is.p99_ns), change], is_slower));
            }
            _ => too_few.push(name),
        }
    }
    (rows, too_few)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use tp_runtime::Answer;
    use tp_schema::{OrderId, TsNs};

    fn us(n: i64) -> TsNs {
        TsNs(1_800_000_000_000_000_000 + n * 1_000)
    }

    /// Took 30 us, reached the exchange after 4 ms, and the answer took 3 ms.
    fn request() -> RequestTimes {
        RequestTimes {
            venue: Venue::Okx,
            id: OrderId(1),
            request: RequestKind::Place,
            cause: None,
            ts_taken: us(20),
            ts_sent: us(50),
            sends: 1,
            ts_venue: Some(us(4_050)),
            ts_answered: Some(us(7_050)),
            answer: Some(Answer::Done),
            is_from_lookup: false,
        }
    }

    fn measured(all: &[RequestTimes]) -> Measured {
        let mut measured = Measured::default();
        all.iter().for_each(|times| measured.add(times));
        measured
    }

    #[test]
    fn a_request_is_cut_into_stages_that_add_up() {
        let measured = measured(&[request()]);
        let max = |stage| measured.stages[&stage].summary().max_ns / 1_000;
        let place = RequestKind::Place;
        let stages = [Stage::Core, Stage::Order(place), Stage::Ack(place), Stage::RoundTrip(place)];
        assert_eq!(stages.map(max), [30, 4_000, 3_000, 7_000]);
        assert!(measured.unknown.is_empty());
    }

    /// The round trip is never split in half to fill in for what is not known.
    #[test]
    fn a_time_that_the_exchange_does_not_give_stays_unknown_and_is_explained() {
        let without = RequestTimes { ts_venue: None, ..request() };
        let queried = RequestTimes { is_from_lookup: true, ..without.clone() };
        let silent = RequestTimes { ts_answered: None, answer: None, ..without.clone() };
        let measured = measured(&[request(), without, queried, silent]);
        let count = |stage| measured.stages[&stage].summary().count;
        let place = RequestKind::Place;
        assert_eq!([Stage::Order(place), Stage::Ack(place), Stage::RoundTrip(place)].map(count), [1, 1, 3]);
        assert_eq!(measured.unknown.values().copied().collect::<Vec<_>>(), [1; 3]);
    }

    #[test]
    fn a_stage_is_slower_only_if_both_runs_have_enough_values() {
        let slow = RequestTimes { ts_sent: us(140), ..request() };
        let run = |times: &RequestTimes, n| measured(&vec![times.clone(); n]);
        let slower = |before: &Measured, now: &Measured, ratio| {
            let rows = compare(before, now, ratio).0.into_iter();
            rows.filter(|(_, is_slower)| *is_slower).map(|([name, ..], _)| name).collect::<Vec<_>>()
        };
        // 30 us have become 120.
        assert_eq!(slower(&run(&request(), 100), &run(&slow, 100), 2.0), ["core"]);
        assert_eq!(slower(&run(&request(), 100), &run(&slow, 100), 5.0), [""; 0]);
        assert_eq!(slower(&run(&request(), 99), &run(&slow, 100), 2.0), [""; 0]);
        assert_eq!(compare(&run(&request(), 99), &run(&slow, 100), 2.0).1.len(), 4);
        assert_eq!(slower(&run(&slow, 100), &run(&request(), 100), 2.0), [""; 0]);
    }
}
