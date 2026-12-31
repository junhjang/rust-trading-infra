//! Records when market data, orders and answers passed each point, so that `tp latency` can show where the time goes.

use crate::Input;
use crate::lines::{self, Lines};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use tp_execution::{LogLine, VenueEvent, VenueRequest};
use tp_schema::{Channel, OrderId, OrderStatus, StreamKey, TsNs, Venue, time};
use tp_telemetry::Delays;

/// One line of the file of delays.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LatencyLine {
    /// The market data that the core took within one minute.
    Feed {
        venue: Venue,
        channel: Channel,
        minute: TsNs,
        /// From the exchange to this machine.
        feed: Delays,
        /// From there until the core took it.
        wait: Delays,
    },
    Request(RequestTimes),
    /// `ts_event` is the time of the exchange, and `ts_taken` when the core took the news of the fill.
    Fill {
        venue: Venue,
        id: OrderId,
        ts_event: TsNs,
        ts_taken: TsNs,
    },
}

/// The times of one request, in the order in which they pass. `ts_venue` and the `ts_event` of the cause are times of
/// the exchange. All others are from the clock of this machine.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestTimes {
    pub venue: Venue,
    pub id: OrderId,
    pub request: RequestKind,
    /// `None` if a timer, news of an order or the operator led to the request.
    pub cause: Option<Cause>,
    /// When the core took the input that led to the request.
    pub ts_taken: TsNs,
    /// When the request was handed to the gateway, for the first time if more than once.
    pub ts_sent: TsNs,
    pub sends: u32,
    /// When the exchange handled the request. `None` if its answer does not tell, or if `is_from_lookup`.
    pub ts_venue: Option<TsNs>,
    /// When the core took the answer.
    pub ts_answered: Option<TsNs>,
    /// `None` if there was no answer until the end.
    pub answer: Option<Answer>,
    /// The answer itself was lost or late, and the engine queried the order.
    pub is_from_lookup: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestKind {
    Place,
    Cancel,
}

/// The market data on which a strategy decided.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cause {
    pub stream: StreamKey,
    pub ts_event: Option<TsNs>,
    pub ts_recv: TsNs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Answer {
    Done,
    Refused,
    /// The request expired before it reached the exchange.
    NotPlaced,
}

/// Appends to a file with one JSON object per line, on a thread of its own.
pub struct LatencyLog(Lines<LatencyLine>);

impl LatencyLog {
    /// Opens the file, and cuts off a last line that a crash left half written.
    pub fn open(path: &Path) -> io::Result<LatencyLog> {
        Lines::open(path, |_| false, None).map(LatencyLog)
    }
}

/// Reads a file of delays. Leaves out a last line that was cut off by a crash.
pub fn read_latency(path: &Path) -> io::Result<Vec<LatencyLine>> {
    lines::read(path).map(|(lines, _)| lines)
}

/// Watches what the node does, and writes the times down.
pub(crate) struct Meter {
    log: LatencyLog,
    /// The start of the minute that `feeds` are from.
    minute: TsNs,
    /// Of each channel: from the exchange to this machine, and from there to the core.
    feeds: BTreeMap<(Venue, Channel), [Delays; 2]>,
    ts_taken: TsNs,
    cause: Option<Cause>,
    waiting: BTreeMap<(Venue, OrderId, RequestKind), RequestTimes>,
    pub(crate) is_broken: bool,
}

impl Meter {
    pub(crate) fn new(log: LatencyLog) -> Meter {
        Meter {
            log,
            minute: TsNs(0),
            feeds: BTreeMap::new(),
            ts_taken: TsNs(0),
            cause: None,
            waiting: BTreeMap::new(),
            is_broken: false,
        }
    }

    /// The core is about to handle this input.
    pub(crate) fn taken(&mut self, now: TsNs, input: &Input) {
        let minute = TsNs(now.0 - now.0.rem_euclid(time::NS_PER_MINUTE));
        if minute != self.minute {
            self.write_feeds();
            self.minute = minute;
        }
        (self.ts_taken, self.cause) = (now, None);
        match input {
            Input::Market(record) => {
                let (stream, ts_event, ts_recv) = (record.stream(), record.ts_event(), record.ts_recv());
                let [feed, wait] = self.feeds.entry((stream.venue, stream.channel)).or_default();
                feed.record(ts_event, ts_recv);
                wait.record(ts_recv, now);
                self.cause = Some(Cause { stream, ts_event, ts_recv });
            }
            Input::Venue(venue, event) => self.heard(*venue, event),
            Input::Time | Input::Operator(..) => {}
        }
    }

    pub(crate) fn sent(&mut self, now: TsNs, venue: Venue, request: &VenueRequest) {
        let (id, request) = match request {
            VenueRequest::Place { order, .. } => (order.id, RequestKind::Place),
            VenueRequest::Cancel { id } => (*id, RequestKind::Cancel),
            VenueRequest::Lookup { id } => {
                for request in [RequestKind::Place, RequestKind::Cancel] {
                    if let Some(times) = self.waiting.get_mut(&(venue, *id, request)) {
                        times.is_from_lookup = true;
                    }
                }
                return;
            }
            VenueRequest::Snapshot { .. } | VenueRequest::ExtendDeadMan { .. } => return,
        };
        let times = self.waiting.entry((venue, id, request)).or_insert_with(|| RequestTimes {
            venue,
            id,
            request,
            cause: self.cause.clone(),
            ts_taken: self.ts_taken,
            ts_sent: now,
            sends: 0,
            ts_venue: None,
            ts_answered: None,
            answer: None,
            is_from_lookup: false,
        });
        times.sends += 1;
    }

    /// The first message that shows what became of a request is its answer.
    fn heard(&mut self, venue: Venue, event: &VenueEvent) {
        let (place, cancel) = (RequestKind::Place, RequestKind::Cancel);
        match event {
            VenueEvent::Placed { id, ts_event } => {
                self.answered(venue, *id, place, Answer::Done, *ts_event);
            }
            VenueEvent::Refused { id, .. } => self.answered(venue, *id, place, Answer::Refused, None),
            VenueEvent::CancelRefused { id } => self.answered(venue, *id, cancel, Answer::Refused, None),
            VenueEvent::Fill(fill) => {
                self.answered(venue, fill.id, place, Answer::Done, Some(fill.ts_event));
            }
            VenueEvent::Found(report) | VenueEvent::Report(report) => {
                let is_refused = report.status == OrderStatus::Rejected;
                let answer = if is_refused { Answer::Refused } else { Answer::Done };
                self.answered(venue, report.id, place, answer, Some(report.ts_event));
                // An order that was filled before the cancel arrived ends too, but not because of it.
                if matches!(report.status, OrderStatus::Canceled | OrderStatus::Expired) {
                    self.answered(venue, report.id, cancel, Answer::Done, Some(report.ts_event));
                }
            }
            _ => {}
        }
    }

    /// The engine wrote this line to its journal. It writes each fill once, even if the exchange tells it twice.
    pub(crate) fn logged(&mut self, venue: Venue, line: &LogLine) {
        match line {
            LogLine::Filled { ts, fill, outside: false } => {
                self.write(LatencyLine::Fill { venue, id: fill.id, ts_event: fill.ts_event, ts_taken: *ts });
            }
            LogLine::Closed { id, status: OrderStatus::NotPlaced, .. } => {
                self.answered(venue, *id, RequestKind::Place, Answer::NotPlaced, None);
                self.answered(venue, *id, RequestKind::Cancel, Answer::NotPlaced, None);
            }
            _ => {}
        }
    }

    fn answered(
        &mut self,
        venue: Venue,
        id: OrderId,
        request: RequestKind,
        answer: Answer,
        ts_venue: Option<TsNs>,
    ) {
        let Some(mut times) = self.waiting.remove(&(venue, id, request)) else { return };
        times.answer = Some(answer);
        times.ts_answered = Some(self.ts_taken);
        // The answer to a query tells the state of the order at the time of the query.
        times.ts_venue = ts_venue.filter(|_| !times.is_from_lookup);
        self.write(LatencyLine::Request(times));
    }

    fn write_feeds(&mut self) {
        for ((venue, channel), [feed, wait]) in std::mem::take(&mut self.feeds) {
            self.write(LatencyLine::Feed { venue, channel, minute: self.minute, feed, wait });
        }
    }

    fn write(&mut self, line: LatencyLine) {
        self.is_broken |= !self.log.0.push(line);
    }
}

impl Drop for Meter {
    fn drop(&mut self) {
        self.write_feeds();
        for times in std::mem::take(&mut self.waiting).into_values() {
            self.write(LatencyLine::Request(times));
        }
    }
}
