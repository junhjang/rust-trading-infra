//! Runs the core in real time. One thread takes inputs from an [`Inbox`], feeds the core and carries out the
//! effects.
//!
//! Exchange adapters send events, which are taken first. Each market data thread has a feed of its own.
//!
//! Whatever order the inbox hands inputs over in, [`Node::turn`] is the only way into the core, and it writes
//! [`Recorded::Turn`] before it calls [`Core::handle`] with the same time and the same input. So the file of recorded
//! inputs is the order of handling, not the order of arrival, and feeding it again gives the same result.

use crate::latency::Meter;
use crate::{Core, Effect, Inbox, Input, InputLog, LatencyLog, Next, Recorded};
use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::time::Duration;
use tp_execution::{LogError, LogLine, OrderLog, VenueRequest};
use tp_schema::{TsNs, Venue};

/// The way out to an exchange. Responses come back through an [`EventSender`](crate::EventSender) as
/// [`Input::Venue`].
///
/// No implementation for a real exchange is included. The one for paper trading is in `tp-backtest`.
pub trait Gateway {
    /// Must not block. If sending fails, just return. The engine queries orders that got no response.
    fn send(&mut self, request: VenueRequest);
}

/// Why [`Node::run`] stopped.
#[derive(Debug)]
pub enum NodeError {
    /// The journal could not be written. The node stops, and reconciles with the exchange after a restart.
    Log(LogError),
    /// Everything that sent inputs is gone.
    InputsGone,
}

impl fmt::Display for NodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NodeError::Log(e) => write!(f, "{e}"),
            NodeError::InputsGone => f.write_str("everything that sent inputs has stopped"),
        }
    }
}

impl std::error::Error for NodeError {}

impl From<LogError> for NodeError {
    fn from(error: LogError) -> Self {
        NodeError::Log(error)
    }
}

/// Where the node writes the order journal of an account. [`OrderLog`] is the one to use.
pub trait Journal {
    /// Writes a line. An error stops the node. When it returns, the line must be in the file, so a crash of the
    /// process loses nothing. It does not have to be on disk.
    fn append(&mut self, line: &LogLine) -> Result<(), LogError>;
}

impl Journal for OrderLog {
    fn append(&mut self, line: &LogLine) -> Result<(), LogError> {
        OrderLog::append(self, line)
    }
}

/// The two points where an account touches the outside.
pub struct Wires {
    pub log: Box<dyn Journal>,
    pub gateway: Box<dyn Gateway>,
}

/// Receives alerts for the operator.
pub type AlertSink = Box<dyn FnMut(TsNs, Venue, &str)>;

/// A [`Core`] with its journals and exchange connections, run in real time.
pub struct Node {
    core: Core,
    wires: BTreeMap<Venue, Wires>,
    clock: Box<dyn Fn() -> TsNs>,
    alert: AlertSink,
    inputs: Option<InputLog>,
    meter: Option<Meter>,
    /// The first error of a recording that ended early. Trading goes on without it.
    record_error: Option<io::Error>,
}

impl Node {
    /// Creates a node. `clock` tells the time, and `alert` receives alerts for the operator.
    pub fn new(
        core: Core,
        wires: BTreeMap<Venue, Wires>,
        clock: Box<dyn Fn() -> TsNs>,
        alert: AlertSink,
    ) -> Node {
        Node { core, wires, clock, alert, inputs: None, meter: None, record_error: None }
    }

    /// Records every input from now on. [`Recorded::Started`] and the warm-up have to be in the log already.
    pub fn record_to(&mut self, inputs: InputLog) {
        self.inputs = Some(inputs);
    }

    /// Records from now on when market data, requests and answers pass each point.
    pub fn measure_to(&mut self, latency: LatencyLog) {
        self.meter = Some(Meter::new(latency));
    }

    /// The core, for reading its state.
    pub fn core(&self) -> &Core {
        &self.core
    }

    /// Closes the files of recorded inputs and delays, and returns the first error of writing them, also if the
    /// recording ended long ago. A node that is dropped does not return it.
    pub fn finish(self) -> io::Result<()> {
        let earlier = self.record_error.map_or(Ok(()), Err);
        let inputs = self.inputs.map_or(Ok(()), InputLog::finish);
        let delays = self.meter.map_or(Ok(()), Meter::finish);
        earlier.and(inputs).and(delays)
    }

    /// Runs until `until`. Only an error stops it earlier. Due timers go first, then events, then market data.
    pub fn run(&mut self, inbox: &mut Inbox<Input>, until: TsNs) -> Result<(), NodeError> {
        loop {
            let now = (self.clock)();
            if now >= until {
                return Ok(());
            }
            // Timers go before waiting messages. Otherwise busy market data would delay them.
            if self.core.next_deadline().is_some_and(|at| at <= now) {
                self.turn(Input::Time)?;
            }
            let wake = self.core.next_deadline().map_or(until, |at| at.min(until));
            let wait = Duration::from_nanos(wake.since(now).max(0) as u64);
            match inbox.next(wait) {
                Next::Item(input) => self.turn(input)?,
                Next::TimedOut => {}
                Next::Closed => return Err(NodeError::InputsGone),
            }
        }
    }

    /// Feeds one input and carries out what comes out: journal lines first, then requests. A request goes out after
    /// the lines before it were written to the file, but without waiting for the disk.
    pub fn turn(&mut self, input: Input) -> Result<(), NodeError> {
        let now = (self.clock)();
        if let Some(log) = &self.inputs
            && !log.push(Recorded::Turn { now, input: input.clone() })
        {
            let ended = self.inputs.take().map_or(Ok(()), InputLog::finish);
            self.recording_ended(now, "inputs", ended);
        }
        if let Some(meter) = &mut self.meter {
            meter.taken(now, &input);
        }
        let mut is_reconciled = false;
        for effect in self.core.handle(now, input) {
            match effect {
                Effect::Log(venue, line) => {
                    is_reconciled |= matches!(line, LogLine::Reconciled { .. });
                    if let Some(wires) = self.wires.get_mut(&venue) {
                        wires.log.append(&line)?;
                    }
                    if let Some(meter) = &mut self.meter {
                        meter.logged(venue, &line);
                    }
                }
                Effect::Send(venue, request) => {
                    if let Some(wires) = self.wires.get_mut(&venue) {
                        if let Some(meter) = &mut self.meter {
                            meter.sent((self.clock)(), venue, &request);
                        }
                        wires.gateway.send(request);
                    }
                }
                Effect::Alert(venue, what) => (self.alert)(now, venue, &what),
            }
        }
        if is_reconciled {
            self.core.settle();
        }
        if self.meter.as_ref().is_some_and(|meter| meter.is_broken) {
            let ended = self.meter.take().map_or(Ok(()), Meter::finish);
            self.recording_ended(now, "delays", ended);
        }
        Ok(())
    }

    /// Alerts, because this is not a reason to stop trading, and keeps the error for [`Node::finish`].
    fn recording_ended(&mut self, now: TsNs, what: &str, ended: io::Result<()>) {
        let error =
            ended.err().unwrap_or_else(|| io::Error::other("the thread that writes the file is gone"));
        if let Some(venue) = self.wires.keys().next() {
            (self.alert)(now, *venue, &format!("{what} can no longer be recorded: {error}"));
        }
        self.record_error.get_or_insert(error);
    }
}
