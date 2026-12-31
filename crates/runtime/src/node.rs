//! Runs the core in real time. One thread takes inputs from one channel, feeds the core and
//! carries out the effects.
//!
//! Market data threads and exchange adapters send to the same channel. Feeding the inputs again in the order
//! received gives the same result.

use crate::latency::Meter;
use crate::{Core, Effect, Input, InputLog, LatencyLog, Recorded};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::Duration;
use tp_execution::{LogError, LogLine, OrderLog, VenueRequest};
use tp_schema::{TsNs, Venue};

/// The way out to an exchange. Responses come back on the same channel as [`Input::Venue`].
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
}

impl Node {
    /// Creates a node. `clock` tells the time, and `alert` receives alerts for the operator.
    pub fn new(
        core: Core,
        wires: BTreeMap<Venue, Wires>,
        clock: Box<dyn Fn() -> TsNs>,
        alert: AlertSink,
    ) -> Node {
        Node { core, wires, clock, alert, inputs: None, meter: None }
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

    /// Runs until `until`. Only an error stops it earlier.
    pub fn run(&mut self, inbox: &Receiver<Input>, until: TsNs) -> Result<(), NodeError> {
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
            match inbox.recv_timeout(wait) {
                Ok(input) => self.turn(input)?,
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return Err(NodeError::InputsGone),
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
            self.inputs = None;
            self.complain(now, "inputs can no longer be recorded");
        }
        if let Some(meter) = &mut self.meter {
            meter.taken(now, &input);
        }
        for effect in self.core.handle(now, input) {
            match effect {
                Effect::Log(venue, line) => {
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
        if self.meter.as_ref().is_some_and(|meter| meter.is_broken) {
            self.meter = None;
            self.complain(now, "delays can no longer be recorded");
        }
        Ok(())
    }

    /// Alerts about something that is not a reason to stop trading.
    fn complain(&mut self, now: TsNs, what: &str) {
        if let Some(venue) = self.wires.keys().next() {
            (self.alert)(now, *venue, what);
        }
    }
}
