use crate::ports::{Clock, Received, Transport};
use crate::session::{Session, Step};
use tp_schema::JournalEntry;

/// What the outside tells a connection. Asked before every step.
#[derive(Clone, Copy)]
pub struct Hooks<'a> {
    /// Stop receiving.
    pub stop: &'a dyn Fn() -> bool,
    /// Another connection has been receiving the same streams for a moment. Only then is this one renewed.
    pub peer_up: &'a dyn Fn() -> bool,
    /// Close this connection and make a new one. True once per request. Does nothing if there is no connection.
    pub kicked: &'a dyn Fn() -> bool,
}

impl<'a> Hooks<'a> {
    /// For the only connection of its streams. It is never renewed.
    pub fn alone(stop: &'a dyn Fn() -> bool) -> Self {
        Hooks { stop, peer_up: &|| false, kicked: &|| false }
    }
}

/// Runs what [`Session`] asks for and feeds back what happened, until `stop` returns true.
///
/// `record` stores one journal entry. If it fails, receiving stops and the error is returned.
pub fn run<E>(
    session: &mut Session,
    clock: &dyn Clock,
    transport: &mut dyn Transport,
    mut record: impl FnMut(JournalEntry) -> Result<(), E>,
    hooks: &Hooks,
) -> Result<(), E> {
    record(session.started(clock.now()))?;
    while !(hooks.stop)() {
        step_once(session, clock, transport, &mut record, hooks)?;
    }
    Ok(())
}

/// One step of [`run`], for a caller that drives several sessions in one thread. It records
/// [`Session::started`] first, and looks at `stop` itself.
pub fn step_once<E>(
    session: &mut Session,
    clock: &dyn Clock,
    transport: &mut dyn Transport,
    mut record: impl FnMut(JournalEntry) -> Result<(), E>,
    hooks: &Hooks,
) -> Result<(), E> {
    if (hooks.kicked)() && session.is_open() {
        transport.close();
        return record(session.lost(clock.now(), "asked to reconnect".into()));
    }
    match session.step(clock.now(), (hooks.peer_up)()) {
        Step::Sleep { until } => clock.sleep_until(until),
        Step::Connect => match transport.connect() {
            Ok(()) => {
                let (entry, messages) = session.opened(clock.now());
                record(entry)?;
                let sent: Result<(), String> = messages.iter().try_for_each(|m| transport.send(m));
                if let Err(reason) = sent {
                    transport.close();
                    record(session.lost(clock.now(), format!("cannot send the subscription: {reason}")))?;
                }
            }
            Err(reason) => record(session.lost(clock.now(), format!("cannot connect: {reason}")))?,
        },
        Step::Receive { deadline } => match transport.receive(deadline) {
            Received::Message(payload) => record(session.received(clock.now(), payload))?,
            Received::Alive => record(session.alive(clock.now()))?,
            Received::Nothing => {}
            Received::Closed(reason) => record(session.lost(clock.now(), reason))?,
        },
        Step::Ping(text) => {
            session.pinged();
            let sent = match text {
                Some(text) => transport.send(text),
                None => transport.ping(),
            };
            if let Err(reason) = sent {
                transport.close();
                record(session.lost(clock.now(), format!("cannot send a ping: {reason}")))?;
            }
        }
        Step::Close => {
            transport.close();
            record(session.lost(clock.now(), "closed after a long silence".into()))?;
        }
        Step::Renew => {
            transport.close();
            record(session.renewed(clock.now()))?;
        }
    }
    Ok(())
}
