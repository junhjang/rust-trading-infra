use crate::backoff::{Backoff, BackoffConfig};
use tp_normalize::VenueCodec;
use tp_schema::*;

#[derive(Clone, Copy, Debug)]
pub struct SessionConfig {
    /// After this long without anything from the exchange, it is asked for a sign of life.
    pub ping_ns: i64,
    /// A connection without anything from the exchange for this long is considered dead and is closed.
    pub silence_ns: i64,
    /// A connection that answers but brings no data for this long is closed too, in case the exchange has
    /// forgotten the subscription.
    pub no_data_ns: i64,
    /// After a connection has lasted this long, the next failure counts as the first one. It is not renewed
    /// earlier either.
    pub stable_ns: i64,
    pub backoff: BackoffConfig,
    pub renew: Option<Renew>,
    /// Two connections for the same streams can have the same reason to reconnect: the exchange announces a
    /// shutdown, or sends no data. One of them then does so this much later.
    pub stagger_ns: i64,
}

/// Replaces a connection at fixed times, before the exchange closes it for its age: whenever the time since
/// 1970, less the offset, is a multiple of `every_ns`.
#[derive(Clone, Copy, Debug)]
pub struct Renew {
    pub every_ns: i64,
    /// Two connections for the same streams need different offsets.
    pub offset_ns: i64,
}

impl Renew {
    fn next_after(self, ts: TsNs) -> TsNs {
        ts.plus_ns(self.every_ns - (ts.0 - self.offset_ns).rem_euclid(self.every_ns))
    }
}

const NEVER: TsNs = TsNs(i64::MAX);

/// The reason in the journal when a connection was closed only to make a new one.
pub const RENEWED: &str = "renewed before the exchange closes it";

impl Default for SessionConfig {
    fn default() -> Self {
        SessionConfig {
            ping_ns: 5 * time::NS_PER_S,
            silence_ns: 10 * time::NS_PER_S,
            no_data_ns: 10 * time::NS_PER_MINUTE,
            stable_ns: 60 * time::NS_PER_S,
            backoff: BackoffConfig::default(),
            renew: None,
            stagger_ns: 0,
        }
    }
}

/// What to do next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    Sleep {
        until: TsNs,
    },
    Connect,
    Receive {
        deadline: TsNs,
    },
    /// Ask the exchange for a sign of life: this text, or a ping frame.
    Ping(Option<&'static str>),
    /// Close the connection from our side after a long silence.
    Close,
    /// Close the connection while it still works, and make a new one.
    Renew,
}

enum State {
    Waiting { until: TsNs },
    Open { since: TsNs, last_sign: TsNs, last_data: TsNs, renew_at: TsNs, pinged: bool },
}

/// State machine of one connection. Feed it events, and it returns the entries to journal.
pub struct Session {
    codec: &'static dyn VenueCodec,
    streams: Vec<StreamKey>,
    config: SessionConfig,
    backoff: Backoff,
    state: State,
    conn: u32,
    seq: u64,
    last_stamp: TsNs,
}

impl Session {
    pub fn new(codec: &'static dyn VenueCodec, streams: Vec<StreamKey>, config: SessionConfig) -> Self {
        Session {
            codec,
            streams,
            config,
            backoff: Backoff::new(config.backoff),
            state: State::Waiting { until: TsNs(i64::MIN) },
            conn: 0,
            seq: 0,
            last_stamp: TsNs(i64::MIN),
        }
    }

    /// `peer_up` tells whether another connection receives the same streams. Without one, this connection is not
    /// renewed.
    pub fn step(&self, now: TsNs, peer_up: bool) -> Step {
        match self.state {
            State::Waiting { until } if now < until => Step::Sleep { until },
            State::Waiting { .. } => Step::Connect,
            State::Open { last_sign, last_data, renew_at, pinged, .. } => {
                let ping_at = if pinged { NEVER } else { last_sign.plus_ns(self.config.ping_ns) };
                let dead_at = last_sign.plus_ns(self.config.silence_ns);
                let close_at =
                    dead_at.min(last_data.plus_ns(self.config.no_data_ns + self.config.stagger_ns));
                let renew_at = if peer_up { renew_at } else { NEVER };
                if now >= close_at {
                    Step::Close
                } else if now >= renew_at {
                    Step::Renew
                } else if now >= ping_at {
                    Step::Ping(self.codec.heartbeat().map(|(ping, _)| ping))
                } else {
                    Step::Receive { deadline: close_at.min(renew_at).min(ping_at) }
                }
            }
        }
    }

    pub fn is_open(&self) -> bool {
        matches!(self.state, State::Open { .. })
    }

    /// The first entry of a process.
    pub fn started(&mut self, now: TsNs) -> JournalEntry {
        self.signal(now, SignalKind::ProcessStart { streams: self.streams.clone() })
    }

    /// Connected. Returns the entries to journal and the subscribe messages to send.
    pub fn opened(&mut self, now: TsNs) -> (JournalEntry, Vec<String>) {
        self.conn += 1;
        self.seq = 0;
        let stable_at = now.plus_ns(self.config.stable_ns);
        let renew_at = self.config.renew.map_or(NEVER, |renew| renew.next_after(stable_at));
        self.state = State::Open { since: now, last_sign: now, last_data: now, renew_at, pinged: false };
        let conn = self.conn;
        (self.signal(now, SignalKind::Connected { conn }), self.codec.subscribe(&self.streams))
    }

    pub fn received(&mut self, now: TsNs, payload: Vec<u8>) -> JournalEntry {
        if self.codec.heartbeat().is_some_and(|(_, pong)| payload == pong.as_bytes()) {
            return self.alive(now);
        }
        if let State::Open { since, last_sign, last_data, renew_at, pinged } = &mut self.state {
            (*last_sign, *last_data, *pinged) = (now, now, false);
            if self.codec.closing_soon(&payload) {
                let stable_at = since.plus_ns(self.config.stable_ns);
                *renew_at = now.max(stable_at).plus_ns(self.config.stagger_ns).min(*renew_at);
            }
        }
        let origin = Origin::Ws { conn: self.conn, seq: self.seq };
        self.seq += 1;
        JournalEntry::Frame(RawFrame { ts_recv: self.stamp(now), origin, payload })
    }

    /// The exchange sent something that is not data.
    pub fn alive(&mut self, now: TsNs) -> JournalEntry {
        if let State::Open { last_sign, pinged, .. } = &mut self.state {
            (*last_sign, *pinged) = (now, false);
        }
        let conn = self.conn;
        self.signal(now, SignalKind::Alive { conn })
    }

    /// The ping of [`Step::Ping`] was sent.
    pub fn pinged(&mut self) {
        if let State::Open { pinged, .. } = &mut self.state {
            *pinged = true;
        }
    }

    /// The connection was lost or could not be made.
    pub fn lost(&mut self, now: TsNs, reason: String) -> JournalEntry {
        match self.state {
            State::Open { since, .. } if now.since(since) >= self.config.stable_ns => self.backoff.reset(),
            _ => {}
        }
        let wait_ns = self.backoff.next_delay_ns();
        self.disconnected(now, wait_ns, reason)
    }

    /// The connection was closed for [`Step::Renew`]. The next one is made at once.
    pub fn renewed(&mut self, now: TsNs) -> JournalEntry {
        self.backoff.reset();
        self.disconnected(now, 0, RENEWED.into())
    }

    fn disconnected(&mut self, now: TsNs, wait_ns: i64, reason: String) -> JournalEntry {
        self.state = State::Waiting { until: now.plus_ns(wait_ns) };
        let conn = self.conn;
        self.signal(now, SignalKind::Disconnected { conn, reason })
    }

    fn signal(&mut self, now: TsNs, kind: SignalKind) -> JournalEntry {
        JournalEntry::Signal(Signal { ts_recv: self.stamp(now), kind })
    }

    /// A receive time that never goes back. If the system clock does, the previous value is used.
    fn stamp(&mut self, now: TsNs) -> TsNs {
        self.last_stamp = self.last_stamp.max(now);
        self.last_stamp
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tp_normalize::codec_for;

    const S: i64 = time::NS_PER_S;

    fn session() -> Session {
        let config = SessionConfig {
            ping_ns: 5 * S,
            silence_ns: 10 * S,
            no_data_ns: 100 * S,
            stable_ns: 60 * S,
            backoff: BackoffConfig { base_ns: S, cap_ns: 16 * S, seed: 9 },
            ..Default::default()
        };
        let streams = vec![StreamKey::new(Venue::BinanceUsdm, Channel::Trades, "BTCUSDT")];
        Session::new(codec_for(Venue::BinanceUsdm), streams, config)
    }

    fn origin(entry: JournalEntry) -> Origin {
        let JournalEntry::Frame(frame) = entry else { panic!("{entry:?}") };
        frame.origin
    }

    #[test]
    fn subscribes_on_open_and_numbers_messages_per_connection() {
        let mut s = session();
        assert_eq!(s.step(TsNs(0), false), Step::Connect);
        let (entry, messages) = s.opened(TsNs(5));
        assert!(matches!(
            entry,
            JournalEntry::Signal(Signal { kind: SignalKind::Connected { conn: 1 }, .. })
        ));
        assert!(messages[0].contains("btcusdt@aggTrade"));
        for n in 0..3 {
            assert_eq!(origin(s.received(TsNs(10), b"x".to_vec())), Origin::Ws { conn: 1, seq: n });
        }
        s.lost(TsNs(20), "bye".into());
        s.opened(TsNs(30));
        assert_eq!(origin(s.received(TsNs(31), b"x".to_vec())), Origin::Ws { conn: 2, seq: 0 });
    }

    #[test]
    fn a_silent_connection_is_asked_and_then_closed_and_any_message_extends_it() {
        let mut s = session();
        s.opened(TsNs(0));
        assert_eq!(s.step(TsNs(1), false), Step::Receive { deadline: TsNs(5 * S) });
        s.received(TsNs(2 * S), b"x".to_vec());
        assert_eq!(s.step(TsNs(5 * S), false), Step::Receive { deadline: TsNs(7 * S) });
        assert_eq!(s.step(TsNs(7 * S), false), Step::Ping(None));
        s.pinged();
        assert_eq!(s.step(TsNs(8 * S), false), Step::Receive { deadline: TsNs(12 * S) });
        assert_eq!(s.step(TsNs(12 * S), false), Step::Close);
    }

    #[test]
    fn an_answer_to_the_ping_is_enough_until_data_has_been_missing_for_long() {
        let mut s = session();
        s.opened(TsNs(0));
        for n in 1..=19 {
            assert_eq!(s.step(TsNs(n * 5 * S), false), Step::Ping(None));
            s.pinged();
            s.alive(TsNs(n * 5 * S));
        }
        assert_eq!(s.step(TsNs(95 * S), false), Step::Receive { deadline: TsNs(100 * S) });
        assert_eq!(s.step(TsNs(100 * S), false), Step::Close);
    }

    /// OKX wants the word "ping" as a message, and answers with the word "pong".
    #[test]
    fn a_pong_message_is_not_data() {
        let stream = StreamKey::new(Venue::Okx, Channel::Trades, "BTC-USDT-SWAP");
        let mut s = Session::new(codec_for(Venue::Okx), vec![stream], SessionConfig::default());
        s.opened(TsNs(0));
        assert_eq!(s.step(TsNs(5 * S), false), Step::Ping(Some("ping")));
        let alive = Signal { ts_recv: TsNs(6 * S), kind: SignalKind::Alive { conn: 1 } };
        assert_eq!(s.received(TsNs(6 * S), b"pong".to_vec()), JournalEntry::Signal(alive));
        assert_eq!(s.step(TsNs(7 * S), false), Step::Receive { deadline: TsNs(11 * S) });
        assert_eq!(origin(s.received(TsNs(8 * S), b"x".to_vec())), Origin::Ws { conn: 1, seq: 0 });
    }

    /// Repeated drops right after connecting make the delay grow. A long-lived connection resets it.
    #[test]
    fn backoff_resets_only_after_a_stable_connection() {
        let mut s = session();
        let mut now = TsNs(0);
        for _ in 0..10 {
            s.opened(now);
            now = now.plus_ns(S);
            s.lost(now, "flap".into());
            if let Step::Sleep { until } = s.step(now, false) {
                now = until;
            }
        }
        assert_eq!(s.backoff.ceiling_ns(), 16 * S);
        s.opened(now);
        s.lost(now.plus_ns(61 * S), "daily reset".into());
        assert_eq!(s.backoff.ceiling_ns(), 2 * S);
    }

    #[test]
    fn a_clock_stepping_back_does_not_reorder_the_journal() {
        let mut s = session();
        s.opened(TsNs(1_000));
        assert_eq!(s.received(TsNs(900), vec![]).ts_recv(), TsNs(1_000));
        assert_eq!(s.received(TsNs(1_100), vec![]).ts_recv(), TsNs(1_100));
    }

    const HOUR: i64 = 60 * time::NS_PER_MINUTE;

    /// One of two connections for the same streams. Renews every 12 hours, the second one 6 hours after the
    /// first.
    fn line(venue: Venue, second: bool) -> Session {
        let config = SessionConfig {
            renew: Some(Renew { every_ns: 12 * HOUR, offset_ns: if second { 6 * HOUR } else { 0 } }),
            stagger_ns: if second { 20 * S } else { 0 },
            ..Default::default()
        };
        Session::new(codec_for(venue), vec![StreamKey::new(venue, Channel::Trades, "X")], config)
    }

    /// Receives something at this time, and returns whether the connection is to be renewed right after it.
    fn renews(s: &mut Session, now: TsNs, peer_up: bool) -> bool {
        s.received(now, b"{}".to_vec());
        s.step(now, peer_up) == Step::Renew
    }

    #[test]
    fn renewal_is_due_at_the_slot_of_the_line() {
        for (second, slot) in [(false, 24 * HOUR), (true, 18 * HOUR)] {
            let mut s = line(Venue::BinanceUsdm, second);
            s.opened(TsNs(13 * HOUR));
            assert!(!renews(&mut s, TsNs(slot - S), true));
            assert_eq!(s.step(TsNs(slot - S), true), Step::Receive { deadline: TsNs(slot) });
            assert_eq!(s.step(TsNs(slot), true), Step::Renew);
            s.renewed(TsNs(slot));
            assert_eq!(s.step(TsNs(slot), true), Step::Connect, "at once");
            s.opened(TsNs(slot + S));
            assert!(!renews(&mut s, TsNs(slot + 12 * HOUR - 1), true));
            assert!(renews(&mut s, TsNs(slot + 12 * HOUR), true));
        }
        let mut s = line(Venue::BinanceUsdm, false);
        s.opened(TsNs(12 * HOUR - S));
        assert!(!renews(&mut s, TsNs(12 * HOUR), true), "it is new already");
    }

    #[test]
    fn renewal_waits_for_the_other_line() {
        let mut s = line(Venue::BinanceUsdm, false);
        s.opened(TsNs(HOUR));
        assert!(!renews(&mut s, TsNs(12 * HOUR), false));
        assert_eq!(s.step(TsNs(12 * HOUR), false), Step::Receive { deadline: TsNs(12 * HOUR + 5 * S) });
        assert!(renews(&mut s, TsNs(15 * HOUR), true));
    }

    #[test]
    fn of_two_lines_that_are_due_only_one_renews() {
        let mut lines = [false, true].map(|second| line(Venue::BinanceUsdm, second));
        let mut now = TsNs(5 * HOUR);
        lines.iter_mut().for_each(|s| _ = s.opened(now));
        now = TsNs(12 * HOUR);
        let [a, b] = &mut lines;
        assert!(renews(a, now, b.is_open()));
        a.renewed(now);
        assert!(!renews(b, now, a.is_open()));
        a.opened(now.plus_s(1));
        assert!(renews(b, now.plus_s(2), a.is_open()));
    }

    #[test]
    fn a_renewed_line_that_cannot_connect_waits_longer_each_time() {
        let mut s = line(Venue::BinanceUsdm, false);
        s.opened(TsNs(HOUR));
        let mut now = TsNs(12 * HOUR);
        s.renewed(now);
        for failures in 1..=3 {
            assert_eq!(s.step(now, true), Step::Connect);
            s.lost(now, "refused".into());
            let Step::Sleep { until } = s.step(now, true) else { panic!("no pause") };
            assert_eq!(s.backoff.ceiling_ns(), (S / 2) << failures);
            now = until;
        }
    }

    const NOTICE: &[u8] = br#"{"event":"notice","code":"64008","msg":"The connection will soon be closed for a service upgrade. Please reconnect.","connId":"a4d3ae55"}"#;

    #[test]
    fn a_closing_notice_renews_the_lines_one_after_the_other() {
        let mut lines = [false, true].map(|second| line(Venue::Okx, second));
        let told = TsNs(3 * HOUR);
        for s in &mut lines {
            s.opened(TsNs(HOUR));
            s.received(told, NOTICE.to_vec());
            s.received(told.plus_s(10), NOTICE.to_vec());
        }
        let [a, b] = &mut lines;
        assert!(renews(a, told, true));
        assert!(!renews(b, told.plus_s(19), true));
        assert!(renews(b, told.plus_s(20), true), "the second notice does not put it off");
        assert_eq!(b.step(told.plus_s(20), false), Step::Receive { deadline: told.plus_s(25) });
    }

    /// The exchange may announce the shutdown on the new connection too.
    #[test]
    fn a_notice_on_a_new_connection_does_not_lead_to_one_connection_after_another() {
        let mut s = line(Venue::Okx, false);
        s.opened(TsNs(HOUR));
        s.received(TsNs(HOUR + S), NOTICE.to_vec());
        assert!(!renews(&mut s, TsNs(HOUR + 59 * S), true));
        assert!(renews(&mut s, TsNs(HOUR + 60 * S), true));
    }

    /// Both lines have seen the last data at the same time.
    #[test]
    fn lines_without_data_do_not_close_together() {
        let [mut a, mut b] = [false, true].map(|second| line(Venue::BinanceUsdm, second));
        for s in [&mut a, &mut b] {
            s.opened(TsNs(HOUR));
            s.alive(TsNs(HOUR + 599 * S));
        }
        let closed = TsNs(HOUR + 600 * S);
        assert_eq!((a.step(closed, true), b.step(closed, true) == Step::Close), (Step::Close, false));
        b.alive(closed.plus_s(19));
        assert_eq!(b.step(closed.plus_s(20), true), Step::Close);
    }
}
