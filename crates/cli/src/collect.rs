//! Receives public market data from exchanges into the raw journal. Used by `tp collect` and `tp run`.

use crate::operate::ws_endpoints;
use crate::watch::{Kick, Wire};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;
use tp_collector::*;
use tp_journal::{
    DayFiles, JournalConfig, JournalError, JournalWriter, SegmentReader, group_and_line, line_journal,
    list_days, seal_days,
};
use tp_normalize::{ContractSizes, codec_for};
use tp_schema::*;

pub const NEEDS_TLS: &str = "connecting to an exchange needs a build with the tls feature: cargo install --locked --path crates/cli --features tls";

/// Entries in the buffer to the journal thread.
const QUEUE: usize = 65_536;
/// Entries are written after this long without a new one.
pub const IDLE: Duration = Duration::from_secs(1);
/// How often a waiting thread checks whether it should stop.
const POLL: Duration = Duration::from_millis(200);
/// Pause before contract sizes that are missing are requested again.
const RETRY_NS: i64 = 10 * time::NS_PER_S;
/// How long the very first start waits for the contract sizes, because nothing that arrives before them can be
/// stored. Later ones know them from the days before.
const FIRST_SIZES_NS: i64 = 2 * time::NS_PER_S;
/// Time between the first attempts of any two connections to the same exchange, because exchanges limit new
/// connections per second.
pub const OPEN_APART_NS: i64 = 2 * time::NS_PER_S;
/// A new connection has to last this long before the other one may be renewed.
pub const SETTLED_NS: i64 = time::NS_PER_S;
/// How long after a connection to Binance is open its order books are requested. The first messages of the stream
/// come first, so the book that comes back fits them.
const BOOK_AFTER_CONNECT_NS: i64 = 2 * time::NS_PER_S;
const HOUR_NS: i64 = 60 * time::NS_PER_MINUTE;

/// What to receive from one exchange, and where.
#[derive(Clone, Debug)]
pub struct Source {
    pub venue: Venue,
    pub symbols: Vec<Symbol>,
    /// Address without a path, such as `wss://ws.okx.com`.
    pub websocket: String,
    pub rest: String,
    /// Connections per stream, 1 or 2. With 2, one of them can drop without a gap.
    pub lines: u8,
    /// Also receive the order book of every symbol.
    pub depth: bool,
    /// For all REST requests to this exchange. Clones share it.
    pub budget: SharedBudget,
}

/// One connection. Each has its own journal.
pub struct Connection {
    /// The name of the journal.
    pub endpoint: String,
    /// The same for the two connections that receive the same streams.
    pub group: &'static str,
    /// 0, or 1 for the second connection of the group.
    pub line: u8,
    pub url: String,
    pub streams: Vec<StreamKey>,
}

/// What happened to a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum News<'a> {
    Connected,
    /// Closed to make a new one at once, while the other connection of the group is up.
    Renewed,
    Lost(&'a str),
    /// A request for contract sizes failed and will be made again. The connection does not wait for it.
    NoSizes(&'a str),
    /// A request for the order books failed. The watcher reconnects if the book stays unknown.
    NoBook(&'a str),
}

impl<'a> News<'a> {
    fn of(entry: &'a JournalEntry) -> Option<Self> {
        let JournalEntry::Signal(Signal { kind, .. }) = entry else { return None };
        match kind {
            SignalKind::ProcessStart { .. } | SignalKind::Alive { .. } => None,
            SignalKind::Connected { .. } => Some(News::Connected),
            SignalKind::Disconnected { reason, .. } if reason == RENEWED => Some(News::Renewed),
            SignalKind::Disconnected { reason, .. } => Some(News::Lost(reason)),
        }
    }
}

pub type Tell<'a> = &'a (dyn Fn(&str, News) + Sync);
pub type Stop<'a> = &'a (dyn Fn() -> bool + Sync);

impl Source {
    pub fn new(venue: Venue, symbols: Vec<Symbol>) -> Self {
        let (websocket, rest) = match venue {
            Venue::BinanceUsdm => ("wss://fstream.binance.com", "https://fapi.binance.com"),
            Venue::Okx => ("wss://ws.okx.com", "https://www.okx.com"),
        };
        // The documented limits of the REST requests we make.
        let (limit, window_ns) = match venue {
            Venue::BinanceUsdm => (2_400, time::NS_PER_MINUTE),
            Venue::Okx => (20, 2 * time::NS_PER_S),
        };
        let budget = SharedBudget::new(BudgetConfig { official_limit: Some(limit), window_ns });
        Source {
            venue,
            symbols,
            websocket: websocket.into(),
            rest: rest.into(),
            lines: 2,
            depth: false,
            budget,
        }
    }

    /// The streams of every symbol for these channels, and for the mark price and funding rate of a perpetual if
    /// `marks` is set.
    pub fn streams(&self, channels: &[Channel], marks: bool) -> Vec<StreamKey> {
        let codec = codec_for(self.venue);
        let mut streams = Vec::new();
        for symbol in &self.symbols {
            let marks = if marks && codec.is_perpetual(symbol) { codec.mark_channels() } else { &[] };
            streams
                .extend(channels.iter().chain(marks).map(|c| StreamKey::new(self.venue, *c, symbol.clone())));
        }
        streams
    }

    /// The connections needed to receive everything. Binance has different addresses for trades and quotes.
    pub fn connections(&self) -> Vec<Connection> {
        let connection = |line, group, path: &str, channels: &[Channel], marks| Connection {
            endpoint: line_journal(group, line),
            group,
            line,
            url: format!("{}{path}", self.websocket),
            streams: self.streams(channels, marks),
        };
        let groups = |line| {
            let mut groups = match self.venue {
                Venue::Okx => {
                    let channels = [Channel::Trades, Channel::Quotes];
                    vec![connection(line, "okx_ws", "/ws/v5/public", &channels, true)]
                }
                Venue::BinanceUsdm => vec![
                    connection(line, "binance_usdm_market_ws", "/market/stream", &[Channel::Trades], true),
                    connection(line, "binance_usdm_public_ws", "/public/stream", &[Channel::Quotes], false),
                ],
            };
            if self.depth {
                groups.push(match self.venue {
                    Venue::Okx => connection(line, "okx_depth_ws", "/ws/v5/public", &[Channel::Depth], false),
                    Venue::BinanceUsdm => {
                        connection(line, "binance_usdm_depth_ws", "/public/stream", &[Channel::Depth], false)
                    }
                });
            }
            groups
        };
        (0..self.lines).flat_map(groups).collect()
    }

    /// The two connections of a group never reconnect for the same reason at the same time.
    pub fn session(&self, line: u8, seed: u64) -> SessionConfig {
        let line = i64::from(line);
        // Binance closes connections after 24 hours. The hours keep clear of midnight, where one day ends.
        let renew = Renew { every_ns: 12 * HOUR_NS, offset_ns: (3 + 6 * line) * HOUR_NS };
        SessionConfig {
            backoff: BackoffConfig { seed, ..Default::default() },
            renew: (self.venue == Venue::BinanceUsdm).then_some(renew),
            stagger_ns: line * 20 * time::NS_PER_S,
            ..Default::default()
        }
    }

    #[cfg(feature = "tls")]
    pub fn http(&self) -> Result<Box<dyn Http>, String> {
        Ok(Box::new(HttpClient::new(&self.rest)))
    }

    #[cfg(not(feature = "tls"))]
    pub fn http(&self) -> Result<Box<dyn Http>, String> {
        Err(NEEDS_TLS.into())
    }

    /// Requests the contract sizes that `known` lacks for these streams. The normalizer needs them to turn
    /// contracts into coins. `record` gets each answer that can be read. Fails if a size is still missing.
    pub fn contract_sizes(
        &self,
        known: &mut ContractSizes,
        streams: &[StreamKey],
        http: &mut dyn Http,
        mut record: impl FnMut(RawFrame),
    ) -> Result<(), String> {
        let mut left = streams.to_vec();
        left.retain(|s| matches!(s.channel, Channel::Trades | Channel::Depth) && !known.knows(&s.symbol));
        let mut unreadable = None;
        let mut fetcher = Fetcher { http, clock: &SystemClock, budget: &self.budget };
        let report = fetcher.contract_sizes(codec_for(self.venue), &left, |entry| {
            if let JournalEntry::Frame(frame) = entry
                && let Origin::Rest { request } = &frame.origin
            {
                match known.learn(request, &frame.payload) {
                    Ok(()) => record(frame),
                    Err(e) => unreadable = Some(e.to_string()),
                }
            }
            Ok::<_, String>(())
        });
        left.retain(|s| !known.knows(&s.symbol));
        let Some(first) = left.first() else { return Ok(()) };
        let why = match report {
            Ok(report) => report.last_failure.or(unreadable).unwrap_or("it is not in the answer".into()),
            Err(e) => e.to_string(),
        };
        let more = if left.len() > 1 { format!(" and {} more", left.len() - 1) } else { String::new() };
        Err(format!("cannot get the contract size of {}{more}: {why}", first.symbol))
    }

    /// Requests the order books of these symbols a moment from now, and sends each answer to `answers`. Nobody waits
    /// for the thread that does it, which ends with the request.
    fn request_books(&self, symbols: Vec<Symbol>, answers: mpsc::Sender<Result<RawFrame, String>>) {
        let source = self.clone();
        std::thread::spawn(move || {
            SystemClock.sleep_until(SystemClock.now().plus_ns(BOOK_AFTER_CONNECT_NS));
            let tell = |why: &str| _ = answers.send(Err(why.into()));
            let mut http = match source.http() {
                Ok(http) => Loud { http, tell: &tell },
                Err(why) => return tell(&why),
            };
            let record = |frame| _ = answers.send(Ok(frame));
            if let Err(why) = source.book_frames(&mut http, &SystemClock, &symbols, record) {
                tell(&why);
            }
        });
    }

    /// Requests the whole book of each symbol and gives the answers to `record`.
    fn book_frames(
        &self,
        http: &mut dyn Http,
        clock: &dyn Clock,
        symbols: &[Symbol],
        mut record: impl FnMut(RawFrame),
    ) -> Result<(), String> {
        let mut fetcher = Fetcher { http, clock, budget: &self.budget };
        let requests = codec_for(self.venue).book_requests(symbols);
        let record = |entry| {
            if let JournalEntry::Frame(frame) = entry {
                record(frame);
            }
            Ok::<_, String>(())
        };
        let report =
            fetcher.fetch(requests, record).map_err(|e| format!("cannot get the order books: {e}"))?;
        match report.last_failure {
            Some(why) if report.answered == 0 => Err(format!("cannot get the order books: {why}")),
            _ => Ok(()),
        }
    }

    /// Requests the contract sizes of these streams until it has all of them, and then closes the channel. Nobody
    /// waits for the thread that does it, because an answer can take long.
    fn request_sizes(&self, streams: &[StreamKey]) -> mpsc::Receiver<Result<RawFrame, String>> {
        let (sender, answers) = mpsc::channel();
        let (source, streams) = (self.clone(), streams.to_vec());
        let mut known = ContractSizes::new(self.venue, Vec::new());
        if streams.iter().all(|s| known.knows(&s.symbol)) {
            return answers;
        }
        std::thread::spawn(move || {
            let tell = |why: &str| _ = sender.send(Err(why.into()));
            let mut http = match source.http() {
                Ok(http) => Loud { http, tell: &tell },
                Err(why) => return tell(&why),
            };
            let record = |frame| _ = sender.send(Ok(frame));
            while let Err(why) = source.contract_sizes(&mut known, &streams, &mut http, record) {
                if sender.send(Err(why)).is_err() {
                    return;
                }
                SystemClock.sleep_until(SystemClock.now().plus_ns(RETRY_NS));
            }
        });
        answers
    }
}

/// Tells when an exchange answers that there were too many requests. The [`SharedBudget`] then waits and the
/// request is made again, so nothing else would show it.
pub struct Loud<'a> {
    pub http: Box<dyn Http>,
    pub tell: &'a dyn Fn(&str),
}

impl Http for Loud<'_> {
    fn get(&mut self, path: &str) -> Result<HttpResponse, String> {
        let answer = self.http.get(path)?;
        if [403, 418, 429].contains(&answer.status) {
            let body = String::from_utf8_lossy(&answer.body);
            (self.tell)(&format!("too many requests: HTTP {} {body}", answer.status));
        }
        Ok(answer)
    }
}

/// Since when a connection is up, for the other one of its group.
struct UpSince(AtomicI64);

impl UpSince {
    const DOWN: i64 = i64::MAX;

    fn set(&self, since: Option<TsNs>) {
        self.0.store(since.map_or(Self::DOWN, |ts| ts.0), Ordering::Relaxed);
    }

    fn settled(&self, now: TsNs) -> bool {
        now.since(TsNs(self.0.load(Ordering::Relaxed))) >= SETTLED_NS
    }
}

impl Default for UpSince {
    fn default() -> Self {
        UpSince(AtomicI64::new(Self::DOWN))
    }
}

/// Receives on one thread per connection until `stop` returns true. If one cannot write its journal, all stop.
/// Returns how often a thread had to wait for a full journal buffer. `wire` connects a journal with a watcher, if
/// there is one.
pub fn collect(
    journal: &Path,
    sources: &[Source],
    stop: Stop,
    tell: Tell,
    wire: &dyn Fn(&str) -> Option<Wire>,
) -> Result<u64, String> {
    let now = SystemClock.now();
    let (mut connections, mut unused) = (Vec::new(), Vec::new());
    for source in sources {
        let used = source.connections();
        for endpoint in ws_endpoints(journal, source.venue)? {
            if used.iter().any(|c| c.endpoint == endpoint) {
                continue;
            }
            // The first line is there for every group that is used.
            if group_and_line(&endpoint).1 == 0 {
                end_streams(journal, &endpoint, now).map_err(|e| format!("{endpoint}: {e}"))?;
            }
            unused.push(endpoint);
        }
        connections.extend(used.into_iter().map(|connection| (source, connection)));
    }
    // First one connection for every stream.
    connections.sort_by_key(|(_, connection)| connection.line);
    let up: BTreeMap<&str, [UpSince; 2]> =
        connections.iter().map(|(_, c)| (c.group, Default::default())).collect();
    // The journals of a group are read as one. In it, the start of the process has to come before everything that
    // the first connection receives, so all starts are written before a connection is opened.
    let mut receivers = Vec::new();
    let venues: Vec<Venue> = connections.iter().map(|(source, _)| source.venue).collect();
    for ((source, connection), apart) in connections.into_iter().zip(open_apart(&venues)) {
        let open_at = now.plus_ns(apart);
        let wire = wire(&connection.endpoint);
        let started = Receiver::start(journal, source, &connection, wire, now, open_at);
        receivers.push((started.map_err(|e| format!("{}: {e}", connection.endpoint))?, connection));
    }

    let failed = AtomicBool::new(false);
    let work = |receiver: Receiver, connection: Connection| {
        let stop = || stop() || failed.load(Ordering::Relaxed);
        let result = receiver.receive(&connection, &up[connection.group], &stop, tell);
        failed.fetch_or(result.is_err(), Ordering::Relaxed);
        result.map_err(|e| format!("{}: {e}", connection.endpoint))
    };
    // Nobody writes these journals any more, and their last day cannot be closed without a seal.
    let seal = |unused: String| {
        let stop = || stop() || failed.load(Ordering::Relaxed);
        let result = seal_days(journal, &unused, now.day().next(), &stop);
        failed.fetch_or(result.is_err(), Ordering::Relaxed);
        result.map(|()| 0).map_err(|e| format!("{unused}: {e}"))
    };
    let (work, seal) = (&work, &seal);
    std::thread::scope(|scope| {
        let mut workers: Vec<_> =
            receivers.into_iter().map(|(r, c)| scope.spawn(move || work(r, c))).collect();
        workers.extend(unused.into_iter().map(|journal| scope.spawn(move || seal(journal))));
        // Even if one fails, wait for the others to finish.
        let results: Vec<Result<u64, String>> = workers
            .into_iter()
            .map(|w| w.join().unwrap_or_else(|_| Err("a collector thread panicked".into())))
            .collect();
        results.into_iter().sum()
    })
}

/// Notes in a journal that no connection writes any more, for example because `depth` was switched off, that its
/// streams are not subscribed now. Without this they would count as missing on every later day.
fn end_streams(journal: &Path, endpoint: &str, now: TsNs) -> Result<(), JournalError> {
    let kind = SignalKind::ProcessStart { streams: vec![] };
    let last = match list_days(journal, endpoint)?.last() {
        Some(day) => DayFiles::new(journal, endpoint, *day).segments()?.pop(),
        None => None,
    };
    // Every process begins a file of its own with its start.
    let first = last.map(|file| SegmentReader::open(&file)).transpose()?.and_then(|mut file| file.next());
    if matches!(&first, Some(Ok(JournalEntry::Signal(signal))) if signal.kind == kind) {
        return Ok(());
    }
    let mut writer = JournalWriter::new(journal, endpoint, JournalConfig::default());
    writer.append_before_sealing(&JournalEntry::Signal(Signal { ts_recv: now, kind }))?;
    writer.flush()
}

/// How long after the start each connection is opened, in the order of `venues`: [`OPEN_APART_NS`] after the one
/// before it to the same exchange.
fn open_apart(venues: &[Venue]) -> Vec<i64> {
    let mut opened: BTreeMap<Venue, i64> = BTreeMap::new();
    let mut after = |venue| {
        let n = opened.entry(venue).or_default();
        *n += 1;
        (*n - 1) * OPEN_APART_NS
    };
    venues.iter().map(|venue| after(*venue)).collect()
}

/// A connection that is about to be opened. Its journal has the start of the process.
struct Receiver<'a> {
    source: &'a Source,
    session: Session,
    journal: JournalThread,
    kick: Arc<Kick>,
    open_at: TsNs,
    /// Nothing was ever received on this connection.
    is_first: bool,
}

impl<'a> Receiver<'a> {
    fn start(
        journal: &Path,
        source: &'a Source,
        connection: &Connection,
        wire: Option<Wire>,
        now: TsNs,
        open_at: TsNs,
    ) -> Result<Self, String> {
        let is_first = list_days(journal, &connection.endpoint).map_err(|e| e.to_string())?.is_empty();
        let writer = JournalWriter::new(journal, &connection.endpoint, JournalConfig::default());
        let (journal, kick) = match wire {
            Some(Wire { tap, kick }) => (JournalThread::spawn_tapped(writer, QUEUE, IDLE, tap), kick),
            None => (JournalThread::spawn(writer, QUEUE, IDLE), Arc::default()),
        };
        let mut journal = journal.map_err(|e| e.to_string())?;
        // Several collectors, and several connections, must not retry in step.
        let config = source.session(connection.line, open_at.0 as u64);
        let mut session = Session::new(codec_for(source.venue), connection.streams.clone(), config);
        journal.push(session.started(now)).map_err(|e| e.to_string())?;
        Ok(Receiver { source, session, journal, kick, open_at, is_first })
    }

    fn receive(
        self,
        Connection { endpoint, line, url, streams, .. }: &Connection,
        up: &[UpSince; 2],
        stop: &dyn Fn() -> bool,
        tell: Tell,
    ) -> Result<u64, String> {
        let Receiver { source, mut session, mut journal, kick, open_at, is_first } = self;
        // The journals of a group are read as one, so the sizes are needed only once.
        let sizes = if *line == 0 && !stop() { source.request_sizes(streams) } else { mpsc::channel().1 };
        // After each new connection, the order books of its symbols, if the exchange does not send them itself.
        let (ask_books, books) = mpsc::channel();
        let symbols: Vec<Symbol> = streams.iter().map(|s| s.symbol.clone()).collect();
        let wants_books = streams.iter().any(|s| s.channel == Channel::Depth)
            && !codec_for(source.venue).book_requests(&symbols).is_empty();
        let keep_book = |journal: &mut JournalThread, answer: Result<RawFrame, String>| match answer {
            Ok(frame) => journal
                .push(JournalEntry::Frame(RawFrame { ts_recv: SystemClock.now(), ..frame }))
                .map_err(|e| e.to_string()),
            Err(why) => {
                tell(endpoint, News::NoBook(&why));
                Ok(())
            }
        };
        let keep = |journal: &mut JournalThread, answer: Result<RawFrame, String>| match answer {
            // The time at which it gets into the journal, because times in there do not go back.
            Ok(frame) => journal
                .push(JournalEntry::Frame(RawFrame { ts_recv: SystemClock.now(), ..frame }))
                .map_err(|e| e.to_string()),
            Err(why) => {
                tell(endpoint, News::NoSizes(&why));
                Ok(())
            }
        };
        let before = |until: TsNs| !stop() && SystemClock.now() < until;
        while before(open_at) {
            Impatient.sleep_until(open_at);
        }
        while is_first && before(open_at.plus_ns(FIRST_SIZES_NS)) {
            match sizes.recv_timeout(POLL) {
                Ok(answer) => keep(&mut journal, answer)?,
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
        let (own, other) = if *line == 0 { (&up[0], &up[1]) } else { (&up[1], &up[0]) };
        let mut transport = Polling { socket: WebSocketTransport::new(url.clone()), url, stop };
        let conn = Cell::new(0);
        let (peer_up, kicked) = (|| other.settled(SystemClock.now()), || kick.take(conn.get()));
        let hooks = Hooks { stop, peer_up: &peer_up, kicked: &kicked };
        while !stop() {
            sizes.try_iter().try_for_each(|answer| keep(&mut journal, answer))?;
            books.try_iter().try_for_each(|answer| keep_book(&mut journal, answer))?;
            let record = |entry| {
                if let JournalEntry::Signal(Signal { kind: SignalKind::Connected { conn: new }, .. }) = &entry
                {
                    conn.set(*new);
                    if wants_books {
                        source.request_books(symbols.clone(), ask_books.clone());
                    }
                }
                if let Some(news) = News::of(&entry) {
                    own.set((news == News::Connected).then(|| entry.ts_recv()));
                    tell(endpoint, news);
                }
                journal.push(entry)
            };
            step_once(&mut session, &Impatient, &mut transport, record, &hooks).map_err(|e| e.to_string())?;
        }
        let waits = journal.full_waits();
        journal.finish().map_err(|e| e.to_string())?;
        Ok(waits)
    }
}

fn next_poll() -> TsNs {
    SystemClock.now().plus_ns(POLL.as_nanos() as i64)
}

/// The system clock, but it never sleeps long, so that a waiting collector stops on time.
struct Impatient;

impl Clock for Impatient {
    fn now(&self) -> TsNs {
        SystemClock.now()
    }

    fn sleep_until(&self, until: TsNs) {
        SystemClock.sleep_until(until.min(next_poll()));
    }
}

/// Never waits long for a message or a connection, for the same reason.
struct Polling<'a> {
    socket: WebSocketTransport,
    url: &'a str,
    stop: &'a dyn Fn() -> bool,
}

impl Transport for Polling<'_> {
    /// Finding the address and connecting cannot be interrupted, so that is left to a thread.
    fn connect(&mut self) -> Result<(), String> {
        let mut socket = WebSocketTransport::new(self.url);
        let (sender, answer) = mpsc::channel();
        std::thread::spawn(move || _ = sender.send(socket.connect().map(|()| socket)));
        loop {
            match answer.recv_timeout(POLL) {
                Ok(connected) => {
                    self.socket = connected?;
                    return Ok(());
                }
                Err(RecvTimeoutError::Timeout) if (self.stop)() => return Err("stopped before that".into()),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return Err("the thread panicked".into()),
            }
        }
    }

    fn send(&mut self, text: &str) -> Result<(), String> {
        self.socket.send(text)
    }

    fn ping(&mut self) -> Result<(), String> {
        self.socket.ping()
    }

    fn receive(&mut self, deadline: TsNs) -> Received {
        self.socket.receive(deadline.min(next_poll()))
    }

    fn close(&mut self) {
        self.socket.close();
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    /// A collector that is asked to stop at once. Returns the first entry of each journal.
    fn start_and_stop(journal: &Path, lines: u8) -> Vec<JournalEntry> {
        start_and_stop_with(journal, lines, false)
    }

    fn start_and_stop_with(journal: &Path, lines: u8, depth: bool) -> Vec<JournalEntry> {
        let source = Source { lines, depth, ..Source::new(Venue::Okx, vec!["BTC-USDT-SWAP".into()]) };
        collect(journal, std::slice::from_ref(&source), &|| true, &|_, _| {}, &|_| None).unwrap();
        let first = |c: Connection| {
            let day = *list_days(journal, &c.endpoint).unwrap().last().unwrap();
            let segments = DayFiles::new(journal, &c.endpoint, day).segments().unwrap();
            SegmentReader::open(segments.last().unwrap()).unwrap().next().unwrap().unwrap()
        };
        source.connections().into_iter().map(first).collect()
    }

    #[derive(Default)]
    struct Recorder(Vec<String>);

    impl Http for Recorder {
        fn get(&mut self, path: &str) -> Result<HttpResponse, String> {
            self.0.push(path.into());
            Ok(HttpResponse { status: 200, body: b"{}".to_vec(), ..Default::default() })
        }
    }

    struct Never;

    impl Clock for Never {
        fn now(&self) -> TsNs {
            TsNs(1)
        }

        fn sleep_until(&self, _: TsNs) {
            panic!("the budget has room");
        }
    }

    #[test]
    fn binance_books_are_requested_for_each_symbol_and_journaled() {
        let source = Source::new(Venue::BinanceUsdm, vec![]);
        let mut http = Recorder::default();
        let mut frames = Vec::new();
        let symbols = ["BTCUSDT".into(), "ETHUSDT".into()];
        source.book_frames(&mut http, &Never, &symbols, |frame| frames.push(frame)).unwrap();
        assert_eq!(
            http.0,
            ["/fapi/v1/depth?symbol=BTCUSDT&limit=1000", "/fapi/v1/depth?symbol=ETHUSDT&limit=1000"]
        );
        let requests: Vec<_> = frames.iter().map(|f| f.origin.clone()).collect();
        assert_eq!(requests.len(), 2);
        assert!(matches!(&requests[0], Origin::Rest { request } if request.contains("BTCUSDT")));
        // Without a book on the other exchange the sizes are the only thing that is requested.
        assert!(codec_for(Venue::Okx).book_requests(&symbols).is_empty());
    }

    #[test]
    fn depth_has_connections_of_its_own() {
        let channels = |venue, symbol: &str, depth| {
            let source = Source { depth, ..Source::new(venue, vec![symbol.into()]) };
            let mut found: Vec<(&str, Vec<Channel>)> = Vec::new();
            for c in source.connections().into_iter().filter(|c| c.line == 0) {
                found.push((c.group, c.streams.iter().map(|s| s.channel).collect()));
            }
            found
        };
        let depth = [Channel::Depth];
        // Without depth, the connections are what they were. With it, two more carry nothing but the book.
        let binance = channels(Venue::BinanceUsdm, "BTCUSDT", false);
        assert_eq!(
            binance,
            [
                ("binance_usdm_market_ws", vec![Channel::Trades, Channel::Marks]),
                ("binance_usdm_public_ws", vec![Channel::Quotes]),
            ]
        );
        let with = channels(Venue::BinanceUsdm, "BTCUSDT", true);
        assert_eq!(with[..2], binance[..]);
        assert_eq!(with[2], ("binance_usdm_depth_ws", depth.to_vec()));
        let okx = channels(Venue::Okx, "BTC-USDT-SWAP", false);
        assert_eq!(
            okx,
            [("okx_ws", vec![Channel::Trades, Channel::Quotes, Channel::Marks, Channel::Funding])]
        );
        let with = channels(Venue::Okx, "BTC-USDT-SWAP", true);
        assert_eq!(with[..1], okx[..]);
        assert_eq!(with[1], ("okx_depth_ws", depth.to_vec()));
        let source = Source { depth: true, ..Source::new(Venue::BinanceUsdm, vec!["BTCUSDT".into()]) };
        let urls: Vec<_> = source.connections().into_iter().filter(|c| c.group.contains("depth")).collect();
        assert_eq!(urls[0].url, "wss://fstream.binance.com/public/stream");
    }

    #[test]
    fn connections_are_opened_apart_for_each_exchange() {
        let [b, o] = [Venue::BinanceUsdm, Venue::Okx];
        let apart = open_apart(&[b, b, o, b, o, o]);
        assert_eq!(apart.iter().map(|ns| ns / OPEN_APART_NS).collect::<Vec<_>>(), [0, 1, 0, 2, 1, 2]);
    }

    /// The second connection is opened later, but its journal has the start of the process as early as the other.
    #[test]
    fn the_start_is_in_all_journals_before_a_connection_is_opened() {
        let journal = tempfile::tempdir().unwrap();
        let first = start_and_stop(journal.path(), 2);
        assert_eq!(first.len(), 2);
        assert!(matches!(
            &first[0],
            JournalEntry::Signal(Signal { kind: SignalKind::ProcessStart { .. }, .. })
        ));
        assert_eq!(first[0], first[1]);
    }

    #[test]
    fn a_connection_that_is_no_longer_used_leaves_no_open_day() {
        let journal = tempfile::tempdir().unwrap();
        let open = |line| {
            let endpoint = line_journal("okx_ws", line);
            let days = list_days(journal.path(), &endpoint).unwrap();
            let seal = |day| DayFiles::new(journal.path(), &endpoint, day).seal().unwrap();
            days.into_iter().filter(|day| seal(*day).is_none()).count()
        };
        start_and_stop(journal.path(), 2);
        assert_eq!([open(0), open(1)], [1, 1]);
        start_and_stop(journal.path(), 1);
        assert_eq!([open(0), open(1)], [1, 0]);
        start_and_stop(journal.path(), 2);
        assert_eq!([open(0), open(1)], [1, 1], "it is used again");
    }

    /// `depth` was set and is not any more.
    #[test]
    fn streams_that_are_switched_off_end_in_their_journal() {
        let journal = tempfile::tempdir().unwrap();
        let journals = ["okx_depth_ws", "okx_depth_ws.b"];
        let last_day = |endpoint: &str| {
            let day = *list_days(journal.path(), endpoint).unwrap().last().unwrap();
            DayFiles::new(journal.path(), endpoint, day)
        };
        start_and_stop_with(journal.path(), 2, true);
        assert!(!journals.iter().any(|name| last_day(name).is_sealed()));
        start_and_stop_with(journal.path(), 2, false);
        assert!(last_day("okx_depth_ws.b").is_sealed());
        let segments = || last_day("okx_depth_ws").segments().unwrap();
        let last = SegmentReader::open(segments().last().unwrap()).unwrap().next().unwrap().unwrap();
        let JournalEntry::Signal(Signal { kind, .. }) = last else { panic!("{last:?}") };
        assert_eq!(kind, SignalKind::ProcessStart { streams: vec![] });
        // It is said once, and not at every start.
        let before = segments();
        start_and_stop_with(journal.path(), 2, false);
        assert_eq!(segments(), before);
        start_and_stop_with(journal.path(), 2, true);
        assert!(!journals.iter().any(|name| last_day(name).is_sealed()), "it is used again");
    }

    /// OKX knows only one of the two symbols, and answers with HTTP 200 for the other one, too.
    #[cfg(feature = "tls")]
    fn rest_server() -> String {
        use std::io::{Read, Write};
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let (mut stream, mut request) = (stream.unwrap(), [0; 4_096]);
                let length = stream.read(&mut request).unwrap();
                let body = if String::from_utf8_lossy(&request[..length]).contains("BTC-USDT-SWAP") {
                    r#"{"code":"0","msg":"","data":[{"instId":"BTC-USDT-SWAP","ctType":"linear","ctVal":"0.01","ctMult":"1","tickSz":"0.1","lotSz":"0.01","state":"live"}]}"#
                } else {
                    r#"{"code":"51001","msg":"Instrument ID does not exist","data":[]}"#
                };
                let length = body.len();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}"
                )
                .unwrap();
            }
        });
        address
    }

    #[cfg(feature = "tls")]
    #[test]
    fn a_contract_size_that_does_not_come_holds_up_no_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut source = Source::new(Venue::Okx, vec!["BTC-USDT-SWAP".into(), "TYPO-USDT-SWAP".into()]);
        source.websocket = format!("ws://{}", listener.local_addr().unwrap());
        source.rest = rest_server();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                std::thread::spawn(move || {
                    let mut socket = tungstenite::accept(stream.unwrap()).unwrap();
                    while socket.read().is_ok() {}
                });
            }
        });
        let journal = tempfile::tempdir().unwrap();
        let (connected, failed) = (AtomicI64::new(0), std::sync::Mutex::new(String::new()));
        let tell = |_: &str, news: News| match news {
            News::Connected => _ = connected.fetch_add(1, Ordering::Relaxed),
            News::NoSizes(why) => *failed.lock().unwrap() = why.into(),
            News::Lost(_) | News::Renewed | News::NoBook(_) => {}
        };
        let started = SystemClock.now();
        let stop = || {
            assert!(SystemClock.now().since(started) < 30 * time::NS_PER_S, "not connected");
            connected.load(Ordering::Relaxed) == 2 && !failed.lock().unwrap().is_empty()
        };
        collect(journal.path(), std::slice::from_ref(&source), &stop, &tell, &|_| None).unwrap();
        let failed = failed.into_inner().unwrap();
        assert!(failed.contains("size of TYPO-USDT-SWAP") && failed.contains("does not exist"), "{failed}");
        let day = *list_days(journal.path(), "okx_ws").unwrap().last().unwrap();
        let segments = DayFiles::new(journal.path(), "okx_ws", day).segments().unwrap();
        let entries = segments.iter().flat_map(|path| SegmentReader::open(path).unwrap().map(Result::unwrap));
        let kinds: Vec<&str> = entries
            .map(|entry| match entry {
                JournalEntry::Frame(RawFrame { origin: Origin::Rest { .. }, .. }) => "size",
                JournalEntry::Frame(_) => "message",
                JournalEntry::Signal(Signal { kind: SignalKind::ProcessStart { .. }, .. }) => "start",
                JournalEntry::Signal(_) => "connection",
            })
            .collect();
        assert_eq!(kinds, ["start", "size", "connection"], "the first rows need the size");
    }

    /// The server accepts the connection, but does not say anything.
    #[test]
    fn a_connection_that_takes_long_does_not_hold_up_the_end() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let mut transport = Polling { socket: WebSocketTransport::new(&url), url: &url, stop: &|| true };
        assert_eq!(transport.connect(), Err("stopped before that".into()));
    }

    #[test]
    fn all_requests_to_an_exchange_share_one_budget() {
        let (okx, now) = (Source::new(Venue::Okx, vec![]), TsNs(HOUR_NS));
        let users = [okx.clone(), okx];
        let one_of = |source: &Source| source.budget.acquire(now, 1) == Permit::Go;
        let sent = (0..100).filter(|n| one_of(&users[n % 2])).count();
        assert_eq!(sent, 20);
        assert!(one_of(&Source::new(Venue::BinanceUsdm, vec![])));
    }

    /// Hours of the day, in UTC, at which a connection that never drops is renewed.
    fn renewals(venue: Venue, line: u8) -> Vec<i64> {
        let source = Source::new(venue, vec!["X".into()]);
        let mut session = Session::new(codec_for(venue), vec![], source.session(line, 1));
        session.opened(TsNs(0));
        let mut hours = vec![];
        for hour in 1..=24 {
            let now = TsNs(hour * HOUR_NS);
            session.received(now, b"{}".to_vec());
            if session.step(now, true) == Step::Renew {
                hours.push(hour);
                session.renewed(now);
                session.opened(now);
            }
        }
        hours
    }

    #[test]
    fn connections_to_binance_are_renewed_at_different_hours_and_never_at_midnight() {
        assert_eq!([0, 1].map(|line| renewals(Venue::BinanceUsdm, line)), [[3, 15], [9, 21]]);
        assert_eq!([0, 1].map(|line| renewals(Venue::Okx, line).len()), [0, 0]);
    }

    #[test]
    fn a_connection_covers_for_the_other_one_after_a_second() {
        let up = UpSince::default();
        assert!(!up.settled(TsNs(HOUR_NS)));
        up.set(Some(TsNs(HOUR_NS)));
        let after = |ns| up.settled(TsNs(HOUR_NS + ns));
        assert_eq!([after(0), after(SETTLED_NS - 1), after(SETTLED_NS)], [false, false, true]);
        up.set(None);
        assert!(!after(2 * SETTLED_NS));
    }

    #[test]
    fn a_planned_renewal_is_not_a_lost_connection() {
        let source = Source::new(Venue::BinanceUsdm, vec![]);
        let mut session = Session::new(codec_for(source.venue), vec![], source.session(0, 1));
        assert_eq!(News::of(&session.opened(TsNs(0)).0), Some(News::Connected));
        assert_eq!(News::of(&session.renewed(TsNs(1))), Some(News::Renewed));
        assert_eq!(News::of(&session.lost(TsNs(2), "refused".into())), Some(News::Lost("refused")));
    }
}
