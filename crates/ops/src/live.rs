//! What is known about the connections while the collector runs.
//!
//! [`Watch`] gets the journal entries of one exchange right after they were written. It sees within seconds that a
//! connection is behind, that streams have no connection, and which trades are missing. [`LiveFile`] passes this on
//! to other processes, such as `tp status`.
//!
//! Stored data does not depend on it. That is made from the journals once the day is over.

use crate::refill::Refilled;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use tp_collector::Tapped;
use tp_normalize::{Normalizer, NormalizerState, Subscription, codec_for};
use tp_schema::*;

/// A line that is behind the other one for this long is replaced. Streams without a connection for this long are
/// an alert.
const LIMIT_NS: i64 = 5 * time::NS_PER_S;
/// How often the lines are compared.
const COMPARE_EVERY_NS: i64 = 200 * time::NS_PER_MS;
/// A line is replaced at most this often because of an order book that is not known.
const BOOK_RETRY_NS: i64 = 30 * time::NS_PER_S;
const WRITE_EVERY_NS: i64 = time::NS_PER_S;

/// What to do now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Close this connection and make a new one. `conn` is its number, because it can have been replaced already
    /// if the watcher is late.
    Reconnect { line: usize, conn: u32, why: String },
    /// The exchange refuses a stream on this connection. The connection stays open for the others.
    Refused { line: usize, why: String },
    /// The result of a check. `None` ends the alert.
    Alert { key: String, problem: Option<String> },
    /// Request the missing trades of this gap with a [`Refill`](crate::Refill). [`Watch::refilled`] takes the
    /// result.
    Request(Gap),
}

/// Watches the connections of one exchange. Two connections for the same streams ("lines") are compared with each
/// other.
///
/// The only clock is the receive time of the entries, for each line on its own. A line is behind only if its own
/// journal has got that far, so neither a slow disk nor a slow watcher makes a line look silent.
pub struct Watch {
    groups: Vec<Group>,
    /// The group of each line, and its number there.
    places: Vec<(usize, usize)>,
    venue: Venue,
    requests: bool,
    /// Gaps whose trades are being requested.
    requested: Vec<Gap>,
    given_up: Vec<GivenUp>,
    last_refill: Option<LastRefill>,
}

struct GivenUp {
    since: TsNs,
    trades: u64,
}

impl Watch {
    /// Takes the journal group and the streams of each line. The place in this list is the number that the other
    /// functions and [`Action::Reconnect`] use. Lines of the same group receive the same streams.
    pub fn new(venue: Venue, now: TsNs, lines: impl IntoIterator<Item = (String, Vec<StreamKey>)>) -> Self {
        let (mut groups, mut places): (Vec<Group>, Vec<_>) = (vec![], vec![]);
        for (id, (name, streams)) in lines.into_iter().enumerate() {
            let group = groups.iter().position(|g| g.name == name).unwrap_or_else(|| {
                groups.push(Group::new(venue, name, streams));
                groups.len() - 1
            });
            places.push((group, groups[group].lines.len()));
            groups[group].lines.push(Line::new(id, now));
        }
        Watch {
            groups,
            places,
            venue,
            requests: true,
            requested: vec![],
            given_up: vec![],
            last_refill: None,
        }
    }

    /// Missing trades are not requested, so [`Action::Request`] and what depends on it are left out.
    pub fn without_requests(mut self) -> Self {
        self.requests = false;
        self
    }

    /// Takes what an earlier process wrote last to the journals of these lines, by receive time. Then the trades
    /// between the two processes are known to be missing. To be called before [`Watch::feed`].
    pub fn remember(&mut self, entries: impl IntoIterator<Item = (usize, JournalEntry)>) {
        for (line, entry) in entries {
            let (group, line) = self.places[line];
            self.groups[group].normalizer.feed(line as u8, &entry);
        }
        for group in &mut self.groups {
            // The state has no numbers that a line could still deliver. The daily job takes care of those.
            group.normalizer = Normalizer::resume(self.venue, group.normalizer.state());
        }
    }

    /// Takes what the [`Tap`](tp_collector::Tap) of a line passes on.
    pub fn feed(&mut self, line: usize, tapped: &Tapped) -> Vec<Action> {
        let (group, line) = self.places[line];
        let mut actions = self.groups[group].feed(line, tapped);
        actions.retain(|action| match action {
            Action::Request(gap) => {
                self.requested.extend(self.requests.then(|| gap.clone()));
                self.requests
            }
            _ => true,
        });
        actions
    }

    /// Takes the result of [`Action::Request`]. If trades are still missing, that is an alert of their day. The
    /// daily job requests them once more, and can end it.
    pub fn refilled(&mut self, now: TsNs, refilled: &Refilled) -> Option<Action> {
        let Refilled { gap, left, took_ns, failure } = refilled;
        self.requested.retain(|g| g != gap);
        self.given_up.retain(|g| g.since.day() == now.day());
        let left = left.iter().map(|ids| ids.end - ids.start).sum();
        let trades = gap.missing.unwrap_or(0) - left;
        if trades > 0 {
            self.last_refill = Some(LastRefill { ts: now, trades, took_ns: *took_ns });
        }
        if left == 0 {
            return None;
        }
        self.given_up.push(GivenUp { since: gap.to, trades: left });
        let why = failure.as_deref().unwrap_or("the exchange does not have them");
        let problem = Some(format!("{left} of {} not received: {why}", gap.stream));
        Some(Action::Alert { key: missing_trades_key(self.venue, gap.to.day()), problem })
    }

    pub fn status(&self, now: TsNs) -> ExchangeStatus {
        let given_up = || self.given_up.iter().filter(|g| g.since.day() == now.day());
        ExchangeStatus {
            venue: self.venue,
            lines: self.groups.iter().flat_map(Group::status).collect(),
            streams: self.groups.iter().map(|g| g.streams.len()).sum(),
            without_connection: self.groups.iter().flat_map(Group::not_received).cloned().collect(),
            without_book: self.groups.iter().flat_map(|g| g.no_book.keys().cloned()).collect(),
            requested_trades: self.requested.iter().filter_map(|g| g.missing).sum(),
            given_up_trades: given_up().map(|g| g.trades).sum(),
            missing_since: self.requested.iter().map(|g| g.to).chain(given_up().map(|g| g.since)).min(),
            last_refill: self.last_refill,
        }
    }
}

/// The alert for trades of this day that could not be received while collecting.
pub fn missing_trades_key(venue: Venue, day: UtcDay) -> String {
    format!("{venue} {day} missing trades")
}

/// The alert for an order book that is not known although there is a connection.
pub fn book_key(stream: &StreamKey) -> String {
    format!("{} {} book", stream.venue, stream.symbol)
}

/// The lines that receive the same streams.
struct Group {
    name: String,
    venue: Venue,
    streams: Vec<StreamKey>,
    normalizer: Normalizer,
    lines: Vec<Line>,
    /// The newest that was heard when the lines were last compared.
    compared: TsNs,
    /// When the last line broke. Stays until a line has been up for a while.
    dark_since: Option<TsNs>,
    /// Whether the alerts are on: for no connection, and for refused streams. Not known at the start, because an
    /// earlier process can have raised them.
    alert: Option<bool>,
    refused_alert: Option<bool>,
    /// Since when each order book is not known while a connection is settled, and whether its alert is on.
    no_book: BTreeMap<StreamKey, TsNs>,
    book_alert: BTreeMap<StreamKey, Option<bool>>,
    last_book_reconnect: Option<TsNs>,
    /// The watcher missed entries while every book was right. Nobody knows here whether they still are, until a
    /// line connects and brings new snapshots.
    blind: bool,
}

struct Line {
    id: usize,
    /// Everything that the line received up to this time is known.
    heard: TsNs,
    /// The same when this line last had the lines compared.
    compared: TsNs,
    up: bool,
    since: TsNs,
    conn: u32,
    /// When the connection has been up for a while.
    settled_from: TsNs,
    /// Why it was told to reconnect. It has not done so yet.
    told: Option<String>,
    /// What the exchange said when it refused a stream on this connection, and the streams that it confirmed.
    refused: Option<String>,
    confirmed: BTreeSet<StreamKey>,
    /// Per stream, a number that the other line has delivered and this one has not, and since when.
    waiting: BTreeMap<StreamKey, (u64, TsNs)>,
    last_break: Option<Break>,
}

impl Line {
    fn new(id: usize, now: TsNs) -> Self {
        Line {
            id,
            heard: TsNs(0),
            compared: TsNs(0),
            up: false,
            since: now,
            conn: 0,
            settled_from: now,
            told: None,
            refused: None,
            confirmed: BTreeSet::new(),
            waiting: BTreeMap::new(),
            last_break: None,
        }
    }

    fn follow(&mut self, entry: &JournalEntry) {
        let ts = entry.ts_recv();
        self.heard = self.heard.max(ts);
        let conn = match entry {
            JournalEntry::Signal(Signal { kind: SignalKind::Disconnected { reason, .. }, .. }) => {
                if std::mem::take(&mut self.up) {
                    self.since = ts;
                }
                self.waiting.clear();
                let reason = self.told.take().unwrap_or_else(|| reason.clone());
                self.last_break = Some(Break { ts, reason });
                return;
            }
            JournalEntry::Signal(Signal {
                kind: SignalKind::Connected { conn } | SignalKind::Alive { conn },
                ..
            })
            | JournalEntry::Frame(RawFrame { origin: Origin::Ws { conn, .. }, .. }) => *conn,
            JournalEntry::Signal(_) | JournalEntry::Frame(_) => return,
        };
        // The signal itself can have been left out.
        if !self.up || self.conn != conn {
            (self.up, self.since, self.conn, self.told) = (true, ts, conn, None);
            self.settled_from = ts.plus_ns(LIMIT_NS);
            self.waiting.clear();
            (self.refused, self.confirmed) = (None, BTreeSet::new());
        }
    }

    /// Whether the exchange sends this stream here, as far as it is known.
    fn receives(&self, stream: &StreamKey) -> bool {
        self.up && (self.refused.is_none() || self.confirmed.contains(stream))
    }

    fn is_settled(&self) -> bool {
        self.up && self.heard >= self.settled_from
    }

    /// The stream in which it is the furthest behind, and by how much.
    fn behind(&self) -> Option<(i64, &StreamKey)> {
        self.waiting.iter().map(|(stream, (_, since))| (self.heard.since(*since), stream)).max()
    }
}

impl Group {
    fn new(venue: Venue, name: String, streams: Vec<StreamKey>) -> Self {
        Group {
            name,
            venue,
            normalizer: new_normalizer(venue, &streams),
            streams,
            lines: vec![],
            compared: TsNs(0),
            dark_since: None,
            alert: None,
            refused_alert: None,
            no_book: BTreeMap::new(),
            book_alert: BTreeMap::new(),
            last_book_reconnect: None,
            blind: false,
        }
    }

    fn is_up(&self) -> bool {
        self.lines.iter().any(|line| line.up)
    }

    /// Streams that no line receives.
    fn not_received(&self) -> impl Iterator<Item = &StreamKey> {
        self.streams.iter().filter(|stream| !self.lines.iter().any(|line| line.receives(stream)))
    }

    fn feed(&mut self, line: usize, tapped: &Tapped) -> Vec<Action> {
        let mut actions = vec![];
        match tapped {
            Tapped::Entry(entry) => {
                let was_up = self.is_up();
                self.lines[line].follow(entry);
                self.blind &=
                    !matches!(entry, JournalEntry::Signal(Signal { kind: SignalKind::Connected { .. }, .. }));
                if was_up && !self.is_up() {
                    self.dark_since.get_or_insert(entry.ts_recv());
                }
                let normalized = self.normalizer.feed(line as u8, entry);
                let gaps = normalized.gaps.into_iter().map(|(gap, _)| gap);
                actions.extend(gaps.filter(|gap| !gap.missing_ids().is_empty()).map(Action::Request));
                // The confirmations come right after the connection is made, and a refusal has no rows.
                if normalized.unparsed.is_some() || !self.lines[line].is_settled() {
                    actions.extend(self.subscription(line, entry));
                }
            }
            Tapped::Quiet(until) => {
                let line = &mut self.lines[line];
                line.heard = line.heard.max(*until);
            }
            Tapped::Missed => self.start_over(),
        }
        let line = &mut self.lines[line];
        if line.heard.since(line.compared) >= COMPARE_EVERY_NS {
            line.compared = line.heard;
            self.compare();
            self.compared = self.newest();
            actions.extend(self.reconnect());
            actions.extend(self.connection_alert());
            actions.extend(self.refused_alert());
            actions.extend(self.book_actions());
        }
        actions
    }

    /// An order book that is not whole for a while, although a connection is settled, is an alert, and one line is
    /// replaced to get a new snapshot. It is tried again only after a while.
    fn book_actions(&mut self) -> Vec<Action> {
        // Replacing the only line that is up would make a gap in the book, just to know that there was none.
        if self.blind && self.lines.iter().filter(|line| line.up).count() < 2 {
            return vec![];
        }
        let now = self.newest();
        let settled = self.lines.iter().any(Line::is_settled);
        let states: Vec<(StreamKey, bool)> =
            self.normalizer.book_states().map(|(s, v)| (s.clone(), v)).collect();
        let (mut actions, mut stuck) = (vec![], false);
        for (stream, valid) in states {
            let key = book_key(&stream);
            if valid || !settled {
                self.no_book.remove(&stream);
                let is_on = self.book_alert.entry(stream).or_default();
                // An earlier process can have raised it. Only a book that is right ends that one.
                if valid || *is_on == Some(true) {
                    actions.extend(alert_if_new(is_on, key, None));
                }
                continue;
            }
            let since = *self.no_book.entry(stream.clone()).or_insert(now);
            if now.since(since) >= LIMIT_NS {
                stuck = true;
                let problem = Some(format!("the order book of {} is not known since {since}", stream.symbol));
                actions.extend(alert_if_new(self.book_alert.entry(stream).or_default(), key, problem));
            }
        }
        let is_due = self.last_book_reconnect.is_none_or(|last| now.since(last) >= BOOK_RETRY_NS);
        let is_ready = |line: &Line| line.is_settled() && line.told.is_none();
        if stuck
            && is_due
            && self.lines.iter().filter(|l| l.up).all(is_ready)
            && let Some(line) = self.lines.iter_mut().find(|line| line.is_settled())
        {
            let why = "no order book".to_string();
            line.told = Some(why.clone());
            self.last_book_reconnect = Some(now);
            actions.push(Action::Reconnect { line: line.id, conn: line.conn, why });
        }
        actions
    }

    fn subscription(&mut self, line: usize, entry: &JournalEntry) -> Option<Action> {
        let JournalEntry::Frame(RawFrame { origin: Origin::Ws { .. }, payload, .. }) = entry else {
            return None;
        };
        let line = &mut self.lines[line];
        match codec_for(self.venue).subscription(payload)? {
            Subscription::Confirmed(stream) => {
                line.confirmed.insert(stream);
                None
            }
            Subscription::Refused(why) => {
                line.refused.get_or_insert_with(|| why.clone());
                Some(Action::Refused { line: line.id, why })
            }
        }
    }

    fn newest(&self) -> TsNs {
        self.lines.iter().map(|line| line.heard).max().unwrap_or_default()
    }

    /// Notes what the other line has delivered and this one has not. That a line has delivered a number or a
    /// higher one is all that counts, so it does not matter whether the exchange skips numbers.
    ///
    /// Rows from the first seconds of either connection do not count. The new one is not subscribed yet, or gets
    /// the current quote as its first message, which the other one may never get.
    fn compare(&mut self) {
        let expected_from = self.lines.iter().map(|line| line.settled_from).max();
        for (n, line) in self.lines.iter_mut().enumerate().filter(|(_, line)| line.up) {
            for (stream, progress) in self.normalizer.progress(n as u8) {
                let has = |number| progress.delivered >= Some(number);
                let newest = progress.stored;
                if has(newest) || Some(progress.last_recv) < expected_from {
                    line.waiting.remove(stream);
                } else if line.waiting.get(stream).is_none_or(|(number, _)| has(*number) || *number > newest)
                {
                    // Rows of a line whose journal is late can bring an older time.
                    let since = progress.last_recv.max(self.compared);
                    line.waiting.insert(stream.clone(), (newest, since));
                }
            }
        }
    }

    /// Replaces a line that is behind, one at a time and only while the other one is settled.
    fn reconnect(&mut self) -> Option<Action> {
        let is_ready = |line: &Line| line.is_settled() && line.told.is_none();
        if self.lines.len() < 2 || !self.lines.iter().all(is_ready) {
            return None;
        }
        let line = self.lines.iter_mut().max_by_key(|line| line.behind().map(|(ns, _)| ns))?;
        let (ns, stream) = line.behind().filter(|(ns, _)| *ns >= LIMIT_NS)?;
        let why = format!("{:.1} s behind the other connection in {stream}", ns as f64 / 1e9);
        line.told = Some(why.clone());
        Some(Action::Reconnect { line: line.id, conn: line.conn, why })
    }

    /// A line that breaks again right away does not end the alert.
    fn connection_alert(&mut self) -> Option<Action> {
        // A line can have connected already while its journal is late.
        let known = self.lines.iter().map(|line| line.heard).min()?;
        let problem = if self.lines.iter().any(Line::is_settled) {
            self.dark_since = None;
            None
        } else {
            let since = self.dark_since.filter(|since| !self.is_up() && known.since(*since) >= LIMIT_NS)?;
            let last = self.lines.iter().filter_map(|line| line.last_break.as_ref()).max_by_key(|b| b.ts);
            Some(format!("no connection since {since}: {}", last.map_or("", |b| &b.reason)))
        };
        alert_if_new(&mut self.alert, format!("{} streams", self.name), problem)
    }

    /// One line without a refusal is enough. Every line that is up first gets the time to hear of one.
    fn refused_alert(&mut self) -> Option<Action> {
        let up: Vec<&Line> = self.lines.iter().filter(|line| line.up).collect();
        if up.is_empty() || !up.iter().all(|line| line.is_settled()) {
            return None;
        }
        let refusals: Option<Vec<&str>> = up.iter().map(|line| line.refused.as_deref()).collect();
        let problem = refusals.map(|all| format!("refused by the exchange: {}", all[0]));
        alert_if_new(&mut self.refused_alert, format!("{} subscription", self.name), problem)
    }

    /// Entries are missing, so it is not known which numbers arrived. Goes on with the next rows. If trades are
    /// missing in between, the daily job requests them.
    fn start_over(&mut self) {
        let now = self.newest();
        self.blind |= self.normalizer.book_states().all(|(_, valid)| valid);
        self.no_book.clear();
        self.normalizer = new_normalizer(self.venue, &self.streams);
        let signal = |kind| JournalEntry::Signal(Signal { ts_recv: now, kind });
        for n in 0..self.lines.len() {
            let streams = self.streams.clone();
            self.normalizer.feed(n as u8, &signal(SignalKind::ProcessStart { streams }));
        }
        for (n, line) in self.lines.iter_mut().enumerate().filter(|(_, line)| line.up) {
            self.normalizer.feed(n as u8, &signal(SignalKind::Connected { conn: line.conn }));
            line.settled_from = now.plus_ns(LIMIT_NS);
            line.waiting.clear();
        }
    }

    fn status(&self) -> impl Iterator<Item = LineStatus> {
        self.lines.iter().enumerate().map(|(n, line)| LineStatus {
            group: self.name.clone(),
            line: n as u8,
            up: line.up,
            since: line.since,
            heard: (line.heard > TsNs(0)).then_some(line.heard),
            behind_ns: line.behind().map_or(0, |(ns, _)| ns.max(0)),
            last_break: line.last_break.clone(),
        })
    }
}

fn alert_if_new(is_on: &mut Option<bool>, key: String, problem: Option<String>) -> Option<Action> {
    let is_new = is_on.replace(problem.is_some()) != Some(problem.is_some());
    is_new.then_some(Action::Alert { key, problem })
}

/// Quantities do not matter for the watcher. With a size for every contract, it can start in the middle of a
/// journal.
fn new_normalizer(venue: Venue, streams: &[StreamKey]) -> Normalizer {
    let contracts = streams.iter().map(|s| (s.symbol.clone(), Fixed(Qty::ONE))).collect();
    Normalizer::resume(venue, NormalizerState::with_contracts(contracts))
}

/// Content of `live.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveStatus {
    pub ts: TsNs,
    /// When the process started.
    pub started: TsNs,
    /// The process ended in an orderly way.
    #[serde(default)]
    pub ended: bool,
    pub exchanges: Vec<ExchangeStatus>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExchangeStatus {
    pub venue: Venue,
    pub lines: Vec<LineStatus>,
    /// How many streams are subscribed.
    pub streams: usize,
    /// Streams that nothing receives at the moment.
    pub without_connection: Vec<StreamKey>,
    /// Order books that are not known although a connection is up.
    #[serde(default)]
    pub without_book: Vec<StreamKey>,
    /// Missing trades that are being requested by ID.
    pub requested_trades: u64,
    /// Trades of today that were requested without success. The daily job requests them once more.
    pub given_up_trades: u64,
    /// Since when the oldest of both is known to be missing.
    pub missing_since: Option<TsNs>,
    pub last_refill: Option<LastRefill>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LineStatus {
    /// Name of the journal of the first line.
    pub group: String,
    /// 0 or 1.
    pub line: u8,
    pub up: bool,
    pub since: TsNs,
    /// Time up to which this is known. `None` before the first entry.
    pub heard: Option<TsNs>,
    /// For how long the other line has had something that this one has not delivered.
    pub behind_ns: i64,
    pub last_break: Option<Break>,
}

/// The last time a connection was lost or could not be made.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Break {
    pub ts: TsNs,
    pub reason: String,
}

/// Missing trades that were requested and arrived.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastRefill {
    pub ts: TsNs,
    pub trades: u64,
    /// Since the first trade after the gap.
    pub took_ns: i64,
}

impl LiveStatus {
    /// A file older than this means that the collector is not running.
    pub const STALE_NS: i64 = 5 * time::NS_PER_S;

    /// `None` if `tp run` has never stored anything in this directory.
    pub fn load(root: &Path) -> io::Result<Option<LiveStatus>> {
        match fs::read(root.join(LiveFile::NAME)) {
            Ok(text) => Ok(Some(serde_json::from_slice(&text)?)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub fn is_running(&self, now: TsNs) -> bool {
        !self.ended && now.since(self.ts) <= Self::STALE_NS
    }
}

/// Writes `live.json`.
pub struct LiveFile {
    path: PathBuf,
    started: TsNs,
    written: TsNs,
}

impl LiveFile {
    pub const NAME: &str = "live.json";

    pub fn new(root: &Path, started: TsNs) -> Self {
        LiveFile { path: root.join(Self::NAME), started, written: TsNs(0) }
    }

    /// Replaces the file, but not more often than once a second. Readers see either the old content or the new
    /// content.
    pub fn write(&mut self, now: TsNs, exchanges: impl FnOnce() -> Vec<ExchangeStatus>) -> io::Result<()> {
        // If the system clock went back, the file is written at once.
        if (0..WRITE_EVERY_NS).contains(&now.since(self.written)) {
            return Ok(());
        }
        self.written = now;
        self.replace(&LiveStatus { ts: now, started: self.started, ended: false, exchanges: exchanges() })
    }

    /// Says that the process ends. To be called last.
    pub fn end(&mut self, now: TsNs) -> io::Result<()> {
        self.replace(&LiveStatus { ts: now, started: self.started, ended: true, exchanges: vec![] })
    }

    fn replace(&self, status: &LiveStatus) -> io::Result<()> {
        // Without fsync: it would slow down the journals on the same disk, and an old status is worth nothing.
        let part = self.path.with_extension("json.part");
        fs::write(&part, serde_json::to_vec_pretty(status)?)?;
        fs::rename(&part, &self.path)
    }
}
