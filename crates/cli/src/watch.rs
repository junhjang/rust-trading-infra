//! Watches the connections of one exchange while `tp run` collects, and requests the trades that all of them
//! missed. If any of this is slow or fails, the raw journals still get everything.

use crate::collect::{Connection, Loud, Source};
use crate::notices::Notices;
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tp_collector::{Clock, Fetcher, SystemClock, Tap, Tapped};
use tp_journal::Tail;
use tp_ops::Refill;
use tp_ops::live::{Action, ExchangeStatus, Watch};
use tp_schema::*;

/// Entries that can wait for the watcher. If there are more, it leaves some out.
const QUEUE: usize = 65_536;
/// How much of a journal is read at the start, to find the last trades of the process before. That takes about a
/// second, in which the queue does not get full. If a symbol has no trade in it, the daily job requests what is
/// missing.
const TAIL_BYTES: u64 = 16 << 20;

/// Connects one connection with its watcher.
pub struct Wire {
    pub tap: Tap,
    pub kick: Arc<Kick>,
}

/// The number of a connection that is to be replaced. 0 if there is none.
#[derive(Default)]
pub struct Kick(AtomicU32);

impl Kick {
    fn ask(&self, conn: u32) {
        self.0.store(conn, Ordering::Relaxed);
    }

    /// Whether this connection is to be replaced. True once per request.
    pub fn take(&self, conn: u32) -> bool {
        self.0.load(Ordering::Relaxed) != 0 && self.0.swap(0, Ordering::Relaxed) == conn
    }
}

pub struct Watcher {
    venue: Venue,
    lines: Vec<Line>,
    queue: SyncSender<(usize, Tapped)>,
    watch: Mutex<Watch>,
}

struct Line {
    endpoint: String,
    kick: Arc<Kick>,
}

/// What a watcher receives.
pub struct Inbox {
    queue: Receiver<(usize, Tapped)>,
    /// The end of the journals that have trades.
    tails: Vec<(usize, Tail)>,
}

impl Watcher {
    /// To be called before the collector starts, because this process writes to the same journals. Without
    /// `requests`, missing trades are not requested.
    pub fn new(
        journal: &Path,
        source: &Source,
        requests: bool,
        now: TsNs,
    ) -> Result<(Watcher, Inbox), String> {
        let connections = source.connections();
        let mut tails = Vec::new();
        for (n, Connection { endpoint, streams, .. }) in connections.iter().enumerate() {
            if requests && streams.iter().any(|s| s.channel == Channel::Trades) {
                let tail = Tail::find(journal, endpoint, TAIL_BYTES);
                tails.push((n, tail.map_err(|e| format!("{endpoint}: {e}"))?));
            }
        }
        let streams = connections.iter().map(|c| (c.group.to_string(), c.streams.clone()));
        let watch = Watch::new(source.venue, now, streams);
        let watch = Mutex::new(if requests { watch } else { watch.without_requests() });
        let line = |c: Connection| Line { endpoint: c.endpoint, kick: Arc::default() };
        let lines = connections.into_iter().map(line).collect();
        let (sender, receiver) = sync_channel(QUEUE);
        Ok((Watcher { venue: source.venue, lines, queue: sender, watch }, Inbox { queue: receiver, tails }))
    }

    /// `None` if the connection belongs to another watcher.
    pub fn wire(&self, endpoint: &str) -> Option<Wire> {
        let id = self.lines.iter().position(|line| line.endpoint == endpoint)?;
        Some(Wire { tap: Tap::new(id, self.queue.clone()), kick: self.lines[id].kick.clone() })
    }

    pub fn status(&self, now: TsNs) -> ExchangeStatus {
        self.watch().status(now)
    }

    fn watch(&self) -> MutexGuard<'_, Watch> {
        self.watch.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Goes on for as long as the process runs. Missing trades go to `gaps`.
    pub fn run(&self, inbox: Inbox, notices: &Notices, gaps: &Sender<Gap>) {
        let Inbox { queue, tails } = inbox;
        self.watch().remember(self.history(tails, notices));
        for (line, tapped) in queue {
            self.take(line, &tapped, notices, gaps);
        }
    }

    /// What the lines wrote last, by receive time.
    fn history(
        &self,
        tails: Vec<(usize, Tail)>,
        notices: &Notices,
    ) -> impl Iterator<Item = (usize, JournalEntry)> {
        let readable = |(line, tail): (usize, Tail)| {
            let endpoint = &self.lines[line].endpoint;
            let entries = tail.entries().filter_map(move |entry| {
                entry.inspect_err(|e| notices.failed("read the journal", endpoint, &e.to_string())).ok()
            });
            (line, entries.peekable())
        };
        let mut lines: Vec<_> = tails.into_iter().map(readable).collect();
        std::iter::from_fn(move || {
            let next = lines.iter_mut().enumerate();
            let next = next.filter_map(|(n, (_, entries))| Some((entries.peek()?.ts_recv(), n)));
            let (_, first) = next.min()?;
            let (line, entries) = &mut lines[first];
            entries.next().map(|entry| (*line, entry))
        })
    }

    fn take(&self, line: usize, tapped: &Tapped, notices: &Notices, gaps: &Sender<Gap>) {
        if *tapped == Tapped::Missed {
            let why = "the watcher was too slow and left out entries. They are in the journal";
            notices.failed("watch", &self.lines[line].endpoint, why);
        }
        let actions = self.watch().feed(line, tapped);
        for action in actions {
            match action {
                Action::Reconnect { line, conn, why } => {
                    let Line { endpoint, kick } = &self.lines[line];
                    notices.failed("connection", endpoint, &why);
                    kick.ask(conn);
                }
                Action::Refused { line, why } => {
                    notices.failed("subscription", &self.lines[line].endpoint, &why);
                }
                Action::Alert { key, problem } => notices.check(&key, problem.as_deref()),
                // Fails only if the other thread is gone. Then the daily job requests them.
                Action::Request(gap) => _ = gaps.send(gap),
            }
        }
    }

    /// Requests missing trades for as long as the process runs.
    pub fn refill(&self, journal: &Path, source: &Source, gaps: &Receiver<Gap>, notices: &Notices) {
        let place = self.venue.to_string();
        let http = match source.http() {
            Ok(http) => http,
            Err(why) => return notices.failed("request", &place, &why),
        };
        let mut http = Loud { http, tell: &|why| notices.failed("request", &place, why) };
        let mut fetcher = Fetcher { http: &mut http, clock: &SystemClock, budget: &source.budget };
        let mut refill = Refill::new(journal, self.venue);
        loop {
            let wait = refill
                .next_at()
                .map_or(Duration::MAX, |at| Duration::from_nanos(at.since(SystemClock.now()).max(0) as u64));
            match gaps.recv_timeout(wait) {
                Ok(gap) => refill.add(gap),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return,
            }
            let Some(refilled) = refill.step(&mut fetcher) else { continue };
            if let Some(why) = &refilled.failure {
                notices.failed("request missing trades", &refilled.gap.stream.to_string(), why);
            }
            let alert = self.watch().refilled(SystemClock.now(), &refilled);
            if let Some(Action::Alert { key, problem }) = alert {
                notices.check(&key, problem.as_deref());
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use tp_journal::{JournalConfig, JournalWriter};

    /// Seconds since the start of a day.
    fn at(s: i64) -> TsNs {
        UtcDay(20_458).start().plus_s(s)
    }

    fn signal(s: i64, kind: SignalKind) -> JournalEntry {
        JournalEntry::Signal(Signal { ts_recv: at(s), kind })
    }

    fn up(s: i64) -> JournalEntry {
        signal(s, SignalKind::Connected { conn: 1 })
    }

    fn trade(s: i64, id: u64) -> JournalEntry {
        let payload = format!(
            r#"{{"arg":{{"channel":"trades","instId":"BTC-USDT-SWAP"}},"data":[{{"instId":"BTC-USDT-SWAP","tradeId":"{id}","px":"100","sz":"1","side":"buy","ts":"{}"}}]}}"#,
            at(s).ms()
        );
        let origin = Origin::Ws { conn: 1, seq: 0 };
        JournalEntry::Frame(RawFrame { ts_recv: at(s), origin, payload: payload.into_bytes() })
    }

    const LINES: [&str; 2] = ["okx_ws", "okx_ws.b"];

    struct Bench {
        root: tempfile::TempDir,
        source: Source,
        notices: Notices,
        gaps: (Sender<Gap>, Receiver<Gap>),
    }

    impl Bench {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let notices = Notices::open(root.path()).unwrap();
            let source = Source::new(Venue::Okx, vec!["BTC-USDT-SWAP".into()]);
            Bench { root, source, notices, gaps: std::sync::mpsc::channel() }
        }

        fn watcher(&self) -> (Watcher, Inbox) {
            Watcher::new(self.root.path(), &self.source, true, at(0)).unwrap()
        }

        /// A process appends this to the journal of a line, and ends.
        fn write(&self, line: usize, entries: &[JournalEntry]) {
            let mut writer = JournalWriter::new(self.root.path(), LINES[line], JournalConfig::default());
            entries.iter().for_each(|entry| writer.append(entry).unwrap());
        }

        fn take(&self, watcher: &Watcher, line: usize, tapped: Tapped) {
            watcher.take(line, &tapped, &self.notices, &self.gaps.0);
        }

        fn failures(&self) -> String {
            std::fs::read_to_string(self.root.path().join("failures.jsonl")).unwrap()
        }
    }

    /// Line B was down for a while when the process ended. The size of a contract is not in what is read.
    #[test]
    fn a_restart_asks_for_the_trades_in_between() {
        let bench = Bench::new();
        bench.write(0, &[trade(-90_000, 90)]);
        bench.write(0, &[trade(-60, 100), trade(-50, 101), trade(-40, 102)]);
        bench.write(1, &[trade(-60, 100), trade(-50, 101)]);
        let (watcher, inbox) = bench.watcher();
        // This process writes to the same journals before the old entries are read.
        let start =
            signal(0, SignalKind::ProcessStart { streams: bench.source.connections()[0].streams.clone() });
        let new = [start, up(0), trade(1, 107)];
        bench.write(0, &new);
        watcher.watch().remember(watcher.history(inbox.tails, &bench.notices));
        new.into_iter().for_each(|entry| bench.take(&watcher, 0, Tapped::Entry(entry)));
        let gaps: Vec<_> = bench.gaps.1.try_iter().map(|gap| (gap.from, gap.missing_ids())).collect();
        assert_eq!(gaps, [(at(-40), 103..107)]);
        assert_eq!(watcher.status(at(2)).requested_trades, 4);
        assert_eq!(bench.failures(), "");
    }

    /// A damaged journal must not keep the collector from watching.
    #[test]
    fn an_old_journal_that_cannot_be_read_is_reported() {
        let bench = Bench::new();
        bench.write(0, &[trade(-60, 100)]);
        let (watcher, inbox) = bench.watcher();
        std::fs::remove_dir_all(bench.root.path().join(LINES[0])).unwrap();
        assert_eq!(watcher.history(inbox.tails, &bench.notices).count(), 0);
        assert!(bench.failures().contains("read the journal"), "{}", bench.failures());
    }

    #[test]
    fn the_connection_that_is_behind_is_asked_to_reconnect_once() {
        let bench = Bench::new();
        let (watcher, _inbox) = bench.watcher();
        let kicks = LINES.map(|endpoint| watcher.wire(endpoint).unwrap().kick);
        assert!(watcher.wire("binance_usdm_market_ws").is_none());
        let asked = || [kicks[0].take(1), kicks[1].take(1)];
        for line in [0, 1] {
            bench.take(&watcher, line, Tapped::Entry(up(0)));
        }
        bench.take(&watcher, 0, Tapped::Entry(trade(6, 1)));
        for s in 7..=20 {
            bench.take(&watcher, 0, Tapped::Quiet(at(s)));
            assert_eq!(asked(), [false, false], "{s}");
            bench.take(&watcher, 1, Tapped::Quiet(at(s)));
            assert_eq!(asked(), [false, s == 11], "{s}");
        }
        assert!(bench.failures().contains("okx_ws.b"), "{}", bench.failures());
        kicks[1].ask(1);
        assert!(!kicks[1].take(2), "it has been replaced already");
        assert_eq!(asked(), [false, false]);
    }

    #[test]
    fn a_watcher_that_is_too_slow_says_so() {
        let bench = Bench::new();
        let (watcher, _inbox) = bench.watcher();
        bench.take(&watcher, 1, Tapped::Missed);
        assert!(bench.failures().contains("too slow"), "{}", bench.failures());
    }
}
