//! The part of `tp status` about the day that is being collected: every connection of a running `tp run`.

use std::path::Path;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;
use tp_ops::live::{ExchangeStatus, LineStatus, LiveFile, LiveStatus};
use tp_schema::*;

/// Trades that are missing for longer than this need a look.
const REFILL_TAKES_NS: i64 = time::NS_PER_MINUTE;
/// How many streams are named.
const NAMED: usize = 4;

/// Prints nothing if `tp run` never stored anything in this directory. Returns whether everything is fine.
pub fn show(root: &Path, now: TsNs) -> Result<bool, String> {
    let status =
        LiveStatus::load(root).map_err(|e| format!("{}: {e}", root.join(LiveFile::NAME).display()))?;
    let Some(status) = status else { return Ok(true) };
    let (lines, is_fine) = describe(&status, now);
    say!("");
    lines.iter().for_each(|line| say!("{line}"));
    Ok(is_fine)
}

/// `tp collect` writes this file again every second while it receives. `tp run` has its status for that.
const COLLECTING: &str = "collecting";
const WRITE_EVERY: Duration = Duration::from_secs(1);
const IS_STALE: Duration = Duration::from_secs(5);

/// Does the work of `tp collect`, and lets others know that it receives into this directory.
pub fn while_collecting<T>(root: &Path, work: impl FnOnce() -> T) -> T {
    let path = root.join(COLLECTING);
    // If this cannot be written, the journals cannot either, and they say so.
    let write = || _ = std::fs::create_dir_all(root).and_then(|()| std::fs::write(&path, ""));
    write();
    let (end, ended) = mpsc::channel::<()>();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            while ended.recv_timeout(WRITE_EVERY) == Err(RecvTimeoutError::Timeout) {
                write();
            }
            let _ = std::fs::remove_file(root.join(COLLECTING));
        });
        let result = work();
        drop(end);
        result
    })
}

/// Fails with `why` while `tp run` or `tp collect` collects into this directory. A status that cannot be read says
/// nothing.
pub fn refuse_while_collecting(root: &Path, now: TsNs, why: &str) -> Result<(), String> {
    let written = std::fs::metadata(root.join(COLLECTING)).and_then(|file| file.modified());
    if written.is_ok_and(|at| at.elapsed().is_ok_and(|age| age < IS_STALE)) {
        return Err(format!("`tp collect` is collecting into {}. {why}", root.display()));
    }
    match LiveStatus::load(root) {
        Ok(Some(status)) if status.is_running(now) => {
            Err(format!("`tp run` is collecting into {}. {why}", root.display()))
        }
        _ => Ok(()),
    }
}

pub const COLUMNS: [&str; 5] = ["connection", "state", "since", "behind", "last reconnect"];

/// The state of `tp run`.
pub struct View {
    pub head: String,
    /// One row for each connection.
    pub rows: Vec<[String; 5]>,
    pub notes: Vec<String>,
    pub is_fine: bool,
}

fn describe(status: &LiveStatus, now: TsNs) -> (Vec<String>, bool) {
    let View { head, rows, notes, is_fine } = view(status, now);
    let row = |[connection, state, since, behind, last]: [String; 5]| {
        format!("{connection:<26}  {state:<5}  {since:<10} {behind:>6}  {last}").trim_end().to_string()
    };
    let names = (!rows.is_empty()).then(|| COLUMNS.map(String::from));
    let rows = names.into_iter().chain(rows).map(row);
    (std::iter::once(head).chain(rows).chain(notes).collect(), is_fine)
}

pub fn view(status: &LiveStatus, now: TsNs) -> View {
    if !status.is_running(now) {
        let head = format!("tp run: not running since {}", status.ts);
        return View { head, rows: Vec::new(), notes: Vec::new(), is_fine: false };
    }
    let head = format!("tp run: collecting since {}", status.started);
    let row = |cells: [&str; 5]| cells.map(String::from);
    let (mut rows, mut notes) = (Vec::new(), Vec::new());
    let mut is_fine = true;
    for exchange in &status.exchanges {
        for line in &exchange.lines {
            let time = |ts| short_time(ts, status.ts);
            let name = name(exchange.venue, line);
            let last = line.last_break.as_ref();
            rows.push(match line.heard {
                // The journal is late, or the watcher is.
                Some(heard) if status.ts.since(heard) > LiveStatus::STALE_NS => {
                    is_fine = false;
                    row([&name, "?", &time(heard), "-", "nothing is known since then"])
                }
                _ if line.up => {
                    let behind = format!("{}s", line.behind_ns / time::NS_PER_S);
                    let last = last.map_or(String::new(), |b| format!("{} {}", time(b.ts), b.reason));
                    row([&name, "up", &time(line.since), &behind, &last])
                }
                _ => {
                    let why = last.map_or("not connected yet", |b| &b.reason);
                    row([&name, "DOWN", &time(line.since), "-", why])
                }
            });
        }
    }
    let exchanges = &status.exchanges;
    let without: Vec<_> = exchanges.iter().flat_map(|e| &e.without_connection).collect();
    let streams: usize = exchanges.iter().map(|e| e.streams).sum();
    notes.push(format!(
        "streams with a connection: {} of {streams}{}",
        streams - without.len(),
        named(&without)
    ));
    let no_book: Vec<_> = exchanges.iter().flat_map(|e| &e.without_book).collect();
    if !no_book.is_empty() {
        notes.push(format!("order books not known: {}", named(&no_book).trim_start_matches(", none for ")));
    }
    notes.push(trades(status));
    let missing_for =
        exchanges.iter().filter_map(|e| e.missing_since).map(|since| status.ts.since(since)).max();
    is_fine &= without.is_empty() && no_book.is_empty() && missing_for.is_none_or(|ns| ns <= REFILL_TAKES_NS);
    View { head, rows, notes, is_fine }
}

/// Such as `binance_usdm market  a`. The journal is called `binance_usdm_market_ws`.
fn name(venue: Venue, line: &LineStatus) -> String {
    let group = line.group.strip_prefix(venue.as_str()).unwrap_or(&line.group);
    let group = format!("{venue} {}", group.trim_end_matches("ws").trim_matches('_'));
    format!("{group:<23}  {}", char::from(b'a' + line.line))
}

/// The time of day, or the date if it is another day.
fn short_time(ts: TsNs, now: TsNs) -> String {
    if ts.day() != now.day() {
        return ts.day().to_string();
    }
    let (h, m, s) = ts.hms();
    format!("{h:02}:{m:02}:{s:02}")
}

fn named(without: &[&StreamKey]) -> String {
    let first: Vec<_> = without.iter().take(NAMED).map(ToString::to_string).collect();
    match (without.len(), without.len().saturating_sub(NAMED)) {
        (0, _) => String::new(),
        (_, 0) => format!(", none for {}", first.join(", ")),
        (_, more) => format!(", none for {} and {more} more", first.join(", ")),
    }
}

fn trades(status: &LiveStatus) -> String {
    let sum = |of: fn(&ExchangeStatus) -> u64| status.exchanges.iter().map(of).sum::<u64>();
    let mut text = format!("missing trades being requested: {}", sum(|e| e.requested_trades));
    let given_up = sum(|e| e.given_up_trades);
    if given_up > 0 {
        text += &format!(", given up today: {given_up}");
    }
    if let Some(last) = status.exchanges.iter().filter_map(|e| e.last_refill).max_by_key(|r| r.ts) {
        let seconds = last.took_ns as f64 / 1e9;
        text +=
            &format!(", last: {}, {} trades, {seconds:.1} s", short_time(last.ts, status.ts), last.trades);
    }
    text
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use tp_ops::live::{Break, LastRefill};

    fn at(text: &str) -> TsNs {
        let (day, time) = text.split_once(' ').unwrap();
        let hms: Vec<i64> = time.split(':').map(|n| n.parse().unwrap()).collect();
        day.parse::<UtcDay>().unwrap().start().plus_s(hms[0] * 3_600 + hms[1] * 60 + hms[2])
    }

    const NOW: &str = "2026-01-05 14:20:30";

    /// Both lines of Binance trades are up, and one of the two lines of OKX.
    fn status() -> LiveStatus {
        let line = |group: &str, line, since, last_break: Option<(&str, &str)>| LineStatus {
            group: group.into(),
            line,
            up: true,
            since: at(since),
            heard: Some(at(NOW)),
            behind_ns: 0,
            last_break: last_break.map(|(ts, reason)| Break { ts: at(ts), reason: reason.into() }),
        };
        let exchange = |venue, lines, streams| ExchangeStatus {
            venue,
            lines,
            streams,
            without_connection: vec![],
            without_book: vec![],
            requested_trades: 0,
            given_up_trades: 0,
            missing_since: None,
            last_refill: None,
        };
        let renewed = "renewed before the exchange closes it";
        let reset = "connection reset by peer";
        let binance = vec![
            line("binance_usdm_market_ws", 0, "2026-01-03 09:00:00", None),
            line("binance_usdm_market_ws", 1, "2026-01-05 12:30:01", Some(("2026-01-05 12:30:00", renewed))),
        ];
        let down = LineStatus {
            up: false,
            ..line("okx_ws", 1, "2026-01-05 14:20:03", Some(("2026-01-05 14:20:20", reset)))
        };
        let okx = vec![line("okx_ws", 0, "2026-01-05 02:11:40", None), down];
        LiveStatus {
            ts: at(NOW),
            started: at("2026-01-03 09:00:00"),
            ended: false,
            exchanges: vec![exchange(Venue::BinanceUsdm, binance, 2), exchange(Venue::Okx, okx, 6)],
        }
    }

    #[test]
    fn every_connection_has_a_line() {
        let mut status = status();
        status.exchanges[1].lines[0].behind_ns = 3_400_000_000;
        status.exchanges[1].last_refill =
            Some(LastRefill { ts: at("2026-01-05 14:02:11"), trades: 3, took_ns: 840_000_000 });
        let (lines, is_fine) = describe(&status, at(NOW).plus_s(1));
        assert!(is_fine, "one connection is enough");
        assert_eq!(
            lines,
            [
                "tp run: collecting since 2026-01-03T09:00:00.000Z",
                "connection                  state  since      behind  last reconnect",
                "binance_usdm market      a  up     2026-01-03     0s",
                "binance_usdm market      b  up     12:30:01       0s  12:30:00 renewed before the exchange closes it",
                "okx                      a  up     02:11:40       3s",
                "okx                      b  DOWN   14:20:03        -  connection reset by peer",
                "streams with a connection: 8 of 8",
                "missing trades being requested: 0, last: 14:02:11, 3 trades, 0.8 s",
            ]
        );
    }

    #[test]
    fn what_needs_a_look_is_named() {
        let last = |change: &dyn Fn(&mut ExchangeStatus)| {
            let mut status = status();
            change(&mut status.exchanges[1]);
            let (mut lines, is_fine) = describe(&status, at(NOW));
            (lines.split_off(4), is_fine)
        };
        let (lines, is_fine) = last(&|okx| {
            let symbols = ["A-USDT", "B-USDT", "C-USDT"];
            let streams = symbols.map(|s| [Channel::Trades, Channel::Quotes].map(|c| (c, s)));
            let streams = streams.into_iter().flatten().map(|(c, s)| StreamKey::new(Venue::Okx, c, s));
            okx.without_connection = streams.collect();
        });
        assert!(!is_fine);
        assert_eq!(
            lines[2],
            "streams with a connection: 2 of 8, none for okx/trades/A-USDT, okx/quotes/A-USDT, okx/trades/B-USDT, \
             okx/quotes/B-USDT and 2 more"
        );
        for (missing_for, expected) in [(60, true), (61, false)] {
            let (lines, is_fine) = last(&|okx| {
                (okx.requested_trades, okx.given_up_trades) = (7, 2);
                okx.missing_since = Some(at(NOW).plus_s(-missing_for));
            });
            assert_eq!(lines[3], "missing trades being requested: 7, given up today: 2");
            assert_eq!(is_fine, expected);
        }
        // The collector still writes the file, but nothing about this connection has reached it.
        let (lines, is_fine) = last(&|okx| okx.lines[0].heard = Some(at("2026-01-05 14:20:03")));
        assert!(!is_fine);
        assert_eq!(
            lines[0],
            "okx                      a  ?      14:20:03        -  nothing is known since then"
        );
        let (lines, _) = last(&|okx| (okx.lines[1].last_break, okx.lines[1].heard) = (None, None));
        assert_eq!(lines[1], "okx                      b  DOWN   14:20:03        -  not connected yet");
    }

    /// `tp collect` was killed, so its file is still there.
    #[test]
    fn a_file_that_was_left_behind_stops_nobody() {
        let root = tempfile::tempdir().unwrap();
        let file = std::fs::File::create(root.path().join(COLLECTING)).unwrap();
        let is_refused = |age: Duration| {
            file.set_modified(std::time::SystemTime::now() - age).unwrap();
            refuse_while_collecting(root.path(), at(NOW), "Wait.").is_err()
        };
        assert!(is_refused(Duration::ZERO));
        assert!(!is_refused(IS_STALE));
    }

    #[test]
    fn status_says_when_nobody_is_collecting() {
        let root = tempfile::tempdir().unwrap();
        assert_eq!(show(root.path(), at(NOW)), Ok(true), "tp run was never used here");
        LiveFile::new(root.path(), at(NOW)).write(at(NOW), Vec::new).unwrap();
        assert_eq!(show(root.path(), at(NOW).plus_s(5)), Ok(true));
        assert_eq!(show(root.path(), at(NOW).plus_s(6)), Ok(false));
        let (lines, is_fine) = describe(&status(), at("2026-01-05 14:20:36"));
        assert_eq!(
            (lines.as_slice(), is_fine),
            (&["tp run: not running since 2026-01-05T14:20:30.000Z".into()][..], false)
        );
        let mut file = LiveFile::new(root.path(), at(NOW));
        file.write(at(NOW), Vec::new).unwrap();
        file.end(at(NOW).plus_ms(1)).unwrap();
        assert_eq!(show(root.path(), at(NOW).plus_ms(2)), Ok(false), "it said so itself");
        assert_eq!(refuse_while_collecting(root.path(), at(NOW).plus_ms(2), "Wait."), Ok(()));
        file.write(at(NOW).plus_s(10), Vec::new).unwrap();
        let refused = refuse_while_collecting(root.path(), at(NOW).plus_s(11), "Wait.").unwrap_err();
        assert_eq!(refused, format!("`tp run` is collecting into {}. Wait.", root.path().display()));
        assert_eq!(refuse_while_collecting(root.path(), at(NOW).plus_s(60), "Wait."), Ok(()));
        std::fs::write(root.path().join(LiveFile::NAME), "{").unwrap();
        assert_eq!(refuse_while_collecting(root.path(), at(NOW), "Wait."), Ok(()));
        assert!(show(root.path(), at(NOW)).unwrap_err().contains("live.json"));
    }
}
