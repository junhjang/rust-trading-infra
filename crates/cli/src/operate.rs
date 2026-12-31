//! Commands for stored days. They work directly on the directory left by the demo.

use crate::connections::refuse_while_collecting;
use crate::sources;
use crate::table::{self, clock, count, span};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::fs;
use std::path::Path;
use tp_collector::{ATTEMPT_TIMEOUT, Clock, DEFAULT_CAP_NS, SystemClock};
use tp_journal::{DayFiles, group_and_line, list_days};
use tp_ops::{Completeness, DayStatus, FundingVerdict, Incident, refill_endpoint};
use tp_quality::{MinuteVerdict, load_backfill};
use tp_schema::*;
use tp_store::{Catalog, CloseOutcome, CloseRequest, Dataset, NotReady, SourceDay, close_day};

/// A running collector leaves an entry at least this often: data, the answer to a ping, or the end of a connection.
/// The longest wait is between two failed attempts to connect: the longest pause and the attempt itself, and a
/// few seconds more.
pub const QUIET_NS: i64 = DEFAULT_CAP_NS + ATTEMPT_TIMEOUT.as_nanos() as i64 + 5 * time::NS_PER_S;

pub fn bars_endpoint(venue: Venue) -> String {
    format!("{venue}_bars")
}

pub fn backfill_endpoint(venue: Venue) -> String {
    format!("{venue}_backfill")
}

pub fn instruments_endpoint(venue: Venue) -> String {
    format!("{venue}_instruments")
}

pub fn endpoints_of(names: &[String]) -> Vec<&str> {
    names.iter().map(String::as_str).collect()
}

/// Market data journals of an exchange. More than one if it splits channels by connection,
/// such as `binance_usdm_market_ws`, or if there are two connections for each, such as `okx_ws` and `okx_ws.b`.
pub fn ws_endpoints(journal: &Path, venue: Venue) -> Result<Vec<String>, String> {
    let mut found = Vec::new();
    if journal.exists() {
        for entry in fs::read_dir(journal).map_err(text)? {
            let name = entry.map_err(text)?.file_name().to_string_lossy().into_owned();
            if name.starts_with(&format!("{venue}_")) && group_and_line(&name).0.ends_with("_ws") {
                found.push(name);
            }
        }
    }
    found.sort();
    Ok(found)
}

fn text(e: impl Display) -> String {
    e.to_string()
}

/// Closes a day, again if needed. Changes nothing if the result is the same as before. With `seal`, a day that
/// was cut off counts as finished.
pub fn close(root: &Path, venue: Venue, day: UtcDay, seal: bool) -> Result<bool, String> {
    let before = Catalog::new(root.join("store")).manifest(Dataset::Market, venue, day).map_err(text)?;
    let endpoints = ws_endpoints(&root.join("journal"), venue)?;
    let endpoints = endpoints_of(&endpoints);
    if seal {
        let now = SystemClock.now();
        if day >= now.day() {
            let why = format!(
                "It is still writing {day}, and closes it itself: `tp run` after midnight UTC, `tp collect` at its end."
            );
            refuse_while_collecting(root, now, &why)?;
        }
        for endpoint in &endpoints {
            let files = DayFiles::new(&root.join("journal"), endpoint, day);
            if !files.is_sealed() && !files.segments().map_err(text)?.is_empty() {
                files.write_seal().map_err(text)?;
            }
        }
    }
    let request = CloseRequest {
        journal_root: &root.join("journal"),
        store_root: &root.join("store"),
        endpoints: &endpoints,
        venue,
        day,
        quiet_ns: QUIET_NS,
    };
    let report = match close_day(&request).map_err(text)? {
        CloseOutcome::Closed(report) => report,
        CloseOutcome::NotReady(NotReady::NotSealed) => {
            say!(
                "{venue} {day}: still being collected. If the collector is gone, add --seal to close what is there."
            );
            return Ok(false);
        }
        CloseOutcome::NotReady(NotReady::PreviousDayNotClosed(before)) => {
            say!("{venue} {day}: continues from {before}, close that day first");
            return Ok(false);
        }
        CloseOutcome::NotReady(NotReady::RawDeleted) => {
            say!(
                "{venue} {day}: raw messages of this day have been deleted, so it cannot be rebuilt. The stored day \
                 is unchanged."
            );
            return Ok(false);
        }
        CloseOutcome::NotReady(NotReady::NoJournal) => {
            let mut days = BTreeSet::new();
            for endpoint in request.endpoints {
                days.extend(list_days(request.journal_root, endpoint).map_err(text)?);
            }
            let days: Vec<_> = days.iter().map(ToString::to_string).collect();
            say!("{venue} {day}: no raw journal. Days with a raw journal: {}", days.join(" "));
            return Ok(false);
        }
    };
    let revision = report.manifest.revision;
    let verdict = match before {
        Some(before) if before == report.manifest => "unchanged",
        Some(_) => "changed, see \"changes\" in the manifest",
        None => "closed for the first time",
    };
    say!("{venue} {day} revision {revision}: {verdict}");
    say!("{} rows, {} unparsed", report.stats.records, report.stats.unparsed);
    let recovered = store_recovered(root, venue, day)?;
    if recovered > 0 {
        say!("{recovered} recovered trades");
    }
    if let Some(damage) = report.manifest.damage() {
        say!("{damage}");
    }
    Ok(true)
}

/// Stores the trades that both connections had missed and that were requested then. Returns how many there are.
fn store_recovered(root: &Path, venue: Venue, day: UtcDay) -> Result<usize, String> {
    let (journal, catalog) = (root.join("journal"), Catalog::new(root.join("store")));
    let gaps = catalog.gaps(venue, day).map_err(text)?.unwrap_or_default();
    let (refill, backfill) = (refill_endpoint(venue), backfill_endpoint(venue));
    let found = load_backfill(&journal, &refill, &backfill, venue, day, gaps).map_err(text)?;
    let recovered = found.trades.values().map(BTreeMap::len).sum();
    found.store(&catalog, venue, day).map_err(text)?;
    Ok(recovered)
}

/// Prints what interrupted the collection of a day.
pub fn incidents(root: &Path, venue: Venue, day: UtcDay) -> Result<bool, String> {
    let Some(status) = DayStatus::load(&root.join("store"), venue, day).map_err(text)? else {
        say!("{venue} {day}: not checked yet. `tp run` does that after the day has ended.");
        return Ok(false);
    };
    let Some(completeness) = status.completeness else {
        say!("{venue} {day}: checked by an older version, which did not store the incidents.");
        return Ok(false);
    };
    print_incidents(&completeness);
    Ok(true)
}

/// `n` trades, or more if that is not all of them.
fn at_least(n: u64, is_all: bool) -> String {
    match n {
        _ if is_all => count(n),
        0 => "unknown".into(),
        _ => format!("{} or more", count(n)),
    }
}

fn some(symbols: &[&Symbol]) -> String {
    match symbols {
        [first, _, ..] => format!("{first} and {} more", symbols.len() - 1),
        _ => symbols.iter().map(ToString::to_string).collect(),
    }
}

/// Streams that did not deliver a row all day, one line for each channel.
fn silent(of: &Completeness) -> Vec<String> {
    let channels = [
        (Channel::Trades, "no trades"),
        (Channel::Quotes, "no quotes"),
        (Channel::Depth, "no order book"),
        (Channel::Marks, "no mark prices"),
        (Channel::Funding, "no funding rates"),
    ];
    channels
        .into_iter()
        .filter_map(|(channel, what)| {
            let symbols: Vec<&Symbol> = of
                .silent
                .iter()
                .filter(|stream| stream.channel == channel)
                .map(|stream| &stream.symbol)
                .collect();
            (!symbols.is_empty()).then(|| format!("{what} arrived for {}", some(&symbols)))
        })
        .collect()
}

/// What is alerted about a day: its problems, and the streams that sent nothing all day.
pub fn alerts(status: &DayStatus) -> Vec<String> {
    let mut found = status.problems();
    found.extend(status.completeness.iter().flat_map(silent));
    found
}

pub const INCIDENT_COLUMNS: [&str; 6] = ["from", "for", "what", "trades missed", "recovered", "quotes"];

pub fn incident_cells(i: &Incident) -> [String; 6] {
    let missed = at_least(i.missed_trades, !i.uncounted);
    let recovered = match i.recovered_after_ns {
        Some(ns) => format!("{} in {}", count(i.recovered_trades), span(ns)),
        None => count(i.recovered_trades),
    };
    let quotes = match i.no_quote_ns {
        0 => "complete".into(),
        ns => format!("none for {}", span(ns)),
    };
    // It began on an earlier day, and only its part on this day counts here.
    let before = match i.began {
        Some(began) if i.from.day().0 - began.day().0 > 1 => format!(", since {}", began.day()),
        Some(_) => ", since the day before".into(),
        None => String::new(),
    };
    [clock(i.from), span(i.to.since(i.from)), i.what() + &before, missed, recovered, quotes]
}

pub fn print_incidents(of: &Completeness) {
    let names = INCIDENT_COLUMNS.map(String::from);
    if !of.incidents.is_empty() {
        let rows: Vec<_> = std::iter::once(names).chain(of.incidents.iter().map(incident_cells)).collect();
        table::print(&rows, [true, false, true, false, false, true]);
    }
    let mut end = match of.incidents.len() {
        0 => "No incidents.".to_string(),
        1 => "1 incident.".into(),
        n => format!("{n} incidents."),
    };
    if of.covered_breaks > 0 {
        let times = if of.covered_breaks == 1 { "time" } else { "times" };
        end += &format!(
            " Another {} {times}, one of two connections was gone while the other one was up.",
            count(of.covered_breaks)
        );
    }
    say!("{end}");
    for line in silent(of) {
        say!("{line}.");
    }
    if let Some(since) = of.open_since {
        say!(
            "Nothing came in after {} until the end of the day. This counts on the day on which it ends.",
            clock(since)
        );
    }
}

/// Checks the hash of every file listed in the manifests.
pub fn verify(root: &Path) -> Result<bool, String> {
    let catalog = Catalog::new(root.join("store"));
    let (mut files, mut broken) = (0, 0);
    for dataset in Dataset::ALL {
        for venue in Venue::ALL {
            for day in catalog.days(dataset, venue).map_err(text)? {
                let Some(manifest) = catalog.manifest(dataset, venue, day).map_err(text)? else { continue };
                files += manifest.files.len();
                if let Err(e) = catalog.verify(&manifest) {
                    say!("{e}");
                    broken += 1;
                }
            }
        }
    }
    for day in SourceDay::all(catalog.root()).map_err(text)? {
        files += usize::from(day.file.is_some());
        if let Err(e) = day.verify(catalog.root()) {
            say!("{e}");
            broken += 1;
        }
    }
    say!("{files} files checked, {broken} days with mismatches");
    Ok(files > 0 && broken == 0)
}

const COLUMNS: [&str; 10] = [
    "exchange",
    "day",
    "collected",
    "trades",
    "recovered",
    "lost",
    "no quotes",
    "bars = official",
    "delay p50 / p99",
    "notes",
];

/// What there is to say about one day of an exchange.
pub struct DayLine {
    pub venue: Venue,
    pub day: UtcDay,
    /// The columns from `collected` to `delay p50 / p99`.
    pub cells: [String; 7],
    pub notes: String,
    /// `None` if the day is not checked yet.
    pub status: Option<DayStatus>,
}

/// Every stored day, and those that are being collected.
pub fn days(root: &Path) -> Result<Vec<DayLine>, String> {
    let (journal, store) = (root.join("journal"), root.join("store"));
    let catalog = Catalog::new(&store);
    let mut rows = Vec::new();
    // Rows of days that are not in the replica, and whether there is one.
    let (mut not_copied, mut has_replica) = (Vec::new(), false);
    for venue in Venue::ALL {
        let endpoints = ws_endpoints(&journal, venue)?;
        let closed = catalog.days(Dataset::Market, venue).map_err(text)?;
        let mut days: BTreeSet<UtcDay> = closed.iter().copied().collect();
        for endpoint in &endpoints {
            days.extend(list_days(&journal, endpoint).map_err(text)?);
        }
        for day in days {
            let has_later = closed.iter().any(|later| *later > day);
            let status = DayStatus::load(&store, venue, day).map_err(text)?;
            let (cells, notes) = match &status {
                Some(status) => {
                    has_replica |= status.replicated;
                    if !status.replicated {
                        not_copied.push(rows.len());
                    }
                    let mut notes = notes(status, has_later);
                    let closed_now =
                        catalog.manifest(Dataset::Market, venue, day).map_err(text)?.map(|m| m.revision);
                    if closed_now.is_some_and(|now| now != status.revision) {
                        notes.insert(0, "closed again since these numbers were made".into());
                    }
                    (cells(status, has_later), notes)
                }
                None => (Default::default(), vec![progress(&journal, &catalog, &endpoints, venue, day)?]),
            };
            rows.push(DayLine { venue, day, cells, notes: notes.join("; "), status });
        }
    }
    for row in not_copied.into_iter().filter(|_| has_replica) {
        let notes = &mut rows[row].notes;
        *notes += if notes.is_empty() { "not copied" } else { "; not copied" };
    }
    Ok(rows)
}

/// One line per day and exchange. It answers one question: is the data of this day complete?
pub fn status(root: &Path) -> Result<bool, String> {
    let (days, requested) = (days(root)?, SourceDay::all(&root.join("store")).map_err(text)?);
    if days.is_empty() && requested.is_empty() {
        say!("no data in {}", root.display());
        return Ok(false);
    }
    if !days.is_empty() {
        let row = |DayLine { venue, day, cells, notes, .. }: DayLine| {
            let [collected, trades, recovered, lost, no_quotes, bars, delay] = cells;
            let (venue, day) = (venue.to_string(), day.to_string());
            [venue, day, collected, trades, recovered, lost, no_quotes, bars, delay, notes]
        };
        let rows: Vec<_> =
            std::iter::once(COLUMNS.map(String::from)).chain(days.into_iter().map(row)).collect();
        table::print(&rows, [true, true, false, false, false, false, false, false, false, true]);
    }
    if !requested.is_empty() {
        sources::status(&requested);
    }
    Ok(true)
}

/// How complete a finished day is, in one line, with the names that the numbers have in the table.
pub fn in_one_line(status: &DayStatus) -> String {
    let named = COLUMNS[2..8].iter().zip(cells(status, false)).map(|(name, cell)| format!("{name} {cell}"));
    named.collect::<Vec<_>>().join(", ")
}

/// What there is to say about a day that is not checked yet.
fn progress(
    journal: &Path,
    catalog: &Catalog,
    endpoints: &[String],
    venue: Venue,
    day: UtcDay,
) -> Result<String, String> {
    if let Some(manifest) = catalog.manifest(Dataset::Market, venue, day).map_err(text)? {
        let rows = manifest.counts.get("records").copied().unwrap_or(0);
        return Ok(format!("{} rows, not checked", count(rows)));
    }
    for endpoint in endpoints {
        let files = DayFiles::new(journal, endpoint, day);
        if !files.is_sealed() && !files.segments().map_err(text)?.is_empty() {
            return Ok("in progress, checked after the day has ended".into());
        }
    }
    Ok("not checked yet".into())
}

/// The numbers of a day: `collected`, `trades`, `recovered`, `lost`, `no quotes`, `bars = official`, and the delay of
/// trades from the exchange to this machine.
/// `has_later` tells whether a later day is closed. Some missing trades are known only then.
fn cells(status: &DayStatus, has_later: bool) -> [String; 7] {
    let of = |have: u64, all: u64| format!("{} of {}", count(have), count(all));
    let minutes = |v| u64::from(status.minutes.get(&v).copied().unwrap_or(0));
    let equal = minutes(MinuteVerdict::Match);
    let bars = match equal + minutes(MinuteVerdict::ExplainedByGap) + minutes(MinuteVerdict::Unexplained) {
        0 => "-".into(),
        all => of(equal, all),
    };
    let [mut collected, mut trades, mut recovered, mut lost, mut no_quotes] = ["-"; 5].map(String::from);
    if let Some(completeness) = &status.completeness {
        collected = span(completeness.collected_ns());
        if !completeness.collected.is_empty() {
            let have = completeness.received_trades + status.backfilled_trades;
            let missing = status.missing_trades - status.backfilled_trades;
            let later = !completeness.counted_later.is_empty() && !has_later;
            let is_known = completeness.uncounted.is_empty() && !later;
            trades = if is_known { of(have, have + missing) } else { count(have) };
            recovered = count(status.backfilled_trades);
            lost = at_least(missing, is_known);
            no_quotes = span(completeness.no_quote_ns);
        }
    }
    let delay = match (status.trade_delay.p50_ns, status.trade_delay.p99_ns) {
        (Some(p50), Some(p99)) => format!("{} / {}", table::delay(p50), table::delay(p99)),
        _ => "-".into(),
    };
    [collected, trades, recovered, lost, no_quotes, bars, delay]
}

/// What a person should look at, and what the numbers leave out.
fn notes(status: &DayStatus, has_later: bool) -> Vec<String> {
    let mut notes = status.problems();
    if let Some(differs) = status.fundings.get(&FundingVerdict::Differs) {
        let all: u32 = status.fundings.values().sum();
        let by = status.funding_gap.map_or(String::new(), |gap| format!(", by up to {gap}"));
        notes.push(format!("{differs} of {all} streamed funding rates differ from the settled ones{by}"));
    }
    let Some(completeness) = &status.completeness else {
        notes.push("checked by an older version".into());
        return notes;
    };
    let started = completeness.collected.first().map_or(status.day.start(), |(from, _)| *from);
    let stopped = completeness.collected.last().map_or(status.day.start(), |(_, to)| *to);
    // Connections do not start and end at the same moment.
    let (soon, late) = (started.plus_s(60), stopped.plus_s(-60));
    let mut parts: BTreeMap<String, Vec<&Symbol>> = BTreeMap::new();
    for (symbol, (from, to)) in &completeness.part_of_day {
        let part = match (*from > soon, *to < late) {
            _ if from == to => "without trades or quotes".into(),
            (true, true) => format!("only from {} to {}", clock(*from), clock(*to)),
            (true, false) => format!("only from {}", clock(*from)),
            (false, true) => format!("only until {}", clock(*to)),
            (false, false) => continue,
        };
        parts.entry(part).or_default().push(symbol);
    }
    notes.extend(parts.iter().map(|(part, symbols)| format!("{} {part}", some(symbols))));
    notes.extend(silent(completeness));
    let silent_trades: BTreeSet<&Symbol> =
        completeness.silent.iter().filter(|s| s.channel == Channel::Trades).map(|s| &s.symbol).collect();
    let symbols: Vec<_> = completeness.uncounted.iter().filter(|s| !silent_trades.contains(s)).collect();
    if !symbols.is_empty() {
        notes.push(format!("not known how many trades {} missed", some(&symbols)));
    }
    if let Some(since) = completeness.counted_later.values().min() {
        let symbols: Vec<_> = completeness.counted_later.keys().collect();
        let since = clock(*since);
        notes.push(format!("trades that {} missed after {since} count on a later day", some(&symbols)));
    } else if has_later && stopped < status.day.end() {
        notes.push(format!("trades missed after {} count on a later day", clock(stopped)));
    }
    notes
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::connections::while_collecting;
    use tp_journal::{JournalConfig, JournalWriter};
    use tp_ops::live::LiveFile;
    use tp_quality::ShapeReport;

    /// Closes a day on which the exchange answered pings every 20 seconds until `last` seconds before midnight.
    /// Returns whether a gap goes up to midnight.
    fn gap_at_midnight(last: i64) -> bool {
        let root = tempfile::tempdir().unwrap();
        let day: UtcDay = "2026-01-05".parse().unwrap();
        let mut writer = JournalWriter::new(&root.path().join("journal"), "okx_ws", JournalConfig::default());
        let stream = StreamKey::new(Venue::Okx, Channel::Quotes, "BTC-USDT-SWAP");
        let start = SignalKind::ProcessStart { streams: vec![stream] };
        let first = [start, SignalKind::Connected { conn: 1 }].map(|kind| (last + 600, kind));
        let alive = (0..=30).rev().map(|n| (last + 20 * n, SignalKind::Alive { conn: 1 }));
        for (before_midnight, kind) in first.into_iter().chain(alive) {
            let ts_recv = day.end().plus_s(-before_midnight);
            writer.append(&JournalEntry::Signal(Signal { ts_recv, kind })).unwrap();
        }
        writer.seal_day().unwrap();
        assert!(close(root.path(), Venue::Okx, day, false).unwrap());
        let gaps = Catalog::new(root.path().join("store")).gaps(Venue::Okx, day).unwrap().unwrap();
        gaps.iter().any(|g| g.to == day.end())
    }

    #[test]
    fn a_day_that_is_still_written_is_not_sealed() {
        let root = tempfile::tempdir().unwrap();
        let journal = root.path().join("journal");
        let now = SystemClock.now();
        let (today, before) = (now.day().next(), now.day().prev());
        for day in [before, today] {
            let mut writer = JournalWriter::new(&journal, "okx_ws", JournalConfig::default());
            let kind = SignalKind::ProcessStart { streams: vec![] };
            writer.append(&JournalEntry::Signal(Signal { ts_recv: day.start(), kind })).unwrap();
        }
        let seal = DayFiles::new(&journal, "okx_ws", before).dir().join("SEALED.json");
        fs::remove_file(seal).unwrap();
        let mut live = LiveFile::new(root.path(), now);
        live.write(now.plus_s(3_600), Vec::new).unwrap();
        assert_eq!(close(root.path(), Venue::Okx, before, true), Ok(true), "a day that is over");
        let refused = close(root.path(), Venue::Okx, today, true).unwrap_err();
        assert!(
            refused.contains("`tp run` is collecting") && refused.contains("after midnight"),
            "{refused}"
        );
        assert_eq!(close(root.path(), Venue::Okx, today, false), Ok(false), "nothing was sealed");
        live.end(now).unwrap();
        let refused = while_collecting(root.path(), || close(root.path(), Venue::Okx, today, true));
        assert!(refused.unwrap_err().contains("`tp collect` is collecting"));
        assert_eq!(close(root.path(), Venue::Okx, today, true), Ok(true));
    }

    /// The network is gone. The collector tries again after its longest pause, and each attempt fails after the
    /// time it is given.
    #[test]
    fn a_collector_that_cannot_connect_for_hours_still_runs() {
        let root = tempfile::tempdir().unwrap();
        let day: UtcDay = "2026-01-05".parse().unwrap();
        let mut writer = JournalWriter::new(&root.path().join("journal"), "okx_ws", JournalConfig::default());
        let stream = StreamKey::new(Venue::Okx, Channel::Quotes, "BTC-USDT-SWAP");
        let signal = |ts_recv, kind| JournalEntry::Signal(Signal { ts_recv, kind });
        writer.append(&signal(day.start(), SignalKind::ProcessStart { streams: vec![stream] })).unwrap();
        writer.append(&signal(day.start(), SignalKind::Connected { conn: 1 })).unwrap();
        let attempt_ns = DEFAULT_CAP_NS + ATTEMPT_TIMEOUT.as_nanos() as i64;
        let mut ts_recv = day.start();
        while ts_recv < day.end().plus_ns(-attempt_ns) {
            ts_recv = ts_recv.plus_ns(attempt_ns);
            writer
                .append(&signal(ts_recv, SignalKind::Disconnected { conn: 1, reason: "no network".into() }))
                .unwrap();
        }
        writer.seal_day().unwrap();
        let endpoints = ["okx_ws"];
        let request = CloseRequest {
            journal_root: &root.path().join("journal"),
            store_root: &root.path().join("store"),
            endpoints: &endpoints,
            venue: Venue::Okx,
            day,
            quiet_ns: QUIET_NS,
        };
        let Ok(CloseOutcome::Closed(report)) = close_day(&request) else { panic!("not closed") };
        assert_eq!(report.collected, [(day.start(), day.end())]);
    }

    #[test]
    fn journals_of_both_connections_have_market_data() {
        let journal = tempfile::tempdir().unwrap();
        for name in ["okx_ws.b", "okx_ws", "okx_bars", "okx_backfill", "binance_usdm_market_ws"] {
            fs::create_dir(journal.path().join(name)).unwrap();
        }
        assert_eq!(ws_endpoints(journal.path(), Venue::Okx).unwrap(), ["okx_ws", "okx_ws.b"]);
    }

    /// A quiet connection is silent for up to 30 seconds. Whatever is silent for longer has died.
    #[test]
    fn a_crash_shortly_before_midnight_is_a_gap_and_a_quiet_connection_is_not() {
        assert_eq!([30, 50].map(gap_at_midnight), [false, true]);
    }

    #[test]
    fn a_stream_without_rows_is_alerted_whatever_its_usual_number_of_rows() {
        let quotes = StreamKey::new(Venue::Okx, Channel::Quotes, "BTC-USDT-SWAP");
        let day = status_with(0, |c| _ = c.silent.insert(quotes.clone()));
        assert_eq!(alerts(&day), ["no quotes arrived for BTC-USDT-SWAP"]);
        assert_eq!(alerts(&status_with(0, |_| {})), [""; 0]);
    }

    /// Trades of a day from 9 to 24 o'clock, of which 30 were missed and `recovered` arrived later.
    fn status_with(recovered: u64, change: impl FnOnce(&mut Completeness)) -> DayStatus {
        let day: UtcDay = "2026-01-05".parse().unwrap();
        let mut completeness = Completeness {
            collected: vec![(day.start().plus_s(9 * 3_600), day.end())],
            received_trades: 84_573,
            no_quote_ns: 328 * time::NS_PER_S,
            ..Default::default()
        };
        change(&mut completeness);
        let minutes = [(MinuteVerdict::Match, 2_550), (MinuteVerdict::ExplainedByGap, 1)];
        DayStatus {
            venue: Venue::Okx,
            day,
            revision: 1,
            rows: 1,
            unparsed: 0,
            damage: None,
            completeness: Some(completeness),
            missing_trades: 30,
            backfilled_trades: recovered,
            trade_delay: tp_telemetry::LatencySummary {
                count: 84_573,
                p50_ns: Some(20_000_000),
                p99_ns: Some(171_200_000),
                ..Default::default()
            },
            minutes: minutes.into_iter().chain([(MinuteVerdict::Unknown, 540)]).collect(),
            fundings: BTreeMap::new(),
            funding_gap: None,
            unusable: BTreeMap::new(),
            format: ShapeReport { passed: true, problems: vec![] },
            shape: Default::default(),
            tables: BTreeMap::new(),
            replicated: false,
        }
    }

    #[test]
    fn the_first_table_names_lost_and_recovered_trades() {
        let (bars, delay) = ("2,550 of 2,551", "20.0 ms / 171 ms");
        let all = status_with(30, |_| {});
        assert_eq!(cells(&all, false), ["15h 00m", "84,603 of 84,603", "30", "0", "5m 28s", bars, delay]);
        let some = status_with(28, |_| {});
        assert_eq!(cells(&some, false), ["15h 00m", "84,601 of 84,603", "28", "2", "5m 28s", bars, delay]);
        assert!(notes(&some, true).is_empty());
        assert_eq!(
            in_one_line(&some),
            "collected 15h 00m, trades 84,601 of 84,603, recovered 28, lost 2, no quotes 5m 28s, \
             bars = official 2,550 of 2,551"
        );
    }

    #[test]
    fn what_is_not_known_is_not_shown_as_zero() {
        let counts = |status: &DayStatus, has_later| {
            let [_, trades, recovered, lost, ..] = cells(status, has_later);
            [trades, recovered, lost]
        };
        let uncounted = status_with(30, |c| c.uncounted = ["BTCUSDT".into()].into());
        assert_eq!(counts(&uncounted, true), ["84,603", "30", "unknown"]);
        assert_eq!(notes(&uncounted, true), ["not known how many trades BTCUSDT missed"]);
        let more = status_with(28, |c| c.uncounted = ["BTCUSDT".into()].into());
        assert_eq!(counts(&more, true), ["84,601", "28", "2 or more"]);

        let ten_to_midnight = uncounted.day.end().plus_s(-600);
        let symbols = ["BTCUSDT", "ETHUSDT", "XYZUSDT"].map(|s| (s.into(), ten_to_midnight));
        let later = status_with(30, |c| c.counted_later = symbols.into());
        assert_eq!(counts(&later, false), ["84,603", "30", "unknown"]);
        assert_eq!(counts(&later, true), ["84,603 of 84,603", "30", "0"]);
        let note = "trades that BTCUSDT and 2 more missed after 23:50:00 count on a later day";
        assert_eq!(notes(&later, true), [note]);

        let stopped = status_with(30, |c| c.collected[0].1 = ten_to_midnight);
        assert_eq!(notes(&stopped, true), ["trades missed after 23:50:00 count on a later day"]);
        assert!(notes(&stopped, false).is_empty());

        let silent = status_with(0, |c| c.collected.clear());
        assert_eq!(cells(&silent, true)[..5], ["0s", "-", "-", "-", "-"]);
        let old = DayStatus { completeness: None, ..silent };
        assert_eq!(cells(&old, true)[..5], ["-"; 5]);
    }

    #[test]
    fn a_symbol_that_was_not_there_all_day_is_named() {
        let part = |symbol: &str, from: i64, to: i64| {
            let status = status_with(30, |c| {
                let day = c.collected[0].1.plus_ns(-1).day();
                let times = [from, to].map(|minute| day.start().plus_s(60 * minute));
                c.part_of_day = [(symbol.into(), times.into())].into();
            });
            notes(&status, true).join("; ")
        };
        assert_eq!(part("BTCUSDT", 9 * 60 + 1, 24 * 60), "");
        assert_eq!(part("ETHUSDT", 14 * 60, 24 * 60), "ETHUSDT only from 14:00:00");
        assert_eq!(part("ETHUSDT", 9 * 60, 14 * 60), "ETHUSDT only until 14:00:00");
        assert_eq!(part("ETHUSDT", 10 * 60, 14 * 60), "ETHUSDT only from 10:00:00 to 14:00:00");
        assert_eq!(part("ETHUSDT", 24 * 60, 24 * 60), "ETHUSDT without trades or quotes");
    }
}
