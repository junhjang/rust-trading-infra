//! `tp dashboard`: what `tp status` and `tp incidents` show, as pages in the browser.
//!
//! Each request makes its page anew from the stored files, so there is nothing to keep up to date. It only reads, and
//! collecting does not notice whether it runs. The pages have no scripts, and only this machine can open them.

use crate::connections::{self, View};
use crate::notices;
use crate::operate::{self, DayLine, INCIDENT_COLUMNS};
use crate::table::{clock, count, span};
use crate::{sources, stop};
use std::fmt::Write as _;
use std::io::{Read, Write as _};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::path::Path;
use std::time::Duration;
use tp_collector::{Clock, SystemClock};
use tp_ops::DayStatus;
use tp_ops::live::LiveStatus;
use tp_schema::*;
use tp_store::{Catalog, SourceDay};

/// The page loads itself again after this many seconds.
const AGAIN_AFTER_S: u32 = 10;
/// The newest days that are shown. Of requested data, these are the days of each source.
const DAYS: usize = 60;
/// A browser that connects and says nothing for this long is forgotten.
const PATIENCE: Duration = Duration::from_secs(5);
const LONGEST_REQUEST: usize = 16_384;
const STYLE: &str = include_str!("dashboard.css");

pub fn run(root: &Path, port: u16) -> Result<bool, String> {
    let wrong = |e: std::io::Error| format!("port {port}: {e}");
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).map_err(wrong)?;
    listener.set_nonblocking(true).map_err(wrong)?;
    let asked = stop::when_asked()?;
    say!("http://{} shows {}. Ctrl-C ends it.", listener.local_addr().map_err(wrong)?, root.display());
    while !asked() {
        match listener.accept() {
            Ok((stream, _)) => {
                let root = root.to_path_buf();
                // Browsers open connections that they may never use. Those must not hold up the others.
                std::thread::spawn(move || answer(stream, &root));
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(50))
            }
            Err(e) => {
                eprintln!("{}", wrong(e));
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    }
    Ok(true)
}

/// If the browser has gone away, nobody needs the answer.
fn answer(mut stream: TcpStream, root: &Path) -> std::io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(PATIENCE))?;
    stream.set_write_timeout(Some(PATIENCE))?;
    let (mut request, mut part) = (Vec::new(), [0; 1_024]);
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        let length = stream.read(&mut part)?;
        if length == 0 || request.len() > LONGEST_REQUEST {
            return Ok(());
        }
        request.extend(&part[..length]);
    }
    let (status, body) = respond(&String::from_utf8_lossy(&request), root, SystemClock.now());
    let length = body.len();
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {length}\r\n\
         Content-Security-Policy: default-src 'none'; style-src 'unsafe-inline'\r\nCache-Control: no-store\r\n\
         Connection: close\r\n\r\n{body}"
    )
}

/// The status and the page.
fn respond(request: &str, root: &Path, now: TsNs) -> (&'static str, String) {
    let mut lines = request.lines();
    let mut first = lines.next().unwrap_or_default().split(' ');
    let (method, path) = (first.next().unwrap_or_default(), first.next().unwrap_or_default());
    let host = lines.find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("host").then(|| value.trim())
    });
    // Another website could point its own name at this machine to read the page.
    let is_local = host.map(|host| host.rsplit_once(':').map_or(host, |(name, _)| name));
    if !matches!(is_local, Some("127.0.0.1" | "localhost")) {
        return ("403 Forbidden", page("Not allowed", None, "<p>Open it as http://127.0.0.1</p>"));
    }
    if method != "GET" {
        return (
            "405 Method Not Allowed",
            page("Not possible", None, "<p>These pages only show something.</p>"),
        );
    }
    let made = match path.trim_matches('/').split_once('/') {
        None if path == "/" => overview(root, now).map(Some),
        Some((venue, day)) => one_day(root, venue, day),
        None => Ok(None),
    };
    match made {
        Ok(Some(page)) => ("200 OK", page),
        Ok(None) => ("404 Not Found", page("Not found", None, "<p><a href=\"/\">All days</a></p>")),
        Err(why) => (
            "500 Internal Server Error",
            page("This cannot be shown", None, &format!("<p>{}</p>", safe(&why))),
        ),
    }
}

/// Text that cannot become a part of the page itself.
fn safe(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

fn page(title: &str, again_after_s: Option<u32>, body: &str) -> String {
    let again =
        again_after_s.map_or(String::new(), |s| format!("<meta http-equiv=\"refresh\" content=\"{s}\">"));
    format!(
        "<!DOCTYPE html>\n<html lang=\"en\"><head><meta charset=\"utf-8\">{again}\
         <meta name=\"viewport\" content=\"width=device-width\"><title>{title}</title><style>{STYLE}</style></head>\
         <body>{body}</body></html>\n",
        title = safe(title)
    )
}

/// A table of text. `numbers` tells which columns are aligned at the right.
fn table<const N: usize>(names: [&str; N], numbers: [bool; N], rows: &[[String; N]]) -> String {
    let class = |n: usize| match numbers[n] {
        true => " class=\"number\"",
        false if n + 1 == N => " class=\"words\"",
        false => "",
    };
    let line = |tag: &str, cells: [&str; N]| {
        let cells =
            cells.iter().enumerate().map(|(n, cell)| format!("<{tag}{}>{}</{tag}>", class(n), safe(cell)));
        format!("<tr>{}</tr>", cells.collect::<String>())
    };
    let rows: String = rows.iter().map(|row| line("td", row.each_ref().map(String::as_str))).collect();
    format!("<table>{}{rows}</table>", line("th", names))
}

fn tile(number: &str, what: &str) -> String {
    format!("<div class=\"tile\"><b>{}</b><span class=\"muted\">{}</span></div>", safe(number), safe(what))
}

/// All days, the connections and the alerts.
fn overview(root: &Path, now: TsNs) -> Result<String, String> {
    let live =
        LiveStatus::load(root).map_err(|e| e.to_string())?.map(|status| connections::view(&status, now));
    let mut alerts = notices::open_alerts(root)?;
    alerts.extend(notices::open_alerts(&root.join("sources"))?);
    let mut days = operate::days(root)?;
    days.sort_by_key(|line| (std::cmp::Reverse(line.day), line.venue));
    let requested = SourceDay::all(&root.join("store")).map_err(|e| e.to_string())?;
    let same_item = |a: &SourceDay, b: &SourceDay| (&a.source, &a.item) == (&b.source, &b.item);
    let newest = requested.chunk_by(same_item).rev().flat_map(|days| days.iter().rev().take(DAYS));
    let mut newest: Vec<_> = newest.collect();
    newest.sort_by_key(|one| std::cmp::Reverse(one.day));

    let is_fine = alerts.is_empty() && live.as_ref().is_none_or(|view| view.is_fine);
    let (state, class) = if is_fine { ("No open alerts", "state good") } else { ("Needs a look", "state") };
    let mut body = format!(
        "<header><h1>{}</h1><span class=\"{class}\">{state}</span><span class=\"muted\">{now}</span></header>",
        safe(&root.display().to_string())
    );
    let sum = |of: fn(&DayStatus) -> u64| count(days.iter().filter_map(|d| d.status.as_ref()).map(of).sum());
    let stored =
        |s: &DayStatus| s.completeness.as_ref().map_or(0, |c| c.received_trades) + s.backfilled_trades;
    body += "<div class=\"tiles\">";
    body += &tile(&count(days.len() as u64), "stored days, counted for each exchange");
    body += &tile(&sum(stored), "trades stored");
    body += &tile(&sum(|s| s.backfilled_trades), "of them missed at first, then recovered");
    body += &tile(&sum(|s| s.missing_trades - s.backfilled_trades), "trades lost");
    body += "</div>";

    if !alerts.is_empty() {
        let rows: Vec<_> = alerts.iter().map(|a| [a.ts.to_string(), a.key.clone(), a.text.clone()]).collect();
        let table = table(["since", "alert", "problem"], [false; 3], &rows);
        let _ = write!(body, "<section><h2>Alerts</h2>{table}</section>");
    }
    if let Some(View { head, rows, notes, .. }) = &live {
        let _ = write!(body, "<section><h2>{}</h2>", safe(head));
        if !rows.is_empty() {
            body += &table(connections::COLUMNS, [false, false, false, true, false], rows);
        }
        let notes: Vec<String> = notes.iter().map(|note| safe(note)).collect();
        let _ = write!(body, "<p class=\"legend\">{}</p></section>", notes.join("<br>"));
    }
    if !days.is_empty() {
        body += &day_table(&days);
    }
    if !requested.is_empty() {
        let rows: Vec<_> = newest.into_iter().map(sources::cells).collect();
        let table = table(sources::COLUMNS, [false, false, true, false], &rows);
        let _ = write!(body, "<section><h2>Requested data</h2>{table}</section>");
    }
    if days.is_empty() && requested.is_empty() {
        body += "<section>There is no data in this directory yet.</section>";
    }
    Ok(page("tp dashboard", Some(AGAIN_AFTER_S), &body))
}

fn day_table(days: &[DayLine]) -> String {
    let mut rows = String::new();
    for DayLine { venue, day, cells, notes, status } in days.iter().take(DAYS) {
        let _ = write!(rows, "<tr><td><a href=\"/{venue}/{day}\">{day}</a></td><td>{venue}</td>");
        let _ = write!(rows, "<td>{}</td>", status.as_ref().map(strip).unwrap_or_default());
        // How long it was collected is what the strip shows.
        for cell in &cells[1..] {
            let _ = write!(rows, "<td class=\"number\">{}</td>", safe(cell));
        }
        let _ = write!(rows, "<td class=\"words muted\">{}</td></tr>", safe(notes));
    }
    let names = ["trades", "recovered", "lost", "no quotes", "bars = official", "delay p50 / p99"];
    let names: String = names.iter().map(|name| format!("<th class=\"number\">{name}</th>")).collect();
    let more = match days.len().saturating_sub(DAYS) {
        0 => String::new(),
        more => format!("<p class=\"muted\">{more} older ones are in `tp status`.</p>"),
    };
    format!(
        "<section><h2>Days</h2><table><tr><th>day</th><th>exchange</th><th>00:00 to 24:00 UTC</th>{names}\
         <th>notes</th></tr>{rows}</table>{more}<p class=\"legend\"><span><i class=\"on\"></i>collected</span>\
         <span><i></i>interrupted</span><span><i class=\"track\"></i>not collected</span></p></section>"
    )
}

/// Minutes since the start of the day, which are the units of all drawings.
fn minute(day: UtcDay, ts: TsNs) -> f64 {
    (ts.since(day.start()) as f64 / time::NS_PER_MINUTE as f64).clamp(0.0, 1_440.0)
}

/// The day as one line: when it was collected, and when nothing or not everything arrived.
fn strip(status: &DayStatus) -> String {
    let mut marks = String::from("<rect class=\"track\" width=\"1440\" height=\"14\"/>");
    let mut mark = |class: &str, (from, to): (TsNs, TsNs), at_least: f64, says: &str| {
        let (x, end) = (minute(status.day, from), minute(status.day, to));
        let width = (end - x).max(at_least);
        let _ = write!(
            marks,
            "<rect class=\"{class}\" x=\"{x:.1}\" width=\"{width:.1}\" height=\"14\"><title>{}</title></rect>",
            safe(says)
        );
    };
    if let Some(completeness) = &status.completeness {
        for (from, to) in &completeness.collected {
            mark("on", (*from, *to), 4.0, &format!("collected from {} to {}", clock(*from), clock(*to)));
        }
        for incident in &completeness.incidents {
            let [from, long, what, missed, recovered, quotes] = operate::incident_cells(incident);
            let says = format!(
                "{from} for {long}: {what}. Trades missed {missed}, recovered {recovered}. Quotes {quotes}"
            );
            // Wide enough to be seen: most of them last seconds.
            mark("off", (incident.from, incident.to), 9.0, &says);
        }
    }
    format!("<svg class=\"strip\" viewBox=\"0 0 1440 14\" preserveAspectRatio=\"none\">{marks}</svg>")
}

/// The interruptions of one day, and the price of each symbol. `None` if there is no such page.
fn one_day(root: &Path, venue: &str, day: &str) -> Result<Option<String>, String> {
    let venue = Venue::ALL.into_iter().find(|v| v.as_str() == venue);
    let (Some(venue), Ok(day)) = (venue, day.parse::<UtcDay>()) else { return Ok(None) };
    let Some(line) = operate::days(root)?.into_iter().find(|line| (line.venue, line.day) == (venue, day))
    else {
        return Ok(None);
    };
    let mut body =
        format!("<header><h1>{venue} {day}</h1><a href=\"/\">All days</a></header>{}", day_table(&[line]));
    let status = DayStatus::load(&root.join("store"), venue, day).map_err(|e| e.to_string())?;
    if let Some(completeness) = status.and_then(|status| status.completeness) {
        let rows: Vec<_> = completeness.incidents.iter().map(operate::incident_cells).collect();
        let table = match rows.is_empty() {
            true => "Nothing was missed.".into(),
            false => table(INCIDENT_COLUMNS, [false, true, false, true, true, false], &rows),
        };
        let covered = match completeness.covered_breaks {
            0 => String::new(),
            n => format!(
                "<p class=\"legend\">{} more times, one of two connections was gone while the other one was up.</p>",
                count(n)
            ),
        };
        let _ = write!(body, "<section><h2>Interruptions</h2>{table}{covered}</section>");
    }
    let catalog = Catalog::new(root.join("store"));
    let gaps = catalog.gaps(venue, day).map_err(|e| e.to_string())?.unwrap_or_default();
    for symbol in catalog.symbols::<Bar>(venue, day).map_err(|e| e.to_string())? {
        let bars = catalog.rows::<Bar>(venue, day, &symbol).map_err(|e| e.to_string())?;
        let bars: Vec<Bar> = bars.collect::<Result<_, _>>().map_err(|e| e.to_string())?;
        let own: Vec<&Bar> = bars.iter().filter(|bar| bar.source == BarSource::Own).collect();
        let gaps: Vec<&Gap> = gaps.iter().filter(|g| g.stream.symbol == symbol && g.from < g.to).collect();
        if let Some(chart) = price_chart(day, &own, &gaps) {
            let _ = write!(body, "<section><h2>{}</h2>{chart}</section>", safe(symbol.as_str()));
        }
    }
    Ok(Some(page(&format!("{venue} {day}"), None, &body)))
}

const HEIGHT: f64 = 200.0;
/// The line has a hole where no minute had a trade for this long.
const HOLE_NS: i64 = 10 * time::NS_PER_MINUTE;

/// Last price of every minute. `None` without any.
fn price_chart(day: UtcDay, bars: &[&Bar], gaps: &[&Gap]) -> Option<String> {
    let (low, high) = (bars.iter().map(|b| b.close).min()?, bars.iter().map(|b| b.close).max()?);
    let range = (high.0 - low.0).max(1) as f64;
    let y = |price: Price| 10.0 + (HEIGHT - 20.0) * (high.0 - price.0) as f64 / range;
    let mut chart = String::new();
    for price in [high, Fixed(low.0 + (high.0 - low.0) / 2), low] {
        let y = y(price);
        let _ = write!(
            chart,
            "<line class=\"grid\" x1=\"0\" x2=\"1440\" y1=\"{y:.1}\" y2=\"{y:.1}\"/>\
             <text x=\"1450\" y=\"{:.1}\">{price}</text>",
            y + 4.0
        );
    }
    for hour in (0..=24).step_by(4) {
        let anchor = if hour == 0 { "start" } else { "middle" };
        let _ = write!(
            chart,
            "<text x=\"{}\" y=\"{}\" text-anchor=\"{anchor}\">{hour:02}:00</text>",
            hour * 60,
            HEIGHT + 20.0
        );
    }
    for gap in gaps {
        let (x, end) = (minute(day, gap.from), minute(day, gap.to));
        let _ = write!(
            chart,
            "<rect class=\"shade\" x=\"{x:.1}\" width=\"{:.1}\" height=\"{HEIGHT}\"/>",
            (end - x).max(3.0)
        );
    }
    let (mut path, mut last) = (String::new(), None);
    for bar in bars {
        let goes_on = last.is_some_and(|last| bar.ts_open.since(last) <= HOLE_NS);
        let _ = write!(
            path,
            "{}{:.0} {:.1}",
            if goes_on { 'L' } else { 'M' },
            minute(day, bar.ts_open),
            y(bar.close)
        );
        last = Some(bar.ts_open);
    }
    let _ = write!(chart, "<path class=\"price\" d=\"{path}\"/>");
    for hour in 0..24 {
        let of_hour = |bar: &&&Bar| bar.ts_open.since(day.start()) / (60 * time::NS_PER_MINUTE) == hour;
        let bars: Vec<_> = bars.iter().filter(of_hour).collect();
        let (Some(first), Some(last)) = (bars.first(), bars.last()) else { continue };
        let (high, low) = (bars.iter().map(|b| b.high).max()?, bars.iter().map(|b| b.low).min()?);
        let volume = Fixed::<8>(bars.iter().map(|b| b.volume.0).fold(0, i64::saturating_add));
        let gone: i64 = gaps
            .iter()
            .filter(|gap| gap.stream.channel == Channel::Quotes)
            .map(|gap| {
                let start = day.start().plus_ns(hour * 60 * time::NS_PER_MINUTE);
                gap.to.min(start.plus_ns(60 * time::NS_PER_MINUTE)).since(gap.from.max(start)).max(0)
            })
            .sum();
        let says = format!(
            "{hour:02}:00 to {:02}:00\nopen {}, high {high}, low {low}, close {}\nvolume {volume}\nno quotes for {}",
            hour + 1,
            first.open,
            last.close,
            span(gone)
        );
        let _ = write!(
            chart,
            "<rect class=\"hour\" x=\"{}\" width=\"60\" height=\"{HEIGHT}\"><title>{says}</title></rect>",
            hour * 60
        );
    }
    Some(format!(
        "<svg class=\"chart\" viewBox=\"0 0 1540 {}\" role=\"img\" aria-label=\"Last price of each minute\">{chart}</svg>\
         <p class=\"legend\"><span><i class=\"on\"></i>last price of each minute, from the stored trades</span>\
         <span><i></i>interrupted</span></p>",
        HEIGHT + 28.0
    ))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use tp_telemetry::AlertLine;

    const NOW: TsNs = TsNs(1_767_600_000_000_000_000);

    fn get(root: &Path, path: &str) -> (&'static str, String) {
        respond(&format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:8080\r\n\r\n"), root, NOW)
    }

    #[test]
    fn an_empty_directory_has_a_page_too() {
        let root = tempfile::tempdir().unwrap();
        let (status, page) = get(root.path(), "/");
        assert_eq!(status, "200 OK");
        assert!(page.contains("no data in this directory") && page.contains("No open alerts"), "{page}");
        for path in
            ["/okx/2026-01-05", "/okx/yesterday", "/nyse/2026-01-05", "/favicon.ico", "/../secret", ""]
        {
            assert_eq!(get(root.path(), path).0, "404 Not Found", "{path}");
        }
    }

    #[test]
    fn only_this_machine_can_ask_and_only_to_read() {
        let root = tempfile::tempdir().unwrap();
        let ask = |text: &str| respond(text, root.path(), NOW).0;
        assert_eq!(ask("GET / HTTP/1.1\r\nhost: localhost:8080\r\n\r\n"), "200 OK");
        assert_eq!(ask("GET / HTTP/1.1\r\nHost: other.example:8080\r\n\r\n"), "403 Forbidden");
        assert_eq!(ask("GET / HTTP/1.1\r\n\r\n"), "403 Forbidden");
        assert_eq!(ask("POST / HTTP/1.1\r\nHost: localhost\r\n\r\n"), "405 Method Not Allowed");
        assert_eq!(ask("\r\n\r\n"), "403 Forbidden");
    }

    #[test]
    fn an_open_alert_is_shown_as_text() {
        let root = tempfile::tempdir().unwrap();
        let line = |ts, key: &str, state| {
            let text = "<script>alert(\"1 & 2\")</script>";
            let line = AlertLine { ts: TsNs(ts), key: key.into(), state, text: text.into() };
            serde_json::to_string(&line).unwrap() + "\n"
        };
        use tp_telemetry::AlertState::{Raised, Resolved};
        let lines = [line(1, "okx_ws streams", Raised), line(2, "over", Raised), line(3, "over", Resolved)];
        std::fs::write(root.path().join("alerts.jsonl"), lines.concat() + "{\"ts\":4").unwrap();
        let (_, page) = get(root.path(), "/");
        assert!(
            page.contains("Needs a look") && page.contains("okx_ws streams") && !page.contains("over<"),
            "{page}"
        );
        assert!(
            page.contains("&lt;script&gt;alert(&quot;1 &amp; 2&quot;)") && !page.contains("<script"),
            "{page}"
        );
    }
    #[test]
    fn the_newest_days_of_every_source_are_shown() {
        use tp_schema::{TableSpec, UtcDay};
        use tp_store::{Check, SourceId, SourceRows};
        let root = tempfile::tempdir().unwrap();
        let store = root.path().join("store");
        let sources = [
            ("token_supply", "ethereum", "USDC"),
            ("token_supply", "ethereum", "USDT"),
            ("fx_rates", "ecb", "EUR"),
        ];
        for (table, source, item) in sources {
            let table = TableSpec::by_name(table).unwrap();
            let id = SourceId { table, source: source.into(), item: item.into() };
            for n in 0..=DAYS as i32 {
                let check = Check::Passed("fine".into());
                let rows = SourceRows { rows: vec![], check, facts: Default::default() };
                SourceDay::commit(&store, &id, UtcDay(20_458 + n), rows, vec![]).unwrap();
            }
        }
        let (_, page) = get(root.path(), "/");
        for name in ["ethereum USDC", "ethereum USDT", "ecb EUR"] {
            assert_eq!(page.matches(name).count(), DAYS, "{name}");
        }
        let has = |day: &str| page.contains(&format!("<td>{day}</td>"));
        assert!(!has("2026-01-05") && has("2026-01-06"), "the oldest day is left out");
    }
}
