//! `tp book`: prints the order book of one symbol at one time.

use std::path::Path;
use tp_schema::{Book, Price, Qty, Symbol, TsNs, UtcDay, Venue};
use tp_store::{BookReader, Catalog};

/// `2026-01-05T12:00:00`, with `.123` for milliseconds and a final `Z` if wanted. UTC.
fn parse_time(text: &str) -> Result<TsNs, String> {
    let bad = || format!("`{text}` is not a time like 2026-01-05T12:00:00.123Z (UTC)");
    let text = text.strip_suffix('Z').unwrap_or(text);
    let (day, clock) = text.split_once('T').ok_or_else(bad)?;
    let day: UtcDay = day.parse().map_err(|_| bad())?;
    let (clock, fraction) = clock.split_once('.').unwrap_or((clock, "0"));
    let parts: Vec<i64> = clock.split(':').map(|n| n.parse().map_err(|_| bad())).collect::<Result<_, _>>()?;
    let [h, m, s] = parts[..] else { return Err(bad()) };
    let digits: String = fraction.chars().chain("000000000".chars()).take(9).collect();
    let nanos: i64 = digits.parse().map_err(|_| bad())?;
    Ok(day.start().plus_s(h * 3600 + m * 60 + s).plus_ns(nanos))
}

pub fn run(root: &Path, venue: Venue, symbol: &str, time: &str, levels: usize) -> Result<bool, String> {
    let at = parse_time(time)?;
    let symbol: Symbol = symbol.into();
    let catalog = Catalog::new(root.join("store"));
    let mut reader = BookReader::open(&catalog, venue, at.day(), &symbol).map_err(|e| e.to_string())?;
    match reader.at(at).map_err(|e| e.to_string())? {
        Some(book) => {
            say!("{}", show(venue, &symbol, at, book, levels));
            Ok(true)
        }
        None => {
            say!(
                "{venue} {symbol} at {at}: the book is not known: it is in a gap, or the day has no book yet."
            );
            Ok(false)
        }
    }
}

/// The best `levels` of each side next to each other: bids on the left.
fn show(venue: Venue, symbol: &Symbol, at: TsNs, book: &Book, levels: usize) -> String {
    let mut text =
        format!("{venue} {symbol} at {at}\n{:>12} {:>12} | {:<12} {}", "bid qty", "bid", "ask", "ask qty");
    let bids: Vec<_> = book.bids.iter().rev().take(levels).collect();
    let asks: Vec<_> = book.asks.iter().take(levels).collect();
    let cell = |side: &[(&Price, &Qty)], n: usize| {
        side.get(n).map_or((String::new(), String::new()), |(p, q)| (p.to_string(), q.to_string()))
    };
    for n in 0..bids.len().max(asks.len()) {
        let ((bid_price, bid_qty), (ask_price, ask_qty)) = (cell(&bids, n), cell(&asks, n));
        text += &format!("\n{bid_qty:>12} {bid_price:>12} | {ask_price:<12} {ask_qty}");
    }
    text
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn times_are_read_to_the_nanosecond() {
        let day = "2026-01-05".parse::<UtcDay>().unwrap().start();
        assert_eq!(parse_time("2026-01-05T00:00:00").unwrap(), day);
        assert_eq!(parse_time("2026-01-05T01:02:03.5Z").unwrap(), day.plus_s(3_723).plus_ms(500));
        assert!(parse_time("2026-01-05 01:02:03").is_err());
    }
}
