//! Reads one stored day.
//!
//! ```sh
//! cargo run --release -p tp-cli -- demo
//! cargo run --release -p tp-replay --example read_day -- demo-out/store 2026-01-05
//! ```

use std::error::Error;
use tp_replay::day_events;
use tp_schema::*;
use tp_store::{Arrived, Catalog};

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let root = args.next().unwrap_or_else(|| "demo-out/store".into());
    let day: UtcDay = args.next().as_deref().unwrap_or("2026-01-05").parse()?;
    let catalog = Catalog::new(&root);
    let closed = |venue: &Venue| catalog.gaps(*venue, day).map(|gaps| gaps.is_some());
    if !Venue::ALL.iter().map(closed).collect::<Result<Vec<_>, _>>()?.contains(&true) {
        return Err(format!("{root} has no data of {day}. Run `tp demo` first").into());
    }

    // Rows per symbol, and gaps
    for venue in Venue::ALL {
        for symbol in catalog.symbols::<Arrived<Trade>>(venue, day)? {
            let trades = catalog.rows::<Arrived<Trade>>(venue, day, &symbol)?.count();
            let quotes = catalog.rows::<Arrived<Quote>>(venue, day, &symbol)?.count();
            let marks = catalog.rows::<Arrived<Mark>>(venue, day, &symbol)?.count();
            println!("{venue} {symbol}: {trades} trades, {quotes} quotes, {marks} marks");
        }
        if let Some(gaps) = catalog.gaps(venue, day)? {
            println!("{venue}: {} gaps", gaps.len());
        }
    }

    // Read both exchanges merged by receive time
    println!();
    for event in day_events(&catalog, &Venue::ALL, day)?.take(5) {
        match event?.record {
            Record::Trade(t) => {
                println!(
                    "{} {} {} trade {} @ {} {:?}",
                    t.ts_recv, t.venue, t.symbol, t.qty, t.price, t.aggressor
                )
            }
            Record::Quote(q) => {
                println!("{} {} {} quote {} / {}", q.ts_recv, q.venue, q.symbol, q.bid_price, q.ask_price)
            }
            Record::Mark(m) => {
                let what = match (m.mark_price, m.funding_rate) {
                    (Some(price), _) => format!("mark price {price}"),
                    (None, Some(rate)) => format!("funding rate {rate}"),
                    (None, None) => "empty mark".into(),
                };
                println!("{} {} {} {what}", m.ts_recv, m.venue, m.symbol)
            }
            // Order books are read with `tp_store::BookReader`.
            Record::Depth(_) => {}
        }
    }
    Ok(())
}
