//! Buys the same quantity under each [`QueueAssumption`] and shows how much of it filled while resting.
//!
//! ```sh
//! cargo run --release -p tp-backtest --example queue
//! ```
//!
//! The market is written below: no files, no network and nothing random, so the output is always the same.

use std::convert::Infallible;
use std::error::Error;
use std::process::ExitCode;
use tp_backtest::{Fees, FixedLatency, QueueAssumption, Setup, Simulation};
use tp_execution::EngineConfig;
use tp_limits::BudgetConfig;
use tp_schema::*;
use tp_strategy::examples::Slicer;

const VENUE: Venue = Venue::BinanceUsdm;
const SYMBOL: &str = "COINUSDT";
const START: TsNs = TsNs::from_s(1_767_571_200);
/// When the first slice begins.
const FIRST: TsNs = START.plus_s(10);

const TICK: Price = Fixed(Price::ONE / 100);
const SLICES: i64 = 100;
const SLICE: Qty = Fixed(Qty::ONE / 100);
const EVERY_S: i64 = 60;
const PATIENCE_S: i64 = 40;

const fn coins(n: i64) -> Qty {
    Fixed(n * Qty::ONE)
}

fn quote(at: TsNs, bid: Price, bid_qty: Qty) -> Record {
    Record::Quote(Quote {
        venue: VENUE,
        symbol: SYMBOL.into(),
        ts_event: Some(at),
        ts_recv: at,
        update_id: at.0 as u64,
        bid_price: bid,
        bid_qty,
        ask_price: Fixed(bid.0 + TICK.0),
        ask_qty: coins(5),
        flags: Flags::NONE,
    })
}

fn sale(at: TsNs, price: Price, qty: Qty) -> Record {
    Record::Trade(Trade {
        venue: VENUE,
        symbol: SYMBOL.into(),
        ts_event: Some(at),
        ts_recv: at,
        first_trade_id: at.0 as u64,
        trade_id: at.0 as u64,
        price,
        qty,
        aggressor: Side::Sell,
        flags: Flags::NONE,
    })
}

/// The market during each slice. The bid stays where it is while the slice rests, and moves by one tick before the next.
fn market() -> Vec<Record> {
    let mut records = Vec::new();
    for n in 0..SLICES {
        let begins = FIRST.plus_s(n * EVERY_S);
        let bid = Fixed(100 * Price::ONE + [0, 1, 2, 3, 2, 1][n as usize % 6] * TICK.0);
        // The slice comes to a bid of 5 coins, and 15 more join behind it. Then 2 to 10 of the 20 are canceled, and up
        // to 6 are sold to the bid.
        let canceled = 2 + 2 * (n % 5);
        let sold = n % 7;
        records.push(quote(begins.plus_s(-5), bid, coins(5)));
        records.push(quote(begins.plus_s(10), bid, coins(20)));
        records.push(quote(begins.plus_s(20), bid, coins(20 - canceled)));
        if sold > 0 {
            records.push(sale(begins.plus_s(30), bid, coins(sold)));
            records.push(quote(begins.plus_s(31), bid, coins(20 - canceled - sold)));
        }
    }
    records
}

struct Outcome {
    /// Fills of a resting slice, and their quantity.
    fills: usize,
    rested: Qty,
    bought: Qty,
    average_price: f64,
    /// Hash of the order journal.
    digest: String,
    /// Where the core and the exchange differ.
    wrong: Vec<String>,
}

fn run(queue: QueueAssumption) -> Result<Outcome, Box<dyn Error>> {
    let instrument = Instrument {
        venue: VENUE,
        symbol: SYMBOL.into(),
        tick: TICK,
        lot: Fixed(Qty::ONE / 1_000),
        min_notional: Money::ZERO,
    };
    let budget = BudgetConfig { official_limit: Some(600), window_ns: time::NS_PER_MINUTE };
    let ms = 2 * time::NS_PER_MS;
    let mut simulation = Simulation::new(Setup {
        accounts: vec![(
            EngineConfig::new(VENUE, vec![instrument], budget),
            Fees { maker_ppm: 200, taker_ppm: 500 },
        )],
        strategies: Box::new(|| {
            let mut slicer = Slicer::new("buyer", VENUE, SYMBOL, FIRST, SLICE, SLICES);
            slicer.every_ns = EVERY_S * time::NS_PER_S;
            slicer.patience_ns = PATIENCE_S * time::NS_PER_S;
            vec![Box::new(slicer)]
        }),
        network: Box::new(FixedLatency { request_ns: ms, answer_ns: ms }),
        queue,
        seed: 1,
        start: START,
        disruptions: vec![],
        gaps: vec![],
    })?;
    let Ok(()) =
        simulation.run(market().into_iter().map(Ok::<_, Infallible>), FIRST.plus_s(SLICES * EVERY_S));

    let fills = simulation.venue(VENUE).ok_or("no exchange")?.fills();
    let resting: Vec<&Fill> = fills.iter().filter(|fill| fill.liquidity == Liquidity::Maker).collect();
    let bought = Fixed(fills.iter().map(|fill| fill.signed_qty().0).sum());
    let paid: Money = fills.iter().map(|fill| Money::of(fill.price, fill.signed_qty())).sum();
    Ok(Outcome {
        fills: resting.len(),
        rested: Fixed(resting.iter().map(|fill| fill.qty.0).sum()),
        bought,
        average_price: paid.as_f64() / Money::of(Fixed(Price::ONE), bought).as_f64(),
        digest: simulation.digest(),
        wrong: simulation.audit(VENUE).wrong,
    })
}

fn main() -> Result<ExitCode, Box<dyn Error>> {
    let total = Fixed(SLICE.0 * SLICES);
    println!(
        "Buying {total} coin in {SLICES} slices on a made-up market. Each slice rests at the bid first, and what is \
         left is bought at once."
    );
    println!();
    println!(
        "{:<13} {:>13} {:>7} {:>15} {:>14}",
        "queue", "resting fills", "rested", "bought at once", "average price"
    );
    let mut outcomes = Vec::new();
    for queue in QueueAssumption::ALL {
        let one = run(queue)?;
        let at_once = Fixed::<8>(one.bought.0 - one.rested.0);
        println!(
            "{queue:<13} {:>13} {:>7} {:>15} {:>14.4}",
            one.fills,
            one.rested.to_string(),
            at_once.to_string(),
            one.average_price
        );
        outcomes.push(one);
    }
    println!();

    let default = run(QueueAssumption::default())?;
    let rested: Vec<String> = outcomes.iter().map(|one| one.rested.to_string()).collect();
    let checks = [
        (
            outcomes.first().is_some_and(|conservative| conservative.digest == default.digest),
            "The default is conservative: the same order journal".to_string(),
        ),
        (
            outcomes.is_sorted_by(|a, b| a.rested < b.rested),
            format!(
                "The more optimistic the assumption, the more filled while resting: {}",
                rested.join(" < ")
            ),
        ),
        (
            outcomes.iter().all(|one| one.bought == total),
            format!("All three bought the same quantity: {total}"),
        ),
        (
            outcomes.iter().all(|one| one.wrong.is_empty()),
            "Under each of them, the core and the exchange agree".to_string(),
        ),
    ];
    for (ok, what) in &checks {
        println!("[{}] {what}", if *ok { " OK " } else { "FAIL" });
    }
    for difference in outcomes.iter().flat_map(|one| &one.wrong) {
        println!("       {difference}");
    }
    Ok(if checks.iter().all(|(ok, _)| *ok) { ExitCode::SUCCESS } else { ExitCode::FAILURE })
}
