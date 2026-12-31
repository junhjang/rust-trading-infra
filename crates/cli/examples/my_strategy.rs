//! The `tp` command with a strategy of your own.
//!
//! ```sh
//! cargo run --release -p tp-cli -- demo    # makes a day of synthetic market data
//! cargo run --release -p tp-cli --example my_strategy -- backtest --config crates/cli/examples/breakout.toml
//! ```

use std::collections::VecDeque;
use std::process::ExitCode;
use tp_cli::Strategies;
use tp_schema::*;
use tp_strategy::{Desk, Draft, Strategy};

/// How long to wait after a refusal before ordering again.
const PAUSE_AFTER_REFUSAL_NS: i64 = time::NS_PER_S;

/// Buys `size` above the highest price of the last `window` minutes, and closes the
/// position below the lowest.
struct Breakout {
    venue: Venue,
    symbol: Symbol,
    window: usize,
    size: Qty,
    /// (high, low) of finished 1-minute bars.
    minutes: VecDeque<(i64, i64)>,
    /// (start, high, low) of the current 1-minute bar.
    forming: Option<(TsNs, i64, i64)>,
    last: Option<i64>,
    quote: Option<Quote>,
    paused_until: TsNs,
}

impl Breakout {
    fn new(venue: Venue, symbol: Symbol, window: usize, size: Qty) -> Self {
        Breakout {
            venue,
            symbol,
            window,
            size,
            minutes: VecDeque::new(),
            forming: None,
            last: None,
            quote: None,
            paused_until: TsNs(0),
        }
    }
}

impl Strategy for Breakout {
    fn id(&self) -> StrategyId {
        "breakout".into()
    }

    // Only updates state. After a restart, this is the only method called while the day's data is fed again.
    fn observe(&mut self, record: &Record) {
        match record {
            Record::Quote(q) if q.venue == self.venue && q.symbol == self.symbol => {
                self.quote = Some(q.clone())
            }
            Record::Trade(t) if t.venue == self.venue && t.symbol == self.symbol => {
                let (minute, price) = (t.ts_recv.minute(), t.price.0);
                match &mut self.forming {
                    Some((open, high, low)) if *open == minute => {
                        *high = (*high).max(price);
                        *low = (*low).min(price);
                    }
                    forming => {
                        if let Some((_, high, low)) = forming.replace((minute, price, price)) {
                            self.minutes.push_back((high, low));
                            if self.minutes.len() > self.window {
                                self.minutes.pop_front();
                            }
                        }
                    }
                }
                self.last = Some(price);
            }
            _ => {}
        }
    }

    // The only place to send orders. The position and open orders come from the order engine.
    fn decide(&mut self, desk: &mut Desk<'_>) {
        let (Some(last), Some(quote)) = (self.last, &self.quote) else { return };
        if self.minutes.len() < self.window
            || desk.now() < self.paused_until
            || !desk.open_orders(self.venue).is_empty()
        {
            return;
        }
        let high = self.minutes.iter().map(|m| m.0).max().unwrap_or(i64::MAX);
        let low = self.minutes.iter().map(|m| m.1).min().unwrap_or(i64::MIN);
        let position = desk.position(self.venue, &self.symbol);
        let (side, qty, price) = if last > high && position.0 == 0 {
            (Side::Buy, self.size, quote.ask_price)
        } else if last < low && position.0 > 0 {
            (Side::Sell, position, quote.bid_price)
        } else {
            return;
        };
        desk.submit(Draft {
            venue: self.venue,
            symbol: self.symbol.clone(),
            side,
            price,
            qty,
            tif: TimeInForce::Ioc,
            reduce_only: side == Side::Sell,
        });
    }

    // `decide` is called again right after every update. Without a pause, it would place a refused order again at
    // once, over and over.
    fn on_order(&mut self, update: &OrderUpdate, now: TsNs) {
        if let OrderUpdate::Refused { .. } | OrderUpdate::Closed { status: OrderStatus::Rejected, .. } =
            update
        {
            self.paused_until = now.plus_ns(PAUSE_AFTER_REFUSAL_NS);
        }
    }
}

fn main() -> ExitCode {
    // The name and the settings are those of `[strategy]` in the configuration file.
    let strategies = Strategies::examples().with("breakout", |setup| {
        let (window, size) = (setup.get("window")?, setup.qty("size")?);
        if window == 0 {
            return Ok(None); // makes no sense, so it is not run
        }
        Ok(Some(Box::new(Breakout::new(setup.venue, setup.symbol.clone(), window, size))))
    });
    tp_cli::run(strategies)
}
