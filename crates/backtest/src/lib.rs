//! Backtesting and paper trading: runs [`Core`](tp_runtime::Core) on recorded or live market data.
//!
//! [`SimVenue`] is the exchange and [`Network`] the network. [`FaultyNetwork`] loses
//! responses, [`Disruption`] drops connections and kills the process, and [`Audit`] checks
//! the core's records against the simulated exchange.
//!
//! A strategy that buys 0.01 right away, run over 30 seconds of hand-made quotes:
//!
//! ```
//! use std::convert::Infallible;
//! use tp_backtest::{Fees, FixedLatency, QueueAssumption, Setup, Simulation};
//! use tp_execution::EngineConfig;
//! use tp_limits::BudgetConfig;
//! use tp_schema::*;
//! use tp_strategy::examples::Slicer;
//!
//! let (venue, symbol, start) = (Venue::BinanceUsdm, "BTCUSDT", TsNs::from_s(1_767_571_200));
//! let instrument = Instrument {
//!     venue,
//!     symbol: symbol.into(),
//!     tick: Price::parse("0.1").unwrap(),
//!     lot: Qty::parse("0.001").unwrap(),
//!     min_notional: Money::ZERO,
//! };
//! let budget = BudgetConfig { official_limit: Some(600), window_ns: time::NS_PER_MINUTE };
//! let ms = 2 * time::NS_PER_MS;
//! let setup = Setup {
//!     accounts: vec![(EngineConfig::new(venue, vec![instrument], budget), Fees { maker_ppm: 200, taker_ppm: 500 })],
//!     // One slice of 0.01 that is bought at once because it does not wait at the bid.
//!     strategies: Box::new(move || {
//!         let mut slicer = Slicer::new("buyer", venue, symbol, start, Qty::parse("0.01").unwrap(), 1);
//!         slicer.patience_ns = 0;
//!         vec![Box::new(slicer)]
//!     }),
//!     network: Box::new(FixedLatency { request_ns: ms, answer_ns: ms }),
//!     queue: QueueAssumption::default(),
//!     seed: 1,
//!     start,
//!     disruptions: vec![],
//!     gaps: vec![],
//! };
//! // A quote every 100 ms. The recorded times are both the exchange time and the receive time.
//! let quotes = (0..300).map(|n| {
//!     let at = start.plus_ms(n * 100);
//!     Ok::<_, Infallible>(Record::Quote(Quote {
//!         venue,
//!         symbol: symbol.into(),
//!         ts_event: Some(at),
//!         ts_recv: at,
//!         update_id: n as u64,
//!         bid_price: Price::parse("100.0").unwrap(),
//!         bid_qty: Qty::parse("5").unwrap(),
//!         ask_price: Price::parse("100.1").unwrap(),
//!         ask_qty: Qty::parse("5").unwrap(),
//!         flags: Flags::NONE,
//!     }))
//! });
//! let mut simulation = Simulation::new(setup).unwrap();
//! let Ok(()) = simulation.run(quotes, start.plus_s(30));
//!
//! // `core()` is `None` only while a process killed by `Disruption::CrashAfter` has not come back yet.
//! let core = simulation.core().unwrap();
//! let account = core.ledger().venue_total(venue, &symbol.into());
//! assert_eq!(account.position, Qty::parse("0.01").unwrap());
//! ```

mod audit;
mod day;
mod network;
mod paper;
mod simulation;
mod venue;

pub use audit::Audit;
pub use day::{BacktestError, DayResult, RefusedOrders, backtest_day};
pub use network::{FaultyNetwork, FixedLatency, Leg, Network};
pub use paper::{PaperFeed, PaperGateway, paper_venue};
pub use simulation::{Disruption, Setup, Simulation, StrategyFactory};
pub use venue::{Fees, QueueAssumption, Said, SimVenue};
