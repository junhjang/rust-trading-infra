//! Synthetic market data and a simulated exchange, for testing the whole pipeline against a known truth.
//!
//! - [`Market`]: trades, quotes, mark prices and funding rates determined by one seed. Uses only integers, so the bytes
//!   are the same everywhere.
//! - [`SimExchange`]: one connection that sends that market in the exchange's message format, but only the streams that
//!   a correct message has subscribed to. Disconnects, silence, silently dropped messages, resends and unknown
//!   messages happen at given times. [`Sent`] tells what really went over it.
//! - [`SimClock`]: jumps straight to the next event, so a day does not take a day.

mod exchange;
mod market;
mod rng;

pub use exchange::{Fault, Sent, SimClock, SimExchange, Uptime};
pub use market::{Market, SymbolSpec, TruthDepth, TruthMark, TruthQuote, TruthTrade, default_symbols};
pub use rng::Rng;
