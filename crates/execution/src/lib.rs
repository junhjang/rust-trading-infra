//! Order engine for one account. Sends orders from strategies to the exchange and turns
//! fills into positions per strategy.
//!
//! Feed events to [`OrderEngine`], and it returns [`Action`]s in order. Clocks, files and
//! sockets belong to the caller.
//! It journals before sending, queries orders without a response instead of resending them, and accepts no
//! new orders before reconciling.
//! It refuses orders only for the reasons listed in [`Refusal`](tp_schema::Refusal).
//!
//! An order and its fill:
//!
//! ```
//! use std::collections::BTreeMap;
//! use tp_execution::{AccountSnapshot, Action, EngineConfig, OrderEngine, VenueEvent, VenueRequest};
//! use tp_limits::BudgetConfig;
//! use tp_schema::*;
//!
//! let venue = Venue::BinanceUsdm;
//! let symbol: Symbol = "BTCUSDT".into();
//! let instrument = Instrument {
//!     venue,
//!     symbol: symbol.clone(),
//!     tick: Price::parse("0.1").unwrap(),
//!     lot: Qty::parse("0.001").unwrap(),
//!     min_notional: Money::ZERO,
//! };
//! let budget = BudgetConfig { official_limit: Some(600), window_ns: time::NS_PER_MINUTE };
//! let mut engine = OrderEngine::new(EngineConfig::new(venue, vec![instrument], budget)).unwrap();
//! let (now, strategy, mut out) = (TsNs::from_s(1_767_571_200), StrategyId::from("demo"), Vec::new());
//!
//! // After connecting, the engine asks for a snapshot of the account. Orders wait until it is answered.
//! engine.event(now, VenueEvent::Connected, &mut out);
//! let ask = out.iter().find_map(|action| match action {
//!     Action::Send(VenueRequest::Snapshot { ask, .. }) => Some(*ask),
//!     _ => None,
//! });
//! let snapshot = AccountSnapshot { ask: ask.unwrap(), as_of: now, ..AccountSnapshot::default() };
//! engine.event(now, VenueEvent::Snapshot(snapshot), &mut out);
//! assert!(engine.is_ready());
//!
//! let order = NewOrder {
//!     id: OrderId(1),
//!     venue,
//!     symbol: symbol.clone(),
//!     side: Side::Buy,
//!     price: Price::parse("100").unwrap(),
//!     qty: Qty::parse("0.01").unwrap(),
//!     tif: TimeInForce::Gtc,
//!     reduce_only: false,
//! };
//! out.clear();
//! engine.command(now, &strategy, Command::Submit(order.clone()), &mut out);
//! assert!(out.iter().any(|a| matches!(a, Action::Send(VenueRequest::Place { .. }))));
//!
//! let fill = Fill {
//!     id: order.id,
//!     fill_id: 1,
//!     venue,
//!     symbol: symbol.clone(),
//!     side: Side::Buy,
//!     price: order.price,
//!     qty: order.qty,
//!     fee: Money::ZERO,
//!     liquidity: Liquidity::Maker,
//!     ts_event: now,
//! };
//! engine.event(now, VenueEvent::Fill(fill), &mut out);
//! assert_eq!(engine.book().position(&strategy, &symbol), order.qty);
//! ```

mod book;
mod engine;
mod log;
mod port;
mod rules;

pub use book::{Book, OrderRecord};
pub use engine::{Action, ConfigError, EngineConfig, Operator, OrderEngine};
pub use log::{LogError, LogLine, OrderLog};
pub use port::{AccountSnapshot, VenueEvent, VenueRequest};
