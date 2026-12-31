//! Types, serialization rules and table definitions of all data. Does not touch files or the network.
//!
//! Field names and their order define the stored bytes. Changing a type changes the storage
//! format and [`SCHEMA_VERSION`].

pub mod book;
pub mod fixed;
pub mod frame;
pub mod gap;
pub mod money;
pub mod order;
pub mod record;
pub mod table;
pub mod time;

pub use book::{Book, Depth, Level};
pub use fixed::{Fixed, FixedError, Price, Qty, Rate};
pub use frame::{JournalEntry, Origin, RawFrame, Signal, SignalKind};
pub use gap::{Gap, GapCause};
pub use money::Money;
pub use order::{
    Command, Fill, Funding, Instrument, Liquidity, NewOrder, OrderId, OrderReport, OrderStatus, OrderUpdate,
    Refusal, StrategyId, TimeInForce, signed,
};
pub use record::{
    Bar, BarSource, Channel, Flags, InstrumentSnapshot, Mark, Quote, Record, Settlement, SettlementSource,
    Side, StreamKey, Symbol, Trade, Venue,
};
pub use table::{Column, ColumnType, TableSpec, Unit};
pub use time::{TsNs, UtcDay};

/// Schema version. Increase it when a type, column or table form changes.
pub const SCHEMA_VERSION: &str = "1.7.0";
