//! Table definitions: columns, types, units and sort keys. Writers and readers share the same constants.

use sha2::{Digest, Sha256};
use std::fmt::Write;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnType {
    Int64,
    Int32,
    Utf8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unit {
    None,
    NsUtc,
    /// Integer × 1e-9.
    Fixed1e9,
    /// Integer × 1e-8.
    Fixed1e8,
    /// Integer × 1e-6.
    Fixed1e6,
    /// Integer × 1e-18.
    Fixed1e18,
}

impl Unit {
    pub const fn as_str(self) -> &'static str {
        match self {
            Unit::None => "none",
            Unit::NsUtc => "ns_utc",
            Unit::Fixed1e9 => "fixed_1e-9",
            Unit::Fixed1e8 => "fixed_1e-8",
            Unit::Fixed1e6 => "fixed_1e-6",
            Unit::Fixed1e18 => "fixed_1e-18",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Column {
    pub name: &'static str,
    pub ty: ColumnType,
    pub unit: Unit,
    pub nullable: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct TableSpec {
    pub name: &'static str,
    pub columns: &'static [Column],
    pub sort_key: &'static [&'static str],
    /// Within one symbol and day, no two rows share a value of this column, except when the
    /// exchange restarts numbering.
    pub unique_key: &'static [&'static str],
}

const fn column(name: &'static str, ty: ColumnType, unit: Unit) -> Column {
    Column { name, ty, unit, nullable: false }
}

const fn nullable(name: &'static str, ty: ColumnType, unit: Unit) -> Column {
    Column { name, ty, unit, nullable: true }
}

use ColumnType::{Int32, Int64, Utf8};

pub const TRADES: TableSpec = TableSpec {
    name: "trades",
    columns: &[
        column("ts_recv", Int64, Unit::NsUtc),
        nullable("ts_event", Int64, Unit::NsUtc),
        column("symbol", Utf8, Unit::None),
        column("first_trade_id", Int64, Unit::None),
        column("trade_id", Int64, Unit::None),
        column("price", Int64, Unit::Fixed1e9),
        column("qty", Int64, Unit::Fixed1e8),
        column("aggressor", Utf8, Unit::None),
        column("flags", Int32, Unit::None),
        column("arrival_index", Int64, Unit::None),
    ],
    sort_key: &["ts_recv", "arrival_index"],
    unique_key: &["trade_id"],
};

pub const TRADES_BACKFILL: TableSpec = TableSpec {
    name: "trades_backfill",
    columns: &[
        column("ts_recv", Int64, Unit::NsUtc),
        column("ts_event", Int64, Unit::NsUtc),
        column("symbol", Utf8, Unit::None),
        column("first_trade_id", Int64, Unit::None),
        column("trade_id", Int64, Unit::None),
        column("price", Int64, Unit::Fixed1e9),
        column("qty", Int64, Unit::Fixed1e8),
        column("aggressor", Utf8, Unit::None),
    ],
    sort_key: &["trade_id"],
    unique_key: &["trade_id"],
};

pub const QUOTES: TableSpec = TableSpec {
    name: "quotes",
    columns: &[
        column("ts_recv", Int64, Unit::NsUtc),
        nullable("ts_event", Int64, Unit::NsUtc),
        column("symbol", Utf8, Unit::None),
        column("update_id", Int64, Unit::None),
        column("bid_price", Int64, Unit::Fixed1e9),
        column("bid_qty", Int64, Unit::Fixed1e8),
        column("ask_price", Int64, Unit::Fixed1e9),
        column("ask_qty", Int64, Unit::Fixed1e8),
        column("flags", Int32, Unit::None),
        column("arrival_index", Int64, Unit::None),
    ],
    sort_key: &["ts_recv", "arrival_index"],
    unique_key: &["update_id"],
};

pub const BARS_1M: TableSpec = TableSpec {
    name: "bars_1m",
    columns: &[
        column("ts_open", Int64, Unit::NsUtc),
        column("ts_recv", Int64, Unit::NsUtc),
        column("symbol", Utf8, Unit::None),
        column("source", Utf8, Unit::None),
        column("open", Int64, Unit::Fixed1e9),
        column("high", Int64, Unit::Fixed1e9),
        column("low", Int64, Unit::Fixed1e9),
        column("close", Int64, Unit::Fixed1e9),
        column("volume", Int64, Unit::Fixed1e8),
    ],
    sort_key: &["ts_open", "source"],
    unique_key: &["ts_open", "source"],
};

pub const INSTRUMENTS: TableSpec = TableSpec {
    name: "instruments",
    columns: &[
        column("ts_recv", Int64, Unit::NsUtc),
        column("symbol", Utf8, Unit::None),
        column("status", Utf8, Unit::None),
        column("tick", Int64, Unit::Fixed1e9),
        column("lot", Int64, Unit::Fixed1e8),
        nullable("min_notional", Int64, Unit::Fixed1e9),
        nullable("contract_size", Int64, Unit::Fixed1e8),
    ],
    sort_key: &["ts_recv"],
    unique_key: &["ts_recv"],
};

/// Binance sends all values in one message, OKX the mark price and the funding rate in one each. The empty columns of
/// a row were not in its message.
pub const MARKS: TableSpec = TableSpec {
    name: "marks",
    columns: &[
        column("ts_recv", Int64, Unit::NsUtc),
        nullable("ts_event", Int64, Unit::NsUtc),
        column("symbol", Utf8, Unit::None),
        column("stream", Utf8, Unit::None),
        nullable("mark_price", Int64, Unit::Fixed1e9),
        nullable("index_price", Int64, Unit::Fixed1e9),
        nullable("funding_rate", Int64, Unit::Fixed1e18),
        nullable("funding_time", Int64, Unit::NsUtc),
        column("flags", Int32, Unit::None),
        column("arrival_index", Int64, Unit::None),
    ],
    sort_key: &["ts_recv", "arrival_index"],
    unique_key: &["arrival_index"],
};

/// For each funding time, the rate that the exchange settled and the last one received before.
pub const FUNDING: TableSpec = TableSpec {
    name: "funding",
    columns: &[
        column("funding_time", Int64, Unit::NsUtc),
        column("ts_recv", Int64, Unit::NsUtc),
        column("symbol", Utf8, Unit::None),
        column("source", Utf8, Unit::None),
        column("rate", Int64, Unit::Fixed1e18),
        nullable("mark_price", Int64, Unit::Fixed1e9),
    ],
    sort_key: &["funding_time", "source"],
    unique_key: &["funding_time", "source"],
};

/// One row per level that a message changes. A row with quantity 0 removes the level. The rows of one message share
/// `arrival_index`, and a row with the `SNAPSHOT` flag starts a new book.
pub const DEPTH: TableSpec = TableSpec {
    name: "depth",
    columns: &[
        column("ts_recv", Int64, Unit::NsUtc),
        nullable("ts_event", Int64, Unit::NsUtc),
        column("symbol", Utf8, Unit::None),
        column("update_id", Int64, Unit::None),
        column("side", Utf8, Unit::None),
        column("price", Int64, Unit::Fixed1e9),
        column("qty", Int64, Unit::Fixed1e8),
        column("flags", Int32, Unit::None),
        column("arrival_index", Int64, Unit::None),
    ],
    sort_key: &["ts_recv", "arrival_index"],
    unique_key: &["arrival_index", "side", "price"],
};

/// One row per event that changed how much of a stablecoin exists. `amount` is negative if it became less.
pub const TOKEN_SUPPLY: TableSpec = TableSpec {
    name: "token_supply",
    columns: &[
        column("ts_event", Int64, Unit::NsUtc),
        column("ts_recv", Int64, Unit::NsUtc),
        column("token", Utf8, Unit::None),
        column("event", Utf8, Unit::None),
        column("amount", Int64, Unit::Fixed1e6),
        nullable("account", Utf8, Unit::None),
        column("block_number", Int64, Unit::None),
        column("log_index", Int64, Unit::None),
        column("tx_hash", Utf8, Unit::None),
    ],
    sort_key: &["block_number", "log_index"],
    unique_key: &["block_number", "log_index"],
};

/// How much of `currency` one unit of `base` costs.
pub const FX_RATES: TableSpec = TableSpec {
    name: "fx_rates",
    columns: &[
        column("ts_day", Int64, Unit::NsUtc),
        column("ts_recv", Int64, Unit::NsUtc),
        column("base", Utf8, Unit::None),
        column("currency", Utf8, Unit::None),
        column("rate", Int64, Unit::Fixed1e9),
    ],
    sort_key: &["currency"],
    unique_key: &["currency"],
};

pub const TABLES: &[TableSpec] =
    &[TRADES, TRADES_BACKFILL, QUOTES, BARS_1M, INSTRUMENTS, MARKS, FUNDING, DEPTH, TOKEN_SUPPLY, FX_RATES];

impl TableSpec {
    pub fn by_name(name: &str) -> Option<&'static TableSpec> {
        TABLES.iter().find(|t| t.name == name)
    }

    /// Human-readable text of the table form. It contains everything that affects the
    /// meaning of the stored bytes.
    pub fn form_text(&self) -> String {
        let mut text = format!("table {}\n", self.name);
        for c in self.columns {
            let null = if c.nullable { " null" } else { "" };
            let _ = writeln!(text, "  {} {:?} {}{null}", c.name, c.ty, c.unit.as_str());
        }
        let _ = writeln!(text, "  sort {}", self.sort_key.join(","));
        let _ = writeln!(text, "  unique {}", self.unique_key.join(","));
        text
    }

    /// Hash of the table form. It is stored in every file, and files with a different hash are refused.
    pub fn form_hash(&self) -> String {
        Sha256::digest(self.form_text()).iter().take(8).fold(String::new(), |mut hex, b| {
            let _ = write!(hex, "{b:02x}");
            hex
        })
    }
}
