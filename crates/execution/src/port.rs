//! Messages between the order engine and an exchange adapter. The adapter translates them
//! to the exchange's API.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tp_schema::{Fill, Funding, NewOrder, OrderId, OrderReport, Qty, Symbol, TsNs};

/// What the engine asks of an exchange.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VenueRequest {
    /// The exchange must drop it if it arrives after `expires_at`. The engine trusts a "not found" response
    /// only after that time.
    Place {
        order: NewOrder,
        expires_at: TsNs,
    },
    Cancel {
        id: OrderId,
    },
    Lookup {
        id: OrderId,
    },
    /// Current open orders and positions, and fills since `since`. The response carries the same `ask`.
    Snapshot {
        ask: u64,
        since: TsNs,
    },
    /// The exchange cancels all open orders unless this is called again before `until`.
    ExtendDeadMan {
        until: TsNs,
    },
}

/// Responses and stream events from the exchange. The same fact may arrive twice or out of order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VenueEvent {
    Connected,
    Disconnected,
    Placed {
        id: OrderId,
        /// When the exchange took the order, if its answer tells. Only for measuring the delay.
        #[serde(default)]
        ts_event: Option<TsNs>,
    },
    Refused {
        id: OrderId,
        reason: String,
    },
    /// There is no order to cancel. The engine queries the order again.
    CancelRefused {
        id: OrderId,
    },
    Found(OrderReport),
    /// The order did not exist at exchange time `as_of`, not even as one that has ended. `as_of` is never later than
    /// the exchange's clock at the lookup: an adapter whose answer has no time gives an earlier one that it knows.
    NotFound {
        id: OrderId,
        as_of: TsNs,
    },
    Report(OrderReport),
    Fill(Fill),
    /// The exchange charged a funding payment. A payment is known by its symbol and `ts_event`.
    Funding(Funding),
    Snapshot(AccountSnapshot),
    /// 429. If the request was an order, the adapter also sends [`VenueEvent::Refused`].
    RateLimited {
        retry_after_s: Option<u32>,
    },
}

/// The account at one point in time. `positions` includes every fill with `ts_event` up to
/// `as_of` and none after it. An adapter that puts it together from several responses must take them again if
/// a fill arrived in between.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountSnapshot {
    pub ask: u64,
    pub as_of: TsNs,
    pub open_orders: Vec<OrderReport>,
    pub positions: BTreeMap<Symbol, Qty>,
    /// In any order. A fill is recognized by its symbol and `fill_id`.
    pub fills: Vec<Fill>,
    /// In any order. A payment is recognized by its symbol and `ts_event`. Those since the last snapshot are enough.
    #[serde(default)]
    pub fundings: Vec<Funding>,
}
