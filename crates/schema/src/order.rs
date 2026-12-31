//! Order types shared by strategies, the order engine and exchange adapters.

use crate::fixed::{Fixed, Price, Qty, Rate};
use crate::money::Money;
use crate::record::{Side, Symbol, Venue};
use crate::time::TsNs;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::fmt;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub struct StrategyId(Arc<str>);

impl From<&str> for StrategyId {
    fn from(text: &str) -> Self {
        StrategyId(text.into())
    }
}

impl From<String> for StrategyId {
    fn from(text: String) -> Self {
        StrategyId(text.into())
    }
}

impl From<StrategyId> for String {
    fn from(id: StrategyId) -> Self {
        id.0.as_ref().into()
    }
}

impl fmt::Display for StrategyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Client order ID. It is sent to the exchange, so it is a random number that does not reveal the strategy.
/// Only the order engine's journal knows which strategy an order belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OrderId(pub u64);

// Serialized as a 16-digit hex string.
impl Serialize for OrderId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for OrderId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        let whole = text.len() == 16 && text.bytes().all(|b| b.is_ascii_hexdigit());
        let id = u64::from_str_radix(&text, 16).ok().filter(|_| whole);
        id.map(OrderId).ok_or_else(|| de::Error::custom(format!("'{text}' is not an order ID")))
    }
}

impl fmt::Display for OrderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeInForce {
    /// Stays open until canceled.
    Gtc,
    /// Fills what it can on arrival. The rest is canceled immediately.
    Ioc,
    /// Rejected if it would fill immediately. Always a maker order.
    PostOnly,
}

/// A limit order. There are no market orders: every order states the worst price it accepts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewOrder {
    pub id: OrderId,
    pub venue: Venue,
    pub symbol: Symbol,
    pub side: Side,
    pub price: Price,
    pub qty: Qty,
    pub tif: TimeInForce,
    /// Only reduces the strategy's own position. The order engine checks this against the strategy's share.
    /// It is not the exchange's reduce-only flag: that one looks at the whole account, and would refuse a
    /// strategy that closes its share while another one holds the opposite.
    pub reduce_only: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    New,
    PartiallyFilled,
    Filled,
    Canceled,
    Expired,
    Rejected,
    /// The request expired before it reached the exchange. Only the order engine uses this final status.
    NotPlaced,
}

impl OrderStatus {
    pub const fn is_open(self) -> bool {
        matches!(self, OrderStatus::New | OrderStatus::PartiallyFilled)
    }
}

/// The current state of an order as reported by the exchange. `filled` is the cumulative filled quantity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderReport {
    pub id: OrderId,
    pub status: OrderStatus,
    pub filled: Qty,
    pub ts_event: TsNs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Liquidity {
    Maker,
    Taker,
}

/// One fill of an order of this account. Positions and P&L are computed from fills alone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fill {
    pub id: OrderId,
    /// Fill ID assigned by the exchange. A fill that arrives twice is applied once.
    pub fill_id: u64,
    pub venue: Venue,
    pub symbol: Symbol,
    pub side: Side,
    pub price: Price,
    pub qty: Qty,
    pub fee: Money,
    pub liquidity: Liquidity,
    pub ts_event: TsNs,
}

impl Fill {
    /// Position change. Positive for buys, negative for sells.
    pub const fn signed_qty(&self) -> Qty {
        signed(self.side, self.qty)
    }
}

/// One funding payment of the exchange. Everyone who holds a position in the symbol at `ts_event` pays or receives it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Funding {
    pub venue: Venue,
    pub symbol: Symbol,
    /// The funding time. There is one payment per symbol at a time.
    pub ts_event: TsNs,
    pub rate: Rate,
    pub mark_price: Price,
    /// What a long position pays for each coin. Negative if long positions receive it.
    pub per_coin: Price,
    /// Position of the whole account at that time.
    pub position: Qty,
}

impl Funding {
    /// Mark price times rate, cut off after 9 decimals. `None` if it is out of range.
    pub fn per_coin(mark_price: Price, rate: Rate) -> Option<Price> {
        let product = i128::from(mark_price.0) * i128::from(rate.0);
        i64::try_from(product / i128::from(Rate::ONE)).ok().map(Fixed)
    }

    /// What a position pays. Negative if it receives. Exact, so what the strategies of an account pay adds up to what
    /// the account pays.
    pub const fn paid(&self, position: Qty) -> Money {
        Money::of(self.per_coin, position)
    }
}

pub const fn signed(side: Side, qty: Qty) -> Qty {
    match side {
        Side::Buy => qty,
        Side::Sell => Fixed(-qty.0),
    }
}

/// The exchange's rules for a symbol. The order engine checks them before sending.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Instrument {
    pub venue: Venue,
    pub symbol: Symbol,
    pub tick: Price,
    pub lot: Qty,
    pub min_notional: Money,
}

/// Why the order engine refused an order. It never refuses for any other reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Refusal {
    // The exchange would reject the order too.
    UnknownInstrument,
    OffTick,
    OffLot,
    TooSmall,
    RateLimited,
    // The state at the exchange is unknown.
    NotConnected,
    NotReconciled,
    PositionMismatch,
    // The request touches orders or positions of another strategy.
    NotOwner,
    ExceedsOwnPosition,
    // The request itself is invalid.
    IdReused,
    UnknownOrder,
    AlreadyClosed,
    // The operator has halted trading.
    Halted,
}

/// A command from a strategy to the order engine.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Command {
    Submit(NewOrder),
    Cancel { venue: Venue, id: OrderId },
}

/// A notification from the order engine to the strategy that owns the order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderUpdate {
    /// The engine did not send it. The exchange does not know this request.
    Refused {
        id: OrderId,
        why: Refusal,
    },
    /// The cancel request was refused. The order itself is unchanged.
    CancelRefused {
        id: OrderId,
        why: Refusal,
    },
    /// The order is known to have reached the exchange.
    Accepted {
        id: OrderId,
    },
    Filled(Fill),
    /// The order will not fill any more. All of its fills were delivered before this.
    Closed {
        id: OrderId,
        status: OrderStatus,
        filled: Qty,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn funding_shares_add_up_to_what_the_account_pays() {
        let qty = |text: &str| Qty::parse(text).unwrap();
        let (mark_price, rate) =
            (Price::parse("42310.6").unwrap(), Rate::parse("0.0001875391284828").unwrap());
        let per_coin = Funding::per_coin(mark_price, rate).unwrap();
        // 42310.6 * 0.0001875391284828 = 7.93489304958...
        assert_eq!(per_coin.to_string(), "7.934893049");
        let shares = ["0.00000001", "1.3", "-0.77777777"].map(qty);
        let position = Fixed(shares.iter().map(|q| q.0).sum());
        let funding = Funding {
            venue: Venue::Okx,
            symbol: "BTC-USDT-SWAP".into(),
            ts_event: TsNs::from_s(1_767_600_000),
            rate,
            mark_price,
            per_coin,
            position,
        };
        assert_eq!(shares.map(|q| funding.paid(q)).into_iter().sum::<Money>(), funding.paid(position));
        assert_eq!(funding.paid(qty("-1")), -funding.paid(qty("1")));
        let received = Funding::per_coin(mark_price, Rate::parse("-0.0001875391284828").unwrap()).unwrap();
        assert_eq!(received.0, -per_coin.0);
    }

    #[test]
    fn order_ids_survive_json_whole() {
        for id in [0, 1, (1 << 53) + 1, u64::MAX] {
            let json = serde_json::to_string(&OrderId(id)).unwrap();
            assert_eq!(serde_json::from_str::<OrderId>(&json).unwrap(), OrderId(id), "{json}");
        }
        for bad in ["\"1\"", "\"+00000000000000f\"", "\"000000000000000g\"", "7"] {
            assert!(serde_json::from_str::<OrderId>(bad).is_err(), "{bad}");
        }
    }
}
