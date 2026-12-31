use crate::Account;
use serde::{Deserialize, Serialize};
use tp_schema::*;

/// From the fill that opened a position to the one that closed it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoundTrip {
    pub side: Side,
    pub opened: TsNs,
    pub closed: TsNs,
    /// After fees.
    pub pnl: Money,
}

/// Splits the fills of one symbol, in the order in which they happened, into round trips. A fill that turns a
/// position around closes one and opens the next, and its fee is divided by quantity. Leaves out a position
/// that is still open.
pub fn round_trips<'a>(fills: impl IntoIterator<Item = &'a Fill>) -> Vec<RoundTrip> {
    let mut trips = Vec::new();
    let mut open: Option<(Side, TsNs, Account)> = None;
    for fill in fills {
        let mut rest = fill.clone();
        if let Some((side, opened, account)) = &mut open
            && fill.side != *side
        {
            let closing = fill.qty.0.min(account.position.0.abs());
            let fee = split_fee(fill.fee, closing, fill.qty.0);
            rest.qty.0 -= closing;
            rest.fee -= fee;
            account.apply(&Fill { qty: Fixed(closing), fee, ..fill.clone() });
            if account.position.0 == 0 {
                let pnl = account.cash - account.fees;
                trips.push(RoundTrip { side: *side, opened: *opened, closed: fill.ts_event, pnl });
                open = None;
            }
        }
        if rest.qty.0 > 0 {
            let (.., account) = open.get_or_insert_with(|| (fill.side, fill.ts_event, Account::default()));
            account.apply(&rest);
        }
    }
    trips
}

/// `fee * closing / qty`, cut off after the last digit, for `0 <= closing <= qty`. The product itself could
/// be too big for 128 bits, so the whole units of `qty` are divided first. Both parts have the sign of the fee.
fn split_fee(fee: Money, closing: i64, qty: i64) -> Money {
    let (closing, qty) = (i128::from(closing), i128::from(qty));
    Money(fee.0 / qty * closing + fee.0 % qty * closing / qty)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fill(at: i64, side: Side, price: &str, qty: &str) -> Fill {
        let (price, qty) = (Price::parse(price).unwrap(), Qty::parse(qty).unwrap());
        Fill {
            id: OrderId(1),
            fill_id: at as u64,
            venue: Venue::Okx,
            symbol: "X".into(),
            side,
            price,
            qty,
            // 1% of the amount.
            fee: Money::of(price, qty).fee(10_000),
            liquidity: Liquidity::Taker,
            ts_event: TsNs(at),
        }
    }

    /// Buys 2 in two fills, sells 3 at once and so turns short, then buys back.
    #[test]
    fn a_fill_that_turns_the_position_around_ends_one_trip_and_starts_the_next() {
        let fills = [
            fill(1, Side::Buy, "100", "1"),
            fill(2, Side::Buy, "110", "1"),
            fill(3, Side::Sell, "120", "3"),
            fill(4, Side::Buy, "100", "1"),
            fill(5, Side::Sell, "100", "1"),
        ];
        let trips = round_trips(&fills);
        let told: Vec<_> =
            trips.iter().map(|t| (t.side, t.opened.0, t.closed.0, t.pnl.to_string())).collect();
        // 240 - 210 - fees 1, 1.1 and 2.4. Then 120 - 100 - fees 1.2 and 1.
        assert_eq!(told, [(Side::Buy, 1, 3, "25.5".into()), (Side::Sell, 3, 4, "17.8".into())]);

        let mut account = Account::default();
        fills[..4].iter().for_each(|f| account.apply(f));
        assert_eq!(trips.iter().map(|t| t.pnl).sum::<Money>(), account.realized() - account.fees);
    }

    /// A cheap coin in a huge quantity: the product of fee and quantity does not fit in 128 bits.
    #[test]
    fn the_fee_of_a_huge_fill_is_divided_without_overflow() {
        let at = |at: i64, side, qty: i64, fee: i128| Fill {
            fee: Money(fee),
            qty: Fixed(qty),
            price: Fixed(1),
            ..fill(at, side, "1", "1")
        };
        // Closes 1e18 of 2e18, so half of the fee of 2e20 belongs to the first trip.
        let trips = round_trips(&[
            at(1, Side::Buy, 10_i64.pow(18), 0),
            at(2, Side::Sell, 2 * 10_i64.pow(18), 2 * 10_i128.pow(20)),
        ]);
        assert_eq!(trips.iter().map(|t| t.pnl).collect::<Vec<_>>(), [Money(-(10_i128.pow(20)))]);
    }

    /// The same result as multiplying first, where that fits.
    #[test]
    fn splitting_a_fee_rounds_toward_zero_like_a_plain_division() {
        for fee in [7, -7, 1_000_003, -1_000_003, 0] {
            for (closing, qty) in [(1, 3), (2, 3), (3, 3), (5, 7), (0, 9)] {
                let plain = fee * closing / qty;
                assert_eq!(
                    split_fee(Money(fee), closing as i64, qty as i64),
                    Money(plain),
                    "{fee} {closing}/{qty}"
                );
            }
        }
    }
}
