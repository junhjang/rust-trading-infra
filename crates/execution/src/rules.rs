//! Checks symbol rules before sending, to catch orders that the exchange would reject.

use tp_schema::{Instrument, Money, NewOrder, Refusal};

/// Checks tick size, lot size and minimum order value of an order against the rules of its symbol.
pub fn check(order: &NewOrder, instrument: Option<&Instrument>) -> Result<(), Refusal> {
    let rules = instrument.ok_or(Refusal::UnknownInstrument)?;
    if order.price.0 <= 0 || order.price.0 % rules.tick.0 != 0 {
        return Err(Refusal::OffTick);
    }
    if order.qty.0 <= 0 || order.qty.0 % rules.lot.0 != 0 {
        return Err(Refusal::OffLot);
    }
    // Reducing orders must be possible even if the remaining quantity is below the minimum notional.
    if !order.reduce_only && Money::of(order.price, order.qty) < rules.min_notional {
        return Err(Refusal::TooSmall);
    }
    Ok(())
}
