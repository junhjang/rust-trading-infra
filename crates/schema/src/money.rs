//! Money as a 128-bit integer in units of 10⁻¹⁷. Holds price (10⁻⁹) × quantity (10⁻⁸) without rounding.
//!
//! Sums are exact, so ledger totals can be compared with exchange balances using `==`.

use crate::fixed::{Price, Qty};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::fmt;
use std::iter::Sum;
use std::ops::{Add, AddAssign, Neg, Sub, SubAssign};

const SCALE: usize = 17;
const ONE: i128 = 10_i128.pow(SCALE as u32);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Money(pub i128);

impl Money {
    pub const ZERO: Money = Money(0);

    /// Price × quantity. Negative for a negative quantity (short position).
    pub const fn of(price: Price, qty: Qty) -> Money {
        Money(price.0 as i128 * qty.0 as i128)
    }

    /// Rate in parts per million. Rounds up, so that the fee is never too low.
    pub const fn fee(self, rate_ppm: i64) -> Money {
        // Whole millions first, so that a huge amount cannot overflow. The rest is below 1 000 000.
        let (whole, rest) = (self.0.abs().div_euclid(1_000_000), self.0.abs().rem_euclid(1_000_000));
        let product = rest * rate_ppm as i128;
        Money(
            whole * rate_ppm as i128
                + product.div_euclid(1_000_000)
                + (product.rem_euclid(1_000_000) != 0) as i128,
        )
    }

    /// For display and charts only. Not used in calculations.
    pub fn as_f64(self) -> f64 {
        self.0 as f64 / ONE as f64
    }

    fn parse(text: &str) -> Option<Money> {
        let (negative, digits) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text),
        };
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        let plain = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        if whole.is_empty() || !plain(whole) || !plain(fraction) || fraction.len() > SCALE {
            return None;
        }
        let units = format!("{whole}{fraction:0<SCALE$}").parse::<i128>().ok()?;
        Some(Money(if negative { -units } else { units }))
    }
}

impl fmt::Display for Money {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (magnitude, one) = (self.0.unsigned_abs(), ONE as u128);
        let sign = if self.0 < 0 { "-" } else { "" };
        write!(f, "{sign}{}", magnitude / one)?;
        let fraction = format!("{:0SCALE$}", magnitude % one);
        match fraction.trim_end_matches('0') {
            "" => Ok(()),
            digits => write!(f, ".{digits}"),
        }
    }
}

// Serialized as the same string as `Display`.
impl Serialize for Money {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Money {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Money::parse(&text).ok_or_else(|| de::Error::custom(format!("'{text}' is not a money amount")))
    }
}

impl Add for Money {
    type Output = Money;
    fn add(self, other: Money) -> Money {
        Money(self.0 + other.0)
    }
}

impl Sub for Money {
    type Output = Money;
    fn sub(self, other: Money) -> Money {
        Money(self.0 - other.0)
    }
}

impl Neg for Money {
    type Output = Money;
    fn neg(self) -> Money {
        Money(-self.0)
    }
}

impl AddAssign for Money {
    fn add_assign(&mut self, other: Money) {
        self.0 += other.0;
    }
}

impl SubAssign for Money {
    fn sub_assign(&mut self, other: Money) {
        self.0 -= other.0;
    }
}

impl Sum for Money {
    fn sum<I: Iterator<Item = Money>>(all: I) -> Money {
        all.fold(Money::ZERO, Add::add)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixed::Fixed;

    #[test]
    fn price_times_quantity_is_exact() {
        let money = Money::of(Price::parse("42219.123456789").unwrap(), Qty::parse("0.00000003").unwrap());
        assert_eq!(money.to_string(), "0.00126657370370367");
        assert_eq!((-money).to_string(), "-0.00126657370370367");
        assert_eq!(Money(ONE * 3).to_string(), "3");
    }

    #[test]
    fn a_fee_on_a_huge_amount_does_not_overflow_and_is_rounded_up() {
        let huge = Money::of(Price::parse("1000000").unwrap(), Fixed(i64::MAX));
        assert_eq!(huge.fee(1_000_000), huge);
        assert_eq!(huge.fee(10_000).0, (huge.0 + 99) / 100);
        for amount in [0_i128, 1, 99, 100, 101, 999_999, 1_000_001, -250, 123_456_789_012_345] {
            for rate in [0, 1, 500, 10_000, 1_000_000] {
                let product = amount.abs() * rate;
                assert_eq!(
                    Money(amount).fee(rate as i64).0,
                    (product + 999_999) / 1_000_000,
                    "{amount} {rate}"
                );
            }
        }
    }

    #[test]
    fn json_round_trip_keeps_every_digit() {
        for units in [0, 1, -1, ONE, -ONE - 1, i64::MAX as i128 * i64::MAX as i128] {
            let json = serde_json::to_string(&Money(units)).unwrap();
            assert_eq!(serde_json::from_str::<Money>(&json).unwrap(), Money(units), "{json}");
        }
        for bad in ["\"\"", "\"1e5\"", "\".5\"", "\"0.123456789012345678\"", "3"] {
            assert!(serde_json::from_str::<Money>(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_fee_is_never_rounded_in_our_favour() {
        assert_eq!(Money(1_000_000).fee(450), Money(450));
        assert_eq!(Money(1).fee(450), Money(1));
        assert_eq!(Money(-1_000_000).fee(450), Money(450), "sells pay a fee too");
        assert_eq!(Money(12_345).fee(0), Money::ZERO);
    }
}
