//! Fixed-point prices and quantities. Decimal strings from the exchange become integers
//! without losing digits.
//!
//! Values that need more digits than we store, or that are out of range, are errors. Nothing is rounded.

use serde::{Deserialize, Serialize};
use std::fmt;

/// An integer in units of 10^-`SCALE`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Fixed<const SCALE: u32>(pub i64);

/// A price in units of 1e-9.
pub type Price = Fixed<9>;
/// A quantity in units of 1e-8.
pub type Qty = Fixed<8>;
/// A funding rate in units of 1e-18. OKX sends 16 decimals.
pub type Rate = Fixed<18>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FixedError {
    NotDecimal(String),
    /// Has nonzero digits beyond the stored precision. Rounding would change the value.
    TooPrecise(String),
    Overflow(String),
}

impl fmt::Display for FixedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FixedError::NotDecimal(t) => write!(f, "'{t}' is not a decimal number"),
            FixedError::TooPrecise(t) => write!(f, "'{t}' has more digits than can be stored"),
            FixedError::Overflow(t) => write!(f, "'{t}' is out of range"),
        }
    }
}

impl std::error::Error for FixedError {}

impl<const SCALE: u32> Fixed<SCALE> {
    pub const ONE: i64 = 10_i64.pow(SCALE);

    pub fn parse(text: &str) -> Result<Self, FixedError> {
        let (negative, digits) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text),
        };
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        let all_digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        if whole.is_empty() || !all_digits(whole) || !all_digits(fraction) || digits.ends_with('.') {
            return Err(FixedError::NotDecimal(text.into()));
        }
        let kept = fraction.len().min(SCALE as usize);
        if fraction.as_bytes()[kept..].iter().any(|b| *b != b'0') {
            return Err(FixedError::TooPrecise(text.into()));
        }
        let mut units: i64 = 0;
        let padding = SCALE as usize - kept;
        let digits = whole.bytes().chain(fraction.as_bytes()[..kept].iter().copied());
        for digit in digits.chain(std::iter::repeat_n(b'0', padding)) {
            units = units
                .checked_mul(10)
                .and_then(|u| u.checked_add(i64::from(digit - b'0')))
                .ok_or_else(|| FixedError::Overflow(text.into()))?;
        }
        Ok(Fixed(if negative { -units } else { units }))
    }

    /// The exact product. `None` if it is out of range or has more digits than can be stored.
    pub fn times(self, other: Self) -> Option<Self> {
        let product = i128::from(self.0) * i128::from(other.0);
        let one = i128::from(Self::ONE);
        if product % one != 0 {
            return None;
        }
        i64::try_from(product / one).ok().map(Fixed)
    }
}

impl<const SCALE: u32> fmt::Display for Fixed<SCALE> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let magnitude = self.0.unsigned_abs();
        let one = Self::ONE as u64;
        let sign = if self.0 < 0 { "-" } else { "" };
        write!(f, "{sign}{}", magnitude / one)?;
        let fraction = magnitude % one;
        if fraction != 0 {
            let text = format!("{fraction:0width$}", width = SCALE as usize);
            write!(f, ".{}", text.trim_end_matches('0'))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_exactly_and_prints_back() {
        for (text, units, back) in [
            ("42219.9", 42_219_900_000_000, "42219.9"),
            ("0.000000001", 1, "0.000000001"),
            ("-3.50", -3_500_000_000, "-3.5"),
            ("7", 7_000_000_000, "7"),
            ("0.1000000000000", 100_000_000, "0.1"),
        ] {
            let price = Price::parse(text).unwrap();
            assert_eq!(price.0, units, "{text}");
            assert_eq!(price.to_string(), back);
        }
    }

    #[test]
    fn refuses_instead_of_rounding() {
        assert!(matches!(Price::parse("0.0000000001"), Err(FixedError::TooPrecise(_))));
        assert!(matches!(Price::parse("9223372037"), Err(FixedError::Overflow(_))));
        for bad in ["", ".", "1.", ".5", "1e5", "+1", "1,000", "NaN", "--1", "1.2.3", " 1"] {
            assert!(matches!(Price::parse(bad), Err(FixedError::NotDecimal(_))), "{bad}");
        }
    }

    #[test]
    fn a_product_is_exact_or_nothing() {
        let qty = |text: &str| Qty::parse(text).unwrap();
        assert_eq!(qty("12.5").times(qty("0.01")), Some(qty("0.125")));
        assert_eq!(qty("3").times(qty("10000000")), Some(qty("30000000")));
        assert_eq!(qty("0.0000001").times(qty("0.01")), None, "needs 9 decimals");
        assert_eq!(qty("10000").times(qty("10000000")), None, "out of range");
    }
}
