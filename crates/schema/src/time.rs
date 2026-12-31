//! UTC time in nanoseconds ([`TsNs`]) and UTC days ([`UtcDay`]). No time zone conversion.

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::fmt;
use std::str::FromStr;

pub const NS_PER_US: i64 = 1_000;
pub const NS_PER_MS: i64 = 1_000_000;
pub const NS_PER_S: i64 = 1_000_000_000;
pub const NS_PER_MINUTE: i64 = 60 * NS_PER_S;
pub const NS_PER_DAY: i64 = 86_400 * NS_PER_S;

/// Nanoseconds in UTC.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TsNs(pub i64);

impl TsNs {
    pub const fn from_ms(ms: i64) -> Self {
        TsNs(ms * NS_PER_MS)
    }

    pub const fn from_s(s: i64) -> Self {
        TsNs(s * NS_PER_S)
    }

    pub const fn ms(self) -> i64 {
        self.0.div_euclid(NS_PER_MS)
    }

    pub const fn plus_ns(self, ns: i64) -> Self {
        TsNs(self.0 + ns)
    }

    pub const fn plus_ms(self, ms: i64) -> Self {
        TsNs(self.0 + ms * NS_PER_MS)
    }

    pub const fn plus_s(self, s: i64) -> Self {
        TsNs(self.0 + s * NS_PER_S)
    }

    pub const fn since(self, earlier: TsNs) -> i64 {
        self.0 - earlier.0
    }

    pub const fn day(self) -> UtcDay {
        UtcDay(self.0.div_euclid(NS_PER_DAY) as i32)
    }

    /// Start of the minute that contains this time.
    pub const fn minute(self) -> TsNs {
        TsNs(self.0.div_euclid(NS_PER_MINUTE) * NS_PER_MINUTE)
    }

    /// Hour, minute and second of the day.
    pub const fn hms(self) -> (u32, u32, u32) {
        let s = self.0.rem_euclid(NS_PER_DAY) / NS_PER_S;
        ((s / 3600) as u32, (s / 60 % 60) as u32, (s % 60) as u32)
    }
}

impl fmt::Display for TsNs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (h, m, s) = self.hms();
        let ms = self.0.rem_euclid(NS_PER_S) / NS_PER_MS;
        write!(f, "{}T{h:02}:{m:02}:{s:02}.{ms:03}Z", self.day())
    }
}

/// A UTC day, counted from 1970-01-01. Written as `YYYY-MM-DD`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UtcDay(pub i32);

impl UtcDay {
    /// Gregorian date to day number. `None` for dates that do not exist, such as February 30.
    pub fn from_ymd(year: i32, month: u32, day: u32) -> Option<Self> {
        if !(1..=12).contains(&month) || !(1..=31).contains(&day) || !(1..=9999).contains(&year) {
            return None;
        }
        let y = i64::from(if month <= 2 { year - 1 } else { year });
        let era = y.div_euclid(400);
        let year_of_era = y.rem_euclid(400);
        let shifted_month = i64::from((month + 9) % 12);
        let day_of_year = (153 * shifted_month + 2) / 5 + i64::from(day) - 1;
        let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
        let made = UtcDay((era * 146_097 + day_of_era - 719_468) as i32);
        (made.ymd() == (year, month, day)).then_some(made)
    }

    pub fn ymd(self) -> (i32, u32, u32) {
        let z = i64::from(self.0) + 719_468;
        let era = z.div_euclid(146_097);
        let day_of_era = z.rem_euclid(146_097);
        let year_of_era =
            (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
        let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
        let shifted_month = (5 * day_of_year + 2) / 153;
        let day = (day_of_year - (153 * shifted_month + 2) / 5 + 1) as u32;
        let month = if shifted_month < 10 { shifted_month + 3 } else { shifted_month - 9 } as u32;
        let year = (year_of_era + era * 400) as i32 + i32::from(month <= 2);
        (year, month, day)
    }

    pub const fn start(self) -> TsNs {
        TsNs(self.0 as i64 * NS_PER_DAY)
    }

    /// Start of the next day (exclusive end of this day).
    pub const fn end(self) -> TsNs {
        self.next().start()
    }

    pub const fn next(self) -> Self {
        UtcDay(self.0 + 1)
    }

    pub const fn prev(self) -> Self {
        UtcDay(self.0 - 1)
    }

    pub const fn is_weekend(self) -> bool {
        // 1970-01-01 was a Thursday.
        matches!(self.0.rem_euclid(7), 2 | 3)
    }

    pub const fn days_since(self, earlier: UtcDay) -> i32 {
        self.0 - earlier.0
    }
}

impl fmt::Display for UtcDay {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (y, m, d) = self.ymd();
        write!(f, "{y:04}-{m:02}-{d:02}")
    }
}

impl FromStr for UtcDay {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let bad = || format!("date '{text}' is not in YYYY-MM-DD form");
        let parts: Vec<&str> = text.split('-').collect();
        let [y, m, d] = parts[..] else { return Err(bad()) };
        if (y.len(), m.len(), d.len()) != (4, 2, 2) {
            return Err(bad());
        }
        let year = y.parse().map_err(|_| bad())?;
        let month = m.parse().map_err(|_| bad())?;
        let day = d.parse().map_err(|_| bad())?;
        UtcDay::from_ymd(year, month, day).ok_or_else(bad)
    }
}

impl Serialize for UtcDay {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for UtcDay {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?.parse().map_err(de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn day_number_round_trips_over_leap_years_and_centuries() {
        for n in (-200_000..200_000).step_by(37) {
            let day = UtcDay(n);
            let (y, m, d) = day.ymd();
            if (1..=9999).contains(&y) {
                assert_eq!(UtcDay::from_ymd(y, m, d), Some(day), "{y}-{m}-{d}");
            }
        }
        assert_eq!(UtcDay::from_ymd(1970, 1, 1), Some(UtcDay(0)));
        assert_eq!(UtcDay::from_ymd(2000, 2, 29).map(|d| d.next().to_string()), Some("2000-03-01".into()));
        assert_eq!(UtcDay::from_ymd(1900, 2, 29), None);
        assert_eq!(UtcDay::from_ymd(2026, 2, 30), None);
    }

    #[test]
    fn day_and_minute_boundaries_are_half_open() {
        let day: UtcDay = "2026-01-05".parse().unwrap();
        assert_eq!(day.start().day(), day);
        assert_eq!(day.end().plus_ns(-1).day(), day);
        assert_eq!(day.end().day(), day.next());
        let weekend: Vec<bool> = (0..7).map(|n| UtcDay(day.0 + n).is_weekend()).collect();
        assert_eq!(weekend, [false, false, false, false, false, true, true], "it was a Monday");
        assert_eq!(day.start().plus_ns(-1).minute(), day.start().plus_s(-60));
    }

    #[test]
    fn text_forms() {
        let ts = "2026-01-05".parse::<UtcDay>().unwrap().start().plus_ms(3_723_045);
        assert_eq!(ts.to_string(), "2026-01-05T01:02:03.045Z");
        for bad in ["2026-1-05", "2026-13-01", "20260105", "", "2026-01-05-1"] {
            assert!(bad.parse::<UtcDay>().is_err(), "{bad}");
        }
    }
}
