use crate::histogram::{Histogram, Layout};
use serde::{Deserialize, Serialize};
use tp_schema::TsNs;

/// What [`Delays`] come to. Values that could not be used as samples are counted by reason.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatencySummary {
    pub count: u64,
    pub p50_ns: Option<u64>,
    pub p99_ns: Option<u64>,
    pub p999_ns: Option<u64>,
    pub max_ns: u64,
    /// The end was before the start, which means two clocks disagree.
    pub negative: u64,
    /// One of the two times is not known.
    pub missing: u64,
}

/// The time from one point to another, measured many times.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delays {
    times: Histogram,
    negative: u64,
    missing: u64,
}

impl Default for Delays {
    fn default() -> Self {
        Delays { times: Histogram::new(Layout::default()), negative: 0, missing: 0 }
    }
}

impl Delays {
    /// A negative value, or one without a start or an end, is counted separately and not sampled.
    pub fn record(&mut self, from: impl Into<Option<TsNs>>, to: impl Into<Option<TsNs>>) {
        match from.into().zip(to.into()).map(|(from, to)| to.since(from)) {
            Some(ns) if ns >= 0 => self.times.record(ns as u64),
            Some(_) => self.negative += 1,
            None => self.missing += 1,
        }
    }

    /// Adds the samples of another time or place. Unlike an average of quantiles, the result is exact.
    pub fn merge(&mut self, other: &Delays) {
        self.times.merge(&other.times);
        self.negative += other.negative;
        self.missing += other.missing;
    }

    pub fn summary(&self) -> LatencySummary {
        LatencySummary {
            count: self.times.count(),
            p50_ns: self.times.quantile_ns(500),
            p99_ns: self.times.quantile_ns(990),
            p999_ns: self.times.quantile_ns(999),
            max_ns: self.times.max_ns(),
            negative: self.negative,
            missing: self.missing,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The p99 of a day with quiet and busy minutes is not the average of the per-minute p99s.
    #[test]
    fn a_day_is_the_sum_of_its_minutes_not_the_average_of_their_quantiles() {
        let minute = |ms: i64, n: usize| {
            let mut delays = Delays::default();
            (0..n).for_each(|_| delays.record(TsNs(0), TsNs::from_ms(ms)));
            delays
        };
        let (quiet, busy) = (minute(100, 10), minute(5, 9_990));
        let mut day = quiet.clone();
        day.merge(&busy);
        let ms = |of: &Delays| of.summary().p99_ns.unwrap() / 1_000_000;
        assert_eq!([&quiet, &busy, &day].map(ms), [100, 5, 5]);
        assert_eq!((day.summary().count, day.summary().max_ns), (10_000, 100_000_000));
    }

    #[test]
    fn unusable_samples_are_counted_not_measured() {
        let mut delays = Delays::default();
        delays.record(None, TsNs(5));
        delays.record(TsNs(5), None);
        delays.record(TsNs(10), TsNs(5));
        let mut twice = delays.clone();
        twice.merge(&delays);
        let told = twice.summary();
        assert_eq!((told.count, told.p50_ns, told.negative, told.missing), (0, None, 2, 4));
    }
}
