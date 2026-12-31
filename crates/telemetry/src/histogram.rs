use serde::{Deserialize, Serialize};

/// Bucket layout. Each doubling has the same number of buckets, so the relative error is
/// the same at 1 µs and at 1 s.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Layout {
    /// Values below this share one bucket.
    pub floor_ns: u64,
    /// Number of doublings (octaves). Larger values go into the last bucket.
    pub octaves: u32,
    /// Buckets per octave. The relative error is at most 1/`per_octave`.
    pub per_octave: u32,
}

impl Default for Layout {
    /// From 1 µs to about 137 s with a relative error of at most 2%. 1,352 buckets (about 11 KiB).
    fn default() -> Self {
        Layout { floor_ns: 1_000, octaves: 27, per_octave: 50 }
    }
}

impl Layout {
    const fn is_valid(&self) -> bool {
        self.floor_ns > 0 && self.per_octave > 0 && self.octaves >= 1 && self.octaves <= 60
    }

    pub const fn buckets(&self) -> usize {
        self.octaves as usize * self.per_octave as usize + 2
    }

    pub fn index(&self, ns: u64) -> usize {
        let Some(octave) = (ns / self.floor_ns).checked_ilog2() else { return 0 };
        if octave >= self.octaves {
            return self.buckets() - 1;
        }
        let start = u128::from(self.floor_ns) << octave;
        let step = (u128::from(ns) - start) * u128::from(self.per_octave) / start;
        1 + octave as usize * self.per_octave as usize + step as usize
    }

    /// The largest value in a bucket. Quantiles return this value, so they never report less than the truth.
    pub fn upper_ns(&self, index: usize) -> u64 {
        if index == 0 {
            return self.floor_ns - 1;
        }
        if index >= self.buckets() - 1 {
            return u64::MAX;
        }
        let per_octave = self.per_octave as usize;
        let start = u128::from(self.floor_ns) << ((index - 1) / per_octave);
        let step = ((index - 1) % per_octave + 1) as u128;
        let next = start + (step * start).div_ceil(u128::from(self.per_octave));
        (next - 1).min(u128::from(u64::MAX)) as u64
    }
}

/// How often each value occurred. Histograms with the same layout can be added together.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Filled", into = "Filled")]
pub struct Histogram {
    layout: Layout,
    counts: Vec<u64>,
    max_ns: u64,
}

impl Histogram {
    pub fn new(layout: Layout) -> Self {
        assert!(layout.is_valid(), "{layout:?} is not possible");
        Histogram { layout, counts: vec![0; layout.buckets()], max_ns: 0 }
    }

    pub fn record(&mut self, ns: u64) {
        self.counts[self.layout.index(ns)] += 1;
        self.max_ns = self.max_ns.max(ns);
    }

    /// Adds bucket by bucket. Quantiles of the sum are quantiles of all samples together.
    pub fn merge(&mut self, other: &Histogram) {
        assert_eq!(self.layout, other.layout, "histograms with different layouts cannot be added");
        self.counts.iter_mut().zip(&other.counts).for_each(|(a, b)| *a += b);
        self.max_ns = self.max_ns.max(other.max_ns);
    }

    pub fn count(&self) -> u64 {
        self.counts.iter().sum()
    }

    pub fn max_ns(&self) -> u64 {
        self.max_ns
    }

    /// `per_mille`/1000 of all samples are at or below this value. `None` without samples.
    pub fn quantile_ns(&self, per_mille: u32) -> Option<u64> {
        let total = self.count();
        let rank = (u128::from(total) * u128::from(per_mille)).div_ceil(1_000).max(1) as u64;
        let mut seen = 0;
        let index = self.counts.iter().position(|c| {
            seen += c;
            total > 0 && seen >= rank
        })?;
        Some(self.layout.upper_ns(index).min(self.max_ns))
    }
}

/// A histogram in a file: only the buckets that are not empty, as pairs of index and count.
#[derive(Serialize, Deserialize)]
struct Filled {
    #[serde(flatten)]
    layout: Layout,
    max_ns: u64,
    counts: Vec<(usize, u64)>,
}

impl From<Histogram> for Filled {
    fn from(full: Histogram) -> Self {
        let counts = full.counts.into_iter().enumerate().filter(|(_, n)| *n > 0).collect();
        Filled { layout: full.layout, max_ns: full.max_ns, counts }
    }
}

impl TryFrom<Filled> for Histogram {
    type Error = String;

    fn try_from(filled: Filled) -> Result<Self, String> {
        if !filled.layout.is_valid() {
            return Err(format!("{:?} is not possible", filled.layout));
        }
        let mut full = Histogram::new(filled.layout);
        full.max_ns = filled.max_ns;
        for (index, count) in filled.counts {
            *full.counts.get_mut(index).ok_or_else(|| format!("there is no bucket {index}"))? += count;
        }
        Ok(full)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_value_falls_in_a_bucket_that_bounds_it_within_the_promised_error() {
        let layout = Layout::default();
        let mut previous_upper = None;
        for index in 0..layout.buckets() - 1 {
            let upper = layout.upper_ns(index);
            assert_eq!(layout.index(upper), index);
            assert_eq!(layout.index(upper + 1), index + 1, "buckets are contiguous");
            assert!(previous_upper < Some(upper));
            previous_upper = Some(upper);
        }
        let mut ns = 1_000_u64;
        while ns < 100_000_000_000 {
            let upper = layout.upper_ns(layout.index(ns));
            assert!(upper >= ns && (upper - ns) as f64 <= ns as f64 / 50.0, "{ns} → {upper}");
            ns += ns / 7 + 1;
        }
        assert_eq!(layout.index(0), 0);
        assert_eq!(layout.index(u64::MAX), layout.buckets() - 1);
    }

    #[test]
    fn quantiles_match_the_sorted_samples_within_two_percent() {
        let mut h = Histogram::new(Layout::default());
        let samples: Vec<u64> = (1..=10_000_u64).map(|i| i * i * 7 + 1_000).collect();
        samples.iter().for_each(|s| h.record(*s));
        for per_mille in [1, 500, 990, 999, 1_000] {
            let exact = samples[(per_mille as usize * 10).max(1) - 1];
            let told = h.quantile_ns(per_mille).unwrap();
            assert!(told >= exact && told as f64 <= exact as f64 * 1.02, "{per_mille}: {exact} → {told}");
        }
        assert_eq!(h.max_ns(), *samples.last().unwrap());
        assert_eq!(Histogram::new(Layout::default()).quantile_ns(500), None);
    }

    #[test]
    fn a_file_has_only_the_buckets_that_are_not_empty_and_a_damaged_one_is_refused() {
        let mut h = Histogram::new(Layout { floor_ns: 10, octaves: 3, per_octave: 2 });
        [4, 25, 25, 9_000].iter().for_each(|ns| h.record(*ns));
        let line = serde_json::to_string(&h).unwrap();
        assert_eq!(
            line,
            r#"{"floor_ns":10,"octaves":3,"per_octave":2,"max_ns":9000,"counts":[[0,1],[3,2],[7,1]]}"#
        );
        let read = |line: &str| serde_json::from_str::<Histogram>(line);
        assert_eq!(read(&line).unwrap(), h);
        assert!(read(&line.replace("[7,1]", "[8,1]")).is_err());
        assert!(read(&line.replace("\"per_octave\":2", "\"per_octave\":0")).is_err());
    }
}
