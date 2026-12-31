//! Reconnect delays. The upper bound doubles with every failure, and the delay is random
//! below it (full jitter).

use tp_schema::time;

/// The longest pause between two attempts to connect, as long as nothing is configured otherwise.
pub const DEFAULT_CAP_NS: i64 = 30 * time::NS_PER_S;

#[derive(Clone, Copy, Debug)]
pub struct BackoffConfig {
    pub base_ns: i64,
    pub cap_ns: i64,
    pub seed: u64,
}

impl Default for BackoffConfig {
    fn default() -> Self {
        BackoffConfig { base_ns: 500_000_000, cap_ns: DEFAULT_CAP_NS, seed: 1 }
    }
}

#[derive(Clone, Debug)]
pub struct Backoff {
    config: BackoffConfig,
    failures: u32,
    random: u64,
}

impl Backoff {
    pub fn new(config: BackoffConfig) -> Self {
        Backoff { config, failures: 0, random: config.seed.max(1) }
    }

    /// Counts one more failure and returns how long to wait before the next attempt.
    pub fn next_delay_ns(&mut self) -> i64 {
        let ceiling = self.ceiling_ns();
        self.failures = self.failures.saturating_add(1);
        // xorshift64. Spreads out retries. Not for cryptography.
        self.random ^= self.random << 13;
        self.random ^= self.random >> 7;
        self.random ^= self.random << 17;
        (self.random % (ceiling as u64 + 1)) as i64
    }

    pub fn ceiling_ns(&self) -> i64 {
        let doubled = self.config.base_ns.checked_shl(self.failures.min(62)).filter(|ns| *ns > 0);
        doubled.map_or(self.config.cap_ns, |ns| ns.min(self.config.cap_ns))
    }

    pub fn reset(&mut self) {
        self.failures = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ceiling_doubles_to_the_cap_and_delays_stay_under_it() {
        let config = BackoffConfig { base_ns: 100, cap_ns: 1_000, seed: 7 };
        let mut backoff = Backoff::new(config);
        let mut ceilings = Vec::new();
        for _ in 0..80 {
            let ceiling = backoff.ceiling_ns();
            assert!((0..=ceiling).contains(&backoff.next_delay_ns()));
            ceilings.push(ceiling);
        }
        assert_eq!(ceilings[..6], [100, 200, 400, 800, 1_000, 1_000]);
        assert_eq!(ceilings[79], 1_000, "many failures do not overflow");
        backoff.reset();
        assert_eq!(backoff.ceiling_ns(), 100);
    }

    #[test]
    fn different_seeds_spread_the_attempts() {
        let delays = |seed| {
            let mut b = Backoff::new(BackoffConfig { seed, ..Default::default() });
            (0..8).map(|_| b.next_delay_ns()).collect::<Vec<_>>()
        };
        assert_eq!(delays(3), delays(3));
        assert_ne!(delays(3), delays(4));
    }
}
