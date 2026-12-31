//! Rate limit budget for one exchange: [`RequestBudget`], or [`SharedBudget`] for several threads.
//!
//! Limits are the values documented by the exchange, and usage follows the response headers.
//! After a 429 or 418, no request is sent until the exchange allows it again.

mod shared;

pub use shared::SharedBudget;

use tp_schema::TsNs;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BudgetConfig {
    /// The documented limit of one window. `None` means it is not known, and no request is sent.
    pub official_limit: Option<u32>,
    pub window_ns: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Permit {
    Go,
    WaitUntil(TsNs),
    /// The documented limit of this exchange is not known.
    Unverified,
    /// The weight of this one request exceeds the whole window. Waiting does not help.
    TooHeavy,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResponseFacts {
    pub status: u16,
    pub used_weight: Option<u32>,
    pub retry_after_s: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Ok,
    /// 429. Stop until `until`.
    Throttled {
        until: TsNs,
    },
    /// 418 (banned). Stop until `until`. Requests are allowed again after that time, so the caller only has to wait.
    Banned {
        until: TsNs,
    },
    Failed,
}

#[derive(Clone, Debug)]
pub struct RequestBudget {
    config: BudgetConfig,
    window_start: TsNs,
    /// Usage of the window by everybody, as far as it is known here.
    used: u32,
    /// Nothing may be sent before this time.
    blocked_until: TsNs,
}

impl RequestBudget {
    pub fn new(config: BudgetConfig) -> Self {
        RequestBudget { config, window_start: TsNs(i64::MIN), used: 0, blocked_until: TsNs(i64::MIN) }
    }

    /// Adds the cost right away if the request may be sent, so requests in flight already count.
    pub fn acquire(&mut self, now: TsNs, cost: u32) -> Permit {
        let Some(limit) = self.config.official_limit else { return Permit::Unverified };
        if cost > limit {
            return Permit::TooHeavy;
        }
        if now < self.blocked_until {
            return Permit::WaitUntil(self.blocked_until);
        }
        self.roll(now);
        if self.used + cost > limit {
            return Permit::WaitUntil(self.window_end());
        }
        self.used += cost;
        Permit::Go
    }

    pub fn observe(&mut self, now: TsNs, facts: ResponseFacts) -> Verdict {
        self.roll(now);
        // The count reported by the exchange wins. It includes other processes on the same IP. If nothing was sent in
        // this window yet, the answer is to a request of the one before, and so is the count.
        if let Some(used) = facts.used_weight.filter(|_| self.used > 0) {
            self.used = used;
        }
        let window_end = self.window_end();
        let retry_at = facts.retry_after_s.map_or(window_end, |s| now.plus_s(i64::from(s)));
        match facts.status {
            200..=299 => Verdict::Ok,
            // Binance answers 403 if its firewall counted too many requests.
            403 | 429 => {
                self.block(retry_at);
                Verdict::Throttled { until: retry_at }
            }
            418 => {
                self.block(retry_at);
                Verdict::Banned { until: retry_at }
            }
            _ => Verdict::Failed,
        }
    }

    pub fn used(&self) -> u32 {
        self.used
    }

    /// What is left in the current window. Zero while the exchange has asked us to stop.
    pub fn remaining(&mut self, now: TsNs) -> u32 {
        if now < self.blocked_until {
            return 0;
        }
        self.roll(now);
        self.config.official_limit.unwrap_or(0).saturating_sub(self.used)
    }

    fn block(&mut self, until: TsNs) {
        self.blocked_until = self.blocked_until.max(until);
    }

    /// Windows start at multiples of their length in UTC, like the "1 minute window" of an exchange.
    fn roll(&mut self, now: TsNs) {
        let start = TsNs(now.0.div_euclid(self.config.window_ns) * self.config.window_ns);
        if start > self.window_start {
            self.window_start = start;
            self.used = 0;
        }
    }

    fn window_end(&self) -> TsNs {
        self.window_start.plus_ns(self.config.window_ns)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: i64) -> TsNs {
        TsNs::from_s(s)
    }

    fn budget(limit: Option<u32>) -> RequestBudget {
        RequestBudget::new(BudgetConfig { official_limit: limit, window_ns: 60_000_000_000 })
    }

    fn answer(status: u16, used: Option<u32>, retry: Option<u32>) -> ResponseFacts {
        ResponseFacts { status, used_weight: used, retry_after_s: retry }
    }

    #[test]
    fn uses_the_whole_official_limit_then_waits_for_the_next_window() {
        let mut b = budget(Some(10));
        assert_eq!(b.acquire(at(61), 5), Permit::Go);
        assert_eq!(b.acquire(at(62), 5), Permit::Go);
        assert_eq!(b.acquire(at(63), 1), Permit::WaitUntil(at(120)));
        assert_eq!(b.acquire(at(120), 5), Permit::Go);
        assert_eq!(b.acquire(at(120), 11), Permit::TooHeavy);
    }

    #[test]
    fn the_count_reported_by_the_exchange_overrides_ours() {
        let mut b = budget(Some(100));
        b.acquire(at(1), 5);
        assert_eq!(b.observe(at(1), answer(200, Some(98), None)), Verdict::Ok);
        assert_eq!(b.acquire(at(2), 5), Permit::WaitUntil(at(60)), "usage by other processes counts too");
        assert_eq!(b.acquire(at(2), 2), Permit::Go);
    }

    /// Sent at the end of a minute, and answered at the start of the next one.
    #[test]
    fn the_count_of_the_last_window_is_not_the_one_of_this() {
        let mut b = budget(Some(100));
        assert_eq!(b.acquire(at(59), 100), Permit::Go);
        b.observe(at(60), answer(200, Some(100), None));
        assert_eq!(b.acquire(at(60), 1), Permit::Go);
    }

    #[test]
    fn a_429_stops_everything_until_the_time_it_names() {
        let mut b = budget(Some(100));
        assert_eq!(b.observe(at(5), answer(429, None, Some(90))), Verdict::Throttled { until: at(95) });
        assert_eq!(b.acquire(at(70), 1), Permit::WaitUntil(at(95)), "a new window does not lift a ban");
        assert_eq!(b.acquire(at(95), 1), Permit::Go);
        assert_eq!(b.observe(at(96), answer(429, None, None)), Verdict::Throttled { until: at(120) });
        assert_eq!(b.observe(at(121), answer(403, None, None)), Verdict::Throttled { until: at(180) });
        assert_eq!(b.acquire(at(122), 1), Permit::WaitUntil(at(180)));
    }

    #[test]
    fn a_418_is_a_ban_and_an_unverified_limit_is_never_guessed() {
        let mut b = budget(Some(100));
        assert_eq!(b.observe(at(0), answer(418, None, Some(120))), Verdict::Banned { until: at(120) });
        assert_eq!(b.acquire(at(119), 1), Permit::WaitUntil(at(120)));
        assert_eq!(budget(None).acquire(at(0), 1), Permit::Unverified);
    }
}
