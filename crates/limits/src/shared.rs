use crate::{BudgetConfig, Permit, RequestBudget, ResponseFacts, Verdict};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tp_schema::TsNs;

/// A [`RequestBudget`] for all threads that make requests to one exchange. Clones are the same budget, so a 429
/// or 418 stops all of them.
///
/// Not every exchange says when its windows start, so no span as long as a window gets more than the limit. A
/// request reaches the exchange at some time before its answer arrives, so it counts until one window after that.
#[derive(Clone, Debug)]
pub struct SharedBudget(Arc<Mutex<State>>);

#[derive(Debug)]
struct State {
    budget: RequestBudget,
    /// The requests that still count, by `ts`.
    recent: VecDeque<Request>,
}

#[derive(Debug)]
struct Request {
    cost: u32,
    /// Time of the answer, or of the permit before that.
    ts: TsNs,
    answered: bool,
}

impl SharedBudget {
    pub fn new(config: BudgetConfig) -> Self {
        let (budget, recent) = (RequestBudget::new(config), VecDeque::new());
        SharedBudget(Arc::new(Mutex::new(State { budget, recent })))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// If the request may be sent, [`SharedBudget::observe`] has to follow, also if there is no answer.
    pub fn acquire(&self, now: TsNs, cost: u32) -> Permit {
        let State { budget, recent } = &mut *self.state();
        let BudgetConfig { official_limit, window_ns } = budget.config;
        let limit = official_limit.unwrap_or(0);
        while recent.front().is_some_and(|r| now.since(r.ts) >= window_ns) {
            recent.pop_front();
        }
        let mut others: u32 = recent.iter().map(|r| r.cost).sum();
        if others + cost > limit {
            // Once this one no longer counts, there is room.
            let last = recent.iter().find(|r| {
                others -= r.cost;
                others + cost <= limit
            });
            if let Some(last) = last {
                return Permit::WaitUntil(last.ts.plus_ns(window_ns));
            }
        }
        let permit = budget.acquire(now, cost);
        if permit == Permit::Go {
            recent.push_back(Request { cost, ts: now, answered: false });
        }
        permit
    }

    /// The answer to a request with this cost.
    pub fn observe(&self, now: TsNs, cost: u32, facts: ResponseFacts) -> Verdict {
        let State { budget, recent } = &mut *self.state();
        // It does not matter which of the open requests with this cost was answered, as long as one is taken for each
        // answer.
        let open = recent.iter().position(|r| !r.answered && r.cost == cost);
        if let Some(request) = open.and_then(|n| recent.remove(n)) {
            recent.push_back(Request { ts: now, answered: true, ..request });
        }
        budget.observe(now, facts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(ms: i64) -> TsNs {
        TsNs::from_ms(ms)
    }

    /// 20 requests per 2 seconds.
    fn budget() -> SharedBudget {
        SharedBudget::new(BudgetConfig { official_limit: Some(20), window_ns: 2_000_000_000 })
    }

    fn answer(status: u16) -> ResponseFacts {
        ResponseFacts { status, ..Default::default() }
    }

    /// Sends as many requests as possible at this time, each with an answer 5 ms later. Returns how many.
    fn burst(budget: &SharedBudget, now: i64) -> usize {
        let sent = (0..100).take_while(|_| budget.acquire(at(now), 1) == Permit::Go).count();
        (0..sent).for_each(|_| _ = budget.observe(at(now + 5), 1, answer(200)));
        sent
    }

    /// A window of the exchange can start at any time.
    #[test]
    fn two_bursts_do_not_touch() {
        let budget = budget();
        assert_eq!([1_990, 2_000, 3_994].map(|now| burst(&budget, now)), [20, 0, 0]);
        assert_eq!(budget.acquire(at(3_994), 1), Permit::WaitUntil(at(3_995)));
        assert_eq!(burst(&budget, 3_995), 20);
    }

    #[test]
    fn a_request_counts_until_a_window_after_its_answer() {
        let budget = budget();
        for _ in 0..20 {
            assert_eq!(budget.acquire(at(0), 1), Permit::Go);
        }
        budget.observe(at(300), 1, answer(200));
        for _ in 1..20 {
            budget.observe(at(500), 1, answer(200));
        }
        assert_eq!(burst(&budget, 2_299), 0);
        assert_eq!(burst(&budget, 2_300), 1);
        assert_eq!(burst(&budget, 2_500), 19);
    }

    /// 15 are sent first and answered last.
    #[test]
    fn an_answer_belongs_to_a_request_with_its_cost() {
        let budget = budget();
        assert_eq!([15, 5].map(|cost| budget.acquire(at(0), cost)), [Permit::Go; 2]);
        budget.observe(at(100), 5, answer(200));
        budget.observe(at(1_000), 15, answer(200));
        assert_eq!(budget.acquire(at(2_200), 15), Permit::WaitUntil(at(3_000)));
        assert_eq!(budget.acquire(at(2_200), 5), Permit::Go);
    }

    #[test]
    fn all_users_of_an_exchange_share_the_limit_and_stop_together() {
        let (a, b) = (budget(), budget());
        let others = [a.clone(), a.clone()];
        assert_eq!([&a, &others[0], &others[1], &b].map(|budget| burst(budget, 100)), [20, 0, 0, 20]);
        let facts = ResponseFacts { retry_after_s: Some(60), ..answer(418) };
        assert_eq!(others[0].observe(at(5_000), 1, facts), Verdict::Banned { until: at(65_000) });
        assert_eq!(a.acquire(at(6_000), 1), Permit::WaitUntil(at(65_000)));
        assert_eq!(burst(&others[1], 65_000), 20);
    }

    /// Binance reports the usage of its own window, which starts with each minute.
    #[test]
    fn the_count_of_the_exchange_includes_others() {
        let budget = SharedBudget::new(BudgetConfig { official_limit: Some(100), window_ns: 60_000_000_000 });
        assert_eq!(budget.acquire(at(50_000), 5), Permit::Go);
        budget.observe(at(50_000), 5, ResponseFacts { used_weight: Some(98), ..answer(200) });
        assert_eq!(budget.acquire(at(51_000), 5), Permit::WaitUntil(at(60_000)));
        assert_eq!(budget.acquire(at(60_000), 95), Permit::Go);
        assert_eq!(budget.acquire(at(60_000), 5), Permit::WaitUntil(at(110_000)), "its new window has room");
        assert_eq!(budget.acquire(at(60_000), 101), Permit::TooHeavy);
    }
}
