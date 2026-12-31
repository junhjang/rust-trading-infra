//! What `Fetch` does with a source that is not written well.

#![allow(clippy::unwrap_used)]

use tp_collector::{BudgetConfig, Fetcher, Http, HttpResponse, SharedBudget};
use tp_schema::table::FX_RATES;
use tp_schema::{UtcDay, time};
use tp_sources::{Answers, Fetch, Plan, Source};
use tp_store::SourceId;
use tp_synth::SimClock;

const DAY: UtcDay = UtcDay(20_458); // 2026-01-05

/// Always says the same, whatever the answers are.
struct Stubborn(SourceId, Vec<String>);

impl Source for Stubborn {
    fn id(&self) -> &SourceId {
        &self.0
    }

    fn plan(&self, _: UtcDay, _: &Answers) -> Result<Plan, String> {
        Ok(Plan::Ask(self.1.clone()))
    }
}

/// Answers a few requests, so that the test ends in any case.
struct FewAnswers(usize);

impl Http for FewAnswers {
    fn get(&mut self, _: &str) -> Result<HttpResponse, String> {
        self.0 = self.0.checked_sub(1).ok_or("too many requests")?;
        Ok(HttpResponse { status: 200, ..Default::default() })
    }
}

#[test]
fn a_source_that_asks_the_same_again_or_nothing_is_stopped() {
    for (requests, message) in [(vec!["/a".to_string()], "asked twice: /a"), (vec![], "asked nothing")] {
        let dir = tempfile::tempdir().unwrap();
        let id = SourceId { table: &FX_RATES, source: "stubborn".into(), item: "a".into() };
        let budget = SharedBudget::new(BudgetConfig { official_limit: Some(5), window_ns: time::NS_PER_S });
        let clock = SimClock::starting_at(DAY.end());
        let mut http = FewAnswers(5);
        let fetcher = Fetcher { http: &mut http, clock: &clock, budget: &budget };
        let mut fetch = Fetch { journal_root: dir.path(), store_root: dir.path(), fetcher };
        assert_eq!(fetch.day(&Stubborn(id, requests), DAY).unwrap_err(), message);
    }
}
