//! Reference rates from a simulated central bank.

#![allow(clippy::unwrap_used)]

use tp_collector::{BudgetConfig, Fetcher, SharedBudget};
use tp_schema::{Price, UtcDay, time};
use tp_sources::simulated::SimBank;
use tp_sources::{Fetch, FxRates, Outcome};
use tp_store::{Cell, Check, SourceDay};
use tp_synth::SimClock;

const MONDAY: UtcDay = UtcDay(20_458); // 2026-01-05

fn fetch(bank: &mut SimBank, day: UtcDay, currencies: &[&str]) -> Result<(Outcome, Vec<Vec<Cell>>), String> {
    let dir = tempfile::tempdir().unwrap();
    let clock = SimClock::starting_at(day.end());
    let budget = SharedBudget::new(BudgetConfig { official_limit: Some(1), window_ns: time::NS_PER_S });
    let fetcher = Fetcher { http: bank, clock: &clock, budget: &budget };
    let store = dir.path().join("store");
    let mut fetch = Fetch { journal_root: &dir.path().join("journal"), store_root: &store, fetcher };
    let source = FxRates::new(currencies.iter().map(ToString::to_string).collect());
    let outcome = fetch.day(&source, day)?;
    let rows = SourceDay::all(&store).unwrap().first().map(|day| day.rows(&store).unwrap());
    Ok((outcome, rows.unwrap_or_default()))
}

fn check(outcome: Outcome) -> Check {
    let Outcome::Stored(day) = outcome else { panic!("{outcome:?}") };
    day.check
}

#[test]
fn the_rates_of_the_day_are_stored() {
    let mut bank = SimBank::new(3, MONDAY.next());
    let (outcome, rows) = fetch(&mut bank, MONDAY, &["USD", "KRW"]).unwrap();
    assert_eq!(check(outcome), Check::Passed("no rate moved more than 20% since 2026-01-02".into()));
    let rate = |currency| {
        let (.., rate) =
            bank.rates.iter().find(|(day, name, _)| (*day, *name) == (MONDAY, currency)).unwrap();
        Cell::Int(Price::parse(rate).unwrap().0)
    };
    let row = |currency: &str, rate| {
        let received = Cell::Int(MONDAY.end().0);
        vec![
            Cell::Int(MONDAY.start().0),
            received,
            Cell::Text("EUR".into()),
            Cell::Text(currency.into()),
            rate,
        ]
    };
    assert_eq!(rows, [row("KRW", rate("KRW")), row("USD", rate("USD"))]);
}

#[test]
fn a_weekend_has_no_rates_and_a_day_without_news_is_tried_again() {
    let mut bank = SimBank::new(3, MONDAY);
    let (outcome, rows) = fetch(&mut bank, MONDAY.prev(), &["USD"]).unwrap();
    assert_eq!(check(outcome), Check::Passed("no rates on a weekend or holiday".into()));
    assert!(rows.is_empty());
    let (outcome, _) = fetch(&mut bank, MONDAY.next(), &["USD"]).unwrap();
    assert_eq!(outcome, Outcome::NotYet("the newest rates are those of 2026-01-05".into()));
}

#[test]
fn a_misplaced_decimal_point_fails_the_check() {
    let mut bank = SimBank::new(3, MONDAY);
    let rate = bank.rates.iter_mut().find(|(day, name, _)| (*day, *name) == (MONDAY, "USD")).unwrap();
    rate.2 = "10.8113".into();
    let (outcome, rows) = fetch(&mut bank, MONDAY, &["KRW", "USD"]).unwrap();
    let Check::Failed(why) = check(outcome) else { panic!("not noticed") };
    assert!(why.starts_with("USD is 10.8113, and was 1."), "{why}");
    assert_eq!(rows.len(), 2);
}

#[test]
fn what_the_file_does_not_have_is_an_error() {
    let mut bank = SimBank::new(3, MONDAY);
    let why = |bank: &mut SimBank, day, currency| fetch(bank, day, &[currency]).unwrap_err();
    assert_eq!(why(&mut bank, MONDAY, "XYZ"), "no rate of XYZ");
    assert_eq!(why(&mut bank, UtcDay(20_000), "USD"), "the file goes back only to 2025-12-23");
    bank.rates.clear();
    assert_eq!(why(&mut bank, MONDAY, "USD"), "the file has no rates");
}
