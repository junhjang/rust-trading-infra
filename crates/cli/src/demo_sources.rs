//! The part of the demo about data that is requested instead of streamed.

use crate::demo::Claim;
use std::path::Path;
use tp_collector::{BudgetConfig, Fetcher, Http, SharedBudget};
use tp_schema::{UtcDay, time};
use tp_sources::simulated::{SimBank, SimNode, TrueEvent};
use tp_sources::{Fetch, FxRates, Outcome, Source, TokenSupply, tokens};
use tp_store::{Cell, Check, SourceDay};
use tp_synth::SimClock;

/// Fetches the supply of all tokens and three exchange rates of the day. The node leaves out one event at first.
pub fn run(journal: &Path, store: &Path, day: UtcDay, seed: u64) -> Result<Claim, String> {
    let clock = SimClock::starting_at(day.end().plus_s(1_800));
    let budget = SharedBudget::new(BudgetConfig { official_limit: Some(5), window_ns: time::NS_PER_S });
    let fetch = |source: &dyn Source, http: &mut dyn Http| -> Result<SourceDay, String> {
        let fetcher = Fetcher { http, clock: &clock, budget: &budget };
        match (Fetch { journal_root: journal, store_root: store, fetcher }).day(source, day)? {
            Outcome::Stored(day) => Ok(*day),
            Outcome::NotYet(why) => Err(why),
        }
    };
    let mut node = SimNode::new(seed, day, clock.clone());
    let (mut holds, mut counts) = (true, Vec::new());
    for token in tokens() {
        let source = TokenSupply::new(token.name).ok_or("the token is not known")?;
        let truth = node.events(token.name, day);
        node.faults.leaves_out = truth.first().map(|event| event.log_index as usize);
        let is_noticed = matches!(fetch(&source, &mut node)?.check, Check::Failed(_));
        node.faults.leaves_out = None;
        let stored = fetch(&source, &mut node)?;
        let is_equal = is_same(&stored.rows(store).map_err(|e| e.to_string())?, &truth);
        holds &= is_noticed && is_equal && matches!(stored.check, Check::Passed(_)) && !truth.is_empty();
        counts.push(format!("{} {}", truth.len(), token.name));
    }
    let rates =
        fetch(&FxRates::new(["USD", "KRW", "JPY"].map(String::from).into()), &mut SimBank::new(seed, day))?;
    holds &= matches!(rates.check, Check::Passed(_));
    Ok(Claim {
        says: "Every stablecoin event is stored, and one that the node leaves out is noticed".into(),
        holds,
        evidence: format!(
            "{} events, which add up to the change of the total supply. With one less, they did not",
            counts.join(" and ")
        ),
    })
}

fn is_same(rows: &[Vec<Cell>], truth: &[TrueEvent]) -> bool {
    let is_row = |row: &Vec<Cell>, event: &TrueEvent| {
        row[4] == Cell::Int(event.amount)
            && row[6] == Cell::Int(event.block as i64)
            && row[8] == Cell::Text(event.tx_hash.clone())
    };
    rows.len() == truth.len() && rows.iter().zip(truth).all(|(row, event)| is_row(row, event))
}
