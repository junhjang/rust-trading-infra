//! Days of stablecoin supply from a simulated node, compared with what really happened.

#![allow(clippy::unwrap_used)]

use std::path::Path;
use tp_collector::{BudgetConfig, Clock, Fetcher, SharedBudget};
use tp_schema::{TsNs, UtcDay, time};
use tp_sources::simulated::{NodeFaults, SimNode, TrueEvent};
use tp_sources::{Fetch, Outcome, Source, TokenSupply, rebuild};
use tp_store::{Cell, Check, SourceDay};
use tp_synth::SimClock;

const DAY: UtcDay = UtcDay(20_458); // 2026-01-05

struct Setup {
    dir: tempfile::TempDir,
    clock: SimClock,
    node: SimNode,
}

fn setup(faults: NodeFaults) -> Setup {
    let clock = SimClock::starting_at(DAY.end().plus_s(1_800));
    let mut node = SimNode::new(7, DAY, clock.clone());
    node.faults = faults;
    Setup { dir: tempfile::tempdir().unwrap(), clock, node }
}

impl Setup {
    fn journal(&self) -> std::path::PathBuf {
        self.dir.path().join("journal")
    }

    fn store(&self) -> std::path::PathBuf {
        self.dir.path().join("store")
    }

    fn fetch(&mut self, token: &str) -> Result<Outcome, String> {
        let budget = SharedBudget::new(BudgetConfig { official_limit: Some(5), window_ns: time::NS_PER_S });
        let (journal_root, store_root, clock) = (self.journal(), self.store(), self.clock.clone());
        let fetcher = Fetcher { http: &mut self.node, clock: &clock, budget: &budget };
        let mut fetch = Fetch { journal_root: &journal_root, store_root: &store_root, fetcher };
        fetch.day(&TokenSupply::new(token).unwrap(), DAY)
    }

    fn stored(&mut self, token: &str) -> SourceDay {
        match self.fetch(token).unwrap() {
            Outcome::Stored(day) => *day,
            Outcome::NotYet(why) => panic!("{why}"),
        }
    }
}

/// The stored rows without their times.
fn events(day: &SourceDay, store: &Path) -> Vec<TrueEvent> {
    let int = |cell: &Cell| if let Cell::Int(n) = cell { *n } else { panic!("{cell:?}") };
    let text = |cell: &Cell| if let Cell::Text(text) = cell { text.clone() } else { panic!("{cell:?}") };
    let event = |row: Vec<Cell>| {
        assert_eq!(TsNs(int(&row[0])).day(), DAY);
        assert!(int(&row[1]) > int(&row[0]), "received before it happened");
        TrueEvent {
            token: tp_sources::tokens().iter().find(|t| t.name == text(&row[2])).unwrap().name,
            name: text(&row[3]),
            amount: int(&row[4]),
            account: (row[5] != Cell::Null).then(|| text(&row[5])),
            block: int(&row[6]) as u64,
            log_index: int(&row[7]) as u64,
            tx_hash: text(&row[8]),
        }
    };
    day.rows(store).unwrap().into_iter().map(event).collect()
}

#[test]
fn every_event_of_the_day_is_stored_and_adds_up() {
    let mut setup = setup(NodeFaults::default());
    for token in ["USDT", "USDC"] {
        let day = setup.stored(token);
        let truth = setup.node.events(token, DAY);
        assert!(truth.len() > 2);
        assert_eq!(events(&day, &setup.store()), truth);
        assert!(matches!(day.check, Check::Passed(_)), "{:?}", day.check);
        assert_eq!(day.inputs.len(), 1);
        // Only USDT has such an account here.
        let held = (token == "USDT").then(|| {
            let last_block = day.facts["last_block"].parse().unwrap();
            tp_schema::Fixed::<6>(setup.node.held(last_block)).to_string()
        });
        assert_eq!(day.facts.get("issuer_holds"), held.as_ref());
    }
    assert!(setup.node.requests < 50, "{} requests", setup.node.requests);
}

/// Nodes differ in what they allow and in what they tell.
#[test]
fn limits_and_missing_times_of_a_node_do_not_change_the_rows() {
    let rows = |faults| {
        let mut setup = setup(faults);
        let day = setup.stored("USDC");
        assert!(matches!(day.check, Check::Passed(_)), "{:?}", day.check);
        events(&day, &setup.store())
    };
    let all = rows(NodeFaults::default());
    assert_eq!(rows(NodeFaults { most_blocks: Some(300), ..Default::default() }), all);
    assert_eq!(rows(NodeFaults { logs_without_time: true, ..Default::default() }), all);
}

#[test]
fn an_event_that_the_node_leaves_out_is_noticed_and_found_later() {
    let mut setup = setup(NodeFaults::default());
    let truth = setup.node.events("USDC", DAY);
    let missing = &truth[truth.len() / 2];
    setup.node.faults.leaves_out = Some(missing.log_index as usize);
    let day = setup.stored("USDC");
    let Check::Failed(why) = &day.check else { panic!("{:?}", day.check) };
    let off = tp_schema::Fixed::<6>(missing.amount);
    assert_eq!(*why, format!("the total supply changed by {off} more than the events say"));
    // The next attempt does not rely on the answers that did not add up.
    setup.node.faults.leaves_out = None;
    let day = setup.stored("USDC");
    assert!(matches!(day.check, Check::Passed(_)), "{:?}", day.check);
    assert_eq!((events(&day, &setup.store()), day.revision), (truth, 2));
    let files = std::fs::read_dir(setup.store().join(day.file.unwrap().path).parent().unwrap()).unwrap();
    assert_eq!(files.count(), 1, "the old file is gone");
}

#[test]
fn a_node_without_old_state_gives_rows_that_are_not_checked() {
    let mut setup = setup(NodeFaults { no_old_state: true, ..Default::default() });
    let day = setup.stored("USDT");
    assert!(matches!(day.check, Check::NotPossible(_)), "{:?}", day.check);
    assert!(!day.facts.contains_key("issuer_holds"), "nobody knows it: {:?}", day.facts);
    assert_eq!(events(&day, &setup.store()), setup.node.events("USDT", DAY));
}

#[test]
fn a_day_is_made_only_once_its_last_block_is_final() {
    let mut setup = setup(NodeFaults::default());
    setup.clock = SimClock::starting_at(DAY.end().plus_s(600));
    setup.node = SimNode::new(7, DAY, setup.clock.clone());
    let Outcome::NotYet(why) = setup.fetch("USDC").unwrap() else { panic!("the day is not final") };
    assert!(why.contains("final only until 2026-01-05T23:5"), "{why}");
    assert!(SourceDay::all(&setup.store()).unwrap().is_empty());
    setup.clock.sleep_until(DAY.end().plus_s(1_000));
    assert_eq!(events(&setup.stored("USDC"), &setup.store()).len(), setup.node.events("USDC", DAY).len());
}

#[test]
fn the_stored_answers_give_the_same_file_without_any_request() {
    let mut setup = setup(NodeFaults { most_blocks: Some(700), ..Default::default() });
    let day = setup.stored("USDC");
    let elsewhere = setup.dir.path().join("rebuilt");
    let again = rebuild(&TokenSupply::new("USDC").unwrap(), DAY, &setup.journal(), &elsewhere).unwrap();
    assert_eq!(again, Outcome::Stored(Box::new(day.clone())));
    let requests = setup.node.requests;
    assert_eq!(setup.stored("USDC"), day, "nothing is requested or changed the second time");
    assert_eq!(setup.node.requests, requests);
    day.verify(&setup.store()).unwrap();
    std::fs::write(setup.store().join(&day.file.as_ref().unwrap().path), "x").unwrap();
    assert!(day.verify(&setup.store()).unwrap_err().to_string().contains("sha256 mismatch"));
}

#[test]
fn a_node_that_refuses_everything_is_asked_only_a_few_times() {
    let mut setup = setup(NodeFaults { most_blocks: Some(0), ..Default::default() });
    let why = setup.fetch("USDC").unwrap_err();
    assert!(why.contains("too many blocks in the range (-32005)"), "{why}");
    assert!(setup.node.requests < 40, "{} requests", setup.node.requests);
    assert!(TokenSupply::new("DOGE").is_none());
    assert_eq!(TokenSupply::new("USDT").unwrap().id().to_string(), "ethereum USDT");
}

#[test]
fn logs_of_another_contract_are_not_stored() {
    let mut setup = setup(NodeFaults { wrong_contract: true, ..Default::default() });
    let why = setup.fetch("USDC").unwrap_err();
    assert!(why.contains("not what was asked for"), "{why}");
    assert!(SourceDay::all(&setup.store()).unwrap().is_empty());
}
