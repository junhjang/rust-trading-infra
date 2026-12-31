use crate::simulation::Simulation;
use std::collections::{BTreeMap, BTreeSet};
use tp_execution::LogLine;
use tp_portfolio::Ledger;
use tp_schema::*;

/// Checks the core's records against the simulated exchange, which holds the truth.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Audit {
    /// Orders in the journal.
    pub orders: usize,
    pub fills: usize,
    /// Funding payments of the exchange.
    pub fundings: usize,
    /// Orders that got no response and, after a query, were settled as "never reached the exchange".
    pub not_placed: usize,
    /// Mismatches. Empty means everything agrees to the smallest unit.
    pub wrong: Vec<String>,
}

impl Simulation {
    /// Call this after the faults have ended and no orders are open.
    pub fn audit(&self, venue: Venue) -> Audit {
        let mut audit = Audit::default();
        let mut wrong = Vec::new();
        let (Some(truth), Some(core)) = (self.venue(venue), self.core()) else {
            audit.wrong.push(format!("{venue}: no such exchange or core"));
            return audit;
        };
        let Some(engine) = core.engine(venue) else {
            audit.wrong.push(format!("{venue}: no such engine"));
            return audit;
        };

        let (mut intents, mut not_placed, mut funded) = (BTreeMap::new(), BTreeSet::new(), BTreeSet::new());
        for line in self.journal(venue) {
            match line {
                LogLine::Intent { strategy, order, .. } if intents.insert(order.id, strategy).is_some() => {
                    wrong.push(format!("{}: the same order was placed twice", order.id));
                }
                LogLine::Closed { id, status: OrderStatus::NotPlaced, .. } => {
                    not_placed.insert(*id);
                }
                LogLine::Funded { funding, .. }
                    if !funded.insert((funding.symbol.clone(), funding.ts_event)) =>
                {
                    let (symbol, at) = (&funding.symbol, funding.ts_event);
                    wrong.push(format!("{symbol} {at}: the same funding was logged twice"));
                }
                _ => {}
            }
        }
        for (order, report) in truth.orders() {
            if !intents.contains_key(&order.id) {
                wrong.push(format!("{}: at the exchange but not in the journal", order.id));
            }
            if not_placed.contains(&order.id) {
                wrong.push(format!("{}: settled as never reached, but it is at the exchange", order.id));
            }
            if report.status.is_open() {
                wrong.push(format!("{}: still open at the exchange", order.id));
            }
        }
        let undecided = engine.book().open_orders().map(|o| format!("{}: final state unknown", o.order.id));
        wrong.extend(undecided);

        // The ledger must be the one that the exchange's fills give in the exchange's order.
        let mut expected = Ledger::default();
        for fill in truth.fills() {
            if let Some(strategy) = intents.get(&fill.id) {
                expected.fill(strategy, fill);
            }
        }
        for funding in truth.fundings() {
            expected.fund(funding);
            if !funded.remove(&(funding.symbol.clone(), funding.ts_event)) {
                wrong.push(format!("{} {}: funding is not in the journal", funding.symbol, funding.ts_event));
            }
        }
        wrong.extend(
            funded.iter().map(|(symbol, at)| format!("{symbol} {at}: funding is not at the exchange")),
        );
        let of_venue = |ledger: &Ledger| -> BTreeMap<_, _> {
            ledger
                .accounts()
                .filter(|((_, v, _), _)| *v == venue)
                .map(|(k, a)| (k.clone(), a.clone()))
                .collect()
        };
        let (expected, ours) = (of_venue(&expected), of_venue(core.ledger()));
        let owners: BTreeSet<_> = expected.keys().chain(ours.keys()).collect();
        for key in owners {
            let (theirs, ours) = (expected.get(key), ours.get(key));
            if theirs != ours {
                wrong.push(format!("{} {} ledger: exchange {theirs:?}, ours {ours:?}", key.0, key.2));
            }
        }

        let symbols: BTreeSet<_> = truth.orders().map(|(order, _)| order.symbol.clone()).collect();
        for symbol in &symbols {
            let position = truth.positions().get(symbol).copied().unwrap_or_default();
            let ours = core.ledger().venue_total(venue, symbol);
            let book = engine.book().account_position(symbol);
            if book != position || ours.position != position {
                wrong.push(format!(
                    "{symbol} position: exchange {position}, order engine {book}, ledger {}",
                    ours.position
                ));
            }
            let cash = ours.cash - ours.fees - ours.funding;
            if cash != truth.cash(symbol) {
                wrong.push(format!("{symbol} cash: exchange {}, ledger {cash}", truth.cash(symbol)));
            }
        }
        Audit {
            orders: intents.len(),
            fills: truth.fills().len(),
            fundings: truth.fundings().len(),
            not_placed: not_placed.len(),
            wrong,
        }
    }
}
