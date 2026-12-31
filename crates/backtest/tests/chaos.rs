//! Each seed is one 40-minute scenario with lost responses, disconnects, and crashes at arbitrary points.
//! The simulated exchange holds the truth. Once the faults end, the core must agree with it
//! to the smallest unit, funding included: the mark price and the rate come with the market data, and the faults
//! also fall around the funding times.
#![allow(clippy::unwrap_used)]

mod common;

use common::*;
use tp_backtest::*;
use tp_execution::Operator;
use tp_schema::*;
use tp_strategy::Strategy;
use tp_synth::Rng;

/// Disconnects and crashes at random times. At the end the operator halts, which cancels all open orders.
fn disruptions(rng: &mut Rng, calm: TsNs) -> Vec<(TsNs, Disruption)> {
    let mut all = Vec::new();
    let mut at = START.plus_s(30);
    loop {
        at = at.plus_ms(rng.between(5_000, 240_000));
        if at >= calm.plus_s(-60) {
            break;
        }
        if rng.one_in(2) {
            let back = at.plus_ms(rng.between(10, 45_000));
            all.extend([(at, Disruption::Disconnect(VENUE)), (back, Disruption::Connect(VENUE))]);
        } else {
            let effects = rng.between(0, 12) as u64;
            let down_ns = rng.between(100, 50_000) * time::NS_PER_MS;
            all.push((at, Disruption::CrashAfter { effects, down_ns }));
        }
    }
    // Around each funding time, the line is cut or the process dies.
    for n in 0..FUNDING_TIMES.len() {
        let time = funding_time(n);
        if rng.one_in(2) {
            let (cut, back) = (time.plus_ms(-rng.between(0, 5_000)), time.plus_ms(rng.between(0, 30_000)));
            all.extend([(cut, Disruption::Disconnect(VENUE)), (back, Disruption::Connect(VENUE))]);
        }
        if rng.one_in(3) {
            let down_ns = rng.between(100, 20_000) * time::NS_PER_MS;
            all.push((
                time.plus_ms(-rng.between(0, 3_000)),
                Disruption::CrashAfter { effects: rng.between(0, 6) as u64, down_ns },
            ));
        }
    }
    all.push((calm.plus_s(60), Disruption::Operator(VENUE, Operator::Halt)));
    all
}

fn one_bad_day(seed: u64) -> (Audit, u64) {
    let mut rng = Rng::new(seed ^ 0xbad);
    let calm = START.plus_s(60 * (MINUTES - 5));
    let disruptions = disruptions(&mut rng, calm);
    let mut simulation = Simulation::new(Setup {
        accounts: vec![(engine_config(), FEES)],
        strategies: Box::new(strategies),
        network: Box::new(FaultyNetwork {
            random: Box::new(move || rng.next_u64()),
            lose_one_in: 6,
            late_one_in: 10,
            heals_at: calm,
        }),
        queue: QueueAssumption::default(),
        seed,
        start: START,
        disruptions,
        gaps: vec![],
    })
    .unwrap();
    let Ok(()) = simulation.run(market_with_marks(seed), START.plus_s(60 * MINUTES + 120));

    let audit = simulation.audit(VENUE);
    assert!(audit.wrong.is_empty(), "seed {seed}: {:#?}\nalerts {:#?}", audit.wrong, simulation.alerts());
    // The slicer never exceeds its target, no matter how often it dies.
    let engine = simulation.core().unwrap().engine(VENUE).unwrap();
    assert!(engine.mismatched().is_empty(), "seed {seed}");
    let bought = engine.book().position(&slicer().id(), &spec().symbol);
    assert!(bought <= slicer().total(), "seed {seed}: {bought}");
    (audit, simulation.restarts())
}

/// Spreads the seeds over threads.
fn bad_days(seeds: std::ops::Range<u64>) -> Vec<(Audit, u64)> {
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get().min(8)) as u64;
    std::thread::scope(|scope| {
        let seeds = &seeds;
        let work = |t: u64| move || seeds.clone().filter(|s| s % threads == t).map(one_bad_day).collect();
        let running: Vec<_> = (0..threads).map(|t| scope.spawn(work(t))).collect();
        let results: Vec<Vec<(Audit, u64)>> = running.into_iter().map(|t| t.join().unwrap()).collect();
        results.into_iter().flatten().collect()
    })
}

#[test]
fn after_any_bad_day_our_books_equal_the_venues() {
    // For a longer run: CHAOS_RUNS=20000 cargo test --release -p tp-backtest --test chaos -- --nocapture
    let wanted = std::env::var("CHAOS_RUNS").ok().and_then(|n| n.parse().ok()).unwrap_or(200);
    let days = bad_days(0..wanted);
    let sum = |f: fn(&Audit) -> usize| days.iter().map(|(audit, _)| f(audit)).sum::<usize>();
    let (orders, fills, lost) = (sum(|a| a.orders), sum(|a| a.fills), sum(|a| a.not_placed));
    let fundings = sum(|a| a.fundings);
    let restarts: u64 = days.iter().map(|(_, restarts)| restarts).sum();
    println!(
        "{} scenarios: {orders} orders, {fills} fills, {fundings} fundings, {lost} never reached, {restarts} restarts",
        days.len()
    );
    // Make sure the faults were really injected.
    assert!(orders > 2_000 && fills > 1_000 && lost > 50 && restarts > 200);
    // The rate of one of the three times is never streamed.
    assert!(fundings > days.len() / 2 && fundings <= 2 * days.len(), "{fundings} fundings");
}
