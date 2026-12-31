//! The shared CPUs are set once per process, so this is a test program of its own.
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]

use std::sync::Barrier;
use std::thread;
use tp_threads::{allowed_cpus, set_shared};

#[test]
fn of_two_threads_that_set_the_shared_cpus_at_once_the_second_stays_where_it_was() {
    let here = || allowed_cpus().unwrap().unwrap();
    let all = here();
    let [first, second, ..] = all[..] else { return };
    let together = Barrier::new(2);
    let results = thread::scope(|scope| {
        let threads = [first, second].map(|cpu| {
            let together = &together;
            scope.spawn(move || {
                together.wait();
                (cpu, set_shared(&[cpu]).is_ok(), here())
            })
        });
        threads.map(|thread| thread.join().unwrap())
    });
    assert_eq!(results.iter().filter(|(_, is_set, _)| *is_set).count(), 1, "{results:?}");
    for (cpu, is_set, cpus) in results {
        assert_eq!(cpus, if is_set { vec![cpu] } else { all.clone() });
    }
}
