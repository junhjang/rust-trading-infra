//! Moves real threads. The shared CPUs are set once per process, so this is one test.
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]

use std::io::ErrorKind;
use std::thread;
use tp_threads::{allowed_cpus, pin, set_shared, spawn_shared};

#[test]
fn a_pinned_thread_stays_on_its_cpu_and_shared_threads_stay_off_it() {
    let here = || allowed_cpus().unwrap().unwrap();
    let all = here();
    let [hot, shared @ ..] = &all[..] else { panic!("no CPU") };
    if shared.is_empty() {
        return;
    }
    let none = [pin(usize::MAX), set_shared(&[shared[0], 1_000_000]), set_shared(&[])];
    assert!(none.into_iter().all(|result| result.unwrap_err().kind() == ErrorKind::InvalidInput));
    assert_eq!(here(), all, "an impossible CPU changes nothing");

    assert!(set_shared(shared).unwrap());
    assert_eq!(here(), shared);
    assert_eq!(set_shared(&[*hot]).unwrap_err().kind(), ErrorKind::InvalidInput);

    let hot = *hot;
    let pinned = thread::spawn(move || {
        assert!(pin(hot).unwrap());
        let inherited = thread::spawn(move || allowed_cpus().unwrap().unwrap()).join().unwrap();
        let moved = spawn_shared("worker", || allowed_cpus().unwrap().unwrap()).unwrap().join().unwrap();
        (allowed_cpus().unwrap().unwrap(), inherited, moved)
    });
    let (own, inherited, moved) = pinned.join().unwrap();
    assert_eq!((own, inherited), (vec![hot], vec![hot]));
    assert_eq!(moved, shared);
}
