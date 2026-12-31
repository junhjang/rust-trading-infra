//! Senders and the receiver on threads of their own.
#![allow(clippy::unwrap_used)]

use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};
use tp_inbox::{Inbox, InboxConfig, Next, inbox};

/// Runs a receiver that waits without a limit, so a lost wake-up is never made up for. The time is far more than
/// anything here takes.
fn in_time<T: Send + 'static>(receive: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, result) = mpsc::channel();
    thread::spawn(move || done.send(receive()));
    result.recv_timeout(Duration::from_secs(30)).expect("the receiver failed or was not woken")
}

fn until_closed<T>(inbox: &mut Inbox<T>, mut take: impl FnMut(T)) {
    while let Next::Item(item) = inbox.next(Duration::MAX) {
        take(item);
    }
}

#[test]
fn two_threads_keep_the_order_through_the_spill() {
    const ITEMS: u64 = 200_000;
    let (events, mut inbox) = inbox(InboxConfig::default());
    let mut feed = inbox.add_feed(8);
    drop(events);
    // More than the ring holds, before anybody takes from it.
    (0..1_000).for_each(|n| feed.push(n).unwrap());
    let sender = thread::spawn(move || (1_000..ITEMS).for_each(|n| feed.push(n).unwrap()));
    let (count, spilled) = in_time(move || {
        let mut expected = 0;
        until_closed(&mut inbox, |n| {
            assert_eq!(n, expected);
            expected += 1;
        });
        (expected, inbox.spilled())
    });
    sender.join().unwrap();
    assert_eq!(count, ITEMS);
    assert!(spilled > 0);
}

/// Across feeds there is no fixed order, but each one stays in its own.
#[test]
fn every_feed_keeps_its_own_order_among_others() {
    const ITEMS: u64 = 50_000;
    let (events, mut inbox) = inbox(InboxConfig::default());
    drop(events);
    for number in 0..3 {
        let mut feed = inbox.add_feed(8);
        thread::spawn(move || (0..ITEMS).for_each(|n| feed.push((number, n)).unwrap()));
    }
    let counts = in_time(move || {
        let mut expected = [0; 3];
        until_closed(&mut inbox, |(number, n): (usize, u64)| {
            assert_eq!(n, expected[number]);
            expected[number] += 1;
        });
        expected
    });
    assert_eq!(counts, [ITEMS; 3]);
}

/// The next item is sent only after the one before was taken, just when the receiver is about to sleep. If one wake-up
/// is lost, nothing else comes.
#[test]
fn no_wake_up_is_lost() {
    const ITEMS: usize = 20_000;
    let (events, mut inbox) = inbox(InboxConfig::default());
    let mut feed = inbox.add_feed(8);
    let (taken, was_taken) = mpsc::channel();
    thread::spawn(move || {
        for n in 0..ITEMS {
            if n.is_multiple_of(2) {
                events.send(n).unwrap()
            } else {
                feed.push(n).unwrap()
            }
            if was_taken.recv().is_err() {
                return;
            }
        }
    });
    let count = in_time(move || {
        let mut count = 0;
        until_closed(&mut inbox, |n| {
            assert_eq!(n, count);
            count += 1;
            taken.send(()).unwrap();
        });
        count
    });
    assert_eq!(count, ITEMS);
}

#[test]
fn next_returns_at_the_deadline() {
    let (events, mut inbox) = inbox::<()>(InboxConfig::default());
    let started = Instant::now();
    assert_eq!(inbox.next(Duration::from_millis(20)), Next::TimedOut);
    assert!(started.elapsed() >= Duration::from_millis(20));
    assert_eq!(inbox.next(Duration::ZERO), Next::TimedOut);
    drop(events);
    assert_eq!(inbox.next(Duration::ZERO), Next::Closed);
}

#[test]
fn the_inbox_closes_when_all_senders_are_gone() {
    let (events, mut inbox) = inbox(InboxConfig::default());
    let mut feed = inbox.add_feed(8);
    let another = events.clone();
    events.send(1).unwrap();
    drop(events);
    feed.push(2).unwrap();
    drop(feed);
    let next = |inbox: &mut Inbox<_>| inbox.next(Duration::ZERO);
    assert_eq!([next(&mut inbox), next(&mut inbox)], [Next::Item(1), Next::Item(2)]);
    assert_eq!(next(&mut inbox), Next::TimedOut, "one sender is left");
    drop(another);
    assert_eq!(next(&mut inbox), Next::Closed);
}
