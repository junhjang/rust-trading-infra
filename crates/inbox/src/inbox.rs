use crate::ring::{self, Consumer, Producer};
use crate::wake::{Bell, Wake};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, TryRecvError};
use std::time::{Duration, Instant};

/// How an [`Inbox`] takes turns and waits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InboxConfig {
    /// At most this many events are taken in a row while market data is waiting. 0 counts as 1.
    pub event_burst: usize,
    /// How long [`Inbox::next`] keeps looking for an item before it sleeps, so that no sender has to wake it. Zero, the
    /// default, is off. It helps only if it is longer than most pauses between items. It takes a whole CPU, and if no CPU
    /// is free for it, the slowest items can wait longer. So give the thread a CPU of its own where the system can.
    pub spin: Duration,
}

impl Default for InboxConfig {
    fn default() -> Self {
        InboxConfig { event_burst: 32, spin: Duration::ZERO }
    }
}

/// Market data with a number that all feeds count up together.
struct Stamped<T> {
    stamp: u64,
    item: T,
}

/// Sends events, which are taken before market data. Clone it for each thread that needs one.
pub struct EventSender<T> {
    sender: mpsc::Sender<T>,
    // Dropped after the sender, so the receiver that it wakes finds the sender gone.
    bell: Bell,
}

impl<T> Clone for EventSender<T> {
    fn clone(&self) -> Self {
        EventSender { sender: self.sender.clone(), bell: self.bell.clone() }
    }
}

impl<T> EventSender<T> {
    /// Never waits for the receiver. Returns the item if the inbox is gone.
    pub fn send(&self, item: T) -> Result<(), T> {
        self.sender.send(item).map_err(|error| error.0)?;
        self.bell.ring();
        Ok(())
    }
}

/// Sends the market data of one thread.
pub struct FeedSender<T> {
    producer: Producer<Stamped<T>>,
    stamps: Arc<AtomicU64>,
    // Dropped after the producer, so the receiver that it wakes finds the producer gone.
    bell: Bell,
}

impl<T> FeedSender<T> {
    /// Never drops, and never waits for room: if the ring buffer is full, the item goes to a queue behind it. That
    /// queue has a lock and grows for as long as the receiver is behind. Returns the item if the inbox is gone.
    pub fn push(&mut self, item: T) -> Result<(), T> {
        // `Relaxed` is enough for numbers that are unique and go up. The stamp reaches the receiver with its item.
        let stamp = self.stamps.fetch_add(1, Ordering::Relaxed);
        self.producer.push(Stamped { stamp, item }).map_err(|stamped| stamped.item)?;
        self.bell.ring();
        Ok(())
    }
}

/// What [`Inbox::next`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next<T> {
    /// The next event or market data.
    Item(T),
    /// Nothing came in the given time.
    TimedOut,
    /// Nothing is left, and all senders are gone.
    Closed,
}

/// The receiving end, for one thread. See the [crate documentation](crate) for the order of the items.
pub struct Inbox<T> {
    events: mpsc::Receiver<T>,
    /// An event that waits while market data gets through.
    held: Option<T>,
    are_events_closed: bool,
    feeds: Vec<Consumer<Stamped<T>>>,
    stamps: Arc<AtomicU64>,
    spilled: Arc<AtomicU64>,
    wake: Arc<Wake>,
    config: InboxConfig,
    /// Events that were taken since the last market data, while some was waiting.
    events_in_a_row: usize,
}

/// Creates an inbox without feeds. [`Inbox::add_feed`] adds them.
pub fn inbox<T>(config: InboxConfig) -> (EventSender<T>, Inbox<T>) {
    let (sender, events) = mpsc::channel();
    let wake = Arc::new(Wake::default());
    let inbox = Inbox {
        events,
        held: None,
        are_events_closed: false,
        feeds: Vec::new(),
        stamps: Arc::default(),
        spilled: Arc::default(),
        wake: Arc::clone(&wake),
        config,
        events_in_a_row: 0,
    };
    (EventSender { sender, bell: Bell(wake) }, inbox)
}

impl<T> Inbox<T> {
    /// Adds a feed for one market data thread. Its ring buffer has room for `capacity` items, and more go to its
    /// spill queue.
    pub fn add_feed(&mut self, capacity: usize) -> FeedSender<T> {
        let (producer, consumer) = ring::queue(capacity, Arc::clone(&self.spilled));
        self.feeds.push(consumer);
        FeedSender { producer, stamps: Arc::clone(&self.stamps), bell: Bell(Arc::clone(&self.wake)) }
    }

    /// Takes the next item if there is one. Never waits.
    pub fn try_next(&mut self) -> Option<T> {
        // The events are looked at last. Seeing market data makes everything visible that its thread did before the push,
        // so an event that was sent earlier is found now.
        let feed = self.earliest_feed();
        self.hold_an_event();
        let is_events_turn = feed.is_none() || self.events_in_a_row < self.config.event_burst.max(1);
        if is_events_turn && let Some(event) = self.held.take() {
            self.events_in_a_row = if feed.is_some() { self.events_in_a_row + 1 } else { 0 };
            return Some(event);
        }
        self.events_in_a_row = 0;
        self.feeds[feed?].pop().map(|stamped| stamped.item)
    }

    /// Takes the next item, and waits for up to `wait` until there is one. It sleeps meanwhile, but only after
    /// [`InboxConfig::spin`]. Always call it from the same thread: senders wake the one that slept first.
    pub fn next(&mut self, wait: Duration) -> Next<T> {
        let mut deadline = None;
        let mut spin_until = None;
        loop {
            if let Some(item) = self.try_next() {
                return Next::Item(item);
            }
            if self.is_closed() {
                return Next::Closed;
            }
            let now = Instant::now();
            let left = match *deadline.get_or_insert_with(|| now.checked_add(wait)) {
                Some(deadline) => deadline.saturating_duration_since(now),
                // Too far away for the clock.
                None => wait,
            };
            if left.is_zero() {
                return Next::TimedOut;
            }
            if !self.config.spin.is_zero() {
                let until = *spin_until.get_or_insert_with(|| now.checked_add(self.config.spin));
                if until.is_none_or(|until| now < until) {
                    std::hint::spin_loop();
                    continue;
                }
            }
            let wake = Arc::clone(&self.wake);
            wake.sleep(left, || {
                let has_market_data = self.earliest_feed().is_some();
                self.hold_an_event();
                has_market_data || self.held.is_some() || self.is_closed()
            });
        }
    }

    /// The settings that it was created with.
    pub fn config(&self) -> InboxConfig {
        self.config
    }

    /// How many items of all feeds went through a spill queue so far.
    pub fn spilled(&self) -> u64 {
        self.spilled.load(Ordering::Relaxed)
    }

    fn hold_an_event(&mut self) {
        if self.held.is_none() && !self.are_events_closed {
            match self.events.try_recv() {
                Ok(event) => self.held = Some(event),
                Err(TryRecvError::Empty) => {}
                Err(TryRecvError::Disconnected) => self.are_events_closed = true,
            }
        }
    }

    /// Of the feeds with an item to take, the one whose first item has the lowest stamp. An item that is pushed
    /// during the search can be missed, so the stamps are not in order across feeds. Removes feeds that are finished.
    fn earliest_feed(&mut self) -> Option<usize> {
        self.feeds.retain_mut(|feed| !feed.is_finished());
        let firsts = self.feeds.iter_mut().enumerate();
        firsts.filter_map(|(at, feed)| Some((feed.peek()?.stamp, at))).min().map(|(_, at)| at)
    }

    fn is_closed(&self) -> bool {
        self.are_events_closed && self.held.is_none() && self.feeds.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all<T>(inbox: &mut Inbox<T>) -> Vec<T> {
        std::iter::from_fn(|| inbox.try_next()).collect()
    }

    #[test]
    fn events_are_taken_before_market_data_that_came_earlier() {
        let (events, mut inbox) = inbox(InboxConfig::default());
        let mut feed = inbox.add_feed(4);
        feed.push("quote 1").unwrap();
        feed.push("quote 2").unwrap();
        events.send("fill 1").unwrap();
        events.send("fill 2").unwrap();
        assert_eq!(all(&mut inbox), ["fill 1", "fill 2", "quote 1", "quote 2"]);
    }

    #[test]
    fn market_data_gets_through_between_many_events() {
        let (events, mut inbox) = inbox(InboxConfig { event_burst: 3, ..InboxConfig::default() });
        let mut feed = inbox.add_feed(4);
        // Without market data, events do not use up their turn.
        (0..5).for_each(|_| events.send('e').unwrap());
        assert_eq!(all(&mut inbox).len(), 5);
        (0..2).for_each(|_| feed.push('m').unwrap());
        (0..8).for_each(|_| events.send('e').unwrap());
        assert_eq!(all(&mut inbox).into_iter().collect::<String>(), "eeemeeemee");
    }

    #[test]
    fn feeds_are_merged_in_the_order_they_were_pushed() {
        let (_events, mut inbox) = inbox(InboxConfig::default());
        let mut feeds = [inbox.add_feed(2), inbox.add_feed(2)];
        // More than the rings hold, so both ways are merged.
        let pushes = [0, 1, 1, 0, 0, 0, 1, 1, 1, 0].into_iter().enumerate();
        pushes.for_each(|(n, feed)| feeds[feed].push(n).unwrap());
        assert_eq!(all(&mut inbox), (0..10).collect::<Vec<_>>());
        assert!(inbox.spilled() > 0);
    }

    /// The search through the empty feeds leaves time for the sender to send both while the receiver is looking.
    #[test]
    fn an_event_overtakes_market_data_that_the_same_thread_pushed_after_it() {
        let (events, mut inbox) = inbox(InboxConfig::default());
        let empty: Vec<_> = (0..4_096).map(|_| inbox.add_feed(1)).collect();
        let mut feed = inbox.add_feed(4);
        let (go, started) = mpsc::channel();
        let sender = std::thread::spawn(move || {
            for () in started {
                events.send("halt").unwrap();
                feed.push("quote").unwrap();
            }
        });
        for _ in 0..500 {
            go.send(()).unwrap();
            let mut take = || std::iter::repeat_with(|| inbox.try_next()).flatten().next();
            assert_eq!([take(), take()], [Some("halt"), Some("quote")]);
        }
        drop((go, empty));
        sender.join().unwrap();
    }

    /// The sender waits until the receiver sleeps, so nothing but the bell can end the sleep.
    #[test]
    fn a_sleeping_receiver_is_woken_by_an_event_by_market_data_and_by_the_last_sender_that_goes() {
        let (events, mut inbox) = inbox(InboxConfig::default());
        let mut feed = inbox.add_feed(4);
        let wake = Arc::clone(&inbox.wake);
        let until_asleep = move || {
            while !wake.is_asleep() {
                std::thread::yield_now();
            }
        };
        let (woken, items) = mpsc::channel();
        std::thread::spawn(move || {
            loop {
                let next = inbox.next(Duration::MAX);
                if woken.send(next).is_err() || next == Next::Closed {
                    return;
                }
            }
        });
        let next = || items.recv_timeout(Duration::from_secs(20)).expect("the receiver was not woken");
        until_asleep();
        events.send(1).unwrap();
        assert_eq!(next(), Next::Item(1));
        until_asleep();
        feed.push(2).unwrap();
        assert_eq!(next(), Next::Item(2));
        until_asleep();
        drop(events);
        until_asleep();
        drop(feed);
        assert_eq!(next(), Next::Closed);
    }

    /// The spin is far longer than the test, so a receiver that sleeps at all does not spin for as long as it should.
    /// The last one is more than the clock can count.
    #[test]
    fn a_spinning_receiver_does_not_sleep_while_it_waits() {
        assert_eq!(Instant::now().checked_add(Duration::MAX), None);
        for spin in [Duration::from_millis(3_600_000), Duration::from_millis(u64::MAX), Duration::MAX] {
            let (events, mut inbox) = inbox(InboxConfig { spin, ..InboxConfig::default() });
            let mut feed = inbox.add_feed(4);
            assert_eq!(inbox.next(Duration::from_millis(1)), Next::TimedOut);
            let (taken, is_taken) = mpsc::channel();
            let sender = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(1));
                feed.push("quote").unwrap();
                // If both were there at once, the fill would come first.
                is_taken.recv().unwrap();
                std::thread::sleep(Duration::from_millis(1));
                events.send("fill").unwrap();
            });
            let mut next = || inbox.next(Duration::from_secs(20));
            assert_eq!(next(), Next::Item("quote"));
            taken.send(()).unwrap();
            assert_eq!([next(), next()], [Next::Item("fill"), Next::Closed]);
            sender.join().unwrap();
            assert!(!inbox.wake.has_slept(), "{spin:?}");
        }
    }

    #[test]
    fn a_receiver_without_a_spin_sleeps_while_it_waits() {
        let (_events, mut inbox) = inbox::<()>(InboxConfig::default());
        assert_eq!(inbox.next(Duration::from_millis(1)), Next::TimedOut);
        assert!(inbox.wake.has_slept());
    }

    /// Nothing is lost at the change from spinning to sleeping.
    #[test]
    fn a_receiver_that_spun_in_vain_sleeps_and_is_woken() {
        let (events, mut inbox) =
            inbox(InboxConfig { spin: Duration::from_micros(50), ..InboxConfig::default() });
        let wake = Arc::clone(&inbox.wake);
        let sender = std::thread::spawn(move || {
            for n in 0..2_000 {
                // Some come during the change, and some after it.
                while n % 100 == 0 && !wake.is_asleep() {
                    std::thread::yield_now();
                }
                (0..n % 97).for_each(|_| std::thread::yield_now());
                events.send(n).unwrap();
            }
        });
        for n in 0..2_000 {
            assert_eq!(inbox.next(Duration::from_secs(20)), Next::Item(n));
        }
        assert_eq!(inbox.next(Duration::from_secs(20)), Next::Closed);
        sender.join().unwrap();
    }

    #[test]
    fn senders_get_their_item_back_when_the_inbox_is_gone() {
        let (events, mut inbox) = inbox(InboxConfig::default());
        let mut feed = inbox.add_feed(4);
        drop(inbox);
        assert_eq!((events.send(1), feed.push(2)), (Err(1), Err(2)));
    }
}
