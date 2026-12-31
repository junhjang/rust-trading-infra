//! A queue from one thread to one other: a ring buffer, and a spill queue for what does not fit.
//!
//! While `is_spilling` is set, every new item goes to the spill queue. The reader takes from the spill queue only when
//! the ring is empty, and clears `is_spilling` only when it sees under the lock that the spill queue is empty too. So
//! items come out in the order they went in.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::vec;

/// The spill queue grows by chunks of this many items. The items never move, and the reader takes all chunks at
/// once, so the lock is held for a short time however many items there are.
const CHUNK: usize = 256;

type Chunks<T> = VecDeque<Vec<T>>;

struct Spill<T> {
    chunks: Mutex<Chunks<T>>,
    /// Changed only under the lock, so a `Relaxed` load is exact there. Without the lock it only says where to look. The
    /// ring and the lock make the items themselves visible.
    ///
    /// The writer sets it, so it never misses its own `true`. If it reads `false` (`Acquire`), the reader has cleared it
    /// (`Release`) after taking everything that spilled, and a new item in the ring is behind all of that. The reader can
    /// miss a `true` for a moment. Then it finds nothing, and the fences in [`wake`](crate::wake) make it look again before
    /// it sleeps.
    is_spilling: AtomicBool,
}

impl<T> Spill<T> {
    /// Nothing that can panic leaves the chunks half changed, so they are used even if the other side panicked.
    fn lock(&self) -> MutexGuard<'_, Chunks<T>> {
        self.chunks.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(crate) struct Producer<T> {
    ring: rtrb::Producer<T>,
    spill: Arc<Spill<T>>,
    /// Counts every item that goes to the spill queue. Only a number to show, so `Relaxed` is enough.
    spilled: Arc<AtomicU64>,
    /// The next chunk, so that no items are allocated while the lock is held. The list of chunks can still grow.
    spare: Vec<T>,
}

pub(crate) struct Consumer<T> {
    ring: rtrb::Consumer<T>,
    spill: Arc<Spill<T>>,
    /// Chunks that were taken out of the spill queue. They are older than anything in the ring.
    taken: Chunks<T>,
    current: vec::IntoIter<T>,
}

pub(crate) fn queue<T>(capacity: usize, spilled: Arc<AtomicU64>) -> (Producer<T>, Consumer<T>) {
    let (into, out) = rtrb::RingBuffer::new(capacity);
    let spill = Arc::new(Spill { chunks: Mutex::default(), is_spilling: AtomicBool::new(false) });
    let producer = Producer { ring: into, spill: Arc::clone(&spill), spilled, spare: Vec::new() };
    (producer, Consumer { ring: out, spill, taken: VecDeque::new(), current: Vec::new().into_iter() })
}

impl<T> Producer<T> {
    /// Returns the item if the reader is gone.
    pub(crate) fn push(&mut self, item: T) -> Result<(), T> {
        if self.ring.is_abandoned() {
            return Err(item);
        }
        if self.spill.is_spilling.load(Ordering::Acquire) {
            self.push_to_spill(item);
        } else if let Err(rtrb::PushError::Full(item)) = self.ring.push(item) {
            self.push_to_spill(item);
        }
        Ok(())
    }

    #[cold]
    fn push_to_spill(&mut self, mut item: T) {
        if self.spare.capacity() == 0 {
            self.spare = Vec::with_capacity(CHUNK);
        }
        let mut chunks = self.spill.lock();
        // The reader may have caught up in the meantime.
        if !self.spill.is_spilling.load(Ordering::Relaxed) {
            match self.ring.push(item) {
                Ok(()) => return,
                Err(rtrb::PushError::Full(back)) => item = back,
            }
            self.spill.is_spilling.store(true, Ordering::Release);
        }
        match chunks.back_mut() {
            Some(last) if last.len() < CHUNK => last.push(item),
            _ => {
                let mut chunk = std::mem::take(&mut self.spare);
                chunk.push(item);
                chunks.push_back(chunk);
            }
        }
        self.spilled.fetch_add(1, Ordering::Relaxed);
    }
}

impl<T> Consumer<T> {
    pub(crate) fn pop(&mut self) -> Option<T> {
        self.turn_to_the_next_chunk();
        self.current.next().or_else(|| self.ring.pop().ok())
    }

    pub(crate) fn peek(&mut self) -> Option<&T> {
        self.turn_to_the_next_chunk();
        self.current.as_slice().first().or_else(|| self.ring.peek().ok())
    }

    /// The writer is gone, and nothing is left.
    pub(crate) fn is_finished(&mut self) -> bool {
        if !self.ring.is_abandoned() {
            return false;
        }
        // The check itself is `Relaxed`, but the writer gave up its end with `Release`. After this fence, everything it
        // pushed is visible, so an empty queue stays empty.
        fence(Ordering::Acquire);
        self.peek().is_none()
    }

    /// Afterwards the oldest item is the first of `current`, or of the ring if `current` is empty.
    fn turn_to_the_next_chunk(&mut self) {
        if !self.current.as_slice().is_empty() {
            return;
        }
        if self.taken.is_empty() && self.ring.is_empty() && self.spill.is_spilling.load(Ordering::Acquire) {
            let mut chunks = self.spill.lock();
            if !self.ring.is_empty() {
                // The writer filled the ring and began to spill between the two checks above.
                return;
            }
            if chunks.is_empty() {
                self.spill.is_spilling.store(false, Ordering::Release);
            }
            std::mem::swap(&mut self.taken, &mut *chunks);
        }
        if let Some(chunk) = self.taken.pop_front() {
            self.current = chunk.into_iter();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn small() -> (Producer<u32>, Consumer<u32>, Arc<AtomicU64>) {
        let spilled = Arc::new(AtomicU64::new(0));
        let (producer, consumer) = queue(4, Arc::clone(&spilled));
        (producer, consumer, spilled)
    }

    #[test]
    fn a_full_ring_spills_and_keeps_the_order() {
        let (mut producer, mut consumer, spilled) = small();
        (0..10).for_each(|n| producer.push(n).unwrap());
        assert_eq!(spilled.load(Ordering::Relaxed), 6);
        // The first item leaves room in the ring, but the ones that spilled are older than the next.
        assert_eq!(consumer.pop(), Some(0));
        producer.push(10).unwrap();
        assert_eq!(consumer.peek(), Some(&1));
        assert_eq!(std::iter::from_fn(|| consumer.pop()).collect::<Vec<_>>(), (1..=10).collect::<Vec<_>>());

        // Empty again, so the ring is enough.
        (0..4).for_each(|n| producer.push(n).unwrap());
        assert_eq!(spilled.load(Ordering::Relaxed), 7);
        assert_eq!(std::iter::from_fn(|| consumer.pop()).collect::<Vec<_>>(), [0, 1, 2, 3]);
    }
}
