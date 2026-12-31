//! Wakes the receiver when it sleeps.
//!
//! A sender writes its item and then looks whether the receiver sleeps. The receiver notes that it sleeps and then
//! looks for items. With a fence between the two steps on both sides, at least one of them sees the other, so no
//! wake-up is lost.
//!
//! The fences have to be `SeqCst`. All threads agree on the order of such fences, and whoever comes second sees what was
//! written before the first one. With `Release` and `Acquire`, a write can still be on its way when the same thread reads,
//! so both sides could miss each other. The flag itself can be `Relaxed`: it carries no data, and the items become visible
//! through the queues they are in.

use std::sync::atomic::{AtomicBool, Ordering, fence};
use std::sync::{Arc, OnceLock};
use std::thread::{self, Thread};
use std::time::Duration;

#[derive(Default)]
pub(crate) struct Wake {
    is_asleep: AtomicBool,
    /// The thread that slept first. There is only one receiver. It is set before the fence, so a sender that sees the
    /// receiver asleep finds it here.
    receiver: OnceLock<Thread>,
}

impl Wake {
    /// Sleeps for at most `time`, unless `is_ready` says that there is something to do. May return early.
    pub(crate) fn sleep(&self, time: Duration, is_ready: impl FnOnce() -> bool) {
        self.receiver.get_or_init(thread::current);
        self.is_asleep.store(true, Ordering::Relaxed);
        fence(Ordering::SeqCst);
        if !is_ready() {
            thread::park_timeout(time);
        }
        // A sender that still sees `true` wakes it once too often. Then the next sleep returns early.
        self.is_asleep.store(false, Ordering::Relaxed);
    }
}

#[cfg(test)]
impl Wake {
    pub(crate) fn is_asleep(&self) -> bool {
        self.is_asleep.load(Ordering::SeqCst)
    }

    /// Whether the receiver ever went to sleep. The first time leaves its thread here.
    pub(crate) fn has_slept(&self) -> bool {
        self.receiver.get().is_some()
    }
}

/// A sender's end. Dropping it rings too, so the receiver notices when the last sender is gone.
#[derive(Clone)]
pub(crate) struct Bell(pub(crate) Arc<Wake>);

impl Bell {
    /// Call it after the item was written.
    pub(crate) fn ring(&self) {
        fence(Ordering::SeqCst);
        if self.0.is_asleep.load(Ordering::Relaxed)
            && let Some(receiver) = self.0.receiver.get()
        {
            receiver.unpark();
        }
    }
}

impl Drop for Bell {
    fn drop(&mut self) {
        self.ring();
    }
}
