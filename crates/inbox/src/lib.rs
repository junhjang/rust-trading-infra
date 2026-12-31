//! The inbox of a thread that handles two kinds of input: a few events that must not wait, and a lot of market data.
//!
//! Any number of threads send events through an [`EventSender`]. Each market data thread has a [`FeedSender`] of its
//! own, with a lock-free ring buffer. When it is full, items go to a spill queue until the receiver has caught up. Nothing
//! is dropped, and no sender waits for room. The spill queue has a lock, which is held for a short time, and it grows for
//! as long as the receiver is behind.
//!
//! [`Inbox`] hands the items over in this order:
//!
//! - Events come first, in the order they were sent. They overtake market data that came earlier.
//! - After [`InboxConfig::event_burst`] events in a row, one item of waiting market data gets through. Apart from that,
//!   market data that is pushed after an event was sent does not get ahead of it.
//! - Market data of one feed comes in the order it was pushed. Of several feeds, the receiver compares the first items
//!   that it sees at that moment, and takes the one that was pushed first. This is not one order for all feeds: an item
//!   that becomes visible a moment later can be older. The receiver does not wait for it.
//!
//! ```
//! use tp_inbox::{InboxConfig, Next, inbox};
//! use std::time::Duration;
//!
//! let (events, mut inbox) = inbox(InboxConfig::default());
//! let mut feed = inbox.add_feed(1_024);
//! feed.push("quote").unwrap();
//! events.send("fill").unwrap();
//! assert_eq!(inbox.next(Duration::ZERO), Next::Item("fill"));
//! assert_eq!(inbox.next(Duration::ZERO), Next::Item("quote"));
//! assert_eq!(inbox.next(Duration::ZERO), Next::TimedOut);
//! ```

mod inbox;
mod ring;
mod wake;

pub use inbox::{EventSender, FeedSender, Inbox, InboxConfig, Next, inbox};
