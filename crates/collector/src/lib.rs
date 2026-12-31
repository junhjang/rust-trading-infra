//! Receives data from exchanges and keeps it in the raw journal.
//!
//! The logic ([`Session`], [`Backoff`], [`SharedBudget`]) is made of state machines. The clock and the
//! connection are injected as [`Clock`], [`Transport`] and [`Http`]. [`run`] drives them together.

mod backoff;
mod fetch;
#[cfg(feature = "tls")]
mod http;
mod journal_thread;
mod ports;
mod runner;
mod session;
mod ws;

pub use backoff::{Backoff, BackoffConfig, DEFAULT_CAP_NS};
pub use fetch::{FetchError, FetchReport, Fetcher};
#[cfg(feature = "tls")]
pub use http::{HttpClient, JsonRpcClient, PostClient};
pub use journal_thread::{JournalThread, Tap, Tapped};
pub use ports::{Clock, Http, HttpResponse, Received, SystemClock, Transport};
pub use runner::{Hooks, run, step_once};
pub use session::{RENEWED, Renew, Session, SessionConfig, Step};
pub use tp_limits::{BudgetConfig, Permit, ResponseFacts, SharedBudget, Verdict};
pub use ws::{ATTEMPT_TIMEOUT, WebSocketTransport};
