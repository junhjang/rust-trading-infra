//! What happens to a day once it is over ([`DailyJob`]).
//!
//! In this order: raw journal to normalized files, missing trades requested again, official 1-minute bars
//! requested, message formats compared with the last 7 days, comparison with the official bars and the settled funding
//! rates, copy to the replica, deletion of old raw journals.
//!
//! Every step can be repeated. After a failure or a crash, the job starts again and does only what is missing.
//!
//! [`DailyJob::refresh_instruments`] requests the rules of the symbols, such as the tick size, once a day.
//!
//! While a day is being collected, [`live`] watches the connections, and [`Refill`] requests missing trades as soon
//! as they are known to be missing. The daily job requests only what is left.

mod completeness;
mod daily;
mod funding;
mod instruments;
pub mod live;
mod refill;
mod status;

pub use completeness::{Completeness, Incident, Recovered};
pub use daily::{DailyJob, Finished, JobError};
pub use funding::{FundingVerdict, funding_endpoint};
pub use refill::{Refill, Refilled, refill_endpoint};
pub use status::DayStatus;
