//! Data that is requested instead of streamed. Once a day has ended, everything about it is asked for, checked and
//! stored.
//!
//! A [`Source`] says three things: what to ask, which rows the answers make, and what the rows have to agree with.
//! The rest is the same for all sources: [`Fetch`] stays within the rate limit, keeps every answer as it came,
//! continues after an interruption, and stores the day as Parquet. [`rebuild`] makes the same file again from the
//! stored answers alone.
//!
//! - [`TokenSupply`]: how much of a stablecoin was issued and redeemed, decoded from the event logs of Ethereum
//! - [`FxRates`]: the euro reference rates of the European Central Bank

mod answers;
mod fetch;
mod fx_rates;
pub mod simulated;
mod token_supply;

pub use answers::{Answer, Answers};
pub use fetch::{Fetch, Outcome, rebuild};
pub use fx_rates::{ECB, FxRates};
pub use token_supply::{TokenSupply, tokens};

use tp_schema::UtcDay;
use tp_store::{SourceId, SourceRows};

/// One kind of data for finished days.
pub trait Source {
    fn id(&self) -> &SourceId;

    /// Looks at the answers so far and says what comes next. The same answers have to give the same plan. It is called
    /// again after the requests were answered or refused, so it must not ask again for something that has an answer.
    fn plan(&self, day: UtcDay, answers: &Answers) -> Result<Plan, String>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Plan {
    /// Make these requests.
    Ask(Vec<String>),
    /// The day is not complete at the source yet, and why.
    NotYet(String),
    Done(SourceRows),
}
