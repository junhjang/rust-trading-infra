//! Turns raw messages into normalized records and gaps. Does not touch clocks, files or the network.
//!
//! Live collection and day close both use [`Normalizer`], so the same journal
//! entries give the same records. [`LineArbiter`] passes on the rows of two connections while they are received.
//! Quantities are always in coins, also if the exchange counts contracts.
//! Implementations of [`VenueCodec`] know the format of each exchange.

mod arbiter;
mod book;
mod codec;
mod contracts;
mod normalizer;
mod sequence;

pub mod binance_usdm;
pub mod okx;

pub use arbiter::{Arbitrated, LineArbiter, LineCount};
pub use codec::{
    Coverage, DecodeError, Decoded, InstrumentResult, OfficialBars, Position, RestRequest, Settled,
    Subscription, VenueCodec, codec_for,
};
pub use contracts::ContractSizes;
pub use normalizer::{
    Break, Decoding, Normalized, Normalizer, NormalizerState, NormalizerStats, Progress, Restart,
    UnparsedFrame,
};
pub use sequence::{Sequence, SequenceOutcome};
