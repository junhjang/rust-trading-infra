//! Turns raw messages into normalized records and gaps. Does not touch clocks, files or the network.
//!
//! Live collection and day close both use [`Normalizer`], so the same journal
//! entries give the same records.
//! Quantities are always in coins, also if the exchange counts contracts.
//! Implementations of [`VenueCodec`] know the format of each exchange.

mod book;
mod codec;
mod contracts;
mod normalizer;
mod sequence;

pub mod binance_usdm;
pub mod okx;

pub use codec::{
    Coverage, DecodeError, Decoded, InstrumentResult, OfficialBars, Position, RestRequest, Settled,
    Subscription, VenueCodec, codec_for,
};
pub use contracts::ContractSizes;
pub use normalizer::{
    Break, Normalized, Normalizer, NormalizerState, NormalizerStats, Progress, UnparsedFrame,
};
pub use sequence::{Sequence, SequenceOutcome};
