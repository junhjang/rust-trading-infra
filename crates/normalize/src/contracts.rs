use crate::codec::{DecodeError, VenueCodec, codec_for};
use std::collections::BTreeMap;
use tp_schema::*;

/// The coins in one contract of each symbol. Turns quantities into coins if the exchange counts contracts.
pub struct ContractSizes {
    codec: &'static dyn VenueCodec,
    sizes: BTreeMap<Symbol, Qty>,
}

impl ContractSizes {
    pub fn new(venue: Venue, known: Vec<(Symbol, Qty)>) -> Self {
        ContractSizes { codec: codec_for(venue), sizes: known.into_iter().collect() }
    }

    pub fn sizes(&self) -> Vec<(Symbol, Qty)> {
        self.sizes.iter().map(|(symbol, size)| (symbol.clone(), *size)).collect()
    }

    /// Takes the sizes from a response to [`VenueCodec::contract_requests`]. Ignores other responses.
    pub fn learn(&mut self, request: &str, payload: &[u8]) -> Result<(), DecodeError> {
        self.sizes.extend(self.codec.decode_contracts(request, payload)?);
        Ok(())
    }

    /// Whether quantities of this symbol can be turned into coins.
    pub fn knows(&self, symbol: &Symbol) -> bool {
        !self.codec.counts_contracts(symbol) || self.sizes.contains_key(symbol)
    }

    pub fn to_coins(&self, record: &mut Record) -> Result<(), DecodeError> {
        let symbol = record.symbol();
        // Prices and rates do not depend on the size of a contract.
        if matches!(record, Record::Mark(_)) || !self.codec.counts_contracts(symbol) {
            return Ok(());
        }
        let unknown = || DecodeError::UnknownContractSize(symbol.clone());
        let size = *self.sizes.get(symbol).ok_or_else(unknown)?;
        let convert = |qty: &mut Qty| match qty.times(size) {
            Some(coins) => {
                *qty = coins;
                Ok(())
            }
            None => Err(DecodeError::Malformed {
                kind: "quantity",
                detail: format!("{qty} contracts of {size} cannot be stored"),
            }),
        };
        match record {
            Record::Trade(t) => convert(&mut t.qty),
            Record::Quote(q) => convert(&mut q.bid_qty).and_then(|()| convert(&mut q.ask_qty)),
            Record::Mark(_) => Ok(()),
            Record::Depth(d) => d.bids.iter_mut().chain(&mut d.asks).try_for_each(|l| convert(&mut l.qty)),
        }
    }
}
