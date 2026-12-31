use crate::day::QualityError;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::path::Path;
use tp_journal::{DayFiles, SegmentReader, list_days};
use tp_normalize::{ContractSizes, codec_for};
use tp_schema::*;
use tp_store::{Backfilled, Catalog, Dataset, InputFile, Manifest};

/// Trades that were missing on a day, as far as responses with them are in the journal.
#[derive(Debug, Default)]
pub struct Backfill {
    /// Per symbol, by trade ID.
    pub trades: BTreeMap<Symbol, BTreeMap<u64, Trade>>,
    /// Requests that were answered. They need not be made again.
    pub answered: BTreeSet<String>,
    /// Requests for this day whose response cannot be read, and why.
    pub unusable: BTreeMap<String, String>,
    /// The gaps of the day, without the trades that were recovered while it was collected.
    pub left: Vec<Gap>,
    inputs: Vec<InputFile>,
}

/// The parts of `ids` that are not in `there`. These are sorted and lie within `ids`.
pub fn ids_left(ids: Range<u64>, there: impl Iterator<Item = u64>) -> Vec<Range<u64>> {
    let mut left = Vec::new();
    let mut next = ids.start;
    for id in there.chain([ids.end]) {
        if next < id {
            left.push(next..id);
        }
        next = id + 1;
    }
    left
}

/// The missing trades of each symbol, by ID. Leaves out gaps whose IDs are not known.
fn missing_trades(gaps: &[Gap]) -> impl Iterator<Item = (&Symbol, Range<u64>)> {
    let trades = gaps.iter().filter(|g| g.stream.channel == Channel::Trades);
    trades.map(|g| (&g.stream.symbol, g.missing_ids())).filter(|(_, ids)| !ids.is_empty())
}

/// Reads the trades that `gaps` miss from the two journals with responses to trade requests: `refill` has those of
/// requests made while the day was collected, and `backfill` those of the daily job.
pub fn load_backfill(
    journal_root: &Path,
    refill: &str,
    backfill: &str,
    venue: Venue,
    day: UtcDay,
    gaps: Vec<Gap>,
) -> Result<Backfill, QualityError> {
    // What could not be read here is requested by the daily job, so only the trades and their files count.
    let refilled = load_responses(journal_root, refill, venue, day, &gaps)?;
    let left: Vec<Gap> = gaps.into_iter().flat_map(|gap| refilled.left_of(gap)).collect();
    let mut found = load_responses(journal_root, backfill, venue, day, &left)?;
    for (symbol, trades) in refilled.trades {
        found.trades.entry(symbol).or_default().extend(trades);
    }
    found.inputs.splice(0..0, refilled.inputs);
    found.left = left;
    Ok(found)
}

/// Reads the trades that `gaps` miss from one journal.
fn load_responses(
    journal_root: &Path,
    endpoint: &str,
    venue: Venue,
    day: UtcDay,
    gaps: &[Gap],
) -> Result<Backfill, QualityError> {
    let mut found = Backfill::default();
    let mut missing: BTreeMap<&Symbol, Vec<Range<u64>>> = BTreeMap::new();
    missing_trades(gaps).for_each(|(symbol, ids)| missing.entry(symbol).or_default().push(ids));
    if missing.is_empty() {
        return Ok(found);
    }
    let codec = codec_for(venue);
    let symbols: Vec<Symbol> = missing.keys().map(|s| (*s).clone()).collect();
    let trades = missing_trades(gaps).flat_map(|(symbol, ids)| codec.trade_requests(symbol, ids));
    let of_day: BTreeSet<String> =
        trades.chain(codec.contract_requests(&symbols)).map(|request| request.path).collect();
    let is_missing = |trade: &Trade| {
        missing.get(&trade.symbol).is_some_and(|all| all.iter().any(|ids| ids.contains(&trade.trade_id)))
    };
    let mut contracts = ContractSizes::new(venue, Vec::new());
    for folder in list_days(journal_root, endpoint)?.into_iter().filter(|folder| *folder >= day) {
        for path in DayFiles::new(journal_root, endpoint, folder).segments()? {
            let mut used = false;
            for entry in SegmentReader::open(&path)? {
                let frame = match entry {
                    Ok(JournalEntry::Frame(frame)) => frame,
                    Ok(_) => continue,
                    // The rest of the file is lost. What it held is requested again.
                    Err(damage) => {
                        found.unusable.insert(format!("{endpoint}/date={folder}"), damage.to_string());
                        continue;
                    }
                };
                let Origin::Rest { request } = &frame.origin else { continue };
                found.answered.insert(request.clone());
                let read = contracts.learn(request, &frame.payload).and_then(|()| {
                    let mut trades = codec.decode_trades(request, &frame.payload, frame.ts_recv)?;
                    trades.retain(is_missing);
                    let in_coins = |trade| {
                        let mut record = Record::Trade(trade);
                        contracts.to_coins(&mut record).map(|()| record)
                    };
                    trades.into_iter().map(in_coins).collect::<Result<Vec<_>, _>>()
                });
                let records = match read {
                    Ok(records) => records,
                    // Asking again would give the same. The day goes on without these trades.
                    Err(why) if of_day.contains(request) => {
                        found.unusable.insert(request.clone(), why.to_string());
                        continue;
                    }
                    Err(_) => continue,
                };
                found.unusable.remove(request);
                for record in records {
                    if let Record::Trade(trade) = record {
                        used = true;
                        found.trades.entry(trade.symbol.clone()).or_default().insert(trade.trade_id, trade);
                    }
                }
            }
            if used {
                found.inputs.push(InputFile::of(endpoint, folder, &path)?);
            }
        }
    }
    Ok(found)
}

impl Backfill {
    /// The gaps that remain of `gap`, one for each run of trades that are still missing.
    fn left_of(&self, gap: Gap) -> Vec<Gap> {
        let there = self.trades.get(&gap.stream.symbol).into_iter();
        let there = there.flat_map(|trades| trades.range(gap.missing_ids())).map(|(id, _)| *id);
        let part = |ids: Range<u64>| {
            let (missing, first_missing) = (Some(ids.end - ids.start), Some(ids.start));
            Gap { missing, first_missing, ..gap.clone() }
        };
        ids_left(gap.missing_ids(), there).into_iter().map(part).collect()
    }

    /// The requests that are still needed for these gaps.
    pub fn requests(&self, venue: Venue, gaps: &[Gap]) -> Vec<tp_normalize::RestRequest> {
        let codec = codec_for(venue);
        let all = missing_trades(gaps).flat_map(|(symbol, ids)| codec.trade_requests(symbol, ids));
        all.filter(|request| !self.answered.contains(&request.path)).collect()
    }

    /// Stores the trades of the day. `None` if there are none and never were.
    pub fn store(
        self,
        catalog: &Catalog,
        venue: Venue,
        day: UtcDay,
    ) -> Result<Option<Manifest>, QualityError> {
        // Trades that are no longer missing have to go, so an empty result can be a new one.
        if self.trades.is_empty() && catalog.manifest(Dataset::Backfill, venue, day)?.is_none() {
            return Ok(None);
        }
        let count = self.trades.values().map(|t| t.len() as u64).sum();
        let rows = self
            .trades
            .into_iter()
            .map(|(symbol, trades)| (symbol, trades.into_values().map(Backfilled).collect::<Vec<_>>()));
        let counts = BTreeMap::from([("records".to_string(), count)]);
        Ok(Some(catalog.commit(venue, day, self.inputs, rows.collect(), counts)?))
    }
}

/// How many missing trades of a day there are, and how many of them were backfilled.
pub fn backfilled(catalog: &Catalog, venue: Venue, day: UtcDay) -> Result<(u64, u64), QualityError> {
    let gaps = catalog.gaps(venue, day)?.unwrap_or_default();
    let missing = missing_trades(&gaps).map(|(_, ids)| ids.end - ids.start).sum();
    let left: u64 = still_missing(catalog, venue, day, gaps)?.iter().filter_map(|g| g.missing).sum();
    Ok((missing, missing - left))
}

/// Subtracts the backfilled trades from `missing` of each trade gap. A gap that was filled completely has
/// `missing` 0, like a break in which nothing was lost.
pub fn still_missing(
    catalog: &Catalog,
    venue: Venue,
    day: UtcDay,
    mut gaps: Vec<Gap>,
) -> Result<Vec<Gap>, QualityError> {
    for symbol in catalog.symbols::<Backfilled>(venue, day)? {
        let ids: Result<BTreeSet<u64>, _> =
            catalog.rows::<Backfilled>(venue, day, &symbol)?.map(|row| row.map(|r| r.0.trade_id)).collect();
        let ids = ids?;
        let stream = StreamKey::new(venue, Channel::Trades, symbol);
        for gap in gaps.iter_mut().filter(|g| g.stream == stream) {
            let there = ids.range(gap.missing_ids()).count() as u64;
            gap.missing = gap.missing.map(|n| n - there);
        }
    }
    Ok(gaps)
}

#[cfg(test)]
#[allow(clippy::single_range_in_vec_init)]
mod tests {
    use super::*;

    #[test]
    fn what_is_left_is_everything_around_the_trades_that_are_there() {
        assert_eq!(ids_left(10..15, [].into_iter()), [10..15]);
        assert_eq!(ids_left(10..15, [10, 12, 13].into_iter()), [11..12, 14..15]);
        assert_eq!(ids_left(10..15, 11..15), [10..11]);
        assert_eq!(ids_left(10..15, 10..15), []);
        assert_eq!(ids_left(0..0, [].into_iter()), []);
    }
}
