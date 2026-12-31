use crate::backfill::still_missing;
use crate::bars::BarBuilder;
use crate::reconcile::{MinuteVerdict, OfficialDay, OwnDay, ReconcileReport, reconcile};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use tp_journal::{DayFiles, JournalError, SegmentReader, list_days};
use tp_normalize::{Coverage, codec_for};
use tp_schema::*;
use tp_store::{Arrived, Backfilled, Catalog, Dataset, InputFile, Manifest, StoreError};

/// A generous upper bound on how long a trade takes to reach the collector.
const DELIVERY_MARGIN_NS: i64 = time::NS_PER_S;
/// How far into the next day to look for trades that happened before midnight.
const LATE_TRADES_NS: i64 = time::NS_PER_MINUTE;

#[derive(Debug)]
pub enum QualityError {
    Store(StoreError),
    Journal(JournalError),
    /// The day has not been closed yet.
    DayNotClosed,
}

impl fmt::Display for QualityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QualityError::Store(e) => write!(f, "{e}"),
            QualityError::Journal(e) => write!(f, "{e}"),
            QualityError::DayNotClosed => f.write_str("the market data of this day is not closed yet"),
        }
    }
}

impl std::error::Error for QualityError {}

impl From<StoreError> for QualityError {
    fn from(e: StoreError) -> Self {
        QualityError::Store(e)
    }
}

impl From<JournalError> for QualityError {
    fn from(e: JournalError) -> Self {
        QualityError::Journal(e)
    }
}

/// The comparison of one day.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DayQuality {
    pub venue: Venue,
    pub day: UtcDay,
    pub symbols: BTreeMap<Symbol, ReconcileReport>,
    /// Requests for official bars whose response cannot be read, and why.
    pub unusable: BTreeMap<String, String>,
}

impl DayQuality {
    pub fn count(&self, verdict: MinuteVerdict) -> u32 {
        self.symbols.values().map(|r| r.count(verdict)).sum()
    }

    /// Minutes of all symbols by verdict.
    pub fn totals(&self) -> BTreeMap<MinuteVerdict, u32> {
        let mut totals = BTreeMap::new();
        for (verdict, count) in self.symbols.values().flat_map(|r| &r.verdicts) {
            *totals.entry(*verdict).or_default() += count;
        }
        totals
    }
}

/// The official bars of a day, as far as responses with them are in the journal.
#[derive(Debug, Default)]
pub struct FetchedBars {
    pub symbols: BTreeMap<Symbol, OfficialDay>,
    /// Requests whose response cannot be read, and why. They need not be made again.
    pub unusable: BTreeMap<String, String>,
    inputs: Vec<InputFile>,
}

/// Collects the official bars of a day from their journal, no matter on which later day they were fetched.
pub fn load_official_bars(
    journal_root: &Path,
    endpoint: &str,
    venue: Venue,
    day: UtcDay,
) -> Result<FetchedBars, QualityError> {
    let codec = codec_for(venue);
    let mut found = FetchedBars::default();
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
                let within = |asked: Coverage| {
                    let (from, to) = (asked.from.max(day.start()), asked.to.min(day.end()));
                    (from < to).then_some((from, to))
                };
                if codec.bar_range(request).ok().and_then(|(_, asked)| within(asked)).is_none() {
                    continue;
                }
                let answer = match codec.decode_bars(request, &frame.payload, frame.ts_recv) {
                    Ok(answer) => answer,
                    // Asking again would give the same. The minutes stay unknown.
                    Err(why) => {
                        found.unusable.insert(request.clone(), why.to_string());
                        continue;
                    }
                };
                found.unusable.remove(request);
                let Some((from, to)) = within(answer.coverage) else { continue };
                used = true;
                let of_day = found.symbols.entry(answer.symbol).or_default();
                of_day.coverage.push((from, to));
                of_day.bars.extend(answer.bars.into_iter().filter(|b| b.ts_open.day() == day));
            }
            if used {
                found.inputs.push(InputFile::of(endpoint, folder, &path)?);
            }
        }
    }
    for official in found.symbols.values_mut() {
        // If a minute was fetched twice, the later one contains corrections by the exchange.
        official.bars.sort_by_key(|b| (b.ts_open, std::cmp::Reverse(b.ts_recv)));
        official.bars.dedup_by_key(|b| b.ts_open);
    }
    Ok(found)
}

/// Compares one day and stores both own and official bars. Trades that were backfilled count like others, and
/// a gap that was filled no longer explains a difference.
///
/// A trade just before midnight can arrive on the next day, and is stored there. If no later day is closed yet,
/// the last minute may stay [`MinuteVerdict::Unknown`]. Trades that were missed at the end of a day are
/// backfilled on the later day on which the gap ended. Run this again once that day is closed.
///
/// `part_of_day` has the symbols that were not collected from the start to the end of the day, and from when until
/// when they were. There is no verdict on their other minutes.
pub fn reconcile_day(
    catalog: &Catalog,
    journal_root: &Path,
    bars_endpoint: &str,
    venue: Venue,
    day: UtcDay,
    part_of_day: &BTreeMap<Symbol, (TsNs, TsNs)>,
) -> Result<(DayQuality, Manifest), QualityError> {
    let mut gaps = catalog.gaps(venue, day)?.ok_or(QualityError::DayNotClosed)?;
    let after_midnight = catalog.gaps(venue, day.next())?;
    let mut later = catalog.days(Dataset::Market, venue)?;
    later.retain(|closed| *closed > day);
    let complete_to = if later.is_empty() { day.end().plus_ns(-DELIVERY_MARGIN_NS) } else { day.end() };
    gaps = still_missing(catalog, venue, day, gaps)?;
    gaps.extend(still_missing(catalog, venue, day.next(), after_midnight.unwrap_or_default())?);
    let FetchedBars { symbols: mut official, unusable, inputs } =
        load_official_bars(journal_root, bars_endpoint, venue, day)?;
    let mut symbols = catalog.symbols::<Arrived<Trade>>(venue, day)?;
    symbols.extend(official.keys().cloned());
    symbols.sort();
    symbols.dedup();

    let mut quality = DayQuality { venue, day, symbols: BTreeMap::new(), unusable };
    let mut stored: BTreeMap<Symbol, Vec<Bar>> = BTreeMap::new();
    for symbol in symbols {
        let bars = own_bars(catalog, venue, day, &later, &symbol)?;
        let own = OwnDay { bars, complete_to, collected: part_of_day.get(&symbol).copied() };
        let official = official.remove(&symbol).unwrap_or_default();
        let stream = StreamKey::new(venue, Channel::Trades, symbol.clone());
        let gaps: Vec<Gap> = gaps.iter().filter(|g| g.stream == stream).cloned().collect();
        let compared = reconcile(&own, &official, &gaps, (day.start(), day.end()), DELIVERY_MARGIN_NS);
        quality.symbols.insert(symbol.clone(), compared.report);
        stored.insert(symbol, own.bars.into_iter().chain(official.bars).collect());
    }
    let counts = [
        MinuteVerdict::Match,
        MinuteVerdict::NoTrade,
        MinuteVerdict::ExplainedByGap,
        MinuteVerdict::Unexplained,
        MinuteVerdict::Unknown,
    ];
    let counts = counts.map(|v| (format!("minutes_{v:?}").to_lowercase(), u64::from(quality.count(v))));
    let manifest = catalog.commit(venue, day, inputs, stored, counts.into())?;
    Ok((quality, manifest))
}

/// `later` are the closed days after this one.
fn own_bars(
    catalog: &Catalog,
    venue: Venue,
    day: UtcDay,
    later: &[UtcDay],
    symbol: &Symbol,
) -> Result<Vec<Bar>, StoreError> {
    let mut builder = BarBuilder::default();
    for row in catalog.rows::<Arrived<Trade>>(venue, day, symbol)? {
        builder.push(&row?.row);
    }
    let late_until = day.end().plus_ns(LATE_TRADES_NS);
    for row in catalog.rows::<Arrived<Trade>>(venue, day.next(), symbol)? {
        let trade = row?.row;
        if trade.ts_recv >= late_until {
            break;
        }
        builder.push(&trade);
    }
    // The gap in which a trade is missing ends with the next trade, which can be days later.
    for stored_on in std::iter::once(&day).chain(later) {
        for row in catalog.rows::<Backfilled>(venue, *stored_on, symbol)? {
            builder.push(&row?.0);
        }
        if *stored_on > day && catalog.symbols::<Arrived<Trade>>(venue, *stored_on)?.contains(symbol) {
            break;
        }
    }
    // The same rule at the other end: trades of the previous day are in the bars of the previous day.
    Ok(builder.finish().into_iter().filter(|b| b.ts_open.day() == day).collect())
}
