//! The funding rates of a day: requested from the exchange, stored beside the rates that were streamed, and
//! compared.
//!
//! The rate that is charged at a funding time is known well before it, and the exchange changes it until then. The
//! streamed rate is the last one that arrived before the time, and the settled one comes from the funding history
//! of the exchange. They need not be the same, so a difference is shown and not alerted. A time without a streamed
//! rate, or without a settled one, is a problem.

use crate::daily::{DailyJob, JobError, at};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use tp_collector::Fetcher;
use tp_journal::{DayFiles, JournalConfig, JournalWriter, SegmentReader, list_days};
use tp_normalize::{Settled, VenueCodec, codec_for};
use tp_quality::QualityError;
use tp_schema::*;
use tp_store::{Arrived, Catalog, CloseReport, InputFile, StoreError};

const STEP: &str = "funding rates";

/// Name of the journal for the responses with settled funding rates.
pub fn funding_endpoint(venue: Venue) -> String {
    format!("{venue}_funding")
}

/// The result of the comparison for one funding time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FundingVerdict {
    /// The streamed rate is the settled one.
    Match,
    /// Both are there, and they are not the same.
    Differs,
    /// The rate is not the settled one or missing, and a gap of the stream covers the time or nothing was collected
    /// then.
    ExplainedByGap,
    /// No rate was streamed for this time, and nothing says why.
    Unexplained,
    /// A rate was streamed for a time that was over when collection ended, and the exchange has not settled one.
    Unknown,
}

/// What the comparison of a day found.
#[derive(Debug, Default)]
pub(crate) struct Compared {
    pub verdicts: BTreeMap<FundingVerdict, u32>,
    /// The largest difference between a streamed and a settled rate.
    pub largest: Option<Rate>,
    /// Requests whose response cannot be read, and why.
    pub unusable: BTreeMap<String, String>,
}

/// The settled rates of a day, as far as responses with them are in the journal.
#[derive(Default)]
struct Answers {
    /// The settled rates of each symbol that has a response, and when it arrived.
    symbols: BTreeMap<Symbol, Vec<(Settled, TsNs)>>,
    /// The requests that were answered.
    answered: BTreeSet<String>,
    unusable: BTreeMap<String, String>,
    inputs: Vec<InputFile>,
}

/// The full minute that is nearest to a time of the exchange, which can be some milliseconds off.
fn funding_time(time: TsNs) -> TsNs {
    time.plus_ns(time::NS_PER_MINUTE / 2).minute()
}

/// Reads the responses of a day from their journal, no matter on which later day they were fetched.
fn load_answers(
    journal_root: &Path,
    endpoint: &str,
    codec: &dyn VenueCodec,
    day: UtcDay,
) -> Result<Answers, QualityError> {
    let mut found = Answers::default();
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
                let Ok((symbol, asked)) = codec.funding_range(request) else { continue };
                if asked.from >= day.end() || asked.to <= day.start() {
                    continue;
                }
                let mut rates = match codec.decode_funding(request, &frame.payload) {
                    Ok(rates) => rates,
                    // Asking again would give the same.
                    Err(why) => {
                        found.unusable.insert(request.clone(), why.to_string());
                        continue;
                    }
                };
                rates.iter_mut().for_each(|r| r.time = funding_time(r.time));
                found.unusable.remove(request);
                used = true;
                found.answered.insert(request.clone());
                let of_day = found.symbols.entry(symbol).or_default();
                // If a time was fetched twice, the later response contains corrections by the exchange.
                of_day.retain(|(old, _)| !rates.iter().any(|new| new.time == old.time));
                of_day.extend(rates.into_iter().filter(|r| r.time.day() == day).map(|r| (r, frame.ts_recv)));
            }
            if used {
                found.inputs.push(InputFile::of(endpoint, folder, &path)?);
            }
        }
    }
    Ok(found)
}

/// The last rate that was streamed before each funding time of `day`, and the last mark price before it. Looks at
/// the day before, too, because the rate for midnight arrives then. OKX sends the two in messages of their own, so a
/// row became known with the later one of them.
fn streamed(
    catalog: &Catalog,
    venue: Venue,
    symbol: &Symbol,
    day: UtcDay,
) -> Result<BTreeMap<TsNs, Settlement>, StoreError> {
    // Settlements whose time has not come yet, by funding time. The mark price is that of the last message before it.
    let mut waiting: BTreeMap<TsNs, Settlement> = BTreeMap::new();
    let mut done = BTreeMap::new();
    let mut mark: Option<(Price, TsNs)> = None;
    let with_mark = |rate: Settlement, mark: Option<(Price, TsNs)>| Settlement {
        mark_price: mark.map(|(price, _)| price),
        ts_recv: mark.map_or(rate.ts_recv, |(_, ts_recv)| ts_recv.max(rate.ts_recv)),
        ..rate
    };
    for stored_on in [UtcDay(day.0 - 1), day] {
        for row in catalog.rows::<Arrived<Mark>>(venue, stored_on, symbol)? {
            let row = row?.row;
            while let Some(entry) = waiting.first_entry().filter(|e| *e.key() <= row.ts_recv) {
                let (time, settlement) = entry.remove_entry();
                done.insert(time, with_mark(settlement, mark));
            }
            mark = row.mark_price.map(|price| (price, row.ts_recv)).or(mark);
            let Some((rate, time)) = row.funding_rate.zip(row.funding_time) else { continue };
            let time = funding_time(time);
            if time.day() != day || time <= row.ts_recv {
                continue;
            }
            let (funding_time, ts_recv, source) = (time, row.ts_recv, SettlementSource::Stream);
            let settlement = Settlement {
                venue,
                symbol: symbol.clone(),
                funding_time,
                ts_recv,
                source,
                rate,
                mark_price: None,
            };
            waiting.insert(time, settlement);
        }
    }
    done.extend(waiting.into_iter().map(|(time, s)| (time, with_mark(s, mark))));
    Ok(done)
}

/// The verdict for each time that either side has. `explained` tells whether a gap covers a time.
fn judge(
    settled: &BTreeMap<TsNs, Rate>,
    streamed: &BTreeMap<TsNs, Rate>,
    explained: impl Fn(TsNs) -> bool,
    collected_until: TsNs,
) -> Vec<(FundingVerdict, Option<Rate>)> {
    let mut verdicts = Vec::new();
    for (time, official) in settled {
        verdicts.push(match streamed.get(time) {
            Some(rate) if rate == official => (FundingVerdict::Match, None),
            // The last rate before a gap is old, and no rate came after it.
            _ if explained(*time) => (FundingVerdict::ExplainedByGap, None),
            Some(rate) => (FundingVerdict::Differs, Some(Fixed((rate.0 - official.0).abs()))),
            None => (FundingVerdict::Unexplained, None),
        });
    }
    // A time after the end of collection may not be settled yet.
    let unsettled = streamed.keys().filter(|time| !settled.contains_key(time) && **time <= collected_until);
    verdicts.extend(unsettled.map(|_| (FundingVerdict::Unknown, None)));
    verdicts
}

impl DailyJob<'_> {
    /// Requests the funding rates that the exchange settled on `day`, for the symbols that have a stream of rates and
    /// that are not answered yet. Returns the requests that the exchange refused, and why.
    pub(crate) fn fetch_funding(
        &self,
        day: UtcDay,
        symbols: &BTreeSet<Symbol>,
        fetcher: &mut Fetcher,
    ) -> Result<BTreeMap<String, String>, JobError> {
        let endpoint = funding_endpoint(self.venue);
        let codec = codec_for(self.venue);
        let known = load_answers(self.journal_root, &endpoint, codec, day).map_err(at(STEP))?;
        let mut writer = JournalWriter::new(self.journal_root, &endpoint, JournalConfig::default());
        let mut rejected = BTreeMap::new();
        for symbol in symbols {
            let mut requests = codec.funding_requests(symbol, day.start(), day.end());
            requests.retain(|r| !known.answered.contains(&r.path) && !known.unusable.contains_key(&r.path));
            let report = fetcher.fetch(requests, |e| writer.append(&e)).map_err(at(STEP))?;
            if report.given_up > 0 {
                let why = report.last_failure.unwrap_or_default();
                return Err(at(STEP)(format!("{symbol}: a request failed, {why}")));
            }
            rejected.extend(report.rejected);
        }
        writer.flush().map_err(at(STEP))?;
        Ok(rejected)
    }

    /// Compares the streamed with the settled rates of the day, and stores both. Only for symbols that have a
    /// response, because without one there is nothing to compare with.
    pub(crate) fn compare_funding(&self, day: UtcDay, closed: &CloseReport) -> Result<Compared, JobError> {
        let codec = codec_for(self.venue);
        let catalog = Catalog::new(self.store_root);
        let answers =
            load_answers(self.journal_root, &funding_endpoint(self.venue), codec, day).map_err(at(STEP))?;
        let mut found = Compared { unusable: answers.unusable, ..Default::default() };
        let (mut rows, mut counts) = (BTreeMap::new(), BTreeMap::<String, u64>::new());
        let rate_channel = codec.rate_channel();
        let mut symbols = rate_symbols(closed);
        symbols.extend(answers.symbols.keys().cloned());
        for symbol in symbols {
            let streamed = streamed(&catalog, self.venue, &symbol, day).map_err(at(STEP))?;
            let mut rows_of_symbol: Vec<Settlement> = streamed.values().cloned().collect();
            if let Some(settled) = answers.symbols.get(&symbol) {
                let of_symbol =
                    |gap: &&Gap| gap.stream.symbol == symbol && gap.stream.channel == rate_channel;
                let gaps: Vec<&Gap> = closed.gaps.iter().filter(of_symbol).collect();
                let collected_until = closed.collected.iter().map(|(_, to)| *to).max().unwrap_or_default();
                let running =
                    |time: TsNs| closed.collected.iter().any(|(from, to)| *from <= time && time <= *to);
                let explained =
                    |time: TsNs| !running(time) || gaps.iter().any(|gap| gap.from <= time && time <= gap.to);
                let official = settled.iter().map(|(s, _)| (s.time, s.rate)).collect();
                let heard = streamed.iter().map(|(time, s)| (*time, s.rate)).collect();
                for (verdict, difference) in judge(&official, &heard, explained, collected_until) {
                    *found.verdicts.entry(verdict).or_default() += 1;
                    found.largest = found.largest.max(difference);
                }
                for (s, ts_recv) in settled {
                    let (funding_time, source) = (s.time, SettlementSource::Official);
                    let (venue, symbol, rate, mark_price) = (self.venue, symbol.clone(), s.rate, s.mark);
                    rows_of_symbol.push(Settlement {
                        venue,
                        symbol,
                        funding_time,
                        ts_recv: *ts_recv,
                        source,
                        rate,
                        mark_price,
                    });
                }
            }
            for row in &rows_of_symbol {
                *counts.entry(row.source.as_str().to_string()).or_default() += 1;
            }
            rows.insert(symbol, rows_of_symbol);
        }
        if rows.values().any(|rows| !rows.is_empty()) {
            catalog.commit(self.venue, day, answers.inputs, rows, counts).map_err(at(STEP))?;
        }
        Ok(found)
    }
}

/// The symbols that have a stream of funding rates, whether it was subscribed at the end of the day or not
/// any more.
pub(crate) fn rate_symbols(closed: &CloseReport) -> BTreeSet<Symbol> {
    let streams = closed.streams.iter().chain(closed.gaps.iter().map(|gap| &gap.stream));
    let rates = streams.filter(|stream| [Channel::Marks, Channel::Funding].contains(&stream.channel));
    rates.map(|stream| stream.symbol.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_funding_time_is_the_nearest_full_minute() {
        let eight = TsNs::from_s(8 * 3_600);
        assert_eq!([-1, 0, 5].map(|ms| funding_time(eight.plus_ms(ms))), [eight; 3]);
    }
}
