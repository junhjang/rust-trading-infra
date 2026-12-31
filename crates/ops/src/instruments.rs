use crate::daily::{DailyJob, JobError, at};
use std::collections::BTreeMap;
use tp_collector::Fetcher;
use tp_journal::{DayFiles, JournalConfig, JournalWriter, SegmentReader};
use tp_normalize::{RestRequest, codec_for};
use tp_quality::QualityError;
use tp_schema::*;
use tp_store::{Catalog, InputFile};

const STEP: &str = "fetch instruments";

/// What the journal of a day has about the rules of the symbols.
struct Answers {
    rows: BTreeMap<Symbol, Vec<InstrumentSnapshot>>,
    inputs: Vec<InputFile>,
    /// Requests without an answer.
    open: Vec<RestRequest>,
    /// An answer without rules, such as a refusal.
    unusable: Option<String>,
}

impl DailyJob<'_> {
    /// Requests the current rules of the symbols, such as the tick size, and stores them. Does nothing if
    /// those of `today` are stored already. Returns old and new rules where they differ.
    pub fn refresh_instruments(
        &self,
        today: UtcDay,
        fetcher: &mut Fetcher,
    ) -> Result<Vec<(InstrumentSnapshot, InstrumentSnapshot)>, JobError> {
        let catalog = Catalog::new(self.store_root);
        let mut symbols = catalog.symbols::<InstrumentSnapshot>(self.venue, today).map_err(at(STEP))?;
        if self.symbols.iter().all(|s| symbols.contains(s)) {
            return Ok(Vec::new());
        }
        // A symbol that was configured earlier today keeps its rules.
        symbols.extend_from_slice(self.symbols);
        symbols.sort();
        symbols.dedup();
        let requests = codec_for(self.venue).instrument_requests(&symbols);
        let mut answers = self.load_instruments(today, &symbols, &requests).map_err(at(STEP))?;
        if !answers.open.is_empty() {
            let refused = self.request_instruments(answers.open, fetcher)?;
            answers = self.load_instruments(today, &symbols, &requests).map_err(at(STEP))?;
            for (request, why) in refused {
                answers.open.retain(|r| r.path != request);
                answers.unusable = Some(format!("response to '{request}': {why}"));
            }
        }
        if !answers.open.is_empty() {
            // The answer came after midnight. It counts for the next day.
            return Ok(Vec::new());
        }
        let Answers { rows, inputs, unusable, .. } = answers;
        let mut changed = Vec::new();
        for (symbol, rows) in &rows {
            let known = catalog.instrument(self.venue, symbol, today).map_err(at(STEP))?;
            if let (Some(old), Some(new)) = (known, rows.last())
                && old != (InstrumentSnapshot { ts_recv: old.ts_recv, ..new.clone() })
            {
                changed.push((old, new.clone()));
            }
        }
        symbols.retain(|symbol| !rows.contains_key(symbol));
        if !rows.is_empty() {
            let count = rows.values().map(|r| r.len() as u64).sum();
            let counts = BTreeMap::from([("records".to_string(), count)]);
            catalog.commit(self.venue, today, inputs, rows, counts).map_err(at(STEP))?;
        }
        // Changes are returned only once, so they go first. The next call names what is missing.
        if changed.is_empty() && !symbols.is_empty() {
            let missing: Vec<&str> = symbols.iter().map(Symbol::as_str).collect();
            let not_listed = format!("{} does not list {}", self.venue, missing.join(", "));
            return Err(at(STEP)(unusable.unwrap_or(not_listed)));
        }
        Ok(changed)
    }

    /// Returns the requests that the exchange refused, and why.
    fn request_instruments(
        &self,
        requests: Vec<RestRequest>,
        fetcher: &mut Fetcher,
    ) -> Result<BTreeMap<String, String>, JobError> {
        let mut writer =
            JournalWriter::new(self.journal_root, self.instruments_endpoint, JournalConfig::default());
        let report = fetcher.fetch(requests, |e| writer.append(&e)).map_err(at(STEP))?;
        writer.flush().map_err(at(STEP))?;
        if report.given_up > 0 {
            let why = report.last_failure.unwrap_or_default();
            return Err(at(STEP)(format!("a request failed, {why}")));
        }
        Ok(report.rejected)
    }

    /// Reads what the answers to these requests say about the symbols, as far as they were received on that day.
    fn load_instruments(
        &self,
        day: UtcDay,
        symbols: &[Symbol],
        requests: &[RestRequest],
    ) -> Result<Answers, QualityError> {
        let (rows, inputs, open) = (BTreeMap::new(), Vec::new(), requests.to_vec());
        let mut found = Answers { rows, inputs, open, unusable: None };
        let codec = codec_for(self.venue);
        for path in DayFiles::new(self.journal_root, self.instruments_endpoint, day).segments()? {
            let mut used = false;
            for entry in SegmentReader::open(&path)? {
                // An answer that cannot be read is requested again.
                let Ok(JournalEntry::Frame(frame)) = entry else { continue };
                let Origin::Rest { request } = &frame.origin else { continue };
                if !requests.iter().any(|r| r.path == *request) {
                    continue;
                }
                found.open.retain(|r| r.path != *request);
                let unusable = |error| Some(format!("response to '{request}': {error}"));
                let rows = match codec.decode_instruments(request, &frame.payload, frame.ts_recv) {
                    Ok(rows) => rows,
                    Err(error) => {
                        found.unusable = unusable(error);
                        continue;
                    }
                };
                for (symbol, row) in rows.into_iter().filter(|(symbol, _)| symbols.contains(symbol)) {
                    match row {
                        Ok(row) => {
                            used = true;
                            found.rows.entry(symbol).or_default().push(row);
                        }
                        Err(error) => found.unusable = unusable(error),
                    }
                }
            }
            if used {
                found.inputs.push(InputFile::of(self.instruments_endpoint, day, &path)?);
            }
        }
        Ok(found)
    }
}
