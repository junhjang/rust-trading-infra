use std::collections::BTreeSet;
use std::ops::Range;
use std::path::Path;
use std::slice;
use tp_collector::Fetcher;
use tp_journal::{JournalConfig, JournalError, JournalWriter};
use tp_normalize::{ContractSizes, DecodeError, RestRequest, VenueCodec, codec_for};
use tp_quality::ids_left;
use tp_schema::*;

/// The trade history of an exchange can be a little behind its stream. What it does not have yet is requested
/// again after these pauses.
const PAUSES_S: [i64; 5] = [1, 2, 4, 8, 16];

/// Name of the journal for the responses that a [`Refill`] gets.
pub fn refill_endpoint(venue: Venue) -> String {
    format!("{venue}_refill")
}

/// What became of the missing trades of one gap.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refilled {
    pub gap: Gap,
    /// IDs of the trades that are still missing. The daily job requests them once more.
    pub left: Vec<Range<u64>>,
    /// From the first trade after the gap until the last response.
    pub took_ns: i64,
    /// Why the last try failed. `None` if the exchange answered, even if it does not have all of the trades.
    pub failure: Option<String>,
}

/// A gap with missing trades.
struct Open {
    gap: Gap,
    left: Vec<Range<u64>>,
    /// The requests of the current try that have not been made.
    requests: std::vec::IntoIter<RestRequest>,
    /// How often the missing trades were requested again.
    repeated: usize,
    due: TsNs,
}

/// Requests missing trades of one exchange by ID while the collector runs, and keeps the responses in a raw
/// journal of their own. The daily job reads them there and stores the trades in `trades_backfill`, apart from those
/// that came over the stream. Backtests do not show them to a strategy.
///
/// Each call of [`Refill::step`] makes at most one request for trades, so new gaps can be added in between and a
/// long one does not hold up the others. A process that stops in the middle leaves the rest to the daily job.
///
/// The daily job makes requests at the same time, so give both the same
/// [`SharedBudget`](tp_collector::SharedBudget).
pub struct Refill {
    codec: &'static dyn VenueCodec,
    writer: JournalWriter,
    /// The contract sizes that the journal has for `day`.
    sizes: ContractSizes,
    day: UtcDay,
    open: Vec<Open>,
}

impl Refill {
    pub fn new(journal_root: &Path, venue: Venue) -> Self {
        Refill {
            codec: codec_for(venue),
            writer: JournalWriter::new(journal_root, &refill_endpoint(venue), JournalConfig::default()),
            sizes: ContractSizes::new(venue, Vec::new()),
            day: UtcDay(0),
            open: Vec::new(),
        }
    }

    /// Takes a gap whose missing trades are to be requested. Ignores a gap without any.
    pub fn add(&mut self, gap: Gap) {
        let ids = gap.missing_ids();
        if !ids.is_empty() {
            let requests = self.codec.trade_requests(&gap.stream.symbol, ids.clone()).into_iter();
            self.open.push(Open { due: gap.to, gap, left: vec![ids], requests, repeated: 0 });
        }
    }

    /// How many trades are missing and will be requested.
    pub fn missing(&self) -> u64 {
        self.open.iter().flat_map(|open| &open.left).map(|ids| ids.end - ids.start).sum()
    }

    /// When to call [`Refill::step`] next. `None` if nothing is missing.
    pub fn next_at(&self) -> Option<TsNs> {
        self.open.iter().map(|open| open.due).min()
    }

    /// Makes the next request if it is due. Waits as long as the rate limit or the exchange demands. Returns a gap
    /// when it is complete, or when its trades are not requested any more.
    pub fn step(&mut self, fetcher: &mut Fetcher) -> Option<Refilled> {
        let next = (0..self.open.len()).min_by_key(|n| self.open[*n].due)?;
        let now = fetcher.clock.now();
        if self.open[next].due > now {
            return None;
        }
        let mut open = self.open.swap_remove(next);
        // The last trade before the gap can be long ago. The missing ones came at any time up to its end.
        let kept = open.gap.to > now.plus_ns(-self.codec.trade_history_ns());
        let tried = match open.requests.next() {
            Some(request) if kept => self.request(&mut open, &request, fetcher),
            _ => Err("the exchange does not keep trades for that long".into()),
        };
        let now = fetcher.clock.now();
        if tried.is_ok() && open.requests.len() > 0 {
            // Behind the others that are due.
            open.due = now;
        } else if let Some(pause) = PAUSES_S.get(open.repeated).filter(|_| kept && !open.left.is_empty()) {
            let symbol = &open.gap.stream.symbol;
            let requests = open.left.iter().flat_map(|ids| self.codec.trade_requests(symbol, ids.clone()));
            open.requests = requests.collect::<Vec<_>>().into_iter();
            open.repeated += 1;
            open.due = now.plus_s(*pause);
        } else {
            let Open { gap, left, .. } = open;
            return Some(Refilled { took_ns: now.since(gap.to), gap, left, failure: tried.err() });
        }
        self.open.push(open);
        None
    }

    /// Makes one request and takes the trades in the response off the missing ones.
    fn request(
        &mut self,
        open: &mut Open,
        request: &RestRequest,
        fetcher: &mut Fetcher,
    ) -> Result<(), String> {
        let symbol = &open.gap.stream.symbol;
        // Whoever reads the trades of a day may start with the journal of that day, so it needs the sizes too.
        let today = fetcher.clock.now().day();
        if self.day != today {
            (self.day, self.sizes) = (today, ContractSizes::new(self.codec.venue(), Vec::new()));
        }
        if !self.sizes.knows(symbol) {
            for request in self.codec.contract_requests(slice::from_ref(symbol)) {
                let response = self.fetch(&request, fetcher)?;
                self.sizes.learn(&request.path, &response).map_err(|e| e.to_string())?;
            }
            if !self.sizes.knows(symbol) {
                return Err(DecodeError::UnknownContractSize(symbol.clone()).to_string());
            }
        }
        let response = self.fetch(request, fetcher)?;
        let trades = self.codec.decode_trades(&request.path, &response, fetcher.clock.now());
        let there: BTreeSet<u64> = trades.map_err(|e| e.to_string())?.iter().map(|t| t.trade_id).collect();
        let still = |ids: &Range<u64>| ids_left(ids.clone(), there.range(ids.clone()).copied());
        open.left = open.left.iter().flat_map(still).collect();
        Ok(())
    }

    /// Returns the response once it is in the journal.
    fn fetch(&mut self, request: &RestRequest, fetcher: &mut Fetcher) -> Result<Vec<u8>, String> {
        let mut response = None;
        let report = fetcher.fetch(vec![request.clone()], |entry| {
            self.writer.append(&entry)?;
            // The daily job may read it at any time.
            self.writer.flush()?;
            if let JournalEntry::Frame(frame) = entry {
                response = Some(frame.payload);
            }
            Ok::<_, JournalError>(())
        });
        let report = report.map_err(|e| e.to_string())?;
        response.ok_or(report.last_failure.unwrap_or_default())
    }
}
