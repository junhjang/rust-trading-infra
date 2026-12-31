use crate::ports::{Clock, Http};
use std::collections::BTreeMap;
use std::fmt;
use tp_limits::{Permit, ResponseFacts, SharedBudget, Verdict};
use tp_normalize::{RestRequest, VenueCodec};
use tp_schema::{JournalEntry, Origin, RawFrame, StreamKey, Symbol, TsNs};

/// Maximum retries of one request after server errors or rate limits. After that the request
/// is left as "not received".
const ATTEMPTS_PER_REQUEST: u32 = 4;
const RETRY_PAUSE_NS: i64 = 1_000_000_000;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FetchReport {
    pub answered: u32,
    /// Requests that never got a usable response. What they asked for stays "unknown".
    pub given_up: u32,
    /// Requests that the exchange refused with a 4xx status, and why. Asking again would not help. A status that
    /// means too many requests is not a refusal.
    pub rejected: BTreeMap<String, String>,
    pub throttled: u32,
    /// Why the last failed attempt failed.
    pub last_failure: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum FetchError<E> {
    Banned {
        until: TsNs,
    },
    /// The documented limit is not known, or the weight of one request exceeds it.
    NotAllowed(Permit),
    Record(E),
}

impl<E: fmt::Display> fmt::Display for FetchError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FetchError::Banned { until } => write!(f, "banned by the exchange until {until} (418)"),
            FetchError::NotAllowed(permit) => write!(f, "request not allowed: {permit:?}"),
            FetchError::Record(e) => write!(f, "cannot record the response: {e}"),
        }
    }
}

/// Makes REST requests within the rate limit and passes on the raw responses. Does not parse them.
pub struct Fetcher<'a> {
    pub http: &'a mut dyn Http,
    pub clock: &'a dyn Clock,
    pub budget: &'a SharedBudget,
}

impl Fetcher<'_> {
    /// Fetches the official 1-minute bars of `[from, to)`.
    pub fn official_bars<E>(
        &mut self,
        codec: &dyn VenueCodec,
        symbol: &Symbol,
        (from, to): (TsNs, TsNs),
        record: impl FnMut(JournalEntry) -> Result<(), E>,
    ) -> Result<FetchReport, FetchError<E>> {
        self.fetch(codec.bar_requests(symbol, from, to), record)
    }

    /// Fetches the contract sizes that the normalizer needs for these streams. Put the responses into the
    /// same journal as the messages. Messages that come before them stay raw, unless the size is known from an
    /// earlier day. A refused request counts as given up, because nothing can be stored without the size.
    pub fn contract_sizes<E>(
        &mut self,
        codec: &dyn VenueCodec,
        streams: &[StreamKey],
        record: impl FnMut(JournalEntry) -> Result<(), E>,
    ) -> Result<FetchReport, FetchError<E>> {
        let mut symbols: Vec<Symbol> = streams.iter().map(|s| s.symbol.clone()).collect();
        symbols.sort();
        symbols.dedup();
        let mut report = self.fetch(codec.contract_requests(&symbols), record)?;
        report.given_up += std::mem::take(&mut report.rejected).len() as u32;
        Ok(report)
    }

    /// Makes these requests one after the other. If one gets no usable response in several attempts, the
    /// remaining ones are not made.
    pub fn fetch<E>(
        &mut self,
        requests: Vec<RestRequest>,
        mut record: impl FnMut(JournalEntry) -> Result<(), E>,
    ) -> Result<FetchReport, FetchError<E>> {
        let mut report = FetchReport::default();
        for request in requests {
            let mut attempts = 0;
            loop {
                match self.budget.acquire(self.clock.now(), request.cost) {
                    Permit::Go => {}
                    Permit::WaitUntil(until) => {
                        self.clock.sleep_until(until);
                        continue;
                    }
                    refused => return Err(FetchError::NotAllowed(refused)),
                }
                attempts += 1;
                // Without a response the status code is 0.
                let answer = self.http.get(&request.path).unwrap_or_else(|e| {
                    report.last_failure = Some(e);
                    Default::default()
                });
                let now = self.clock.now();
                let facts = ResponseFacts {
                    status: answer.status,
                    used_weight: answer.used_weight,
                    retry_after_s: answer.retry_after_s,
                };
                // 408 means that the request took too long. The budget handles 403, 418 and 429, which mean that there
                // were too many.
                let refused = matches!(answer.status, 400..=499) && answer.status != 408;
                if ![0, 200].contains(&answer.status) {
                    let body = String::from_utf8_lossy(&answer.body);
                    report.last_failure = Some(format!("HTTP {} {body}", answer.status));
                }
                match self.budget.observe(now, request.cost, facts) {
                    Verdict::Ok => {
                        let origin = Origin::Rest { request: request.path.clone() };
                        let frame = RawFrame { ts_recv: now, origin, payload: answer.body };
                        record(JournalEntry::Frame(frame)).map_err(FetchError::Record)?;
                        report.answered += 1;
                        break;
                    }
                    Verdict::Banned { until } => return Err(FetchError::Banned { until }),
                    Verdict::Throttled { .. } => report.throttled += 1,
                    Verdict::Failed if refused => {
                        let why = report.last_failure.clone().unwrap_or_default();
                        report.rejected.insert(request.path.clone(), why);
                        break;
                    }
                    Verdict::Failed => self.clock.sleep_until(now.plus_ns(RETRY_PAUSE_NS)),
                }
                if attempts >= ATTEMPTS_PER_REQUEST {
                    report.given_up += 1;
                    return Ok(report);
                }
            }
        }
        Ok(report)
    }
}
