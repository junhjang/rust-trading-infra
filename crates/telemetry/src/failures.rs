use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tp_schema::TsNs;

/// One log line: what failed, where, why, and how many times.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureLine {
    pub what: String,
    pub place: String,
    /// The original error message, not shortened or reworded.
    pub why: String,
    pub first: TsNs,
    pub last: TsNs,
    pub count: u64,
}

/// Logs a failure at once the first time, and repeats of it as one line per `interval_ns`.
pub struct FailureLog {
    interval_ns: i64,
    open: BTreeMap<(String, String, String), Repeat>,
}

struct Repeat {
    first: TsNs,
    last: TsNs,
    /// Repeats since the last line.
    pending: u64,
    total: u64,
    written: TsNs,
}

impl FailureLog {
    pub fn new(interval_ns: i64) -> Self {
        FailureLog { interval_ns, open: BTreeMap::new() }
    }

    pub fn report(&mut self, now: TsNs, what: &str, place: &str, why: &str) -> Option<FailureLine> {
        let key = (what.to_string(), place.to_string(), why.to_string());
        let repeat = self.open.entry(key.clone()).or_insert(Repeat {
            first: now,
            last: now,
            pending: 0,
            total: 0,
            written: now,
        });
        repeat.last = now;
        repeat.pending += 1;
        repeat.total += 1;
        if repeat.total > 1 && now.since(repeat.written) < self.interval_ns {
            return None;
        }
        Some(line(&key, repeat, now))
    }

    /// Returns the repeats that have waited for a whole interval. Call it periodically in case the repeats stop.
    pub fn flush(&mut self, now: TsNs) -> Vec<FailureLine> {
        let lines = self.pending(now, self.interval_ns);
        // Quiet for a whole interval means it is over. If it happens again, it counts as a new failure.
        self.open.retain(|_, r| now.since(r.last) < self.interval_ns);
        lines
    }

    /// Returns everything that has not been logged yet. Call it on shutdown.
    pub fn finish(&mut self, now: TsNs) -> Vec<FailureLine> {
        self.pending(now, 0)
    }

    /// The lines for repeats without a line for this long.
    fn pending(&mut self, now: TsNs, waited_ns: i64) -> Vec<FailureLine> {
        let due = |r: &Repeat| r.pending > 0 && now.since(r.written) >= waited_ns;
        self.open.iter_mut().filter(|(_, r)| due(r)).map(|(key, r)| line(key, r, now)).collect()
    }
}

fn line((what, place, why): &(String, String, String), r: &mut Repeat, now: TsNs) -> FailureLine {
    r.pending = 0;
    r.written = now;
    FailureLine {
        what: what.clone(),
        place: place.clone(),
        why: why.clone(),
        first: r.first,
        last: r.last,
        count: r.total,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_failure_is_immediate_and_repeats_are_bundled() {
        let mut log = FailureLog::new(300);
        let mut lines = Vec::new();
        for t in 0..1_000 {
            lines.extend(log.report(TsNs(t), "normalize", "okx", "unknown kind 'x'"));
        }
        assert_eq!(log.flush(TsNs(1_000)), [], "the last line was written 100 ago");
        lines.extend(log.finish(TsNs(1_000)));
        let short: Vec<_> = lines.iter().map(|l| (l.first.0, l.last.0, l.count)).collect();
        assert_eq!(short, [(0, 0, 1), (0, 300, 301), (0, 600, 601), (0, 900, 901), (0, 999, 1_000)]);
    }

    #[test]
    fn repeats_that_stop_are_written_after_an_interval() {
        let mut log = FailureLog::new(300);
        assert!(log.report(TsNs(0), "store", "a", "disk full").is_some());
        assert!(log.report(TsNs(10), "store", "a", "disk full").is_none());
        assert_eq!(log.flush(TsNs(299)), []);
        let lines = log.flush(TsNs(300));
        assert_eq!(lines.iter().map(|l| (l.last, l.count)).collect::<Vec<_>>(), [(TsNs(10), 2)]);
        assert_eq!(log.finish(TsNs(301)), []);
    }

    #[test]
    fn different_reasons_never_share_a_line_and_a_quiet_spell_starts_over() {
        let mut log = FailureLog::new(300);
        assert!(log.report(TsNs(0), "store", "a", "disk full").is_some());
        assert!(log.report(TsNs(1), "store", "a", "permission denied").is_some());
        assert!(log.report(TsNs(2), "store", "b", "disk full").is_some());
        assert!(log.flush(TsNs(400)).is_empty(), "nothing to log, nothing returned");
        let again = log.report(TsNs(500), "store", "a", "disk full").unwrap();
        assert_eq!((again.first, again.count), (TsNs(500), 1));
    }
}
