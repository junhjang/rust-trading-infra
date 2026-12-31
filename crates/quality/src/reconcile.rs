use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tp_schema::*;

/// The verdict for one minute.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MinuteVerdict {
    Match,
    /// Neither an own bar nor an official bar. There were no trades.
    NoTrade,
    /// A recorded gap overlaps this minute, and the own bar lacks something that the official bar has.
    ExplainedByGap,
    /// The bars differ or one is missing for an unknown reason. The only verdict that an
    /// operator has to look at.
    Unexplained,
    /// There is no verdict, because the official bar was not received, own trades of this minute may still
    /// arrive, or nothing was collected in this minute. This is not treated as "no trades".
    Unknown,
}

/// Bars built from collected trades.
#[derive(Clone, Debug, Default)]
pub struct OwnDay {
    pub bars: Vec<Bar>,
    /// Trades that happened after this time may not have been read yet.
    pub complete_to: TsNs,
    /// From when until when trades were collected. `None` for the whole day.
    pub collected: Option<(TsNs, TsNs)>,
}

/// Official bars and the time ranges covered by their responses.
#[derive(Clone, Debug, Default)]
pub struct OfficialDay {
    pub bars: Vec<Bar>,
    /// `[from, to)` ranges. Only within them does a missing official bar mean that there is none.
    pub coverage: Vec<(TsNs, TsNs)>,
}

impl OfficialDay {
    fn covers_minute(&self, minute: TsNs) -> bool {
        self.coverage.iter().any(|(from, to)| *from <= minute && minute.plus_s(60) <= *to)
    }

    /// Whether every minute of `[from, to)` was answered.
    pub fn covers(&self, from: TsNs, to: TsNs) -> bool {
        let minutes = (0..).map(|n| from.minute().plus_s(60 * n));
        minutes.take_while(|minute| *minute < to).all(|minute| self.covers_minute(minute))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileReport {
    pub verdicts: BTreeMap<MinuteVerdict, u32>,
    /// Minutes that differ for unknown reasons, at most 20. `verdicts` has the full count.
    pub unexplained: Vec<Unexplained>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unexplained {
    pub minute: TsNs,
    pub own: Option<String>,
    pub official: Option<String>,
}

pub const UNEXPLAINED_KEPT: usize = 20;

impl ReconcileReport {
    pub fn count(&self, verdict: MinuteVerdict) -> u32 {
        self.verdicts.get(&verdict).copied().unwrap_or(0)
    }
}

/// The comparison and the verdict of each minute.
#[derive(Clone, Debug)]
pub struct Reconciled {
    pub report: ReconcileReport,
    pub minutes: Vec<(TsNs, MinuteVerdict)>,
}

/// Compares `[from, to)` of one symbol minute by minute.
///
/// `gaps` are the gaps of this symbol's trade stream. Gaps use receive time and bars use exchange time, so a
/// gap is extended backwards by the time a trade needs to arrive (`delivery_margin_ns`).
pub fn reconcile(
    own: &OwnDay,
    official: &OfficialDay,
    gaps: &[Gap],
    (from, to): (TsNs, TsNs),
    delivery_margin_ns: i64,
) -> Reconciled {
    let index =
        |bars: &[Bar]| -> BTreeMap<TsNs, Bar> { bars.iter().map(|b| (b.ts_open, b.clone())).collect() };
    let (bars, theirs) = (index(&own.bars), index(&official.bars));
    let mut out = Reconciled { report: ReconcileReport::default(), minutes: Vec::new() };
    let (first, last) = own.collected.unwrap_or((from, to));
    let mut minute = from.minute();
    while minute < to {
        let next = minute.plus_s(60);
        let (ours, reference) = (bars.get(&minute), theirs.get(&minute));
        // A break with zero missing messages according to the sequence numbers left no hole in the data.
        let broken = gaps.iter().any(|g| {
            g.missing != Some(0)
                && g.overlaps(minute.plus_ns(-delivery_margin_ns), next.plus_ns(delivery_margin_ns))
        });
        let collected = (first == from || first <= minute.plus_ns(-delivery_margin_ns))
            && (last == to || next.plus_ns(delivery_margin_ns) <= last);
        let incomplete = broken && lacks_something(ours, reference);
        let verdict = match (ours, reference) {
            _ if !official.covers_minute(minute) => MinuteVerdict::Unknown,
            (None, None) => MinuteVerdict::NoTrade,
            (Some(a), Some(b)) if same_values(a, b) => MinuteVerdict::Match,
            _ if incomplete && !collected => MinuteVerdict::Unknown,
            _ if incomplete => MinuteVerdict::ExplainedByGap,
            _ if next > own.complete_to => MinuteVerdict::Unknown,
            _ => MinuteVerdict::Unexplained,
        };
        *out.report.verdicts.entry(verdict).or_default() += 1;
        if verdict == MinuteVerdict::Unexplained && out.report.unexplained.len() < UNEXPLAINED_KEPT {
            let (own, official) = (ours.map(show), reference.map(show));
            out.report.unexplained.push(Unexplained { minute, own, official });
        }
        out.minutes.push((minute, verdict));
        minute = next;
    }
    out
}

fn same_values(a: &Bar, b: &Bar) -> bool {
    (a.open, a.high, a.low, a.close, a.volume) == (b.open, b.high, b.low, b.close, b.volume)
}

/// Missing trades only make a bar smaller. A gap does not explain an own bar with more than the official one.
fn lacks_something(ours: Option<&Bar>, official: Option<&Bar>) -> bool {
    match (ours, official) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(a), Some(b)) => a.volume < b.volume && a.high <= b.high && a.low >= b.low,
    }
}

fn show(b: &Bar) -> String {
    format!("O {} H {} L {} C {} V {}", b.open, b.high, b.low, b.close, b.volume)
}
