use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use tp_schema::*;
use tp_store::{Backfilled, Catalog, CloseReport, StoreError};

/// Breaks that are closer together than this are one incident. Two connections never break at the same nanosecond.
const TOUCHING_NS: i64 = time::NS_PER_S;

/// When the recovered trades of a day arrived, by symbol and trade ID.
pub type Recovered = BTreeMap<Symbol, BTreeMap<u64, TsNs>>;

/// Whether the data of a day is complete, and what interrupted it.
///
/// Only the time counts in which data was expected. The time before a symbol was first subscribed and the time
/// after the collector stopped are not losses. They show in `collected` and `part_of_day`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Completeness {
    /// When the collector ran: from the first connection of each process until its last entry.
    pub collected: Vec<(TsNs, TsNs)>,
    /// Symbols that were not collected from the start to the end of the day, and from when until when they were.
    pub part_of_day: BTreeMap<Symbol, (TsNs, TsNs)>,
    /// Trades that were received, by their IDs. One row can have several.
    pub received_trades: u64,
    /// Symbols that may have missed trades which nobody can count, because the exchange restarted its IDs or no
    /// trade came before the break.
    pub uncounted: BTreeSet<Symbol>,
    /// Symbols without a trade since a break, and when it began. The next trade tells how many they missed, and
    /// these count on the day of that trade.
    pub counted_later: BTreeMap<Symbol, TsNs>,
    /// Streams that were subscribed at the end of this day and did not deliver a single row on it, such as one
    /// that never came up, a symbol that does not exist or one without a trade for a day.
    #[serde(default)]
    pub silent: BTreeSet<StreamKey>,
    /// How long the best quote was not known, for the symbol for which this took longest.
    pub no_quote_ns: i64,
    /// How long the order book was not known, for the symbol for which this took longest.
    #[serde(default)]
    pub no_book_ns: i64,
    pub incidents: Vec<Incident>,
    /// Since when nothing arrived, if this lasted to the end of the day, because a connection was not back or
    /// the collector had stopped. It is an incident of the day on which it ended.
    pub open_since: Option<TsNs>,
    /// How often one of two connections was gone while the other one received everything.
    pub covered_breaks: u64,
}

/// A time in which an exchange delivered nothing, or not everything. It has all gaps that this left.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Incident {
    pub from: TsNs,
    pub to: TsNs,
    pub causes: BTreeSet<GapCause>,
    /// Symbols whose trades were skipped while the connection was up.
    pub symbols: BTreeSet<Symbol>,
    /// Symbols for which the exchange started its numbering over.
    #[serde(default)]
    pub restarted: BTreeSet<Symbol>,
    /// Symbols that were not subscribed for a while.
    #[serde(default)]
    pub taken_out: BTreeSet<Symbol>,
    /// When it began, if that was before this day.
    #[serde(default)]
    pub began: Option<TsNs>,
    pub missed_trades: u64,
    /// Whether more trades were missed that cannot be counted, or not yet.
    pub uncounted: bool,
    pub recovered_trades: u64,
    /// From the first trade after the gap, which shows that trades are missing, until the last of them was there.
    pub recovered_after_ns: Option<i64>,
    /// How long the best quote was not known, for the symbol for which this took longest. It can be longer than
    /// the incident, because it ends with the next quote.
    pub no_quote_ns: i64,
    /// Symbols whose order book was not known.
    #[serde(default)]
    pub books: BTreeSet<Symbol>,
    /// How long the order book was not known, for the symbol for which this took longest.
    #[serde(default)]
    pub no_book_ns: i64,
}

/// A gap in which something is missing or may be missing.
struct Loss<'a> {
    from: TsNs,
    to: TsNs,
    /// Where it began, also if that was on an earlier day.
    began: TsNs,
    /// From when on it is not known whether something was missed.
    since: TsNs,
    cause: GapCause,
    gap: &'a Gap,
}

impl Loss<'_> {
    fn is(&self, channel: Channel) -> bool {
        self.gap.stream.channel == channel
    }

    /// The exchange started its numbering over, so nobody knows how many trades are missing.
    fn is_restart(&self) -> bool {
        self.is(Channel::Trades) && self.cause == GapCause::SequenceJump && self.gap.missing.is_none()
    }
}

impl Completeness {
    pub fn collected_ns(&self) -> i64 {
        self.collected.iter().map(|(from, to)| to.since(*from)).sum()
    }

    /// Reads it from the gaps of a closed day and from the trades that were recovered since.
    pub fn of(report: &CloseReport, recovered: &Recovered) -> Completeness {
        let day = report.manifest.day;
        let mut found = Completeness {
            collected: report.collected.clone(),
            received_trades: report.stats.trade_ids,
            covered_breaks: report.stats.covered_breaks,
            ..Default::default()
        };
        let Some((_, stopped)) = report.collected.last().copied() else { return found };
        let rows: BTreeSet<(&Symbol, &str)> = report
            .manifest
            .files
            .iter()
            .filter(|file| file.rows > 0)
            .filter_map(|file| Some((file.symbol.as_ref()?, file.table.as_str())))
            .collect();

        // When trades and quotes of a symbol were both subscribed for the first time, and when the first of them
        // ended. An order book or mark price that comes later does not make the day of the symbol shorter.
        let mut begins: BTreeMap<&Symbol, TsNs> = BTreeMap::new();
        let mut ends: BTreeMap<&Symbol, TsNs> = BTreeMap::new();
        // With each, whether it goes on after the end of the day.
        let mut losses: Vec<(Loss, bool)> = Vec::new();
        for (gap, why) in report.gaps.iter().zip(&report.breaks) {
            let symbol = &gap.stream.symbol;
            let is_open = gap.to == day.end();
            let (from, to) = (why.from.max(day.start()), why.to.min(stopped));
            let is_first = why.from == TsNs(i64::MIN);
            let has_ended = is_open && why.cause == GapCause::CollectorDown && why.to == day.end();
            if (is_first || has_ended) && !matches!(gap.stream.channel, Channel::Trades | Channel::Quotes) {
                continue;
            }
            if is_first {
                if rows.contains(&(symbol, gap.stream.channel.table())) {
                    let begin = begins.entry(symbol).or_insert(to);
                    *begin = to.max(*begin);
                } else if gap.stream.channel == Channel::Trades {
                    // Nobody knows whether something was traded before the stream was subscribed.
                    found.uncounted.insert(symbol.clone());
                }
            } else if has_ended {
                let end = ends.entry(symbol).or_insert(from);
                *end = from.min(*end);
                // Trades may have been missed since an earlier break, and nobody will count them.
                if why.since < why.from && gap.stream.channel == Channel::Trades {
                    found.uncounted.insert(symbol.clone());
                }
            } else if gap.missing != Some(0) {
                let since = why.since.max(day.start());
                let loss = Loss { from, to: to.max(from), began: why.from, since, cause: why.cause, gap };
                if loss.is(Channel::Trades) && gap.missing.is_none() {
                    if is_open {
                        found.counted_later.insert(symbol.clone(), since);
                    } else {
                        found.uncounted.insert(symbol.clone());
                    }
                }
                losses.push((loss, why.to == day.end()));
            }
        }
        found.no_quote_ns = longest_without(Channel::Quotes, losses.iter().map(|(loss, _)| loss), stopped);
        found.no_book_ns = longest_without(Channel::Depth, losses.iter().map(|(loss, _)| loss), stopped);
        let not_back = losses.iter().filter(|(_, goes_on)| *goes_on).map(|(loss, _)| loss.from);
        found.open_since = not_back.chain((stopped < day.end()).then_some(stopped)).min();
        let has_rows = |stream: &&StreamKey| rows.contains(&(&stream.symbol, stream.channel.table()));
        found.silent = report.streams.iter().filter(|stream| !has_rows(stream)).cloned().collect();
        for symbol in &report.symbols {
            let from = begins.get(symbol).copied().unwrap_or(day.start());
            let to = ends.get(symbol).copied().unwrap_or(stopped).min(stopped).max(from);
            if (from, to) != (day.start(), day.end()) {
                found.part_of_day.insert(symbol.clone(), (from, to));
            }
        }

        // A symbol that was taken out does not hide what happened to the others in that time.
        let (taken_out, others): (Vec<_>, Vec<_>) = losses
            .into_iter()
            .filter(|(_, goes_on)| !goes_on)
            .map(|(loss, _)| loss)
            .partition(|loss| loss.cause == GapCause::CollectorDown);
        let mut incidents: Vec<Incident> = [others, taken_out]
            .into_iter()
            .flat_map(together)
            .map(|l| Incident::of(&l, recovered, stopped, day))
            .collect();
        incidents.sort_by_key(|incident| (incident.from, incident.to));
        found.incidents = incidents;
        found
    }
}

/// Groups losses that overlap or touch.
fn together(mut losses: Vec<Loss>) -> Vec<Vec<Loss>> {
    losses.sort_by_key(|loss| loss.from);
    let mut until = TsNs(i64::MIN);
    let mut groups: Vec<Vec<Loss>> = Vec::new();
    for loss in losses {
        if loss.from > until.plus_ns(TOUCHING_NS) {
            groups.push(Vec::new());
        }
        until = until.max(loss.to);
        if let Some(last) = groups.last_mut() {
            last.push(loss);
        }
    }
    groups
}

/// Time without a known quote, or book, per symbol, and of that the longest. No second counts for two symbols.
fn longest_without<'a>(channel: Channel, losses: impl Iterator<Item = &'a Loss<'a>>, stopped: TsNs) -> i64 {
    let mut by_symbol: BTreeMap<&Symbol, i64> = BTreeMap::new();
    for loss in losses.filter(|loss| loss.is(channel)) {
        let next_quote = loss.gap.to.min(stopped);
        *by_symbol.entry(&loss.gap.stream.symbol).or_default() += next_quote.since(loss.since).max(0);
    }
    by_symbol.into_values().max().unwrap_or(0)
}

impl Incident {
    fn of(losses: &[Loss], recovered: &Recovered, stopped: TsNs, day: UtcDay) -> Incident {
        let trades = || losses.iter().filter(|loss| loss.is(Channel::Trades));
        let named = |keep: &dyn Fn(&Loss) -> bool| -> BTreeSet<Symbol> {
            losses.iter().filter(|loss| keep(loss)).map(|loss| loss.gap.stream.symbol.clone()).collect()
        };
        let began = losses.iter().map(|loss| loss.began).min().filter(|began| *began < day.start());
        let took = trades().flat_map(|loss| {
            let arrived = recovered.get(&loss.gap.stream.symbol).into_iter();
            arrived.flat_map(|all| all.range(loss.gap.missing_ids())).map(|(_, at)| at.since(loss.gap.to))
        });
        let took: Vec<i64> = took.collect();
        Incident {
            from: losses.iter().map(|loss| loss.from).min().unwrap_or_default(),
            to: losses.iter().map(|loss| loss.to).max().unwrap_or_default(),
            causes: losses.iter().map(|loss| loss.cause).collect(),
            symbols: named(&|loss| {
                loss.cause == GapCause::SequenceJump && !loss.is_restart() && !loss.is(Channel::Depth)
            }),
            books: named(&|loss| loss.is(Channel::Depth)),
            restarted: named(&|loss| loss.is_restart()),
            taken_out: named(&|loss| loss.cause == GapCause::CollectorDown),
            began,
            missed_trades: trades().filter_map(|loss| loss.gap.missing).sum(),
            uncounted: trades().any(|loss| loss.gap.missing.is_none()),
            recovered_trades: took.len() as u64,
            recovered_after_ns: took.into_iter().max(),
            no_quote_ns: longest_without(Channel::Quotes, losses.iter(), stopped),
            no_book_ns: longest_without(Channel::Depth, losses.iter(), stopped),
        }
    }

    /// What happened, in a few words.
    pub fn what(&self) -> String {
        let names =
            |symbols: &BTreeSet<Symbol>| symbols.iter().map(Symbol::as_str).collect::<Vec<_>>().join(", ");
        let what = |cause: &GapCause| match cause {
            GapCause::Disconnected => "no connection".to_string(),
            GapCause::ProcessRestart => "collector restarted".to_string(),
            GapCause::SequenceJump => {
                let skipped =
                    (!self.symbols.is_empty()).then(|| format!("trades skipped ({})", names(&self.symbols)));
                let restarted = (!self.restarted.is_empty())
                    .then(|| format!("numbering started over ({})", names(&self.restarted)));
                let books = (!self.books.is_empty())
                    .then(|| format!("order book not known ({})", names(&self.books)));
                skipped.into_iter().chain(restarted).chain(books).collect::<Vec<_>>().join(", ")
            }
            GapCause::EmptySide => "one side of the book was empty".to_string(),
            GapCause::CollectorDown => format!("not subscribed ({})", names(&self.taken_out)),
        };
        self.causes.iter().map(what).collect::<Vec<_>>().join(", ")
    }
}

/// When the recovered trades that are stored for this day arrived.
pub(crate) fn recovered(catalog: &Catalog, venue: Venue, day: UtcDay) -> Result<Recovered, StoreError> {
    let mut found = Recovered::new();
    for symbol in catalog.symbols::<Backfilled>(venue, day)? {
        let rows = catalog.rows::<Backfilled>(venue, day, &symbol)?;
        let arrived = rows.map(|row| row.map(|r| (r.0.trade_id, r.0.ts_recv))).collect::<Result<_, _>>()?;
        found.insert(symbol, arrived);
    }
    Ok(found)
}
