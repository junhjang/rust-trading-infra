use crate::completeness::{Completeness, recovered};
use crate::funding::rate_symbols;
use crate::refill::refill_endpoint;
use crate::status::DayStatus;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::Path;
use tp_collector::{FetchReport, Fetcher};
use tp_journal::{DayFiles, JournalConfig, JournalWriter, list_days};
use tp_normalize::{ContractSizes, RestRequest, codec_for};
use tp_quality::*;
use tp_schema::*;
use tp_store::*;
use tp_telemetry::{Delays, LatencySummary};

/// How many earlier days a day is compared with.
const BASELINE_DAYS: i32 = 7;

/// A stream that was missing for this long on a day is left out when row counts are compared.
const MISSING_TOO_LONG_NS: i64 = 12 * 3_600 * time::NS_PER_S;

/// The step that failed, and why.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobError {
    pub step: &'static str,
    pub why: String,
}

impl fmt::Display for JobError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.step, self.why)
    }
}

impl std::error::Error for JobError {}

pub(crate) fn at<E: fmt::Display>(step: &'static str) -> impl Fn(E) -> JobError {
    move |e| JobError { step, why: e.to_string() }
}

/// What [`DailyJob::finish`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Finished {
    pub status: DayStatus,
    /// New results of earlier days, because trades of theirs arrived or were backfilled on this day.
    pub earlier: Vec<DayStatus>,
}

/// The daily work for one exchange.
#[derive(Clone, Copy, Debug)]
pub struct DailyJob<'a> {
    pub journal_root: &'a Path,
    pub store_root: &'a Path,
    pub venue: Venue,
    /// Market data journals of this exchange.
    pub endpoints: &'a [&'a str],
    /// Journal for the responses with official bars.
    pub bars_endpoint: &'a str,
    /// Journal for the responses with trades that were still missing after the day. Those that were requested while
    /// it was collected are read from the journal named by [`refill_endpoint`].
    pub backfill_endpoint: &'a str,
    /// Journal for the responses with the rules of the symbols.
    pub instruments_endpoint: &'a str,
    /// Configured symbols. Their rules are requested, and a stream of theirs without rows is reported.
    pub symbols: &'a [Symbol],
    pub quiet_ns: i64,
    /// An existing directory on another disk. Raw journals are deleted only if it is set.
    pub replica: Option<&'a Path>,
    /// Raw journals of this many days before today are kept in any case. `None` keeps all of them.
    pub raw_days: Option<i32>,
}

impl DailyJob<'_> {
    fn close_request(&self, day: UtcDay) -> CloseRequest<'_> {
        CloseRequest {
            journal_root: self.journal_root,
            store_root: self.store_root,
            endpoints: self.endpoints,
            venue: self.venue,
            day,
            quiet_ns: self.quiet_ns,
        }
    }

    /// Finished days with work left, oldest first.
    pub fn due(&self) -> Result<Vec<UtcDay>, JobError> {
        let step = "look for finished days";
        let (mut days, mut open) = (BTreeSet::new(), BTreeSet::new());
        for endpoint in self.endpoints {
            for day in list_days(self.journal_root, endpoint).map_err(at(step))? {
                let is_sealed = DayFiles::new(self.journal_root, endpoint, day).is_sealed();
                if is_sealed { &mut days } else { &mut open }.insert(day);
            }
        }
        // If a file about the day cannot be read, finishing it writes a new one or says so.
        Ok(days.difference(&open).copied().filter(|day| !self.is_finished(*day).unwrap_or(false)).collect())
    }

    fn is_finished(&self, day: UtcDay) -> Result<bool, StoreError> {
        let status = DayStatus::load(self.store_root, self.venue, day)?;
        let manifest = Catalog::new(self.store_root).manifest(Dataset::Market, self.venue, day)?;
        let checked = status.is_some_and(|s| Some(s.revision) == manifest.map(|m| m.revision));
        Ok(checked && is_current(&self.close_request(day))?)
    }

    /// Does everything for one finished day. `fetcher` requests official bars and missing trades. Without it,
    /// only what was fetched before is used.
    pub fn finish(&self, day: UtcDay, fetcher: Option<&mut Fetcher>) -> Result<Finished, JobError> {
        let closed = match close_day(&self.close_request(day)).map_err(at("close"))? {
            CloseOutcome::Closed(report) => report,
            CloseOutcome::NotReady(why) => return Err(at("close")(why)),
        };
        self.rebuild_after(day)?;
        let mut unusable = BTreeMap::new();
        if let Some(fetcher) = fetcher {
            // The exchange drops old trades sooner than old bars.
            unusable.extend(self.fetch_missing_trades(day, fetcher)?);
            unusable.extend(self.fetch_bars(day, &closed.symbols, fetcher)?);
            unusable.extend(self.fetch_funding(day, &rate_symbols(&closed), fetcher)?);
        }
        unusable.extend(self.store_backfill(day).map_err(at("backfill"))?);
        let recovered = recovered(&Catalog::new(self.store_root), self.venue, day).map_err(at("backfill"))?;
        let funding = self.compare_funding(day, &closed)?;
        unusable.extend(funding.unusable);
        let mut shape = self.shape(day)?;
        let earlier = self.earlier(day)?;
        // A stream that is usually there but sent nothing has 0 rows.
        let mut tables: BTreeMap<String, u64> = BTreeMap::new();
        for stream in closed.streams.iter().filter(|s| self.symbols.contains(&s.symbol)) {
            let table = format!("{}/{}", stream.channel.table(), stream.symbol);
            let is_known = earlier.iter().any(|e| e.tables.contains_key(&table));
            tables.extend(is_known.then_some((table, 0)));
        }
        let name = |f: &FileEntry| Some((format!("{}/{}", f.table, f.symbol.as_ref()?), f.rows));
        tables.extend(closed.manifest.files.iter().filter_map(name));
        let baseline = earlier.iter().map(|e| e.shape.clone()).reduce(|mut all, one| {
            all.merge(&one);
            all
        });
        // The gaps already say why such a stream has few rows.
        let mut missing_ns: BTreeMap<String, i64> = BTreeMap::new();
        for gap in &closed.gaps {
            let stream = format!("{}/{}", gap.stream.channel.table(), gap.stream.symbol);
            *missing_ns.entry(stream).or_default() += gap.to.since(gap.from);
        }
        tables.retain(|t, _| missing_ns.get(t).is_none_or(|ns| *ns < MISSING_TOO_LONG_NS));
        let usual =
            |table| -> Vec<u64> { earlier.iter().filter_map(|e| e.tables.get(table).copied()).collect() };
        let rows: Vec<_> = tables.iter().map(|(t, rows)| (t.clone(), *rows, usual(t))).collect();
        let check = ShapeCheck {
            today: &shape,
            baseline: baseline.as_ref(),
            unparsed: closed.stats.unparsed,
            rows: &rows,
        };
        let mut format = check_shape(&check, &ShapeLimits::default());
        // The first day of a stream has message kinds that are new because it is.
        let codec = codec_for(self.venue);
        let new_table = |table: &str| {
            !earlier.iter().flat_map(|e| e.tables.keys()).any(|t| t.starts_with(&format!("{table}/")))
        };
        let is_new = |problem: &ShapeProblem| match problem {
            ShapeProblem::NewKind { kind } => codec.kind_table(kind).is_some_and(new_table),
            _ => false,
        };
        format.problems.retain(|problem| !is_new(problem));
        format.passed = format.problems.is_empty();
        baseline.iter().for_each(|earlier| shape.carry_over(earlier));
        let status = DayStatus {
            venue: self.venue,
            day,
            revision: closed.manifest.revision,
            rows: closed.stats.records,
            unparsed: closed.stats.unparsed,
            damage: closed.manifest.damage(),
            completeness: Some(Completeness::of(&closed, &recovered)),
            missing_trades: 0,
            backfilled_trades: 0,
            trade_delay: self.trade_delay(day).map_err(at("measure the delay of trades"))?,
            minutes: BTreeMap::new(),
            fundings: funding.verdicts,
            funding_gap: funding.largest,
            unusable,
            format,
            shape,
            tables,
            replicated: false,
        };
        let earlier = self.compare_earlier(day, &closed.gaps)?;
        Ok(Finished { status: self.compare_and_replicate(status)?, earlier })
    }

    /// Copies finished days that are not at the replica, for example because it was set up later or its disk was
    /// replaced. Their bars are compared again from the journal, and nothing is requested. A day that fails does not
    /// stop the others.
    pub fn replicate_finished(&self) -> (Vec<DayStatus>, Vec<JobError>) {
        let (mut copied, mut failed) = (Vec::new(), Vec::new());
        let Some(replica) = self.replica else { return (copied, failed) };
        // On another disk than before, the copies of earlier days are not there.
        let catalog = Catalog::new(self.store_root);
        let is_gone = |day| {
            let manifest = catalog.manifest(Dataset::Market, self.venue, day);
            let is_there = |m: &Manifest| replica.join(manifest_key(m)).exists();
            replica.is_dir() && manifest.is_ok_and(|m| m.is_some_and(|m| !is_there(&m)))
        };
        let step = "replicate";
        let days = catalog.days(Dataset::Market, self.venue);
        for day in days.map_err(at(step)).map_err(|e| failed.push(e)).unwrap_or_default() {
            let result = match (self.is_finished(day), DayStatus::load(self.store_root, self.venue, day)) {
                (Ok(true), Ok(Some(status))) if !status.replicated || is_gone(day) => {
                    self.compare_and_replicate(status)
                }
                (Err(e), _) | (_, Err(e)) => Err(at(step)(e)),
                _ => continue,
            };
            match result {
                Ok(status) => copied.push(status),
                Err(JobError { step, why }) => failed.push(JobError { step, why: format!("{day}: {why}") }),
            }
        }
        (copied, failed)
    }

    /// Compares the days before this one again, as far back as their trades can be in this one: the last trades
    /// before midnight, and backfilled ones back to the last day on which the symbol was traded.
    fn compare_earlier(&self, day: UtcDay, gaps: &[Gap]) -> Result<Vec<DayStatus>, JobError> {
        let step = "compare";
        let catalog = Catalog::new(self.store_root);
        let from_before = gaps.iter().filter(|g| g.from == day.start() && !g.missing_ids().is_empty());
        let mut symbols: BTreeSet<Symbol> = from_before.map(|g| g.stream.symbol.clone()).collect();
        let mut compared = Vec::new();
        for before in self.closed_before(day).map_err(at(step))? {
            // If another version stored it, its raw messages are gone, or it is built again itself.
            if self.is_this_schema(before).map_err(at(step))?
                && let Some(status) =
                    DayStatus::load(self.store_root, self.venue, before).map_err(at(step))?
            {
                compared.push(self.compare_and_replicate(status)?);
            }
            let traded = catalog.symbols::<Arrived<Trade>>(self.venue, before).map_err(at(step))?;
            symbols.retain(|symbol| !traded.contains(symbol));
            if symbols.is_empty() {
                break;
            }
        }
        Ok(compared)
    }

    fn is_this_schema(&self, day: UtcDay) -> Result<bool, StoreError> {
        let manifest = Catalog::new(self.store_root).manifest(Dataset::Market, self.venue, day)?;
        Ok(manifest.is_some_and(|m| m.is_this_schema()))
    }

    /// The bars of a day are made with trades that later days have. If another version stored those days, they are
    /// built again first. The rest of their daily work comes when it is their turn.
    fn rebuild_after(&self, day: UtcDay) -> Result<(), JobError> {
        let step = "build a later day again";
        let days = Catalog::new(self.store_root).days(Dataset::Market, self.venue).map_err(at(step))?;
        for later in days.into_iter().filter(|later| *later > day) {
            if !self.is_this_schema(later).map_err(at(step))? {
                close_day(&self.close_request(later)).map_err(at(step))?;
                self.store_backfill(later).map_err(at(step))?;
            }
        }
        Ok(())
    }

    /// Closed days before this one, latest first.
    fn closed_before(&self, day: UtcDay) -> Result<impl Iterator<Item = UtcDay>, StoreError> {
        let days = Catalog::new(self.store_root).days(Dataset::Market, self.venue)?;
        Ok(days.into_iter().rev().filter(move |before| *before < day))
    }

    fn compare_and_replicate(&self, mut status: DayStatus) -> Result<DayStatus, JobError> {
        let catalog = Catalog::new(self.store_root);
        let day = status.day;
        (status.missing_trades, status.backfilled_trades) =
            backfilled(&catalog, self.venue, day).map_err(at("backfill"))?;
        let part_of_day = status.completeness.as_ref().map(|c| c.part_of_day.clone()).unwrap_or_default();
        let compared =
            reconcile_day(&catalog, self.journal_root, self.bars_endpoint, self.venue, day, &part_of_day);
        let (quality, bars) = compared.map_err(at("compare with official bars"))?;
        status.minutes = quality.totals();
        status.unusable.extend(quality.unusable);
        if let Some(replica) = self.replica {
            let step = "replicate";
            // Creating it could put the copy on the same disk as the original.
            if !replica.is_dir() {
                return Err(at(step)(format!("{} does not exist, is the disk mounted?", replica.display())));
            }
            let mut remote = DirRemote::new(replica);
            let stored = |dataset| catalog.manifest(dataset, self.venue, day).map_err(at(step));
            let (market, backfill) = (stored(Dataset::Market)?, stored(Dataset::Backfill)?);
            let (reference, funding) = (stored(Dataset::Reference)?, stored(Dataset::Funding)?);
            let all = market.iter().chain(&backfill).chain(&reference).chain(&funding).chain([&bars]);
            for manifest in all {
                publish_day(&catalog, manifest, &mut remote).map_err(at(step))?;
            }
            status.replicated = true;
        }
        status.save(self.store_root).map_err(at("save the result"))?;
        Ok(status)
    }

    fn trade_delay(&self, day: UtcDay) -> Result<LatencySummary, StoreError> {
        let catalog = Catalog::new(self.store_root);
        let mut delay = Delays::default();
        for symbol in catalog.symbols::<Arrived<Trade>>(self.venue, day)? {
            for row in catalog.rows::<Arrived<Trade>>(self.venue, day, &symbol)? {
                let trade = row?.row;
                delay.record(trade.ts_event, trade.ts_recv);
            }
        }
        Ok(delay.summary())
    }

    fn load_backfill(&self, catalog: &Catalog, day: UtcDay) -> Result<Backfill, QualityError> {
        let gaps = catalog.gaps(self.venue, day)?.unwrap_or_default();
        let refill = refill_endpoint(self.venue);
        load_backfill(self.journal_root, &refill, self.backfill_endpoint, self.venue, day, gaps)
    }

    /// Returns the requests whose response cannot be read, and why.
    fn store_backfill(&self, day: UtcDay) -> Result<BTreeMap<String, String>, QualityError> {
        let catalog = Catalog::new(self.store_root);
        let mut backfill = self.load_backfill(&catalog, day)?;
        let unusable = std::mem::take(&mut backfill.unusable);
        backfill.store(&catalog, self.venue, day)?;
        Ok(unusable)
    }

    /// Requests the trades of the day that are still missing, as far as the exchange still has them. Returns the
    /// requests that it refused, and why.
    fn fetch_missing_trades(
        &self,
        day: UtcDay,
        fetcher: &mut Fetcher,
    ) -> Result<BTreeMap<String, String>, JobError> {
        let step = "backfill";
        let catalog = Catalog::new(self.store_root);
        let known = self.load_backfill(&catalog, day).map_err(at(step))?;
        let codec = codec_for(self.venue);
        let oldest = fetcher.clock.now().plus_ns(-codec.trade_history_ns());
        let mut wanted = Vec::new();
        for gap in &known.left {
            if self.began(&catalog, day, gap).map_err(at(step))? > oldest {
                wanted.push(gap.clone());
            }
        }
        if known.requests(self.venue, &wanted).is_empty() {
            return Ok(BTreeMap::new());
        }
        let mut writer =
            JournalWriter::new(self.journal_root, self.backfill_endpoint, JournalConfig::default());
        let failed = |report: &FetchReport| {
            let why = report.last_failure.as_deref().unwrap_or_default();
            at(step)(format!("a request failed, {why}"))
        };
        // Also of symbols that are no longer configured.
        let streams: Vec<StreamKey> = wanted.iter().map(|gap| gap.stream.clone()).collect();
        let mut contracts = ContractSizes::new(self.venue, Vec::new());
        let sizes = fetcher.contract_sizes(codec, &streams, |entry| {
            if let JournalEntry::Frame(RawFrame { origin: Origin::Rest { request }, payload, .. }) = &entry {
                // If it cannot be read, that is found again in the journal.
                let _ = contracts.learn(request, payload);
            }
            writer.append(&entry)
        });
        let sizes = sizes.map_err(at(step))?;
        if sizes.given_up > 0 {
            return Err(failed(&sizes));
        }
        // Without the size, the trades could not be read either.
        wanted.retain(|gap| contracts.knows(&gap.stream.symbol));
        let requests = known.requests(self.venue, &wanted);
        let trades = fetcher.fetch(requests, |e| writer.append(&e)).map_err(at(step))?;
        writer.flush().map_err(at(step))?;
        if trades.given_up > 0 {
            return Err(failed(&trades));
        }
        Ok(trades.rejected)
    }

    /// When a gap began. One that began on an earlier day is recorded there up to midnight.
    fn began(&self, catalog: &Catalog, mut day: UtcDay, gap: &Gap) -> Result<TsNs, StoreError> {
        let mut from = gap.from;
        for before in self.closed_before(day)? {
            if from > day.start() {
                break;
            }
            let gaps = catalog.gaps(self.venue, before)?.unwrap_or_default();
            let Some(start) = gaps.iter().find(|g| g.stream == gap.stream && g.to == before.end()) else {
                break;
            };
            (day, from) = (before, start.from);
        }
        Ok(from)
    }

    /// Fetches the official bars of these symbols that are not in the journal yet. Returns the requests that the
    /// exchange refused, and why.
    fn fetch_bars(
        &self,
        day: UtcDay,
        symbols: &BTreeSet<Symbol>,
        fetcher: &mut Fetcher,
    ) -> Result<BTreeMap<String, String>, JobError> {
        let step = "fetch official bars";
        let known = load_official_bars(self.journal_root, self.bars_endpoint, self.venue, day);
        let known = known.map_err(at(step))?;
        let mut writer = JournalWriter::new(self.journal_root, self.bars_endpoint, JournalConfig::default());
        let codec = codec_for(self.venue);
        let covered = |request: &RestRequest| {
            let Ok((symbol, asked)) = codec.bar_range(&request.path) else { return false };
            known.symbols.get(&symbol).is_some_and(|k| k.covers(asked.from, asked.to))
        };
        let mut rejected = BTreeMap::new();
        for symbol in symbols {
            let mut requests = codec.bar_requests(symbol, day.start(), day.end());
            requests.retain(|r| !covered(r) && !known.unusable.contains_key(&r.path));
            let report = fetcher.fetch(requests, |e| writer.append(&e)).map_err(at(step))?;
            if report.given_up > 0 {
                let why = report.last_failure.unwrap_or_default();
                return Err(at(step)(format!("{symbol}: a request failed, {why}")));
            }
            rejected.extend(report.rejected);
        }
        writer.flush().map_err(at(step))?;
        Ok(rejected)
    }

    fn shape(&self, day: UtcDay) -> Result<Shape, JobError> {
        let mut shape = Shape::default();
        for endpoint in self.endpoints {
            let limits = ShapeLimits::default();
            let one = load_shape(self.journal_root, endpoint, self.venue, day, &limits);
            shape.merge(&one.map_err(at("check message formats"))?);
        }
        Ok(shape)
    }

    /// Results of the days before.
    fn earlier(&self, day: UtcDay) -> Result<Vec<DayStatus>, JobError> {
        let days = (1..=BASELINE_DAYS).map(|back| UtcDay(day.0 - back));
        let load = |day| DayStatus::load(self.store_root, self.venue, day).transpose();
        days.filter_map(load).collect::<Result<_, _>>().map_err(at("check message formats"))
    }

    /// Decides for each raw day whether it may be deleted. Empty if `replica` or `raw_days` is not set.
    pub fn plan_retention(&self, today: UtcDay) -> Result<Vec<(String, DayDecision)>, JobError> {
        self.retention(today, plan_retention)
    }

    /// Deletes raw days that are old, checked and replicated: those without a reason to keep them in the result.
    pub fn delete_old_raw(&self, today: UtcDay) -> Result<Vec<(String, DayDecision)>, JobError> {
        self.retention(today, |inputs| {
            let mut plan = plan_retention(inputs)?;
            let deleted = apply_retention(inputs, &plan)?;
            // One that has changed since the plan was made is still there.
            plan.retain(|decision| !decision.keep.is_empty() || deleted.contains(&decision.day));
            Ok(plan)
        })
    }

    fn retention(
        &self,
        today: UtcDay,
        act: impl Fn(&RetentionInputs) -> Result<Vec<DayDecision>, StoreError>,
    ) -> Result<Vec<(String, DayDecision)>, JobError> {
        let (Some(replica), Some(keep_days)) = (self.replica, self.raw_days) else { return Ok(Vec::new()) };
        let (catalog, remote) = (Catalog::new(self.store_root), DirRemote::new(replica));
        let passed = |day| {
            let status = DayStatus::load(self.store_root, self.venue, day);
            status.is_ok_and(|s| s.is_some_and(|s| s.format.passed))
        };
        let mut all = Vec::new();
        for endpoint in self.endpoints {
            let inputs = RetentionInputs {
                journal_root: self.journal_root,
                catalog: &catalog,
                endpoint,
                venue: self.venue,
                today,
                keep_days,
                remote: &remote,
                shape_passed: &passed,
            };
            let decisions = act(&inputs).map_err(at("delete old raw data"))?;
            all.extend(decisions.into_iter().map(|decision| (endpoint.to_string(), decision)));
        }
        Ok(all)
    }
}
