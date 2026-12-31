use crate::{Answers, Plan, Source};
use std::collections::BTreeMap;
use std::path::Path;
use tp_collector::{FetchError, Fetcher};
use tp_journal::{JournalConfig, JournalError, JournalWriter};
use tp_normalize::RestRequest;
use tp_schema::{JournalEntry, UtcDay};
use tp_store::{Check, SourceDay, SourceId, SourceRows};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Stored(Box<SourceDay>),
    /// The day is not complete at the source yet, and why.
    NotYet(String),
}

/// Requests what is needed for a day, and stores the day.
pub struct Fetch<'a> {
    pub journal_root: &'a Path,
    pub store_root: &'a Path,
    pub fetcher: Fetcher<'a>,
}

/// Where the answers about a day are. They have a journal of their own, so a day can be made again without the others.
fn endpoint(id: &SourceId, day: UtcDay) -> String {
    format!("{}/{}/{day}", id.source, id.item)
}

impl Fetch<'_> {
    /// Answers from an earlier attempt are not requested again, unless they do not lead to a day that passes its check.
    pub fn day(&mut self, source: &dyn Source, day: UtcDay) -> Result<Outcome, String> {
        let endpoint = endpoint(source.id(), day);
        let mut answers = Answers::load(self.journal_root, &endpoint)?;
        let mut from_before = !answers.is_empty();
        let mut refused = BTreeMap::new();
        let mut journal = JournalWriter::new(self.journal_root, &endpoint, JournalConfig::default());
        loop {
            match source.plan(day, &answers) {
                Ok(Plan::Ask(requests)) => {
                    not_asked_before(&requests, &answers)?;
                    self.ask(requests, &mut answers, &mut refused, &mut journal)?;
                }
                Ok(Plan::Done(SourceRows { check: Check::Passed(_), .. })) => break,
                _ if from_before => {
                    (answers, from_before) = (Answers::default(), false);
                    refused.clear();
                }
                Ok(Plan::Done(_)) => break,
                Ok(Plan::NotYet(why)) => return Ok(Outcome::NotYet(why)),
                Err(why) => return Err(why),
            }
        }
        journal.seal_day().map_err(|e| e.to_string())?;
        // What is stored always comes from the files.
        let mut stored = Answers::load(self.journal_root, &endpoint)?;
        refused.into_iter().for_each(|(request, why)| stored.refuse(request, why));
        store(source, day, stored, &endpoint, self.store_root)
    }

    fn ask(
        &mut self,
        requests: Vec<String>,
        answers: &mut Answers,
        refused: &mut BTreeMap<String, String>,
        journal: &mut JournalWriter,
    ) -> Result<(), String> {
        let requests = requests.into_iter().map(|path| RestRequest { path, cost: 1 }).collect();
        let keep = |entry: JournalEntry| -> Result<(), JournalError> {
            journal.append(&entry)?;
            if let JournalEntry::Frame(frame) = entry {
                answers.learn(frame);
            }
            Ok(())
        };
        let report = self.fetcher.fetch(requests, keep).map_err(|e: FetchError<_>| e.to_string())?;
        if report.given_up > 0 {
            return Err(report.last_failure.unwrap_or_else(|| "no answer".into()));
        }
        for (request, why) in report.rejected {
            answers.refuse(request.clone(), why.clone());
            refused.insert(request, why);
        }
        Ok(())
    }
}

/// A source that asks again for what it has would never come to an end.
fn not_asked_before(requests: &[String], answers: &Answers) -> Result<(), String> {
    let again = requests.iter().find(|request| answers.get(request).is_some());
    match again {
        Some(request) => Err(format!("asked twice: {request}")),
        None if requests.is_empty() => Err("asked nothing".into()),
        None => Ok(()),
    }
}

/// Makes a day again from the stored answers, without any request.
pub fn rebuild(
    source: &dyn Source,
    day: UtcDay,
    journal_root: &Path,
    store_root: &Path,
) -> Result<Outcome, String> {
    let endpoint = endpoint(source.id(), day);
    let answers = Answers::load(journal_root, &endpoint)?;
    store(source, day, answers, &endpoint, store_root)
}

fn store(
    source: &dyn Source,
    day: UtcDay,
    mut answers: Answers,
    endpoint: &str,
    store_root: &Path,
) -> Result<Outcome, String> {
    loop {
        match source.plan(day, &answers)? {
            Plan::Ask(requests) => {
                not_asked_before(&requests, &answers)?;
                requests.into_iter().for_each(|r| answers.refuse(r, "not among the stored answers".into()));
            }
            Plan::NotYet(why) => return Ok(Outcome::NotYet(why)),
            Plan::Done(rows) => {
                let inputs = answers.inputs(endpoint)?;
                let stored = SourceDay::commit(store_root, source.id(), day, rows, inputs);
                return stored.map(|day| Outcome::Stored(Box::new(day))).map_err(|e| e.to_string());
            }
        }
    }
}
