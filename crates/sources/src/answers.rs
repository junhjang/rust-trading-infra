use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use tp_journal::{DayFiles, SegmentReader, list_days};
use tp_schema::{JournalEntry, Origin, RawFrame, TsNs, UtcDay};
use tp_store::InputFile;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answer {
    pub ts_recv: TsNs,
    /// The body, or why there is none.
    pub body: Result<Vec<u8>, String>,
    file: Option<usize>,
}

/// The answers about one day, by request. If there are several answers to a request, the last one counts.
#[derive(Debug, Default)]
pub struct Answers {
    by_request: BTreeMap<String, Answer>,
    files: Vec<(UtcDay, PathBuf)>,
    /// The files with the answers that were looked at.
    used: RefCell<BTreeSet<usize>>,
}

impl Answers {
    /// Reads the stored ones.
    pub(crate) fn load(journal_root: &Path, endpoint: &str) -> Result<Self, String> {
        let mut answers = Answers::default();
        for day in list_days(journal_root, endpoint).map_err(|e| e.to_string())? {
            for path in DayFiles::new(journal_root, endpoint, day).segments().map_err(|e| e.to_string())? {
                let file = answers.files.len();
                answers.files.push((day, path.clone()));
                for entry in SegmentReader::open(&path).map_err(|e| e.to_string())? {
                    if let JournalEntry::Frame(frame) = entry.map_err(|e| e.to_string())? {
                        answers.insert(frame, Some(file));
                    }
                }
            }
        }
        Ok(answers)
    }

    pub(crate) fn learn(&mut self, frame: RawFrame) {
        self.insert(frame, None);
    }

    fn insert(&mut self, RawFrame { ts_recv, origin, payload }: RawFrame, file: Option<usize>) {
        if let Origin::Rest { request } = origin {
            self.by_request.insert(request, Answer { ts_recv, body: Ok(payload), file });
        }
    }

    pub(crate) fn refuse(&mut self, request: String, why: String) {
        self.by_request.insert(request, Answer { ts_recv: TsNs(0), body: Err(why), file: None });
    }

    pub fn is_empty(&self) -> bool {
        self.by_request.is_empty()
    }

    pub fn get(&self, request: &str) -> Option<&Answer> {
        let answer = self.by_request.get(request)?;
        self.used.borrow_mut().extend(answer.file);
        Some(answer)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &Answer)> {
        self.by_request.iter().map(|(request, answer)| (request.as_str(), answer))
    }

    /// The files with the answers that [`get`](Self::get) returned.
    pub(crate) fn inputs(&self, endpoint: &str) -> Result<Vec<InputFile>, String> {
        let used = self.used.borrow();
        let files = used.iter().filter_map(|file| self.files.get(*file));
        files.map(|(day, path)| InputFile::of(endpoint, *day, path).map_err(|e| e.to_string())).collect()
    }
}
