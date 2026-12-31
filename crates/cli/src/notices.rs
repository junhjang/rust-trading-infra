//! What `tp run` tells its operator: lines on the terminal, `alerts.jsonl` and `failures.jsonl`.

use crate::print::Printer;
use crate::push::{AlertConfig, Push};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Mutex, MutexGuard, PoisonError};
use tp_collector::{Clock, SystemClock};
use tp_schema::time;
use tp_telemetry::{AlertLedger, AlertLine, AlertState, FailureLine, FailureLog};

/// Repeats of one failure are written as one line in this interval.
const BUNDLE_NS: i64 = 5 * time::NS_PER_MINUTE;

pub struct Notices {
    desk: Mutex<Desk>,
    printer: Printer,
    push: Option<Push>,
}

struct Desk {
    alerts: AlertLedger,
    alerts_file: File,
    failures: FailureLog,
    failures_file: File,
}

impl Notices {
    pub fn open(root: &Path) -> Result<Notices, String> {
        std::fs::create_dir_all(root).map_err(|e| format!("{}: {e}", root.display()))?;
        let alerts = root.join("alerts.jsonl");
        let (alerts_file, text) = open_lines(&alerts)?;
        let lines: Vec<AlertLine> = read_lines(&text).map_err(|e| format!("{}: {e}", alerts.display()))?;
        let (failures_file, _) = open_lines(&root.join("failures.jsonl"))?;
        let desk = Desk {
            alerts: AlertLedger::restore(&lines),
            alerts_file,
            failures: FailureLog::new(BUNDLE_NS),
            failures_file,
        };
        Ok(Notices { desk: Mutex::new(desk), printer: Printer::start(std::io::stdout()), push: None })
    }

    /// Also sends alerts to the address of the configuration, if it has one.
    pub fn sending_to(mut self, alerts: Option<&AlertConfig>) -> Result<Notices, String> {
        self.push = alerts.map(|config| config.open().map(Push::start)).transpose()?;
        Ok(self)
    }

    fn desk(&self) -> MutexGuard<'_, Desk> {
        self.desk.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn say(&self, text: &str) {
        self.printer.line(format!("{} {text}", SystemClock.now()));
    }

    /// The result of a check that is made again and again. Tells only when a problem starts or ends.
    pub fn check(&self, key: &str, problem: Option<&str>) {
        let desk = &mut *self.desk();
        let Some(line) = desk.alerts.observe(SystemClock.now(), key, problem) else { return };
        self.append(&mut desk.alerts_file, &line);
        let state = match line.state {
            AlertState::Raised => "ALERT",
            AlertState::Resolved => "resolved",
        };
        let text = format!("{} {state} {}: {}", line.ts, line.key, line.text);
        if let Some(push) = &self.push {
            push.alert(text.clone());
        }
        self.printer.line(text);
    }

    /// Keys of the alerts that have not ended, also from an earlier process.
    pub fn open_alerts(&self) -> Vec<String> {
        self.desk().alerts.open_keys().map(str::to_string).collect()
    }

    /// Something failed and will be tried again.
    pub fn failed(&self, what: &str, place: &str, why: &str) {
        let desk = &mut *self.desk();
        let line = desk.failures.report(SystemClock.now(), what, place, why);
        line.iter().for_each(|line| self.write_failure(&mut desk.failures_file, line));
    }

    /// Writes the repeats that have waited long enough. Call it now and then.
    pub fn flush(&self) {
        self.printer.tell_left_out();
        if let Some(why) = self.push.as_ref().and_then(Push::trouble) {
            self.failed("send", "alerts", &why);
        }
        let desk = &mut *self.desk();
        let lines = desk.failures.flush(SystemClock.now());
        lines.iter().for_each(|line| self.write_failure(&mut desk.failures_file, line));
    }

    /// Writes all repeats that were not written yet, and prints `last` as the last line. Call it at the end.
    pub fn finish(&self, last: &str) {
        let desk = &mut *self.desk();
        let lines = desk.failures.finish(SystemClock.now());
        lines.iter().for_each(|line| self.write_failure(&mut desk.failures_file, line));
        self.say(last);
        self.printer.finish();
        self.push.iter().for_each(Push::finish);
    }

    fn write_failure(&self, file: &mut File, line: &FailureLine) {
        self.append(file, line);
        let times = if line.count > 1 { format!(" ({} times)", line.count) } else { String::new() };
        self.printer.line(format!("{} {} {}: {}{times}", line.last, line.place, line.what, line.why));
    }

    fn append(&self, file: &mut File, line: &impl Serialize) {
        let written = serde_json::to_vec(line).map_err(std::io::Error::from).and_then(|mut text| {
            text.push(b'\n');
            file.write_all(&text)
        });
        if let Err(e) = written {
            self.say(&format!("cannot write a notice: {e}"));
        }
    }
}

/// Opens a file of lines for appending and returns its content. A last line that was cut off by a crash is
/// removed.
fn open_lines(path: &Path) -> Result<(File, Vec<u8>), String> {
    let open = || -> std::io::Result<(File, Vec<u8>)> {
        let mut file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)?;
        let mut text = Vec::new();
        file.read_to_end(&mut text)?;
        text.truncate(text.iter().rposition(|b| *b == b'\n').map_or(0, |end| end + 1));
        file.set_len(text.len() as u64)?;
        file.seek(SeekFrom::End(0))?;
        Ok((file, text))
    };
    open().map_err(|e| format!("{}: {e}", path.display()))
}

/// The alerts of a process that have not ended, by the time at which they began.
pub fn open_alerts(root: &Path) -> Result<Vec<AlertLine>, String> {
    let path = root.join("alerts.jsonl");
    let wrong = |e: &dyn std::fmt::Display| format!("{}: {e}", path.display());
    let mut text = match std::fs::read(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(wrong(&e)),
    };
    // The process may be writing the last line right now.
    text.truncate(text.iter().rposition(|b| *b == b'\n').map_or(0, |end| end + 1));
    let mut open = Vec::<AlertLine>::new();
    for line in read_lines::<AlertLine>(&text).map_err(|e| wrong(&e))? {
        open.retain(|before| before.key != line.key);
        if line.state == AlertState::Raised {
            open.push(line);
        }
    }
    Ok(open)
}

fn read_lines<T: DeserializeOwned>(text: &[u8]) -> Result<Vec<T>, serde_json::Error> {
    serde_json::Deserializer::from_slice(text).into_iter().collect()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn an_alert_is_told_once_even_across_a_crash_in_the_middle_of_a_line() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("alerts.jsonl");
        Notices::open(root.path()).unwrap().check("okx", Some("not connected"));
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"{\"ts\":12").unwrap();
        let again = Notices::open(root.path()).unwrap();
        again.check("okx", Some("still not connected"));
        again.check("okx", None);
        let lines: Vec<AlertLine> = read_lines(&std::fs::read(&path).unwrap()).unwrap();
        let states: Vec<_> = lines.iter().map(|l| l.state).collect();
        assert_eq!(states, [AlertState::Raised, AlertState::Resolved]);
    }

    /// `tp run` flushes several times a second.
    #[test]
    fn repeats_of_a_failure_become_one_line_at_the_end() {
        let root = tempfile::tempdir().unwrap();
        let notices = Notices::open(root.path()).unwrap();
        for _ in 0..20 {
            notices.failed("connection", "okx_ws", "cannot connect: Connection refused (os error 111)");
            notices.flush();
        }
        let counts = || {
            let text = std::fs::read(root.path().join("failures.jsonl")).unwrap();
            read_lines::<FailureLine>(&text).unwrap().iter().map(|l| l.count).collect::<Vec<_>>()
        };
        assert_eq!(counts(), [1]);
        notices.finish("stopped");
        assert_eq!(counts(), [1, 20]);
    }
}
