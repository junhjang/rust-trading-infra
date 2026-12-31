use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tp_schema::TsNs;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertState {
    Raised,
    Resolved,
}

/// One line of the alert log, which is append-only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertLine {
    pub ts: TsNs,
    pub key: String,
    pub state: AlertState,
    pub text: String,
}

/// Alerts that are currently open. State is restored from the log, so a restart does not send an alert again.
#[derive(Debug, Default)]
pub struct AlertLedger {
    open: BTreeMap<String, String>,
}

impl AlertLedger {
    /// Restores the state from the lines in the log.
    pub fn restore<'a>(lines: impl IntoIterator<Item = &'a AlertLine>) -> Self {
        let mut ledger = AlertLedger::default();
        for line in lines {
            match line.state {
                AlertState::Raised => ledger.open.insert(line.key.clone(), line.text.clone()),
                AlertState::Resolved => ledger.open.remove(&line.key),
            };
        }
        ledger
    }

    /// Takes the result of a check. `Some` means there is a problem. Returns a line only
    /// when the state changes.
    ///
    /// A changed message ("stalled for 32s" to "stalled for 33s") is still the same problem. Use another
    /// `key` for another problem.
    pub fn observe(&mut self, now: TsNs, key: &str, problem: Option<&str>) -> Option<AlertLine> {
        let line = |state, text: &str| AlertLine { ts: now, key: key.into(), state, text: text.into() };
        match (problem, self.open.contains_key(key)) {
            (Some(text), false) => {
                self.open.insert(key.into(), text.into());
                Some(line(AlertState::Raised, text))
            }
            (None, true) => {
                let text = self.open.remove(key).unwrap_or_default();
                Some(line(AlertState::Resolved, &text))
            }
            _ => None,
        }
    }

    pub fn open_keys(&self) -> impl Iterator<Item = &str> {
        self.open.keys().map(String::as_str)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_changes_ring_and_a_restart_does_not_ring_again() {
        let mut ledger = AlertLedger::default();
        let checks = [
            None,
            Some("stalled 32s"),
            Some("stalled 33s"),
            Some("stalled 34s"),
            None,
            None,
            Some("stalled again"),
        ];
        let mut lines: Vec<AlertLine> = Vec::new();
        for (t, problem) in checks.into_iter().enumerate() {
            lines.extend(ledger.observe(TsNs(t as i64), "okx:stalled", problem));
        }
        use AlertState::{Raised, Resolved};
        assert_eq!(
            lines.iter().map(|l| (l.ts.0, l.state)).collect::<Vec<_>>(),
            [(1, Raised), (4, Resolved), (6, Raised)]
        );

        let mut restarted = AlertLedger::restore(&lines);
        assert_eq!(restarted.open_keys().collect::<Vec<_>>(), ["okx:stalled"]);
        assert_eq!(restarted.observe(TsNs(7), "okx:stalled", Some("still stalled")), None);
        assert!(restarted.observe(TsNs(8), "okx:stalled", None).is_some());
    }
}
