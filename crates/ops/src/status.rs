use crate::completeness::Completeness;
use crate::funding::FundingVerdict;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use tp_journal::replace_file;
use tp_quality::{MinuteVerdict, Shape, ShapeReport};
use tp_schema::{Rate, UtcDay, Venue};
use tp_store::StoreError;
use tp_telemetry::LatencySummary;

/// The result of a finished day. Written once every step has succeeded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DayStatus {
    pub venue: Venue,
    pub day: UtcDay,
    /// Revision of the market data that these results are about.
    pub revision: u32,
    pub rows: u64,
    pub unparsed: u64,
    /// See [`Manifest::damage`](tp_store::Manifest::damage).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub damage: Option<String>,
    /// `None` in files of older versions.
    #[serde(default)]
    pub completeness: Option<Completeness>,
    /// Trades that the collector missed, by their IDs, and how many of them were requested again.
    pub missing_trades: u64,
    pub backfilled_trades: u64,
    /// From each trade at the exchange to its arrival at the collector.
    #[serde(default)]
    pub trade_delay: LatencySummary,
    /// Minutes by the result of the comparison with the official bars.
    pub minutes: BTreeMap<MinuteVerdict, u32>,
    /// Funding times by the result of the comparison of the streamed with the settled rate. Not there if no rates were
    /// collected, and in files of older versions.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fundings: BTreeMap<FundingVerdict, u32>,
    /// The largest difference between a streamed and a settled rate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub funding_gap: Option<Rate>,
    /// Requests for trades or bars that gave nothing usable, and why: the exchange refused the request, or its
    /// response cannot be read. The day was finished without them.
    #[serde(default)]
    pub unusable: BTreeMap<String, String>,
    pub format: ShapeReport,
    /// Message formats of this day, and of earlier days for kinds that did not appear in this one. With the row
    /// counts, later days are compared with them.
    pub shape: Shape,
    /// Rows per stream, such as `trades/BTCUSDT`. Without streams that were missing for half the day or longer,
    /// because they say nothing about the usual number of rows.
    pub tables: BTreeMap<String, u64>,
    pub replicated: bool,
}

impl DayStatus {
    /// What a person should look at. Empty if the day is fine. An incident alone is not a problem, because the
    /// data says what is missing.
    pub fn problems(&self) -> Vec<String> {
        let mut found: Vec<String> = self.format.problems.iter().map(ToString::to_string).collect();
        found.extend(self.damage.clone());
        if let Some((request, why)) = self.unusable.first_key_value() {
            let more = match self.unusable.len() {
                1 => String::new(),
                n => format!(" and {} more", n - 1),
            };
            found.push(format!("no usable response to {request}{more}: {why}"));
        }
        if self.rows == 0 {
            found.push("no market data at all".into());
        }
        let unexplained = self.minutes.get(&MinuteVerdict::Unexplained).copied().unwrap_or(0);
        match unexplained {
            0 => {}
            1 => found.push("1 bar differs from the official one for no known reason".into()),
            n => found.push(format!("{n} bars differ from the official ones for no known reason")),
        }
        let funding = |verdict| self.fundings.get(&verdict).copied().unwrap_or(0);
        match funding(FundingVerdict::Unexplained) {
            0 => {}
            1 => found.push("1 funding rate was not received, and no gap says why".into()),
            n => found.push(format!("{n} funding rates were not received, and no gap says why")),
        }
        match funding(FundingVerdict::Unknown) {
            0 => {}
            1 => found.push("1 funding time has no settled rate at the exchange".into()),
            n => found.push(format!("{n} funding times have no settled rate at the exchange")),
        }
        found
    }

    fn path(store: &Path, venue: Venue, day: UtcDay) -> PathBuf {
        store.join("status").join(format!("venue={venue}")).join(format!("date={day}.json"))
    }

    pub fn load(store: &Path, venue: Venue, day: UtcDay) -> Result<Option<DayStatus>, StoreError> {
        let path = DayStatus::path(store, venue, day);
        match fs::read(&path) {
            Ok(text) => serde_json::from_slice(&text)
                .map(Some)
                .map_err(|e| StoreError::BadManifest { path, detail: e.to_string() }),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(source) => Err(StoreError::Io { path, source }),
        }
    }

    pub(crate) fn save(&self, store: &Path) -> Result<(), StoreError> {
        let path = DayStatus::path(store, self.venue, self.day);
        let text = serde_json::to_vec_pretty(self)
            .map_err(|e| StoreError::BadManifest { path: path.clone(), detail: e.to_string() })?;
        replace_file(&path, &text).map_err(|source| StoreError::Io { path, source })
    }
}
