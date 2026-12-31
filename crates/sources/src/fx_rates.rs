//! The euro reference rates of the European Central Bank. It publishes them once on each working day.

use crate::{Answers, Plan, Source};
use std::collections::BTreeMap;
use tp_schema::table::FX_RATES;
use tp_schema::{Price, UtcDay};
use tp_store::{Cell, Check, SourceId, SourceRows};

/// Where the file is.
pub const ECB: &str = "https://www.ecb.europa.eu";
/// The rates of the last 90 days. The text of a request is its path.
const FILE: &str = "/stats/eurofxref/eurofxref-hist-90d.xml";
/// A rate that moved more than this since the day before is probably wrong.
const MOST_PERCENT: i128 = 20;

pub struct FxRates {
    id: SourceId,
    currencies: Vec<String>,
}

impl FxRates {
    pub fn new(currencies: Vec<String>) -> Self {
        let id = SourceId { table: &FX_RATES, source: "ecb".into(), item: "EUR".into() };
        FxRates { id, currencies }
    }
}

impl Source for FxRates {
    fn id(&self) -> &SourceId {
        &self.id
    }

    fn plan(&self, day: UtcDay, answers: &Answers) -> Result<Plan, String> {
        if day.is_weekend() {
            return Ok(Plan::Done(no_rates()));
        }
        let Some(answer) = answers.get(FILE) else { return Ok(Plan::Ask(vec![FILE.into()])) };
        let days = read(&String::from_utf8_lossy(answer.body.as_ref().map_err(Clone::clone)?))?;
        let (Some((oldest, _)), Some((newest, _))) = (days.first_key_value(), days.last_key_value()) else {
            return Err("the file has no rates".into());
        };
        if day < *oldest {
            return Err(format!("the file goes back only to {oldest}"));
        }
        let Some(rates) = days.get(&day) else {
            if day > *newest {
                return Ok(Plan::NotYet(format!("the newest rates are those of {newest}")));
            }
            return Ok(Plan::Done(no_rates()));
        };
        let mut rows = Vec::new();
        for currency in &self.currencies {
            let rate = rates.get(currency).ok_or_else(|| format!("no rate of {currency}"))?;
            rows.push((currency, *rate));
        }
        rows.sort();
        let check = match days.range(..day).next_back() {
            Some((before, earlier)) => compare(&rows, *before, earlier),
            None => Check::NotPossible("the file has no earlier rates".into()),
        };
        let row = |(currency, rate): &(&String, Price)| {
            vec![
                Cell::Int(day.start().0),
                Cell::Int(answer.ts_recv.0),
                Cell::Text(self.id.item.clone()),
                Cell::Text(currency.to_string()),
                Cell::Int(rate.0),
            ]
        };
        Ok(Plan::Done(SourceRows { rows: rows.iter().map(row).collect(), check, facts: BTreeMap::new() }))
    }
}

fn no_rates() -> SourceRows {
    let check = Check::Passed("no rates on a weekend or holiday".into());
    SourceRows { rows: Vec::new(), check, facts: BTreeMap::new() }
}

fn compare(rows: &[(&String, Price)], before: UtcDay, earlier: &BTreeMap<String, Price>) -> Check {
    for (currency, rate) in rows {
        let Some(old) = earlier.get(*currency) else { continue };
        let change = (i128::from(rate.0) - i128::from(old.0)).abs();
        if change * 100 > i128::from(old.0) * MOST_PERCENT {
            return Check::Failed(format!("{currency} is {rate}, and was {old} on {before}"));
        }
    }
    Check::Passed(format!("no rate moved more than {MOST_PERCENT}% since {before}"))
}

/// The rates of each day in the file. Only its `Cube` elements have data:
///
/// ```xml
/// <Cube time="2026-01-05"><Cube currency="USD" rate="1.0412"/><Cube currency="JPY" rate="163.52"/></Cube>
/// ```
fn read(xml: &str) -> Result<BTreeMap<UtcDay, BTreeMap<String, Price>>, String> {
    let mut days: BTreeMap<UtcDay, BTreeMap<String, Price>> = BTreeMap::new();
    let mut day = None;
    for element in xml.split("<Cube").skip(1) {
        let element = element.split('>').next().unwrap_or_default();
        let value = |name: &str| {
            let (_, rest) = element.split_once(&format!(" {name}="))?;
            let quote = rest.chars().next().filter(|c| ['"', '\''].contains(c))?;
            rest[1..].split_once(quote).map(|(value, _)| value)
        };
        if let Some(time) = value("time") {
            day = Some(time.parse::<UtcDay>()?);
            days.entry(time.parse()?).or_default();
        } else if let (Some(currency), Some(rate)) = (value("currency"), value("rate")) {
            let rates = day.and_then(|day| days.get_mut(&day)).ok_or("a rate without a day")?;
            let rate = Price::parse(rate).map_err(|e| format!("{currency}: {e}"))?;
            rates.insert(currency.into(), rate);
        }
    }
    Ok(days)
}
