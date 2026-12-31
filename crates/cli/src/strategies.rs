//! Strategies by name, for `tp backtest` and `tp paper`.

use serde::Deserialize;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::str::FromStr;
use std::sync::Arc;
use tp_schema::{Qty, Symbol, Venue};
use tp_strategy::Strategy;
use tp_strategy::examples::MovingAverageCross;

type Make = dyn Fn(&Setup) -> Result<Option<Box<dyn Strategy>>, String> + Send + Sync;

/// Makes strategies by the name that they have in the configuration file.
#[derive(Clone, Default)]
pub struct Strategies(BTreeMap<String, Arc<Make>>);

/// What a strategy is made for: a symbol, and one value for each setting.
pub struct Setup {
    pub venue: Venue,
    pub symbol: Symbol,
    values: Settings,
    used: RefCell<BTreeSet<String>>,
}

/// Values of the settings by name, written as in the configuration file.
pub(crate) type Settings = BTreeMap<String, String>;

impl Strategies {
    /// The strategies that `tp` comes with.
    pub fn examples() -> Self {
        Strategies::default().with("moving_averages", |setup| {
            let (fast, slow, size) = (setup.get("fast")?, setup.get("slow")?, setup.qty("size")?);
            let cross =
                || MovingAverageCross::new("cross", setup.venue, setup.symbol.as_str(), fast, slow, size);
            Ok((0 < fast && fast < slow).then(|| Box::new(cross()) as Box<dyn Strategy>))
        })
    }

    /// Adds a strategy. `make` returns `None` if this combination of settings makes no sense. It is left out then.
    pub fn with(
        mut self,
        name: &str,
        make: impl Fn(&Setup) -> Result<Option<Box<dyn Strategy>>, String> + Send + Sync + 'static,
    ) -> Self {
        self.0.insert(name.into(), Arc::new(make));
        self
    }

    /// `None` if the strategy leaves out this combination of settings.
    pub(crate) fn make(
        &self,
        name: &str,
        (venue, symbol): (Venue, &Symbol),
        values: &Settings,
    ) -> Result<Option<Box<dyn Strategy>>, String> {
        let make = self.0.get(name).ok_or_else(|| {
            let known: Vec<&str> = self.0.keys().map(String::as_str).collect();
            format!("unknown strategy {name}, expected one of: {}", known.join(", "))
        })?;
        let setup = Setup { venue, symbol: symbol.clone(), values: values.clone(), used: RefCell::default() };
        let strategy = make(&setup).map_err(|why| format!("{name}: {why}"))?;
        let used = setup.used.borrow();
        match values.keys().find(|setting| !used.contains(*setting)) {
            Some(setting) => Err(format!("{name} has no setting `{setting}`")),
            None => Ok(strategy),
        }
    }
}

impl Setup {
    /// A setting, for example a number of minutes.
    pub fn get<T: FromStr<Err: Display>>(&self, name: &str) -> Result<T, String> {
        self.text(name)?.parse().map_err(|e| format!("{name}: {e}"))
    }

    /// A setting that is a quantity, such as `"0.05"`.
    pub fn qty(&self, name: &str) -> Result<Qty, String> {
        Qty::parse(self.text(name)?).map_err(|e| format!("{name}: {e}"))
    }

    fn text(&self, name: &str) -> Result<&str, String> {
        self.used.borrow_mut().insert(name.into());
        self.values.get(name).map(String::as_str).ok_or_else(|| format!("the setting `{name}` is missing"))
    }
}

/// The part `[strategy]` of a configuration file. A setting can have a list of values.
#[derive(Deserialize)]
pub(crate) struct StrategyConfig {
    pub name: String,
    #[serde(flatten)]
    settings: BTreeMap<String, toml::Value>,
}

impl StrategyConfig {
    /// Every combination of the values, and the names of the settings that have a list.
    pub fn combinations(&self) -> Result<(Vec<Settings>, Vec<String>), String> {
        let (mut all, mut lists) = (vec![Settings::new()], Vec::new());
        for (name, value) in &self.settings {
            let values = match value {
                toml::Value::Array(values) => {
                    lists.push(name.clone());
                    values.iter().map(|value| one(name, value)).collect::<Result<_, _>>()?
                }
                value => vec![one(name, value)?],
            };
            let with = |settings: &Settings, value: &String| {
                let mut settings = settings.clone();
                settings.insert(name.clone(), value.clone());
                settings
            };
            all = all.iter().flat_map(|settings| values.iter().map(|value| with(settings, value))).collect();
        }
        // A value that is in a list twice.
        let mut seen = BTreeSet::new();
        all.retain(|settings| seen.insert(settings.clone()));
        Ok((all, lists))
    }
}

fn one(name: &str, value: &toml::Value) -> Result<String, String> {
    match value {
        toml::Value::String(text) => Ok(text.clone()),
        toml::Value::Integer(_) | toml::Value::Float(_) | toml::Value::Boolean(_) => Ok(value.to_string()),
        _ => Err(format!("{name}: expected a number, a text, true, false, or a list of these")),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn config(text: &str) -> StrategyConfig {
        toml::from_str(&format!("name = \"moving_averages\"\n{text}")).unwrap()
    }

    fn make(text: &str) -> Result<Vec<bool>, String> {
        let config = config(text);
        let make = |settings: &Settings| {
            Strategies::examples()
                .make(&config.name, (Venue::Okx, &"X".into()), settings)
                .map(|s| s.is_some())
        };
        config.combinations()?.0.iter().map(make).collect()
    }

    #[test]
    fn lists_are_combined_with_each_other() {
        let (all, lists) =
            config("slow = [30, 60]\nfast = [5, 10, 5]\nsize = \"0.05\"").combinations().unwrap();
        let pairs: Vec<_> = all.iter().map(|s| (s["fast"].as_str(), s["slow"].as_str())).collect();
        assert_eq!(pairs, [("5", "30"), ("5", "60"), ("10", "30"), ("10", "60")]);
        assert!(all.iter().all(|s| s["size"] == "0.05"));
        assert_eq!(lists, ["fast", "slow"]);
    }

    #[test]
    fn a_strategy_leaves_out_what_makes_no_sense() {
        assert_eq!(
            make("fast = [20, 5, 0]\nslow = [10, 20]\nsize = 1").unwrap(),
            [false, false, true, true, false, false]
        );
    }

    #[test]
    fn mistakes_are_named() {
        for (text, message) in [
            ("fast = 5\nslow = 10", "the setting `size` is missing"),
            ("fast = 5\nslow = 10\nsize = 1\nsise = 2", "moving_averages has no setting `sise`"),
            ("fast = 5\nslow = \"ten\"\nsize = 1", "slow: invalid digit"),
            ("fast = 5\nslow = 10\nsize = \"0.0000000001\"", "size: "),
            ("fast = { a = 1 }", "fast: expected a number"),
        ] {
            let error = make(text).unwrap_err();
            assert!(error.contains(message), "{error}");
        }
        let unknown = Strategies::examples().make("mine", (Venue::Okx, &"X".into()), &Settings::new());
        assert_eq!(unknown.err().unwrap(), "unknown strategy mine, expected one of: moving_averages");
    }
}
