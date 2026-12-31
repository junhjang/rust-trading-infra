//! The configuration file of `tp run`.

use crate::collect::Source;
use crate::push::AlertConfig;
use serde::Deserialize;
use std::collections::BTreeSet;
use std::path::{Component, Path, PathBuf};
use tp_schema::Venue;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Everything is stored here. Relative paths start at the directory of the configuration file.
    pub root: PathBuf,
    pub feeds: Vec<FeedConfig>,
    pub replica: Option<ReplicaConfig>,
    /// Where alerts are sent, for example to get them on a phone.
    pub alerts: Option<AlertConfig>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeedConfig {
    pub venue: Venue,
    /// As the exchange writes them.
    pub symbols: Vec<String>,
    /// Request missing trades, the official 1-minute bars and settled funding rates of each finished day, and once a
    /// day the rules of the symbols.
    #[serde(default = "yes")]
    pub daily_requests: bool,
    /// Connections per stream, 1 or 2. With 2, one of them can drop without a gap.
    #[serde(default = "two")]
    pub connections: u8,
    /// Also receive the order book of each symbol, which needs about as much disk as trades and quotes, or more.
    #[serde(default)]
    pub depth: bool,
    /// Other addresses, for example of a proxy.
    pub websocket: Option<String>,
    pub rest: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaConfig {
    /// A directory on another disk.
    pub path: PathBuf,
    /// Raw journals older than this are deleted once they are normalized, checked and replicated. Without it,
    /// they are kept.
    pub keep_raw_days: Option<i32>,
}

fn yes() -> bool {
    true
}

fn two() -> u8 {
    2
}

impl Config {
    pub fn load(path: &Path) -> Result<Config, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let base = path.parent().unwrap_or(Path::new(""));
        Config::parse(&text, base).map_err(|e| format!("{}: {e}", path.display()))
    }

    fn parse(text: &str, base: &Path) -> Result<Config, String> {
        let mut config: Config = toml::from_str(text).map_err(|e| e.to_string())?;
        config.root = base.join(&config.root);
        if let Some(replica) = &mut config.replica {
            replica.path = base.join(&replica.path);
            if replica.keep_raw_days.is_some_and(|days| days < 1) {
                return Err("keep_raw_days must be at least 1".into());
            }
            if resolved(&replica.path).starts_with(resolved(&config.root)) {
                let message = "the replica is the same directory as root, or inside it, so it is not a copy";
                return Err(format!("{message}: {}", replica.path.display()));
            }
        }
        if config.feeds.is_empty() {
            return Err("no feeds".into());
        }
        let mut venues = BTreeSet::new();
        for feed in &config.feeds {
            if !venues.insert(feed.venue) {
                return Err(format!("{} is listed twice, put all its symbols into one entry", feed.venue));
            }
            check_symbols(feed.venue, &feed.symbols)?;
            if ![1, 2].contains(&feed.connections) {
                return Err(format!("{}: connections must be 1 or 2", feed.venue));
            }
        }
        Ok(config)
    }
}

/// At least one symbol, and none twice.
pub fn check_symbols(venue: Venue, symbols: &[String]) -> Result<(), String> {
    if symbols.is_empty() || symbols.iter().collect::<BTreeSet<_>>().len() != symbols.len() {
        return Err(format!("{venue}: no symbols, or the same one twice"));
    }
    Ok(())
}

/// The path without `.` and `..`, and with the links of the part that exists followed.
fn resolved(path: &Path) -> PathBuf {
    let mut clean = PathBuf::new();
    for part in path.components() {
        match part {
            Component::CurDir => {}
            Component::ParentDir => {
                clean.pop();
            }
            other => clean.push(other),
        }
    }
    let mut missing = Vec::new();
    let mut known = clean.as_path();
    while let (Err(_), Some(parent), Some(name)) = (known.canonicalize(), known.parent(), known.file_name()) {
        missing.push(name);
        known = parent;
    }
    let mut found = known.canonicalize().unwrap_or_else(|_| known.to_path_buf());
    found.extend(missing.into_iter().rev());
    found
}

impl FeedConfig {
    pub fn source(&self) -> Source {
        let mut source = Source::new(self.venue, self.symbols.iter().map(|s| s.as_str().into()).collect());
        source.lines = self.connections;
        source.depth = self.depth;
        if let Some(websocket) = &self.websocket {
            source.websocket = websocket.trim_end_matches('/').into();
        }
        if let Some(rest) = &self.rest {
            source.rest = rest.trim_end_matches('/').into();
        }
        source
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    const GOOD: &str = r#"
        root = "data"
        [[feeds]]
        venue = "okx"
        symbols = ["BTC-USDT-SWAP"]
        [replica]
        path = "/backup"
        keep_raw_days = 7
    "#;

    #[test]
    fn relative_paths_start_at_the_file() {
        let config = Config::parse(GOOD, Path::new("/etc/tp")).unwrap();
        assert_eq!(config.root, Path::new("/etc/tp/data"));
        assert_eq!(config.replica.unwrap().path, Path::new("/backup"));
        assert!(config.feeds[0].daily_requests);
        assert_eq!(config.feeds[0].source().websocket, "wss://ws.okx.com");
        assert_eq!(config.feeds[0].source().lines, 2);
        assert!(!config.feeds[0].source().depth);
    }

    #[test]
    fn mistakes_are_named() {
        for (from, to, message) in [
            ("symbols = [\"BTC-USDT-SWAP\"]", "symbols = []", "no symbols"),
            ("venue = \"okx\"", "venue = \"kraken\"", "kraken"),
            ("venue = \"okx\"", "venue = \"okx\"\nconnections = 3", "connections must be 1 or 2"),
            ("keep_raw_days = 7", "keep_raw_days = 0", "at least 1"),
            ("keep_raw_days = 7", "keep_days = 7", "keep_days"),
            ("[\"BTC-USDT-SWAP\"]", "[\"A\", \"A\"]", "the same one twice"),
        ] {
            let error = Config::parse(&GOOD.replace(from, to), Path::new("")).unwrap_err();
            assert!(error.contains(message), "{error}");
        }
        let same = |path: &str| GOOD.replace("/backup", path);
        for path in
            ["/etc/tp/data", "/etc/tp/data/", "/etc/tp/data/copy", "/etc/tp/x/../data", "../tp/data/a"]
        {
            let error = Config::parse(&same(path), Path::new("/etc/tp")).unwrap_err();
            assert!(error.contains("same directory as root, or inside it"), "{path}: {error}");
        }
        for path in ["/etc/tp/database", "/etc/tp", "/backup"] {
            assert!(Config::parse(&same(path), Path::new("/etc/tp")).is_ok(), "{path}");
        }
        let twice = GOOD.replace("[replica]", "[[feeds]]\nvenue = \"okx\"\nsymbols = [\"X\"]\n[replica]");
        assert!(Config::parse(&twice, Path::new("")).unwrap_err().contains("listed twice"));
    }
}
