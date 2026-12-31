//! `tp sql`: prints DuckDB views over the stored days.

use std::fmt::Write;
use std::path::{Path, PathBuf};
use tp_schema::{UtcDay, Venue};
use tp_store::{Catalog, Dataset, FileEntry, SourceDay};

/// Columns that all trade views share. DuckDB takes `venue` from the directory names.
const TRADE_COLUMNS: &str = "venue, make_timestamp_ns(ts_recv) AS ts_recv, make_timestamp_ns(ts_event) AS ts_event, \
     symbol, first_trade_id, trade_id, price / 1e9 AS price, qty / 1e8 AS qty, aggressor";

const QUOTE_COLUMNS: &str = "venue, make_timestamp_ns(ts_recv) AS ts_recv, make_timestamp_ns(ts_event) AS ts_event, \
     symbol, update_id, bid_price / 1e9 AS bid_price, bid_qty / 1e8 AS bid_qty, \
     ask_price / 1e9 AS ask_price, ask_qty / 1e8 AS ask_qty";

const MARK_COLUMNS: &str = "venue, make_timestamp_ns(ts_recv) AS ts_recv, make_timestamp_ns(ts_event) AS ts_event, \
     symbol, stream, mark_price / 1e9 AS mark_price, index_price / 1e9 AS index_price, \
     funding_rate / 1e18 AS funding_rate, make_timestamp_ns(funding_time) AS funding_time";

const FUNDING_COLUMNS: &str = "venue, make_timestamp_ns(funding_time) AS funding_time, \
     make_timestamp_ns(ts_recv) AS known_at, symbol, source, rate / 1e18 AS rate, mark_price / 1e9 AS mark_price";
const DEPTH_COLUMNS: &str = "venue, make_timestamp_ns(ts_recv) AS ts_recv, make_timestamp_ns(ts_event) AS ts_event, \
     symbol, update_id, side, price / 1e9 AS price, qty / 1e8 AS qty, flags, arrival_index";

const BAR_COLUMNS: &str = "venue, make_timestamp_ns(ts_open) AS ts_open, symbol, source, \
     open / 1e9 AS open, high / 1e9 AS high, low / 1e9 AS low, close / 1e9 AS close, volume / 1e8 AS volume";

const INSTRUMENT_COLUMNS: &str = "venue, make_timestamp_ns(ts_recv) AS known_at, symbol, status, \
     tick / 1e9 AS tick, lot / 1e8 AS lot, min_notional / 1e9 AS min_notional, \
     contract_size / 1e8 AS contract_size";

const SUPPLY_COLUMNS: &str = "make_timestamp_ns(ts_event) AS ts_event, make_timestamp_ns(ts_recv) AS known_at, \
     token, event, amount / 1e6 AS amount, account, block_number, log_index, tx_hash";

/// What the manifests say about a stablecoin at the end of a day.
const SUPPLY_DAY_COLUMNS: &str = "day, item AS token, (facts->>'added')::DECIMAL(20, 6) AS issued, \
     (facts->>'removed')::DECIMAL(20, 6) AS redeemed, (facts->>'supply_after')::DECIMAL(20, 6) AS supply, \
     (facts->>'issuer_holds')::DECIMAL(20, 6) AS issuer_holds, \"check\"->>'result' AS \"check\"";

const SUPPLY_DAY_TYPES: &str = "{day: 'DATE', item: 'VARCHAR', facts: 'JSON', \"check\": 'JSON'}";

const FX_COLUMNS: &str = "make_timestamp_ns(ts_day)::DATE AS day, make_timestamp_ns(ts_recv) AS known_at, \
     base, currency, rate / 1e9 AS rate";

const GAP_COLUMNS: &str = "stream.venue AS venue, stream.channel AS channel, stream.symbol AS symbol, \
     make_timestamp_ns(\"from\") AS gap_from, make_timestamp_ns(\"to\") AS gap_to, missing";

const GAP_TYPES: &str = "{stream: 'STRUCT(venue VARCHAR, channel VARCHAR, symbol VARCHAR)', \
     \"from\": 'BIGINT', \"to\": 'BIGINT', missing: 'BIGINT'}";

pub fn run(root: &Path) -> Result<bool, String> {
    let store = std::path::absolute(root.join("store")).map_err(|e| e.to_string())?;
    let mut files: Vec<FileEntry> = Vec::new();
    let catalog = Catalog::new(&store);
    let days = |dataset, venue| catalog.days(dataset, venue).map_err(|e| e.to_string());
    for dataset in Dataset::ALL {
        for venue in Venue::ALL {
            for day in days(dataset, venue)? {
                files.extend(files_of(&catalog, dataset, venue, day)?);
            }
        }
    }
    let requested = SourceDay::all(&store).map_err(|e| e.to_string())?;
    let days =
        requested.iter().filter(|day| day.table == "token_supply").map(|day| day.path(&store)).collect();
    files.extend(requested.into_iter().filter_map(|day| day.file));
    if files.is_empty() {
        return Err(format!("no data in {}", root.display()));
    }
    say!("{}", views(&store, &files, days));
    Ok(true)
}

fn files_of(
    catalog: &Catalog,
    dataset: Dataset,
    venue: Venue,
    day: UtcDay,
) -> Result<Vec<FileEntry>, String> {
    let manifest = catalog.manifest(dataset, venue, day).map_err(|e| e.to_string())?;
    Ok(manifest.map(|m| m.files).unwrap_or_default())
}

/// A view for each table that has files. `supply_days` are the manifests of stablecoins.
fn views(store: &Path, files: &[FileEntry], supply_days: Vec<PathBuf>) -> String {
    let quoted = |paths: Vec<PathBuf>| {
        let paths =
            paths.iter().map(|path| format!("  '{}'", path.display().to_string().replace('\'', "''")));
        paths.collect::<Vec<_>>().join(",\n")
    };
    let list = |table: &str| {
        let of_table = files.iter().filter(|f| f.table == table && f.rows > 0);
        quoted(of_table.map(|f| store.join(&f.path)).collect())
    };
    let parquet = |columns: &str, table: &str| {
        let list = list(table);
        (!list.is_empty())
            .then(|| format!("SELECT {columns}\nFROM read_parquet([\n{list}\n], hive_partitioning = true, union_by_name = true)"))
    };
    let trades = parquet(&format!("{TRADE_COLUMNS}, false AS backfilled"), "trades");
    let backfill = parquet(&format!("{TRADE_COLUMNS}, true AS backfilled"), "trades_backfill");
    let trades: Vec<String> = trades.into_iter().chain(backfill).collect();
    let gaps = list("gaps");
    let gaps = (!gaps.is_empty()).then(|| {
        format!(
            "SELECT {GAP_COLUMNS}\nFROM read_json([\n{gaps}\n], format = 'newline_delimited', columns = {GAP_TYPES})"
        )
    });

    let mut text = String::from("-- Made by `tp sql`. Make it again when there are new days.\n");
    let mut view = |name: &str, body: Option<String>| {
        if let Some(body) = body {
            let _ = write!(text, "\nCREATE OR REPLACE VIEW {name} AS\n{body};\n");
        }
    };
    view("trades", (!trades.is_empty()).then(|| trades.join("\nUNION ALL\n")));
    view("quotes", parquet(QUOTE_COLUMNS, "quotes"));
    view("marks", parquet(MARK_COLUMNS, "marks"));
    view("funding", parquet(FUNDING_COLUMNS, "funding"));
    view("depth", parquet(DEPTH_COLUMNS, "depth"));
    view("bars_1m", parquet(BAR_COLUMNS, "bars_1m"));
    view("instruments", parquet(INSTRUMENT_COLUMNS, "instruments"));
    view("token_supply", parquet(SUPPLY_COLUMNS, "token_supply"));
    let supply_days = quoted(supply_days);
    view(
        "token_supply_days",
        (!supply_days.is_empty())
            .then(|| format!("SELECT {SUPPLY_DAY_COLUMNS}\nFROM read_json([\n{supply_days}\n], columns = {SUPPLY_DAY_TYPES})")),
    );
    view("fx_rates", parquet(FX_COLUMNS, "fx_rates"));
    view("gaps", gaps);
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(table: &str, path: &str, rows: u64) -> FileEntry {
        FileEntry {
            table: table.into(),
            symbol: None,
            path: path.into(),
            rows,
            bytes: 1,
            sha256: String::new(),
            first_ts: None,
            last_ts: None,
        }
    }

    #[test]
    fn views_list_the_files_of_the_manifests_and_tables_without_files_have_none() {
        let files = [
            file("trades", "a/it's.parquet", 5),
            file("trades_backfill", "b.parquet", 2),
            file("instruments", "c.parquet", 1),
            file("funding", "d.parquet", 1),
            file("gaps", "none.jsonl", 0),
        ];
        let text = views(Path::new("/data/store"), &files, Vec::new());
        assert!(text.contains("'/data/store/a/it''s.parquet'"), "{text}");
        assert!(text.contains("UNION ALL") && text.contains("true AS backfilled"), "{text}");
        assert!(text.contains("VIEW instruments") && text.contains("AS known_at"), "{text}");
        assert!(text.contains("VIEW funding") && text.contains("AS known_at"), "{text}");
        assert!(
            !text.contains("VIEW marks") && !text.contains("VIEW quotes") && !text.contains("VIEW gaps"),
            "{text}"
        );
        assert!(!text.contains("VIEW depth") && !text.contains("VIEW token_supply"), "{text}");
        let text = views(Path::new("/data/store"), &[file("depth", "d.parquet", 3)], Vec::new());
        assert!(text.contains("VIEW depth") && text.contains("arrival_index"), "{text}");
        let files = [file("token_supply", "s.parquet", 2), file("fx_rates", "f.parquet", 2)];
        let text = views(Path::new("/data/store"), &files, vec!["/data/store/usdt.json".into()]);
        assert!(text.contains("amount / 1e6") && text.contains("rate / 1e9"), "{text}");
        assert!(
            text.contains("VIEW token_supply_days") && text.contains("'/data/store/usdt.json'"),
            "{text}"
        );
    }
}
