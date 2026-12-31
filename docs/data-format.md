# Data format

English | [한국어](ko/data-format.md)

The files written by `tp run`, `tp collect`, `tp fetch`, `tp demo` and `tp paper`: where they are, what their columns mean, and how to read them with other tools.

## Layout

```text
<out>/
  journal/                                  raw data, as received
    okx_ws/date=2026-01-05/                 messages of connection a
      0000_000000.journal.zst
      SEALED.json                           appears when collection of that day has ended
    okx_ws.b/date=2026-01-05/               messages of connection b, which receives the same streams
    okx_refill/date=2026-01-05/             responses to requests for missed trades, made while collecting
    okx_backfill/, okx_bars/, okx_instruments/, okx_funding/    responses to the requests of the daily work
    ethereum/USDC/2026-01-05/date=2026-01-06/    answers about 2026-01-05, received on the day after, from tp fetch
  store/                                    normalized data
    normalized/
      trades/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<first 12 of sha256>.parquet
      trades_backfill/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<first 12 of sha256>.parquet
      quotes/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<first 12 of sha256>.parquet
      bars_1m/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<first 12 of sha256>.parquet
      instruments/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<first 12 of sha256>.parquet
      marks/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<first 12 of sha256>.parquet
      funding/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<first 12 of sha256>.parquet
      depth/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<first 12 of sha256>.parquet    only with depth = true
      token_supply/source=ethereum/date=2026-01-05/USDC-<first 12 of sha256>.parquet    only from tp fetch
      fx_rates/source=ecb/date=2026-01-05/EUR-<first 12 of sha256>.parquet              only from tp fetch
    gaps/venue=okx/date=2026-01-05-<first 12 of sha256>.jsonl
    state/venue=okx/date=2026-01-05-<first 12 of sha256>.json    where the next day continues
    status/venue=okx/date=2026-01-05.json                        results of the daily checks, and the delay of trades
    manifest/
      market/venue=okx/date=2026-01-05.json    trades, quotes, marks, depth, gaps, state
      backfill/venue=okx/date=2026-01-05.json  trades_backfill
      bars/venue=okx/date=2026-01-05.json      bars_1m
      reference/venue=okx/date=2026-01-05.json instruments
      funding/venue=okx/date=2026-01-05.json   funding
      sources/token_supply/source=ethereum/USDC/date=2026-01-05.json    token_supply, and the result of its check
  live.json, alerts.jsonl, failures.jsonl   only from tp run
  sources/alerts.jsonl, sources/failures.jsonl    only from tp fetch
  collecting                                only while tp collect receives, so that nothing else writes here
```

OKX sends trades and quotes over the same connection. Binance does not, so there is `binance_usdm_market_ws/` for trades and mark prices, and `binance_usdm_public_ws/` for quotes, each also with `.b/`. The order book has journals of its own: `okx_depth_ws/` and `binance_usdm_depth_ws/`.

A finished day is made of the raw data alone:

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 18, "rankSpacing": 32}}}%%
flowchart TD
    J[(Raw messages of<br/>both connections)] -->|first copy<br/>of each row| Q[quotes,<br/>marks, depth]
    J -->|first copy<br/>of each row| T[trades]
    J -->|what is<br/>missing| G[gaps]
    G --> B[trades_backfill]
    R[(Responses:<br/>missed trades)] --> B
    K[(Responses:<br/>settled rates)] --> F[funding]
    J --> F
    T --> M[bars_1m]
    B --> M
    O[(Responses:<br/>official bars)] --> M
    G --> S[status]
    M --> S
```

Code: [`close_day.rs`](../crates/store/src/close_day.rs) (`trades`, `quotes`, `marks`, `depth`, `gaps`), [`daily.rs`](../crates/ops/src/daily.rs) and [`funding.rs`](../crates/ops/src/funding.rs) (the rest).

`trades_backfill`, `bars_1m`, `instruments`, `funding` and `status/` are written by the daily work of `tp run` and `tp demo`, not by `tp collect`. `tp close` writes `trades_backfill`, too.

Days are in UTC, by receive time: a trade that arrives just after midnight is stored on the day it arrived, but counts in the bar of the minute in which it happened. When a day is rebuilt, files whose content changed get a new name and the manifest points to them. Always take the list of files from the manifest, not from the directory.

## Units

| Kind | Stored as | Example |
|---|---|---|
| Time | Nanoseconds in UTC, Int64 | `1767571200000000000` = 2026-01-05 00:00:00 UTC |
| Price | Integer in units of 10⁻⁹, Int64 | `97250500000000` = 97,250.5 |
| Quantity | Integer in units of 10⁻⁸, Int64 | `150000000` = 1.5 |
| Funding rate | Integer in units of 10⁻¹⁸, Int64 | `10000000000000` = 0.00001 = 0.001 % |
| Amount of a stablecoin | Integer in units of 10⁻⁶, Int64, as in its contract | `2500000000` = 2,500 |

Quantities are always in coins. OKX sends the number of contracts, which is multiplied by the contract size that OKX reports for the symbol. Messages that arrive before the size of a new symbol is known are kept as raw data and counted as unparsed. A quantity above about 92 billion coins does not fit, and its message is counted as unparsed. If more than that is traded in one minute, the minute has no own bar. A response with such an official bar cannot be read, so the minutes in it are not compared.

Divide before you multiply. The product of two integer columns, such as `price * qty`, is too large for Int64, and pandas and Polars return a wrong number without an error.

`ts_recv` is when the collector received the message, and `ts_event` is the event time sent by the exchange. If the exchange sends no time, `ts_event` is null.

## Tables

Rows of `trades`, `quotes` and `marks` are sorted by `ts_recv`, then `arrival_index`. `arrival_index` counts the records received from that exchange on that day and orders records received at the same time.

### trades

| Column | Type | Description |
|---|---|---|
| `ts_recv` | Int64 | Receive time |
| `ts_event` | Int64, nullable | Trade time at the exchange |
| `symbol` | Utf8 | Symbol as written by the exchange |
| `first_trade_id` | Int64 | Trade ID of the first trade in the row. The same as `trade_id` unless the row combines several trades |
| `trade_id` | Int64 | Trade ID of the exchange. For OKX, the last one in the row. A trade that only the slower connection received can come after higher IDs |
| `price` | Int64 | Price |
| `qty` | Int64 | Quantity |
| `aggressor` | Utf8 | `buy` or `sell` (taker side) |
| `flags` | Int32 | 1 for the first row after an interruption. If trades were skipped while a connection was up, a later row can have it. The [gap records](#gap-records) are what counts |
| `arrival_index` | Int64 | Arrival order |

Both exchanges combine the trades of one order at one price into one row. Binance gives the row an ID of its own, so `first_trade_id` equals `trade_id`. OKX gives it the last trade ID in it and says how many trades it combines, so `first_trade_id` is `trade_id` minus that number plus 1. Sorted by ID, each `first_trade_id` is the previous `trade_id` plus 1, unless trades are missing. This holds for `trades` and `trades_backfill` together, so the files alone show whether any are missing. With the views of [`tp sql`](cli.md#tp-sql), this counts them per day:

```sql
SELECT venue, symbol, day, sum(trade_id - first_trade_id + 1) AS trades,
  coalesce(sum(first_trade_id - before - 1), 0) AS missing
FROM (
  SELECT *, ts_event::DATE AS day,
    lag(trade_id) OVER (PARTITION BY venue, symbol, ts_event::DATE ORDER BY trade_id) AS before
  FROM trades
)
GROUP BY ALL ORDER BY ALL;
```

It does not see IDs that are missing between the last row of one day and the first row of the next.

### trades_backfill

Trades listed in the [gap records](#gap-records) that were [requested by ID](collecting.md#both-connections-drop). They are kept apart from `trades`, because they did not come over the stream: a strategy could not have seen them in time. A trade is stored on the day on which the gap that missed it ended.

The columns are those of `trades` without `flags` and `arrival_index`. `ts_recv` is when the response arrived. Rows are sorted by `trade_id`. Every row is one trade, so `first_trade_id` equals `trade_id`. OKX lists every trade here, so one missed row of `trades` can become several rows. Missed trades are counted by ID.

### quotes

One row whenever the best quote changes.

| Column | Type | Description |
|---|---|---|
| `ts_recv` | Int64 | Receive time |
| `ts_event` | Int64, nullable | Time of the quote at the exchange |
| `symbol` | Utf8 | Symbol |
| `update_id` | Int64 | Update ID of the exchange |
| `bid_price`, `bid_qty` | Int64 | Best bid and its quantity |
| `ask_price`, `ask_qty` | Int64 | Best ask and its quantity |
| `flags` | Int32 | 1 for the first row after a gap |
| `arrival_index` | Int64 | Arrival order |

### marks

Mark price, index price and funding rate of perpetual contracts. Dated futures and spot symbols have none. One row for every message, so the columns that a message does not carry are null.

| Column | Type | Description |
|---|---|---|
| `ts_recv` | Int64 | Receive time |
| `ts_event` | Int64, nullable | Time of the message at the exchange |
| `symbol` | Utf8 | Symbol |
| `stream` | Utf8 | `marks` or `funding`, the stream of the message |
| `mark_price` | Int64, nullable | Mark price |
| `index_price` | Int64, nullable | Index price. Only Binance sends it |
| `funding_rate` | Int64, nullable | Funding rate that will be charged at `funding_time` |
| `funding_time` | Int64, nullable | When it will be charged |
| `flags` | Int32 | 1 for the first row after a gap |
| `arrival_index` | Int64 | Arrival order |

Binance sends one message a second with all four values. OKX sends the mark price when it changes, about every 0.2 seconds, or else every 10 seconds, and the funding rate, with the time of the next funding, every minute, as two messages. The rate is not final until its time, because the exchange changes it. The one that it settles is usually the last one received before `funding_time`, but not always: [the comparison](collecting.md#funding-rates) then says `differs`. The rate for 00:00 UTC arrives, and is stored, on the day before.

### funding

The rates that were charged at each funding time of a day, beside the last one that was streamed before it. Written by the daily work. Sorted by `funding_time`, then `source`.

| Column | Type | Description |
|---|---|---|
| `funding_time` | Int64 | When the rate was charged. Times are rounded to the nearest minute, because those of Binance can be some milliseconds off |
| `ts_recv` | Int64 | When the whole row was known. For `stream`, the later one of the messages that brought its rate and its mark price. For `official`, the response of the exchange |
| `symbol` | Utf8 | Symbol |
| `source` | Utf8 | `official` (from the exchange's history of rates) or `stream` (the last rate received before `funding_time`) |
| `rate` | Int64 | Funding rate |
| `mark_price` | Int64, nullable | Mark price at that time. Binance sends it in the history, and for `stream` it is the last one received |

OKX sends no `official` row for a time that it has not settled yet. A time without a `stream` row means that no rate was received for it.

### depth

One row for each level that an order book message changes.

| Column | Type | Description |
|---|---|---|
| `ts_recv` | Int64 | Receive time |
| `ts_event` | Int64, nullable | Time of the message at the exchange |
| `symbol` | Utf8 | Symbol |
| `update_id` | Int64 | Number of the message at the exchange (`u` on Binance, `seqId` on OKX). OKX can start over, with a message that connects the old number to the new one. Should one of the two connections not deliver that message, the book can be wrong without a gap record, also on later days, until both connections break or both miss a change, and a new whole book is taken |
| `side` | Utf8 | `bid` or `ask` |
| `price` | Int64 | Price, in units of 1e-9 |
| `qty` | Int64 | Quantity in coins, in units of 1e-8. 0 removes the level |
| `flags` | Int32 | Bit 0 (1): first row after a gap. Bit 1 (2): the message holds the whole book |
| `arrival_index` | Int64 | Arrival order. The rows of one message have the same value |

Rows are sorted by `ts_recv`, then `arrival_index`. A change without levels has no row. If a message says that the whole book is empty, it is one row with `price` and `qty` 0. To read the book at a time, apply the rows in order. A message with flag 2 replaces the book: clear it first and then apply the rows, which are all of its levels. The book is not known inside a [gap](#gap-records) of the `depth` stream, strictly between `from` and `to`; the message at `from` was the last one, and the message at `to` is a whole book. `tp book` and `BookReader` in `tp-store` do this.

### bars_1m

Sorted by `ts_open`, then `source`. Own and official bars of the same minute are in the same file, so filter by `source` before adding up volumes.

| Column | Type | Description |
|---|---|---|
| `ts_open` | Int64 | Start of the bar |
| `ts_recv` | Int64 | When the bar became known |
| `symbol` | Utf8 | Symbol |
| `source` | Utf8 | `own` (built from `trades` and `trades_backfill`) or `official` (from the exchange) |
| `open`, `high`, `low`, `close` | Int64 | Prices |
| `volume` | Int64 | Volume |

Minutes without trades have no bar.

### instruments

The exchange's rules for each symbol, requested once a day and stored on the day they were received. A day without a row has the rules of the last row before it. `Catalog::instrument` in Rust finds them.

| Column | Type | Description |
|---|---|---|
| `ts_recv` | Int64 | Receive time |
| `symbol` | Utf8 | Symbol |
| `status` | Utf8 | Whether it can be traded, in the words of the exchange, such as `TRADING` or `live` |
| `tick` | Int64 | Prices are multiples of this |
| `lot` | Int64 | Quantities are multiples of this. In coins, also for OKX |
| `min_notional` | Int64, nullable | Minimum value of an order, in the unit of prices. Null for OKX, which does not name one |
| `contract_size` | Int64, nullable | Coins in one contract, in the unit of quantities. Null if the exchange counts coins |

### token_supply

One row for each event that changed the total supply of a stablecoin, from [`tp fetch`](sources.md#stablecoin-supply). Rows are sorted by `block_number`, then `log_index`. Unlike the tables above, a day has the events that happened on it, not those received on it.

| Column | Type | Description |
|---|---|---|
| `ts_event` | Int64 | Time of the block |
| `ts_recv` | Int64 | When the answer with this event arrived. This is after the day has ended, so a backtest that uses `ts_event` as the time looks into the future |
| `token` | Utf8 | `USDT` or `USDC` |
| `event` | Utf8 | Name of the event in the contract, such as `Mint` |
| `amount` | Int64 | Change of the total supply. Negative if tokens disappeared |
| `account` | Utf8, nullable | The address that received the tokens or gave them up. Null if the event does not name one |
| `block_number` | Int64 | Block |
| `log_index` | Int64 | Position of the event in the block |
| `tx_hash` | Utf8 | Transaction |

### fx_rates

The [euro reference rates](sources.md#exchange-rates) of the European Central Bank, one row for each currency and working day.

| Column | Type | Description |
|---|---|---|
| `ts_day` | Int64 | Start of the day for which the rate was published |
| `ts_recv` | Int64 | When the answer arrived |
| `base` | Utf8 | `EUR` |
| `currency` | Utf8 | The other currency |
| `rate` | Int64 | Price of one euro in that currency, in the unit of prices |

The columns of all tables are defined in [`table_forms.txt`](../crates/schema/tests/golden/table_forms.txt), and the metadata of every Parquet file contains a hash of its schema.

## Manifest

| Field | Content |
|---|---|
| `schema_version` | Version of the table schema that the day was stored with, see [Updating](collecting.md#updating) |
| `dataset`, `venue`, `day` | Dataset (`market`, `backfill`, `bars`, `reference` or `funding`), exchange, day |
| `revision` | How often the content has changed. Rebuilding with the same result keeps it |
| `inputs` | `endpoint`, `day`, `name`, `size` and `sha256` of each raw file the day was built from, and of the state left by the last day before it |
| `files` | `table`, `symbol`, `path`, `rows`, `bytes`, `sha256`, `first_ts` and `last_ts` of each file. The last two are the `ts_recv` of its first and last row, in `trades_backfill` the `ts_event` and in `bars_1m` the `ts_open`. For gap records they are the earliest start and the latest end |
| `counts` | For `market`: `frames` (messages of both connections), `records` (rows), `replayed` (rows that the exchange sent again on the same connection), `duplicates` (rows that the other connection had already delivered), `unparsed` (messages that could not be read, counted on each connection), `torn_tail_bytes` (bytes cut off by a crash). Four more are there only if they are not 0: `damaged_bytes` (bytes that could not be read for another reason), `changed_files` (raw files that differed from their seal when the day was closed), `book_breaks` (times when a change of the order book was missing on both connections) and `stale_snapshots` (whole books that were not used because they were older than the changes that were seen). A message can have several rows. One that is only about the connection, such as the answer to a subscription, has none |
| `changes` | Files that changed when the day was rebuilt |

The manifests in `sources/`, from `tp fetch`, are for one item of one source. They have `table`, `source` and `item` instead of `dataset` and `venue`, and one `file`, which is null if the day has no rows. `check` has the `result` (`passed`, `failed` or `not_possible`) and its `detail`, and `facts` has the numbers it is based on, such as the total supply before and after the day, and for USDT how much of it the issuer holds (`issuer_holds`). `first_ts` and `last_ts` of the file are the first column with a time, in its first and last row.

## Gap records

A JSON Lines file with one gap per line. A gap record has two uses: it lists the trade IDs to request again (`first_missing`, `missing`), and it tells a backtest the time for which there was no valid quote (`from`, `to`). [`tp incidents`](cli.md#tp-incidents) shows what caused the gaps of a day.

A quote with one side of the book empty, which OKX sends, is not stored. From it until the next quote there is no valid quote, and that time is a gap, the same on one or two connections. For `depth` a gap is time without a right book: it begins with the receive time of the last stored message, and ends with the whole book that makes it right again. A message that cannot be read for any other reason is counted as unparsed and is no gap: the quote before it stays valid. Binance does not document an empty side in `bookTicker`, so nothing is done for it.

| Field | Content |
|---|---|
| `stream` | Exchange, channel (`trades`, `quotes`, `marks`, `funding` or `depth`), symbol |
| `from`, `to` | Start and end of the gap in nanoseconds |
| `missing` | Number of missing messages. Null if it cannot be counted, as for quotes, or if the IDs of the trades started over. 0 if the stream broke but nothing was lost |
| `first_missing` | ID of the first missing trade. The others follow it one by one. Null if nothing is missing or it is not known |

A gap holds what neither connection had delivered when it was found. A connection that was down can still bring some of these trades when it is back, and a slow one just after midnight. They are dropped, because `tp run` requests missing trades by ID. Without these requests, as in `tp collect`, they are only in the raw messages. The records do not change when trades are recovered.

`from` is when the last message before the gap was received and `to` when the first one after it was received. A gap that starts before the day or goes on after it is cut at midnight.

## Order journal

`tp paper` writes one JSON Lines file per account (`paper-out/orders.jsonl`), and backtests keep the same lines in memory. Each line is one state change of an order, identified by `kind`.

| `kind` | Fields | Meaning |
|---|---|---|
| `intent` | `ts`, `strategy`, `order`, `expires_at` | About to send the order |
| `confirmed` | `ts`, `id` | The order is known to be at the exchange |
| `cancel_wanted` | `ts`, `id` | Cancel requested |
| `filled` | `ts`, `fill`, `outside` | A fill. `outside` is true if this engine did not place the order |
| `closed` | `ts`, `id`, `status`, `reason` | The order has ended |
| `refused` | `ts`, `strategy`, `id`, `why` | Refused by the engine |
| `reconciled` | `ts`, `as_of` | State matches the exchange up to `as_of` |
| `adopted` | `ts`, `symbol`, `qty` | The operator assigned a difference to the position outside the strategies |
| `halted` | `ts`, `on` | Trading halted or resumed |
| `funded` | `ts`, `funding` | A funding payment of the exchange. `funding` has `venue`, `symbol`, `ts_event`, `rate` (units of 10⁻¹⁸), `mark_price`, `per_coin` (what a long position pays for each coin, negative if it receives) and `position` (of the whole account). Journals from before this line existed load as they are |

Order IDs are 16-digit hex strings, and times are integers in nanoseconds. `price` and `qty` are integers in the units above, so `"price":45253000000000` is 45,253. Money amounts such as `fee` are decimal strings. `reason` is null if the exchange gave none. Reading the file from the start restores the state of all orders. Only one process may write a file at a time. A line is written to the file before the request that follows it is sent, and a thread flushes it to disk about 0.1 seconds later. After a crash of the process the file has every line. After a power failure the lines since the last flush can be missing, see [the machine fails](order-engine.md#the-machine-fails).

## Delays

`tp paper` writes `latency.jsonl`, one JSON object per line. [Latency](latency.md) explains what they are for. All times are integers in nanoseconds.

| `kind` | Fields | Meaning |
|---|---|---|
| `request` | `venue`, `id`, `request`, `cause`, `ts_taken`, `ts_sent`, `sends`, `ts_venue`, `ts_answered`, `answer`, `is_from_lookup` | One order (`place`) or one cancel (`cancel`), written when its answer came |
| `fill` | `venue`, `id`, `ts_event`, `ts_taken` | One fill: the time of the exchange, and when the core took it |
| `feed` | `venue`, `channel`, `minute`, `feed`, `wait` | The market data of one minute: how long it took from the exchange to this machine, and from there to the core. Both have a histogram (`times`), and count the values that were `negative` or `missing` a time |

| Field of `request` | Meaning |
|---|---|
| `cause` | The market data on which the strategy decided: `stream`, `ts_event` (exchange) and `ts_recv` (this machine). Null if a timer, news of an order or the operator led to the request |
| `ts_taken` | When the core took the input that led to the request |
| `ts_sent` | When the request was handed to the gateway, for the first time if it was sent again |
| `sends` | How often it was sent. Orders are sent once, and cancels again if there is no answer |
| `ts_venue` | When the exchange handled it, by its own clock. Null if [not known](latency.md#what-is-not-known) |
| `ts_answered` | When the core took the answer. Null if none came |
| `answer` | `done`, `refused`, or `not_placed` if the request expired on its way. Null if none came |
| `is_from_lookup` | The answer was lost, and the engine queried the order |

In a histogram, `counts` has pairs of a bucket and the number of values in it, without the empty ones. Bucket 0 is below `floor_ns`. From there on, each doubling has `per_octave` buckets of the same width.

## Reading with other tools

Any Parquet tool can read the files. The amount traded on one day, with three of them:

```python
import json, duckdb, pandas as pd, polars as pl

root = "demo-out/store/"
manifest = json.load(open(root + "manifest/market/venue=okx/date=2026-01-05.json"))
paths = [root + f["path"] for f in manifest["files"] if f["table"] == "trades"]

# pandas. Without dtype_backend, a column with nulls becomes float64, which cannot hold nanoseconds exactly
trades = pd.concat(pd.read_parquet(p, dtype_backend="pyarrow") for p in paths)
print((trades["price"] / 1e9 * trades["qty"] / 1e8).sum())

# Polars
print(pl.scan_parquet(paths).select((pl.col("price") / 1e9 * pl.col("qty") / 1e8).sum()).collect())

# DuckDB
print(duckdb.sql(f"select sum(price / 1e9 * qty / 1e8) from read_parquet({paths})"))
```

To query many days with SQL, let [`tp sql`](cli.md#tp-sql) make the views.

For times, use `pd.to_datetime(trades["ts_recv"])`, `pl.from_epoch("ts_recv", time_unit="ns")` or `make_timestamp_ns(ts_recv)` in DuckDB.
