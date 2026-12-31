# Collecting around the clock

English | [한국어](ko/collecting.md)

`tp run` continuously receives trades, best quotes, and the mark price and funding rate of perpetuals, and the order book if you want it. It turns each UTC day into Parquet files. It is one process with one configuration file and needs no other service. This page shows how to run it, [how it keeps the data complete](#how-the-data-stays-complete), and how to see whether it does. The sample output comes from simulated exchanges.

## Configuration

```toml
# tp.toml
root = "data"              # everything goes here, relative to this file

[[feeds]]
venue = "binance_usdm"
symbols = ["BTCUSDT", "ETHUSDT"]

[[feeds]]
venue = "okx"
symbols = ["BTC-USDT-SWAP"]

[replica]                  # optional
path = "/mnt/backup/tp"
keep_raw_days = 30
```

| Key | Default | Description |
|---|---|---|
| `root` | | Directory for all data, in the layout of [Data format](data-format.md) |
| `feeds.venue` | | `binance_usdm` or `okx`. List each exchange once |
| `feeds.symbols` | | Symbols as written by the exchange |
| `feeds.connections` | `2` | Connections for each stream, 1 or 2. With 1, everything is missing while it is down |
| `feeds.daily_requests` | `true` | Request missed trades, the official 1-minute bars and settled funding rates of each finished day, and once a day the rules of the symbols. With `false`, none of these are requested |
| `feeds.depth` | `false` | Also receive the [order book](#the-order-book) of each symbol |
| `feeds.websocket`, `feeds.rest` | The exchange | Other addresses without a path, such as `wss://proxy.example.com` |
| `replica.path` | | Existing directory on another disk, outside `root`. Finished days are copied there, also those from before it was set |
| `replica.keep_raw_days` | Keep all | Raw messages older than this are deleted after the checks [below](#what-happens-to-a-finished-day) |
| `alerts.url`, `alerts.format` | `TP_ALERT_URL`, `text` | Where alerts are sent, and in which form. See [Alerts on a phone](#alerts-on-a-phone) |

## Starting and stopping

```sh
tp check --config tp.toml   # shows the connections and checks the directories, without connecting to an exchange
tp run --config tp.toml
```

```text
2026-12-23T12:52:00.932Z binance_usdm_market_ws connected
2026-12-23T12:52:00.935Z okx_ws connected
2026-12-23T12:52:02.928Z binance_usdm_public_ws connected
2026-12-23T12:52:02.930Z okx_ws.b connected
2026-12-23T12:52:04.930Z binance_usdm_market_ws.b connected
2026-12-23T12:52:08.684Z binance_usdm 2026-12-22 finished: collected 23h 59m, trades 100,618 of 100,618, recovered 11, lost 0, no quotes 11s, bars = official 2,880 of 2,880
```

Ctrl-C or SIGTERM stops it once everything received is on disk. Run the same command again to continue. Start only one `tp run` for each `root`. While it runs, `tp collect` does not write into that directory, and `tp close --seal` does not end the day that is still being written. Keep the clock of the machine in sync, because all receive times come from it.

To keep it running, use the service manager of your system, for example systemd:

```ini
[Service]
ExecStart=/usr/local/bin/tp run --config /etc/tp/tp.toml
Restart=always
RestartSec=5
```

## How the data stays complete

### Inside `tp run`

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 30, "rankSpacing": 30}}}%%
flowchart TD
    X[Exchange] --> A[Connection a]
    X --> B[Connection b]
    A -->|queue| WA[Writer a]
    B -->|queue| WB[Writer b]
    WA --> J[(Raw messages)]
    WB --> J
    WA --> W[Watcher]
    WB --> W
    W -->|missed trades| R[Requests]
    J --> D[Daily work]
    R -->|answers| K[(Responses)]
    K <-->|answers| D
    D --> P[(Parquet)]
```

Each box below the exchange is a thread of its own, and each exchange has its own set. `Requests` and `Daily work` send requests to the exchange: for missed trades during the day, and for official bars, settled funding rates and symbol rules in the [daily work](#what-happens-to-a-finished-day). A disk that is slow for a moment does not hold up receiving, because the messages wait in a queue. Only when the queue is full, after 65,536 messages, does the connection wait.

The watcher compares what the two connections have delivered. It has a connection replaced that falls behind, and trades requested that both have missed. It never holds up the writers: if it is too slow, entries are left out for it, and they are still in the raw messages.

Code: [`collect.rs`](../crates/cli/src/collect.rs) (connections), [`journal_thread.rs`](../crates/collector/src/journal_thread.rs) (writers), [`daemon.rs`](../crates/cli/src/daemon.rs) (the rest).

### One connection drops

Every stream is received on two connections, a and b. Each writes what it receives to a [raw journal](data-format.md#layout) of its own. The first copy of a row is stored, and the second one is dropped. So nothing is missing while one connection is down.

```mermaid
%%{init: {"sequence": {"width": 90, "actorMargin": 24, "diagramMarginX": 4}}}%%
sequenceDiagram
    participant X as Exchange
    participant A as a
    participant B as b
    participant D as Stored day
    X->>A: trade 101
    A->>D: stored
    X->>B: trade 101
    B--xD: copy, dropped
    X--xA: drops
    X->>B: trade 102
    B->>D: stored
    A->>X: is back
    X->>A: trade 103
    A->>D: stored
    X->>B: trade 103
    B--xD: copy, dropped
```

Code: [`normalizer.rs`](../crates/normalize/src/normalizer.rs) (first copy), [`session.rs`](../crates/collector/src/session.rs) (reconnect).

[Paper trading](live.md#two-connections) uses the same rule, but passes the first copy on to the strategy right away.

The two are kept from being down at the same time:

- Binance closes a connection after 24 hours. Each one is renewed every 12 hours before that: a at 3:00 and 15:00 UTC, b at 9:00 and 21:00, and only while the other one is up.
- OKX announces 60 seconds ahead that it will close a connection. Then a is renewed at once and b 20 seconds later, but only while the other one is up. A connection that is younger than 60 seconds first waits until it has lasted that long, and b waits its 20 seconds after that.
- A connection that drops is made again within half a second. After each failure the pause can be twice as long, up to 30 seconds.

### Something is wrong

| What happens | How it is noticed | What `tp run` does |
|---|---|---|
| One connection is open but silent, or one of its streams is | The other one delivered something 5 seconds ago that this one still has not | Replaces it |
| Both are silent, or there is only one | Nothing arrives for 10 seconds, not even the answer to a ping sent after 5 | Replaces it |
| A connection answers pings but has brought no data | After 600 seconds on a and 620 on b, so that they do not close together | Replaces it |
| Neither connection of a stream is up | After 5 seconds | Raises an [alert](#seeing-how-it-goes) |
| The exchange refuses a stream, for example of a misspelled symbol | It answers the subscription with an error | Raises an alert and goes on with the others |
| Neither connection received some trades | The next trade has a higher ID than expected | Requests them |

A quiet market does not cost a connection, because only what the other one has delivered is expected.

Each connection goes through these states:

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Connecting
    Connecting --> Open: connected and<br/>subscribed
    Connecting --> Waiting: failed
    Open --> Waiting: dropped, silent<br/>or behind
    Waiting --> Connecting: after a pause of<br/>up to 30 s
    Open --> Connecting: renewed
```

The connections do not depend on REST requests. If those fail, everything is still received. One thing is then missing: OKX counts [contracts](data-format.md#units), and the size of a contract has to be requested when a symbol is collected for the first time. Until the answer arrives, the messages of this symbol are kept as raw data only, and the day says how many could not be read.

### Both connections drop

Binance and OKX number the trades of a symbol one by one. The first trade after an interruption therefore shows which ones were missed, and they are requested by ID at once.

```mermaid
%%{init: {"sequence": {"width": 90, "actorMargin": 24, "diagramMarginX": 4}}}%%
sequenceDiagram
    participant X as Exchange
    participant A as a
    participant B as b
    participant R as tp run
    X--xA: drops
    X--xB: drops
    Note over X: trades 105 to 107
    A->>X: is back
    X->>A: trade 108
    A->>R: 108, but 105 is next
    R->>X: request 105 to 107
    X->>R: 105, 106, 107
```

Code: [`live.rs`](../crates/ops/src/live.rs) (missed trades), [`refill.rs`](../crates/ops/src/refill.rs) (requests).

- If the exchange does not have them yet, they are requested again after 1, 2, 4, 8 and 16 seconds. What is missing then raises an alert and is requested once more when the day is over.
- After a restart, the first trades are compared with the last ones in the journal, so what was traded in between is requested too. In a test with BTCUSDT and ETHUSDT of Binance and BTC-USDT-SWAP of OKX, `tp run` was ended with `kill -9` twice and started again after 5 and 60 seconds. It had missed more than 10,000 trades. All of them were recovered, and no trade ID was missing.
- Binance has the trades of the last 48 hours, OKX those of the last 3 months. After an interruption that began earlier, the missing trades are requested when `tp run` is back, but not again when the day is over. The older ones may be lost.
- Recovered trades are stored in [a table of their own](data-format.md#trades_backfill), because they did not come over the stream.
- All requests together stay within the rate limits that the exchanges document.

### What it cannot prevent

- **Quotes cannot be requested again.** The time without quotes is recorded, and a [backtest](backtesting.md#assumptions) fills nothing from the quote before it. Nobody can count the quotes that are missing.
- **A stream that stops on both connections looks like a quiet symbol.** If the exchange sends no more quotes of one symbol while the connections stay up, there is no gap record. If none arrive for a whole day, there is an alert.
- **A connection that loses single messages is not noticed.** The other one has them, so nothing is missing. But if it breaks at such a moment, those messages are lost, and the missing trades are requested.
- **It runs on one machine, with one internet connection, in one process.** While one of these is down, nothing is received. An outage of the exchange can take both connections, too.
- **A restart stops both connections**, also one for an update. That costs the quotes of a few seconds. If the process crashes, up to about 2 seconds before that are not on disk yet, and if the power fails, it can be more.
- **It cannot report its own crash.** Let your monitoring run `tp status --root data`, which [exits with 1](cli.md#tp-status) if `tp run` has stopped.

### How much disk it needs

Raw messages are the largest part, and by default all of them are kept. Quotes make up most of it, so it depends on how often the best quote changes. Estimated from 90 minutes of live market data on two connections:

| Stream | Raw messages | Parquet |
|---|---|---|
| BTCUSDT on Binance | about 90 MB per hour | about 23 MB per hour |
| BTC-USDT-SWAP on OKX | about 15 MB per hour | about 3 MB per hour |

To limit the raw messages, set [`keep_raw_days`](#configuration).

### How fast it is

```sh
cargo run --release -p tp-cli --example throughput
```

The example makes synthetic days of raw Binance messages and measures each step as a process of its own. In a day every symbol has about five quotes and more than one trade per second.

One core stores hundreds of thousands of raw messages per second, and reads millions of stored records per second. A backtest of the moving average example goes through millions of records per second, too. Making a day of some tens of symbols takes a few hundred MB of memory. This depends on the machine, so measure it on yours.

- **One pass.** A day is made by reading its raw messages once and in order. The Parquet files are about half the size of the compressed messages. `tp run` receives every message on two connections, so it has twice as much to read.
- **A day does not have to fit into memory.** A table is written in row groups of 65,536 rows, and the rows of an unfinished one are held compressed. Every symbol has such rows, however long the day is. The buffers of the Parquet writer come on top and fill up over the day.
- **A backtest reads only its symbols.** Every symbol has a file of its own, so other symbols in the store do not slow it down. With several settings or days, `tp backtest` uses all cores.

To try another load, pass the number of symbols and of hours, such as `-- 100 24`.

## The order book

With `depth = true`, the order book of each symbol is received as well: Binance `<symbol>@depth@100ms`, OKX `books`. Both send only what has changed, about every 100 ms. The changes are stored in the [`depth` table](data-format.md#depth), and [`tp book`](cli.md#tp-book) or `tp_store::BookReader` puts the book together as it was at any time of a finished day. The order book has two connections of its own per exchange, so its volume does not delay trades and quotes. It can be switched on or off with any restart, and the days of the trades and quotes stay complete. Backtests do not use it.

The book is right only if no change is missing. Every message names the last change of the message before it (`pu` on Binance, `prevSeqId` on OKX), so a missing one shows at once.

```mermaid
stateDiagram-v2
    state "Waiting for the whole book<br/>(changes are kept)" as wait
    state "Book is right" as right
    state "One connection<br/>is replaced" as again
    [*] --> wait: connected
    wait --> right: whole book<br/>arrives
    right --> right: next change
    right --> wait: both missed<br/>a change
    wait --> again: still no book<br/>after 5 s
    again --> wait: connected
```

- **One connection misses a change.** The other one brings it, and the book goes on. Copies are dropped.
- **Both miss it.** From the last stored change until the next whole book, there is a [gap](data-format.md#gap-records), and inside a gap `tp book` shows nothing.
- **Where the whole book comes from.** OKX sends it when a connection subscribes. For Binance it is requested from `/fapi/v1/depth` 2 seconds after each new connection, and the changes that have arrived meanwhile are added to it. So replacing one connection repairs the book. That happens after 5 seconds without a book, at most every 30 seconds, with an alert. With `connections = 1` there is one exception: if the process is so busy that this check misses messages, it does not replace the only connection just to see the book again, so a missing change goes unnoticed by it until the next connection. The daily files still record the gap.
- **Midnight.** Each day starts with the whole book, so one day can be read without the day before. If the collector is not running at midnight, the book is there once it runs again.

It is not every order of the exchange. OKX sends the best 400 levels of each side. The whole book of Binance has the best 1,000, and a level further out is known only once it changes. Missing changes are found by their numbers. Whether the best bid is below the best ask is not checked.

The order book needs about as much disk as trades and quotes together, or more: for BTC on either exchange, expect 1 – 2 GB of raw messages and about 0.5 GB of Parquet a day. This is estimated from a short sample, and a busy market can need more.

## What happens to a finished day

Shortly after midnight UTC, `tp run` does this for each exchange:

1. The raw messages become Parquet files and [gap records](data-format.md#gap-records).
2. Trades that are still missing are requested once more.
3. The rates that the exchange charged at each funding time are requested and compared with the streamed ones, see [Funding rates](#funding-rates).
4. Message formats and row counts are compared with the last 7 days.
5. The official 1-minute bars are requested and compared with bars built from the received and recovered trades.
6. The files are copied to the replica. If its disk is replaced by an empty one, all finished days are copied again.
7. Raw messages older than `keep_raw_days` are deleted, if the day passed step 4, the files of the copy with the market data of that day match, no raw file was damaged and the raw files are still the ones the day was built from. Days that are kept because of the copy or the raw files are written to `failures.jsonl`. A file named `HOLD` in the directory of a day keeps it. Each connection has such a directory. Once a part of the raw messages is deleted, the stored day no longer changes.

If a step fails, the work is done again a minute later, and then after pauses that double, up to an hour. A restart tries it at once. Days that ended while the process was down are made up for. The later days are worked on even if one fails, with one exception: if step 1 fails, for example because the disk cannot be read, the later days fail as well until it succeeds, because each day goes on from the state of the one before.

A damaged raw file costs only what is in it. If it cannot be read to its end, for example after a power failure, or if it changed between the end of the day and step 1, the day is made from what is there. What the other connection has is not missing, and the rest is a gap. The notes of `tp status` say how many bytes could not be read, and how many files had changed. If a raw file changes later, the stored day stays as it is.

If a file in `store/manifest/` cannot be read, the days after it fail, too. If there is a replica, its `manifest/` has the same file for every revision of the day: `date=<day>.r1.json`, `.r2.json` and so on. Copy the one with the highest number back as `date=<day>.json`. Only without a replica, delete the file and run `tp close` for its day, which builds the day again from the raw messages.

If the exchange refuses a request for trades or bars, or its response cannot be read, the day is finished without it, and the notes of `tp status` say so. HTTP 403, 408, 418 and 429 are not refusals: the work is done again later. After a 403, 418 or 429, no requests are made until the time that the exchange names, or until its next window.

A day on which nothing was collected does not appear in the store. Recovered trades of that day are stored with the day on which collecting went on.

### Updating

Stop `tp run`, install the new version and start it again. What the exchange sent in between is requested as after any [stop](#starting-and-stopping).

If a new version stores a table with other columns, it cannot read the days that the old one stored. `tp run` builds each of them again from its raw messages, which takes as long as finishing the day did, and copies the new files to the replica. A day whose raw messages have been deleted keeps its old files, which `tp backtest` then refuses. pandas or DuckDB can still read them.

## Funding rates

For every perpetual (OKX `-SWAP`, Binance symbols without `_`) the collector also receives the mark price and the funding rate: on Binance the stream `markPrice@1s`, which has both and the index price, and on OKX `mark-price` and `funding-rate`. OKX has an index price, too, but it is not collected, so `index_price` is only filled on Binance. Spot symbols and dated futures have no such streams. They are stored in [`marks`](data-format.md#marks).

The rate for a funding time is known earlier, and the exchange changes it until then. After midnight, `tp run` requests the history of settled rates of the day (Binance `fundingRate`, 24 of the 2,400 weight of a minute for each symbol; OKX `funding-rate-history`, the `realizedRate`) and stores them next to the last streamed rate before each time, in [`funding`](data-format.md#funding). The rate for 00:00 comes from the day before, because it arrived then. For each settled time the result is one of:

| Result | Meaning | Reported |
|---|---|---|
| `match` | The last rate streamed before the time is the settled one | |
| `differs` | Both exist and they are not the same | In the notes of `tp status`, with the largest difference, not alerted: the exchange can change the rate in the last second, and the stream shows what a strategy saw |
| `explained_by_gap` | No rate, or not the settled one, was streamed, and a gap of the stream covers the time, or nothing was collected then | |
| `unexplained` | No rate was streamed, and nothing says why | Alerted |
| `unknown` | A rate was streamed for a time that was over when collection ended, and the exchange has no settled rate for it | Alerted |

Only symbols with a stream of rates are compared, and only on a day on which a response was received. If the daily work runs without requests, or the exchange refuses them, the day has no results, and the notes say what was refused. A quiet stream that sends nothing all day is reported like a quiet stream of trades. If a symbol has 1 hour or 4 hour funding, each of its times is compared. The mark price changes with the market, so its row count differs from day to day more than that of other tables.

## Rules of the symbols

At its first start on a day, and shortly after midnight UTC, `tp run` requests the current rules of the configured symbols: status, tick size, lot size, minimum order value and contract size. They are stored with the time they were received ([`instruments`](data-format.md#instruments)), so that a [backtest](backtesting.md#comparing-settings) of a past day uses the rules of that day. If a rule differs from the last known one, a line says so:

```text
2026-12-23T00:00:14.182Z binance_usdm BTCUSDT: tick 0.1 -> 0.01
```

If the exchange refuses the request for a symbol, the rules of the others are stored. If it refused with an HTTP error, as Binance does, the request is made again every minute. OKX refuses with an ordinary response, for example because it does not list the symbol yet. That is the answer for the day, and the next request follows after midnight UTC.

## Seeing how it goes

[`tp status --root data`](cli.md#tp-status) shows whether each finished day is complete, and below that every connection of the running process. [`tp dashboard --root data`](cli.md#tp-dashboard) shows the same in the browser, with the open alerts. [`tp incidents`](cli.md#tp-incidents) shows what interrupted a day.

`tp run` prints what happens and writes problems to two files in `root`:

| File | Content |
|---|---|
| `alerts.jsonl` | One line when a problem starts and one when it ends. They can also be [sent to a phone](#alerts-on-a-phone) |
| `failures.jsonl` | Every failure that is tried again, such as a dropped connection or a rate-limited request. Repeats are combined into one line with a count every 5 minutes |

It goes on if nobody reads what it prints, as in a terminal after Ctrl-S. If more than 1,000 lines wait, it leaves some out and says later how many. The files are complete.

```json
{"ts":1798030382654208000,"key":"okx_ws streams","state":"raised","text":"no connection since 2026-12-23T12:52:56.854Z: cannot connect: IO error: Connection reset by peer (os error 54)"}
```

| `key` of an alert | Problem |
|---|---|
| `okx_ws streams` | Neither connection for these streams has been up for 5 seconds |
| `okx_ws.b connection` | This one connection has been down for more than a minute |
| `okx_ws subscription` | The exchange refuses some of these streams. `tp status` names them |
| `okx BTC-USDT-SWAP book` | The order book of this symbol has not been known for 5 seconds, although there is a connection |
| `okx 2026-12-23 missing trades` | Trades of this day were requested without success. Ends if they arrive when the day is finished |
| `okx 2026-12-23` | The finished day has a note that a person should look at |
| `okx_ws 2026-12-23 seal` | The file that marks this day as finished cannot be read. Ends once the day is sealed again: at the next start or after midnight UTC |
| `okx daily work`, `okx instruments` | The work on finished days, or the request for the rules of the symbols, fails |

If a connection or an exchange is taken out of the configuration, its alerts end at the next start. Those about a day stay.

### Alerts on a phone

With `[alerts]` in the configuration, each line of `alerts.jsonl` is also sent to an address, as the body of a POST request:

```toml
[alerts]
url = "https://ntfy.example.com/my-topic"   # or TP_ALERT_URL in the environment
format = "text"                             # or "json"
```

| Format | Body | For example |
|---|---|---|
| `text` | `2026-12-23T12:53:02.654Z ALERT okx_ws streams: no connection since …` | Push services for phones such as ntfy |
| `json` | `{"text": "2026-12-23T12:53:02.654Z ALERT …"}` | Chats with incoming webhooks, such as Slack |

`tp check` sends a test message. Use the variable if the address has a key in it. No message of `tp` contains the address.

Sending has a thread of its own, so an address that does not answer does not hold up the collector. An alert that could not be sent is sent again after 1, 2, 4 seconds and so on, at most 5 minutes apart, until it arrives. The next ones wait behind it, up to 100. The time in front is when the problem started. If the machine or its internet connection is down, nothing can be sent: to be told about that too, let a service outside check that the machine answers.

## Checking a day against the file of Binance

Binance [publishes](https://github.com/binance/binance-public-data) all aggregate trades of a day in a file on the next day. They have the same IDs as those of the stream, so you can compare them one by one:

```sh
curl -O https://data.binance.vision/data/futures/um/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-01-05.zip
unzip -p BTCUSDT-aggTrades-2026-01-05.zip > trades.csv
tp sql --root data > views.sql
duckdb -init views.sql
```

```sql
WITH file AS (
  SELECT id::BIGINT AS trade_id, price::DOUBLE AS price, qty::DOUBLE AS qty, ms::BIGINT AS ms,
    if(lower(buyer_is_maker) = 'true', 'sell', 'buy') AS aggressor
  FROM read_csv('trades.csv', header = false, all_varchar = true,
    names = ['id', 'price', 'qty', 'first_id', 'last_id', 'ms', 'buyer_is_maker'])
  WHERE regexp_full_match(id, '\d+')  -- leaves out a line with names, if there is one
), stored AS (
  SELECT * FROM trades
  WHERE venue = 'binance_usdm' AND symbol = 'BTCUSDT' AND ts_event::DATE = '2026-01-05'
)
SELECT count(file.trade_id) AS in_file, count(stored.trade_id) AS stored,
  count(*) FILTER (stored.trade_id IS NULL) AS only_in_file,
  count(*) FILTER (file.trade_id IS NULL) AS only_stored,
  count(*) FILTER (file.price <> stored.price OR file.qty <> stored.qty
    OR file.aggressor <> stored.aggressor OR file.ms <> epoch_ms(stored.ts_event::TIMESTAMP)) AS different
FROM file FULL JOIN stored ON file.trade_id = stored.trade_id;
```

The last three numbers are 0 if the day is complete. Compare a day once the next one is finished as well: trades that arrive after midnight are stored there. If collecting did not go on all day, the trades before the first start and after the last stop are only in the file.

## Adding an exchange

This is about market data. For orders, see [Paper trading and exchanges](live.md#orders).

1. Add the exchange to `tp_schema::Venue` and to `Venue::ALL`. The compiler then names the other places that need to know it.
2. Implement `tp_normalize::VenueCodec` and return it from `codec_for`.
3. In [`collect.rs`](../crates/cli/src/collect.rs), add the addresses, the connections and the documented rate limit of the exchange to `Source`. If it closes connections after some time, set when to renew them.

| `VenueCodec` | What it does |
|---|---|
| `subscribe`, `subscription` | Creates the subscribe messages, and reads the answers to them |
| `decode_ws` | Turns one message into records, each with its `Position` in the stream |
| `kind` | Names the kind of a message. A new kind, or new fields in a known one, is reported. The check reads a sample: frames of the raw journal spread evenly over the day, up to 400,000 messages and 1,000 of each kind, so that a rare change can be missed. The same raw data give the same result |
| `bar_requests`, `bar_range`, `decode_bars` | Requests and reads the official 1-minute bars, and says which symbol and time a request covers |
| `instrument_requests`, `decode_instruments` | Requests and reads the current rules of the symbols |
| `is_perpetual`, `mark_channels`, `rate_channel` | Which symbols have a mark price and a funding rate, which streams these come from, and which of them has the rate |
| `funding_requests`, `funding_range`, `decode_funding` | Only for perpetuals. Requests and reads the settled funding rates of a day, and says which symbol and time a request covers |
| `kind_table` | Which table a kind of message ends up in, so that a kind seen on the first day of a table is not reported as new |
| `trade_requests`, `decode_trades`, `trade_history_ns` | Requests and reads past trades by ID, and says how old they may be |
| `book_requests`, `decode_book` | Only if the exchange does not send the whole order book over the connection. Requests and reads it |
| `counts_contracts`, `contract_requests`, `decode_contracts` | Only if the exchange counts contracts. Requests the number of coins in one contract |
| `heartbeat` | Only if the exchange expects text such as `ping` instead of WebSocket ping frames |
| `closing_soon` | Only if the exchange announces that it will close the connection |

`Position` tells what the numbers of a stream mean. It decides how the second copy of a row is recognized and what is known about missed rows:

| Numbers of the stream | `Position` | Second copy | Missed on both connections |
|---|---|---|---|
| Go up one by one, as the trade IDs of Binance and OKX do | `Contiguous` | Dropped by its number | Counted, and requested by ID |
| Only go up, as in the quotes of both | `Increasing` | Dropped by its number | Not counted. Only the time without a connection is known |
| Each message names the last number of the one before, as in the order books of both | `After` | Dropped by its number | Not counted. The book is not known until the next whole one |
| Trade IDs that skip numbers or come in no order, or no IDs | None yet | | |

`Increasing` drops a lower number that arrives late. For quotes that is right, because a newer one is stored already. A trade that only the slower connection received would be lost without a trace. For trades whose IDs go up but skip numbers, use it only with `connections = 1`.

To collect other trades on two connections, add a variant to `Position` and a rule to `Normalizer`: remember the IDs that one connection has delivered and the other one has not, drop the second copy of each, and forget them when a connection drops. Without IDs, compare time, price, quantity and side. Missed trades cannot be counted then, so `tp status` could only show the time without a connection.
