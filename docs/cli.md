# Commands

English | [한국어](ko/cli.md)

Options, output and exit codes of the `tp` command. See [Installation](installation.md) to install it. The `--live` options, `tp run` and `tp fetch` need a build with `--features tls`.

| Command | What it does |
|---|---|
| [`tp demo`](#tp-demo) | Runs everything from collection to backtest on simulated exchanges and verifies the results |
| [`tp run`, `tp check`](#tp-run) | Collects continuously and finishes each day once it is over |
| [`tp collect`](#tp-collect) | Receives public market data for a while and stores it |
| [`tp fetch`](#tp-fetch) | Requests data that no exchange streams: stablecoin supply and exchange rates |
| [`tp backtest`](#tp-backtest) | Runs a strategy with several settings on stored days |
| [`tp paper`](#tp-paper) | Paper trading |
| [`tp burst`](#tp-burst) | Load test: sends orders while market data floods the core |
| [`tp rerun`](#tp-rerun) | Feeds the recorded inputs of paper trading to a new core and compares the orders |
| [`tp latency`](#tp-latency) | Shows where the time went in a run of `tp paper` |
| [`tp status`](#tp-status) | Shows for each stored day whether its data is complete |
| [`tp dashboard`](#tp-dashboard) | Shows the same in the browser |
| [`tp close`](#tp-close) | Rebuilds one day from the stored raw messages |
| [`tp incidents`](#tp-incidents) | Shows what interrupted the collection of one day |
| [`tp verify`](#tp-verify) | Checks the sha256 of stored files |
| [`tp book`](#tp-book) | Shows the order book of one symbol at one time |
| [`tp sql`](#tp-sql) | Prints DuckDB views over the stored days |

The exit code is 0 on success, 1 if a check fails, and 2 for invalid options or I/O errors. `tp <command> --help` lists the options.

## tp demo

```sh
tp demo [--out demo-out] [--seed 7]
```

| Option | Default | Description |
|---|---|---|
| `--out` | `demo-out` | Output directory |
| `--seed` | `7` | Seed of the synthetic market data and faults |

Collects market data for 2026-01-05 from two simulated exchanges (Binance USDⓈ-M and OKX), stores it, backtests example strategies on it and verifies the results. The stablecoin supply and exchange rates of that day come from a simulated node and central bank. Everything is simulated in one process, also the crashes of the collector and the order engine. Prints `[ OK ]` or `[FAIL]` for each check. The exit code is 1 if any check fails.

| Output | Content |
|---|---|
| `demo-out/journal/` | Raw messages as received |
| `demo-out/store/` | Parquet files, gap records, manifests ([Data format](data-format.md)) |
| `demo-out/replica/` | Copy of the files that the manifests list, as `tp run` makes it on another disk |
| `demo-out/report.json` | Results of the checks |
| `demo-out/replay.txt` | One-minute summary of both exchanges, merged by time |
| `demo-out/books/` | Journals and Parquet files of the order book check: two hours of one symbol per exchange, in a store of their own |

The demo starts collecting one hour before that day and stops two minutes after it, so three days are stored.

## tp run

```sh
tp run [--config tp.toml]
tp check [--config tp.toml]
```

`tp run` collects until it is stopped, and stores, checks and copies each day once it is over. `tp check` reads the same configuration file and shows what `tp run` would do, without connecting to an exchange. If alerts [are sent](collecting.md#alerts-on-a-phone), it sends a test. See [Collecting around the clock](collecting.md).

## tp collect

```sh
tp collect --live [--venue binance_usdm] [--symbol BTCUSDT,ETHUSDT] [--depth] [--seconds 60] [--out live-out]
```

| Option | Default | Description |
|---|---|---|
| `--live` | | Required. Connects to a real exchange |
| `--venue` | `binance_usdm` | `binance_usdm` or `okx` |
| `--symbol` | `BTCUSDT` or `BTC-USDT-SWAP` | Symbols as written by the exchange, separated by commas. The default depends on the exchange |
| `--depth` | | Also receives the [order book](collecting.md#the-order-book) |
| `--seconds` | `60` | How long to collect. Ctrl-C ends it earlier |
| `--out` | `live-out` | Output directory. Continues an earlier recording in it |

Receives trades and best quotes over the public WebSocket of the exchange, and for perpetuals also the mark price and funding rate ([`marks`](data-format.md#marks)), on two connections for each stream, and builds the daily files at the end. No API key is needed. If a connection drops, it prints the reason and connects again. Trades that both connections missed are not requested, only `tp run` does that. While `tp run` or another `tp collect` collects into the same directory, it refuses to start, because it would end the day that is still being written. To collect from both exchanges at the same time, give each its own `--out`, or use `tp run`. The output has the [same layout](data-format.md#layout) as that of `tp run`.

```console
$ tp collect --live --seconds 20
Receiving binance_usdm BTCUSDT for 20 seconds. Ctrl-C ends it earlier.
  binance_usdm_market_ws wss://fstream.binance.com/market/stream
  binance_usdm_public_ws wss://fstream.binance.com/public/stream
  binance_usdm_market_ws.b wss://fstream.binance.com/market/stream
  binance_usdm_public_ws.b wss://fstream.binance.com/public/stream
```

At the end it prints the number of messages and rows, the files and the [incidents](#tp-incidents) of each day. The exit code is 1 if this run received no market data, or if one of its messages could not be read.

## tp fetch

```sh
tp fetch [--config sources.toml] [--once | --day 2026-01-05 [--rebuild]]
```

| Option | Default | Description |
|---|---|---|
| `--config` | `sources.toml` | [Configuration file](sources.md#configuration) |
| `--once` | | Stops once every day until yesterday was requested |
| `--day` | | Only this day, in UTC |
| `--rebuild` | | Builds the day again from the stored answers, without connecting to anything |

Requests the days that are not stored yet, checks them and stores them. Without an option it goes on with each new day until it is stopped. See [Data that no exchange streams](sources.md). With `--once` or `--day`, the exit code is 1 if a day could not be stored or its check failed.

## tp backtest

```sh
tp backtest [--config backtest.toml] [--out backtest-results.jsonl]
```

| Option | Default | Description |
|---|---|---|
| `--config` | `backtest.toml` | Days, instrument, fees, latency, [queue assumption](backtesting.md#queue-assumptions) and settings. `tick`, `lot` and `min_notional` are optional: without them, the rules that the store has for each day are used. The [file in the repository](../backtest.toml) uses the day made by `tp demo` |
| `--out` | `backtest-results.jsonl` | One line per finished run. Runs in it are not made again |

Runs every combination of settings on every day and prints a table. See [Comparing settings](backtesting.md#comparing-settings) for the columns. The exit code is 1 if the order engine refused orders because they break the rules of the symbol, and 2 if a day or the symbol is not in the store.

## tp paper

```sh
tp paper [--seconds 20] [--out paper-out] [--live] [--config paper.toml]
         [--spin-ms 0] [--shared-cpus 0,1 --core-cpu 2 --feed-cpus 3,4]
```

| Option | Default | Description |
|---|---|---|
| `--seconds` | `20` | How long to run, at least 8 |
| `--out` | `paper-out` | Directory for the order journal, the recorded inputs and the delays. Must not contain an earlier run, so choose another one for each run |
| `--live` | | Uses live market data from OKX's public WebSocket, on two connections |
| `--config` | | Trades the strategy in this [configuration file of `tp backtest`](strategies.md#running-it) instead of the example. Each setting needs one value, and the instrument has to be `BTC-USDT-SWAP` of `okx`. Only the strategy is taken from the file: the fees are always 0.02% (maker) and 0.05% (taker), and the exchange answers after 1 ms |
| `--spin-ms` | `0` | The core looks for new input this long before it sleeps, which avoids slow wake-ups. Helps only if it is longer than most pauses in the market data. Takes a whole CPU, and on a busy machine the slowest orders can get slower. On Linux, use it with `--core-cpu` |
| `--shared-cpus` | | Linux only. CPUs for all threads that have none of their own, separated by commas |
| `--core-cpu` | | Linux only. A CPU for the core alone. Needs `--shared-cpus` |
| `--feed-cpus` | | Linux only. A CPU for each market data thread, separated by commas. `tp paper` has two such threads. Needs `--shared-cpus` |

Runs a strategy in real time. Fills are always simulated. Market data comes over [two connections](live.md#two-connections). Without `--live`, they lead to a simulated exchange in the same process, and one of them is cut for a while. With the example, which buys in slices, the core is thrown away halfway without any cleanup, and a new one goes on from the order journal alone. A strategy from `--config` runs until the end without that. At the end the command prints whether the position and the funding match the simulated exchange, and whether the market data and the recorded inputs pass the checks below. The exit code is 1 if one of them fails.

```console
$ tp paper
Buying 0.33 BTC-USDT-SWAP in 33 slices over 20 seconds. Fills are simulated.
  Threw the core away. Bought 0.25, 130 journal lines on disk
  Started a new one from the journal and finished. Bought 0.33, 168 journal lines
Market data came over 2 connections: a was first for 200 rows, b for 582. 427 second copies were dropped.

[ OK ] Core position 0.33 = exchange position 0.33
[ OK ] Did not exceed the target of 0.33
[ OK ] No orders in an unknown state
[ OK ] Funding paid 0 = exchange 0
[ OK ] Market data went on while one of two connections was cut: 355 rows over the other one
[ OK ] No quote went back and no trade came twice: 427 second copies dropped
[ OK ] Feeding the recorded inputs to a new core gives the same journal

Where the time went: tp latency --out paper-out
```

`a` and `b` are the two connections, and [the first copy of a row](collecting.md#one-connection-drops) goes to the core. The check of quotes and trades looks at what the core was fed. The last check compares the journal like [`tp rerun`](#tp-rerun) and is stricter: the recording of each start has to be complete up to its end, and no journal line may be left unchecked. With `--live`, no connection is cut, so the check for that is left out.

The numbers of rows and journal lines depend on timing and differ from run to run.

## tp burst

```sh
tp burst [--orders 10000] [--feeds 2] [--waiting 200000] [--pause-us 20] [--out burst-out]
         [--shared-cpus 0,1 --core-cpu 2 --feed-cpus 3,4]
```

| Option | Default | Description |
|---|---|---|
| `--orders` | `10000` | How many orders to measure, after 1,000 that are not counted |
| `--feeds` | `2` | Threads that send quotes |
| `--waiting` | `200000` | How many quotes are kept waiting for the core, at most 1,000,000 |
| `--pause-us` | `20` | The mock exchange waits this many microseconds before each fill |
| `--out` | | Keeps the order journal, the recorded inputs and the delays in this directory, a few hundred megabytes with the default settings. Must not contain any of these files. Without it, they are deleted at the end |
| `--shared-cpus`, `--core-cpu`, `--feed-cpus` | | Linux only, as for [`tp paper`](#tp-paper) |

Keeps the core flooded with quotes while a mock exchange in the same process fills every order at once, and shows how long quotes and orders wait. [Under a burst of market data](order-engine.md#under-a-burst-of-market-data) explains the rows. The default takes a few seconds.

```console
$ tp burst
Flooding the core with quotes from 2 threads. About 200000 are always waiting.
A mock exchange fills every order at once, and the strategy answers each fill with the next order.

10000 orders after 1000 that were not counted, … quotes
                                         p50  p99  p99.9  max
quote  sent -> taken by the core         …    …    …      …
fill   sent -> taken by the core         …    …    …      …
order  fill sent -> request handed over  …    …    …      …

[ OK ] All … quotes reached the core once and in the order of their thread, … of them through a spill queue
[ OK ] Every order was in the journal file before its request was handed over
[ OK ] Fed the recorded inputs again: … journal lines the same

The exchange is a mock in this process: no network and no matching. Times depend on the machine.
```

The exit code is 1 if one of the three checks fails. It is 2 if the run could not be measured in full: after 10 minutes or 10,000,000 quotes, which take a few gigabytes, it stops. The times are not compared with a limit.

## tp rerun

```sh
tp rerun [--out paper-out]
```

`tp paper` records everything its core was fed: market data, responses from the exchange and the time of each. `tp rerun` feeds it to a new core and compares the order journal line by line, as far as there are recorded inputs. This shows afterwards why an order was sent, and whether a changed strategy would have sent it too. For the run shown under [`tp paper`](#tp-paper):

```console
$ tp rerun
1000 inputs, 2 starts, 168 journal lines the same
```

If a line differs, the command prints the line of the journal, what came out this time and the number of the input that led to it, and exits with 1.

If the process died, the last inputs can be missing in the recording. The command then prints how many journal lines it could not check, and still exits with 0 if there is no difference in the part that it compared. So 0 does not mean that the whole journal was checked. Look for that line.

## tp latency

```sh
tp latency [--out paper-out] [--against earlier-run] [--slow-ratio 2]
```

| Option | Default | Description |
|---|---|---|
| `--out` | `paper-out` | Directory with a `latency.jsonl`, made by `tp paper` or by [your own program](latency.md#in-your-own-program) |
| `--against` | | Compares with this earlier run |
| `--slow-ratio` | `2` | How many times as long a p99 has to be to count as slower |

Shows how long market data, the core, orders and their answers took. [Latency](latency.md) explains the table. The exit code is 1 if there are no delays, or if one is slower than in the run of `--against`.

## tp status

```sh
tp status [--root demo-out]
```

Shows for each exchange and day whether the data is complete. This is the output after the demo, whose exchanges are simulated, with the delays of a cloud server close to them.

```text
exchange      day         collected            trades  recovered  lost  no quotes  bars = official    delay p50 / p99  notes
binance_usdm  2026-01-04     1h 00m    2,710 of 2,710          0     0         0s       104 of 104  2.74 ms / 3.69 ms
binance_usdm  2026-01-05    23h 59m  64,392 of 64,392         18     0        22s   2,551 of 2,551  2.54 ms / 4.75 ms
binance_usdm  2026-01-06     1m 59s          85 of 85          0     0         0s           3 of 3  2.87 ms / 3.67 ms
okx           2026-01-04     1h 00m    4,076 of 4,076          0     0         0s         98 of 98  2.74 ms / 3.69 ms
okx           2026-01-05    23h 59m  96,841 of 96,841         21     0        32s   2,339 of 2,339  2.50 ms / 4.75 ms  2 messages could not be read (kept as raw data); new message kind event:new-event
okx           2026-01-06     1m 59s        129 of 129          0     0         0s           3 of 3  2.95 ms / 4.03 ms
source         day         rows  check
ecb EUR        2026-01-05     3  ok: no rate moved more than 20% since 2026-01-02
ethereum USDC  2026-01-05   560  ok: the events add up to the change of the total supply
ethereum USDT  2026-01-05     5  ok: the events add up to the change of the total supply
```

| Column | Meaning |
|---|---|
| `collected` | How long the collector ran, from its first connection on. It counts as stopped after 45 seconds without an entry in the raw journal: the longest pause between two attempts to connect, one attempt, and a few seconds more. Time between two starts does not count |
| `trades` | How many of the trades that the exchange sent in this time are stored, by its IDs. The recovered ones are included, and so are trades that were made while the collector was interrupted. `bars = official` counts them as well |
| `recovered` | Trades that were missed and then [requested by ID](collecting.md#both-connections-drop) |
| `lost` | Trades that were missed and are not stored. `unknown` or `or more` if the exchange restarted its IDs, if a symbol had no trade after an interruption and the next day is not finished yet, or if a symbol had no trade before its first interruption or none on the first day on which it was subscribed. `trades` then has no total |
| `no quotes` | For how long the best quote was not known, for the symbol for which this took longest |
| `bars = official` | How many 1-minute bars equal those of the exchange, of all minutes that were collected and had trades. `-` if there are no official bars |
| `delay p50 / p99` | How long trades took from the exchange to this machine: half of them at most the first value, 99% at most the second. A clock that is not in sync shifts both, see [Two clocks](latency.md#two-clocks) |
| `notes` | What a person should look at, and what the numbers leave out, such as a symbol that was added in the afternoon, a stream that delivered nothing all day, damaged raw files, or a day that was closed again after these numbers were made (`tp run` makes them again) |

A day that is not over yet is `in progress` and has no numbers. If `tp run` collects into this directory, its connections follow:

```text
tp run: collecting since 2026-12-21T09:00:00.412Z
connection                  state  since      behind  last reconnect
binance_usdm market      a  up     03:00:01       0s  03:00:00 renewed before the exchange closes it
binance_usdm market      b  up     09:00:01       0s  09:00:00 renewed before the exchange closes it
binance_usdm public      a  up     03:00:01       0s  03:00:00 renewed before the exchange closes it
binance_usdm public      b  up     09:00:01       0s  09:00:00 renewed before the exchange closes it
okx                      a  up     2026-12-21     0s
okx                      b  up     2026-12-21     0s
streams with a connection: 6 of 6
missing trades being requested: 0
```

| Column | Meaning |
|---|---|
| `connection` | Exchange and connection, a or b. Binance has separate ones for trades (`market`) and quotes (`public`) |
| `state` | `up`, `DOWN`, or `?` if nothing has been known about it for 5 seconds |
| `since` | Since when it has been in this state. A date if that was not today |
| `behind` | How far it is behind the other connection |
| `last reconnect` | When and why it last had to connect again |

The exit code is 1 if

- there is no data,
- `tp run` has stopped,
- a stream has no connection, or the exchange refuses it,
- trades have been missing for more than a minute,
- an order book is not known, or
- a connection is in state `?`.

One connection that is `DOWN` is no failure while the other one is up.

The table under `source` has the days that [`tp fetch`](#tp-fetch) stored, each with the result of its check. They do not change the exit code.

## tp close

```sh
tp close --venue okx --day 2026-01-05 [--root demo-out] [--seal]
```

Rebuilds a day from its raw messages, for example after fixing a parser. If the result is the same, no file changes.

```text
okx 2026-01-05 revision 1: unchanged
154665 rows, 2 unparsed
21 recovered trades
```

The last line counts the trades that both connections had missed and that were requested then. They are in a [table of their own](data-format.md#trades_backfill). Bars and the numbers of `tp status` are made by `tp run`. If the whole store is lost, start `tp run`: it makes every day again of which there are raw messages.

If the result differs, `revision` increases and the manifest lists the changed files under `changes`. Readers keep seeing the previous result until the rebuild is complete.

If the day is still being collected (it has no seal file), has no raw messages, has lost some of them because they were deleted, or an earlier day has to be closed first, the command says so and exits with 1. The stored day stays as it is. If the collector was killed and will not come back, `--seal` closes what is there. While `tp run` or `tp collect` collects into this directory, `--seal` is refused for a day that is not over.

If raw files are damaged, the day is made from what can be read, and a line says so. If they have changed since the day was stored, the command fails, and the stored day stays as it is.

## tp incidents

```sh
tp incidents --venue binance_usdm --day 2026-01-05 [--root demo-out]
```

Shows what interrupted the collection of a day. All streams of an exchange that broke at the same time are one incident. If only one of two connections was gone, nothing is missing: this is counted in the last line and is not an incident.

```text
from       for  what                      trades missed   recovered  quotes
03:24:59  3.6s  no connection                         1   1 in 0.1s  none for 7.6s
14:20:57  7.3s  collector restarted                   4   4 in 0.1s  none for 14s
17:24:59   11s  trades skipped (BTCUSDT)             13  13 in 0.1s  complete
3 incidents. Another 59 times, one of two connections was gone while the other one was up.
```

| Column | Meaning |
|---|---|
| `from`, `for` | From the last message before to when the connection was back, or to the first trade after those that were skipped |
| `what` | What happened, see below |
| `trades missed` | Trades that were not received, by the IDs of the exchange. `unknown` or `or more` if some cannot be counted |
| `recovered` | How many of them were [requested by ID](collecting.md#both-connections-drop), and how long after the interruption the last one had arrived |
| `quotes` | For how long the best quote was not known, for the symbol for which this took longest. Quotes cannot be requested again. The time ends with the next quote, so it can be longer than the incident |

| What | Meaning |
|---|---|
| `no connection` | No connection was up, or those that were went silent, or what they received is in a damaged part of the raw files |
| `collector restarted` | The collector ended and was started again |
| `trades skipped` | A connection was up, but trades of this symbol did not arrive |
| `numbering started over` | The exchange restarted its IDs, or went on with IDs that are higher by more than a billion. Nobody knows how many trades are missing |
| `not subscribed` | The symbol was taken out of the configuration and put back later that day |
| `one side of the book was empty` | The exchange sent a quote with an empty side. There was no valid quote until the next one |

A symbol that was taken out of the configuration is an incident of its own, so that it does not hide what else happened in that time. The time before the collector was first started is not an incident. An interruption that goes on after midnight, because a connection was not back or the collector had stopped, counts on the day on which it ends. The last line of the day before says so, and the incident says since when. A stream that delivered no row all day is named in the last lines, and in the notes of `tp status`, on every such day, for example `no trades arrived for BTCUSDT.` If the day is not checked yet, the command says so and exits with 1.

## tp verify

```sh
tp verify [--root demo-out]
```

```text
85 files checked, 0 days with mismatches
```

Computes the sha256 of every file listed in the manifests and compares it with the recorded value. The exit code is 1 if a file differs or there are no files to check.

## tp dashboard

```sh
tp dashboard [--root demo-out] [--port 8080]
```

| Option | Default | Description |
|---|---|---|
| `--root` | `demo-out` | Directory made by `demo`, `run`, `collect` or `fetch` |
| `--port` | `8080` | Port on this machine |

Shows in the browser what [`tp status`](#tp-status) and [`tp incidents`](#tp-incidents) print, together with the open [alerts](collecting.md#seeing-how-it-goes).

![The page with all days](images/dashboard.png)

- Each day has a line from 00:00 to 24:00 UTC that shows when it was collected and where it was interrupted. Hold the pointer over a red mark to see what happened, and whether the missed trades were recovered. The newest 60 are shown.
- A click on a day shows its interruptions, and where they are in the price of each symbol. The price comes from the 1-minute bars, which `tp collect` does not make:

  ![The page of one day](images/dashboard-day.png)

- The first page loads itself again every 10 seconds.

It only reads the files, so it can be started and stopped while `tp run` collects, and collecting does not depend on it. Each page is made when it is asked for, without scripts. Only this machine can open it. From another one, use for example `ssh -L 8080:127.0.0.1:8080` and open <http://127.0.0.1:8080> there.

## tp book

```sh
tp book --root demo-out/books --levels 3 okx BTC-USDT-SWAP 2026-01-05T00:30:00
```

```text
okx BTC-USDT-SWAP at 2026-01-05T00:30:00.000Z
     bid qty          bid | ask          ask qty
       1.477      42004.3 | 42004.4      0.525
       0.062      42004.2 | 42004.5      1.567
        0.59      42004.1 | 42004.6      1.211
```

| Option | Default | Description |
|---|---|---|
| `--root` | `demo-out` | Directory of `tp run`. The demo keeps its order books in `demo-out/books` |
| `--levels` | `10` | How many levels of each side |

Prints the best levels of each side of the order book at a time in UTC, such as `2026-01-05T12:00:00.250`. It is the book after everything that was received up to then. The exit code is 1 if the book is not known at that time, because it is inside a [gap](data-format.md#gap-records) or before the first whole book of the day. Needs a day that was collected with the [order book](collecting.md#the-order-book).

## tp sql

```sh
tp sql --root demo-out > views.sql
duckdb -init views.sql
```

Prints SQL for [DuckDB](https://duckdb.org) that creates one view per table over all stored days. A table without data has no view. Prices and quantities are converted to decimal numbers, and times to timestamps.

| View | Content |
|---|---|
| `trades` | `trades` and `trades_backfill`. `backfilled` tells them apart |
| `quotes` | Best quotes |
| `marks` | Mark price, index price (Binance only) and funding rate of perpetuals, one row for every message |
| `funding` | The rate charged at each funding time, `source` `official` beside the last streamed one, `stream`. `known_at` is when the row became known |
| `depth` | Levels of the order book that each message changed |
| `bars_1m` | Own and official 1-minute bars, told apart by `source` |
| `instruments` | Tick size, lot size and other rules of each symbol, from `known_at` until the next row of the symbol |
| `token_supply` | Issuance and redemption of stablecoins. `known_at` is when the row became known |
| `token_supply_days` | For each stablecoin and day: how much was issued and redeemed, the total supply at the end of the day, how much of it the [issuer holds](sources.md#stablecoin-supply) (only for USDT), and the result of the check |
| `fx_rates` | Euro reference rates for each `day`. `known_at` as above |
| `gaps` | Gap records |

```sql
SELECT symbol, sum(price * qty) AS volume, avg(epoch_ns(ts_recv) - epoch_ns(ts_event)) / 1e6 AS delay_ms
FROM trades WHERE NOT backfilled GROUP BY symbol;
```

An `ASOF JOIN` finds the rules that were known at the time of each row, here for the mean spread in ticks:

```sql
SELECT q.venue, q.symbol, avg((ask_price - bid_price) / tick) AS spread_in_ticks
FROM quotes q ASOF JOIN instruments i
  ON q.venue = i.venue AND q.symbol = i.symbol AND q.ts_recv >= i.known_at
GROUP BY q.venue, q.symbol;
```

The views list the files that the manifests name, so run `tp sql` again when there are new days.
