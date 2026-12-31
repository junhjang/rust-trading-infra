# Latency

English | [한국어](ko/latency.md)

Where the time goes between market data, an order and the answer to it, how to see it, and how to use it in a backtest.

## What is measured

`tp_runtime::Node` notes the time at each point that market data, orders and answers pass. `tp paper` writes these times to `latency.jsonl`, and [`tp latency`](cli.md#tp-latency) shows how long each part took.

```mermaid
%%{init: {"sequence": {"width": 110, "actorMargin": 40, "diagramMarginX": 4, "mirrorActors": false}}}%%
sequenceDiagram
    participant X as Exchange
    participant R as Receiver
    participant C as Core
    X->>R: market data (feed)
    R->>C: record (wait)
    Note over C: strategy, order engine<br/>and journal (core)
    C->>X: request (order)
    X->>C: answer (ack)
    X->>C: fill (fill)
```

| Delay | From | To | Clocks |
|---|---|---|---|
| `feed` | The exchange sent or made the market data, by the time in the message | This machine received it | Both |
| `wait` | Received | The core took the record from its queue. Decoding and normalizing are included. Answers and fills [go first](order-engine.md#under-a-burst-of-market-data): after at most 32 of them in a row, one waiting record gets through | This machine |
| `core` | The core took the input that led to a request | The request was handed to the gateway. The strategy, the checks of the order engine and the journal are included | This machine |
| `order` | Handed to the gateway | The exchange handled the request | Both |
| `ack` | The exchange handled the request | The core took the answer | Both |
| `round trip` | Handed to the gateway | The core took the answer | This machine |
| `fill` | The exchange filled an order | The core took the news of it | Both |

`cancel order`, `cancel ack` and `cancel round trip` are the same for cancels. The first message that shows what became of a request counts as its answer: the response, or a report or a fill from the stream if that is faster.

## Reading the table

```sh
tp paper --seconds 60 --out paper-60s
tp latency --out paper-60s
```

An example with synthetic market data and a simulated exchange, on a Linux server. The first table is the time this program takes. The second one is the simulation, which assumes a cloud server close to the exchange.

```text
okx, paper trading

This program:
delay  from               to                     n      p50      p99   p99.9      max
wait   received           taken by the core  2,202  11.7 us  60.2 us  563 us  1.13 ms
core   taken by the core  request sent         157  31.0 us   118 us       -   176 us

Network and simulated exchange, which is set to answer after 1 ms:
delay              from                     to                           n      p50      p99    p99.9      max
feed trades        exchange                 received                 1,614  1.58 ms  2.50 ms  7.57 ms  7.57 ms
feed quotes        exchange                 received                   581  1.52 ms  2.49 ms        -  2.49 ms
feed marks         exchange                 received                     6  1.74 ms        -        -  2.33 ms
feed funding       exchange                 received                     1   947 us        -        -   947 us
order              request sent             handled by the exchange    128  9.76 us  17.0 us        -  17.9 us
cancel order       request sent             handled by the exchange     28  10.2 us        -        -  16.1 us
ack                handled by the exchange  answer taken               128  1.09 ms  1.09 ms        -  1.21 ms
cancel ack         handled by the exchange  answer taken                28  1.08 ms        -        -  1.08 ms
round trip         request sent             answer taken               128  1.09 ms  1.11 ms        -  1.22 ms
cancel round trip  request sent             answer taken                29  1.09 ms        -        -  1.09 ms
fill               filled at the exchange   fill taken                 100  1.09 ms  1.13 ms        -  1.24 ms
Requests whose answer has no exchange time: 1
The medians for `tp backtest`: latency_ms = { order = 1, ack = 2 }
```

- `n` is the number of values. The p99 needs 100 of them and the p99.9 needs 1,000, because with fewer they are simply the maximum.
- Market data is counted in a histogram for each minute, and the histograms are added up. A p99 of the whole run made from the p99 of each minute would be wrong.
- From 1 µs on, the buckets of the histogram are about 1% to 2% wide. Everything below is one bucket. A quantile is the upper end of its bucket, but never more than the largest value. The maximum is exact.
- The example buys a little every 0.4 seconds, so the core sleeps in between. `core` starts when it is awake again, but the same work then takes tens to hundreds of microseconds, because the caches are cold and the CPU may be slow. Under constant load, a message becomes an order in [a few microseconds](order-engine.md#how-fast-it-is).
- `wait` includes the time to wake the core for market data. No row shows how late a timer wakes it. On macOS, that can be some milliseconds. [`--spin-ms`](cli.md#tp-paper) can keep the core awake.
- The exchange of `tp paper` handles a request at once and answers after 1 ms, plus the time until the operating system wakes its thread. With `--live`, `feed` and `wait` are those of the real market data.

## Two clocks

`feed`, `order`, `ack` and `fill` compare the clock of the exchange with the one of this machine. If this machine is 2 ms ahead, `feed`, `ack` and `fill` are 2 ms too long, and `order` is 2 ms too short. `wait`, `core` and `round trip` use one clock and do not have this error, and `order` + `ack` is always the round trip.

If the difference of the clocks is larger than the delay, the value is negative. Such values are not part of the quantiles. They are counted, and a line under the table says how many there were. The rest is then the slower part, so `order` can look longer than it is: go by `round trip`, which the difference of the clocks does not change. Keep the clock of the machine in sync, for example with chrony.

## What is not known

A time that the exchange does not give is not made up, and half of a round trip is not taken for one way. The request then has no `order` and no `ack`, and a line under the table says why:

| Line | Meaning |
|---|---|
| `whose answer has no exchange time` | The exchange refused the request, or its answer has no time |
| `known only from a query, because the answer was lost` | The engine [asked for the order](order-engine.md#a-response-is-lost). Such an answer has the time of the query. The round trip counts until then, because that is how long the strategy did not know |
| `without an answer` | Nothing came until the end of the run, or in the first minute or two after the order ended. There is no round trip either |

## Comparing two runs

```sh
tp latency --out after --against before --slow-ratio 2
```

Compares the p99 of each delay with an earlier run, for example from before a change of the code. A delay is `slower` if its p99 is at least `--slow-ratio` times as long, and the exit code is then 1, so a script can stop there. Delays with fewer than 100 values in one of the runs are not compared, and only named at the end.

```text
Compared with before:
okx
delay        p99 before  p99 now  change
feed trades     2.50 ms  2.50 ms  x 1.00
feed quotes     2.50 ms  2.49 ms  x 1.00
wait            74.2 us  60.2 us  x 0.81
core             138 us   118 us  x 0.85
order           17.9 us  17.0 us  x 0.95
ack             1.17 ms  1.09 ms  x 0.93
round trip      1.19 ms  1.11 ms  x 0.93
Not compared, with fewer than 100 values: feed marks, feed funding, cancel order, cancel ack, cancel round trip, fill
```

Here both runs were of the same code, and differences of this size are always there. Compare runs from the same machine under the same load, and do several short runs of both versions in turn. They say more than one long run of each.

## In a backtest

The last line of `tp latency` has the medians, rounded up to milliseconds, in the form that the [configuration file](backtesting.md#comparing-settings) of `tp backtest` takes:

```toml
latency_ms = { order = 1, ack = 2 }   # or one number for both
```

`order` is how long a request takes to the exchange. `ack` is how long an answer or a fill takes back. With several values that are longer than the median, such as the p99, you see how much a strategy depends on speed. The delay of market data is not set: it is part of the recording.

## In your own program

```rust
use tp_runtime::LatencyLog;

node.measure_to(LatencyLog::open(Path::new("run/latency.jsonl"))?);
```

`tp latency --out run` then reads the file. For the way to the exchange, the gateway passes on the time in the answer of the exchange: `VenueEvent::Placed { id, ts_event }`. Reports and fills have one already. See [Adding an exchange](live.md#orders).

The lines are written by a thread of its own, so the core does not wait for the disk, and a crash can lose those of the last second. The measurement makes an order about a microsecond longer. Every line is one request, one fill, or one minute of market data, see [Delays](data-format.md#delays).

## Market data that is collected

`tp run` measures the delay of every trade that it stores, from the time of the trade to its arrival. [`tp status`](cli.md#tp-status) and `tp dashboard` show the median and the p99 of each day. For single symbols or hours, use [SQL](cli.md#tp-sql): every row has both times.
