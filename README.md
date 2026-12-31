# rust-trading-infra

English | [한국어](README.ko.md)

[![CI](https://github.com/junhjang/rust-trading-infra/actions/workflows/ci.yml/badge.svg)](https://github.com/junhjang/rust-trading-infra/actions/workflows/ci.yml)

A market data collector and an order engine in Rust, for Binance USDⓈ-M and OKX. It is one binary and needs no database. It never places real orders: fills are simulated.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 24, "rankSpacing": 18}}}%%
flowchart LR
    X[Exchange]
    subgraph trade [Trading]
        N[Receive<br/>and decode] ==> ST[Strategy]
        ST ==>|orders| E[Order<br/>engine]
        E -->|fills| ST
        E <==> S[Simulated<br/>exchange]
    end
    subgraph record [Recording: a process of its own]
        A[Connection<br/>a] --> J[(Raw<br/>messages)]
        B[Connection<br/>b] --> J
        J -->|first<br/>copy| P[(Parquet<br/>per day)]
    end
    X ==>|live| N
    X --> A
    X --> B
    P -.->|backtest| trade
```

**Market data** ([how it works](docs/collecting.md))

- Every stream is received over two redundant connections and deduplicated: the first copy is stored. A missed quote cannot be requested again, so when one connection breaks, the other keeps receiving.
- A silent connection is found within seconds, because the other one is ahead of it, and is replaced. Connections are renewed before the exchange closes them.
- Binance and OKX number their trades without holes. If both connections miss some, the next trade shows it, and they are backfilled by ID right away. Quotes cannot be requested again, so the time without them is stored, and a backtest does not use the old quote during it.
- The order book can be collected too (`depth = true`). It is put together from its changes, checked for missing ones, and can be read as it was [at any time of a day](docs/collecting.md#the-order-book). Backtests do not use it.
- Mark price and funding rate of perpetuals are collected. The rates that were streamed are compared with the ones that the exchange settled.
- When a UTC day is over, its Parquet files are built from the raw messages and compared with the 1-minute bars of the exchange. Building them again gives the same bytes.

**Data that no exchange streams** ([how it works](docs/sources.md))

- USDT and USDC that are issued and redeemed on Ethereum are read from the event logs of their contracts. The events of a day have to add up to the change of the total supply, which the contract keeps itself, so an event that the node leaves out is noticed. How much USDT the issuer still holds unsold is stored too.
- The euro reference rates of the European Central Bank are stored once a day.
- `tp fetch` requests them as a process of its own, so a node that does not answer never holds up the market data. Requests, raw answers and Parquet files are shared code. A new source adds only what to ask, how to read it and how to check it.

**Orders** ([how it works](docs/order-engine.md))

- Backtests and paper trading run the same strategy code and the same order engine.
- An order is written to a journal file before it is sent. After a crash of the process, the engine knows every order, and none is sent twice. Without a response, it asks the exchange about the order. A [power failure](docs/order-engine.md#the-machine-fails) can take the last 0.1 seconds of the file.
- From a raw message in memory to the finished request, an order takes a few microseconds. This is under constant load and without the network ([how it is measured](docs/order-engine.md#how-fast-it-is)).
- Every run records when market data, orders and answers passed each point. `tp latency` shows the delay of each part (p50, p99, p99.9, maximum), compares two runs, and gives the values for a backtest ([what is measured](docs/latency.md)).
- After a disconnect or a crash, the engine accepts new orders only once it has compared its fills and positions with the exchange.
- A position held over a funding time pays or receives funding, in backtests and in paper trading.
- Prices, quantities and money are integers, so no sum is rounded: in backtests, the ledger of all strategies equals the account at the simulated exchange to the smallest unit.

The collector is one process on one machine. What this cannot prevent is [listed here](docs/collecting.md#what-it-cannot-prevent).

## Try it

```sh
git clone https://github.com/junhjang/rust-trading-infra.git && cd rust-trading-infra
cargo run --release -p tp-cli -- demo                      # Rust 1.88 or later, macOS or Linux
cargo install --locked --path crates/cli --features tls    # installs `tp`, with TLS for live market data
```

See [Installation](docs/installation.md) to use the crates as libraries.

The demo collects one day from two simulated exchanges, runs example strategies on it, and compares the results with what the exchanges really sent. Everything is simulated in one process, with injected faults: connections drop, responses get lost, and the collector and the order engine crash and start again from the journal alone. The demo needs no network and takes about ten seconds. Part of the output:

```text
What is stored, compared with the exchange
  exchange                trades  recovered  lost  no connection
  binance_usdm  64,392 of 64,392         18     0           8.4s
  okx           96,841 of 96,841         21     0           8.5s

[ OK ] Every trade of the day is stored exactly once, as it was at the exchange
       161,233 of 161,233. 0 are there twice, although both connections receive them and the exchange sent 200 again
[ OK ] While one connection was cut, silent or incomplete, the other one received every trade and quote
       96 cuts of one connection, 0 trades and quotes missed
[ OK ] With the requested trades, every 1-minute bar equals the official one
       4,890 match, 870 without trades, 0 differ
[ OK ] Every stablecoin event is stored, and one that the node leaves out is noticed
       5 USDT and 560 USDC events, which add up to the change of the total supply. With one less, they did not
[ OK ] Lost responses, disconnects and crashes cause no duplicate orders, and the ledger matches in the end
       156 orders, 124 fills, 24 never reached the exchange, 12 crashes, 24 disconnects
```

The results are in `demo-out/`. [Getting started](docs/getting-started.md) shows how to explore them. A [test](crates/cli/tests/run.rs) does the same to a real process: it ends `tp run` with `SIGKILL` and checks that no trade is missing after the restart. With [the real exchanges](docs/collecting.md#both-connections-drop), two such kills cost more than 10,000 trades, and all of them were recovered.

## Usage

### Collect live market data

Receives trades, best quotes, mark prices and funding rates from the public WebSocket of Binance USDⓈ-M or OKX. No API key is needed. The files go to `live-out/`, and the last lines say how many messages arrived and whether anything was missed.

```sh
tp collect --live --venue binance_usdm --symbol BTCUSDT --seconds 60
```

To keep collecting, list the exchanges and symbols in a file and start `tp run`. See [Collecting around the clock](docs/collecting.md).

```toml
# tp.toml
root = "data"

[[feeds]]
venue = "binance_usdm"
symbols = ["BTCUSDT", "ETHUSDT"]

[[feeds]]
venue = "okx"
symbols = ["BTC-USDT-SWAP"]
```

```sh
tp run --config tp.toml
```

### Request stablecoin supply and exchange rates

Needs the address of an Ethereum node for the supply. The exchange rates need no key.

```toml
# sources.toml
root = "data"

[[sources]]
kind = "token_supply"
tokens = ["USDT", "USDC"]
rpc = "https://ethereum.example.com"

[[sources]]
kind = "fx_rates"
currencies = ["USD", "KRW"]
```

```sh
tp fetch --config sources.toml
```

### Read stored data

```rust
use tp_replay::day_events;
use tp_schema::{UtcDay, Venue};
use tp_store::Catalog;

let catalog = Catalog::new("demo-out/store");
let day: UtcDay = "2026-01-05".parse()?;

// Trades, quotes and mark prices of both exchanges, in order of receive time
for event in day_events(&catalog, &Venue::ALL, day)? {
    let record = event?.record; // Record::Trade, Record::Quote or Record::Mark
}
```

Run the full example from the repository with `cargo run --release -p tp-replay --example read_day`. The files are ordinary Parquet, so pandas, Polars and DuckDB can read them too. `tp sql` prints DuckDB views over all stored days.

```sh
tp sql --root demo-out > views.sql
duckdb -init views.sql -c "SELECT symbol, count(*), sum(price * qty) FROM trades GROUP BY symbol"
```

A row combines the trades of one order at one price, so there are fewer rows than trades on OKX. [Trades can be counted by their IDs](docs/data-format.md#trades).

### Backtest a strategy

```rust
impl Strategy for Breakout {
    fn id(&self) -> StrategyId { "breakout".into() }

    // Called for every market data record. Only updates state.
    fn observe(&mut self, record: &Record) { /* ... */ }

    // Places orders. The position and open orders come from the desk.
    fn decide(&mut self, desk: &mut Desk<'_>) {
        let idle = desk.position(self.venue, &self.symbol).0 == 0 && desk.open_orders(self.venue).is_empty();
        if idle && self.breakout() {
            desk.submit(Draft { side: Side::Buy, qty: self.size, tif: TimeInForce::Ioc, /* ... */ });
        }
    }
}
```

Give the strategy a name, and it can be run with all commands of `tp`:

```rust
fn main() -> ExitCode {
    tp_cli::run(Strategies::examples().with("breakout", |setup| {
        let (window, size) = (setup.get("window")?, setup.qty("size")?);
        Ok(Some(Box::new(Breakout::new(setup.venue, setup.symbol.clone(), window, size))))
    }))
}
```

```toml
[strategy]
name = "breakout"
window = [15, 30, 60]    # every value is run
size = "0.05"
```

The [whole program](crates/cli/examples/my_strategy.rs) is in the repository. Run `tp demo` first, which makes the day that it uses.

```sh
cargo run --release -p tp-cli --example my_strategy -- backtest --config crates/cli/examples/breakout.toml
```

It runs many settings on many stored days in parallel, and reports trades, P&L, drawdown and Sharpe ratio of each. See [Comparing settings](docs/backtesting.md#comparing-settings).

### Paper trading

```sh
tp paper --live --seconds 60   # live OKX market data, simulated fills
tp rerun                       # feeds the recorded inputs to a new core and compares the orders
tp latency                     # shows where the time went: market data, the core, the order and its answer
```

### Watch it

```sh
tp dashboard --root demo-out    # then open http://127.0.0.1:8080. What tp run collects is in data
```

Shows which days are complete, what interrupted them, the connections of `tp run` and the open alerts. This is the day that `tp demo` makes, with its injected faults:

![Status page: a line for each day, red where it was interrupted](docs/images/dashboard.png)

Alerts can also be [sent to a phone or a chat](docs/collecting.md#alerts-on-a-phone).

## Performance

```sh
cargo run --release -p tp-cli --example throughput     # stores, reads and backtests synthetic days
cargo run --release -p tp-runtime --example latency    # an order, from the raw message to the request
```

One core stores hundreds of thousands of raw messages per second, and reads millions of stored records per second. From a received message to the finished order request, it takes a few microseconds without the network. This depends on the machine, so try the commands above on yours.

A day is made in one pass over the raw messages, and its tables are written in pieces, so a day never has to fit into memory. [More about it](docs/collecting.md#how-fast-it-is).

## Supported exchanges

| Exchange | Market data | Backtest | Paper trading | Live connection |
|---|---|---|---|---|
| Binance USDⓈ-M | Trades, best quotes, order book, mark and index price, funding rate | Yes | No | Public market data |
| OKX | Trades, best quotes, order book, mark price, funding rate | Yes | Yes | Public market data |

Limit orders can be placed and canceled, on the simulated exchange only. To add another exchange, see [Adding an exchange](docs/live.md#adding-an-exchange).

## Documentation

| Page | Content |
|---|---|
| [Installation](docs/installation.md) | Cargo, building from source, using the crates as libraries |
| [Getting started](docs/getting-started.md) | Run the demo and explore the results |
| [Commands](docs/cli.md) | The commands of `tp` (trading platform) and their options |
| [Collecting around the clock](docs/collecting.md) | `tp run`, its configuration file, how it keeps the data complete, alerts, replica |
| [Data that no exchange streams](docs/sources.md) | `tp fetch`, stablecoin supply, exchange rates, adding a source |
| [Order engine](docs/order-engine.md) | States of an order, what happens after lost responses, disconnects and crashes |
| [Latency](docs/latency.md) | Where the time goes from market data to the answer of an order, comparing two runs |
| [Writing a strategy](docs/strategies.md) | Implementing `Strategy`, placing orders, order updates |
| [Backtesting](docs/backtesting.md) | Comparing settings, setup, fill model, rounding, latency and faults, reading results |
| [Paper trading and exchanges](docs/live.md) | Running in real time, adding an exchange |
| [Data format](docs/data-format.md) | File layout, table columns, gap records, order journal, delays |

The workspace has 18 crates, [listed here](docs/installation.md#the-crates). For their API documentation, run `cargo doc --workspace --no-deps --open`.

## Testing

```sh
cargo test --workspace --all-features    # without the features, the tests of `tp run` are left out
```

This needs no network. Longer fault scenarios run separately.

```sh
# Random scenarios of 40 simulated minutes with lost responses, delays, disconnects and crashes (200 by default)
CHAOS_RUNS=1000 cargo test --release -p tp-backtest --test chaos -- --nocapture
```

CI runs the tests with the latest stable Rust and with 1.88.

## License

Licensed under either the [Apache License 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT), at your option.

## Disclaimer

This is not investment advice or an investment product.
