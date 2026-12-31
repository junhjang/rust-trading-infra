# Installation

English | [한국어](ko/installation.md)

You need Rust 1.88 or later ([rustup](https://rustup.rs)) on macOS or Linux. To use the crates in your own Rust project, see [Using the crates as libraries](#using-the-crates-as-libraries).

## Cargo

```sh
cargo install --locked --git https://github.com/junhjang/rust-trading-infra tp-cli --features tls
```

This installs `~/.cargo/bin/tp`. Without `--features tls`, everything that connects to the outside is missing: `tp run`, `tp fetch` and the `--live` options.

## Building from source

```sh
git clone https://github.com/junhjang/rust-trading-infra.git
cd rust-trading-infra
cargo build --release -p tp-cli --features tls
./target/release/tp --version
```

Run the example programs from the repository:

| Example | What it does |
|---|---|
| `cargo run --release -p tp-cli --example my_strategy -- backtest --config crates/cli/examples/breakout.toml` | Backtests a strategy of your own. Run `tp demo` first |
| `cargo run --release -p tp-replay --example read_day` | Reads one stored day. Run `tp demo` first |
| `cargo run --release -p tp-backtest --example queue` | Compares the three [queue assumptions](backtesting.md#queue-assumptions) |
| `cargo run --release -p tp-runtime --example latency` | Measures [how fast](order-engine.md#how-fast-it-is) an order gets out |
| `cargo run --release -p tp-cli --example throughput` | Measures [how fast](collecting.md#how-fast-it-is) a day is stored, read and backtested |

## Using the crates as libraries

The crates are not on crates.io. Add them as Git dependencies.

```toml
[dependencies]
tp-schema = { git = "https://github.com/junhjang/rust-trading-infra" }
tp-strategy = { git = "https://github.com/junhjang/rust-trading-infra" }
tp-backtest = { git = "https://github.com/junhjang/rust-trading-infra" }
tp-execution = { git = "https://github.com/junhjang/rust-trading-infra" }
tp-limits = { git = "https://github.com/junhjang/rust-trading-infra" }
```

These are enough to [write a strategy](strategies.md). To [backtest](backtesting.md) it, add `tp-store` and `tp-replay` for stored days, or `tp-synth` for synthetic data. `tp-cli` has [all commands of `tp`](strategies.md#running-it), for strategies of your own too. `tp-portfolio` has round trips and performance figures. Add `rev = "<commit>"` to each line to pin a version.

### The crates

**Data**

| Crate | Content |
|---|---|
| [`tp-schema`](../crates/schema) | Shared types: time, prices, quantities, money, market data records, orders |
| [`tp-collector`](../crates/collector) | WebSocket connections, reconnects and renewals, REST requests within the rate limit |
| [`tp-journal`](../crates/journal) | Writing and reading raw messages |
| [`tp-normalize`](../crates/normalize) | Message parsing per exchange, merging two connections, detecting missing trades |
| [`tp-store`](../crates/store) | Daily Parquet files, reading, replicas, retention |
| [`tp-quality`](../crates/quality) | Backfill, comparison with official 1-minute bars, schema change detection |
| [`tp-ops`](../crates/ops) | Watching the connections, requesting missed trades, finishing a day |
| [`tp-sources`](../crates/sources) | Data that no exchange streams: stablecoin supply, exchange rates |
| [`tp-replay`](../crates/replay) | Reading several exchanges merged by time |

**Trading**

| Crate | Content |
|---|---|
| [`tp-strategy`](../crates/strategy) | Strategy interface and example strategies |
| [`tp-execution`](../crates/execution) | Order engine |
| [`tp-portfolio`](../crates/portfolio) | Position and P&L per strategy, round trips, performance |
| [`tp-runtime`](../crates/runtime) | Runs strategies, order engine and ledger together in real time, records inputs and feeds them again |
| [`tp-backtest`](../crates/backtest) | Backtests, simulated exchange, paper trading |

**Shared**

| Crate | Content |
|---|---|
| [`tp-limits`](../crates/limits) | Rate limit budgets |
| [`tp-inbox`](../crates/inbox) | Queue in front of the core: order events first, market data over ring buffers, never dropped |
| [`tp-threads`](../crates/threads) | Keeps hot threads on CPUs of their own (Linux) |
| [`tp-telemetry`](../crates/telemetry) | Latency histograms, failure logs, alerts |
| [`tp-synth`](../crates/synth) | Synthetic market data and a simulated exchange for tests |
| [`tp-cli`](../crates/cli) | The `tp` command, also as a library for strategies of your own |

## Checking the installation

```console
$ tp --version
tp 0.1.0
$ tp demo
```

The installation works if every check of `tp demo` prints `[ OK ]`.

## Next steps

- [Getting started](getting-started.md): explore the demo results
- [Commands](cli.md): `tp` commands and options
