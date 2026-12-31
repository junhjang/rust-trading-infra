# Documentation

English | [한국어](ko/README.md)

## Start here

- [Installation](installation.md): Cargo, building from source, using the crates as libraries
- [Getting started](getting-started.md): run the demo and explore the results

## Guides

- [Collecting around the clock](collecting.md): `tp run`, its configuration file, how it keeps the data complete, alerts, checking a day against the file of Binance, adding an exchange
- [Data that no exchange streams](sources.md): `tp fetch`, stablecoin supply from the blockchain, exchange rates, adding a source
- [Writing a strategy](strategies.md): implementing `Strategy`, placing orders, order updates
- [Order engine](order-engine.md): states of an order, lost responses, disconnects and crashes, how fast it is, bursts of market data, tests
- [Latency](latency.md): where the time goes between market data, an order and its answer, comparing two runs, using it in a backtest
- [Backtesting](backtesting.md): comparing settings, setup, fill model, queue assumptions, rounding, latency and faults, reading results
- [Paper trading and exchanges](live.md): running in real time, receiving over two connections, sending orders to another exchange

## Reference

- [Commands](cli.md): `tp` commands and options
- [Data format](data-format.md): file layout, how a day is made from the raw messages, table columns, gap records, order journal, delays
- API documentation: `cargo doc --workspace --no-deps --open` in the repository
