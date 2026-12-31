# Backtesting

English | [한국어](ko/backtesting.md)

A backtest feeds recorded market data to a simulated exchange and runs [strategies](strategies.md) against it. The order engine and the P&L calculation are the same code as in [paper trading](live.md). Use data stored by `tp run`, `tp collect` or `tp demo`, or synthetic market data.

```sh
tp demo        # makes a day of synthetic market data
tp backtest    # an example strategy on stored days
```

## Comparing settings

`tp backtest` runs a strategy with every combination of settings in `backtest.toml`, on every day in the range. A strategy of your own [needs a few lines](strategies.md#running-it) to be run this way. The [file in the repository](../backtest.toml) runs the moving average example. The command reads it from the current directory. It can also be [downloaded](https://raw.githubusercontent.com/junhjang/rust-trading-infra/main/backtest.toml). The market of the demo moves at random, so the profits and losses themselves mean nothing.

```console
$ tp backtest
binance_usdm BTCUSDT, 2026-01-05 – 2026-01-05: 9 settings
9 runs, 0 of them already in backtest-results.jsonl

 fast  slow  trades    won          P&L    funding  per trade  max drawdown
   10    60      29    24%       -18.94       0.00      -1.09         50.73
   10   120      17    35%        15.59      -0.42       0.14         35.29
   10   240      13    23%        20.72       0.00       0.69         32.75
   20    60      23    17%       -17.72       0.00      -1.31         57.68
   20   120      13    31%        13.12      -0.42      -0.18         26.90
   20   240       9    33%        14.30       0.00       0.27         28.50
   30    60      26    19%       -22.59      -0.42      -1.37         58.10
   30   120      11    36%        29.70      -0.42       1.52         25.49
   30   240       9    44%         8.43      -0.42      -0.40         34.71

P&L is after fees and funding. Funding is what was paid, so a negative number was received.
trades, won and per trade count round trips, which are without funding.
Median P&L of the 9 settings: 13.12
```

| Column | Meaning |
|---|---|
| `trades` | Positions that were opened and closed again |
| `won` | Share of them with a profit after fees, without funding |
| `P&L` | After fees and funding, including positions that are still open |
| `funding` | Funding paid, summed over all days. Negative if it was received. It is part of `P&L` |
| `per trade` | Mean P&L of a closed position, without funding |
| `max drawdown` | Largest drop from an earlier peak, over all days |
| `Sharpe` | Mean daily P&L divided by its standard deviation, times √365. Shown for two days or more |

- Tick size, lot size and minimum order value of each day come from the store. `tp run` collects them [once a day](collecting.md#rules-of-the-symbols), and a day without them uses the last ones from before it. One day has one set of rules: a change in the middle of it counts from the next day. For days collected in another way, set `tick`, `lot` and `min_notional` in `[instrument]` as strings, such as `tick = "0.1"`. Values in the file win over those in the store.
- Every day starts without a position, so the funding at 00:00 UTC is never charged. The later ones, such as those at 08:00 and 16:00, are charged if a position is open then. One that is still open at midnight is valued at the mid price.
- Round trips (`trades`, `won`, `per trade`) are without funding, because a payment belongs to a time and not to a trade. `P&L` has it, and so the sum of the round trips differs from `P&L` by the funding and by what the positions that are still open have made or lost at the mid price, after their fees.
- Each day is a separate run, and runs are spread over all CPU cores.
- Finished runs are appended to `backtest-results.jsonl` and not made again, so an interrupted backtest goes on where it stopped. The runs are in the order in which they ended, which differs from one time to the next. A run is made again if its settings, the rules of the symbol or the stored data change. Delete the file after changing the code of the strategy.
- The best of many settings is partly luck. That is why the last line shows the median.
- The order engine refuses orders that are off the tick size, off the lot size or below the minimum order value. If there were any, a line under the table says how many and why, and the exit code is 1.

`tp_backtest::backtest_day` does one such run for any strategy.

## Running a backtest

```rust
use tp_backtest::{Fees, FixedLatency, QueueAssumption, Setup, Simulation};
use tp_execution::EngineConfig;
use tp_limits::BudgetConfig;
use tp_schema::*;

let setup = Setup {
    accounts: vec![(EngineConfig::new(venue, instruments, budget), fees)],
    strategies: Box::new(|| vec![Box::new(MyStrategy::new())]),
    network: Box::new(FixedLatency { request_ns: 2 * time::NS_PER_MS, answer_ns: 2 * time::NS_PER_MS }),
    queue: QueueAssumption::default(),
    seed: 1,
    start,
    disruptions: vec![],
    gaps: vec![],
};
let mut simulation = Simulation::new(setup)?;
simulation.run(market, end)?;
```

## Setup

| Field | Description |
|---|---|
| `accounts` | Order engine configuration and fees for each exchange account |
| `strategies` | Function that creates the strategies. Called again on every restart |
| `network` | Latency of order requests and responses |
| `queue` | Which canceled orders were ahead of a resting one: one of three [queue assumptions](#queue-assumptions) |
| `seed` | Seed for the order IDs |
| `start` | Start time |
| `disruptions` | Faults to inject at given times |
| `gaps` | Gaps in the recorded market data. `Catalog::gaps` returns those of a stored day |

| Setting | Description |
|---|---|
| `Instrument { venue, symbol, tick, lot, min_notional }` | A symbol to trade and its rules. `Catalog::instrument(venue, &symbol, day)` finds those of a stored day, and `rules()` turns them into this type |
| `BudgetConfig { official_limit, window_ns }` | The exchange's documented rate limit. `None` as `official_limit` is a configuration error |
| `Fees { maker_ppm, taker_ppm }` | Fees in parts per million. 200 is 0.02% |
| `EngineConfig` | Defaults of `EngineConfig::new`: wait 2 s for a response, requests valid for 5 s, reconcile every 60 s, dead man's switch after 30 s |

## Market data

`run` takes an iterator of `Result<Record, E>`. Use `day_events` for stored data, or `symbol_events` to read only some of the symbols.

```rust
let catalog = Catalog::new("demo-out/store");
let gaps = catalog.gaps(venue, day)?.unwrap_or_default(); // for Setup
let market = day_events(&catalog, &[venue], day)?.map(|e| e.map(|e| e.record)); // quotes, trades, marks
simulation.run(market, end)?;
```

`tp_synth::Market::generate` creates synthetic market data for tests.

Every record is used twice. It moves the simulated exchange at its exchange time, and the strategy sees it at its receive time. So a strategy never reacts to data that had not arrived yet, and its order meets the market as it is when the order arrives:

```mermaid
%%{init: {"sequence": {"width": 90, "actorMargin": 24, "diagramMarginX": 4, "mirrorActors": false}}}%%
sequenceDiagram
    participant D as Stored day
    participant X as Simulated exchange
    participant E as Order engine
    participant S as Strategy
    D->>X: quote, at its ts_event
    D->>S: same quote, at its ts_recv
    S->>E: order
    E->>X: arrives after request_ns
    Note over X: fills from the quote<br/>of this moment
    X->>E: fill, after answer_ns
    E->>S: fill
```

If a record has no exchange time, or one after its receive time, the receive time counts for both.

## Assumptions

- **Immediate fills**: an order that can fill immediately gets at most the quantity visible at the best quote, at the price of that quote and as a taker. What was taken is not available again until the next quote. If the order stays open, what is left of it takes from each next quote that still reaches its price in the same way, and no trade fills it. Once a quote no longer reaches its price, it rests like any other order.
- **Resting orders**: everything visible at the same price on arrival is ahead in the queue. The order fills after that much has traded. How much is ahead of an order behind the best price is not known until its price is the best one. Before that, it fills only if a trade goes through its price or the opposite quote reaches it. Among your own orders the best price fills first, then the oldest. Of the orders that are canceled at its price, as many as possible are assumed to have been behind it (`queue = "conservative"`). See [Queue assumptions](#queue-assumptions) for the other two.
- **Missing data**: while quotes are missing (`gaps`), nothing fills from the last quote, and how much is ahead of a new resting order is not known until the next one. An order that arrives then takes from the next quote if that reaches its price, and rests if not. A post-only order rests, and fills at its own price as a maker. Missing trades fill nothing either, so resting orders fill less often than they would have. Trades that were requested later are not used, because they did not arrive over the stream.
- **Market impact**: orders do not move the market. Results for orders larger than the visible quantity are not accurate.
- **Latency**: `network` delays only order requests and responses. Market data arrives at its recorded receive time. In the configuration file, `latency_ms` is one number for both ways or `{ order = 1, ack = 2 }`. [`tp latency`](latency.md#in-a-backtest) gives measured values.
- **Fees**: the maker or taker rate times the traded amount.
- **Reduce-only**: checked by the order engine against the position of the strategy, not by the simulated exchange.
- **Funding**: the exchange charges at the funding time that the mark price stream names. It uses the last mark price and the last rate that were streamed before that time, and the position that the account holds then. A long position pays `mark price × rate` for each coin, a short one receives it, and a negative rate turns this around. A time for which no rate or no mark price was streamed is not charged, and each time is charged once however often it is streamed. Nothing assumes a funding interval. A fill at the funding time counts after the payment. This is the rate that was streamed last, which is not always the rate that the exchange settled: the settled one is stored beside it in the `funding` table. The mark price must be in the market data (`Record::Mark`); without it nothing is charged. `DayResult` counts these times in `uncharged`, names the symbols without any rate in `without_rates`, and `tp backtest` prints both, for example for days that were collected without mark prices. A strategy sees the mark price and the rate like any other record in `observe`.
- **Not modeled**: margin and liquidation.

### Queue assumptions

When orders at the price of a resting order are canceled, the recorded quotes do not tell whether they were ahead of it. `queue` says what is assumed:

| `queue` | The canceled orders |
|---|---|
| `conservative` (default) | As many as possible were behind the order, so a single order fills no earlier than under the other two |
| `pro_rata` | They were spread evenly over the quantity at that price. What is left ahead is rounded up to the lot size |
| `optimistic` | As many as possible were ahead of the order |

An example with a lot size of 0.001 and an order that is larger than the trade:

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 16, "rankSpacing": 28}}}%%
flowchart TD
    Q["Order at the best price<br/>10 ahead, 20 behind"]
    Q -->|"next quote: 20 instead<br/>of 30, no trades"| K["10 are canceled"]
    K --> C["conservative<br/>10 ahead<br/>10 behind"]
    K --> P["pro_rata<br/>6.667 ahead<br/>13.333 behind"]
    K --> O["optimistic<br/>0 ahead<br/>20 behind"]
    C -->|"trade<br/>of 8"| CF["fills 0"]
    P -->|"trade<br/>of 8"| PF["fills 1.333"]
    O -->|"trade<br/>of 8"| OF["fills 8"]
```

- Only the best quote is known, so a cancel is seen only between two quotes in a row that both show the price of the order as the best one: the quantity there fell by more than was traded. Nothing is counted across missing quotes. Trades that are missing look like cancels.
- The simulated exchange takes quotes and trades in the order of their exchange times, which are in milliseconds. A trade that is not newer than the last quote is in that quote already, so it counts before the quote, also if it arrives after it, and no trade is taken off twice. With 12 ahead, a trade of 8 and a quote with 4 leave 4 in either order. Within one millisecond the recording does not tell which came first. If it was the quote, the order can fill later than at the exchange, and `pro_rata` and `optimistic` count the trade once more as a cancel when the next quote shows it.
- In paper trading, a trade can arrive after quotes of two exchange times that both show it. Such a trade does not move the queue, so the order can fill later than at the exchange.
- The three show how much the assumption matters. They are not limits for the real result.
- What one of your orders takes of a trade does not shorten the queue ahead of your other orders. A more optimistic assumption never leaves more ahead of a single order. With several orders at one price this does not hold for each of them: an older order that fills earlier can take a trade that would have reached the newer one.
- What is left ahead is never more than the quantity that the last quote showed at that price, under all three.

An example buys the same quantity under each of them. It needs no files and no network:

```console
$ cargo run --release -p tp-backtest --example queue
Buying 1 coin in 100 slices on a made-up market. Each slice rests at the bid first, and what is left is bought at once.

queue         resting fills  rested  bought at once  average price
conservative             14    0.14            0.86       100.0236
pro_rata                 39    0.39            0.61       100.0211
optimistic               74    0.74            0.26       100.0176

[ OK ] The default is conservative: the same order journal
[ OK ] The more optimistic the assumption, the more filled while resting: 0.14 < 0.39 < 0.74
[ OK ] All three bought the same quantity: 1
[ OK ] Under each of them, the core and the exchange agree
```

The example has a market of its own, in which the bid stays for a while. In the synthetic day of `tp demo` the bid moves with almost every quote, and this strategy gets the same fills under all three.

For `tp backtest`, set `queue` in `[instrument]` of the configuration file, such as `queue = "pro_rata"`. If it is not the default, the first line of the output names it. Paper trading always uses `conservative`, and takes quotes and trades in the order in which they arrive.

## Rounding

Prices are integers in units of 10⁻⁹, quantities in units of 10⁻⁸ and money in units of 10⁻¹⁷, so price × quantity and all sums are exact. Values are rounded in six places:

- Fees are rounded up.
- When a position is partly closed, the average cost of the closed part is cut off after the last digit. What is cut off stays in the cost of the rest, so nothing is lost in total.
- Funding is cut off per coin: mark price × rate is cut toward zero after 9 decimals, and each strategy pays this amount times its position. The shares of the strategies add up to the payment of the account exactly, and nothing is left over. A real exchange rounds the payment of the whole account instead, so the last digits of the two differ.
- Open positions are valued at the mid price, which is cut off at 10⁻⁹. The mark price of the funding is not used for this.
- The fee of a fill that turns a position around is divided between the two round trips by quantity. The first part is cut off after the last digit, and the remainder goes to the second.
- Under the [queue assumption](#queue-assumptions) `pro_rata`, the quantity ahead of a resting order is rounded up to the lot size, so what a fill leaves of an order can be ordered again.

## Network and faults

| Setting | Description |
|---|---|
| `FixedLatency { request_ns, answer_ns }` | Constant latency for requests and responses |
| `FaultyNetwork { random, lose_one_in, late_one_in, heals_at }` | Requests and responses randomly get lost or arrive up to 8 seconds late, and some responses arrive twice. Works normally from `heals_at` on |
| `Disruption::Disconnect(venue)`, `Connect(venue)` | Drops and restores the connection to an exchange |
| `Disruption::CrashAfter { effects, down_ns }` | Kills the process after `effects` more effects and restarts it `down_ns` later |
| `Disruption::Operator(venue, op)` | Operator command: `Halt`, `Resume`, or `AdoptOutside { symbol }`, which accepts the difference to the exchange as a position outside the strategies |

## Reading the results

| Method | Content |
|---|---|
| `core()` → `ledger().accounts()` | Position, fill count, fees, `funding` and `realized()` P&L (before fees and funding) per strategy, exchange and symbol |
| `curve()` | P&L over time after fees and funding, including unrealized P&L, starting at 0. Has `points()`, `last()` and `max_drawdown()`. There is one point for each minute in which something happened, so the end of the run is not in it. `core()` → `ledger().total_equity()` is the final value |
| `tp_portfolio::round_trips(fills)` | Each position from opening to closing, with its P&L after fees and without funding |
| `tp_portfolio::Performance` | P&L, drawdown and Sharpe ratio over several days |
| `venue(venue)` → `fills()`, `fundings()` | Fills and funding payments recorded by the simulated exchange |
| `journal(venue)` | The order journal ([Data format](data-format.md#order-journal)) |
| `alerts()` | Alerts raised during the run |
| `restarts()` | Number of process restarts |
| `audit(venue)` | Compares orders, fills and positions of the core with the simulated exchange. They agree if `wrong` is empty. Funding payments count too: the account's cash, minus fees and funding, must equal the exchange's |
| `digest()` | Hash of the order journals. The same input gives the same value |

`core()` returns an `Option`. It is `None` only while a process killed by `Disruption::CrashAfter` has not come back yet, so use `core().unwrap()` or `if let Some(core) = simulation.core()` after a run that has no crash.

A complete example is in the documentation of the `tp-backtest` crate.

## Next steps

- [Paper trading and exchanges](live.md)
- [Data format](data-format.md#order-journal): reading the order journal
