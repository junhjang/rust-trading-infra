# Writing a strategy

English | [한국어](ko/strategies.md)

A strategy is a type that implements `tp_strategy::Strategy`. The same strategy runs in [backtests](backtesting.md) and in [paper trading](live.md). A complete example is in [`my_strategy.rs`](../crates/cli/examples/my_strategy.rs).

## Strategy

```rust
pub trait Strategy {
    fn id(&self) -> StrategyId;
    fn observe(&mut self, record: &Record);
    fn decide(&mut self, desk: &mut Desk<'_>);
    fn on_order(&mut self, update: &OrderUpdate, now: TsNs) {}
    fn next_alarm(&self) -> Option<TsNs> { None }
}
```

| Method | Called | What to do |
|---|---|---|
| `id` | While inputs are handled, any number of times | Return the name of the strategy, always the same one. Orders and positions are kept under this name |
| `observe` | For every market data record | Update state such as indicators. Do not place orders |
| `decide` | After market data, order updates and alarms | Place or cancel orders through `desk` |
| `on_order` | When one of your orders changes | Update state if needed |
| `next_alarm` | When the next wake-up is scheduled | Return the next time at which `decide` should run even without market data, or `None`. Once that time has come, return a later one: a time in the past is due again at once, and time does not go on |

An order goes through these calls:

```mermaid
%%{init: {"sequence": {"width": 90, "actorMargin": 24, "diagramMarginX": 4, "mirrorActors": false}}}%%
sequenceDiagram
    participant M as Runtime
    participant S as Your strategy
    participant E as Order engine
    M->>S: observe(quote)
    M->>S: decide(desk)
    S->>E: desk.submit(draft)
    Note over E: sends it to the exchange
    E->>S: on_order(Accepted)
    M->>S: decide(desk)
    E->>S: on_order(Filled)
    M->>S: decide(desk)
```

Here each update comes with an input of its own. If one input leads to several updates, `on_order` gets all of them first, and then `decide` runs once.

After a restart, the strategy is created again and the market data of the day so far goes to `observe` only, to restore its state. Backtests do this automatically. If you run your own `Node`, call `Core::warm_up`. `decide` is not called during this, so no orders are sent. Read the position and open orders from `desk` instead of counting them yourself. They are restored from the order engine's journal and are correct after a restart.

## Desk

| Method | Description |
|---|---|
| `now()` | Current time |
| `position(venue, &symbol)` | Position of this strategy |
| `open_orders(venue)` | Open orders of this strategy |
| `submit(draft)` | Places an order and returns its ID |
| `cancel(venue, id)` | Cancels an order |

## Draft

| Field | Description |
|---|---|
| `venue`, `symbol` | Exchange and symbol |
| `side` | `Side::Buy` or `Side::Sell` |
| `price` | Limit price, such as `Price::parse("42000.1")?` |
| `qty` | Quantity in coins, such as `Qty::parse("0.05")?` |
| `tif` | `Gtc` (until canceled), `Ioc` (only what fills immediately), `PostOnly` (maker only) |
| `reduce_only` | Allow the order only if it reduces the position of this strategy |

## Order updates

| `OrderUpdate` | Meaning |
|---|---|
| `Refused { id, why }` | The order engine refused the order. It was not sent |
| `Accepted { id }` | The order is at the exchange |
| `Filled(fill)` | A fill |
| `Closed { id, status, filled }` | The order has ended, and its fills have arrived. If the exchange sends another one all the same, `Filled` follows, with an alert |
| `CancelRefused { id, why }` | The cancel was refused. The order is unchanged |

`decide` runs again after updates, also after `Refused`: once all updates that are there have gone to `on_order`, it is called once. If it places the same order again, that one is refused as well. After 1,000 calls for one input, such as a market data record, there is an alert, and the next call comes with the next input. Wait before ordering again, for example for a second, as `on_order` does in the [complete example](../crates/cli/examples/my_strategy.rs).

If the exchange has an order after all that it had refused, the order engine cancels it: `Accepted` comes for it, and then a second `Closed`.

The `status` in `Closed` is `Filled`, `Canceled`, `Expired`, `Rejected` (by the exchange) or `NotPlaced` (never reached the exchange). [Order engine](order-engine.md) explains how an order gets there, and what happens if a response is lost or the process crashes.

The order engine refuses orders only in these cases (`Refusal`):

| Reason | When |
|---|---|
| `UnknownInstrument`, `OffTick`, `OffLot`, `TooSmall` | The order breaks the symbol's rules for tick size, lot size or minimum notional. Orders that reduce a position may be below the minimum |
| `RateLimited` | What is left of the rate limit is not enough for the order and for canceling all open orders ([details](order-engine.md#what-blocks-an-order)) |
| `NotConnected`, `NotReconciled`, `PositionMismatch` | Not connected, or the state does not match the exchange yet |
| `NotOwner`, `ExceedsOwnPosition` | Canceling another strategy's order, or reducing more than the strategy's own position. All open orders on that side count |
| `IdReused`, `UnknownOrder`, `AlreadyClosed` | Invalid request |
| `Halted` | The operator has halted trading. Only orders that reduce positions are accepted |

## Running it

Give the strategy a name, and pass it to `tp_cli::run`. This makes a program of your own with all commands of `tp`:

```rust
use tp_cli::Strategies;

fn main() -> std::process::ExitCode {
    tp_cli::run(Strategies::examples().with("breakout", |setup| {
        let (window, size) = (setup.get("window")?, setup.qty("size")?);
        Ok(Some(Box::new(Breakout::new(setup.venue, setup.symbol.clone(), window, size))))
    }))
}
```

The configuration file has the name and the settings:

```toml
[strategy]
name = "breakout"
window = [15, 30, 60]  # a list: every value is run
size = "0.05"
```

| Call | Returns |
|---|---|
| `setup.get("window")?` | The setting as any type that can be read from text, such as `usize`, `f64` or `bool` |
| `setup.qty("size")?` | The setting as a quantity |
| `Ok(None)` | Leaves out this combination of settings, because it makes no sense |

A setting that is missing, misspelled or not a number is an error before anything runs. The repository has the [whole program](../crates/cli/examples/my_strategy.rs) and its [configuration file](../crates/cli/examples/breakout.toml):

```console
$ tp demo    # makes a day of synthetic market data
$ cargo run --release -p tp-cli --example my_strategy -- backtest --config crates/cli/examples/breakout.toml
```

The same program trades it on paper with [`paper --config`](cli.md#tp-paper). That needs one value for each setting, so use a copy of the file with `window = 15`. [`rerun`](cli.md#tp-rerun) compares its orders afterwards.

## Example strategies

`tp_strategy::examples` contains two strategies. `tp backtest` knows `MovingAverageCross` as `moving_averages`.

| Strategy | Behavior |
|---|---|
| `Slicer` | Buys a fixed quantity spread over time (TWAP). Each slice rests at the bid, and what is left when its time is up is bought immediately |
| `MovingAverageCross` | Holds a fixed long position while the fast moving average of 1-minute closes is above the slow one, and a short position while it is below |

## Next steps

- [Backtesting](backtesting.md): run your strategy on recorded market data
- [Paper trading](live.md): run it in real time
