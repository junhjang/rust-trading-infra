# Paper trading and exchanges

English | [한국어](ko/live.md)

How to run a [strategy](strategies.md) in real time, and how to add another exchange.

## Paper trading

```sh
tp paper --seconds 20 --out paper-synthetic      # synthetic market data
tp paper --live --seconds 60 --out paper-live    # live public market data from OKX
```

Runs the example slicing strategy (`Slicer`) in real time. The simulated exchange computes the fills. Live market data comes over a single connection. While that is down, nothing is filled from the last quote. Halfway, the core is thrown away without any cleanup, and a new one goes on from the order journal (`orders.jsonl` in the directory of `--out`) alone. At the end the command prints whether the position matches the simulated exchange. See [`tp paper`](cli.md#tp-paper) for the options.

To trade a strategy of your own on paper, [give it a name](strategies.md#running-it) and use `tp paper --config`. It runs until the end without being thrown away.

To run one in a program with other parts, build a `tp_runtime::Node` as in [`paper.rs`](../crates/cli/src/paper.rs). `Node` combines strategies, order engines and the ledger, and handles one input at a time.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 22, "rankSpacing": 44}}}%%
flowchart LR
    M[Market data] --> S
    V[Responses<br/>and fills] ---> E
    subgraph node [Node]
        S[Strategies] -->|orders| E[Order engines]
        E -->|updates| S
        E -->|fills| L[Ledger]
    end
    E -->|first| J[(Order<br/>journal)]
    E -->|then| G[Gateway]
```

| `Input` | Content |
|---|---|
| `Market(record)` | Market data |
| `Venue(venue, event)` | Responses and order events from the exchange |
| `Time` | Time has passed. Send it at `Core::next_deadline()` |
| `Operator(venue, op)` | Operator command (`Halt`, `Resume`, `AdoptOutside`). See [What blocks an order](order-engine.md#what-blocks-an-order) |

`Node` writes each journal line to the file before it sends the request after it, and does not wait for the disk. A thread of `OrderLog` flushes the file within about 0.1 seconds. A crash of the process loses nothing. If the power fails, the lines since the last flush can be lost, and the engine then learns about those orders only from the exchange, see [the machine fails](order-engine.md#the-machine-fails). If a flush fails, the next line returns the error and the node stops. How long this takes: [How fast it is](order-engine.md#how-fast-it-is).

`Node::record_to` records every input in a file. `tp_runtime::rerun` feeds them to a new core and compares the order journals, as [`tp rerun`](cli.md#tp-rerun) does for `tp paper`. Recording does not hold up the core, so a crash can lose the inputs of the last second. `Node::measure_to` records [how long each part took](latency.md) in the same way.

After a restart, feed the market data of the day so far to `Core::warm_up` before creating the `Node`. This restores the state of the strategies. `paper.rs` leaves it out, because `Slicer` needs no earlier market data. Run only one process per order journal.

## Adding an exchange

### Orders

Implement `Gateway` to send orders.

```rust
pub trait Gateway {
    fn send(&mut self, request: VenueRequest);
}
```

| `VenueRequest` | What to do at the exchange |
|---|---|
| `Place { order, expires_at }` | Place an order. Make the exchange drop it if it arrives after `expires_at` |
| `Cancel { id }` | Cancel an order |
| `Lookup { id }` | Query an order |
| `Snapshot { ask, since }` | Get open orders, positions, and the fills and funding payments since `since`. Return the same `ask` in the response |
| `ExtendDeadMan { until }` | Schedule all open orders to be canceled unless this is called again before `until` |

`send` must not block. If sending fails, just return. The engine finds out by querying the order. Turn responses and order events into `VenueEvent`s and send them as `Input::Venue(venue, event)`.

| `VenueEvent` | When to send it |
|---|---|
| `Connected`, `Disconnected` | The order connection changed |
| `Placed { id, ts_event }` | An order was accepted. `ts_event` is when the exchange took it, or `None` if the answer does not tell. It is only used to [measure the delay](latency.md) |
| `Refused { id, reason }` | The exchange rejected a new order |
| `CancelRefused { id }` | There was no order to cancel |
| `Found(report)`, `NotFound { id, as_of }` | Result of a query. `NotFound` means that the order never reached the exchange. Some exchanges soon forget canceled orders, so look in the order history as well |
| `Report(report)`, `Fill(fill)` | An order changed or filled |
| `Funding(funding)` | The exchange charged or paid funding. `ts_event` must be the funding time itself, the same from the stream and from the history: a payment with another time counts as another one |
| `Snapshot(snapshot)` | Result of a snapshot |
| `RateLimited { retry_after_s }` | The exchange answered 429. If the request was an order, also send `Refused` |

Events may arrive twice or out of order. [Order engine](order-engine.md) explains what the engine does with them.

A snapshot is the account at one point in time. `positions` must include every fill up to `as_of` and none after it. If you need several requests to put it together, check that no fill arrived in between, and start over if one did. Otherwise the engine sees a position that its fills do not explain, and refuses new orders for that symbol until a later snapshot matches or you accept the difference with `Operator::AdoptOutside`.

Quantities are in coins. If the exchange counts contracts, convert them in the gateway, in both directions.

### Market data

Implement `VenueCodec` as described in [Collecting around the clock](collecting.md#adding-an-exchange). Storage, the search for missing trades and replay then work without changes.
