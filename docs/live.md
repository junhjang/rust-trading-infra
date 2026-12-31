# Paper trading and exchanges

English | [한국어](ko/live.md)

How to run a [strategy](strategies.md) in real time, and how to add another exchange.

## Paper trading

```sh
tp paper --seconds 20 --out paper-synthetic      # simulated exchange over two connections, one of them is cut on the way
tp paper --live --seconds 60 --out paper-live    # live public market data from OKX over two connections
```

Runs the example slicing strategy (`Slicer`) in real time. The simulated exchange computes the fills. Halfway, the core is thrown away without any cleanup, and a new one goes on from the order journal (`orders.jsonl` in the directory of `--out`) alone. Market data that arrives in between is dropped. At the end the command prints whether the position matches the simulated exchange, whether market data went on without a repeated row, and whether the recorded inputs give the same journal again. See [`tp paper`](cli.md#tp-paper) for the options.

To trade a strategy of your own on paper, [give it a name](strategies.md#running-it) and use `tp paper --config`. It runs until the end without being thrown away.

### Two connections

Market data comes over two connections: to OKX with `--live`, and to a simulated exchange in the same process without it. Each connection has a thread of its own. Both threads hand what they receive to one [`LineArbiter`](../crates/normalize/src/arbiter.rs), which passes on the first copy of each row:

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 24, "rankSpacing": 26}}}%%
flowchart TD
    A[Connection<br/>a] --> L[LineArbiter]
    B[Connection<br/>b] --> L
    L -->|second<br/>copy| D[Dropped]
    L ==>|first<br/>copy| F[PaperFeed]
    F --> S[Simulated<br/>fills]
    F ==> I[Inbox]
    I ==> C[Core]
```

- **One is down**: The rows of the other one are the first copies then, so nothing has to be switched over. Without `--live`, a is cut for a while to show this.
- **Old rows**: A quote that arrives after a newer one is dropped too. A trade that one connection skipped is passed on when the other one delivers it.
- **OKX closes a connection**: It says so 60 seconds ahead. The connection is then replaced while the other one delivers rows, a at once and b 20 seconds later, [as in the collector](collecting.md#one-connection-drops).
- **One is silent**: `tp paper` replaces a connection on which nothing arrives for 10 seconds, or no data for 10 minutes. It does not compare the two. That one of them is behind the other, or that only one of its streams stopped, is noticed [by `tp run` only](collecting.md#something-is-wrong).
- **No valid quote**: After both were down, or when one side of the book is empty, nothing is filled from the last quote. Fills go on with the next valid one.

Each thread decodes its own messages. Only the merge is under one lock, from the check of a message's number until its rows are in the feed, so the rows reach the core in the order in which they were merged. All times are those of the system clock (`SystemTime::now()`), which can jump when it is corrected.

The collector stores market data by [the same rule](collecting.md#one-connection-drops).

### In your own program

To run a strategy in a program with other parts, build a `tp_runtime::Node` as in [`paper.rs`](../crates/cli/src/paper.rs). `Node` combines strategies, order engines and the ledger, and handles one input at a time.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 22, "rankSpacing": 34, "subGraphTitleMargin": {"bottom": 16}}}}%%
flowchart TD
    M[Market data] --> S
    V[Responses<br/>and fills] ---> E
    subgraph node [Node]
        S[Strategies] -->|orders| E[Order engines]
        E -->|updates| S
        E -->|fills| L[Ledger]
    end
    E -->|first| J[(Order<br/>journal)]
    E --->|then| G[Gateway]
```

| `Input` | Content |
|---|---|
| `Market(record)` | Market data |
| `Venue(venue, event)` | Responses and order events from the exchange |
| `Time` | Time has passed. Send it at `Core::next_deadline()` |
| `Operator(venue, op)` | Operator command (`Halt`, `Resume`, `AdoptOutside`). See [What blocks an order](order-engine.md#what-blocks-an-order) |

`Node::run` takes inputs from a `tp_runtime::Inbox`. Send `Market` through the `FeedSender` of each market data thread, and everything else through an `EventSender`, which [goes first](order-engine.md#under-a-burst-of-market-data). `run` handles `Time` by itself.

`Node` writes each journal line to the file before it sends the request after it, and does not wait for the disk. A thread of `OrderLog` flushes the file 0.1 seconds after a write. A crash of the process loses nothing. If the power fails, the lines since the last completed flush can be lost, and the engine then learns about those orders only from the exchange, see [the machine fails](order-engine.md#the-machine-fails). If a flush fails, the next line returns the error and the node stops. How long this takes: [How fast it is](order-engine.md#how-fast-it-is).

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
