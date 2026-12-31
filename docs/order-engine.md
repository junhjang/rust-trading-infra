# Order engine

English | [한국어](ko/order-engine.md)

The order engine sits between your strategies and one exchange account. It sends their orders, follows each order to its end, and keeps a position for each strategy. [Backtests](backtesting.md) and [paper trading](live.md) run the same engine.

What you can rely on:

- **No order is forgotten when the process crashes.** An order is written to the journal file before it is sent. After a crash of the process, the engine knows every order that may be at the exchange. If the whole machine fails, the lines since the last completed flush to the disk can be missing, see [below](#the-machine-fails).
- **No order is sent twice.** If a response is missing, the engine asks the exchange about the order. It does not send it again.
- **No new orders while the account is unknown.** After every connect and restart, the engine first compares its fills and positions with the exchange.
- **Every fill counts once**, even if messages arrive twice or in the wrong order. An order is closed only when all of its fills have arrived.
- **Strategies stay apart.** Each has its own position, and none can cancel the orders of another.
- **Every funding payment counts once**, also if the engine was away when it was charged. Each strategy pays for the position it held at that time.

To check this yourself, run `cargo test --release -p tp-backtest --test chaos`. It plays 200 random scenarios with lost responses, disconnects and crashes, also around funding times, and compares the result with the simulated exchange. [Tests](#tests) names the tests for each rule.

The times on this page are the defaults of `EngineConfig::new`, unless the text says otherwise.

## An order

```mermaid
stateDiagram-v2
    [*] --> Unconfirmed: passes the checks
    Unconfirmed --> Live: seen at the exchange
    Unconfirmed --> Closed: rejected or<br/>never arrived
    Live --> Closed: ended, and all<br/>fills are here
    Closed --> [*]
```

| State | Meaning | In [`OrderRecord`](../crates/execution/src/book.rs) |
|---|---|---|
| Unconfirmed | In the journal, and sent unless the process crashed right then. The exchange may or may not have it | `confirmed` is false, `closed` is `None` |
| Live | It has reached the exchange. Its end or some of its fills are still to come | `confirmed` is true, `closed` is `None` |
| Closed | It has ended | `closed` has the time and the final status |

An order becomes live as soon as anything shows that the exchange has it: the response, the answer to a query, a report, the list of open orders or a fill. It is closed with one of these statuses:

- `Filled`: the whole quantity has filled.
- `Canceled`, `Expired`, `Rejected`: the exchange reported this end, and all fills that it counted have arrived.
- `Rejected`, straight from unconfirmed: the exchange refused the order.
- `NotPlaced`: the request has expired, and the exchange does not know the order.

A cancel is not a state but a mark on an open order (`cancel_wanted`). The engine sends the cancel once the order is live, and again every 2 seconds until the order is closed. If the exchange finds nothing to cancel, the engine asks how the order ended.

Every change is a line in the [order journal](data-format.md#order-journal). [Order updates](strategies.md#order-updates) tell the strategy when its order becomes live, fills and closes.

## The link to the exchange

```mermaid
stateDiagram-v2
    [*] --> Down
    Down --> Reconciling: connected
    Reconciling --> Up: account compared
    Reconciling --> Down: disconnected
    Up --> Down: disconnected
```

| State (`Link` in [`engine.rs`](../crates/execution/src/engine.rs)) | New orders | What the engine does |
|---|---|---|
| Down | Refused | Sends nothing |
| Reconciling | Refused | Asks about unconfirmed orders, sends the cancels that are still wanted, and requests a snapshot every 2 seconds until one arrives |
| Up | Accepted, with the exceptions below | Requests a new snapshot every 60 seconds, or after 2 seconds if fills are missing or a position newly differs |

A snapshot has the open orders, the positions and the latest fills of the account. The engine adds the fills it missed, asks about live orders that are no longer in the list, and compares the positions. If one differs, the link still goes up, and only that symbol is blocked. The engine ignores a snapshot that it requested before the last connect, and one that is older than the last one it used. It also skips fills that are older than the book remembers (6 hours before the last snapshot it used), because it counted them already.

## Funding

Perpetual contracts charge or pay funding to every open position at the funding times of the exchange. The exchange tells the engine about each payment (`VenueEvent::Funding`), and it is also listed in the snapshot (`AccountSnapshot::fundings`), so one that came while the engine was disconnected or dead is found at the next reconciliation. A payment is known by its symbol and exchange time. A new one becomes a `funded` line in the journal and an `Action::Funded`, and the ledger charges it. One that is known already, or older than the book remembers, is dropped.

The engine does not look at strategies: the payment is for the position of the whole account. The ledger divides it. Each strategy pays `per_coin` times the position that its own fills gave at the time of the payment. A fill that arrives later than a payment it preceded changes what the strategy paid, and a fill at the same exchange time as the payment counts after it. As `per_coin` is fixed by the exchange, the payments of all strategies add up to that of the account without a remainder. A payment for a position that no strategy owns is journaled and charged to nobody. If strategies hold opposite positions that net to zero, the exchange charges nothing and tells nothing, so the ledgers do not show funding either.

Funding is part of a strategy's P&L (`Account::funding`, `equity`). It is not part of `realized()` or of `round_trips`. Positions are valued at the mid price of the quotes, and not at the mark price.

## What blocks an order

[Writing a strategy](strategies.md#order-updates) lists every reason for which the engine refuses an order. A refused order is not sent and not kept for later. Three of the reasons need more explanation:

- **`RateLimited`** comes before the limit is used up, but the count starts at zero after a restart, so the first window may be used more than the engine thinks. What is left must be enough for this order, for a cancel of every open order including this one, and for one extension of the [dead man's switch](#the-connection-drops).
- **`PositionMismatch`** blocks all new orders of one symbol, even `reduce_only` orders. While the two positions differ, the engine cannot tell which one is right. The missing fill may be the one that closed the position, and then an order meant to reduce it would open a new one. After `Halted`, the positions are known, so orders that reduce them are safe. The block ends when the missing fill arrives or a snapshot matches, or when the operator accepts the difference with `AdoptOutside`, which then belongs to no strategy. Until then, and while the fills of an order are still unknown, every snapshot asks for the fills since the last one that left nothing open, for up to 6 hours. After a restart, it asks only for those since the last snapshot. The position and the fills of the exchange can be apart for a moment, so a symbol that newly differs is checked again after 2 seconds. If it still differs, the next checks come every 60 seconds, to save requests.
- **`Halted`** follows the operator command `Halt`, which also cancels all open orders. Only `reduce_only` orders are accepted from then on. `reduce_only` is about the position of the strategy that sends the order. If two strategies hold opposite positions, one of them closing its own moves the position of the account away from zero, and the sum of all strategies still equals it. So the order does not carry the exchange's reduce-only flag, which looks at the whole account and would refuse it. A restart does not end this, only `Resume` does.

None of them blocks a cancel. A strategy can cancel its open orders at any time, and the request goes out as soon as the link and the rate limit allow it.

## When something breaks

### A response is lost

```mermaid
%%{init: {"sequence": {"width": 90, "actorMargin": 24, "diagramMarginX": 4, "mirrorActors": false}}}%%
sequenceDiagram
    participant S as Strategy
    participant E as Order engine
    participant X as Exchange
    S->>E: order
    E->>X: order, valid for 5 s
    X--xE: response lost
    Note over E: after 2 s
    E->>X: do you have it?
    X->>E: not found
    Note over E: it may still be on its way
    Note over E: after 5 s
    E->>X: do you have it?
    X->>E: not found
    E->>S: closed, never placed
```

| Time | What happens |
|---|---|
| 0 s | The order goes to the journal, then to the exchange. The request is valid for 5 seconds, and the exchange must drop it if it arrives later |
| 2 s | There is no response, so the engine asks about the order, every 2 seconds until there is an answer |
| Until 5 s | The answer "not found" proves nothing, because the request may still be on its way. The engine asks again 1 second later |
| After 5 s | The answer "not found" is final. The order is closed as `NotPlaced`, and the strategy decides whether to place a new one |

Both times are read on the clock of the exchange: it drops the request by its own clock, and "not found" comes with its time. A difference between the two clocks makes the 5 seconds longer or shorter, but "not found" after them stays final. If an answer has no exchange time, the adapter gives an earlier one that it knows, such as that of the last message.

If the exchange has the order, it becomes live and goes on as usual.

### The connection drops

The engine refuses new orders and sends nothing. Open orders stay at the exchange, so there is a dead man's switch: while it is connected, the engine tells the exchange every 10 seconds to cancel all orders of the account 30 seconds later, with or without open orders, so that time is never close when an order arrives. Once these messages stop, the exchange cancels the orders by itself. If an exchange cannot do this, set `dead_man_ns` to `None`. Open orders then stay there until the engine is back.

After the reconnect, the link is reconciling, and the snapshot brings the fills of the time in between.

### The process crashes

After the restart, the engine is built again from the journal and has the same orders, positions and halt as before. Then it connects, and everything goes on as after a disconnect. An order that was sent just before the crash is unconfirmed, so the engine asks about it.

```mermaid
%%{init: {"sequence": {"width": 90, "actorMargin": 24, "diagramMarginX": 4, "mirrorActors": false}}}%%
sequenceDiagram
    participant J as Journal
    participant E as Order engine
    participant X as Exchange
    E->>J: order 7
    E->>X: order 7
    Note over E: crash and restart
    J->>E: all orders and fills
    E->>X: do you have order 7?
    E->>X: orders, positions, fills?
    X->>E: order 7 is open
    X->>E: snapshot of the account
    Note over E: compares, then accepts<br/>new orders again
```

If the crash cut off the last line of the journal, that line is removed. `Node` writes a line to the file before it sends the request after it, so nothing was sent for a cut-off line. If any other line is damaged, the journal is not loaded, and there is an error.

### The machine fails

After a write, a line is in the memory of the operating system, and a crash of the process does not lose it. `Node` does not call `sync_data` for it: a thread of `OrderLog` does, 0.1 seconds after a write, and again 0.1 seconds after the next write that follows. Only for a halt and its end does `Node` wait until `sync_data` is done, so trading does not go on by itself after a restart. If the power fails or the operating system crashes, the lines since the last completed call can be missing, and requests for them may already be at the exchange. How much time that is depends on how long the disk takes. The directory is not flushed when a new journal file is created, so on some file systems a file that was created shortly before can be missing as a whole.

The engine does not know such an order, and finds it only through the exchange:

- An order that is still open is reported once as "open at the exchange but not in the journal". The engine does not cancel it and does not tell any strategy.
- A fill of such an order is reported as "fill of an order that this engine did not place" and counted in the position that belongs to no strategy. The position matches the exchange, so trading goes on, but the strategy does not see the fill in its own position.

In both cases the strategy does not know the order, so it can place the same order again and buy twice. Watch for these two alerts after a power failure, and close the order or the position yourself. A write error stops the node at once, and a failed `sync_data` stops it at the next line.

On some file systems, lost parts of the file are full of zeros. If whole lines follow them, the start fails with `order journal line N is damaged`: delete the file from line N on, and start again. Zeros at the end of the file are cut off by themselves.

### Something does not fit

| What happens | What the engine does |
|---|---|
| The exchange answers 429 | Alerts, and sends nothing until the time that the exchange names or until the next window. New orders are refused. Other requests wait, and cancels go first |
| An order has ended, but fills are missing | Keeps it live and requests a snapshot within 2 seconds, also if an older snapshot answer arrives meanwhile |
| A position differs from the journal | Alerts and blocks the symbol |
| A fill of an order that the engine did not place | Alerts and counts it in a position that belongs to no strategy |
| A report of an order that the engine did not place | Alerts once and leaves the order alone |
| A fill of an order that is already closed | Alerts, corrects the position and tells the strategy |
| An order that was live is refused or not found | Alerts and asks again |
| An order that was refused or not found is open after all | Alerts and cancels it. Its strategy gets `Accepted`, the fills until then and a second `Closed` |
| The exchange counts more fills of a closed order than have arrived | Requests a snapshot within 2 seconds |

## How fast it is

```sh
cargo run --release -p tp-runtime --example latency
```

The example feeds 100,000 raw OKX messages, after 20,000 that are not counted, one after the other through the decoder, the normalizer, a strategy, the order engine and the journal, which is a real file. Every message gives one order, and the gateway answers with a fill. The time runs from the message in memory to the request handed to the gateway. Not included are the network, TLS and the socket, and also not the inbox, the merging of two connections (`LineArbiter`), the recording of inputs and delays (`InputLog`, `Meter`) and reading the system clock.

An order takes a few microseconds, and more than half of that is writing to the journal file. This is while orders follow each other without a pause. With pauses between them, the core sleeps, and the same work takes tens to hundreds of microseconds: the caches are cold, and the system may run the thread on a slower CPU at a low clock. Writing to the journal is still the largest part. Each message starts after the one before is done, so waiting behind a slow order is not included. It depends on the machine, so measure it on yours. Some orders take longer because of the flush to the disk, above all on macOS ([before you use it](#before-you-use-it)).

This is a benchmark. What a run with an exchange took, with the way there and back, is what [`tp latency`](latency.md) shows.

To try other loads, pass the number of orders and the pause between messages in microseconds, such as `-- 30000 1000`. The example does not sleep during the pause, so the CPU stays awake. For the times with a core that sleeps, use `tp paper` and [`tp latency`](latency.md). [`--spin-ms`](cli.md#tp-paper) can keep the core of `tp paper` awake.

## Under a burst of market data

```sh
cargo run --release -p tp-cli -- burst
```

When the market moves, quotes can arrive faster than the core handles them. They wait, and everything that belongs to an order goes past them:

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 20, "rankSpacing": 36}}}%%
flowchart LR
    X[Exchange<br/>adapter] --> EV
    O[Operator] --> EV
    M1[Market data<br/>thread 1] --> Q1
    M2[Market data<br/>thread 2] --> Q2
    subgraph inbox [Inbox]
        EV[Events]
        Q1[Ring buffer,<br/>spill queue]
        Q2[Ring buffer,<br/>spill queue]
    end
    EV ==>|first| C[Core]
    Q1 -->|then| C
    Q2 -->|then| C
```

- **Order**: The core takes due timers first, then events (answers, fills, operator commands), then market data. After 32 events in a row, one waiting record of market data gets through, so neither side starves. Events stay in the order they were sent. Apart from that one record, market data that is pushed after an event was sent does not get ahead of it.
- **Several market data threads**: The market data of one thread stays in its order. Between threads, the core compares the first records that it sees at that moment and takes the one that was pushed first. This is not one order for all threads: a record that becomes visible a moment later can be older. The core does not wait for it, because that would hold up everything else. `tp paper` has two such threads, but [merges them](live.md#two-connections) before the inbox, so they use one ring buffer.
- **Nothing is dropped**: A ring buffer is lock-free and has one sender and one receiver. When it is full, records go to a spill queue behind it until the core has caught up, so the thread does not wait for room. The spill queue has a lock, which both sides hold for a short time only. It has no limit: memory grows for as long as market data comes faster than the core handles it.
- **Orders on market data**: An order that a strategy places because of a quote is as late as that quote. Only orders that follow from an event or a timer go past the waiting quotes.
- **Recording**: Whatever order the inbox hands inputs over in, `Node::turn` is the only way into the core, and it records each input right before the core handles it, with the same time. So the file of recorded inputs is the order of handling, not the order of arrival, and [`tp rerun`](cli.md#tp-rerun) gives the same journal.

[`tp burst`](cli.md#tp-burst) is a load test of this. Several threads keep hundreds of thousands of quotes waiting. The quotes are made in memory, so there is no socket, no TLS and no JSON to decode. A mock exchange in the same process fills every order at once, and the strategy answers each fill with the next order. It does not act on the quotes, whose orders would be as late as the quotes. It measures three times:

| Row | From | To |
|---|---|---|
| `quote` | A market data thread sends the quote | The core takes it |
| `fill` | The mock exchange sends the fill | The core takes it |
| `order` | The mock exchange sends the fill | The next order is handed to the gateway. The ledger, the strategy, the checks of the order engine and the journal are included |

Quotes wait for a long time. With the default settings and on an otherwise idle machine, the p99 of `order` is under a millisecond, and single orders can take some milliseconds. One possible reason is the flush to the disk, which a write may have to wait for ([before you use it](#before-you-use-it)). There is no network and no real exchange in this, and it depends on the machine.

On Linux, `--core-cpu` and `--feed-cpus` keep the core and the market data threads on CPUs of their own, and `--shared-cpus` keeps all other threads of `tp` away from them. `tp paper` has the same options. Other systems run without.

## Before you use it

- The engine relies on three things: the exchange drops expired requests, "not found" means that the order never existed, and a snapshot shows the account at one point in time. See [Adding an exchange](live.md#orders).
- A `write` to a file can wait while the same file is flushed to the disk. This is most noticeable on macOS, and depending on the file system it happens on Linux too. On macOS, an order that meets a flush takes some milliseconds, and in rare cases more than 10. The flush starts 0.1 seconds after a line, so this happens only if another order was sent shortly before. A longer `FLUSH_EVERY` in [`log.rs`](../crates/execution/src/log.rs) delays fewer orders and puts more lines at risk in a power failure.
- The engine has no clock, files or sockets. It returns a list of actions, and `tp_runtime::Node` carries them out in order. Without `Node`, write each line to the journal before the request after it.
- If the exchange says "not found" about a live order, the order stays open. The engine asks again after 1 second, with an alert each time, and no command closes the order.
- While the link is up, new orders are accepted even if the exchange no longer answers snapshot requests. The engine repeats the request every 2 seconds.
- The time of a snapshot (`as_of`) is compared only with that of the last one used. If the exchange answers a request made after a reconnect with a state from before the disconnect, the link goes up, and fills from the time in between can be missing until the next snapshot. An adapter must not pass on such an answer.
- The room for cancels is checked when an order is accepted, but not set aside. Queries and snapshots use the same limit, so a cancel may have to wait for the next window. The dead man's switch is not extended during such a wait.
- Closed orders are forgotten 6 hours after they were closed, and fills and payments once they are 6 hours older than the last snapshot, which cannot be changed. From then on, an order ID can be used again, and a fill that is older than that is ignored. The ledger of a `Node` keeps the fills and payments of the same time and only the sums of older ones. A backtest keeps them all for its round trips. `OrderIds::random` gives every process its own IDs.
- Liquidations and auto-deleveraging are not handled. Their fills come as fills of orders that the engine did not place: there is an alert, the position counts as outside the strategies, and the strategies keep their shares.

## Tests

Most rules have a test in [`engine.rs`](../crates/execution/tests/engine.rs), which feeds events to the engine one by one. Run them with `cargo test -p tp-execution`.

| Rule | Tests |
|---|---|
| Journal first | `the_intent_is_logged_before_the_order_is_sent`, and in [`node.rs`](../crates/runtime/tests/node.rs) `every_send_comes_after_the_append_of_the_lines_before_it` |
| Order events first, nothing dropped | In [`tp-inbox`](../crates/inbox/src/inbox.rs) `events_are_taken_before_market_data_that_came_earlier`, `market_data_gets_through_between_many_events`, `an_event_overtakes_market_data_that_the_same_thread_pushed_after_it`, and in [its tests with threads](../crates/inbox/tests/inbox.rs) `two_threads_keep_the_order_through_the_spill`, `every_feed_keeps_its_own_order_among_others`, `no_wake_up_is_lost` |
| Recorded in the order of handling | In [`node.rs`](../crates/runtime/tests/node.rs) `inputs_are_recorded_in_the_order_they_were_handled`, `the_order_of_arrival_would_give_another_journal`, `a_run_fed_by_several_threads_gives_the_same_journal_again` |
| Never sent twice | `an_unanswered_order_is_looked_up_and_never_sent_again`, `an_id_is_one_order` |
| Reconcile first | `nothing_is_placed_before_the_account_is_reconciled`, `a_snapshot_asked_before_the_reconnect_does_not_open_the_gate`, `a_snapshot_without_an_answer_is_requested_every_2_seconds_after_a_reconnect`, `a_snapshot_older_than_the_last_one_does_not_open_the_gate_and_is_requested_again` |
| Fills count once | `the_same_fill_counts_once_and_order_of_arrival_does_not_matter`, `fills_of_two_symbols_may_have_the_same_number` |
| Closed after all fills | `a_close_that_overtakes_its_fills_waits_for_them`, `an_order_that_ended_while_we_were_away_is_looked_up` |
| Cancels | `a_cancel_waits_until_the_order_is_known_to_exist_and_is_retried` |
| Strategies apart | `a_strategy_cannot_touch_what_is_not_its_own`, `a_reducing_order_counts_every_order_already_out_on_its_side`, `a_strategy_can_close_its_share_while_another_one_holds_the_opposite` |
| Rules of the symbol | `orders_the_venue_would_reject_are_not_sent`, `a_rest_below_the_minimum_can_be_closed` |
| Rate limit | `new_orders_always_leave_room_to_cancel_everything`, `a_429_holds_requests_back_and_cancels_go_first_when_it_lifts`, `requests_that_waited_for_the_limit_are_not_sent_while_disconnected`, `a_venue_without_a_verified_limit_is_refused_at_startup` |
| Position mismatch | `an_unexplained_position_blocks_the_symbol_until_a_person_adopts_it`, `a_position_that_the_exchange_does_not_know_is_a_mismatch`, `a_fill_at_the_time_of_the_snapshot_is_part_of_it`, `fills_newer_than_the_snapshot_are_not_a_mismatch`, `a_position_from_elsewhere_that_is_closed_ends_the_mismatch`, `fills_that_explain_the_difference_end_the_mismatch`, `a_position_that_is_behind_for_one_snapshot_blocks_for_2_seconds`, `a_position_that_is_ahead_for_one_snapshot_blocks_for_2_seconds`, `a_mismatch_that_stays_is_checked_once_after_2_seconds_and_then_every_60`, `only_cancels_pass_while_the_position_differs` |
| Funding | `the_same_funding_twice_is_logged_once`, `funding_settled_while_disconnected_is_found_at_reconciliation`, `a_payment_that_nobody_owns_is_logged_and_changes_no_position`, `a_journal_from_before_funding_still_loads`; in [`funding.rs`](../crates/portfolio/tests/funding.rs): `funding_of_all_strategies_sums_to_the_accounts_exactly`, `a_fill_that_arrives_late_changes_the_funding_it_preceded`; in [`node.rs`](../crates/runtime/tests/node.rs): `a_restarted_core_has_the_same_funding_in_its_ledger` |
| Orders from elsewhere | `a_fill_of_an_order_from_elsewhere_belongs_to_no_strategy`, `an_order_from_elsewhere_is_left_alone_and_reported_once` |
| Answers that do not fit | `a_fill_after_the_end_of_an_order_still_corrects_the_position`, `a_live_order_that_the_exchange_denies_stays_open_and_is_queried`, `an_order_that_is_open_after_it_was_refused_is_canceled`, `fills_of_an_order_that_was_closed_as_refused_are_fetched_within_2_seconds`, `not_found_is_final_by_the_clock_of_the_exchange` |
| Halt | `halting_cancels_everything_and_lets_positions_shrink` |
| Dead man's switch | `the_dead_man_is_extended_for_as_long_as_the_link_is_up`, `no_order_is_sent_close_to_the_time_that_the_exchange_has`, `the_switch_is_set_again_right_after_a_reconnect_without_orders` |
| Forgotten after 6 hours | `a_closed_order_is_forgotten_6_hours_later_by_the_clock_that_closed_it`, `a_fill_that_comes_again_after_hours_counts_once`; in [`node.rs`](../crates/runtime/tests/node.rs): `a_node_keeps_only_the_fills_that_a_late_one_can_still_come_before` |
| Crash | `an_order_sent_just_before_the_crash_is_found_after_it`, `restart_gives_exactly_the_state_that_was_running` |
| Damaged journal, in [`log.rs`](../crates/execution/src/log.rs) | `a_torn_tail_is_cut_and_writing_continues_after_it`, `a_broken_line_in_the_middle_is_an_error` |
| Crash with a journal on disk, in [`node.rs`](../crates/runtime/tests/node.rs) | `a_node_killed_after_sending_comes_back_and_does_not_buy_twice` |
| Lines lost with the machine, in [`node.rs`](../crates/runtime/tests/node.rs) | `a_fill_of_an_order_whose_line_was_lost_is_reported_and_counted_outside`, `an_open_order_whose_line_was_lost_is_reported` |
| Syncing the journal, in [`log.rs`](../crates/execution/src/log.rs) | `a_line_is_in_the_file_when_append_returns`, `a_failed_sync_is_returned_by_a_later_append`, `a_failed_sync_is_returned_when_finishing`, `dropping_the_log_waits_for_the_sync_of_the_last_line` |
| All together, in [`chaos.rs`](../crates/backtest/tests/chaos.rs) | `after_any_bad_day_our_books_equal_the_venues` |

At the end of each scenario in `chaos.rs`, no order may be open or unknown on either side, and position, cash, fees and funding of every strategy must equal those of the exchange to the smallest unit. `CHAOS_RUNS=20000` runs more scenarios.
