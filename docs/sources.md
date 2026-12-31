# Data that no exchange streams

English | [한국어](ko/sources.md)

`tp fetch` requests data about days that have ended, checks it and stores it next to the market data. Two sources are included: how much of USDT and USDC was issued and redeemed on Ethereum, and the euro reference rates of the European Central Bank. This page shows how to run it, how each source is checked, and [how to add another one](#adding-a-source).

It is a process of its own, apart from [`tp run`](collecting.md). A node that does not answer, or a source that needs a restart, never holds up the market data.

## Configuration

```toml
# sources.toml
root = "data"                          # can be the same as in tp.toml

# [alerts]                             # as in tp.toml, to get alerts on a phone

[[sources]]
kind = "token_supply"
tokens = ["USDT", "USDC"]
rpc = "https://ethereum.example.com"   # or ETH_RPC_URL in the environment

[[sources]]
kind = "fx_rates"
currencies = ["USD", "KRW"]
```

| Key | Default | Description |
|---|---|---|
| `root` | | Directory for all data, in the layout of [Data format](data-format.md) |
| `sources.kind` | | `token_supply` or `fx_rates` |
| `sources.from` | The day before the first start | First day to store, such as `"2026-01-05"` |
| `sources.tokens` | | For `token_supply`: `USDT`, `USDC` or both |
| `sources.rpc` | `ETH_RPC_URL` | For `token_supply`: address of an Ethereum node. Use the variable if the address has a key in it |
| `sources.requests_per_second` | `1` | For `token_supply`: the limit of that node |
| `sources.currencies` | | For `fx_rates`: currencies as the ECB writes them. The file that is read has the last 90 days, so `from` cannot be earlier |
| `sources.url` | The ECB | For `fx_rates`: another address without a path |

```sh
tp fetch --config sources.toml                    # every day once it has ended, until it is stopped
tp fetch --config sources.toml --once             # every day until yesterday, for example from cron
tp fetch --config sources.toml --day 2026-01-05   # only this day
```

Start only one `tp fetch` for each `root`. It writes its [alerts and failures](collecting.md#seeing-how-it-goes) to `sources/` in that directory, and with `[alerts]` it [sends the alerts](collecting.md#alerts-on-a-phone) too. Days that are missing are tried again every 10 minutes. It is an alert if requests still fail 6 hours after the end of the day, or if the source has not published the day 5 days later.

`tp status` shows each day below the market data:

```text
source         day         rows  check
ecb EUR        2026-01-05     3  ok: no rate moved more than 20% since 2026-01-02
ethereum USDC  2026-01-05   560  ok: the events add up to the change of the total supply
ethereum USDT  2026-01-05     5  ok: the events add up to the change of the total supply
```

## How a day is made

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 24, "rankSpacing": 30}}}%%
flowchart LR
    S[Source] -->|what to ask| F[Requests within<br/>the rate limit]
    F -->|answers as<br/>received| J[(Raw<br/>answers)]
    J --> S
    S -->|rows| C{Check}
    C --> P[(Parquet and<br/>result of the check)]
```

The source looks at the answers so far and says what to ask next, until it has everything. Each answer is written to the [raw data](data-format.md#layout) before it is used. After an interruption, only the requests without an answer are made. The rows are always built from the stored answers, so a day can be built again without any request:

```sh
tp fetch --config sources.toml --day 2026-01-05 --rebuild
```

A day whose check fails is stored with that result, raises an alert, and is requested again from the start.

The raw answers are small and are never deleted. The [replica](collecting.md#what-happens-to-a-finished-day) of `tp run` does not include them or the files made from them.

Code: [`fetch.rs`](../crates/sources/src/fetch.rs).

## Stablecoin supply

New USDT and USDC come into being when their issuer calls the contract, and disappear the same way. Each time, the contract writes an event to the blockchain. `token_supply` reads these events from a node, decodes them, and stores [one row for each](data-format.md#token_supply).

| Token | Adds to the supply | Takes from it |
|---|---|---|
| USDT | `Issue` | `Redeem`, `DestroyedBlackFunds` (the tokens of a blocked account) |
| USDC | `Mint` | `Burn` |

- **Only final blocks.** The newest blocks of a chain can still be replaced. A day is made once the node says that its last block is final, usually about 15 minutes after midnight UTC.
- **Blocks of a day.** A node finds blocks by number, not by time. Blocks are at least 12 seconds apart, so a few guesses lead to the first block of a day. It counts as found only when the block before it is from the day before.
- **Limits of the node.** Events are requested for 1,000 blocks at a time. If the node allows fewer, the range is halved until it answers.
- **Check.** The contract also keeps the total supply. It is requested for the last block before the day and the last block of the day, and the events have to add up to the difference, to the last millionth of a token. An event that the node left out does not go unnoticed.

The total supply has tokens in it that nobody can trade yet: Tether issues USDT in large amounts and keeps them in an account of its own until somebody buys them. The balance of that account at the end of the day is stored too, so the supply that is really out there is the total supply minus this balance. `tp sql` has a view with one row for each token and day:

```sql
SELECT day, token, issued, redeemed, supply, supply - issuer_holds AS sold FROM token_supply_days;
```

For USDC no such account is included, so `issuer_holds` is null.

The check needs a node that still knows the total supply just before the day, more than 24 hours earlier. Many nodes keep such old state only for the last 128 blocks, less than half an hour. One that keeps all of it is called an archive node. With any other node, the rows are stored as `not checked`.

Code: [`token_supply.rs`](../crates/sources/src/token_supply.rs).

## Exchange rates

The ECB publishes the price of one euro in about 30 currencies once on each working day. `fx_rates` stores [one row for each currency](data-format.md#fx_rates) in the configuration. A weekend or holiday is stored without rows, so it is not mistaken for a missing day.

A holiday is known only once later rates are out. Until then, the day waits. The check compares each rate with the one before it. If one moved by more than 20%, the day fails.

Code: [`fx_rates.rs`](../crates/sources/src/fx_rates.rs).

## Adding a source

A source implements one trait:

```rust
pub trait Source {
    /// Its table, and the names under which it is stored
    fn id(&self) -> &SourceId;

    /// What to do next, given the answers so far
    fn plan(&self, day: UtcDay, answers: &Answers) -> Result<Plan, String>;
}

pub enum Plan {
    Ask(Vec<String>),   // make these requests
    NotYet(String),     // the source does not have the whole day yet
    Done(SourceRows),   // the rows, and the result of their check
}
```

1. Describe the table in [`table.rs`](../crates/schema/src/table.rs), with the unit of each column.
2. Write `plan`. [`fx_rates.rs`](../crates/sources/src/fx_rates.rs) is a short example with a single request. The same answers have to give the same plan, so it must not look at the clock.
3. Choose a check that does not depend on the same answer, such as a total that somebody else counted. If there is nothing to compare with, return `Check::NotPossible`.
4. Add it to [`sources.rs`](../crates/cli/src/sources.rs), where the configuration becomes a list of sources, and give it a view in [`sql.rs`](../crates/cli/src/sql.rs).

Rate limit, retries, raw answers, Parquet files, `tp status` and `tp verify` need no code. The [tests](../crates/sources/tests) run against a [simulated node and a simulated central bank](../crates/sources/src/simulated.rs), which know what really happened.

## Next steps

- [Data format](data-format.md#token_supply): columns of the tables
- [Collecting around the clock](collecting.md): market data
