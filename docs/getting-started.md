# Getting started

English | [한국어](ko/getting-started.md)

Run `tp demo` and explore what it produces. [Install](installation.md) `tp` first.

## 1. Run the demo

```console
$ tp demo
```

The demo collects market data for 2026-01-05 from two simulated exchanges, stores it, backtests example strategies and verifies the results. It takes about ten seconds and writes to `demo-out/`.

```text
demo-out/
  journal/      raw messages as received
  store/        Parquet data, gap records, manifests
  replica/      copy of the finished days, as on a second disk
  books/        order books of two hours, collected on their own
  replay.txt    one-minute summary of both exchanges, merged by time
  report.json   results of the checks
```

## 2. See what is missing

`tp status` shows how complete each day is. The demo cuts connections, holds back messages and lets the collector crash on purpose, and `tp incidents` shows what that did to a day:

```console
$ tp incidents --venue binance_usdm --day 2026-01-05
from       for  what                      trades missed   recovered  quotes
03:24:59  3.6s  no connection                         1   1 in 0.1s  none for 7.6s
14:20:57  7.3s  collector restarted                   4   4 in 0.1s  none for 14s
17:24:59   11s  trades skipped (BTCUSDT)             13  13 in 0.1s  complete
3 incidents. Another 59 times, one of two connections was gone while the other one was up.
```

All missed trades were requested by ID and are stored. Quotes cannot be requested again. [Commands](cli.md#tp-incidents) explains the columns.

## 3. Read the data

In Python (`pip install pandas pyarrow`), look up the file paths in the manifest. There is one file per symbol. Prices are integers in units of 10⁻⁹ and quantities in units of 10⁻⁸, so divide them first.

```python
import json, pandas as pd

root = "demo-out/store/"
manifest = json.load(open(root + "manifest/market/venue=okx/date=2026-01-05.json"))
paths = [root + f["path"] for f in manifest["files"] if f["table"] == "trades"]
trades = pd.concat(pd.read_parquet(p, dtype_backend="pyarrow") for p in paths)
trades["price"] = trades["price"] / 1e9
trades["qty"] = trades["qty"] / 1e8
trades["time"] = pd.to_datetime(trades["ts_recv"])
print(trades[["time", "symbol", "price", "qty", "aggressor"]].head(3))
```

```text
                           time         symbol    price    qty aggressor
0 2026-01-05 00:00:02.518688960  BTC-USDT-SWAP  42080.2  0.418       buy
1 2026-01-05 00:00:05.702828960  BTC-USDT-SWAP  42076.3   0.05      sell
2 2026-01-05 00:00:09.122684960  BTC-USDT-SWAP  42084.1  0.181       buy
```

In Rust, use `Catalog` and `day_events`. Run the example from the repository:

```console
$ cargo run --release -p tp-replay --example read_day -- demo-out/store 2026-01-05
binance_usdm BTCUSDT: 62799 trades, 95828 quotes, 17277 marks
binance_usdm XYZUSDT: 1575 trades, 9640 quotes, 17277 marks
binance_usdm: 13 gaps
okx BTC-USDT-SWAP: 47113 trades, 78319 quotes, 10076 marks
okx XYZ-USDT-SWAP: 1244 trades, 7837 quotes, 10076 marks
okx: 17 gaps

2026-01-05T00:00:00.002Z okx XYZ-USDT-SWAP mark price 0.256125
2026-01-05T00:00:00.002Z binance_usdm BTCUSDT mark price 42177.95
2026-01-05T00:00:00.002Z okx XYZ-USDT-SWAP funding rate 0.0000345701273178
2026-01-05T00:00:00.003Z binance_usdm XYZUSDT mark price 0.245845
2026-01-05T00:00:00.003Z okx BTC-USDT-SWAP funding rate -0.0000504600941337
```

## 4. Check the files

`tp verify` compares every stored file with the sha256 in its manifest:

```console
$ tp verify
85 files checked, 0 days with mismatches
```

## Next steps

- [Writing a strategy](strategies.md): backtest a strategy of your own
- [Commands](cli.md): collect live market data and trade on paper
- [Collecting around the clock](collecting.md): keep a collector running
- [Data format](data-format.md): table columns and file layout
