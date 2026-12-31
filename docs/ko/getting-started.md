# 시작하기

[English](../getting-started.md) | 한국어

`tp demo`를 실행하고 결과를 살펴봅니다. 먼저 `tp`를 [설치](installation.md)하세요.

## 1. 데모 실행

```console
$ tp demo
```

데모는 모의 거래소 두 곳에서 2026-01-05의 시세를 받아 저장하고, 예제 전략을 백테스트하고, 결과를 검사합니다. 약 10초가 걸리며 결과는 `demo-out/`에 저장됩니다.

```text
demo-out/
  journal/      수신한 그대로의 원본 메시지
  store/        Parquet 데이터, 공백 기록, 매니페스트
  replica/      끝난 날의 복사본. 원래는 다른 디스크에 둠
  books/        별도로 수집한 두 시간 분량의 호가창
  replay.txt    두 거래소를 시간순으로 합친 1분 요약
  report.json   검사 결과
```

## 2. 빠진 데이터 확인

`tp status`는 날짜별로 데이터가 얼마나 온전한지 보여 줍니다. 데모는 일부러 연결을 끊고, 메시지를 누락시키고, 수집기를 강제 종료합니다. `tp incidents`는 이런 장애가 하루 데이터에 어떤 영향을 줬는지 보여 줍니다.

```console
$ tp incidents --venue binance_usdm --day 2026-01-05
from       for  what                      trades missed   recovered  quotes
03:24:59  3.6s  no connection                         1   1 in 0.1s  none for 7.6s
14:20:57  7.3s  collector restarted                   4   4 in 0.1s  none for 14s
17:24:59   11s  trades skipped (BTCUSDT)             13  13 in 0.1s  complete
3 incidents. Another 59 times, one of two connections was gone while the other one was up.
```

놓친 체결은 모두 번호로 다시 요청해 저장했습니다. 호가는 다시 요청할 수 없습니다. 각 열의 의미는 [명령](cli.md#tp-incidents)에 있습니다.

## 3. 데이터 읽기

Python(`pip install pandas pyarrow`)에서는 매니페스트에서 파일 경로를 찾아 읽습니다. 종목마다 파일이 하나씩 있습니다. 가격은 10⁻⁹, 수량은 10⁻⁸ 단위의 정수이므로 먼저 단위로 나누세요.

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

Rust에서는 `Catalog`와 `day_events`를 씁니다. 저장소에서 예제를 실행해 보세요.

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

## 4. 파일 검사

`tp verify`는 저장한 모든 파일을 매니페스트의 sha256과 비교합니다.

```console
$ tp verify
85 files checked, 0 days with mismatches
```

## 다음 문서

- [전략 작성](strategies.md): 직접 만든 전략을 백테스트하기
- [명령](cli.md): 실제 시세 수집과 페이퍼 트레이딩
- [상시 수집](collecting.md): 수집기를 상시 실행하기
- [데이터 형식](data-format.md): 테이블의 열과 파일 배치
