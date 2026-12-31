# 백테스트

[English](../backtesting.md) | 한국어

백테스트는 저장한 시세를 모의 거래소에 재생하면서 [전략](strategies.md)을 실행합니다. 주문 엔진과 손익 계산은 [페이퍼 트레이딩](live.md)과 같은 코드를 씁니다. `tp run`, `tp collect`, `tp demo`로 저장한 데이터나 합성 시세를 사용합니다.

```sh
tp demo        # 합성 시세로 하루를 만든다
tp backtest    # 저장한 날에 예제 전략을 실행한다
```

## 설정 비교

`tp backtest`는 `backtest.toml`에 있는 설정의 모든 조합을 기간 안의 모든 날짜에 실행합니다. 직접 만든 전략도 [코드 몇 줄](strategies.md#실행하기)이면 같은 방식으로 실행할 수 있습니다. [저장소의 파일](../../backtest.toml)은 이동평균 예제를 실행합니다. 명령은 현재 디렉터리에서 이 파일을 읽으며, [따로 내려받을](https://raw.githubusercontent.com/junhjang/rust-trading-infra/main/backtest.toml) 수도 있습니다. 데모의 시세는 무작위로 움직이므로 손익 자체에는 의미가 없습니다.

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

| 열 | 뜻 |
|---|---|
| `trades` | 진입 후 청산까지 끝난 포지션 수 |
| `won` | 그중 수수료를 뺀 뒤 이익인 비율. 펀딩비는 제외 |
| `P&L` | 수수료와 펀딩비를 뺀 손익. 아직 열려 있는 포지션도 포함 |
| `funding` | 전체 기간의 펀딩비 합계. 받았으면 음수. `P&L`에 이미 반영됨 |
| `per trade` | 청산한 포지션 하나당 평균 손익. 펀딩비는 제외 |
| `max drawdown` | 이전 최고점 대비 최대 하락 폭. 모든 날짜를 이어서 계산 |
| `Sharpe` | 하루 손익의 평균을 표준편차로 나누고 √365를 곱한 값. 이틀 이상 실행했을 때 표시 |

- 날짜별 호가 단위, 수량 단위, 최소 주문 금액은 저장한 데이터에서 읽습니다. `tp run`이 [하루에 한 번](collecting.md#종목-규칙) 받으며, 규칙이 없는 날은 그 이전의 마지막 규칙을 씁니다. 하루에는 한 가지 규칙만 적용하므로 장중에 바뀐 규칙은 다음 날부터 반영됩니다. 다른 방법으로 수집한 날이라면 `[instrument]`에 `tick`, `lot`, `min_notional`을 `tick = "0.1"`처럼 문자열로 지정하세요. 파일에 지정한 값이 저장된 값보다 우선합니다.
- 하루는 포지션 없이 시작하므로 UTC 00:00의 펀딩비는 내지 않습니다. 08:00이나 16:00처럼 그 뒤의 펀딩 시각에는 포지션이 있으면 냅니다. 자정까지 열려 있는 포지션은 호가의 중간값으로 평가합니다.
- 왕복 거래 지표(`trades`, `won`, `per trade`)에는 펀딩비가 포함되지 않습니다. 펀딩비는 거래가 아니라 시각에 따라 발생하기 때문입니다. `P&L`에는 포함되므로, 왕복 거래의 합과 `P&L`은 펀딩비와, 아직 열려 있는 포지션의 평가손익(수수료를 뺀 값)만큼 차이가 납니다.
- 날짜별로 독립적으로 실행하며, 모든 CPU 코어에 나눠 처리합니다.
- 완료된 실행은 `backtest-results.jsonl`에 추가하고 다시 실행하지 않습니다. 따라서 중단된 백테스트는 멈춘 지점부터 이어집니다. 파일에는 끝난 순서대로 기록되므로 순서가 매번 다릅니다. 설정, 종목 규칙, 저장한 데이터가 바뀌면 다시 실행합니다. 전략 코드를 수정했다면 이 파일을 삭제하세요.
- 여러 설정 중 가장 좋은 결과에는 운도 섞여 있습니다. 그래서 마지막 줄에 중앙값을 함께 출력합니다.
- 호가 단위나 수량 단위에 맞지 않거나 최소 금액보다 작은 주문은 주문 엔진이 거부합니다. 그런 주문이 있으면 표 아래에 개수와 이유를 출력하고 종료 코드가 1이 됩니다.

어떤 전략이든 `tp_backtest::backtest_day`로 같은 방식의 하루 백테스트를 실행할 수 있습니다.

## 백테스트 실행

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

## 구성

| 필드 | 설명 |
|---|---|
| `accounts` | 거래소 계좌별 주문 엔진 설정과 수수료 |
| `strategies` | 전략을 만드는 함수. 재시작할 때마다 호출됨 |
| `network` | 주문 요청과 응답의 지연 |
| `queue` | 취소된 주문이 대기 주문의 앞에 있었는지에 대한 가정. 세 가지 [대기 순서 가정](#대기-순서-가정) 중 하나 |
| `seed` | 주문 ID를 만드는 시드 |
| `start` | 시작 시각 |
| `disruptions` | 지정한 시각에 발생시킬 장애 |
| `gaps` | 저장한 시세의 공백. 저장한 날의 공백은 `Catalog::gaps`로 얻음 |

| 설정 | 설명 |
|---|---|
| `Instrument { venue, symbol, tick, lot, min_notional }` | 거래할 종목과 규칙. `Catalog::instrument(venue, &symbol, day)`가 저장한 날의 규칙을 찾고, `rules()`가 이 타입으로 변환함 |
| `BudgetConfig { official_limit, window_ns }` | 거래소 문서에 명시된 요청 한도. `official_limit`가 `None`이면 설정 오류 |
| `Fees { maker_ppm, taker_ppm }` | 수수료율(백만분율). 200이면 0.02% |
| `EngineConfig` | `EngineConfig::new`의 기본값: 응답 대기 2초, 요청 유효 시간 5초, 60초마다 계좌 대조, 데드맨 스위치 30초 |

## 시세

`run`은 `Result<Record, E>`를 내는 이터레이터를 받습니다. 저장한 데이터는 `day_events`로 읽고, 일부 종목만 읽으려면 `symbol_events`를 씁니다.

```rust
let catalog = Catalog::new("demo-out/store");
let gaps = catalog.gaps(venue, day)?.unwrap_or_default(); // Setup에 넣는다
let market = day_events(&catalog, &[venue], day)?.map(|e| e.map(|e| e.record)); // 호가, 체결, 마크 가격
simulation.run(market, end)?;
```

`tp_synth::Market::generate`는 테스트에 쓸 합성 시세를 만듭니다.

레코드는 두 번 쓰입니다. 모의 거래소는 레코드의 거래소 시각에 반응하고, 전략은 수신 시각에 같은 레코드를 받습니다. 그래서 전략이 아직 도착하지 않은 데이터에 반응하는 일이 없고, 주문은 거래소에 도착한 순간의 시장 상태로 체결됩니다.

```mermaid
%%{init: {"sequence": {"width": 90, "actorMargin": 24, "diagramMarginX": 4, "mirrorActors": false}}}%%
sequenceDiagram
    participant D as 저장한 하루
    participant X as 모의 거래소
    participant E as 주문 엔진
    participant S as 전략
    D->>X: 호가, ts_event에
    D->>S: 같은 호가, ts_recv에
    S->>E: 주문
    E->>X: request_ns 뒤에 도착
    Note over X: 이 순간의 호가로<br/>체결
    X->>E: 체결, answer_ns 뒤에
    E->>S: 체결
```

레코드에 거래소 시각이 없거나 수신 시각보다 늦으면 둘 다 수신 시각을 씁니다.

## 가정

- **즉시 체결**: 즉시 체결 가능한 주문은 최우선 호가의 표시 수량까지만, 그 호가의 가격에 테이커로 체결됩니다. 소진한 수량은 다음 호가가 올 때까지 다시 쓸 수 없습니다. 주문이 남아 있으면 남은 수량은 이후 호가가 주문 가격에 닿는 동안 호가마다 같은 방식으로 체결되고, 시장의 체결로는 체결되지 않습니다. 호가가 더는 주문 가격에 닿지 않으면 그때부터 다른 대기 주문과 똑같이 다룹니다.
- **대기 주문**: 주문이 도착했을 때 같은 가격에 표시된 수량이 모두 앞에 줄 서 있다고 봅니다. 그만큼 거래된 뒤에 체결됩니다. 최우선 호가보다 불리한 가격에 낸 주문은 그 가격이 최우선 호가가 될 때까지 앞에 있는 수량을 알 수 없습니다. 그 전에는 체결가가 그 가격을 지나치거나 반대편 호가가 닿을 때만 체결됩니다. 자기 주문끼리는 가격, 시간 순으로 우선합니다. 같은 가격에서 취소된 주문은 가능한 한 모두 뒤에 있었다고 봅니다(`queue = "conservative"`). 다른 두 가지는 [대기 순서 가정](#대기-순서-가정)에 있습니다.
- **빠진 데이터**: 호가가 없는 동안(`gaps`)에는 이전 호가로 체결하지 않습니다. 이때 낸 주문 앞에 있는 수량도 다음 호가가 올 때까지 알 수 없습니다. 이때 도착한 주문은 다음 호가가 주문 가격에 닿으면 그 호가에 테이커로 체결되고, 닿지 않으면 대기합니다. Post-only 주문은 항상 대기하며, 자기 가격에 메이커로 체결됩니다. 수신하지 못한 체결은 대기 주문을 체결시키지 않으므로, 대기 주문은 실제보다 적게 체결됩니다. 나중에 요청해 받은 체결은 실시간으로 도착한 것이 아니므로 쓰지 않습니다.
- **시장 충격**: 주문이 시장 가격에 영향을 주지 않습니다. 표시 수량보다 큰 주문의 결과는 정확하지 않습니다.
- **지연**: `network`는 주문 요청과 응답에만 적용됩니다. 시세는 기록된 수신 시각에 도착합니다. 설정 파일의 `latency_ms`에는 양쪽에 같이 쓸 숫자 하나나 `{ order = 1, ack = 2 }`을 넣습니다. 실제로 잰 값은 [`tp latency`](latency.md#백테스트에-쓰기)가 알려 줍니다.
- **수수료**: 거래 금액에 메이커 또는 테이커 수수료율을 곱합니다.
- **Reduce-only**: 모의 거래소가 아니라 주문 엔진이 전략의 포지션을 기준으로 확인합니다.
- **펀딩**: 마크 가격 시세에 표시된 펀딩 시각에 모의 거래소가 정산합니다. 그 시각 전에 마지막으로 받은 마크 가격과 비율, 그 시각의 계좌 포지션을 씁니다. 매수 포지션은 코인당 `마크 가격 × 비율`을 내고 매도 포지션은 받으며, 비율이 음수면 반대입니다. 비율이나 마크 가격을 받지 못한 시각은 정산하지 않고, 같은 시각을 여러 번 받아도 한 번만 정산합니다. 정산 주기는 가정하지 않습니다. 펀딩 시각과 동시에 일어난 체결은 정산 뒤의 것으로 봅니다. 실시간으로 마지막에 받은 비율을 쓰므로 거래소가 확정한 비율과 다를 수 있습니다. 확정된 비율은 `funding` 테이블에 함께 저장돼 있습니다. 시세에 마크 가격(`Record::Mark`)이 없으면 정산하지 않습니다. 마크 가격 없이 수집한 날처럼 정산하지 못한 경우, `DayResult`가 그 횟수를 `uncharged`에, 비율이 없는 종목을 `without_rates`에 기록하고 `tp backtest`가 둘 다 출력합니다. 전략은 마크 가격과 비율도 다른 레코드처럼 `observe`로 받습니다.
- **지원하지 않는 것**: 증거금과 강제 청산.

### 대기 순서 가정

대기 주문과 같은 가격의 주문이 취소됐을 때, 그 주문이 앞에 있었는지 뒤에 있었는지는 저장한 호가로 알 수 없습니다. 어느 쪽으로 볼지를 `queue`로 정합니다.

| `queue` | 취소된 주문의 위치 |
|---|---|
| `conservative`(기본값) | 가능한 한 모두 뒤에 있었음. 대기 주문이 하나라면 다른 두 가정보다 일찍 체결되지 않음 |
| `pro_rata` | 그 가격의 수량 전체에 고르게 퍼져 있었음. 앞에 남는 수량은 수량 단위로 올림 |
| `optimistic` | 가능한 한 모두 앞에 있었음 |

수량 단위가 0.001이고, 주문이 체결 수량보다 큰 경우의 예입니다.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 16, "rankSpacing": 28}}}%%
flowchart TD
    Q["최우선 가격의 주문<br/>앞 10, 뒤 20"]
    Q -->|"다음 호가: 30이 20으로,<br/>체결 없음"| K["10이 취소됨"]
    K --> C["conservative<br/>앞 10<br/>뒤 10"]
    K --> P["pro_rata<br/>앞 6.667<br/>뒤 13.333"]
    K --> O["optimistic<br/>앞 0<br/>뒤 20"]
    C -->|"8만큼<br/>거래"| CF["0 체결"]
    P -->|"8만큼<br/>거래"| PF["1.333 체결"]
    O -->|"8만큼<br/>거래"| OF["8 체결"]
```

- 최우선 호가만 알 수 있으므로, 주문 가격이 최우선인 호가가 연달아 두 번 왔을 때만 취소를 셉니다. 그 사이에 체결된 것보다 더 줄어든 수량이 취소입니다. 빠진 호가를 사이에 둔 두 호가는 비교하지 않습니다. 빠진 체결은 취소로 보입니다.
- 모의 거래소는 호가와 체결을 거래소 시각 순서로 처리하며, 이 시각은 밀리초 단위입니다. 마지막 호가보다 늦지 않은 체결은 그 호가에 이미 반영된 것이므로, 호가보다 나중에 도착해도 호가 앞에 일어난 것으로 셉니다. 그래서 같은 체결을 두 번 빼지 않습니다. 앞에 12가 있을 때 8의 체결과 수량이 4인 호가가 오면, 어느 쪽이 먼저 와도 앞에 4가 남습니다. 같은 밀리초 안에서 무엇이 먼저였는지는 기록으로 알 수 없습니다. 실제로 호가가 먼저였다면 주문이 거래소보다 늦게 체결될 수 있고, `pro_rata`와 `optimistic`은 다음 호가에 그 체결이 반영될 때 취소로 한 번 더 셉니다.
- 페이퍼 트레이딩에서는 체결이 반영된 호가가 서로 다른 거래소 시각으로 두 번 온 뒤에 그 체결이 도착할 수 있습니다. 이런 체결은 앞에 있는 수량을 줄이지 않으므로 주문이 거래소보다 늦게 체결될 수 있습니다.
- 세 결과는 가정에 따라 얼마나 달라지는지를 보여 줄 뿐, 실제 결과의 상한과 하한은 아닙니다.
- 자기 주문 하나가 가져간 체결 수량은 다른 자기 주문의 앞을 줄이지 않습니다. 대기 주문이 하나라면 낙관적인 가정일수록 앞에 남는 수량이 같거나 적습니다. 같은 가격에 여러 주문이 있으면 주문마다 그렇지는 않습니다. 먼저 낸 주문이 더 일찍 체결되면서 나중 주문에 닿았을 체결을 가져갈 수 있기 때문입니다.
- 어느 가정에서든 앞에 남는 수량은 마지막 호가가 그 가격에 표시한 수량을 넘지 않습니다.

세 가정으로 같은 수량을 사 보는 예제가 있습니다. 파일과 네트워크 없이 실행됩니다.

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

이 예제는 매수 호가가 한동안 머무는 시세를 따로 만들어 씁니다. `tp demo`의 합성 시세에서는 호가가 올 때마다 매수 호가의 가격이 거의 매번 움직여서, 이 전략의 체결은 세 가정에서 모두 같습니다.

`tp backtest`에서는 설정 파일의 `[instrument]`에 `queue = "pro_rata"`처럼 지정합니다. 기본값이 아니면 출력 첫 줄에 표시됩니다. 페이퍼 트레이딩은 항상 `conservative`를 쓰고, 호가와 체결을 도착한 순서로 처리합니다.

## 반올림

가격은 10⁻⁹, 수량은 10⁻⁸, 금액은 10⁻¹⁷ 단위의 정수이므로 가격 × 수량과 모든 합계가 정확합니다. 반올림이 일어나는 곳은 다음 여섯 군데입니다.

- 수수료는 올림합니다.
- 포지션을 일부만 청산할 때 청산한 부분의 평균 단가는 마지막 자리 아래를 버립니다. 버린 금액은 남은 포지션의 원가에 남으므로 전체로는 오차가 없습니다.
- 펀딩비는 코인당 금액에서 버림합니다. 마크 가격 × 비율을 소수점 아래 9자리에서 0에 가까운 쪽으로 버리고, 여기에 전략별 포지션을 곱합니다. 전략별 금액의 합은 계좌의 금액과 정확히 일치합니다. 실제 거래소는 계좌 전체의 금액을 반올림하므로 마지막 자리가 다를 수 있습니다.
- 열린 포지션은 호가의 중간값으로 평가하고 10⁻⁹ 아래를 버립니다. 펀딩에 쓰는 마크 가격은 여기에 쓰지 않습니다.
- 포지션의 방향을 뒤집는 체결의 수수료는 두 왕복 거래에 수량 비율로 나눕니다. 앞 거래의 몫은 마지막 자리 아래를 버리고, 나머지는 뒤 거래에 넣습니다.
- [대기 순서 가정](#대기-순서-가정)이 `pro_rata`면 대기 주문 앞에 남는 수량을 수량 단위로 올립니다. 그래서 일부만 체결된 주문의 나머지도 다시 주문할 수 있습니다.

## 네트워크와 장애

| 설정 | 설명 |
|---|---|
| `FixedLatency { request_ns, answer_ns }` | 요청과 응답에 고정 지연을 적용 |
| `FaultyNetwork { random, lose_one_in, late_one_in, heals_at }` | 요청과 응답이 무작위로 유실되거나 최대 8초 늦게 도착하고, 일부 응답은 두 번 도착함. `heals_at`부터는 정상 |
| `Disruption::Disconnect(venue)`, `Connect(venue)` | 거래소 연결을 끊고 다시 연결 |
| `Disruption::CrashAfter { effects, down_ns }` | 동작을 `effects`번 더 수행한 뒤 프로세스를 비정상 종료시키고, `down_ns` 뒤에 재시작 |
| `Disruption::Operator(venue, op)` | 운영자 명령: `Halt`, `Resume`, 거래소와의 차이를 전략 밖의 포지션으로 인정하는 `AdoptOutside { symbol }` |

## 결과 읽기

| 메서드 | 내용 |
|---|---|
| `core()` → `ledger().accounts()` | 전략, 거래소, 종목별 포지션, 체결 수, 수수료, `funding`, `realized()` 손익(수수료와 펀딩비를 빼기 전) |
| `curve()` | 시간에 따른 손익. 수수료와 펀딩비를 빼고 미실현 손익을 포함하며 0에서 시작함. `points()`, `last()`, `max_drawdown()`이 있음. 이벤트가 있던 분마다 점이 하나이므로 종료 시점의 값은 들어 있지 않음. 최종 값은 `core()` → `ledger().total_equity()` |
| `tp_portfolio::round_trips(fills)` | 진입부터 청산까지의 포지션과 손익. 수수료는 차감하고 펀딩비는 제외 |
| `tp_portfolio::Performance` | 여러 날의 손익, 낙폭, 샤프 비율 |
| `venue(venue)` → `fills()`, `fundings()` | 모의 거래소가 기록한 체결과 펀딩비 |
| `journal(venue)` | 주문 저널([데이터 형식](data-format.md#주문-저널)) |
| `alerts()` | 실행 중에 발생한 알림 |
| `restarts()` | 프로세스를 재시작한 횟수 |
| `audit(venue)` | 코어의 주문, 체결, 포지션을 모의 거래소와 비교함. `wrong`이 비어 있으면 일치. 펀딩비도 비교 대상이며, 계좌의 현금에서 수수료와 펀딩비를 뺀 값이 거래소와 같아야 함 |
| `digest()` | 주문 저널의 해시. 입력이 같으면 값도 같음 |

`core()`는 `Option`을 반환합니다. `Disruption::CrashAfter`로 종료된 프로세스가 아직 재시작하지 않았을 때만 `None`입니다. 이 장애를 쓰지 않는다면 `core().unwrap()`이나 `if let Some(core) = simulation.core()`를 쓰면 됩니다.

전체 예제는 `tp-backtest` 크레이트의 문서에 있습니다.

## 다음 문서

- [페이퍼 트레이딩과 거래소 연결](live.md)
- [데이터 형식](data-format.md#주문-저널): 주문 저널 읽기
