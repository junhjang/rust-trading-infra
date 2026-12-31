# 지연 측정

[English](../latency.md) | 한국어

시세를 받고, 주문을 보내고, 답을 받기까지 어디서 시간이 걸리는지 측정하고, 그 값을 백테스트에 쓰는 방법을 설명합니다.

## 무엇을 측정하나

`tp_runtime::Node`는 시세, 주문, 응답이 각 지점을 지날 때마다 시각을 기록합니다. `tp paper`는 이 시각을 `latency.jsonl`에 저장하고, [`tp latency`](cli.md#tp-latency)가 구간별로 걸린 시간을 보여 줍니다.

```mermaid
%%{init: {"sequence": {"width": 110, "actorMargin": 40, "diagramMarginX": 4, "mirrorActors": false}}}%%
sequenceDiagram
    participant X as 거래소
    participant R as 수신부
    participant C as 코어
    X->>R: 시세 (feed)
    R->>C: 레코드 (wait)
    Note over C: 전략, 주문 엔진,<br/>저널 (core)
    C->>X: 주문 요청 (order)
    X->>C: 응답 (ack)
    X->>C: 체결 (fill)
```

| 구간 | 시작 | 끝 | 시계 |
|---|---|---|---|
| `feed` | 거래소가 시세를 만들거나 보낸 시각(메시지에 적힌 값) | 이 컴퓨터가 수신 | 양쪽 |
| `wait` | 수신 | 코어가 큐에서 레코드를 꺼냄. 해석과 정규화 시간을 포함. 응답과 체결은 [시세보다 먼저 처리함](order-engine.md#시세가-몰릴-때). 연달아 최대 32건 뒤에는 기다리던 시세를 한 건 처리 | 이 컴퓨터 |
| `core` | 요청의 계기가 된 입력을 코어가 꺼냄 | 요청을 게이트웨이에 넘김. 전략의 판단, 주문 엔진의 검사, 저널 기록을 포함 | 이 컴퓨터 |
| `order` | 게이트웨이에 넘김 | 거래소가 요청을 처리 | 양쪽 |
| `ack` | 거래소가 요청을 처리 | 코어가 응답을 꺼냄 | 양쪽 |
| `round trip` | 게이트웨이에 넘김 | 코어가 응답을 꺼냄 | 이 컴퓨터 |
| `fill` | 거래소에서 체결 | 코어가 체결 소식을 꺼냄 | 양쪽 |

`cancel order`, `cancel ack`, `cancel round trip`은 취소 요청의 같은 구간입니다. 요청의 결과를 처음 알려 준 메시지를 응답으로 봅니다. 보통은 요청에 대한 답이지만, 스트림의 주문 보고나 체결이 더 빨리 오면 그것이 응답입니다.

## 표 읽기

```sh
tp paper --seconds 60 --out paper-60s
tp latency --out paper-60s
```

리눅스 서버에서 합성 시세와 모의 거래소로 실행한 예시입니다. 첫 번째 표가 이 프로그램이 쓴 시간입니다. 두 번째 표는 모의 환경의 값이며, 거래소와 가까운 클라우드 서버에서 실행하는 상황을 가정해 정했습니다.

```text
okx, paper trading

This program:
delay  from               to                     n      p50      p99   p99.9      max
wait   received           taken by the core  2,202  11.7 us  60.2 us  563 us  1.13 ms
core   taken by the core  request sent         157  31.0 us   118 us       -   176 us

Network and simulated exchange, which is set to answer after 1 ms:
delay              from                     to                           n      p50      p99    p99.9      max
feed trades        exchange                 received                 1,614  1.58 ms  2.50 ms  7.57 ms  7.57 ms
feed quotes        exchange                 received                   581  1.52 ms  2.49 ms        -  2.49 ms
feed marks         exchange                 received                     6  1.74 ms        -        -  2.33 ms
feed funding       exchange                 received                     1   947 us        -        -   947 us
order              request sent             handled by the exchange    128  9.76 us  17.0 us        -  17.9 us
cancel order       request sent             handled by the exchange     28  10.2 us        -        -  16.1 us
ack                handled by the exchange  answer taken               128  1.09 ms  1.09 ms        -  1.21 ms
cancel ack         handled by the exchange  answer taken                28  1.08 ms        -        -  1.08 ms
round trip         request sent             answer taken               128  1.09 ms  1.11 ms        -  1.22 ms
cancel round trip  request sent             answer taken                29  1.09 ms        -        -  1.09 ms
fill               filled at the exchange   fill taken                 100  1.09 ms  1.13 ms        -  1.24 ms
Requests whose answer has no exchange time: 1
The medians for `tp backtest`: latency_ms = { order = 1, ack = 2 }
```

- `n`은 측정한 값의 수입니다. p99는 100개, p99.9는 1,000개부터 표시합니다. 그보다 적으면 최댓값과 같기 때문입니다.
- 시세는 1분마다 히스토그램으로 세고, 나중에 히스토그램끼리 더합니다. 분마다 구한 p99로 전체의 p99를 만들면 틀린 값이 나오기 때문입니다.
- 1µs 이상에서 히스토그램 한 칸의 너비는 약 1–2%이고, 1µs 미만은 모두 한 칸입니다. 백분위는 그 칸의 위쪽 끝 값이며, 측정한 최댓값을 넘지 않습니다. 최댓값은 정확합니다.
- 예시는 0.4초마다 조금씩 사므로 코어가 그 사이에 잠듭니다. `core`는 깨어난 뒤부터 재지만, 캐시가 식어 있고 CPU가 느릴 수 있어 같은 일에 수십에서 수백 마이크로초가 걸립니다. 쉬지 않고 처리할 때는 메시지 하나가 [수 마이크로초](order-engine.md#얼마나-빠른가) 만에 주문이 됩니다.
- 시세가 왔을 때 코어를 깨우는 시간은 `wait`에 들어갑니다. 타이머가 코어를 늦게 깨운 시간은 어느 구간에도 나오지 않습니다. macOS에서는 수 밀리초일 수 있습니다. [`--spin-ms`](cli.md#tp-paper)로 코어가 잠들지 않게 할 수 있습니다.
- `tp paper`의 거래소는 요청을 바로 처리하고 1ms 뒤에 응답하며, 운영체제가 스레드를 깨우는 시간이 더해집니다. `--live`를 쓰면 `feed`와 `wait`는 실제 시세의 값입니다.

## 시계가 두 개일 때

`feed`, `order`, `ack`, `fill`은 거래소의 시계와 이 컴퓨터의 시계를 비교한 값입니다. 이 컴퓨터가 2ms 빠르면 `feed`, `ack`, `fill`은 2ms 길게, `order`는 2ms 짧게 나옵니다. `wait`, `core`, `round trip`은 시계 하나만 쓰므로 이런 오차가 없고, `order` + `ack`는 언제나 왕복 시간과 같습니다.

시계 차이가 지연보다 크면 음수가 나옵니다. 음수는 백분위에 넣지 않고 따로 세어 표 아래에 몇 개인지 표시합니다. 이때는 느린 값만 남아 `order`가 실제보다 길게 나올 수 있으므로, 시계 차이에 영향받지 않는 `round trip`을 기준으로 보세요. chrony 같은 도구로 컴퓨터의 시계를 맞춰 두세요.

## 알 수 없는 값

거래소가 알려 주지 않은 시각은 지어내지 않으며, 왕복 시간의 절반을 편도로 쓰지도 않습니다. 이런 요청에는 `order`와 `ack`가 없고, 이유가 표 아래에 나옵니다.

| 표시 | 의미 |
|---|---|
| `whose answer has no exchange time` | 거래소가 요청을 거부했거나 응답에 시각이 없음 |
| `known only from a query, because the answer was lost` | 엔진이 [주문을 조회해서](order-engine.md#응답-유실) 알게 됨. 조회 응답의 시각은 조회한 때의 것임. 왕복 시간은 이때까지로 계산함. 그동안 전략이 결과를 몰랐기 때문 |
| `without an answer` | 실행이 끝날 때까지, 또는 주문이 끝난 뒤 1–2분 안에 응답이 없었음. 왕복 시간도 없음 |

## 두 실행 비교

```sh
tp latency --out after --against before --slow-ratio 2
```

구간마다 p99를 이전 실행과 비교합니다. 예를 들어 코드를 고치기 전과 후를 비교할 때 씁니다. p99가 `--slow-ratio`배 이상이면 `slower`로 표시하고 종료 코드 1을 반환하므로, 스크립트에서 바로 멈출 수 있습니다. 둘 중 한쪽이라도 값이 100개보다 적은 구간은 비교하지 않고 마지막 줄에 이름만 표시합니다.

```text
Compared with before:
okx
delay        p99 before  p99 now  change
feed trades     2.50 ms  2.50 ms  x 1.00
feed quotes     2.50 ms  2.49 ms  x 1.00
wait            74.2 us  60.2 us  x 0.81
core             138 us   118 us  x 0.85
order           17.9 us  17.0 us  x 0.95
ack             1.17 ms  1.09 ms  x 0.93
round trip      1.19 ms  1.11 ms  x 0.93
Not compared, with fewer than 100 values: feed marks, feed funding, cancel order, cancel ack, cancel round trip, fill
```

위 예시는 같은 코드를 두 번 실행한 것이며, 이 정도 차이는 늘 있습니다. 같은 컴퓨터에서 같은 부하로 실행한 것끼리 비교하고, 두 버전을 번갈아 짧게 여러 번 재세요. 길게 한 번씩 재는 것보다 믿을 만합니다.

## 백테스트에 쓰기

`tp latency`의 마지막 줄은 중간값을 밀리초로 올림한 것으로, `tp backtest`의 [설정 파일](backtesting.md#설정-비교)에 그대로 넣을 수 있습니다.

```toml
latency_ms = { order = 1, ack = 2 }   # 숫자 하나만 쓰면 양쪽에 같이 적용
```

`order`는 요청이 거래소까지 가는 시간, `ack`는 응답이나 체결 소식이 돌아오는 시간입니다. p99처럼 중간값보다 긴 값도 넣어 보면 전략이 속도에 얼마나 민감한지 알 수 있습니다. 시세 지연은 기록에 이미 들어 있으므로 설정하지 않습니다.

## 직접 만든 프로그램에서 쓰기

```rust
use tp_runtime::LatencyLog;

node.measure_to(LatencyLog::open(Path::new("run/latency.jsonl"))?);
```

그다음 `tp latency --out run`으로 읽습니다. 거래소까지의 편도 시간을 재려면 게이트웨이가 거래소 응답에 있는 시각을 `VenueEvent::Placed { id, ts_event }`로 넘겨야 합니다. 주문 보고와 체결에는 이미 시각이 있습니다. [거래소 추가하기](live.md#주문)를 참고하세요.

파일은 별도 스레드가 쓰므로 코어가 디스크를 기다리지 않습니다. 대신 프로세스가 비정상 종료되면 마지막 1초의 기록을 잃을 수 있습니다. 측정을 켜면 주문 하나가 1마이크로초쯤 길어집니다. 한 줄은 요청 하나, 체결 하나, 또는 1분 동안의 시세입니다. 형식은 [지연 기록](data-format.md#지연-기록)에 있습니다.

## 수집한 시세의 지연

`tp run`은 저장하는 모든 체결에 대해, 체결 시각부터 도착까지 걸린 시간을 계산합니다. [`tp status`](cli.md#tp-status)와 `tp dashboard`에서 날짜별 중간값과 p99를 볼 수 있습니다. 모든 행에 두 시각이 있으므로, 종목별이나 시간대별 값은 [SQL](cli.md#tp-sql)로 구하세요.
