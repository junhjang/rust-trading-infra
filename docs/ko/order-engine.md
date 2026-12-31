# 주문 엔진

[English](../order-engine.md) | 한국어

주문 엔진은 전략과 거래소 계좌 하나 사이에서 동작합니다. 전략의 주문을 보내고, 각 주문을 끝날 때까지 추적하며, 전략별 포지션을 관리합니다. [백테스트](backtesting.md)와 [페이퍼 트레이딩](live.md)이 같은 엔진을 씁니다.

다음을 보장합니다.

- **프로세스가 비정상 종료돼도 주문을 잃어버리지 않습니다.** 주문은 보내기 전에 저널 파일에 기록합니다. 재시작하면 거래소에 있을 수 있는 주문을 모두 알고 있습니다. 컴퓨터 전체가 멈추면 마지막으로 완료된 디스크 동기화 이후의 줄이 빠질 수 있습니다([아래](#컴퓨터-장애) 참고).
- **같은 주문을 두 번 보내지 않습니다.** 응답이 없으면 다시 보내는 대신 거래소에 그 주문을 조회합니다.
- **계좌 상태를 모르는 동안에는 새 주문을 내지 않습니다.** 연결하거나 재시작할 때마다 먼저 체결과 포지션을 거래소와 대조합니다.
- **체결은 한 번씩만 반영합니다.** 메시지가 중복되거나 순서가 바뀌어도 결과가 같습니다. 체결이 모두 도착한 뒤에만 주문이 끝난 것으로 처리합니다.
- **전략끼리 섞이지 않습니다.** 전략마다 포지션을 따로 관리하며, 다른 전략의 주문은 취소할 수 없습니다.
- **펀딩비도 한 번씩만 반영합니다.** 엔진이 꺼져 있을 때 정산된 것도 마찬가지입니다. 각 전략은 그 시각에 보유한 자기 포지션만큼 부담합니다.

직접 확인하려면 `cargo test --release -p tp-backtest --test chaos`를 실행하세요. 응답 유실, 연결 끊김, 프로세스 비정상 종료를 섞은 무작위 상황 200가지를 펀딩 시각 전후까지 포함해 실행하고, 결과를 모의 거래소와 비교합니다. 규칙별 테스트는 [테스트](#테스트)에 정리돼 있습니다.

따로 적지 않은 시간은 모두 `EngineConfig::new`의 기본값입니다.

## 주문의 상태

```mermaid
stateDiagram-v2
    state "확인 전" as Unconfirmed
    state "거래소에 있음" as Live
    state "끝남" as Closed
    [*] --> Unconfirmed: 검사 통과
    Unconfirmed --> Live: 거래소에서 확인됨
    Unconfirmed --> Closed: 거절됐거나<br/>도착하지 않음
    Live --> Closed: 끝났고 체결이<br/>모두 도착함
    Closed --> [*]
```

| 상태 | 뜻 | [`OrderRecord`](../../crates/execution/src/book.rs)의 값 |
|---|---|---|
| 확인 전 | 저널에 기록했고, 그 직후 프로세스가 종료되지 않았다면 보낸 상태. 거래소에 도착했는지는 아직 모름 | `confirmed`가 false, `closed`가 `None` |
| 거래소에 있음 | 거래소에 도착한 것이 확인됨. 아직 끝나지 않았거나 체결이 덜 도착함 | `confirmed`가 true, `closed`가 `None` |
| 끝남 | 주문이 끝남 | `closed`에 시각과 마지막 상태가 있음 |

주문 응답, 조회 결과, 주문 알림, 미체결 주문 목록, 체결 중 무엇으로든 거래소에 주문이 있다는 것이 확인되면 바로 "거래소에 있음"이 됩니다. 끝난 주문의 상태는 다음 중 하나입니다.

- `Filled`: 전량 체결됐습니다.
- `Canceled`, `Expired`, `Rejected`: 거래소가 주문이 이 상태로 끝났다고 알렸고, 거래소가 집계한 체결이 모두 도착했습니다.
- 확인 전에서 바로 `Rejected`: 거래소가 주문을 거절했습니다.
- `NotPlaced`: 요청의 유효 시간이 지났고, 거래소에 그 주문이 없습니다.

취소는 상태가 아니라 미체결 주문에 붙는 표시(`cancel_wanted`)입니다. 엔진은 주문이 거래소에 있는 것을 확인한 뒤 취소를 보내고, 주문이 끝날 때까지 2초마다 다시 보냅니다. 거래소가 취소할 주문이 없다고 응답하면 그 주문이 어떻게 끝났는지 조회합니다.

상태가 바뀔 때마다 [주문 저널](data-format.md#주문-저널)에 한 줄이 기록됩니다. 전략은 [주문 알림](strategies.md#주문-알림)으로 주문이 거래소에 도착한 것, 체결, 종료를 받습니다.

## 거래소와의 연결

```mermaid
stateDiagram-v2
    state "끊김" as Down
    state "대조 중" as Reconciling
    state "정상" as Up
    [*] --> Down
    Down --> Reconciling: 연결됨
    Reconciling --> Up: 계좌 대조 완료
    Reconciling --> Down: 끊김
    Up --> Down: 끊김
```

| 상태([`engine.rs`](../../crates/execution/src/engine.rs)의 `Link`) | 새 주문 | 엔진이 하는 일 |
|---|---|---|
| 끊김(`Down`) | 거부 | 아무것도 보내지 않음 |
| 대조 중(`Reconciling`) | 거부 | 확인 전인 주문을 조회하고, 아직 필요한 취소를 보내고, 스냅샷이 올 때까지 2초마다 요청 |
| 정상(`Up`) | 허용. 예외는 아래 참고 | 60초마다 새 스냅샷 요청. 빠진 체결이 있거나 포지션이 새로 어긋나면 2초 뒤에 요청 |

스냅샷에는 계좌의 미체결 주문, 포지션, 최근 체결이 들어 있습니다. 엔진은 놓친 체결을 반영하고, 미체결 목록에서 사라진 주문을 조회하고, 포지션을 대조합니다. 포지션이 다른 종목이 있어도 연결은 정상이 되고, 그 종목의 주문만 막습니다. 마지막 연결 이전에 요청한 스냅샷과 마지막으로 적용한 것보다 오래된 스냅샷은 버립니다. 엔진이 기억하는 범위(마지막으로 적용한 스냅샷의 6시간 전)보다 오래된 체결도 이미 반영한 것이므로 건너뜁니다.

## 펀딩

무기한 선물은 거래소가 정한 펀딩 시각에 포지션을 보유하고 있으면 펀딩비를 내거나 받습니다. 거래소는 정산할 때마다 엔진에 알리고(`VenueEvent::Funding`), 스냅샷에도 포함합니다(`AccountSnapshot::fundings`). 그래서 연결이 끊겼거나 엔진이 꺼져 있던 동안의 정산도 다음 대조 때 반영됩니다. 정산은 종목과 거래소 시각으로 구별합니다. 처음 보는 정산은 저널에 `funded` 줄로 기록하고 `Action::Funded`로 장부에 반영합니다. 이미 반영한 정산이나 기억하는 범위보다 오래된 정산은 버립니다.

정산은 계좌 전체 포지션을 기준으로 하므로, 엔진은 이를 전략별로 나누지 않습니다. 나누는 일은 장부가 합니다. 전략마다 `per_coin`에 그 시각까지의 자기 체결로 계산한 포지션을 곱한 금액을 부담합니다. 정산 전에 일어났지만 늦게 도착한 체결이 있으면 그 전략의 금액을 바로잡고, 정산과 거래소 시각이 같은 체결은 정산 뒤의 것으로 봅니다. `per_coin`은 거래소가 정한 값이므로 전략별 금액의 합은 계좌의 금액과 나머지 없이 일치합니다. 어느 전략에도 속하지 않는 포지션의 정산은 저널에만 남기고 전략에 부과하지 않습니다. 전략들의 포지션이 서로 반대라 합이 0이면 거래소가 정산하지 않고 알리지도 않으므로 장부에도 펀딩비가 없습니다.

펀딩비는 전략 손익(`Account::funding`, `equity`)에 들어갑니다. `realized()`와 `round_trips`에는 들어가지 않습니다. 포지션은 마크 가격이 아니라 호가의 중간값으로 평가합니다.

## 주문을 막는 경우

엔진이 주문을 거부하는 이유는 [전략 작성](strategies.md#주문-알림)에 모두 정리돼 있습니다. 거부한 주문은 보내지 않으며, 나중에 보내려고 보관하지도 않습니다. 다음 세 가지는 추가 설명이 필요합니다.

- **`RateLimited`** 는 한도를 다 쓰기 전에 발생합니다. 남은 한도로 이 주문, 이 주문을 포함한 모든 미체결 주문의 취소, [데드맨 스위치](#연결-끊김) 연장 한 번을 보낼 수 있어야 주문을 허용합니다. 재시작하면 사용량을 0부터 세므로 첫 구간에서는 실제 사용량이 더 많을 수 있습니다.
- **`PositionMismatch`** 는 해당 종목의 새 주문을 모두 막습니다. `reduce_only` 주문도 막습니다. 두 포지션이 다른 동안에는 어느 쪽이 맞는지 알 수 없기 때문입니다. 빠진 체결이 포지션을 닫은 체결이라면, 줄이려고 낸 주문이 새 포지션을 열게 됩니다. `Halted`일 때는 포지션을 알고 있으므로 줄이는 주문을 받아도 안전합니다. 빠진 체결이 도착하거나, 스냅샷과 일치하거나, 운영자가 `AdoptOutside`로 차이를 인정하면 풀립니다. 인정한 차이는 어느 전략에도 속하지 않습니다. 그때까지, 그리고 체결을 아직 다 받지 못한 주문이 있는 동안에는, 스냅샷을 요청할 때마다 마지막으로 모두 일치했던 시점 이후의 체결을 최대 6시간까지 요청합니다. 재시작한 뒤에는 마지막 스냅샷 이후의 체결만 요청합니다. 거래소의 포지션과 체결은 잠깐 어긋날 수 있으므로, 새로 어긋난 종목은 2초 뒤에 다시 확인합니다. 그래도 다르면 요청을 아끼기 위해 60초마다 확인합니다.
- **`Halted`** 는 운영자 명령 `Halt` 뒤에 발생합니다. 이 명령은 미체결 주문도 모두 취소합니다. 이후에는 `reduce_only` 주문만 받습니다. `reduce_only`는 주문을 낸 전략의 포지션을 기준으로 합니다. 두 전략이 반대 포지션을 들고 있을 때 한쪽이 자기 포지션을 닫으면 계좌 포지션은 0에서 멀어지지만, 전략별 포지션의 합은 여전히 계좌와 일치합니다. 거래소의 reduce-only 플래그는 계좌 전체를 보고 이런 주문을 거절하므로 주문에 붙이지 않습니다. 정지는 재시작해도 유지되며 `Resume`으로만 해제됩니다.

취소는 어떤 경우에도 막지 않습니다. 전략은 미체결 주문을 언제든 취소할 수 있고, 취소 요청은 연결과 요청 한도가 허용하는 대로 바로 나갑니다.

## 문제가 생겼을 때

### 응답 유실

```mermaid
%%{init: {"sequence": {"width": 90, "actorMargin": 24, "diagramMarginX": 4, "mirrorActors": false}}}%%
sequenceDiagram
    participant S as 전략
    participant E as 주문 엔진
    participant X as 거래소
    S->>E: 주문
    E->>X: 주문, 5초 동안 유효
    X--xE: 응답 유실
    Note over E: 2초 뒤
    E->>X: 이 주문 있나요?
    X->>E: 없음
    Note over E: 아직 가는 중일 수 있음
    Note over E: 5초 뒤
    E->>X: 이 주문 있나요?
    X->>E: 없음
    E->>S: 종료, 주문 안 됨
```

| 시간 | 일어나는 일 |
|---|---|
| 0초 | 주문을 저널에 쓰고 거래소로 보냄. 요청은 5초 동안 유효하고, 더 늦게 도착하면 거래소가 버려야 함 |
| 2초 | 응답이 없으므로 주문을 조회함. 조회 응답이 올 때까지 2초마다 반복 |
| 5초까지 | "없음"이라는 답이 와도 확정할 수 없음. 요청이 아직 전송 중일 수 있으므로 1초 뒤에 다시 조회 |
| 5초 뒤 | "없음"이라는 답이 확정됨. 주문은 `NotPlaced`로 끝나고, 다시 낼지는 전략이 정함 |

두 시각 모두 거래소 시계를 기준으로 합니다. 거래소는 자기 시계로 유효 시간이 지난 요청을 버리고, "없음"이라는 답에도 거래소 시각이 붙습니다. 두 시계가 어긋나면 5초가 그만큼 길어지거나 짧아질 뿐, 그 뒤에 온 "없음"이 확정이라는 점은 같습니다. 응답에 거래소 시각이 없으면 어댑터가 이미 알고 있는 더 이른 거래소 시각(예: 마지막으로 받은 메시지의 시각)을 넣습니다.

거래소에 주문이 있으면 "거래소에 있음" 상태가 되어 평소처럼 진행됩니다.

### 연결 끊김

엔진은 새 주문을 거부하고 아무것도 보내지 않습니다. 미체결 주문은 거래소에 남아 있으므로 데드맨 스위치로 대비합니다. 연결돼 있는 동안 엔진은 10초마다 거래소에 "30초 뒤에 이 계좌의 주문을 모두 취소하라"고 예약합니다. 미체결 주문이 없어도 갱신하므로, 새 주문이 도착할 때 취소 시각이 임박해 있는 일은 없습니다. 이 갱신이 끊기면 거래소가 주문을 취소합니다. 이 기능이 없는 거래소라면 `dead_man_ns`를 `None`으로 설정하세요. 이 경우 엔진이 복귀할 때까지 주문이 남아 있습니다.

다시 연결되면 대조 중 상태가 되고, 스냅샷으로 그동안의 체결을 받습니다.

### 프로세스 비정상 종료

재시작하면 저널에서 엔진을 복원합니다. 주문, 포지션, 정지 상태가 종료 직전과 같습니다. 그런 다음 거래소에 연결해 연결이 끊겼을 때와 같은 절차로 이어 갑니다. 종료 직전에 보낸 주문은 확인 전 상태이므로 거래소에 조회합니다.

```mermaid
%%{init: {"sequence": {"width": 90, "actorMargin": 24, "diagramMarginX": 4, "mirrorActors": false}}}%%
sequenceDiagram
    participant J as 저널
    participant E as 주문 엔진
    participant X as 거래소
    E->>J: 주문 7
    E->>X: 주문 7
    Note over E: 비정상 종료 후 재시작
    J->>E: 모든 주문과 체결
    E->>X: 주문 7 있나요?
    E->>X: 주문, 포지션, 체결은?
    X->>E: 주문 7은 미체결
    X->>E: 계좌 스냅샷
    Note over E: 대조한 뒤<br/>새 주문을 다시 허용
```

비정상 종료로 저널의 마지막 줄이 잘렸으면 그 줄을 지웁니다. `Node`는 줄을 파일에 쓴 뒤에 요청을 보내므로, 잘린 줄의 요청은 전송된 적이 없습니다. 다른 줄이 손상됐으면 저널을 읽지 않고 오류를 냅니다.

### 컴퓨터 장애

쓰기가 끝난 줄은 운영체제 메모리에 있으므로 프로세스가 비정상 종료돼도 사라지지 않습니다. `Node`는 `sync_data`를 직접 호출하지 않습니다. `OrderLog`의 스레드가 쓰기 0.1초 뒤에 호출하고, 그 뒤에 새로 쓴 줄이 있으면 다시 0.1초 뒤에 호출합니다. 정지와 정지 해제만은 `Node`가 `sync_data`가 끝날 때까지 기다리므로, 재시작했을 때 매매가 저절로 재개되는 일은 없습니다. 정전이나 운영체제 장애가 발생하면 마지막으로 완료된 호출 이후의 줄이 빠질 수 있고, 그 주문은 이미 거래소에 도착했을 수 있습니다. 빠지는 시간은 디스크가 얼마나 걸리느냐에 따라 다릅니다. 새 저널 파일을 만들 때 디렉터리는 동기화하지 않으므로, 파일 시스템에 따라서는 만든 지 얼마 안 된 파일이 통째로 사라질 수 있습니다.

엔진은 그런 주문의 기록이 없으므로 거래소를 통해서만 알게 됩니다.

- 아직 미체결인 주문은 "open at the exchange but not in the journal"이라는 알림을 한 번 냅니다. 엔진은 이 주문을 취소하지 않고 전략에도 알리지 않습니다.
- 그 주문의 체결은 "fill of an order that this engine did not place"라는 알림을 내고, 어느 전략에도 속하지 않는 포지션에 반영합니다. 전체 포지션은 거래소와 일치하므로 매매는 계속되지만, 전략의 포지션에는 이 체결이 보이지 않습니다.

두 경우 모두 전략은 그 주문을 모르므로 같은 주문을 다시 내서 중복 매수할 수 있습니다. 정전 뒤에는 이 두 알림을 확인하고 주문이나 포지션을 직접 정리하세요. 쓰기가 실패하면 노드가 바로 멈추고, `sync_data`가 실패하면 다음 줄을 쓸 때 멈춥니다.

파일 시스템에 따라 사라진 부분이 0으로 채워지기도 합니다. 그 뒤에 온전한 줄이 있으면 `order journal line N is damaged` 오류를 내고 시작하지 않습니다. 파일을 N번째 줄부터 지우고 다시 시작하세요. 파일 끝의 0은 자동으로 잘라 냅니다.

### 상태 불일치

| 상황 | 엔진의 동작 |
|---|---|
| 거래소가 429로 응답 | 알림을 내고, 거래소가 지정한 시각이나 다음 구간까지 아무것도 보내지 않음. 새 주문은 거부하고 다른 요청은 대기시키며, 풀리면 취소부터 보냄 |
| 주문이 끝났는데 체결이 모자람 | 주문을 종료 처리하지 않고 2초 안에 스냅샷을 요청. 그 사이에 더 오래된 스냅샷 응답이 와도 마찬가지 |
| 포지션이 저널과 다름 | 알림을 내고 그 종목의 주문을 막음 |
| 엔진이 내지 않은 주문의 체결 | 알림을 내고, 어느 전략에도 속하지 않는 포지션에 반영 |
| 엔진이 내지 않은 주문의 상태 알림 | 한 번 알림을 내고 그 주문은 건드리지 않음 |
| 이미 끝난 주문의 체결 | 알림을 내고, 포지션을 바로잡고, 전략에 전달 |
| 확인된 주문을 거래소가 거절됐다거나 없다고 응답 | 알림을 내고 다시 조회 |
| 거절됐거나 없다던 주문이 실제로는 열려 있음 | 알림을 내고 취소. 전략은 `Accepted`, 그때까지의 체결, 두 번째 `Closed`를 받음 |
| 끝난 주문인데 거래소가 집계한 체결이 도착한 것보다 많음 | 2초 안에 스냅샷을 요청 |

## 얼마나 빠른가

```sh
cargo run --release -p tp-runtime --example latency
```

이 예제는 OKX 원본 메시지를 하나씩 해석기, 정규화, 전략, 주문 엔진, 저널(실제 파일)에 차례로 통과시킵니다. 먼저 20,000개로 워밍업한 뒤 100,000개를 측정합니다. 메시지마다 주문이 하나 나가고 게이트웨이가 체결로 응답합니다. 메시지가 메모리에 있는 시점부터 요청을 게이트웨이에 넘길 때까지의 시간이며, 네트워크, TLS, 소켓은 포함하지 않습니다. 수신함, 두 연결을 합치는 과정(`LineArbiter`), 입력과 지연의 기록(`InputLog`, `Meter`), 시스템 시계를 읽는 시간도 들어 있지 않습니다.

주문 하나에 수 마이크로초가 걸리고, 절반 이상은 저널 파일에 쓰는 시간입니다. 쉬지 않고 이어질 때의 값입니다. 주문이 드문드문 나가면 코어가 그 사이에 잠들고, 같은 일에 수십에서 수백 마이크로초가 걸립니다. 캐시가 식어 있고, 운영체제가 스레드를 느린 CPU에서 낮은 클럭으로 실행할 수 있기 때문입니다. 이때도 저널 쓰기가 가장 큰 부분입니다. 앞 메시지의 처리가 끝난 뒤에 다음 메시지를 넣으므로, 느린 주문 뒤에서 대기하는 시간은 포함되지 않습니다. 컴퓨터에 따라 다르므로 직접 재 보세요. 디스크 동기화 때문에 가끔 더 오래 걸리며, 특히 macOS에서 그렇습니다([사용 전에 알아둘 점](#사용-전에-알아둘-점)).

이 값은 벤치마크입니다. 거래소를 오가는 시간까지 포함해 실행 중에 실제로 걸린 시간은 [`tp latency`](latency.md)로 봅니다.

다른 부하로 측정하려면 주문 수와 메시지 간격(마이크로초)을 인자로 넘기세요. 예: `-- 30000 1000`. 이 예제는 간격 동안 잠들지 않으므로 CPU가 깨어 있는 상태의 값입니다. 코어가 잠들었다 깰 때의 값은 `tp paper`를 실행한 뒤 [`tp latency`](latency.md)로 봅니다. [`--spin-ms`](cli.md#tp-paper)로 `tp paper`의 코어가 잠들지 않게 할 수 있습니다.

## 시세가 몰릴 때

```sh
cargo run --release -p tp-cli -- burst
```

시장이 크게 움직이면 코어가 처리하는 속도보다 시세가 빨리 들어올 수 있습니다. 이때 시세는 기다리고, 주문에 관한 것은 모두 시세를 앞질러 갑니다.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 20, "rankSpacing": 36}}}%%
flowchart LR
    X[거래소<br/>어댑터] --> EV
    O[운영자] --> EV
    M1[시세<br/>스레드 1] --> Q1
    M2[시세<br/>스레드 2] --> Q2
    subgraph inbox [수신함]
        EV[이벤트]
        Q1[링 버퍼,<br/>넘침 큐]
        Q2[링 버퍼,<br/>넘침 큐]
    end
    EV ==>|먼저| C[코어]
    Q1 -->|다음| C
    Q2 -->|다음| C
```

- **순서**: 코어는 시각이 된 타이머, 이벤트(응답, 체결, 운영자 명령), 시세 순으로 꺼냅니다. 이벤트를 연달아 32개 꺼내면 기다리던 시세를 하나 처리하므로, 어느 쪽도 계속 밀리지 않습니다. 이벤트끼리는 보낸 순서를 지킵니다. 이때 처리하는 시세 하나를 빼면, 이벤트를 보낸 뒤에 넣은 시세가 그 이벤트를 앞지르지 않습니다.
- **시세 스레드가 여럿일 때**: 한 스레드가 보낸 시세는 순서를 지킵니다. 스레드끼리는 코어가 그 순간 볼 수 있는 맨 앞 시세들을 비교해 먼저 넣은 것을 꺼냅니다. 모든 스레드를 통틀어 하나의 순서를 보장하지는 않으며, 잠시 뒤에 보이는 시세가 더 오래된 것일 수 있습니다. 기다리면 다른 처리까지 늦어지므로 코어는 기다리지 않습니다. `tp paper`에도 시세 스레드가 두 개 있지만 수신함에 넣기 전에 [하나로 합치므로](live.md#두-연결로-받기) 링 버퍼는 하나만 씁니다.
- **버리지 않음**: 링 버퍼에는 잠금이 없고, 넣는 쪽과 꺼내는 쪽이 하나씩입니다. 버퍼가 가득 차면 코어가 따라잡을 때까지 뒤에 있는 넘침 큐로 넘기므로, 시세 스레드는 빈 자리를 기다리지 않습니다. 넘침 큐에는 잠금이 있고, 양쪽 모두 짧게만 잡습니다. 크기 제한이 없어서 시세가 코어보다 빠르게 들어오는 동안에는 메모리 사용량이 계속 늘어납니다.
- **시세를 보고 내는 주문**: 전략이 어떤 호가를 보고 낸 주문은 그 호가가 기다린 만큼 늦습니다. 밀린 시세를 앞지르는 것은 이벤트나 타이머에서 나온 주문뿐입니다.
- **기록**: 수신함이 어떤 순서로 넘기든 코어로 들어가는 길은 `Node::turn` 하나이고, 코어가 처리하기 직전에 같은 시각으로 입력을 기록합니다. 따라서 입력 기록은 도착한 순서가 아니라 처리한 순서이며, [`tp rerun`](cli.md#tp-rerun)으로 다시 실행하면 같은 저널이 나옵니다.

[`tp burst`](cli.md#tp-burst)는 이 동작을 확인하는 부하 테스트입니다. 여러 스레드가 시세 수십만 건이 항상 밀려 있도록 유지합니다. 호가는 메모리에서 만들므로 소켓, TLS, JSON 해석이 없습니다. 같은 프로세스 안의 모의 거래소는 모든 주문을 바로 체결시키고, 전략은 체결을 받을 때마다 다음 주문을 냅니다. 호가를 보고 주문하지는 않습니다. 그런 주문은 호가가 밀린 만큼 늦어집니다. 세 가지 시간을 측정합니다.

| 행 | 시작 | 끝 |
|---|---|---|
| `quote` | 시세 스레드가 호가를 보냄 | 코어가 꺼냄 |
| `fill` | 모의 거래소가 체결을 보냄 | 코어가 꺼냄 |
| `order` | 모의 거래소가 체결을 보냄 | 다음 주문을 게이트웨이에 넘김. 장부, 전략의 판단, 주문 엔진의 검사, 저널 기록을 포함 |

시세는 오래 기다립니다. 다른 일을 하지 않는 컴퓨터에서 기본 설정으로 실행하면 `order`의 p99는 1ms보다 짧지만, 일부 주문은 수 밀리초가 걸릴 수 있습니다. 쓰기가 디스크 동기화를 기다리는 것이 원인일 수 있습니다([사용 전에 알아둘 점](#사용-전에-알아둘-점)). 네트워크와 실제 거래소는 포함하지 않으며, 컴퓨터에 따라 다릅니다.

리눅스에서는 `--core-cpu`와 `--feed-cpus`로 코어와 시세 스레드에 CPU를 하나씩 따로 주고, `--shared-cpus`로 `tp`의 나머지 스레드를 그 CPU에서 떼어 놓을 수 있습니다. `tp paper`에도 같은 옵션이 있습니다. 다른 운영체제에서는 CPU를 지정하지 않고 실행합니다.

## 사용 전에 알아둘 점

- 엔진은 세 가지를 전제합니다. 거래소는 유효 시간이 지난 요청을 버리고, "없음"은 그 주문이 존재한 적이 없다는 뜻이며, 스냅샷은 한 시점의 계좌 상태입니다. [거래소 추가](live.md#주문)를 참고하세요.
- 디스크 동기화가 끝날 때까지 같은 파일의 `write`가 대기할 수 있습니다. 특히 macOS에서 두드러지며, 파일 시스템에 따라 리눅스에서도 발생할 수 있습니다. macOS에서는 이와 겹친 주문이 수 밀리초, 드물게는 10ms 넘게 걸립니다. 동기화는 줄을 쓴 지 0.1초 뒤에 시작하므로 직전에 다른 주문이 있었을 때만 영향을 받습니다. [`log.rs`](../../crates/execution/src/log.rs)의 `FLUSH_EVERY`로 간격을 늘리면 늦어지는 주문은 줄고, 정전 때 잃을 수 있는 줄은 늘어납니다.
- 엔진은 시계, 파일, 소켓을 직접 다루지 않습니다. 할 일의 목록을 반환하면 `tp_runtime::Node`가 순서대로 실행합니다. `Node` 없이 쓴다면 저널에 줄을 먼저 쓴 뒤에 그다음 요청을 보내야 합니다.
- 확인된 주문을 거래소가 "없음"이라고 응답하면 주문을 열린 상태로 둡니다. 1초 뒤에 다시 조회하고 그때마다 알림을 내며, 이 주문을 강제로 종료하는 명령은 없습니다.
- 연결이 정상인 동안에는 거래소가 스냅샷 요청에 응답하지 않아도 새 주문을 허용합니다. 요청은 2초마다 반복합니다.
- 스냅샷의 시각(`as_of`)은 마지막으로 적용한 스냅샷의 시각과만 비교합니다. 재연결한 뒤의 요청에 거래소가 끊기기 전 상태로 응답하면 연결은 정상이 되고, 그 사이의 체결은 다음 스냅샷까지 빠져 있을 수 있습니다. 어댑터는 이런 응답을 전달하면 안 됩니다.
- 취소에 쓸 한도가 남아 있는지는 주문을 받을 때 확인하지만 따로 예약해 두지는 않습니다. 조회와 스냅샷도 같은 한도를 쓰므로 취소가 다음 구간까지 대기할 수 있습니다. 그동안 데드맨 스위치는 연장되지 않습니다.
- 끝난 주문은 끝난 지 6시간 뒤에, 체결과 펀딩 정산은 마지막 스냅샷보다 6시간 넘게 오래되면 메모리에서 지우며, 이 값은 바꿀 수 없습니다. 그 뒤에는 같은 주문 ID를 다시 쓸 수 있고, 그보다 오래된 체결은 무시합니다. `Node`의 장부도 같은 기간의 체결과 정산만 보관하고, 더 오래된 것은 합계만 남깁니다. 백테스트는 왕복 거래를 계산해야 하므로 모두 보관합니다. `OrderIds::random`은 프로세스마다 다른 ID를 만듭니다.
- 강제 청산과 자동 디레버리징(ADL)은 처리하지 않습니다. 그 체결은 엔진이 내지 않은 주문의 체결로 들어옵니다. 알림을 내고 어느 전략에도 속하지 않는 포지션에 반영하며, 전략별 포지션은 그대로 둡니다.

## 테스트

대부분의 규칙은 [`engine.rs`](../../crates/execution/tests/engine.rs)에서 테스트합니다. 엔진에 이벤트를 하나씩 넣어 결과를 확인합니다. `cargo test -p tp-execution`으로 실행합니다.

| 규칙 | 테스트 |
|---|---|
| 저널이 먼저 | `the_intent_is_logged_before_the_order_is_sent`, [`node.rs`](../../crates/runtime/tests/node.rs)의 `every_send_comes_after_the_append_of_the_lines_before_it` |
| 주문 이벤트 먼저, 시세는 버리지 않음 | [`tp-inbox`](../../crates/inbox/src/inbox.rs)의 `events_are_taken_before_market_data_that_came_earlier`, `market_data_gets_through_between_many_events`, `an_event_overtakes_market_data_that_the_same_thread_pushed_after_it`, [여러 스레드로 하는 테스트](../../crates/inbox/tests/inbox.rs)의 `two_threads_keep_the_order_through_the_spill`, `every_feed_keeps_its_own_order_among_others`, `no_wake_up_is_lost` |
| 처리한 순서대로 기록 | [`node.rs`](../../crates/runtime/tests/node.rs)의 `inputs_are_recorded_in_the_order_they_were_handled`, `the_order_of_arrival_would_give_another_journal`, `a_run_fed_by_several_threads_gives_the_same_journal_again` |
| 두 번 보내지 않음 | `an_unanswered_order_is_looked_up_and_never_sent_again`, `an_id_is_one_order` |
| 대조가 먼저 | `nothing_is_placed_before_the_account_is_reconciled`, `a_snapshot_asked_before_the_reconnect_does_not_open_the_gate`, `a_snapshot_without_an_answer_is_requested_every_2_seconds_after_a_reconnect`, `a_snapshot_older_than_the_last_one_does_not_open_the_gate_and_is_requested_again` |
| 체결은 한 번만 | `the_same_fill_counts_once_and_order_of_arrival_does_not_matter`, `fills_of_two_symbols_may_have_the_same_number` |
| 체결이 다 온 뒤에 종료 | `a_close_that_overtakes_its_fills_waits_for_them`, `an_order_that_ended_while_we_were_away_is_looked_up` |
| 취소 | `a_cancel_waits_until_the_order_is_known_to_exist_and_is_retried` |
| 전략 분리 | `a_strategy_cannot_touch_what_is_not_its_own`, `a_reducing_order_counts_every_order_already_out_on_its_side`, `a_strategy_can_close_its_share_while_another_one_holds_the_opposite` |
| 종목 규칙 | `orders_the_venue_would_reject_are_not_sent`, `a_rest_below_the_minimum_can_be_closed` |
| 요청 한도 | `new_orders_always_leave_room_to_cancel_everything`, `a_429_holds_requests_back_and_cancels_go_first_when_it_lifts`, `requests_that_waited_for_the_limit_are_not_sent_while_disconnected`, `a_venue_without_a_verified_limit_is_refused_at_startup` |
| 포지션 불일치 | `an_unexplained_position_blocks_the_symbol_until_a_person_adopts_it`, `a_position_that_the_exchange_does_not_know_is_a_mismatch`, `a_fill_at_the_time_of_the_snapshot_is_part_of_it`, `fills_newer_than_the_snapshot_are_not_a_mismatch`, `a_position_from_elsewhere_that_is_closed_ends_the_mismatch`, `fills_that_explain_the_difference_end_the_mismatch`, `a_position_that_is_behind_for_one_snapshot_blocks_for_2_seconds`, `a_position_that_is_ahead_for_one_snapshot_blocks_for_2_seconds`, `a_mismatch_that_stays_is_checked_once_after_2_seconds_and_then_every_60`, `only_cancels_pass_while_the_position_differs` |
| 펀딩 | `the_same_funding_twice_is_logged_once`, `funding_settled_while_disconnected_is_found_at_reconciliation`, `a_payment_that_nobody_owns_is_logged_and_changes_no_position`, `a_journal_from_before_funding_still_loads`; [`funding.rs`](../../crates/portfolio/tests/funding.rs)의 `funding_of_all_strategies_sums_to_the_accounts_exactly`, `a_fill_that_arrives_late_changes_the_funding_it_preceded`; [`node.rs`](../../crates/runtime/tests/node.rs)의 `a_restarted_core_has_the_same_funding_in_its_ledger` |
| 밖에서 낸 주문 | `a_fill_of_an_order_from_elsewhere_belongs_to_no_strategy`, `an_order_from_elsewhere_is_left_alone_and_reported_once` |
| 맞지 않는 답 | `a_fill_after_the_end_of_an_order_still_corrects_the_position`, `a_live_order_that_the_exchange_denies_stays_open_and_is_queried`, `an_order_that_is_open_after_it_was_refused_is_canceled`, `fills_of_an_order_that_was_closed_as_refused_are_fetched_within_2_seconds`, `not_found_is_final_by_the_clock_of_the_exchange` |
| 정지 | `halting_cancels_everything_and_lets_positions_shrink` |
| 데드맨 스위치 | `the_dead_man_is_extended_for_as_long_as_the_link_is_up`, `no_order_is_sent_close_to_the_time_that_the_exchange_has`, `the_switch_is_set_again_right_after_a_reconnect_without_orders` |
| 6시간 뒤에 지움 | `a_closed_order_is_forgotten_6_hours_later_by_the_clock_that_closed_it`, `a_fill_that_comes_again_after_hours_counts_once`, [`node.rs`](../../crates/runtime/tests/node.rs)의 `a_node_keeps_only_the_fills_that_a_late_one_can_still_come_before` |
| 비정상 종료 | `an_order_sent_just_before_the_crash_is_found_after_it`, `restart_gives_exactly_the_state_that_was_running` |
| 손상된 저널, [`log.rs`](../../crates/execution/src/log.rs) | `a_torn_tail_is_cut_and_writing_continues_after_it`, `a_broken_line_in_the_middle_is_an_error` |
| 디스크의 저널에서 복원, [`node.rs`](../../crates/runtime/tests/node.rs) | `a_node_killed_after_sending_comes_back_and_does_not_buy_twice` |
| 컴퓨터 장애로 사라진 줄, [`node.rs`](../../crates/runtime/tests/node.rs) | `a_fill_of_an_order_whose_line_was_lost_is_reported_and_counted_outside`, `an_open_order_whose_line_was_lost_is_reported` |
| 저널을 디스크에 쓰기, [`log.rs`](../../crates/execution/src/log.rs) | `a_line_is_in_the_file_when_append_returns`, `a_failed_sync_is_returned_by_a_later_append`, `a_failed_sync_is_returned_when_finishing`, `dropping_the_log_waits_for_the_sync_of_the_last_line` |
| 모두 함께, [`chaos.rs`](../../crates/backtest/tests/chaos.rs) | `after_any_bad_day_our_books_equal_the_venues` |

`chaos.rs`는 각 상황이 끝날 때 양쪽 어디에도 미체결이거나 상태를 모르는 주문이 없는지, 전략별 포지션, 현금, 수수료, 펀딩비의 합이 거래소와 최소 단위까지 같은지 확인합니다. `CHAOS_RUNS=20000`을 지정하면 더 많이 실행할 수 있습니다.
