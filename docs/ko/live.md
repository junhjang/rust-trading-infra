# 페이퍼 트레이딩과 거래소 연결

[English](../live.md) | 한국어

[전략](strategies.md)을 실시간으로 실행하는 방법과 다른 거래소를 추가하는 방법을 설명합니다.

## 페이퍼 트레이딩

```sh
tp paper --seconds 20 --out paper-synthetic      # 합성 시세
tp paper --live --seconds 60 --out paper-live    # OKX의 실제 공개 시세
```

수량을 나눠 사는 예제 전략(`Slicer`)을 실시간으로 실행합니다. 체결은 모의 거래소가 계산합니다. 실제 시세는 연결 하나로 받으며, 끊긴 동안에는 이전 호가로 체결하지 않습니다. 비정상 종료를 재현하기 위해 중간에 정리 없이 코어를 버리고, 새 코어가 `--out` 디렉터리의 주문 저널(`orders.jsonl`)만으로 이어 갑니다. 끝나면 포지션이 모의 거래소와 같은지 출력합니다. 옵션은 [`tp paper`](cli.md#tp-paper)에 있습니다.

직접 만든 전략으로 모의 매매를 하려면 [이름을 붙이고](strategies.md#실행하기) `tp paper --config`를 쓰세요. 이때는 중단 없이 끝까지 실행합니다.

다른 프로그램에 통합하려면 [`paper.rs`](../../crates/cli/src/paper.rs)처럼 `tp_runtime::Node`를 만드세요. `Node`는 전략, 주문 엔진, 장부를 묶고 입력을 하나씩 처리합니다.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 22, "rankSpacing": 44}}}%%
flowchart LR
    M[시세] --> S
    V[응답과<br/>체결] ---> E
    subgraph node [Node]
        S[전략] -->|주문| E[주문 엔진]
        E -->|알림| S
        E -->|체결| L[장부]
    end
    E -->|먼저| J[(주문<br/>저널)]
    E -->|다음| G[게이트웨이]
```

| `Input` | 내용 |
|---|---|
| `Market(record)` | 시세 |
| `Venue(venue, event)` | 거래소의 응답과 주문 이벤트 |
| `Time` | 시간 경과. `Core::next_deadline()` 시각에 보냄 |
| `Operator(venue, op)` | 운영자 명령(`Halt`, `Resume`, `AdoptOutside`). [주문을 막는 경우](order-engine.md#주문을-막는-경우) 참고 |

`Node`는 저널에 줄을 쓴 다음에 그 뒤의 요청을 보내며, 디스크 동기화를 기다리지는 않습니다. `OrderLog`의 스레드가 약 0.1초 안에 디스크에 동기화합니다. 프로세스가 비정상 종료돼도 잃는 것이 없습니다. 정전이 나면 마지막 동기화 이후의 줄을 잃을 수 있고, 엔진은 그 주문을 거래소를 통해서만 알게 됩니다([컴퓨터 장애](order-engine.md#컴퓨터-장애)). 디스크 동기화가 실패하면 다음 줄을 쓸 때 오류를 내고 노드가 멈춥니다. 소요 시간은 [얼마나 빠른가](order-engine.md#얼마나-빠른가)를 참고하세요.

`Node::record_to`는 모든 입력을 파일에 기록합니다. `tp_runtime::rerun`은 그 입력을 새 코어에 다시 넣고 주문 저널을 비교합니다. `tp paper`의 기록을 [`tp rerun`](cli.md#tp-rerun)으로 재실행할 때 이 기능을 씁니다. 기록은 코어를 지연시키지 않으므로, 프로세스가 비정상 종료되면 마지막 1초의 입력을 잃을 수 있습니다. `Node::measure_to`는 같은 방식으로 [구간별로 걸린 시간](latency.md)을 기록합니다.

재시작할 때는 `Node`를 만들기 전에 그날의 시세를 `Core::warm_up`에 넣어 전략의 상태를 복원하세요. `paper.rs`의 `Slicer`는 이전 시세가 필요 없어 이 과정을 생략합니다. 주문 저널 하나는 한 프로세스만 써야 합니다.

## 거래소 추가하기

### 주문

주문을 보내려면 `Gateway`를 구현합니다.

```rust
pub trait Gateway {
    fn send(&mut self, request: VenueRequest);
}
```

| `VenueRequest` | 거래소에 보낼 요청 |
|---|---|
| `Place { order, expires_at }` | 주문 접수. `expires_at` 이후에 도착하면 거래소가 버리도록 설정 |
| `Cancel { id }` | 주문 취소 |
| `Lookup { id }` | 주문 조회 |
| `Snapshot { ask, since }` | 미체결 주문, 포지션, `since` 이후의 체결과 펀딩비를 조회. 응답에 같은 `ask`를 담아 반환 |
| `ExtendDeadMan { until }` | `until` 전에 갱신하지 않으면 모든 미체결 주문이 취소되도록 예약 |

`send`는 블로킹하면 안 됩니다. 전송에 실패하면 그대로 반환하세요. 엔진이 주문을 조회해서 결과를 알아냅니다. 응답과 주문 이벤트는 `VenueEvent`로 바꿔 `Input::Venue(venue, event)`로 보냅니다.

| `VenueEvent` | 보내는 시점 |
|---|---|
| `Connected`, `Disconnected` | 주문 연결 상태가 바뀜 |
| `Placed { id, ts_event }` | 주문이 접수됨. `ts_event`는 거래소가 주문을 받은 시각이고, 응답에 없으면 `None`. [지연 측정](latency.md)에만 씀 |
| `Refused { id, reason }` | 거래소가 새 주문을 거절함 |
| `CancelRefused { id }` | 취소할 주문이 없었음 |
| `Found(report)`, `NotFound { id, as_of }` | 조회 결과. `NotFound`는 주문이 거래소에 도착한 적이 없다는 뜻임. 취소된 주문을 금방 지우는 거래소도 있으므로 주문 내역도 함께 조회하세요 |
| `Report(report)`, `Fill(fill)` | 주문 상태가 바뀌거나 체결됨 |
| `Funding(funding)` | 거래소가 펀딩비를 정산함. `ts_event`는 펀딩 시각 그 자체여야 하고, 실시간 알림과 내역 조회에서 같아야 함. 시각이 다르면 별개의 정산으로 처리함 |
| `Snapshot(snapshot)` | 스냅샷 결과 |
| `RateLimited { retry_after_s }` | 거래소가 429로 응답함. 그 요청이 주문이었으면 `Refused`도 보냄 |

이벤트는 중복되거나 순서가 바뀌어도 됩니다. 엔진의 처리 방식은 [주문 엔진](order-engine.md)을 참고하세요.

스냅샷은 한 시점의 계좌 상태여야 합니다. `positions`에는 `as_of`까지의 체결이 모두 반영돼 있어야 하고, 그 이후의 체결은 하나도 없어야 합니다. 여러 번 요청해서 조합해야 한다면 그 사이에 체결이 없었는지 확인하고, 있었으면 처음부터 다시 요청하세요. 그러지 않으면 체결로 설명되지 않는 포지션이 생겨, 이후 스냅샷과 일치하거나 `Operator::AdoptOutside`로 차이를 인정할 때까지 엔진이 그 종목의 새 주문을 거부합니다.

수량은 코인 단위입니다. 계약 수를 쓰는 거래소라면 게이트웨이에서 양방향으로 변환하세요.

### 시세

[상시 수집](collecting.md#거래소-추가하기)에 설명된 대로 `VenueCodec`을 구현합니다. 저장, 빠진 체결 찾기, 재생은 수정 없이 그대로 동작합니다.
