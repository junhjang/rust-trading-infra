# 전략 작성

[English](../strategies.md) | 한국어

전략은 `tp_strategy::Strategy`를 구현한 타입입니다. 같은 전략을 [백테스트](backtesting.md)와 [페이퍼 트레이딩](live.md)에서 그대로 실행합니다. 전체 예제는 [`my_strategy.rs`](../../crates/cli/examples/my_strategy.rs)에 있습니다.

## Strategy

```rust
pub trait Strategy {
    fn id(&self) -> StrategyId;
    fn observe(&mut self, record: &Record);
    fn decide(&mut self, desk: &mut Desk<'_>);
    fn on_order(&mut self, update: &OrderUpdate, now: TsNs) {}
    fn next_alarm(&self) -> Option<TsNs> { None }
}
```

| 메서드 | 호출 시점 | 역할 |
|---|---|---|
| `id` | 입력을 처리하는 동안 여러 번 | 전략 이름을 반환. 언제나 같은 이름이어야 함. 주문과 포지션을 이 이름으로 관리함 |
| `observe` | 시세 레코드가 올 때마다 | 지표 등 상태를 갱신. 주문은 내지 않음 |
| `decide` | 시세, 주문 알림, 알람 뒤에 | `desk`로 주문을 내거나 취소 |
| `on_order` | 자기 주문의 상태가 바뀔 때 | 필요하면 상태를 갱신 |
| `next_alarm` | 다음 알람 시각을 정할 때 | 시세가 없어도 `decide`를 호출해야 하는 시각을 반환. 없으면 `None`. 그 시각이 지나면 더 늦은 시각을 반환해야 함. 지난 시각을 계속 반환하면 바로 다시 호출되어 시간이 진행되지 않음 |

주문은 다음 순서로 진행됩니다.

```mermaid
%%{init: {"sequence": {"width": 90, "actorMargin": 24, "diagramMarginX": 4, "mirrorActors": false}}}%%
sequenceDiagram
    participant M as 런타임
    participant S as 내 전략
    participant E as 주문 엔진
    M->>S: observe(호가)
    M->>S: decide(desk)
    S->>E: desk.submit(draft)
    Note over E: 거래소로 보냄
    E->>S: on_order(Accepted)
    M->>S: decide(desk)
    E->>S: on_order(Filled)
    M->>S: decide(desk)
```

위 그림은 알림이 입력마다 하나씩 올 때입니다. 입력 하나에서 알림이 여러 건 나오면 `on_order`로 모두 전달한 뒤 `decide`를 한 번 호출합니다.

재시작하면 전략을 새로 만들고, 그날의 시세를 처음부터 `observe`에만 전달해 상태를 복원합니다. 백테스트에서는 자동으로 처리됩니다. `Node`를 직접 실행한다면 `Core::warm_up`을 호출하세요. 이때는 `decide`를 호출하지 않으므로 주문이 나가지 않습니다. 포지션과 미체결 주문은 직접 집계하지 말고 `desk`에서 읽으세요. 주문 엔진의 저널에서 복원하므로 재시작한 뒤에도 정확합니다.

## Desk

| 메서드 | 설명 |
|---|---|
| `now()` | 현재 시각 |
| `position(venue, &symbol)` | 이 전략의 포지션 |
| `open_orders(venue)` | 이 전략의 미체결 주문 |
| `submit(draft)` | 주문을 내고 주문 ID를 반환 |
| `cancel(venue, id)` | 주문을 취소 |

## Draft

| 필드 | 설명 |
|---|---|
| `venue`, `symbol` | 거래소와 종목 |
| `side` | `Side::Buy` 또는 `Side::Sell` |
| `price` | 지정가. 예: `Price::parse("42000.1")?` |
| `qty` | 코인 수량. 예: `Qty::parse("0.05")?` |
| `tif` | `Gtc`(취소할 때까지 유효), `Ioc`(즉시 체결되는 만큼만), `PostOnly`(메이커로만) |
| `reduce_only` | 이 전략의 포지션을 줄일 때만 허용 |

## 주문 알림

| `OrderUpdate` | 뜻 |
|---|---|
| `Refused { id, why }` | 주문 엔진이 주문을 거부함. 거래소로 보내지 않음 |
| `Accepted { id }` | 주문이 거래소에 접수됨 |
| `Filled(fill)` | 체결 |
| `Closed { id, status, filled }` | 주문이 끝났고 체결도 모두 도착함. 그 뒤에 거래소가 체결을 더 보내면 알림을 내고 `Filled`를 전달함 |
| `CancelRefused { id, why }` | 취소가 거부됨. 주문은 그대로 유지됨 |

`decide`는 주문 알림 뒤에 다시 호출되며, `Refused` 뒤에도 마찬가지입니다. 나와 있는 알림을 `on_order`로 모두 전달한 뒤에 한 번 호출합니다. 이때 같은 주문을 또 내면 또 거부됩니다. 시세 레코드 같은 입력 하나에 1,000번 호출되면 운영 알림을 내고, 다음 입력이 올 때 다시 호출합니다. 거부된 주문을 다시 낼 때는 1초쯤 기다리세요. [전체 예제](../../crates/cli/examples/my_strategy.rs)의 `on_order`를 참고하세요.

거래소가 거절했다고 응답한 주문이 실제로는 접수돼 있으면 주문 엔진이 취소합니다. 전략은 그 주문의 `Accepted`를 받고, 이어서 두 번째 `Closed`를 받습니다.

`Closed`의 `status`는 `Filled`, `Canceled`, `Expired`, `Rejected`(거래소가 거절), `NotPlaced`(거래소에 도착하지 않음) 중 하나입니다. 각 상태가 되는 과정과, 응답이 유실되거나 프로세스가 비정상 종료됐을 때의 동작은 [주문 엔진](order-engine.md)에 있습니다.

주문 엔진은 다음 경우에만 주문을 거부합니다(`Refusal`).

| 이유 | 경우 |
|---|---|
| `UnknownInstrument`, `OffTick`, `OffLot`, `TooSmall` | 호가 단위, 수량 단위, 최소 주문 금액에 맞지 않음. 포지션을 줄이는 주문은 최소 금액보다 작아도 됨 |
| `RateLimited` | 남은 요청 한도로 이 주문과 모든 미체결 주문의 취소를 보낼 수 없음([자세히](order-engine.md#주문을-막는-경우)) |
| `NotConnected`, `NotReconciled`, `PositionMismatch` | 연결되지 않았거나, 아직 거래소와 상태가 일치하지 않음 |
| `NotOwner`, `ExceedsOwnPosition` | 다른 전략의 주문을 취소하거나, 자기 포지션보다 많이 줄이려 함. 같은 방향의 미체결 주문도 합산함 |
| `IdReused`, `UnknownOrder`, `AlreadyClosed` | 잘못된 요청 |
| `Halted` | 운영자가 매매를 정지함. 포지션을 줄이는 주문만 받음 |

## 실행하기

전략에 이름을 붙여 `tp_cli::run`에 넘기면, `tp`의 모든 명령을 갖춘 자신만의 프로그램이 됩니다.

```rust
use tp_cli::Strategies;

fn main() -> std::process::ExitCode {
    tp_cli::run(Strategies::examples().with("breakout", |setup| {
        let (window, size) = (setup.get("window")?, setup.qty("size")?);
        Ok(Some(Box::new(Breakout::new(setup.venue, setup.symbol.clone(), window, size))))
    }))
}
```

이름과 설정값은 설정 파일에 지정합니다.

```toml
[strategy]
name = "breakout"
window = [15, 30, 60]  # 목록이면 값마다 모두 실행한다
size = "0.05"
```

| 호출 | 반환값 |
|---|---|
| `setup.get("window")?` | 설정값. `usize`, `f64`, `bool`처럼 문자열에서 파싱할 수 있는 타입을 지원 |
| `setup.qty("size")?` | 수량 타입으로 변환한 설정값 |
| `Ok(None)` | 유효하지 않은 조합이므로 이 설정은 건너뜀 |

설정이 빠졌거나, 이름이 잘못됐거나, 숫자가 아니면 실행하기 전에 오류를 냅니다. 저장소에 [전체 프로그램](../../crates/cli/examples/my_strategy.rs)과 [설정 파일](../../crates/cli/examples/breakout.toml)이 있습니다.

```console
$ tp demo    # 합성 시세로 하루를 만든다
$ cargo run --release -p tp-cli --example my_strategy -- backtest --config crates/cli/examples/breakout.toml
```

같은 프로그램에서 [`paper --config`](cli.md#tp-paper)로 페이퍼 트레이딩을 할 수 있습니다. 이때는 설정마다 값이 하나여야 하므로, 파일을 복사해 `window = 15`로 바꿔서 쓰세요. 나중에 [`rerun`](cli.md#tp-rerun)으로 주문을 다시 비교할 수 있습니다.

## 예제 전략

`tp_strategy::examples`에 두 가지가 있습니다. `tp backtest`에서 `MovingAverageCross`의 이름은 `moving_averages`입니다.

| 전략 | 동작 |
|---|---|
| `Slicer` | 목표 수량을 일정 시간에 걸쳐 나눠 매수(TWAP). 조각마다 매수 호가에 지정가로 걸고, 시간이 지나면 남은 수량을 즉시 체결 |
| `MovingAverageCross` | 1분봉 종가의 단기 이동평균이 장기 이동평균보다 높으면 지정한 수량만큼 매수 포지션, 낮으면 매도 포지션을 보유 |

## 다음 문서

- [백테스트](backtesting.md): 저장한 시세로 전략 실행하기
- [페이퍼 트레이딩](live.md): 실시간으로 실행하기
