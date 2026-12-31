# 설치

[English](../installation.md) | 한국어

macOS나 Linux에 Rust 1.88 이상([rustup](https://rustup.rs))이 필요합니다. 본인의 Rust 프로젝트에서 크레이트만 쓰려면 [라이브러리로 쓰기](#라이브러리로-쓰기)를 보세요.

## Cargo

```sh
cargo install --locked --git https://github.com/junhjang/rust-trading-infra tp-cli --features tls
```

`~/.cargo/bin/tp`가 설치됩니다. `--features tls`를 빼면 외부에 연결하는 `tp run`, `tp fetch`, `--live` 옵션을 쓸 수 없습니다.

## 소스에서 빌드

```sh
git clone https://github.com/junhjang/rust-trading-infra.git
cd rust-trading-infra
cargo build --release -p tp-cli --features tls
./target/release/tp --version
```

저장소에서 예제를 실행할 수 있습니다.

| 예제 | 설명 |
|---|---|
| `cargo run --release -p tp-cli --example my_strategy -- backtest --config crates/cli/examples/breakout.toml` | 직접 만든 전략을 백테스트. 먼저 `tp demo`를 실행 |
| `cargo run --release -p tp-replay --example read_day` | 저장한 하루를 읽음. 먼저 `tp demo`를 실행 |
| `cargo run --release -p tp-backtest --example queue` | [대기 순서 가정](backtesting.md#대기-순서-가정) 세 가지를 비교 |
| `cargo run --release -p tp-runtime --example latency` | 주문이 나가기까지 [얼마나 걸리는지](order-engine.md#얼마나-빠른가) 측정 |
| `cargo run --release -p tp-cli --example throughput` | 하루치를 저장하고 읽고 백테스트하는 데 [얼마나 걸리는지](collecting.md#얼마나-빠른가) 측정 |

## 라이브러리로 쓰기

crates.io에는 올리지 않았습니다. Git 의존성으로 추가하세요.

```toml
[dependencies]
tp-schema = { git = "https://github.com/junhjang/rust-trading-infra" }
tp-strategy = { git = "https://github.com/junhjang/rust-trading-infra" }
tp-backtest = { git = "https://github.com/junhjang/rust-trading-infra" }
tp-execution = { git = "https://github.com/junhjang/rust-trading-infra" }
tp-limits = { git = "https://github.com/junhjang/rust-trading-infra" }
```

[전략을 작성](strategies.md)하는 데는 이것으로 충분합니다. [백테스트](backtesting.md)까지 하려면 저장한 데이터를 읽는 `tp-store`와 `tp-replay`, 또는 합성 데이터를 만드는 `tp-synth`를 추가하세요. `tp-cli`에는 [`tp`의 모든 명령](strategies.md#실행하기)이 들어 있어서 직접 만든 전략도 같은 명령으로 실행할 수 있습니다. `tp-portfolio`에는 왕복 거래와 성과 지표가 있습니다. 버전을 고정하려면 각 줄에 `rev = "<commit>"`을 추가하세요.

### 크레이트 목록

**데이터**

| 크레이트 | 내용 |
|---|---|
| [`tp-schema`](../../crates/schema) | 공통 타입: 시각, 가격, 수량, 금액, 시세 레코드, 주문 |
| [`tp-collector`](../../crates/collector) | WebSocket 연결, 재연결과 사전 갱신, 요청 한도를 지키는 REST 요청 |
| [`tp-journal`](../../crates/journal) | 원본 메시지 쓰기와 읽기 |
| [`tp-normalize`](../../crates/normalize) | 거래소별 메시지 해석, 두 연결 합치기, 빠진 체결 찾기 |
| [`tp-store`](../../crates/store) | 하루 단위 Parquet 파일, 읽기, 복제본, 보관 기간 |
| [`tp-quality`](../../crates/quality) | 놓친 체결 복구, 공식 1분봉과 비교, 메시지 형식 변화 감지 |
| [`tp-ops`](../../crates/ops) | 연결 감시, 놓친 체결 요청, 하루 마무리 |
| [`tp-sources`](../../crates/sources) | 거래소가 주지 않는 데이터: 스테이블코인 공급량, 환율 |
| [`tp-replay`](../../crates/replay) | 여러 거래소의 데이터를 시간순으로 합쳐 읽기 |

**매매**

| 크레이트 | 내용 |
|---|---|
| [`tp-strategy`](../../crates/strategy) | 전략 인터페이스와 예제 전략 |
| [`tp-execution`](../../crates/execution) | 주문 엔진 |
| [`tp-portfolio`](../../crates/portfolio) | 전략별 포지션과 손익, 왕복 거래, 성과 |
| [`tp-runtime`](../../crates/runtime) | 전략, 주문 엔진, 장부를 실시간으로 함께 실행하고, 입력을 기록해 재실행 |
| [`tp-backtest`](../../crates/backtest) | 백테스트, 모의 거래소, 페이퍼 트레이딩 |

**공통**

| 크레이트 | 내용 |
|---|---|
| [`tp-limits`](../../crates/limits) | 요청 한도 관리 |
| [`tp-inbox`](../../crates/inbox) | 코어 앞의 큐: 주문 이벤트를 먼저 꺼내고, 시세는 버리지 않는 링 버퍼로 전달 |
| [`tp-threads`](../../crates/threads) | 지연에 민감한 스레드에 전용 CPU를 지정(리눅스) |
| [`tp-telemetry`](../../crates/telemetry) | 지연 분포, 실패 기록, 알림 |
| [`tp-synth`](../../crates/synth) | 테스트에 쓰는 합성 시세와 모의 거래소 |
| [`tp-cli`](../../crates/cli) | `tp` 명령. 직접 만든 전략을 위한 라이브러리이기도 함 |

## 설치 확인

```console
$ tp --version
tp 0.1.0
$ tp demo
```

`tp demo`의 모든 항목이 `[ OK ]`면 정상적으로 설치된 것입니다.

## 다음 문서

- [시작하기](getting-started.md): 데모 결과 살펴보기
- [명령](cli.md): `tp`의 명령과 옵션
