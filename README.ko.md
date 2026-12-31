# rust-trading-infra

[English](README.md) | 한국어

[![CI](https://github.com/junhjang/rust-trading-infra/actions/workflows/ci.yml/badge.svg)](https://github.com/junhjang/rust-trading-infra/actions/workflows/ci.yml)

Binance USDⓈ-M과 OKX를 지원하는 Rust 시세 수집기와 주문 엔진입니다. 실행 파일 하나로 동작하며 데이터베이스가 필요 없습니다. 실제 주문은 내지 않으며 체결은 모두 모의입니다.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 18, "rankSpacing": 26, "subGraphTitleMargin": {"bottom": 6}}}}%%
flowchart TD
    X[거래소]
    subgraph record [기록: 별도 프로세스]
        direction LR
        A[연결<br/>a] --> J[(원본<br/>메시지)]
        B[연결<br/>b] --> J
        J -->|먼저<br/>온 것| P[(하루치<br/>Parquet)]
    end
    subgraph trade [매매]
        direction LR
        N[a와 b 중<br/>먼저 온 것] ==> ST[전략]
        ST ==>|주문| E[주문<br/>엔진]
        E -->|체결| ST
        E <==> S[모의<br/>거래소]
    end
    X --> record
    X ==>|실시간: a와 b| trade
    record -.->|백테스트| trade
```

**시세** ([동작 방식](docs/ko/collecting.md))

- 모든 시세를 연결 두 개로 동시에 받고, 먼저 도착한 것을 저장합니다. 놓친 호가는 거래소에 다시 요청할 수 없으므로, 한 연결이 끊겨도 다른 연결이 계속 받도록 했습니다.
- `tp run`은 멈춘 연결을 다른 연결과 비교해 몇 초 안에 감지하고 재연결합니다. 거래소가 연결을 끊는 시점이 되기 전에 미리 재연결하기도 합니다.
- Binance와 OKX는 체결에 연속된 번호를 매깁니다. 두 연결이 모두 놓친 체결은 다음 체결이 도착할 때 드러나며, 바로 번호로 다시 요청합니다. 호가는 다시 받을 수 없으므로 호가가 없던 시간을 기록하고, 백테스트는 그동안 이전 호가를 쓰지 않습니다.
- 호가창도 수집할 수 있습니다(`depth = true`). 변경분을 이어 붙여 호가창을 만들고 누락이 있는지 확인하며, [하루 중 어느 시각의 호가창](docs/ko/collecting.md#호가창)이든 재구성할 수 있습니다. 백테스트에는 쓰지 않습니다.
- 무기한 선물의 마크 가격과 펀딩비율도 수집합니다. 실시간으로 받은 비율은 거래소가 확정한 값과 비교합니다.
- UTC 하루가 끝나면 원본 메시지로 그날의 Parquet 파일을 만들고 거래소 공식 1분봉과 비교합니다. 다시 만들어도 바이트까지 같은 파일이 나옵니다.

**거래소가 주지 않는 데이터** ([동작 방식](docs/ko/sources.md))

- 이더리움에서 USDT와 USDC가 발행되고 소각된 기록을 컨트랙트의 이벤트 로그에서 읽습니다. 하루치 이벤트의 합이 컨트랙트가 따로 관리하는 총공급량의 변화와 일치하는지 검사해, 노드가 빠뜨린 이벤트를 찾아냅니다. 발행됐지만 아직 시장에 풀리지 않고 발행사가 보유한 USDT 물량도 저장합니다.
- 유럽중앙은행의 유로 기준환율을 하루에 한 번 저장합니다.
- `tp fetch`라는 별도 프로세스가 요청하므로, 노드가 응답하지 않아도 시세 수집에는 영향이 없습니다. 요청, 원본 저장, Parquet 저장은 공통 코드가 처리하므로, 새 출처를 추가할 때는 무엇을 요청하고 어떻게 해석하고 검사할지만 구현하면 됩니다.

**주문** ([동작 방식](docs/ko/order-engine.md))

- 백테스트와 페이퍼 트레이딩이 같은 전략 코드와 같은 주문 엔진을 씁니다.
- 페이퍼 트레이딩의 시세도 연결 두 개로 받습니다. 전략에는 먼저 도착한 것을 전달하고, 한 연결이 끊겨도 다른 연결이 살아 있으면 시세가 이어집니다. OKX가 연결을 끊기 전에 미리 재연결하지만, 두 연결을 비교해 멈춘 쪽을 찾는 일은 `tp run`만 합니다([동작 방식](docs/ko/live.md#두-연결로-받기)).
- 주문은 보내기 전에 저널 파일에 기록합니다. 프로세스가 비정상 종료돼도 재시작하면 모든 주문을 알고 있으므로 두 번 보내지 않습니다. 응답이 없으면 거래소에 그 주문을 조회합니다. [정전](docs/ko/order-engine.md#컴퓨터-장애)이 나면 마지막으로 완료된 디스크 동기화 이후의 줄이 빠질 수 있습니다.
- 주문에 관한 이벤트는 시세를 앞지릅니다. 타이머, 거래소의 응답, 체결, 운영자 명령을 시세보다 먼저 처리하고, 이벤트를 연달아 최대 32건 처리하면 기다리던 시세를 한 건 처리합니다. 시세는 잠금 없는 링 버퍼에서 기다립니다. `tp burst`는 시세 스레드마다 하나씩, `tp paper`는 합친 두 연결에 하나를 씁니다. 버퍼가 가득 차면 크기 제한이 없는 큐로 넘기므로 버리는 시세가 없습니다. 대신 폭주가 계속되면 메모리 사용량이 늘고, 호가를 보고 내는 주문은 그 호가가 밀린 만큼 늦어집니다([동작 방식](docs/ko/order-engine.md#시세가-몰릴-때)).
- `tp paper`와 `--out`을 지정한 `tp burst`는 시세, 주문, 응답이 각 지점을 지난 시각을 기록합니다. `tp latency`는 구간별 지연(p50, p99, p99.9, 최대)을 보여 주고, 두 실행을 비교하고, 백테스트에 넣을 값을 알려 줍니다([무엇을 측정하나](docs/ko/latency.md)).
- 연결이 끊기거나 프로세스가 비정상 종료된 뒤에는 체결과 포지션을 거래소와 대조한 다음에야 새 주문을 허용합니다.
- 펀딩 시각에 포지션이 있으면 백테스트와 페이퍼 트레이딩 모두에서 펀딩비를 내거나 받습니다.
- 백테스트의 대기 주문은 같은 가격의 취소를 어떻게 볼지에 대한 세 가지 가정 중 하나로 체결되며, 기본값은 보수적인 가정입니다. `cargo run --release -p tp-backtest --example queue`로 세 결과를 나란히 볼 수 있습니다([각 가정의 내용](docs/ko/backtesting.md#대기-순서-가정)).
- 가격, 수량, 금액은 정수로 다루므로 더할 때 반올림 오차가 없습니다. 백테스트에서 전략별 장부의 합은 모의 거래소의 계좌와 최소 단위까지 일치합니다.

컴퓨터 한 대에서 프로세스 하나로 수집합니다. 이 구조로 막을 수 없는 경우는 [따로 정리했습니다](docs/ko/collecting.md#막을-수-없는-것).

## 실행해 보기

```sh
git clone https://github.com/junhjang/rust-trading-infra.git && cd rust-trading-infra
cargo run --release -p tp-cli -- demo                      # Rust 1.88 이상, macOS 또는 Linux
cargo install --locked --path crates/cli --features tls    # `tp` 설치. 실제 시세 수집에 필요한 TLS 포함
```

라이브러리로 쓰는 방법은 [설치 문서](docs/ko/installation.md)에 있습니다.

데모는 모의 거래소 두 곳에서 하루치 시세를 받아 예제 전략을 실행하고, 저장한 결과를 모의 거래소가 실제로 보낸 데이터와 비교합니다. 프로그램 하나 안에서 전 과정을 시뮬레이션하며 장애도 함께 일으킵니다. 연결이 끊기고, 응답이 유실되고, 수집기와 주문 엔진이 비정상 종료된 뒤 디스크의 기록만으로 복구합니다. 네트워크를 쓰지 않으며 약 10초가 걸립니다. 다음은 출력의 일부입니다.

```text
What is stored, compared with the exchange
  exchange                trades  recovered  lost  no connection
  binance_usdm  64,392 of 64,392         18     0           8.4s
  okx           96,841 of 96,841         21     0           8.5s

[ OK ] Every trade of the day is stored exactly once, as it was at the exchange
       161,233 of 161,233. 0 are there twice, although both connections receive them and the exchange sent 200 again
[ OK ] While one connection was cut, silent or incomplete, the other one received every trade and quote
       96 cuts of one connection, 0 trades and quotes missed
[ OK ] With the requested trades, every 1-minute bar equals the official one
       4,890 match, 870 without trades, 0 differ
[ OK ] Every stablecoin event is stored, and one that the node leaves out is noticed
       5 USDT and 560 USDC events, which add up to the change of the total supply. With one less, they did not
[ OK ] Lost responses, disconnects and crashes cause no duplicate orders, and the ledger matches in the end
       165 orders, 124 fills, 25 never reached the exchange, 12 crashes, 24 disconnects
```

결과는 `demo-out/`에 저장됩니다. 결과 파일을 살펴보는 방법은 [시작하기](docs/ko/getting-started.md)에 있습니다. 실제 프로세스를 강제 종료하는 [테스트](crates/cli/tests/run.rs)도 있습니다. `tp run`을 `SIGKILL`로 종료하고 재시작한 뒤 빠진 체결이 없는지 확인합니다. [실제 거래소](docs/ko/collecting.md#두-연결이-모두-끊김)에 연결해 두 번 강제 종료했을 때도, 놓친 체결 1만여 건을 모두 복구했습니다.

## 사용 예

### 실제 시세 수집

Binance USDⓈ-M이나 OKX의 공개 WebSocket에서 체결, 최우선 호가, 마크 가격, 펀딩비율을 받아 저장합니다. API 키는 필요 없습니다. 파일은 `live-out/`에 저장되며, 끝날 때 받은 메시지 수와 누락 여부를 출력합니다.

```sh
tp collect --live --venue binance_usdm --symbol BTCUSDT --seconds 60
```

상시 수집하려면 거래소와 종목을 설정 파일에 지정하고 `tp run`을 실행합니다. 자세한 내용은 [상시 수집](docs/ko/collecting.md)에 있습니다.

```toml
# tp.toml
root = "data"

[[feeds]]
venue = "binance_usdm"
symbols = ["BTCUSDT", "ETHUSDT"]

[[feeds]]
venue = "okx"
symbols = ["BTC-USDT-SWAP"]
```

```sh
tp run --config tp.toml
```

### 스테이블코인 공급량과 환율 받기

공급량을 받으려면 이더리움 노드 주소가 필요합니다. 환율은 키 없이 받습니다.

```toml
# sources.toml
root = "data"

[[sources]]
kind = "token_supply"
tokens = ["USDT", "USDC"]
rpc = "https://ethereum.example.com"

[[sources]]
kind = "fx_rates"
currencies = ["USD", "KRW"]
```

```sh
tp fetch --config sources.toml
```

### 저장한 데이터 읽기

```rust
use tp_replay::day_events;
use tp_schema::{UtcDay, Venue};
use tp_store::Catalog;

let catalog = Catalog::new("demo-out/store");
let day: UtcDay = "2026-01-05".parse()?;

// 두 거래소의 체결, 호가, 마크 가격을 수신 시각 순서로
for event in day_events(&catalog, &Venue::ALL, day)? {
    let record = event?.record; // Record::Trade, Record::Quote, Record::Mark
}
```

저장소에서 `cargo run --release -p tp-replay --example read_day`로 전체 예제를 실행합니다. 파일은 일반 Parquet이라 pandas, Polars, DuckDB로도 읽을 수 있습니다. `tp sql`은 저장한 모든 날짜를 한 번에 조회하는 DuckDB 뷰를 만듭니다.

```sh
tp sql --root demo-out > views.sql
duckdb -init views.sql -c "SELECT symbol, count(*), sum(price * qty) FROM trades GROUP BY symbol"
```

한 주문이 같은 가격에서 체결된 것을 한 행으로 묶으므로, OKX는 행 수가 체결 수보다 적습니다. [체결 수는 체결 번호로 셉니다](docs/ko/data-format.md#trades).

### 전략 백테스트

```rust
impl Strategy for Breakout {
    fn id(&self) -> StrategyId { "breakout".into() }

    // 시세가 올 때마다 호출된다. 상태만 갱신한다.
    fn observe(&mut self, record: &Record) { /* ... */ }

    // 주문을 낸다. 포지션과 미체결 주문은 desk에서 읽는다.
    fn decide(&mut self, desk: &mut Desk<'_>) {
        let idle = desk.position(self.venue, &self.symbol).0 == 0 && desk.open_orders(self.venue).is_empty();
        if idle && self.breakout() {
            desk.submit(Draft { side: Side::Buy, qty: self.size, tif: TimeInForce::Ioc, /* ... */ });
        }
    }
}
```

전략에 이름을 붙이면 `tp`의 모든 명령에서 쓸 수 있습니다.

```rust
fn main() -> ExitCode {
    tp_cli::run(Strategies::examples().with("breakout", |setup| {
        let (window, size) = (setup.get("window")?, setup.qty("size")?);
        Ok(Some(Box::new(Breakout::new(setup.venue, setup.symbol.clone(), window, size))))
    }))
}
```

```toml
[strategy]
name = "breakout"
window = [15, 30, 60]    # 값마다 모두 실행한다
size = "0.05"
```

[전체 프로그램](crates/cli/examples/my_strategy.rs)은 저장소에 있습니다. 먼저 `tp demo`를 실행해 하루치 데이터를 만듭니다.

```sh
cargo run --release -p tp-cli --example my_strategy -- backtest --config crates/cli/examples/breakout.toml
```

저장한 날짜마다 여러 설정을 병렬로 실행하고, 설정별 거래 수, 손익, 최대 낙폭을 보여 줍니다. 샤프 비율은 이틀 이상 실행했을 때 표시합니다. [설정 비교](docs/ko/backtesting.md#설정-비교)를 참고하세요.

### 페이퍼 트레이딩

```sh
tp paper                                        # 모의 거래소에 연결 두 개, 중간에 하나를 끊음
tp rerun                                        # 기록한 입력을 새 코어에 다시 넣고 주문을 비교
tp latency                                      # 어디서 시간이 걸렸는지 표시: 시세, 코어, 주문, 응답
tp paper --live --seconds 60 --out paper-live   # 실제 OKX 시세를 연결 두 개로 수신, 체결은 모의
```

### 상태 보기

```sh
tp dashboard --root demo-out    # 브라우저에서 http://127.0.0.1:8080 열기. tp run이 수집한 데이터는 data에 있음
```

날짜별로 데이터가 온전한지, 어떤 이유로 끊겼는지, `tp run`의 연결 상태와 해제되지 않은 알림을 보여 줍니다. 아래는 `tp demo`가 일부러 장애를 일으켜 만든 화면입니다.

![상태 화면: 날짜마다 한 줄, 끊긴 곳은 빨간색](docs/images/dashboard.png)

알림은 [휴대폰이나 채팅으로 보낼](docs/ko/collecting.md#휴대폰으로-알림-받기) 수도 있습니다.

## 성능

| 항목 | 대략의 값 | 측정 명령 |
|---|---|---|
| 원본 메시지를 하루치 파일로 저장 | 코어 하나로 초당 수십만 건 | `cargo run --release -p tp-cli --example throughput`의 `store` 행 |
| 저장한 시세 읽기 | 초당 수백만 건 | 같은 명령의 `read` 행 |
| 이동평균 예제 전략 백테스트 | 코어 하나로 초당 수백만 건 | 같은 명령의 `backtest` 행 |
| 메모리에 있는 원본 메시지에서 주문 요청까지(네트워크, 수신함, 두 연결을 합치는 과정 제외) | 쉬지 않고 처리할 때 수 마이크로초, 중간에 코어가 잠들 때 수십에서 수백 마이크로초 | `cargo run --release -p tp-runtime --example latency`. 코어가 잠들 때의 값은 `tp paper` 실행 뒤 `tp latency`의 `core` 행 |
| 시세가 몰리는 동안 체결에서 다음 주문까지 | 유휴 컴퓨터 기준 p99 1 ms 안(같은 프로세스 안의 모의 거래소) | `cargo run --release -p tp-cli -- burst` |

자릿수만 나타낸 값이고 컴퓨터에 따라 다르므로 위 명령으로 직접 재 보세요. 네트워크, 계정, 데이터 없이 실행됩니다. 첫 번째 명령은 가상의 하루를 직접 만들어 측정하며 2분쯤 걸립니다.

무엇을 측정하는지는 [저장, 읽기, 백테스트](docs/ko/collecting.md#얼마나-빠른가), [주문](docs/ko/order-engine.md#얼마나-빠른가), [시세가 몰릴 때의 주문](docs/ko/order-engine.md#시세가-몰릴-때)에 있습니다.

## 지원 거래소

| 거래소 | 시세 | 백테스트 | 페이퍼 트레이딩 | 실제 연결 |
|---|---|---|---|---|
| Binance USDⓈ-M | 체결, 최우선 호가, 호가창, 마크 · 지수 가격, 펀딩비율 | 지원 | 미지원 | 공개 시세 수집 |
| OKX | 체결, 최우선 호가, 호가창, 마크 가격, 펀딩비율 | 지원 | 지원 | 공개 시세 수집 |

주문은 지정가 신규와 취소를 지원하고, 모의 거래소로만 나갑니다. 다른 거래소는 [거래소 추가](docs/ko/live.md#거래소-추가하기)를 참고하세요.

## 문서

| 문서 | 내용 |
|---|---|
| [설치](docs/ko/installation.md) | Cargo, 소스 빌드, 라이브러리로 쓰기 |
| [시작하기](docs/ko/getting-started.md) | 데모 실행과 결과 살펴보기 |
| [명령](docs/ko/cli.md) | `tp`(trading platform) 명령과 옵션 |
| [상시 수집](docs/ko/collecting.md) | `tp run`, 설정 파일, 데이터를 온전하게 지키는 방법, 알림, 복제 |
| [거래소가 주지 않는 데이터](docs/ko/sources.md) | `tp fetch`, 스테이블코인 공급량, 환율, 출처 추가 |
| [주문 엔진](docs/ko/order-engine.md) | 주문의 상태, 응답 유실 · 연결 끊김 · 비정상 종료 뒤의 동작, 속도, 시세가 몰릴 때 |
| [지연 측정](docs/ko/latency.md) | 시세부터 주문의 응답까지 구간별로 걸린 시간, 두 실행 비교 |
| [전략 작성](docs/ko/strategies.md) | `Strategy` 구현, 주문 내기, 주문 알림 |
| [백테스트](docs/ko/backtesting.md) | 설정 비교, 백테스트 구성, 체결 방식, 대기 순서 가정, 반올림, 지연과 장애 넣기, 결과 읽기 |
| [페이퍼 트레이딩과 거래소 연결](docs/ko/live.md) | 실시간 실행, 두 연결로 받기, 거래소 추가 |
| [데이터 형식](docs/ko/data-format.md) | 저장 경로, 테이블의 열, 공백 기록, 주문 저널, 지연 기록 |

크레이트 20개로 나뉘어 있고 [여기](docs/ko/installation.md#크레이트-목록)에 목록이 있습니다. API 문서는 `cargo doc --workspace --no-deps --open`으로 봅니다.

## 테스트

```sh
cargo test --workspace --all-features    # 이 옵션이 없으면 `tp run` 테스트가 빠집니다
```

네트워크 없이 실행됩니다. 더 긴 장애 시나리오는 따로 실행합니다.

```sh
# 응답 유실, 지연, 연결 끊김, 비정상 종료를 무작위로 섞은 가상 시간 40분의 장애 시나리오(기본 200개)
CHAOS_RUNS=1000 cargo test --release -p tp-backtest --test chaos -- --nocapture
```

CI는 최신 stable Rust로 테스트하고, 1.88로도 전체가 컴파일되는지 확인합니다.

## 라이선스

[Apache License 2.0](LICENSE-APACHE)과 [MIT 라이선스](LICENSE-MIT) 중 원하는 쪽을 골라 사용할 수 있습니다.

## 면책

투자 조언이나 투자 상품이 아닙니다.
