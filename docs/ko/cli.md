# 명령

[English](../cli.md) | 한국어

`tp` 명령의 옵션, 출력, 종료 코드입니다. 설치는 [설치](installation.md)를 보세요. `--live` 옵션과 `tp run`, `tp fetch`에는 `--features tls`로 빌드한 것이 필요합니다.

| 명령 | 설명 |
|---|---|
| [`tp demo`](#tp-demo) | 모의 거래소로 수집부터 백테스트까지 전 과정을 실행하고 결과를 검사 |
| [`tp run`, `tp check`](#tp-run) | 상시 수집하며 하루가 끝날 때마다 데이터를 정리 |
| [`tp collect`](#tp-collect) | 공개 시세를 정해진 시간만큼 수집 |
| [`tp fetch`](#tp-fetch) | 거래소가 주지 않는 데이터를 수집: 스테이블코인 공급량과 환율 |
| [`tp backtest`](#tp-backtest) | 저장한 날에 전략을 여러 설정으로 실행 |
| [`tp paper`](#tp-paper) | 페이퍼 트레이딩 |
| [`tp burst`](#tp-burst) | 부하 테스트: 코어에 시세가 몰리는 동안 주문을 냄 |
| [`tp rerun`](#tp-rerun) | 페이퍼 트레이딩의 입력을 새 코어에 다시 넣고 주문을 비교 |
| [`tp latency`](#tp-latency) | `tp paper`를 실행하는 동안 어디서 시간이 걸렸는지 표시 |
| [`tp status`](#tp-status) | 저장한 날짜별로 데이터가 온전한지 표시 |
| [`tp dashboard`](#tp-dashboard) | 같은 내용을 브라우저에서 표시 |
| [`tp close`](#tp-close) | 저장한 원본 메시지로 하루 데이터를 다시 생성 |
| [`tp incidents`](#tp-incidents) | 하루 동안 수집이 끊긴 원인을 표시 |
| [`tp verify`](#tp-verify) | 저장한 파일의 sha256을 확인 |
| [`tp book`](#tp-book) | 특정 시각의 종목 호가창을 표시 |
| [`tp sql`](#tp-sql) | 저장한 데이터를 조회하는 DuckDB 뷰를 출력 |

종료 코드는 성공하면 0, 검사에 실패하면 1, 옵션이 잘못됐거나 입출력 오류가 나면 2입니다. 옵션 목록은 `tp <command> --help`로 볼 수 있습니다.

## tp demo

```sh
tp demo [--out demo-out] [--seed 7]
```

| 옵션 | 기본값 | 설명 |
|---|---|---|
| `--out` | `demo-out` | 출력 디렉터리 |
| `--seed` | `7` | 합성 시세와 장애를 만드는 시드 |

모의 거래소 두 곳(Binance USDⓈ-M, OKX)에서 2026-01-05의 시세를 받아 저장하고, 예제 전략을 백테스트하고, 결과를 검사합니다. 그날의 스테이블코인 공급량과 환율은 모의 노드와 모의 중앙은행에서 받습니다. 수집기와 주문 엔진의 비정상 종료까지 모두 프로세스 하나 안에서 시뮬레이션합니다. 항목마다 `[ OK ]` 또는 `[FAIL]`을 출력하며, 하나라도 실패하면 종료 코드가 1입니다.

| 출력 | 내용 |
|---|---|
| `demo-out/journal/` | 수신한 그대로의 원본 메시지 |
| `demo-out/store/` | Parquet 파일, 공백 기록, 매니페스트([데이터 형식](data-format.md)) |
| `demo-out/replica/` | 매니페스트에 있는 파일의 복사본. `tp run`이 다른 디스크에 만드는 것과 같음 |
| `demo-out/report.json` | 검사 결과 |
| `demo-out/replay.txt` | 두 거래소를 시간순으로 합친 1분 요약 |
| `demo-out/books/` | 호가창 검사에 쓴 저널과 Parquet 파일. 거래소마다 한 종목을 두 시간 동안 받아 별도로 저장함 |

데모는 그날이 시작되기 한 시간 전에 수집을 시작해 끝난 뒤 2분 후에 멈추므로 총 사흘 치가 저장됩니다.

## tp run

```sh
tp run [--config tp.toml]
tp check [--config tp.toml]
```

`tp run`은 멈출 때까지 수집하고, 하루가 끝날 때마다 저장, 검사, 복사를 합니다. `tp check`는 같은 설정 파일을 읽어 `tp run`이 무엇을 할지 보여 주며, 거래소에는 연결하지 않습니다. [알림 전송](collecting.md#휴대폰으로-알림-받기)을 설정했다면 테스트 메시지를 보냅니다. 자세한 내용은 [상시 수집](collecting.md)을 참고하세요.

## tp collect

```sh
tp collect --live [--venue binance_usdm] [--symbol BTCUSDT,ETHUSDT] [--depth] [--seconds 60] [--out live-out]
```

| 옵션 | 기본값 | 설명 |
|---|---|---|
| `--live` | | 필수. 실제 거래소에 연결함을 명시 |
| `--venue` | `binance_usdm` | `binance_usdm` 또는 `okx` |
| `--symbol` | `BTCUSDT` 또는 `BTC-USDT-SWAP` | 거래소가 쓰는 종목 이름 그대로, 쉼표로 구분. 기본값은 거래소마다 다름 |
| `--depth` | | [호가창](collecting.md#호가창)도 수집 |
| `--seconds` | `60` | 수집할 시간(초). Ctrl-C로 일찍 끝낼 수 있음 |
| `--out` | `live-out` | 출력 디렉터리. 이전에 수집한 데이터가 있으면 이어서 저장 |

거래소의 공개 WebSocket으로 체결과 최우선 호가를 받으며, 무기한 선물이면 마크 가격과 펀딩비율([`marks`](data-format.md#marks))도 받습니다. 시세마다 연결 두 개를 쓰고, 끝나면 하루 파일을 만듭니다. API 키는 필요 없습니다. 연결이 끊기면 이유를 출력하고 재연결합니다. 두 연결이 모두 놓친 체결은 다시 요청하지 않습니다. 이 기능은 `tp run`에만 있습니다. `tp run`이나 다른 `tp collect`가 같은 디렉터리에 수집하고 있으면 시작하지 않습니다. 아직 수집 중인 날을 닫아 버릴 수 있기 때문입니다. 두 거래소를 동시에 수집하려면 `--out`을 서로 다르게 지정하거나 `tp run`을 쓰세요. 출력 [디렉터리 구조](data-format.md#디렉터리-구조)는 `tp run`과 같습니다.

```console
$ tp collect --live --seconds 20
Receiving binance_usdm BTCUSDT for 20 seconds. Ctrl-C ends it earlier.
  binance_usdm_market_ws wss://fstream.binance.com/market/stream
  binance_usdm_public_ws wss://fstream.binance.com/public/stream
  binance_usdm_market_ws.b wss://fstream.binance.com/market/stream
  binance_usdm_public_ws.b wss://fstream.binance.com/public/stream
```

끝나면 메시지와 행의 수, 파일, 날짜별 [끊김](#tp-incidents)을 출력합니다. 이번 실행에서 시세를 하나도 받지 못했거나 읽지 못한 메시지가 있으면 종료 코드가 1입니다.

## tp fetch

```sh
tp fetch [--config sources.toml] [--once | --day 2026-01-05 [--rebuild]]
```

| 옵션 | 기본값 | 설명 |
|---|---|---|
| `--config` | `sources.toml` | [설정 파일](sources.md#설정) |
| `--once` | | 어제까지의 데이터를 모두 받으면 종료 |
| `--day` | | 지정한 날짜(UTC)만 처리 |
| `--rebuild` | | 어디에도 연결하지 않고, 저장한 응답으로 하루 데이터를 다시 생성 |

아직 저장하지 않은 날의 데이터를 요청해 검사하고 저장합니다. 옵션을 주지 않으면 멈출 때까지 실행되며 하루가 끝날 때마다 새 데이터를 받습니다. 자세한 내용은 [거래소가 주지 않는 데이터](sources.md)를 참고하세요. `--once`나 `--day`를 쓸 때 저장하지 못했거나 검사에 실패한 날이 있으면 종료 코드가 1입니다.

## tp backtest

```sh
tp backtest [--config backtest.toml] [--out backtest-results.jsonl]
```

| 옵션 | 기본값 | 설명 |
|---|---|---|
| `--config` | `backtest.toml` | 기간, 종목, 수수료, 지연, [대기 순서 가정](backtesting.md#대기-순서-가정), 전략 설정. `tick`, `lot`, `min_notional`은 선택 사항이며, 생략하면 날짜별로 저장된 규칙을 씀. [저장소의 파일](../../backtest.toml)은 `tp demo`가 만든 날을 사용 |
| `--out` | `backtest-results.jsonl` | 완료된 실행마다 한 줄. 여기에 있는 실행은 다시 하지 않음 |

모든 날짜에 설정의 모든 조합을 실행하고 결과를 표로 출력합니다. 각 열의 의미는 [설정 비교](backtesting.md#설정-비교)에 있습니다. 종목 규칙에 맞지 않아 주문 엔진이 거부한 주문이 있으면 종료 코드가 1, 날짜나 종목이 저장돼 있지 않으면 2입니다.

## tp paper

```sh
tp paper [--seconds 20] [--out paper-out] [--live] [--config paper.toml]
         [--spin-ms 0] [--shared-cpus 0,1 --core-cpu 2 --feed-cpus 3,4]
```

| 옵션 | 기본값 | 설명 |
|---|---|---|
| `--seconds` | `20` | 실행 시간(초). 8 이상 |
| `--out` | `paper-out` | 주문 저널, 입력 기록, 지연 기록을 저장할 디렉터리. 이전 실행 결과가 있으면 안 되므로 실행할 때마다 다른 디렉터리를 지정하세요 |
| `--live` | | OKX 공개 WebSocket의 실제 시세를 연결 두 개로 수신 |
| `--config` | | 예제 대신 이 [`tp backtest` 설정 파일](strategies.md#실행하기)의 전략으로 매매. 설정마다 값이 하나여야 하고, 종목은 `okx`의 `BTC-USDT-SWAP`이어야 함. 파일에서는 전략만 가져옴. 수수료는 항상 메이커 0.02%, 테이커 0.05%이고, 거래소는 1ms 뒤에 응답함 |
| `--spin-ms` | `0` | 코어가 잠들기 전에 이 시간만큼 새 입력을 계속 확인해, 느리게 깨어나는 일을 피함. 시세 간격보다 길어야 효과가 있음. CPU 하나를 모두 쓰며, 바쁜 컴퓨터에서는 가장 느린 주문이 더 느려질 수 있음. 리눅스에서는 `--core-cpu`와 함께 사용 |
| `--shared-cpus` | | 리눅스 전용. 전용 CPU가 없는 모든 스레드가 쓸 CPU. 쉼표로 구분 |
| `--core-cpu` | | 리눅스 전용. 코어만 쓸 CPU. `--shared-cpus`가 필요 |
| `--feed-cpus` | | 리눅스 전용. 시세 스레드마다 하나씩 줄 CPU. 쉼표로 구분. `tp paper`에는 시세 스레드가 두 개 있음. `--shared-cpus`가 필요 |

전략을 실시간으로 실행합니다. 체결은 항상 모의입니다. 시세는 [연결 두 개](live.md#두-연결로-받기)로 받습니다. `--live`가 없으면 같은 프로세스 안의 모의 거래소에 연결하고, 중간에 하나를 잠시 끊습니다. 수량을 나눠 사는 예제 전략을 쓸 때는 중간에 정리 없이 코어를 버리고, 새 코어가 주문 저널만으로 이어 갑니다. `--config`로 지정한 전략은 중단 없이 끝까지 실행합니다. 끝나면 포지션과 펀딩비가 모의 거래소와 같은지, 시세와 입력 기록이 아래 검사를 통과하는지 출력합니다. 하나라도 실패하면 종료 코드가 1입니다.

```console
$ tp paper
Buying 0.33 BTC-USDT-SWAP in 33 slices over 20 seconds. Fills are simulated.
  Threw the core away. Bought 0.25, 130 journal lines on disk
  Started a new one from the journal and finished. Bought 0.33, 168 journal lines
Market data came over 2 connections: a was first for 200 rows, b for 582. 427 second copies were dropped.

[ OK ] Core position 0.33 = exchange position 0.33
[ OK ] Did not exceed the target of 0.33
[ OK ] No orders in an unknown state
[ OK ] Funding paid 0 = exchange 0
[ OK ] Market data went on while one of two connections was cut: 355 rows over the other one
[ OK ] No quote went back and no trade came twice: 427 second copies dropped
[ OK ] Feeding the recorded inputs to a new core gives the same journal

Where the time went: tp latency --out paper-out
```

`a`와 `b`는 두 연결이고, 같은 데이터는 [먼저 도착한 것](collecting.md#연결-하나가-끊김)만 코어로 보냅니다. 호가와 체결 검사는 코어에 실제로 들어간 입력을 확인합니다. 마지막 검사는 [`tp rerun`](#tp-rerun)처럼 저널을 비교하지만 더 엄격합니다. 시작할 때마다 남긴 입력 기록이 끝까지 온전해야 하고, 비교하지 못한 저널 줄이 하나도 없어야 합니다. `--live`에서는 연결을 끊지 않으므로 그 검사를 하지 않습니다.

시세 건수와 저널의 줄 수는 타이밍에 따라 실행할 때마다 달라집니다.

## tp burst

```sh
tp burst [--orders 10000] [--feeds 2] [--waiting 200000] [--pause-us 20] [--out burst-out]
         [--shared-cpus 0,1 --core-cpu 2 --feed-cpus 3,4]
```

| 옵션 | 기본값 | 설명 |
|---|---|---|
| `--orders` | `10000` | 측정할 주문 수. 그 전에 내는 1,000건은 세지 않음 |
| `--feeds` | `2` | 시세를 보내는 스레드 수 |
| `--waiting` | `200000` | 코어 앞에 항상 밀려 있게 할 시세 수. 최대 1,000,000 |
| `--pause-us` | `20` | 모의 거래소가 체결을 보내기 전에 기다리는 시간(마이크로초) |
| `--out` | | 주문 저널, 입력 기록, 지연 기록을 남길 디렉터리. 기본 설정에서 수백 MB를 사용. 이 파일 중 하나라도 이미 있으면 안 됨. 지정하지 않으면 끝날 때 삭제 |
| `--shared-cpus`, `--core-cpu`, `--feed-cpus` | | 리눅스 전용. [`tp paper`](#tp-paper)와 같음 |

코어에 시세를 계속 밀어 넣는 동안 같은 프로세스 안의 모의 거래소가 모든 주문을 바로 체결시키고, 시세와 주문이 얼마나 기다리는지 보여 줍니다. 각 행의 의미는 [시세가 몰릴 때](order-engine.md#시세가-몰릴-때)에 있습니다. 기본 설정은 몇 초 걸립니다.

```console
$ tp burst
Flooding the core with quotes from 2 threads. About 200000 are always waiting.
A mock exchange fills every order at once, and the strategy answers each fill with the next order.

10000 orders after 1000 that were not counted, … quotes
                                         p50  p99  p99.9  max
quote  sent -> taken by the core         …    …    …      …
fill   sent -> taken by the core         …    …    …      …
order  fill sent -> request handed over  …    …    …      …

[ OK ] All … quotes reached the core once and in the order of their thread, … of them through a spill queue
[ OK ] Every order was in the journal file before its request was handed over
[ OK ] Fed the recorded inputs again: … journal lines the same

The exchange is a mock in this process: no network and no matching. Times depend on the machine.
```

세 가지 검사 중 하나라도 실패하면 종료 코드는 1입니다. 끝까지 측정하지 못하면 2입니다. 10분이 지나거나 시세가 10,000,000건(수 GB)에 이르면 멈춥니다. 시간은 한도와 비교하지 않습니다.

## tp rerun

```sh
tp rerun [--out paper-out]
```

`tp paper`는 코어에 들어간 모든 입력(시세, 거래소의 응답, 각각의 시각)을 기록합니다. `tp rerun`은 이 입력을 새 코어에 다시 넣고, 입력 기록이 있는 데까지 주문 저널을 한 줄씩 비교합니다. 주문이 왜 나갔는지, 전략을 수정해도 같은 주문이 나가는지 나중에 확인할 수 있습니다. 아래는 위 [`tp paper`](#tp-paper) 예시의 실행을 다시 넣은 결과입니다.

```console
$ tp rerun
1000 inputs, 2 starts, 168 journal lines the same
```

서로 다른 줄이 있으면 저널의 줄, 이번에 나온 줄, 그 줄을 만든 입력의 번호를 출력하고 종료 코드 1을 반환합니다.

프로세스가 비정상 종료됐으면 기록의 마지막 입력이 빠져 있을 수 있습니다. 이때는 비교하지 못한 저널 줄 수를 출력하며, 비교한 구간에 차이가 없으면 종료 코드는 그대로 0입니다. 따라서 0이 저널 전체를 확인했다는 뜻은 아닙니다. 그 출력이 있는지 확인하세요.

## tp latency

```sh
tp latency [--out paper-out] [--against earlier-run] [--slow-ratio 2]
```

| 옵션 | 기본값 | 설명 |
|---|---|---|
| `--out` | `paper-out` | `latency.jsonl`이 있는 디렉터리. `tp paper`나 [직접 만든 프로그램](latency.md#직접-만든-프로그램에서-쓰기)이 만듦 |
| `--against` | | 비교할 이전 실행 |
| `--slow-ratio` | `2` | p99가 몇 배 이상이면 느려졌다고 볼지 |

시세, 코어, 주문, 응답에 걸린 시간을 보여 줍니다. 표를 읽는 방법은 [지연 측정](latency.md)에 있습니다. 지연 기록이 없거나, `--against`로 지정한 실행보다 느려진 구간이 있으면 종료 코드는 1입니다.

## tp status

```sh
tp status [--root demo-out]
```

거래소와 날짜별로 데이터가 온전한지 보여 줍니다. 아래는 데모를 실행한 뒤의 출력이며, 거래소는 모의이고 지연은 거래소와 가까운 클라우드 서버를 가정한 값입니다.

```text
exchange      day         collected            trades  recovered  lost  no quotes  bars = official    delay p50 / p99  notes
binance_usdm  2026-01-04     1h 00m    2,710 of 2,710          0     0         0s       104 of 104  2.74 ms / 3.69 ms
binance_usdm  2026-01-05    23h 59m  64,392 of 64,392         18     0        22s   2,551 of 2,551  2.54 ms / 4.75 ms
binance_usdm  2026-01-06     1m 59s          85 of 85          0     0         0s           3 of 3  2.87 ms / 3.67 ms
okx           2026-01-04     1h 00m    4,076 of 4,076          0     0         0s         98 of 98  2.74 ms / 3.69 ms
okx           2026-01-05    23h 59m  96,841 of 96,841         21     0        32s   2,339 of 2,339  2.50 ms / 4.75 ms  2 messages could not be read (kept as raw data); new message kind event:new-event
okx           2026-01-06     1m 59s        129 of 129          0     0         0s           3 of 3  2.95 ms / 4.03 ms
source         day         rows  check
ecb EUR        2026-01-05     3  ok: no rate moved more than 20% since 2026-01-02
ethereum USDC  2026-01-05   560  ok: the events add up to the change of the total supply
ethereum USDT  2026-01-05     5  ok: the events add up to the change of the total supply
```

| 열 | 뜻 |
|---|---|
| `collected` | 첫 연결부터 수집기가 동작한 시간. 원본 저널에 45초 동안 아무것도 기록되지 않으면 멈춘 것으로 봄. 45초는 재연결 최대 대기 시간, 연결 시도 한 번, 약간의 여유를 더한 값임. 멈췄다가 재시작하기까지의 시간은 제외 |
| `trades` | 그 시간에 거래소에서 일어난 체결 중 저장한 수. 거래소의 체결 번호로 셈. 복구한 체결과 수집이 끊긴 동안의 체결도 포함함. `bars = official`도 같은 기준 |
| `recovered` | 놓쳤다가 [번호로 요청해](collecting.md#두-연결이-모두-끊김) 받은 체결 |
| `lost` | 놓친 뒤 끝내 저장하지 못한 체결. 다음 경우에는 `unknown`이나 `or more`로 표시되고 `trades`에 전체 수가 나오지 않음: 거래소가 번호를 처음부터 다시 시작한 경우, 끊긴 뒤 체결이 없었고 다음 날이 아직 끝나지 않은 경우, 처음 끊기기 전이나 처음 구독한 날에 체결이 없었던 경우 |
| `no quotes` | 최우선 호가를 알 수 없었던 시간. 가장 길었던 종목의 값 |
| `bars = official` | 수집 중이었고 체결이 있었던 분 가운데 거래소의 1분봉과 일치하는 봉의 수. 공식 봉이 없으면 `-` |
| `delay p50 / p99` | 체결이 거래소에서 이 컴퓨터까지 오는 데 걸린 시간. 절반은 첫 번째 값 이하, 99%는 두 번째 값 이하. 컴퓨터의 시계가 맞지 않으면 둘 다 그만큼 어긋남([시계가 두 개일 때](latency.md#시계가-두-개일-때)) |
| `notes` | 사람이 확인해야 할 내용과 숫자로 나타나지 않는 내용. 예: 오후에 추가한 종목, 하루 종일 아무것도 오지 않은 시세, 손상된 원본 파일, 이 숫자를 계산한 뒤에 다시 닫은 날(`tp run`이 다시 계산함) |

아직 끝나지 않은 날은 `in progress`이고 숫자가 없습니다. `tp run`이 이 디렉터리에 수집하고 있으면 연결 상태도 함께 출력합니다.

```text
tp run: collecting since 2026-12-21T09:00:00.412Z
connection                  state  since      behind  last reconnect
binance_usdm market      a  up     03:00:01       0s  03:00:00 renewed before the exchange closes it
binance_usdm market      b  up     09:00:01       0s  09:00:00 renewed before the exchange closes it
binance_usdm public      a  up     03:00:01       0s  03:00:00 renewed before the exchange closes it
binance_usdm public      b  up     09:00:01       0s  09:00:00 renewed before the exchange closes it
okx                      a  up     2026-12-21     0s
okx                      b  up     2026-12-21     0s
streams with a connection: 6 of 6
missing trades being requested: 0
```

| 열 | 뜻 |
|---|---|
| `connection` | 거래소와 연결 a, b. Binance는 체결(`market`)과 호가(`public`)의 연결이 따로 있음 |
| `state` | `up` 또는 `DOWN`. 상태 정보가 5초 동안 갱신되지 않으면 `?` |
| `since` | 현재 상태가 된 시각. 오늘이 아니면 날짜 |
| `behind` | 다른 연결보다 뒤처진 시간 |
| `last reconnect` | 마지막 재연결 시각과 이유 |

다음 중 하나라도 해당하면 종료 코드가 1입니다.

- 데이터가 없음
- `tp run`이 멈춤
- 연결이 없거나 거래소가 구독을 거부한 시세가 있음
- 놓친 체결을 1분 넘게 복구하지 못함
- 호가창을 알 수 없는 종목이 있음
- 상태가 `?`인 연결이 있음

연결 하나가 `DOWN`이어도 다른 연결이 살아 있으면 실패로 보지 않습니다.

`source` 아래의 표는 [`tp fetch`](#tp-fetch)가 저장한 날과 검사 결과입니다. 종료 코드에는 영향을 주지 않습니다.

## tp close

```sh
tp close --venue okx --day 2026-01-05 [--root demo-out] [--seal]
```

원본 메시지로 하루 데이터를 다시 만듭니다. 해석 코드를 수정했을 때 사용합니다. 결과가 같으면 파일은 바뀌지 않습니다.

```text
okx 2026-01-05 revision 1: unchanged
154665 rows, 2 unparsed
21 recovered trades
```

마지막 줄은 두 연결이 모두 놓쳐서 수집 중에 다시 요청해 받은 체결의 수입니다. 이 체결은 [별도 테이블](data-format.md#trades_backfill)에 저장합니다. 1분봉과 `tp status`의 숫자는 `tp run`이 만듭니다. 저장소를 통째로 잃었다면 `tp run`을 시작하세요. 원본 메시지가 있는 날을 모두 다시 만듭니다.

결과가 달라지면 `revision`이 올라가고, 바뀐 파일이 매니페스트의 `changes`에 기록됩니다. 다시 만드는 동안에도 기존 결과를 계속 읽을 수 있습니다.

아직 수집 중이거나(봉인 파일이 없음), 원본 메시지가 없거나 일부 삭제됐거나, 더 이른 날을 먼저 닫아야 하면 그 이유를 출력하고 종료 코드 1을 반환합니다. 이때 저장된 하루 데이터는 바뀌지 않습니다. 수집기가 비정상 종료됐고 다시 실행하지 않을 거라면 `--seal`로 그때까지 받은 데이터만으로 닫을 수 있습니다. `tp run`이나 `tp collect`가 이 디렉터리에 수집하는 동안에는 끝나지 않은 날의 `--seal`을 거부합니다.

원본 파일이 손상됐으면 읽을 수 있는 부분만으로 하루 데이터를 만들고 이를 한 줄로 알려 줍니다. 하루를 저장한 뒤에 원본이 바뀌었으면 명령이 실패하며 저장된 데이터는 바뀌지 않습니다.

## tp incidents

```sh
tp incidents --venue binance_usdm --day 2026-01-05 [--root demo-out]
```

하루 동안 수집이 끊긴 구간과 원인을 보여 줍니다. 한 거래소의 여러 시세가 동시에 끊긴 것은 한 건으로 묶습니다. 연결 두 개 중 하나만 끊긴 경우에는 빠진 데이터가 없으므로 목록에 넣지 않고 마지막 줄에 횟수만 표시합니다.

```text
from       for  what                      trades missed   recovered  quotes
03:24:59  3.6s  no connection                         1   1 in 0.1s  none for 7.6s
14:20:57  7.3s  collector restarted                   4   4 in 0.1s  none for 14s
17:24:59   11s  trades skipped (BTCUSDT)             13  13 in 0.1s  complete
3 incidents. Another 59 times, one of two connections was gone while the other one was up.
```

| 열 | 뜻 |
|---|---|
| `from`, `for` | 끊기기 전 마지막 메시지부터 연결이 복구될 때까지. 체결만 빠진 경우에는 그 뒤 첫 체결까지 |
| `what` | 원인. 아래 참고 |
| `trades missed` | 받지 못한 체결 수. 거래소의 체결 번호로 셈. 셀 수 없는 구간이 있으면 `unknown`이나 `or more` |
| `recovered` | 그중 [번호로 요청해](collecting.md#두-연결이-모두-끊김) 받은 수와, 수집이 재개된 뒤 마지막 체결을 받기까지 걸린 시간 |
| `quotes` | 최우선 호가를 알 수 없었던 시간. 가장 길었던 종목의 값. 호가는 다시 요청할 수 없어 다음 호가가 와야 끝나므로, 끊긴 시간보다 길 수 있음 |

| 원인 | 의미 |
|---|---|
| `no connection` | 살아 있는 연결이 없었거나, 연결은 있었지만 데이터가 오지 않았거나, 받은 데이터가 원본 파일의 손상된 부분에 있음 |
| `collector restarted` | 수집기가 종료됐다가 재시작됨 |
| `trades skipped` | 연결은 살아 있었지만 이 종목의 체결 일부가 오지 않음 |
| `numbering started over` | 거래소가 번호를 처음부터 다시 시작했거나 10억 넘게 건너뜀. 몇 건이 빠졌는지 알 수 없음 |
| `not subscribed` | 종목을 설정에서 뺐다가 그날 다시 추가함 |
| `one side of the book was empty` | 거래소가 한쪽이 빈 호가를 보냄. 다음 호가까지 유효한 호가가 없었음 |

설정에서 뺐던 종목은 별도의 줄로 표시하므로 그 사이에 일어난 다른 문제를 가리지 않습니다. 수집기를 처음 시작하기 전의 시간은 집계하지 않습니다. 연결이 복구되지 않거나 수집기가 멈춘 채 자정을 넘긴 경우에는 수집이 재개된 날에 집계합니다. 전날의 마지막 줄에는 끊긴 채 끝났다는 사실이, 재개된 날에는 언제부터 끊겼는지가 나옵니다. 하루 종일 데이터가 없던 시세는 매일 마지막 줄과 `tp status`의 비고에 나옵니다. 예: `no trades arrived for BTCUSDT.` 아직 검사하지 않은 날이면 그렇게 출력하고 종료 코드 1을 반환합니다.

## tp verify

```sh
tp verify [--root demo-out]
```

```text
85 files checked, 0 days with mismatches
```

매니페스트에 있는 모든 파일의 sha256을 계산해 기록된 값과 비교합니다. 일치하지 않는 파일이 있거나 검사할 파일이 없으면 종료 코드가 1입니다.

## tp dashboard

```sh
tp dashboard [--root demo-out] [--port 8080]
```

| 옵션 | 기본값 | 설명 |
|---|---|---|
| `--root` | `demo-out` | `demo`, `run`, `collect`, `fetch`가 만든 디렉터리 |
| `--port` | `8080` | 이 컴퓨터의 포트 |

[`tp status`](#tp-status)와 [`tp incidents`](#tp-incidents)가 출력하는 내용을 아직 해제되지 않은 [알림](collecting.md#상태-보기)과 함께 브라우저에서 보여 줍니다.

![모든 날을 보여 주는 화면](../images/dashboard.png)

- 날짜마다 UTC 00:00부터 24:00까지를 막대 하나로 표시해 수집한 시간과 끊긴 구간을 보여 줍니다. 빨간 표시에 마우스를 올리면 원인과 놓친 체결의 복구 여부가 나옵니다. 최근 60개까지 표시합니다.
- 날짜를 클릭하면 그날 끊긴 구간을 종목별 가격 차트와 함께 볼 수 있습니다. 가격은 1분봉으로 그리므로, 1분봉을 만들지 않는 `tp collect`의 데이터에는 나오지 않습니다.

  ![하루를 보여 주는 화면](../images/dashboard-day.png)

- 첫 화면은 10초마다 자동으로 새로 고침됩니다.

파일을 읽기만 하므로 `tp run`이 수집하는 동안 켜거나 꺼도 수집에는 영향이 없습니다. 페이지는 요청할 때마다 서버에서 새로 만들며 JavaScript를 쓰지 않습니다. 이 컴퓨터에서만 접속할 수 있습니다. 다른 컴퓨터에서 보려면 `ssh -L 8080:127.0.0.1:8080` 등으로 포트를 연결한 뒤 <http://127.0.0.1:8080>을 여세요.

## tp book

```sh
tp book --root demo-out/books --levels 3 okx BTC-USDT-SWAP 2026-01-05T00:30:00
```

```text
okx BTC-USDT-SWAP at 2026-01-05T00:30:00.000Z
     bid qty          bid | ask          ask qty
       1.477      42004.3 | 42004.4      0.525
       0.062      42004.2 | 42004.5      1.567
        0.59      42004.1 | 42004.6      1.211
```

| 옵션 | 기본값 | 설명 |
|---|---|---|
| `--root` | `demo-out` | `tp run`의 디렉터리. 데모의 호가창은 `demo-out/books`에 있음 |
| `--levels` | `10` | 양쪽에 표시할 호가 단계 수 |

`2026-01-05T12:00:00.250` 형식으로 지정한 UTC 시각의 호가창을 최우선 호가부터 양쪽으로 출력합니다. 그 시각까지 수신한 변경분을 모두 적용한 상태입니다. 지정한 시각이 [공백](data-format.md#공백-기록) 구간이거나 그날 첫 전체 호가창보다 앞이면 호가창을 알 수 없으므로 종료 코드가 1입니다. [호가창](collecting.md#호가창)을 함께 수집한 날에만 쓸 수 있습니다.

## tp sql

```sh
tp sql --root demo-out > views.sql
duckdb -init views.sql
```

저장한 모든 날을 테이블마다 뷰 하나로 조회하는 [DuckDB](https://duckdb.org)용 SQL을 출력합니다. 데이터가 없는 테이블은 뷰도 없습니다. 가격과 수량은 소수로, 시각은 타임스탬프로 바꿔 줍니다.

| 뷰 | 내용 |
|---|---|
| `trades` | `trades`와 `trades_backfill`. `backfilled`로 구별함 |
| `quotes` | 최우선 호가 |
| `marks` | 무기한 선물의 마크 가격, 지수 가격(Binance만), 펀딩비율. 메시지마다 한 행 |
| `funding` | 펀딩 시각마다 적용된 비율(`source`가 `official`)과 마지막으로 받은 비율(`stream`). `known_at`은 행의 모든 값을 알게 된 시각 |
| `depth` | 메시지별로 바뀐 호가 단계 |
| `bars_1m` | 자체 1분봉과 공식 1분봉. `source`로 구별함 |
| `instruments` | 종목별 호가 단위, 수량 단위 등. `known_at`부터 그 종목의 다음 행까지 유효함 |
| `token_supply` | 스테이블코인의 발행과 소각. `known_at`은 그 값을 받은 시각 |
| `token_supply_days` | 스테이블코인별 하루 발행량, 소각량, 하루가 끝날 때의 총공급량, 그 가운데 [발행사가 가진 양](sources.md#스테이블코인-공급량)(USDT만), 검사 결과 |
| `fx_rates` | `day`별 유로 기준환율. `known_at`은 위와 같음 |
| `gaps` | 공백 기록 |

```sql
SELECT symbol, sum(price * qty) AS volume, avg(epoch_ns(ts_recv) - epoch_ns(ts_event)) / 1e6 AS delay_ms
FROM trades WHERE NOT backfilled GROUP BY symbol;
```

`ASOF JOIN`을 쓰면 각 행의 시점에 유효했던 종목 규칙을 붙일 수 있습니다. 다음은 평균 스프레드가 몇 틱인지 구하는 예입니다.

```sql
SELECT q.venue, q.symbol, avg((ask_price - bid_price) / tick) AS spread_in_ticks
FROM quotes q ASOF JOIN instruments i
  ON q.venue = i.venue AND q.symbol = i.symbol AND q.ts_recv >= i.known_at
GROUP BY q.venue, q.symbol;
```

뷰에는 매니페스트에 있는 파일 목록이 그대로 들어 있으므로, 새 날짜가 추가되면 `tp sql`을 다시 실행해야 합니다.
