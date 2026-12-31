# 데이터 형식

[English](../data-format.md) | 한국어

`tp run`, `tp collect`, `tp fetch`, `tp demo`, `tp paper`가 만드는 파일의 위치, 열의 의미, 다른 도구로 읽는 방법을 설명합니다.

## 디렉터리 구조

```text
<out>/
  journal/                                  수신한 그대로의 원본 데이터
    okx_ws/date=2026-01-05/                 연결 a의 메시지
      0000_000000.journal.zst
      SEALED.json                           그날의 수집이 끝나면 생성
    okx_ws.b/date=2026-01-05/               같은 시세를 받는 연결 b의 메시지
    okx_refill/date=2026-01-05/             수집 중에 놓친 체결을 요청해 받은 응답
    okx_backfill/, okx_bars/, okx_instruments/, okx_funding/    일일 작업의 요청에 대한 응답
    ethereum/USDC/2026-01-05/date=2026-01-06/    2026-01-05에 대해 다음 날 받은 응답. tp fetch만
  store/                                    정규화한 데이터
    normalized/
      trades/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<sha256 앞 12자>.parquet
      trades_backfill/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<sha256 앞 12자>.parquet
      quotes/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<sha256 앞 12자>.parquet
      bars_1m/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<sha256 앞 12자>.parquet
      instruments/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<sha256 앞 12자>.parquet
      marks/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<sha256 앞 12자>.parquet
      funding/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<sha256 앞 12자>.parquet
      depth/venue=okx/date=2026-01-05/BTC-USDT-SWAP-<sha256 앞 12자>.parquet    depth = true일 때만
      token_supply/source=ethereum/date=2026-01-05/USDC-<sha256 앞 12자>.parquet    tp fetch만
      fx_rates/source=ecb/date=2026-01-05/EUR-<sha256 앞 12자>.parquet              tp fetch만
    gaps/venue=okx/date=2026-01-05-<sha256 앞 12자>.jsonl
    state/venue=okx/date=2026-01-05-<sha256 앞 12자>.json    다음 날로 이어지는 상태
    status/venue=okx/date=2026-01-05.json                    하루 데이터의 검사 결과와 체결 지연
    manifest/
      market/venue=okx/date=2026-01-05.json    trades, quotes, marks, depth, gaps, state
      backfill/venue=okx/date=2026-01-05.json  trades_backfill
      bars/venue=okx/date=2026-01-05.json      bars_1m
      reference/venue=okx/date=2026-01-05.json instruments
      funding/venue=okx/date=2026-01-05.json   funding
      sources/token_supply/source=ethereum/USDC/date=2026-01-05.json    token_supply와 검사 결과
  live.json, alerts.jsonl, failures.jsonl   tp run만
  sources/alerts.jsonl, sources/failures.jsonl    tp fetch만
  collecting                                tp collect가 받는 동안에만. 다른 명령이 여기에 쓰지 않게 함
```

OKX는 체결과 호가를 한 연결로 보냅니다. Binance는 연결이 나뉘어 있어서 체결과 마크 가격은 `binance_usdm_market_ws/`, 호가는 `binance_usdm_public_ws/`에 저장하고, 각각 `.b/`도 있습니다. 호가창 저널은 따로 있습니다(`okx_depth_ws/`, `binance_usdm_depth_ws/`).

하루 데이터는 원본 데이터만으로 만듭니다.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 18, "rankSpacing": 32}}}%%
flowchart TD
    J[(두 연결의<br/>원본 메시지)] -->|행마다<br/>먼저 온 것| Q[quotes,<br/>marks, depth]
    J -->|행마다<br/>먼저 온 것| T[trades]
    J -->|빠진 것| G[gaps]
    G --> B[trades_backfill]
    R[(응답:<br/>놓친 체결)] --> B
    K[(응답:<br/>확정된 비율)] --> F[funding]
    J --> F
    T --> M[bars_1m]
    B --> M
    O[(응답:<br/>공식 봉)] --> M
    G --> S[status]
    M --> S
```

코드: [`close_day.rs`](../../crates/store/src/close_day.rs)(`trades`, `quotes`, `marks`, `depth`, `gaps`), [`daily.rs`](../../crates/ops/src/daily.rs)와 [`funding.rs`](../../crates/ops/src/funding.rs)(나머지).

`trades_backfill`, `bars_1m`, `instruments`, `funding`, `status/`는 `tp run`과 `tp demo`의 일일 작업이 쓰고, `tp collect`는 쓰지 않습니다. `tp close`는 `trades_backfill`도 씁니다.

날짜는 UTC 수신 시각을 기준으로 나눕니다. 자정 직후에 도착한 체결은 도착한 날에 저장하지만, 1분봉에서는 체결이 일어난 분에 반영합니다. 하루를 다시 만들어 내용이 달라진 파일은 새 이름으로 저장하고 매니페스트가 새 파일을 가리킵니다. 파일 목록은 디렉터리가 아니라 항상 매니페스트에서 읽으세요.

## 단위

| 종류 | 저장하는 값 | 예 |
|---|---|---|
| 시각 | UTC 나노초, Int64 | `1767571200000000000` = 2026-01-05 00:00:00 UTC |
| 가격 | 10⁻⁹ 단위의 정수, Int64 | `97250500000000` = 97,250.5 |
| 수량 | 10⁻⁸ 단위의 정수, Int64 | `150000000` = 1.5 |
| 펀딩비율 | 10⁻¹⁸ 단위의 정수, Int64 | `10000000000000` = 0.00001 = 0.001 % |
| 스테이블코인 수량 | 컨트랙트와 같은 10⁻⁶ 단위의 정수, Int64 | `2500000000` = 2,500 |

수량은 항상 코인 단위입니다. OKX는 계약 수를 보내므로 OKX가 제공하는 종목별 계약 크기를 곱합니다. 새 종목의 계약 크기를 알기 전에 온 메시지는 원본으로만 남기고 해석하지 못한 메시지로 집계합니다. 약 920억 코인을 넘는 수량은 저장할 수 없으므로 그런 메시지도 해석하지 못한 것으로 집계합니다. 1분 동안의 거래량이 이보다 많으면 그 분에는 자체 봉을 만들지 않습니다. 이런 공식 봉이 포함된 응답도 해석할 수 없으므로 그 응답에 있는 분은 비교하지 않습니다.

곱하기 전에 먼저 단위로 나누세요. `price * qty`처럼 정수 열 두 개를 그대로 곱하면 Int64 범위를 넘고, pandas와 Polars는 오류 없이 틀린 값을 반환합니다.

`ts_recv`는 수집기가 메시지를 받은 시각이고, `ts_event`는 거래소가 메시지에 넣은 발생 시각입니다. 거래소가 시각을 보내지 않으면 `ts_event`는 null입니다.

## 테이블

`trades`, `quotes`, `marks`의 행은 `ts_recv`, `arrival_index` 순으로 정렬돼 있습니다. `arrival_index`는 그날 그 거래소에서 받은 레코드에 차례로 붙인 번호로, 같은 시각에 받은 레코드의 순서를 구분합니다.

### trades

| 열 | 타입 | 설명 |
|---|---|---|
| `ts_recv` | Int64 | 수신 시각 |
| `ts_event` | Int64, null 가능 | 거래소에서 체결된 시각 |
| `symbol` | Utf8 | 거래소가 쓰는 종목 이름 그대로 |
| `first_trade_id` | Int64 | 이 행의 첫 체결 번호. 여러 체결을 묶은 행이 아니면 `trade_id`와 같음 |
| `trade_id` | Int64 | 거래소의 체결 번호. OKX에서는 이 행의 마지막 번호. 느린 연결만 받은 체결은 더 큰 번호 뒤에 올 수 있음 |
| `price` | Int64 | 가격 |
| `qty` | Int64 | 수량 |
| `aggressor` | Utf8 | `buy` 또는 `sell`(테이커 방향) |
| `flags` | Int32 | 공백 뒤의 첫 행이면 1. 연결이 살아 있는데 체결만 빠진 경우에는 더 뒤의 행에 표시될 수 있음. 정확한 위치는 [공백 기록](#공백-기록)을 기준으로 함 |
| `arrival_index` | Int64 | 도착 순서 |

두 거래소 모두 한 주문이 같은 가격에서 체결된 것을 한 행으로 묶습니다. Binance는 묶은 행에 번호를 새로 붙이므로 `first_trade_id`와 `trade_id`가 같습니다. OKX는 묶음의 마지막 번호와 개수를 보내므로, `first_trade_id`는 `trade_id`에서 개수를 빼고 1을 더한 값입니다. `trades`와 `trades_backfill`을 합쳐 번호순으로 정렬하면, 빠진 체결이 없는 한 `first_trade_id`는 항상 앞 행의 `trade_id`에 1을 더한 값입니다. 따라서 파일만으로도 빠진 체결이 있는지 확인할 수 있습니다. [`tp sql`](cli.md#tp-sql)의 뷰로 날짜별로 세는 쿼리는 다음과 같습니다.

```sql
SELECT venue, symbol, day, sum(trade_id - first_trade_id + 1) AS trades,
  coalesce(sum(first_trade_id - before - 1), 0) AS missing
FROM (
  SELECT *, ts_event::DATE AS day,
    lag(trade_id) OVER (PARTITION BY venue, symbol, ts_event::DATE ORDER BY trade_id) AS before
  FROM trades
)
GROUP BY ALL ORDER BY ALL;
```

이 쿼리로는 하루의 마지막 행과 다음 날 첫 행 사이에서 빠진 번호를 알 수 없습니다.

### trades_backfill

[공백 기록](#공백-기록)에 있는 체결을 [번호로 요청해](collecting.md#두-연결이-모두-끊김) 받은 데이터입니다. 실시간으로 도착하지 않아 전략이 제때 볼 수 없었던 체결이므로 `trades`와 분리해 저장합니다. 날짜는 해당 공백이 끝난 날을 따릅니다.

열은 `trades`에서 `flags`와 `arrival_index`를 뺀 것과 같습니다. `ts_recv`는 응답이 도착한 시각이고, 행은 `trade_id` 순입니다. 한 행이 체결 하나이므로 `first_trade_id`와 `trade_id`가 같습니다. OKX는 이 요청에 체결을 하나씩 반환하므로, `trades`에서 놓친 한 행이 여기서는 여러 행이 될 수 있습니다. 놓친 체결 수는 번호를 기준으로 셉니다.

### quotes

최우선 호가가 바뀔 때마다 한 행을 저장합니다.

| 열 | 타입 | 설명 |
|---|---|---|
| `ts_recv` | Int64 | 수신 시각 |
| `ts_event` | Int64, null 가능 | 거래소의 호가 시각 |
| `symbol` | Utf8 | 종목 |
| `update_id` | Int64 | 거래소의 갱신 번호 |
| `bid_price`, `bid_qty` | Int64 | 최우선 매수 가격과 수량 |
| `ask_price`, `ask_qty` | Int64 | 최우선 매도 가격과 수량 |
| `flags` | Int32 | 공백 뒤의 첫 행이면 1 |
| `arrival_index` | Int64 | 도착 순서 |

### marks

무기한 선물의 마크 가격, 지수 가격, 펀딩비율입니다. 현물과 만기가 있는 선물에는 없습니다. 메시지 하나가 한 행이며, 메시지에 없는 값은 null입니다.

| 열 | 타입 | 설명 |
|---|---|---|
| `ts_recv` | Int64 | 수신 시각 |
| `ts_event` | Int64, null 가능 | 거래소의 메시지 시각 |
| `symbol` | Utf8 | 종목 |
| `stream` | Utf8 | 메시지를 받은 시세. `marks` 또는 `funding` |
| `mark_price` | Int64, null 가능 | 마크 가격 |
| `index_price` | Int64, null 가능 | 지수 가격. Binance만 보냄 |
| `funding_rate` | Int64, null 가능 | `funding_time`에 적용될 펀딩비율 |
| `funding_time` | Int64, null 가능 | 펀딩비율이 적용되는 시각 |
| `flags` | Int32 | 공백 뒤의 첫 행이면 1 |
| `arrival_index` | Int64 | 도착 순서 |

Binance는 네 값이 모두 들어 있는 메시지를 1초에 하나씩 보냅니다. OKX는 두 시세로 나눠 보냅니다. 마크 가격은 바뀔 때마다(약 0.2초), 바뀌지 않으면 10초마다 보내고, 펀딩비율은 다음 펀딩 시각과 함께 1분마다 보냅니다. 펀딩비율은 펀딩 시각 전까지 확정되지 않습니다. 거래소가 계속 조정하기 때문입니다. 거래소가 정산한 비율은 대개 `funding_time` 전에 마지막으로 받은 값과 같지만 다를 수도 있으며, 그때는 [비교 결과](collecting.md#펀딩비율)가 `differs`입니다. UTC 00:00의 비율은 전날 도착해 전날에 저장됩니다.

### funding

하루의 펀딩 시각마다 실제로 적용된 펀딩비율과, 그 직전에 실시간으로 마지막에 받은 펀딩비율입니다. 일일 작업이 만들며, 행은 `funding_time`, `source` 순입니다.

| 열 | 타입 | 설명 |
|---|---|---|
| `funding_time` | Int64 | 펀딩비율이 적용된 시각. Binance의 시각은 몇 밀리초 어긋날 수 있어서 가장 가까운 분으로 맞춤 |
| `ts_recv` | Int64 | 행의 모든 값을 알게 된 시각. `stream`은 비율을 담은 메시지와 마크 가격을 담은 메시지 중 늦게 도착한 쪽, `official`은 거래소의 응답이 도착한 시각 |
| `symbol` | Utf8 | 종목 |
| `source` | Utf8 | `official`(거래소의 비율 내역) 또는 `stream`(`funding_time` 전에 마지막으로 받은 비율) |
| `rate` | Int64 | 펀딩비율 |
| `mark_price` | Int64, null 가능 | 그 시각의 마크 가격. Binance는 내역에 포함해 제공하고, `stream` 행은 마지막으로 받은 값임 |

아직 정산하지 않은 시각은 OKX가 응답에 포함하지 않으므로 `official` 행이 없습니다. `stream` 행이 없는 시각은 펀딩비율을 실시간으로 받지 못한 것입니다.

### depth

호가창 메시지에서 바뀐 가격 단계마다 한 행입니다.

| 열 | 타입 | 설명 |
|---|---|---|
| `ts_recv` | Int64 | 수신 시각 |
| `ts_event` | Int64, null 가능 | 거래소의 메시지 시각 |
| `symbol` | Utf8 | 종목 |
| `update_id` | Int64 | 거래소의 메시지 번호(Binance는 `u`, OKX는 `seqId`). OKX는 번호를 처음부터 다시 시작할 수 있으며, 이때 이전 번호와 새 번호를 잇는 메시지를 보냄. 두 연결 중 하나가 이 메시지를 놓치면 공백 기록 없이 호가창이 틀릴 수 있음. 이 상태는 두 연결이 모두 끊기거나 모두 변경분을 놓쳐 전체 호가창을 새로 받을 때까지, 며칠씩 이어질 수도 있음 |
| `side` | Utf8 | `bid` 또는 `ask` |
| `price` | Int64 | 가격, 1e-9 단위 |
| `qty` | Int64 | 코인 수량, 1e-8 단위. 0이면 그 단계를 삭제 |
| `flags` | Int32 | 비트 0(1): 공백 뒤의 첫 행. 비트 1(2): 메시지에 전체 호가창이 들어 있음 |
| `arrival_index` | Int64 | 도착 순서. 한 메시지의 행은 값이 같음 |

행은 `ts_recv`, `arrival_index` 순입니다. 바뀐 가격 단계가 없는 메시지는 행을 만들지 않습니다. 호가창 전체가 비었다는 메시지는 `price`와 `qty`가 0인 한 행으로 저장합니다. 특정 시각의 호가창을 구하려면 행을 차례로 적용하세요. 플래그 2가 있는 메시지는 호가창 전체를 교체합니다. 기존 단계를 모두 비운 뒤 그 메시지의 행을 넣으면 됩니다. `depth`의 [공백](#공백-기록) 구간, 즉 `from`과 `to` 사이에서는 호가창을 알 수 없습니다. `from`은 호가창이 정확했던 마지막 메시지이고, `to`는 전체 호가창이 담긴 메시지입니다. `tp book`과 `tp-store`의 `BookReader`가 이 방식으로 동작합니다.

### bars_1m

행은 `ts_open`, `source` 순입니다. 같은 분의 자체 봉과 공식 봉이 한 파일에 있으므로, 거래량을 합산하기 전에 `source`로 필터링하세요.

| 열 | 타입 | 설명 |
|---|---|---|
| `ts_open` | Int64 | 봉이 시작한 시각 |
| `ts_recv` | Int64 | 봉을 알 수 있게 된 시각 |
| `symbol` | Utf8 | 종목 |
| `source` | Utf8 | `own`(`trades`와 `trades_backfill`로 만든 봉) 또는 `official`(거래소의 봉) |
| `open`, `high`, `low`, `close` | Int64 | 가격 |
| `volume` | Int64 | 거래량 |

체결이 없는 분에는 봉이 없습니다.

### instruments

종목별 거래소 규칙입니다. 하루에 한 번 요청하고 받은 날짜에 저장합니다. 행이 없는 날에는 그 이전의 마지막 행이 적용됩니다. Rust에서는 `Catalog::instrument`로 조회할 수 있습니다.

| 열 | 타입 | 설명 |
|---|---|---|
| `ts_recv` | Int64 | 수신 시각 |
| `symbol` | Utf8 | 종목 |
| `status` | Utf8 | 거래 상태. `TRADING`, `live`처럼 거래소가 쓰는 값 그대로 |
| `tick` | Int64 | 호가 단위. 가격은 이 값의 배수여야 함 |
| `lot` | Int64 | 수량 단위. 수량은 이 값의 배수여야 함. OKX도 코인 단위로 저장 |
| `min_notional` | Int64, null 가능 | 최소 주문 금액, 가격 단위. OKX는 제공하지 않으므로 null |
| `contract_size` | Int64, null 가능 | 계약 하나의 코인 수량, 수량 단위. 코인 단위로 거래하는 거래소는 null |

### token_supply

스테이블코인의 총공급량을 바꾼 이벤트마다 한 행입니다. [`tp fetch`](sources.md#스테이블코인-공급량)가 만들며, 행은 `block_number`, `log_index` 순입니다. 위의 테이블과 달리 받은 날이 아니라 이벤트가 발생한 날에 저장합니다.

| 열 | 타입 | 설명 |
|---|---|---|
| `ts_event` | Int64 | 블록의 시각 |
| `ts_recv` | Int64 | 이 이벤트가 담긴 응답이 도착한 시각. 하루가 끝난 뒤에 도착하므로, 백테스트에서 `ts_event`를 기준으로 쓰면 미래 정보를 참조하게 됨 |
| `token` | Utf8 | `USDT` 또는 `USDC` |
| `event` | Utf8 | 컨트랙트의 이벤트 이름. 예: `Mint` |
| `amount` | Int64 | 총공급량의 변화. 토큰이 사라졌으면 음수 |
| `account` | Utf8, null 가능 | 토큰을 받거나 반납한 주소. 이벤트에 주소가 없으면 null |
| `block_number` | Int64 | 블록 |
| `log_index` | Int64 | 블록 안에서 이벤트의 위치 |
| `tx_hash` | Utf8 | 트랜잭션 |

### fx_rates

유럽중앙은행의 [유로 기준환율](sources.md#환율)입니다. 영업일마다 통화별로 한 행씩 저장합니다.

| 열 | 타입 | 설명 |
|---|---|---|
| `ts_day` | Int64 | 환율이 발표된 날의 시작 |
| `ts_recv` | Int64 | 응답이 도착한 시각 |
| `base` | Utf8 | `EUR` |
| `currency` | Utf8 | 상대 통화 |
| `rate` | Int64 | 그 통화로 본 1유로의 가격, 가격 단위 |

모든 테이블의 열은 [`table_forms.txt`](../../crates/schema/tests/golden/table_forms.txt)에 정의돼 있고, Parquet 파일마다 메타데이터에 스키마의 해시가 있습니다.

## 매니페스트

| 필드 | 내용 |
|---|---|
| `schema_version` | 그날을 저장할 때의 테이블 스키마 버전. [업데이트](collecting.md#업데이트) 참고 |
| `dataset`, `venue`, `day` | 데이터 묶음(`market`, `backfill`, `bars`, `reference`, `funding`), 거래소, 날짜 |
| `revision` | 내용이 바뀐 횟수. 다시 만들어도 결과가 같으면 바뀌지 않음 |
| `inputs` | 그날을 만드는 데 쓴 원본 파일별 `endpoint`, `day`, `name`, `size`, `sha256`. 이전 날에서 이어받은 상태도 포함 |
| `files` | 파일마다 `table`, `symbol`, `path`, `rows`, `bytes`, `sha256`, `first_ts`, `last_ts`. 마지막 둘은 첫 행과 마지막 행의 `ts_recv`이고, `trades_backfill`은 `ts_event`, `bars_1m`은 `ts_open`임. 공백 기록에서는 가장 이른 시작과 가장 늦은 끝 |
| `counts` | `market`에만 있음: `frames`(두 연결의 메시지 수), `records`(행 수), `replayed`(거래소가 같은 연결로 다시 보낸 행), `duplicates`(다른 연결이 이미 받은 행), `unparsed`(해석하지 못한 메시지, 연결별로 집계), `torn_tail_bytes`(비정상 종료로 잘린 바이트). 다음 넷은 0이 아닐 때만 있음: `damaged_bytes`(다른 이유로 읽지 못한 바이트), `changed_files`(하루를 닫을 때 봉인 내용과 달랐던 원본 파일), `book_breaks`(두 연결 모두에서 호가창 변경분이 빠진 횟수), `stale_snapshots`(이미 받은 변경분보다 오래돼 쓰지 않은 전체 호가창). 메시지 하나에 행이 여러 개일 수 있고, 구독 응답처럼 연결에 관한 메시지에는 행이 없음 |
| `changes` | 하루를 다시 만들 때 바뀐 파일 |

`tp fetch`가 만드는 `sources/`의 매니페스트는 출처별로 항목 하나씩을 다룹니다. `dataset`과 `venue` 대신 `table`, `source`, `item`이 있고, `file`은 하나이며 행이 없는 날은 null입니다. `check`에는 `result`(`passed`, `failed`, `not_possible`)와 `detail`이 있고, `facts`에는 검사의 근거가 된 숫자가 있습니다. 하루 앞뒤의 총공급량이나, USDT라면 그 가운데 발행사가 가진 양(`issuer_holds`) 같은 것입니다. 파일의 `first_ts`와 `last_ts`는 첫 행과 마지막 행에서 시각이 들어 있는 첫 번째 열의 값입니다.

## 공백 기록

한 줄에 공백 하나를 기록하는 JSON Lines 파일입니다. 두 가지 용도로 씁니다. 다시 요청할 체결 번호를 나타내고(`first_missing`, `missing`), 유효한 호가가 없던 시간을 백테스트에 알려 줍니다(`from`, `to`). 그날의 공백이 왜 생겼는지는 [`tp incidents`](cli.md#tp-incidents)로 확인할 수 있습니다.

OKX는 한쪽이 빈 호가를 보낼 때가 있으며, 이런 호가는 저장하지 않습니다. 그때부터 다음 호가까지는 유효한 호가가 없으므로 연결 수와 상관없이 공백으로 기록합니다. `depth`의 공백은 정확한 호가창이 없는 시간입니다. 마지막으로 저장한 메시지의 수신 시각에 시작해 전체 호가창을 새로 받을 때 끝납니다. 다른 이유로 해석하지 못한 메시지는 개수만 집계하고 공백으로 보지 않으며, 이전 호가가 계속 유효합니다. Binance 문서에는 `bookTicker`의 한쪽이 빌 수 있다는 설명이 없어서 따로 처리하지 않습니다.

| 필드 | 내용 |
|---|---|
| `stream` | 거래소, 채널(`trades`, `quotes`, `marks`, `funding`, `depth`), 종목 |
| `from`, `to` | 공백의 시작과 끝, 나노초 |
| `missing` | 빠진 메시지 수. 호가처럼 셀 수 없거나 체결 번호가 처음부터 다시 시작됐으면 null. 끊겼지만 빠진 것이 없으면 0 |
| `first_missing` | 빠진 첫 체결의 번호. 나머지는 그 뒤로 연속됨. 빠진 것이 없거나 알 수 없으면 null |

공백에는 발견한 시점에 두 연결 모두 받지 못한 것을 기록합니다. 끊겼던 연결이 복구되거나 느린 연결이 자정 직후에 그중 일부를 뒤늦게 보내 줄 수도 있습니다. `tp run`은 빠진 체결을 번호로 요청하므로 뒤늦게 온 것은 버립니다. `tp collect`처럼 이 요청을 하지 않으면 원본 메시지에만 남습니다. 체결을 복구해도 공백 기록은 바뀌지 않습니다.

`from`은 공백 앞의 마지막 메시지를 받은 시각이고 `to`는 공백 뒤의 첫 메시지를 받은 시각입니다. 전날 시작했거나 다음 날까지 이어지는 공백은 자정에서 자릅니다.

## 주문 저널

`tp paper`는 계좌마다 JSON Lines 파일 하나(`paper-out/orders.jsonl`)를 만들고, 백테스트는 같은 내용을 메모리에 보관합니다. 한 줄이 상태 변화 하나이며 `kind`로 구별합니다.

| `kind` | 필드 | 뜻 |
|---|---|---|
| `intent` | `ts`, `strategy`, `order`, `expires_at` | 주문을 보내기 직전 |
| `confirmed` | `ts`, `id` | 주문이 거래소에 있음을 확인함 |
| `cancel_wanted` | `ts`, `id` | 취소를 요청함 |
| `filled` | `ts`, `fill`, `outside` | 체결. 이 엔진이 내지 않은 주문이면 `outside`가 true |
| `closed` | `ts`, `id`, `status`, `reason` | 주문이 끝남 |
| `refused` | `ts`, `strategy`, `id`, `why` | 엔진이 거부함 |
| `reconciled` | `ts`, `as_of` | `as_of`까지 거래소와 상태가 같음 |
| `adopted` | `ts`, `symbol`, `qty` | 운영자가 차이를 어느 전략에도 속하지 않는 포지션으로 인정함 |
| `halted` | `ts`, `on` | 매매를 정지하거나 재개함 |
| `funded` | `ts`, `funding` | 거래소의 펀딩 정산. `funding`에는 `venue`, `symbol`, `ts_event`, `rate`(10⁻¹⁸ 단위), `mark_price`, `per_coin`(매수 포지션이 코인당 내는 금액, 받으면 음수), `position`(계좌 전체의 포지션)이 있음. 이 줄이 도입되기 전의 저널도 그대로 읽을 수 있음 |

주문 ID는 16자리 16진수 문자열이고 시각은 나노초 정수입니다. `price`와 `qty`는 위의 단위를 쓰는 정수이므로 `"price":45253000000000`은 45,253입니다. `fee` 같은 금액은 십진수 문자열입니다. 거래소가 이유를 제공하지 않으면 `reason`은 null입니다. 파일을 처음부터 읽으면 모든 주문의 상태를 복원할 수 있습니다. 파일 하나에는 한 번에 한 프로세스만 써야 합니다. 줄을 파일에 쓴 다음에 그 뒤의 요청을 보내고, 약 0.1초 뒤에 별도 스레드가 디스크에 동기화합니다. 프로세스가 비정상 종료돼도 파일에는 모든 줄이 남습니다. 정전이 나면 마지막 동기화 이후의 줄이 빠질 수 있습니다([컴퓨터 장애](order-engine.md#컴퓨터-장애)).

## 지연 기록

`tp paper`는 `latency.jsonl`에 한 줄에 하나씩 JSON 객체를 씁니다. 용도는 [지연 측정](latency.md)에 있습니다. 시각은 모두 나노초 단위 정수입니다.

| `kind` | 필드 | 의미 |
|---|---|---|
| `request` | `venue`, `id`, `request`, `cause`, `ts_taken`, `ts_sent`, `sends`, `ts_venue`, `ts_answered`, `answer`, `is_from_lookup` | 주문(`place`) 또는 취소(`cancel`) 하나. 응답이 왔을 때 기록함 |
| `fill` | `venue`, `id`, `ts_event`, `ts_taken` | 체결 하나. 거래소의 체결 시각과 코어가 꺼낸 시각 |
| `feed` | `venue`, `channel`, `minute`, `feed`, `wait` | 1분 동안의 시세. 거래소에서 이 컴퓨터까지, 그리고 코어까지 걸린 시간. 각각 히스토그램(`times`)이 있고, 음수(`negative`)인 값과 시각이 없는(`missing`) 값의 수를 셈 |

| `request`의 필드 | 의미 |
|---|---|
| `cause` | 전략이 판단에 쓴 시세. `stream`, `ts_event`(거래소 시각), `ts_recv`(수신 시각). 타이머, 주문 소식, 운영자 명령이 계기였다면 null |
| `ts_taken` | 요청의 계기가 된 입력을 코어가 꺼낸 시각 |
| `ts_sent` | 요청을 게이트웨이에 넘긴 시각. 다시 보냈다면 처음 보낸 시각 |
| `sends` | 보낸 횟수. 주문은 한 번만 보내고, 취소는 응답이 없으면 다시 보냄 |
| `ts_venue` | 거래소가 처리한 시각(거래소의 시계). [알 수 없으면](latency.md#알-수-없는-값) null |
| `ts_answered` | 코어가 응답을 꺼낸 시각. 오지 않았다면 null |
| `answer` | `done`, `refused`, 또는 요청이 가는 도중에 만료되면 `not_placed`. 오지 않았다면 null |
| `is_from_lookup` | 응답을 받지 못해 엔진이 주문을 조회했는지 여부 |

히스토그램의 `counts`는 칸 번호와 그 칸에 든 값의 수를 쌍으로 적은 것이며, 빈 칸은 생략합니다. 0번 칸은 `floor_ns`보다 작은 값입니다. 그 위로는 값이 두 배가 될 때마다 너비가 같은 칸이 `per_octave`개씩 있습니다.

## 다른 도구로 읽기

Parquet을 지원하는 도구라면 무엇이든 쓸 수 있습니다. 다음은 하루의 거래 금액을 세 가지 도구로 구하는 예입니다.

```python
import json, duckdb, pandas as pd, polars as pl

root = "demo-out/store/"
manifest = json.load(open(root + "manifest/market/venue=okx/date=2026-01-05.json"))
paths = [root + f["path"] for f in manifest["files"] if f["table"] == "trades"]

# pandas. dtype_backend가 없으면 null이 있는 열이 float64가 되어 나노초를 정확히 담지 못한다
trades = pd.concat(pd.read_parquet(p, dtype_backend="pyarrow") for p in paths)
print((trades["price"] / 1e9 * trades["qty"] / 1e8).sum())

# Polars
print(pl.scan_parquet(paths).select((pl.col("price") / 1e9 * pl.col("qty") / 1e8).sum()).collect())

# DuckDB
print(duckdb.sql(f"select sum(price / 1e9 * qty / 1e8) from read_parquet({paths})"))
```

여러 날을 SQL로 조회하려면 [`tp sql`](cli.md#tp-sql)로 뷰를 만드세요.

시각은 pandas에서 `pd.to_datetime(trades["ts_recv"])`, Polars에서 `pl.from_epoch("ts_recv", time_unit="ns")`, DuckDB에서 `make_timestamp_ns(ts_recv)`로 변환합니다.
