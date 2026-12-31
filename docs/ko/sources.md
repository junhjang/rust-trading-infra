# 거래소가 주지 않는 데이터

[English](../sources.md) | 한국어

`tp fetch`는 끝난 날의 데이터를 요청하고 검사해 시세와 함께 저장합니다. 기본으로 두 가지 출처를 지원합니다. 이더리움에서 발행되고 소각된 USDT와 USDC의 수량, 그리고 유럽중앙은행의 유로 기준환율입니다. 이 문서는 실행 방법, 출처별 검사 방법, [새 출처를 추가하는 방법](#출처-추가하기)을 설명합니다.

[`tp run`](collecting.md)과는 별도 프로세스로 실행됩니다. 노드가 응답하지 않거나 이 프로세스를 재시작해야 할 때도 시세 수집에는 영향이 없습니다.

## 설정

```toml
# sources.toml
root = "data"                          # tp.toml과 같은 디렉터리를 써도 됨

# [alerts]                             # tp.toml과 같은 형식. 휴대폰으로 알림 받기

[[sources]]
kind = "token_supply"
tokens = ["USDT", "USDC"]
rpc = "https://ethereum.example.com"   # 또는 환경 변수 ETH_RPC_URL

[[sources]]
kind = "fx_rates"
currencies = ["USD", "KRW"]
```

| 키 | 기본값 | 설명 |
|---|---|---|
| `root` | | 모든 데이터를 저장하는 디렉터리. 구조는 [데이터 형식](data-format.md) 참고 |
| `sources.kind` | | `token_supply` 또는 `fx_rates` |
| `sources.from` | 처음 시작한 날의 전날 | 저장할 첫날. 예: `"2026-01-05"` |
| `sources.tokens` | | `token_supply`: `USDT`, `USDC` 또는 둘 다 |
| `sources.rpc` | `ETH_RPC_URL` | `token_supply`: 이더리움 노드 주소. 주소에 키가 들어 있으면 환경 변수를 쓰세요 |
| `sources.requests_per_second` | `1` | `token_supply`: 노드의 초당 요청 한도 |
| `sources.currencies` | | `fx_rates`: 유럽중앙은행이 쓰는 통화 코드. 원본 파일에는 최근 90일만 있으므로 `from`은 그보다 앞설 수 없음 |
| `sources.url` | 유럽중앙은행 | `fx_rates`: 다른 주소를 쓸 때 지정. 경로 없이 입력 |

```sh
tp fetch --config sources.toml                    # 하루가 끝날 때마다 받으며 계속 실행
tp fetch --config sources.toml --once             # 어제까지 모두 받고 종료. cron용
tp fetch --config sources.toml --day 2026-01-05   # 이날만
```

`root` 하나에는 `tp fetch`를 하나만 실행하세요. [알림과 실패](collecting.md#상태-보기)는 그 디렉터리의 `sources/`에 기록하고, `[alerts]`를 설정하면 알림을 [휴대폰으로도](collecting.md#휴대폰으로-알림-받기) 보냅니다. 받지 못한 날은 10분마다 다시 시도합니다. 하루가 끝나고 6시간이 지나도 요청이 계속 실패하거나, 5일이 지나도 출처가 그날의 데이터를 공개하지 않으면 알림을 냅니다.

`tp status`는 시세 아래에 날짜별 결과를 보여 줍니다.

```text
source         day         rows  check
ecb EUR        2026-01-05     3  ok: no rate moved more than 20% since 2026-01-02
ethereum USDC  2026-01-05   560  ok: the events add up to the change of the total supply
ethereum USDT  2026-01-05     5  ok: the events add up to the change of the total supply
```

## 하루를 만드는 방법

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 24, "rankSpacing": 30}}}%%
flowchart LR
    S[출처] -->|요청 목록| F[한도 안에서<br/>요청]
    F -->|수신한 그대로| J[(응답<br/>원본)]
    J --> S
    S -->|행| C{검사}
    C --> P[(Parquet와<br/>검사 결과)]
```

출처는 지금까지 받은 응답을 보고 다음에 보낼 요청을 정하며, 필요한 데이터가 모두 모일 때까지 이를 반복합니다. 응답은 사용하기 전에 먼저 [원본](data-format.md#디렉터리-구조) 그대로 저장합니다. 중간에 끊겨도 응답을 받지 못한 요청만 다시 보냅니다. 행은 항상 저장한 응답으로 만들므로, 다시 요청하지 않고도 하루 데이터를 다시 만들 수 있습니다.

```sh
tp fetch --config sources.toml --day 2026-01-05 --rebuild
```

검사에 실패한 날은 결과를 표시해 저장하고, 알림을 낸 뒤, 처음부터 다시 요청합니다.

응답 원본은 크기가 작아서 삭제하지 않습니다. `tp run`의 [복제본](collecting.md#끝난-날에-하는-일)에는 이 원본과 이를 바탕으로 만든 파일이 포함되지 않습니다.

코드: [`fetch.rs`](../../crates/sources/src/fetch.rs).

## 스테이블코인 공급량

USDT와 USDC는 발행사가 컨트랙트를 호출해 발행하고 소각합니다. 그때마다 컨트랙트가 블록체인에 이벤트를 남깁니다. `token_supply`는 노드에서 이 이벤트를 읽어 해석하고 [이벤트마다 한 행씩](data-format.md#token_supply) 저장합니다.

| 토큰 | 공급량을 늘리는 이벤트 | 줄이는 이벤트 |
|---|---|---|
| USDT | `Issue` | `Redeem`, `DestroyedBlackFunds`(동결된 계정의 토큰) |
| USDC | `Mint` | `Burn` |

- **확정된 블록만 사용합니다.** 체인의 최신 블록은 아직 바뀔 수 있습니다. 그래서 하루의 마지막 블록이 확정됐다고 노드가 응답한 뒤에 그날 데이터를 만듭니다. 보통 UTC 자정에서 약 15분 뒤입니다.
- **하루의 첫 블록 찾기.** 노드에서는 시각이 아니라 번호로만 블록을 조회할 수 있습니다. 블록 간격이 최소 12초라는 점을 이용해 번호를 추정하면 몇 번 만에 하루의 첫 블록을 찾을 수 있습니다. 바로 앞 블록이 전날의 블록인지까지 확인합니다.
- **노드의 한도.** 이벤트는 블록 1,000개씩 요청합니다. 노드가 더 작은 범위만 허용하면 응답이 올 때까지 범위를 절반씩 줄입니다.
- **검사.** 컨트랙트는 총공급량을 따로 관리합니다. 전날 마지막 블록과 그날 마지막 블록의 총공급량을 요청해, 이벤트의 합이 그 차이와 토큰의 백만분의 1 단위까지 일치하는지 확인합니다. 노드가 이벤트를 빠뜨리면 여기서 드러납니다.

총공급량에는 아직 시장에 풀리지 않은 토큰도 포함됩니다. Tether는 USDT를 대량으로 발행한 뒤 구매자가 나올 때까지 자사 계정에 보관합니다. 하루가 끝날 때 이 계정의 잔액도 저장하므로, 총공급량에서 이 잔액을 빼면 실제로 유통되는 양을 알 수 있습니다. `tp sql`은 토큰별로 하루에 한 행인 뷰를 제공합니다.

```sql
SELECT day, token, issued, redeemed, supply, supply - issuer_holds AS sold FROM token_supply_days;
```

USDC는 이런 계정을 등록해 두지 않았으므로 `issuer_holds`가 null입니다.

검사하려면 그날이 시작되기 직전, 즉 24시간보다 더 이전의 총공급량을 조회할 수 있는 노드가 필요합니다. 많은 노드는 최근 128개 블록(30분 미만)의 상태만 보관합니다. 모든 상태를 보관하는 노드를 아카이브 노드라고 합니다. 아카이브 노드가 아니면 행은 `not checked`로 저장됩니다.

코드: [`token_supply.rs`](../../crates/sources/src/token_supply.rs).

## 환율

유럽중앙은행은 영업일마다 한 번, 약 30개 통화에 대한 유로 환율을 발표합니다. `fx_rates`는 설정한 [통화마다 한 행씩](data-format.md#fx_rates) 저장합니다. 주말과 휴일은 행이 없는 날로 저장하므로 누락된 날과 구분됩니다.

휴일 여부는 그다음 환율이 발표돼야 알 수 있으므로, 그때까지 그날의 처리를 미룹니다. 검사에서는 각 환율을 직전 값과 비교합니다. 하나라도 20% 넘게 움직였으면 그날은 검사 실패로 처리합니다.

코드: [`fx_rates.rs`](../../crates/sources/src/fx_rates.rs).

## 출처 추가하기

출처는 트레이트 하나를 구현합니다.

```rust
pub trait Source {
    /// 테이블과 저장할 때 쓰는 이름
    fn id(&self) -> &SourceId;

    /// 지금까지의 응답을 보고 다음에 할 일
    fn plan(&self, day: UtcDay, answers: &Answers) -> Result<Plan, String>;
}

pub enum Plan {
    Ask(Vec<String>),   // 보낼 요청
    NotYet(String),     // 출처에 아직 하루치 데이터가 없음
    Done(SourceRows),   // 행과 검사 결과
}
```

1. [`table.rs`](../../crates/schema/src/table.rs)에 테이블과 열별 단위를 정의합니다.
2. `plan`을 구현합니다. 요청 하나로 끝나는 [`fx_rates.rs`](../../crates/sources/src/fx_rates.rs)가 짧은 예제입니다. 같은 응답에는 항상 같은 계획을 반환해야 하므로 현재 시각을 참조하면 안 됩니다.
3. 같은 응답에 의존하지 않는 검사를 정합니다. 예를 들어 다른 곳에서 집계한 합계와 비교합니다. 비교할 대상이 없으면 `Check::NotPossible`을 반환합니다.
4. 설정을 출처 목록으로 변환하는 [`sources.rs`](../../crates/cli/src/sources.rs)에 추가하고, [`sql.rs`](../../crates/cli/src/sql.rs)에 뷰를 만듭니다.

요청 한도, 재시도, 응답 원본 저장, Parquet 파일, `tp status`, `tp verify`는 별도 코드 없이 동작합니다. [테스트](../../crates/sources/tests)에는 정답을 알고 있는 [모의 노드와 모의 중앙은행](../../crates/sources/src/simulated.rs)을 씁니다.

## 다음 문서

- [데이터 형식](data-format.md#token_supply): 테이블의 열
- [상시 수집](collecting.md): 시세
