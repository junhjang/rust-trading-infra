# 문서

[English](../README.md) | 한국어

## 시작

- [설치](installation.md): Cargo, 소스 빌드, 라이브러리로 쓰기
- [시작하기](getting-started.md): 데모를 실행하고 결과 살펴보기

## 안내

- [상시 수집](collecting.md): `tp run`, 설정 파일, 데이터를 온전하게 지키는 방법, 알림, Binance 파일과 하루 비교하기, 거래소 추가
- [거래소가 주지 않는 데이터](sources.md): `tp fetch`, 블록체인에서 읽는 스테이블코인 공급량, 환율, 출처 추가
- [전략 작성](strategies.md): `Strategy` 구현, 주문 내기, 주문 알림
- [주문 엔진](order-engine.md): 주문의 상태, 응답 유실, 연결 끊김과 비정상 종료, 테스트
- [지연 측정](latency.md): 시세부터 주문의 응답까지 구간별로 걸린 시간, 두 실행 비교, 백테스트에 쓰기
- [백테스트](backtesting.md): 설정 비교, 구성, 체결 방식, 반올림, 지연과 장애, 결과 읽기
- [페이퍼 트레이딩과 거래소 연결](live.md): 실시간 실행, 다른 거래소로 주문 보내기

## 참고

- [명령](cli.md): `tp`의 명령과 옵션
- [데이터 형식](data-format.md): 디렉터리 구조, 원본 메시지로 하루 데이터를 만드는 방법, 테이블의 열, 공백 기록, 주문 저널, 지연 기록
- API 문서: 저장소에서 `cargo doc --workspace --no-deps --open`
