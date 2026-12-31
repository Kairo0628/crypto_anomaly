# Crypto Anomaly (가상화폐 실시간 이상 감지)
기존 진행했던 프로젝트인 [Upbit Pipeline](https://github.com/DE7-team6-final/upbit-data-pipeline)의 실시간 이상감지 영역 개선 프로젝트

## 개요
### 프로젝트 진행 배경: **기존 로직의 한계**
이전 프로젝트의 가상화폐 실시간 이상 감지 로직은 다음과 같은 순서로 진행된다.
1. 가상화폐의 실시간 현재가 데이터를 1분 간 수집하여 JSONL 형식으로 GCS에 적재하는 과정 반복
2. 5분 크기의 Sliding Window 방식으로, 파일 단위의 평균가 및 거래량을 계산
3. 새로 적재된 파일의 평균가와 거래량이 지정한 값보다 크다면 이상으로 감지

이러한 로직은 다음과 같은 **한계점**을 가진다.
- 실시간 처리보다는 **1분 간격의 배치 처리**에 가까움
- 윈도우를 채우는 과정으로 인하여 이상 감지까지 **최대 6분의 지연 발생**
- 파일 단위의 평균값을 이용하기 때문에 **특정 거래 단위로의 이상 감지가 불가능**

**파일 단위 -> 개별 거래 단위 / 배치 처리 -> 실시간 처리 / 지연 최소화** 세 가지 목표를 달성하기 위해 Kafka Consumer 및 Spark Streaming을 이용한 파이프라인을 구성하였다.

### 사용 기술
![Docker](https://img.shields.io/badge/Docker-%230db7ed.svg?style=flat&logo=docker&logoColor=white)
![Python](https://img.shields.io/badge/Python-%233670A0.svg?style=flat&logo=python&logoColor=ffdd54)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-%23231F20.svg?style=flat&logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-%23E25A1C.svg?style=flat&logo=apachespark&logoColor=white)

### 아키텍처 다이어그램
![](image/architecture.png)

- Upbit에서 체결 데이터(Trade)를 Websocket과 REST API 두 가지 방식으로 가져온다.
    - **Websocket**: 실시간
    - **API**: Backfill
- 파이프라인은 모두 개별 도커 컨테이너로 구축하며, docker-compose로 작성된다.
- Redpanda Console을 이용하여 Kafka 클러스터 모니터링 및 토픽 메시지를 확인한다.
- 브로커는 3개를 사용한다.
- 이상 감지 프로세스는 Spark, Kafka 두 가지로 작성되며, 두 로직은 동일하다. Kafka측에서는 이상 감지시 Slack으로 알림을 전송한다.
- 브로커에 저장된 토픽들은 Kafka Connect를 이용하여 PostgreSQL로 적재된다.

---

## 프로젝트 구조
### 디렉터리 구조
```text
crypto_anomaly
   ├── producer                 # 카프카 프로듀서. 데이터 수신
   │   ├── kafka_producer.py        # 프로듀서 정의 및 produce() 과정 정의
   │   ├── checkpoint.py            # raw 토픽 파티션별 가장 마지막 데이터를 가져옴
   │   ├── backfill.py              # API를 이용하여 지난 데이터 수집
   │   └── main.py                  # 전체 데이터 수집 프로세스 실행
   ├── kafka_anomaly_detector/  # 컨슈머 기반 이상감지 프로세스
   │   ├── Detectors.py             # 체결가, 거래량 이상 감지기
   │   ├── SlackAlert.py            # 슬랙으로 이상감지 알림 전송
   │   └── kafka_consumer.py        # 전체 이상 감지 프로세스 실행
   ├── kafka-connect/           # Kafka Connect 설정 (Postgres Sink)
   ├── spark_anomaly_detector/  # Spark 설정 및 Spark App
   │   └── spark_detector.py        # 스파크 상태 기반 이상감지 프로세스
   └── docker-compose.yml       # 전체 컨테이너 통합 정의/실행
```

### 주요 스크립트 기능 및 특징
**producer**: Upbit에서 4개 종목(BTC, ETH, XRP, SOL) 대상 두 개 토픽(원본 `raw_trade`, 이상 감지용 `anomaly_trade`) 체결 데이터 수집.
- **checkpoint.py**
    - `raw_trade` 토픽의 각 파티션별 가장 마지막에 저장된 메시지의 (trade_timestamp, sequential_id)를 가져온다.
- **backfill.py**
    - API를 이용하여 누락된 체결 데이터를 수집한다.
    - Websocket을 통해 받아온 종목별 첫 번째 데이터와 체크포인트로 가져온 지난 마지막 데이터의 sequential_id 범위를 수집한다.
    - 누락된 메시지는 최대 5,000개 까지만 수집한다.
    - Upbit의 요청 제한(초당 10회)을 준수하기 위해 초당 8회 호출한 경우 잠시 대기한다.
- **kafka_producer.py**
    - 프로듀서와 메시지 전송 요청 과정(`produce()`)을 정의한다.
    - 메시지를 전송할 때 스키마를 포함한 형태로 변환하여 전송한다.
- **main.py**
    - 메시지 수집 과정 통합
    - 체크포인트 확인 -> 메시지 수집 시작 -> Backfill 시작 -> 메시지 전송 시작 순서로 진행된다.
    - Websocket을 통해 메시지를 수신하며, 수신된 메시지는 바로 전송하지 않고 우선 큐에 담아둔다.
    - Backfill이 완료된 종목부터 큐에 담겨져있던 메시지를 전송하기 시작한다.
    - 모든 과정을 비동기 처리하여 Backfill 도중 데이터 수집을 중단하지 않도록 하였다.

**kafka_anomaly_detector**: 이상 감지 1
- **SlackAlert.py**
    - 슬랙으로 메시지를 전송한다.
- **Detectors.py**
    - 이상 감지기 클래스(PriceDetector, VolumeDetector) 정의
    - 이상 감지기는 1분 길이의 윈도우 방식을 이용
    - **체결가 이상 감지**
        - 윈도우의 가장 오래된 데이터와 새로운 데이터를 비교하여 1% 이상 변화시 이상감지
    - **거래량 이상 감지**
        - 총 거래액$(거래량 X 체결가)$을 이용하여 윈도우 내부 전체 거래량 대비 33% 비율의 거래가 발생했다면 이상감지
        - ask_bid, timestamp 필드를 이용하여 분할된 동일 거래를 판단하고, 하나의 거래로 합하여 계산
    - 이상 감지 발생시 1분의 알람 쿨타임 존재. 쿨타임 동안 메시지는 발행되지만 알람은 발생하지 않음
    - 메시지 전송 도중 오류 발생시 이상 감지기를 이전 상태로 되돌리도록 snapshot(), restore() 함수 구현
- **kafka_consumer.py**
    - 카프카를 이용한 이상 감지 과정을 통합
    - 트랜잭션 프로듀서와 컨슈머의 오프셋 커밋을 트랜잭션에 포함시키는 구조를 사용하여 Exactly Once 보장
    - 트랜잭션 begin-commit 오버헤드를 감소시키기 위해 트랜잭션 하나에서 메시지를 최대 100개까지 처리 후 커밋 및 트랜잭션이 3초 지난 경우 커밋
    - 이상감지된 경우 즉시 트랜잭션 커밋

**spark_anomaly_detector**: 이상 감지 2
- **spark_detector.py**
    - Spark의 상태 기반 처리(Stateful Prodcessing)를 이용
    - 카프카 이상 감지와 동일한 로직
    - 프로세스 재시작시 상태 변수 초기화를 위한 로직 추가

**kafka_connect**: 브로커의 데이터를 Postgres로 전송
- confluent_kafka의 JDBC Connector 사용
- 4개 토픽(raw_trade, anomaly_trade, anomaly_kafka, anomaly_spark) 메시지 전송
- Kafka Connect를 사용하기 위해 모든 메시지가 스키마를 포함하도록 저장
- UPSERT 방식을 이용하여 데이터 중복 방지

---

## 실행 방법

1. 리포지토리 복제
   - 적절한 경로에 디렉터리를 생성한 후 리포지토리를 복제한다.
   ```bash
   git clone https://github.com/Kairo0628/crypto_anomaly
   cd crypto_anomaly
   ```

2. Slack 알림 경로 설정
   - `kafka_anomaly_detector/` 디렉터리에 `.env` 파일을 생성하고, Slack 알림을 위한 Webhook URL을 추가한다.
   ```bash
   SLACK_URL=https://hooks.slack.com/services/...
   ```
   - URL이 존재하지 않으면 환경 변수에 아무 값이나 삽입한다. (**에러 메시지만 출력되고 정상 동작**)

3. 컨테이너 실행
   - 프로젝트 루트 폴더(`docker-compose.yml` 파일의 위치)에서 전체 컨테이너를 실행한다.

   - 최초 실행 시
   ```bash
   docker compose up -d --build
   ```

   - 이후 실행 시
   ```bash
   docker compose up -d
   ```

4. Kafka Connect 등록
   - 컨테이너가 정상적으로 실행되었다면 Postgres Sink Connector를 등록한다.
   ```bash
   curl -X POST http://localhost:8083/connectors \
      -H "Content-Type: application/json" \
      --data @kafka_connect/postgres-sink.json
   ```

5. 실행 확인
   - Redpanda Console: http://localhost:8080
      - 메인 페이지에서 브로커 연결 상태 확인 가능
      - 화면 좌측 바의 Topics 탭에서 토픽 생성 및 메시지 저장 여부 확인 가능
   - Adminer: http://localhost:8088
      - DB - PostgreSQL
      - 서버/사용자이름/비밀번호/데이터베이스: postgres 입력
      - 토픽과 동일한 이름의 테이블이 생성되었는지, 데이터가 적재되는지 확인 가능
