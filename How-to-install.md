
# Debezium + Kafka + PostgreSQL(A/B) 동기화 랩 문서

## 1) 구축 목적

* **소스 DB(PostgreSQL B)** 의 특정 테이블 변경 사항(INSERT/UPDATE/DELETE)을
* **실시간 CDC(Change Data Capture)** 로 **Kafka** 토픽에 적재하고
* **Sink 커넥터(JDBC)** 로 **타깃 DB(PostgreSQL A)** 의 동일 테이블에 **Upsert/삭제 반영**합니다.
  → 초기 스냅샷(기존 데이터) + 이후 트랜잭션 로그를 통해 **계속 동기화**되는 파이프라인을 재현합니다.

## 2) 개발 기술·구성요소

* **Kafka (KRaft 단일 브로커)** : 이벤트 스트리밍 중추

  * 이미지: `bitnami/kafka:3.7`
* **Debezium Kafka Connect** : CDC Source + JDBC Sink 플러그인 구동

  * 이미지: `quay.io/debezium/connect:2.6`
  * Postgres Source 커넥터 + Debezium JDBC Sink 커넥터 사용
* **PostgreSQL B (source\_db)** : 변경을 감지할 **소스 DB**

  * 이미지: `postgres:15` / 포트 로컬 `55433 -> 5432`
  * `wal_level=logical` 등 CDC 필수 파라미터 설정
* **PostgreSQL A (target\_db)** : 변경을 반영할 **타깃 DB**

  * 이미지: `postgres:15` / 포트 로컬 `5434 -> 5432`
* **AKHQ** : Kafka/Connect UI

  * 이미지: `tchiotludo/akhq` / 로컬 `8081 -> 8080`

## 3) 전체 아키텍처

```
[PostgreSQL B (source_db)]
    ▲  INSERT/UPDATE/DELETE
    │  (WAL/논리 디코딩)
    │
[Debezium Postgres Source Connector]
    │  CDC 이벤트
    ▼
            Kafka (topic: pgb.public.customers)
    ▲                   │
    │                   ▼
[Debezium JDBC Sink Connector]  --->  [PostgreSQL A (target_db)]
        upsert/delete 적용
```

### 시퀀스(데이터 흐름)

```mermaid
sequenceDiagram
    participant B as Postgres B (source_db)
    participant SRC as Debezium Source
    participant K as Kafka
    participant SINK as JDBC Sink
    participant A as Postgres A (target_db)

    B->>SRC: WAL(Logical) 변경 캡처
    SRC->>K: 토픽 pgb.public.customers 로 이벤트 게시
    K-->>SINK: 이벤트 폴링
    SINK->>A: INSERT/UPDATE(UPSERT), DELETE 반영
```

## 4) 저장소 구조

```
/debezium-kafka-postgres-lab
├── README.md
├── connectors
│   ├── source-connector.json
│   └── sink-connector.json
├── docker-compose.yml
├── init_source.sql            # (루트에 복제본 존재)
└── sql
    └── init_source.sql        # 실제 컨테이너에 마운트되는 초기 스크립트
```

> **중요**: `docker-compose.yml` 에서 `./sql/init_source.sql` 을 **파일**로 마운트하고 있습니다.
> 디렉터리를 잘못 마운트하면 `psql: ... could not read from input file: Is a directory` 오류가 납니다.

## 5) 주요 컨테이너 및 포트

| 서비스        | 컨테이너         | 로컬 포트           | 비고                 |
| ---------- | ------------ | --------------- | ------------------ |
| Kafka      | `kafka`      | `9092`          | KRaft 단일 브로커       |
| Connect    | `connect`    | `8083`          | Kafka Connect REST |
| Postgres B | `postgres_b` | `55433 -> 5432` | 소스 DB              |
| Postgres A | `postgres_a` | `5434 -> 5432`  | 타깃 DB              |
| AKHQ       | `akhq`       | `8081 -> 8080`  | Kafka/Connect UI   |

## 6) 초기 스키마 & 샘플 데이터 (소스 DB)

`sql/init_source.sql`:

```sql
CREATE SCHEMA IF NOT EXISTS public;

CREATE TABLE IF NOT EXISTS public.customers (
  id           SERIAL PRIMARY KEY,
  name         TEXT NOT NULL,
  email        TEXT UNIQUE,
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO public.customers (name, email) VALUES
('Alice', 'alice@example.com'),
('Bob',   'bob@example.com');
```

## 7) 커넥터 설정 요약

### (1) Source: `connectors/source-connector.json`

* **topic.prefix**: `pgb` → 토픽명 `pgb.public.customers`
* **table.include.list**: `public.customers` 만 CDC
* **snapshot.mode**: `initial` → 최초 전체 스냅샷 + 이후 변경 스트림
* **SMT ExtractNewRecordState (unwrap)** 적용

  * `delete.handling.mode=rewrite` → 삭제 시 `op=delete` 레코드로 전달(톰스톤 대신 실제 delete 이벤트로 처리)
  * 키 값은 Postgres PK가 유지되며, Sink의 `primary.key.mode=record_key` 와 호환

요지:

```json
{
  "topic.prefix": "pgb",
  "table.include.list": "public.customers",
  "snapshot.mode": "initial",
  "transforms": "unwrap",
  "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
  "transforms.unwrap.delete.handling.mode": "rewrite"
}
```

### (2) Sink: `connectors/sink-connector.json`

* **topics**: `pgb.public.customers`
* **connection.url**: `jdbc:postgresql://postgres_a:5432/target_db`
* **insert.mode**: `upsert` + **primary.key.mode**: `record_key`
* **schema.evolution**: `basic` → 대상 테이블 자동 생성/컬럼 추가(기본 수준)
* **delete.enabled**: `true` → 삭제 이벤트 반영
* **table.name.format**: `public.customers` (타깃 테이블)

요지:

```json
{
  "topics": "pgb.public.customers",
  "insert.mode": "upsert",
  "primary.key.mode": "record_key",
  "delete.enabled": "true",
  "schema.evolution": "basic",
  "table.name.format": "public.customers"
}
```

## 8) 설치 & 실행 순서

### 0) 사전 준비

* Docker / Docker Compose 설치

### 1) 컨테이너 기동

```bash
# 루트에서
docker compose up -d
```

**정상 확인**

```bash
docker compose ps
# AKHQ: http://localhost:8081
# Connect REST: http://localhost:8083/connectors
```

### 2) Source 커넥터 등록

```bash
cd connectors

# 등록
curl -i -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  --data-binary @source-connector.json

# 확인
curl -s http://localhost:8083/connectors | jq
# 예) ["src-postgres-b"]
```

### 3) Sink 커넥터 등록

```bash
curl -i -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  --data-binary @sink-connector.json

# 확인
curl -s http://localhost:8083/connectors | jq
# 예) ["src-postgres-b","sink-jdbc-a"]
```

> **주의**: `-d @file.json` 대신 `--data-binary @file.json` 을 쓰면 줄바꿈/문자 그대로 전달되어 안전합니다.
> 파일 경로 오타 시 `createRequest is null` 같은 500 에러가 납니다.

### 4) 토픽/커넥터 UI로 확인 (선택)

* **AKHQ** 접속: `http://localhost:8081`

  * Topics → `pgb.public.customers` 확인
  * Connect → `connect` → 등록된 커넥터 상태 확인

### 5) 동기화 검증 시나리오

**(a) 소스 DB 접속 (Postgres B)**

```bash
psql -h 127.0.0.1 -p 55433 -U postgres -d source_db
# 비번: postgres
```

**(b) 타깃 DB 접속 (Postgres A)**

```bash
psql -h 127.0.0.1 -p 5434 -U postgres -d target_db
# 비번: postgres
```

**(c) 테스트 쿼리 (소스 B에서 실행)**

```sql
-- INSERT
INSERT INTO public.customers (name, email) VALUES ('Carol','carol@example.com');

-- UPDATE
UPDATE public.customers SET name='Alice Kim', updated_at=now()
WHERE email='alice@example.com';

-- DELETE
DELETE FROM public.customers WHERE email='bob@example.com';
```

**(d) 타깃 A에서 동기화 확인**

```sql
SELECT * FROM public.customers ORDER BY id;
```

> 기대 결과: INSERT/UPDATE/DELETE가 **짧은 지연** 후 타깃에도 반영됩니다.
> (단일 브로커/로컬 환경 특성상 수 초 지연은 정상 범위)

## 9) 트러블슈팅 체크리스트

* **초기 스크립트 오류**

  * 증상: `psql: ... could not read from input file: Is a directory`
  * 원인: `/docker-entrypoint-initdb.d` 에 **디렉터리**를 잘못 마운트
  * 조치: `./sql/init_source.sql:/docker-entrypoint-initdb.d/01_init_source.sql:ro` **파일**로 마운트했는지 확인

* **토픽이 생성되지 않음**

  * 소스 커넥터 등록 후에도 `pgb.public.customers` 가 없으면

    * `table.include.list` 얼라인(스키마/테이블명) 확인
    * Postgres B 파라미터: `wal_level=logical` 등 compose 의 `command` 재확인
    * Connect 로그에서 `publication` 생성 여부 확인

* **Sink 미동작(Upsert 실패)**

  * `primary.key.mode=record_key` → 키가 오지 않으면 upsert 불가
  * Postgres PK가 존재하는지, Source `unwrap` 적용으로 **키가 보존**되는지 확인
  * 대상 테이블 자동 생성이 안 되면 `schema.evolution=basic` 여부와 A의 권한 확인

* **커넥터 POST 500 에러**

  * 거의 대부분 “파일 경로/형식” 문제
  * `--data-binary @sink-connector.json` 사용, JSON 유효성 검사

* **관찰/디버깅 팁**

  ```bash
  # 커넥터 상세 설정/상태
  curl -s http://localhost:8083/connectors/src-postgres-b | jq
  curl -s http://localhost:8083/connectors/sink-jdbc-a | jq

  # 커넥트 로그
  docker logs -f connect
  ```

## 10) 운영/학습 포인트

* **초기 스냅샷** 후에는 **변경분만** 스트리밍되어 비용 효율적
* Kafka를 경유하므로 **재처리/다중 소비자**(다른 Sink, 실시간 분석 등) 확장이 쉬움
* 단일 브로커(KRaft) 실습 환경 → 운영은 **다중 브로커/리플리케이션** 권장

## 11) 종료/정리

```bash
# 종료
docker compose down

# 볼륨/데이터까지 제거(주의)
docker compose down -v
```
