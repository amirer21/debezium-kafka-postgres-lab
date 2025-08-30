# Debezium + Kafka + PostgreSQL(A/B) CDC Lab

PostgreSQL **B**(소스 DB)의 테이블 변경(INSERT/UPDATE/DELETE)을 **Debezium(Postgres Source)** 으로 캡처 → **Kafka** 토픽으로 발행 → **Debezium JDBC Sink** 로 **PostgreSQL A**(타깃 DB)에 **Upsert/삭제 반영**하는 엔드투엔드 환경입니다.

---

## 🎯 구축 목적

* **CDC(Change Data Capture)** 파이프라인의 전체 흐름을 로컬에 구축합니다.
* **초기 스냅샷 + 변경 스트림**을 통해 소스 DB의 특정 테이블을 타깃 DB에 **지속 동기화**합니다.
* Kafka를 경유하여 **재처리/확장(다중 소비자)** 가능성을 체감합니다.

---

## 🧱 사용 기술

* **Kafka (KRaft 단일 브로커)**: `bitnami/kafka:3.7`
* **Kafka Connect (Debezium 2.6)**: `quay.io/debezium/connect:2.6`

  * Debezium **Postgres Source** 커넥터
  * Debezium **JDBC Sink** 커넥터
* **PostgreSQL B (source\_db)**: `postgres:15` (CDC 원본, `wal_level=logical`)
* **PostgreSQL A (target\_db)**: `postgres:15` (CDC 적용 대상)
* **AKHQ**: `tchiotludo/akhq` (Kafka/Connect UI)

---

## 🗺️ 아키텍처

```
PostgreSQL B (source_db)
   └─(WAL/논리 디코딩)→ Debezium Postgres Source → Kafka topic: pgb.public.customers
                                                           └→ Debezium JDBC Sink → PostgreSQL A (target_db)
```

```mermaid
sequenceDiagram
    participant B as Postgres B (source_db)
    participant SRC as Debezium Source
    participant K as Kafka
    participant SINK as JDBC Sink
    participant A as Postgres A (target_db)

    B->>SRC: WAL(Logical) 변경 캡처
    SRC->>K: 이벤트 게시 (pgb.public.customers)
    K-->>SINK: 이벤트 소비
    SINK->>A: UPSERT/DELETE 반영
```

---

## 📂 디렉터리 구조

```
debezium-kafka-postgres-lab
├── README.md
├── connectors
│   ├── sink-connector.json
│   └── source-connector.json
├── docker-compose.yml
├── init_source.sql
└── sql
    └── init_source.sql   # ← compose에서 이 파일을 컨테이너로 마운트
```

> **중요**: `docker-compose.yml` 은 `./sql/init_source.sql` **파일**을
> `/docker-entrypoint-initdb.d/01_init_source.sql` 로 마운트합니다.
> 디렉터리를 마운트하면 `psql: ... Is a directory` 오류가 발생합니다.

---

## 🔌 포트 및 엔드포인트

| 서비스        | 컨테이너         | 호스트 포트 → 컨테이너  | 비고                      |
| ---------- | ------------ | -------------- | ----------------------- |
| Kafka      | `kafka`      | `9092 → 9092`  | KRaft 단일 브로커            |
| Connect    | `connect`    | `8083 → 8083`  | REST API(`/connectors`) |
| Postgres B | `postgres_b` | `55433 → 5432` | source\_db              |
| Postgres A | `postgres_a` | `5434 → 5432`  | target\_db              |
| AKHQ       | `akhq`       | `8081 → 8080`  | Kafka/Connect UI        |

* AKHQ: [http://localhost:8081](http://localhost:8081)
* Connect REST: [http://localhost:8083/connectors](http://localhost:8083/connectors)

---

## ✅ 사전 준비

* Docker, Docker Compose 설치
* 사용 포트(9092, 8083, 8081, 55433, 5434) 충돌 없음

---

## 🚀 빠른 시작

### 1) 컨테이너 기동

```bash
docker compose up -d
docker compose ps
```

### 2) Source 커넥터 등록

```bash
cd connectors

curl -i -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  --data-binary @source-connector.json
```

**주요 설정(요약)**

```json
{
  "name": "src-postgres-b",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "topic.prefix": "pgb",
    "database.hostname": "postgres_b",
    "database.port": "5432",
    "database.user": "postgres",
    "database.password": "postgres",
    "database.dbname": "source_db",

    "slot.name": "debezium_slot",
    "publication.autocreate.mode": "filtered",

    "schema.include.list": "public",
    "table.include.list": "public.customers",

    "snapshot.mode": "initial",
    "plugin.name": "pgoutput",

    "tombstones.on.delete": "false",
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "transforms.unwrap.delete.handling.mode": "rewrite"
  }
}
```

### 3) Sink 커넥터 등록

```bash
curl -i -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  --data-binary @sink-connector.json
```

**주요 설정(요약)**

```json
{
  "name": "sink-jdbc-a",
  "config": {
    "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
    "tasks.max": "1",

    "topics": "pgb.public.customers",

    "connection.url": "jdbc:postgresql://postgres_a:5432/target_db",
    "connection.username": "postgres",
    "connection.password": "postgres",

    "insert.mode": "upsert",
    "primary.key.mode": "record_key",
    "schema.evolution": "basic",
    "delete.enabled": "true",

    "table.name.format": "public.customers",

    "batch.size": "1000",
    "max.retries": "10",
    "retries.defer.timeout": "60000"
  }
}
```

### 4) 커넥터/토픽 확인

```bash
curl -s http://localhost:8083/connectors | jq
# 예) ["src-postgres-b","sink-jdbc-a"]
```

* AKHQ 접속 → Topics: `pgb.public.customers` 확인
* AKHQ 접속 → Connect → `connect` 클러스터 → 커넥터 상태 확인

---

## 🗃️ 초기 스키마 & 샘플 데이터 (소스 DB)

`sql/init_source.sql`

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

---

## 🔎 동기화 검증

### 1) 접속

```bash
# 소스 B
psql -h 127.0.0.1 -p 55433 -U postgres -d source_db
# 비번: postgres

# 타깃 A
psql -h 127.0.0.1 -p 5434 -U postgres -d target_db
# 비번: postgres
```

### 2) 변경 테스트 (소스 B에서 실행)

```sql
-- INSERT
INSERT INTO public.customers (name, email) VALUES ('Carol','carol@example.com');

-- UPDATE
UPDATE public.customers SET name='Alice Kim', updated_at=now()
WHERE email='alice@example.com';

-- DELETE
DELETE FROM public.customers WHERE email='bob@example.com';
```

### 3) 결과 확인 (타깃 A에서 실행)

```sql
SELECT * FROM public.customers ORDER BY id;
```

> 수 초 내로 INSERT/UPDATE/DELETE가 반영되어야 합니다(로컬 단일 브로커 기준).

---

## 🧰 트러블슈팅

* **초기 스크립트 오류**

  * 증상: `psql: ... could not read from input file: Is a directory`
  * 원인: `/docker-entrypoint-initdb.d` 에 디렉터리를 마운트함
  * 해결: `./sql/init_source.sql:/docker-entrypoint-initdb.d/01_init_source.sql:ro` **파일** 마운트 확인

* **토픽 미생성/데이터 미유입**

  * `table.include.list` 정확도(스키마/테이블명)
  * Postgres B 파라미터: `wal_level=logical`, `max_wal_senders`, `max_replication_slots`
  * Connect 로그에서 publication 생성/에러 확인: `docker logs -f connect`

* **Sink Upsert 실패**

  * `primary.key.mode=record_key` 요구 → 소스 PK 키 전달 여부 확인
  * `schema.evolution=basic` 로 대상 테이블 생성/진화 가능한지 확인

* **커넥터 등록 500 에러**

  * 대개 파일 경로/전송 방식 문제 → `--data-binary @file.json` 사용, JSON 유효성 검사

**유용한 명령**

```bash
# 커넥터 상세
curl -s http://localhost:8083/connectors/src-postgres-b | jq
curl -s http://localhost:8083/connectors/sink-jdbc-a | jq

# Connect 로그 팔로우
docker logs -f connect
```

---

## 🧹 종료/정리

```bash
# 컨테이너만 종료
docker compose down

# 볼륨/데이터까지 삭제(주의)
docker compose down -v
```

---

## 🏭 운영 전환 팁

* KRaft 단일 브로커는 **개발용**입니다. 운영은 **다중 브로커 + 적절한 리플리케이션 팩터** 구성 권장.
* Connect 워커 **다중화** 및 커넥터 **오프셋/상태 토픽** 내구성 확보.
* 보안(네트워크/자격증명), 모니터링, 백업/재처리 전략(Kafka 보존기간, Dead Letter 등) 설계.
