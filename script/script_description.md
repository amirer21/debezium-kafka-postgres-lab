도커 올리기 → 준비 대기 → 타깃 테이블 생성 → 커넥터 등록/갱신 → 상태 출력

- docker compose up -d (재시작 없이 그대로 올림)
- DB/Connect 준비 대기
- 타깃 테이블 생성 (존재 시 건너뜀)
- Source/Sink 커넥터 등록/갱신 (존재하면 PUT)
- 상태 출력

---

# 실행 순서(큰 흐름)

1. **사전 준비 확인**

* `need docker`, `need curl`, `need jq`로 필수 도구가 설치됐는지 확인
* 레포 루트의 `docker-compose.yml` 존재 확인

2. **컨테이너 기동**

* `docker compose -f "<레포루트>/docker-compose.yml" up -d`

  * kafka, connect, postgres\_a, postgres\_b, (akhq가 compose에 있으면 그것도) 백그라운드 실행

3. **DB 준비 대기**

* `wait_pg postgres_b source_db`
* `wait_pg postgres_a target_db`

  * 각 컨테이너에 `pg_isready`로 연결 가능해질 때까지(최대 90회, 2초 간격) 대기

4. **타깃 테이블 생성(존재 시 건너뜀)**

* `create_target_table`

  * `postgres_a/target_db`에 접속해 아래 DDL 실행
  * `CREATE SCHEMA IF NOT EXISTS public`
  * `CREATE TABLE IF NOT EXISTS public.customers (...)`
  * **포인트:** Sink가 스키마 없이 JSON을 받는 구성이라 테이블은 자동 생성되지 않으므로, 여기서 미리 만들어 둡니다.

5. **Kafka Connect 준비 대기**

* `wait_connect`

  * `CONNECT_URL/connectors`가 응답할 때까지(최대 90회, 2초 간격) 대기
  * 기본 `CONNECT_URL`은 `http://localhost:8083` (환경변수로 변경 가능)

6. **커넥터 등록/갱신**

* `register_connector connectors/source-connector.json`
* `register_connector connectors/sink-connector.json`

  * POST로 생성 시도
  * \*\*이미 존재(409)\*\*면 PUT으로 **설정 갱신**
  * 성공 코드(201/200) 처리, 실패 시 에러 메시지 출력 후 종료
  * `jq`로 `name`/`config`를 추출해 유효성 검증

7. **상태 출력**

* `show_status`

  * 등록된 커넥터 목록과 각 커넥터의 `/status`를 `jq`로 예쁘게 출력
  * 접속 안내(AKHQ UI, Connect REST URL)도 함께 표시

8. **종료**

* `log "완료 ✅"`

---

# 각 부분 상세

## 헤더 & 안전장치

```bash
set -Eeuo pipefail
```

* **E**: 에러 발생 시 즉시 종료
* **euo**: 선언 안 된 변수 사용 금지, 파이프라인 중간 에러 전파
* 안전하고 재실행 가능한 스크립트를 위한 기본 설정입니다.

## 경로 계산

```bash
SCRIPT_DIR=... ; REPO_ROOT="${SCRIPT_DIR}/.."
COMPOSE_FILE="${REPO_ROOT}/docker-compose.yml"
SRC_JSON="${REPO_ROOT}/connectors/source-connector.json"
SINK_JSON="${REPO_ROOT}/connectors/sink-connector.json"
```

* `script/` 폴더에서 실행해도 **레포 루트(../)** 의 파일들을 정확히 참조합니다.

## 환경 변수

```bash
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
AKHQ_URL="${AKHQ_URL:-http://localhost:8081}"
```

* 기본값은 로컬 포트, 필요 시 실행 시점에 오버라이드:

  * `CONNECT_URL=http://localhost:18083 script/lab_bootstrap.sh`

## 유틸 함수

* `log`, `die`: 표준화된 로그/에러 출력
* `need <cmd>`: 필수 바이너리 존재 여부 체크

## 준비 대기 함수

* `wait_pg <container> <db>`: `pg_isready`로 DB 올라올 때까지 대기
* `wait_connect`: `curl <CONNECT_URL>/connectors`로 Connect REST 준비될 때까지 대기

## 커넥터 등록

```bash
register_connector <json>
```

* JSON에서 `name`/`config` 추출 → POST 시도
* 409(이미 존재)면 PUT으로 설정 갱신(무중단 리프로비저닝 느낌)
* 실패 시 응답 바디를 `/tmp/resp.<name>.json`에 저장해 원인 파악 용이

## 타깃 테이블 생성

```sql
CREATE TABLE IF NOT EXISTS public.customers (
  id INTEGER PRIMARY KEY,
  name TEXT NOT NULL,
  email TEXT UNIQUE,
  updated_at TIMESTAMPTZ NOT NULL
);
```

* **id는 INTEGER**: Source PK를 그대로 받기 위함(SERIAL/IDENTITY 사용 안 함)
* **IF NOT EXISTS**로 **재실행 시에도 안전**

## 상태 출력

* 커넥터 목록/상태를 한 번에 확인
* 사용자에게 AKHQ/REST 접속 URL 안내

---

# 실행/재실행 특성(멱등성)

* `docker compose up -d`: 이미 떠 있으면 변경만 반영, 그대로 유지
* `CREATE IF NOT EXISTS`: 테이블 중복 생성 없음
* 커넥터: 존재하면 **PUT 갱신**, 없으면 **POST 생성**
* 여러 번 돌려도 안전하게 동일한 상태 유지

