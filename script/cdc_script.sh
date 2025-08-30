#!/usr/bin/env bash
# file: script/lab_bootstrap.sh
# 목적: 레포 루트(../)의 docker-compose로 스택 기동 → Target 테이블 생성 → 커넥터 등록 → 상태 출력
# 사용: chmod +x script/lab_bootstrap.sh && script/lab_bootstrap.sh

set -Eeuo pipefail

# ── 경로 계산 (script/ 기준으로 레포 루트 찾기) ────────────────────────────────
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

COMPOSE_FILE="${REPO_ROOT}/docker-compose.yml"
SRC_JSON="${REPO_ROOT}/connectors/source-connector.json"
SINK_JSON="${REPO_ROOT}/connectors/sink-connector.json"

PG_A_CTN="postgres_a"
PG_B_CTN="postgres_b"
PG_A_DB="target_db"
PG_B_DB="source_db"

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"   # Kafka Connect REST
AKHQ_URL="${AKHQ_URL:-http://localhost:8081}"         # AKHQ UI

# ── 유틸 ───────────────────────────────────────────────────────────────────────
log(){ printf "\n\033[1;32m[INFO]\033[0m %s\n" "$*"; }
die(){ printf "\n\033[1;31m[ERROR]\033[0m %s\n" "$*"; exit 1; }
need(){ command -v "$1" >/dev/null 2>&1 || die "'$1' 명령이 필요합니다. 설치 후 다시 시도하세요."; }

wait_pg(){
  local ctn="$1" db="$2"
  log "PostgreSQL 준비 대기: $ctn ($db)"
  for i in {1..90}; do
    if docker exec "$ctn" pg_isready -U postgres -d "$db" >/dev/null 2>&1; then
      log "$ctn 준비 완료"
      return 0
    fi
    sleep 2
  done
  die "$ctn 가 기한 내에 준비되지 않았습니다."
}

wait_connect(){
  log "Kafka Connect 준비 대기: ${CONNECT_URL}"
  for i in {1..90}; do
    if curl -fsS "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
      log "Kafka Connect 준비 완료"
      return 0
    fi
    sleep 2
  done
  die "Kafka Connect가 기한 내에 열리지 않았습니다."
}

register_connector(){
  local json="$1"
  [[ -f "$json" ]] || die "커넥터 파일이 없습니다: $json"
  local name cfg code
  name="$(jq -r '.name' "$json")"
  cfg="$(jq -c '.config' "$json")"
  [[ -n "$name" && "$name" != "null" ]] || die "커넥터 JSON에 name이 없습니다: $json"

  log "커넥터 등록 시도: $name"
  code="$(curl -sS -o /tmp/resp.$name.json -w '%{http_code}' \
           -X POST "${CONNECT_URL}/connectors" \
           -H 'Content-Type: application/json' \
           --data-binary @"$json" || true)"

  case "$code" in
    201|200) log "생성 완료: $name" ;;
    409)
      log "이미 존재 → 설정 갱신(PUT): $name"
      curl -fsS -X PUT "${CONNECT_URL}/connectors/${name}/config" \
        -H 'Content-Type: application/json' -d "$cfg" >/dev/null
      ;;
    *)
      log "POST 실패(${code}): $(cat /tmp/resp.$name.json 2>/dev/null || true)"
      die "커넥터 생성 실패: $name"
      ;;
  esac
}

create_target_table(){
  log "Target DB 테이블 생성(존재 시 건너뜀): public.customers @ ${PG_A_CTN}/${PG_A_DB}"
  docker exec -i "${PG_A_CTN}" psql -U postgres -d "${PG_A_DB}" <<'SQL'
CREATE SCHEMA IF NOT EXISTS public;
CREATE TABLE IF NOT EXISTS public.customers (
  id         INTEGER PRIMARY KEY,   -- Source PK를 그대로 받습니다 (SERIAL/IDENTITY 사용 X)
  name       TEXT NOT NULL,
  email      TEXT UNIQUE,
  updated_at TIMESTAMPTZ NOT NULL
);
SQL
}

show_status(){
  log "등록된 커넥터 목록:"
  curl -fsS "${CONNECT_URL}/connectors" | jq -r '.[]' || true
  echo
  for n in $(curl -fsS "${CONNECT_URL}/connectors" | jq -r '.[]'); do
    log "상태: $n"
    curl -fsS "${CONNECT_URL}/connectors/$n/status" | jq || true
  done
  log "접속 안내:"
  echo "  AKHQ UI      : ${AKHQ_URL}  (토픽/브로커/메시지/커넥터 확인)"
  echo "  Connect REST : ${CONNECT_URL}/connectors"
}

# ── 실행 ──────────────────────────────────────────────────────────────────────
need docker
need curl
need jq
[[ -f "$COMPOSE_FILE" ]] || die "compose 파일이 없습니다: ${COMPOSE_FILE}"

log "컨테이너 기동: docker compose -f '${COMPOSE_FILE}' up -d"
docker compose -f "${COMPOSE_FILE}" up -d

wait_pg "${PG_B_CTN}" "${PG_B_DB}"
wait_pg "${PG_A_CTN}" "${PG_A_DB}"
create_target_table

wait_connect
register_connector "${SRC_JSON}"
register_connector "${SINK_JSON}"

show_status

log "완료 ✅"
