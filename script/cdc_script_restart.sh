#!/usr/bin/env bash
# file: script/restart_lab.sh
# 목적: docker compose down → up -d → 커넥터 등록 → 상태 확인
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

COMPOSE_FILE="${REPO_ROOT}/docker-compose.yml"
SRC_JSON="${REPO_ROOT}/connectors/source-connector.json"
SINK_JSON="${REPO_ROOT}/connectors/sink-connector.json"

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"

log(){ printf "\n\033[1;32m[INFO]\033[0m %s\n" "$*"; }
die(){ printf "\n\033[1;31m[ERROR]\033[0m %s\n" "$*"; exit 1; }
need(){ command -v "$1" >/dev/null 2>&1 || die "'$1' 명령이 필요합니다."; }

register_connector(){
  local json="$1"
  [[ -f "$json" ]] || die "커넥터 파일이 없습니다: $json"
  local name="$(jq -r '.name' "$json")"
  log "커넥터 등록: $name"
  curl -fsS -X POST "${CONNECT_URL}/connectors" \
    -H "Content-Type: application/json" \
    --data-binary @"$json" | jq .
}

show_status(){
  log "등록된 커넥터 목록"
  curl -fsS "${CONNECT_URL}/connectors" | jq -r '.[]'
  for n in $(curl -fsS "${CONNECT_URL}/connectors" | jq -r '.[]'); do
    log "상태: $n"
    curl -fsS "${CONNECT_URL}/connectors/$n/status" | jq .
  done
}

# ── 실행 ──
need docker; need curl; need jq
[[ -f "$COMPOSE_FILE" ]] || die "compose 파일이 없습니다: ${COMPOSE_FILE}"

log "docker compose down"
docker compose -f "${COMPOSE_FILE}" down -v --remove-orphans

log "docker compose up -d"
docker compose -f "${COMPOSE_FILE}" up -d

log "Kafka Connect 준비 대기..."
for i in {1..60}; do
  if curl -fsS "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
    log "Kafka Connect OK"
    break
  fi
  sleep 2
done

register_connector "${SRC_JSON}"
register_connector "${SINK_JSON}"

show_status

log "재시작 완료 ✅"
