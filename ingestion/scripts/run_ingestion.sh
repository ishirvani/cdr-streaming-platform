#!/usr/bin/env bash     
# End-to-end Stage 1: broker up -> topics -> integrity + archive -> publish -> verify.
# Usage: scripts/run_ingestion.sh <dev|standard> [rate_msgs_per_sec]
# Exit status: 0 success, 1 usage/broker, 2 integrity, 3 publish, 4 verification failed.
set -Eeuo pipefail

DATASET="${1:?usage: run_ingestion.sh <dev|standard> [rate]}"
RATE="${2:-0}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="${ROOT}/.venv/bin/python"
cd "${ROOT}"

log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
trap 'log "FAILED at line ${LINENO} (exit $?)"' ERR

[[ "${DATASET}" == "dev" || "${DATASET}" == "standard" ]] || { log "dataset must be dev or standard"; exit 1; }
[[ -x "${PY}" ]] || { log "missing venv: python3 -m venv .venv && .venv/bin/pip install -r requirements.txt"; exit 1; }

log "starting broker"
sudo docker compose up -d kafka >/dev/null
for _ in $(seq 1 36); do
  [[ "$(sudo docker inspect -f '{{.State.Health.Status}}' telecom-kafka)" == "healthy" ]] && break
  sleep 5
done
[[ "$(sudo docker inspect -f '{{.State.Health.Status}}' telecom-kafka)" == "healthy" ]] || { log "broker not healthy"; exit 1; }

scripts/create_topics.sh || exit 1
scripts/archive_raw.sh "${DATASET}" || exit 2

# Reference data first, so a downstream join never sees a CDR for an unknown cell.
for src in inventory cdr telemetry fixture; do
  log "publishing ${DATASET}/${src} (rate=${RATE})"
  "${PY}" ingestion/producer.py --dataset "${DATASET}" --source "${src}" --rate "${RATE}" || exit 3
done

log "verifying topics against MANIFEST.json"
"${PY}" ingestion/verify_topics.py --dataset "${DATASET}" > "logs/verify_${DATASET}.json" || {
  log "verification FAILED, see logs/verify_${DATASET}.json"; exit 4; }
log "OK: report in logs/verify_${DATASET}.json, run history in logs/producer_runs.jsonl"
