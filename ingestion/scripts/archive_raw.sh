#!/usr/bin/env bash
# Keep an immutable copy of the raw input next to its checksum, so a replay can
# always be reproduced from the archive even if the topic is deleted.
# Exit status: 0 archived/verified, 1 bad arguments or missing input, 2 checksum mismatch.
set -Eeuo pipefail

DATASET="${1:?usage: archive_raw.sh <dev|standard>}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC="${ROOT}/data/${DATASET}"
DEST="${TELECOM_ARCHIVE_DIR:-${ROOT}/archive/raw}/${DATASET}"

log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }

[[ "${DATASET}" == "dev" || "${DATASET}" == "standard" ]] || { log "ERROR: dataset must be dev or standard"; exit 1; }
[[ -d "${SRC}" ]] || { log "ERROR: ${SRC} not found"; exit 1; }

log "verifying ${DATASET} against MANIFEST.json"
python3 -I "${ROOT}/data/verify_integrity.py" "${SRC}" || { log "ERROR: integrity check failed"; exit 2; }

mkdir -p "${DEST}"
for f in cdr.jsonl.gz cell_inventory.csv telemetry_optional.csv.gz quality_fixture.jsonl MANIFEST.json; do
  [[ -f "${SRC}/${f}" ]] || { log "WARN missing ${f}, skipped"; continue; }
  if [[ -f "${DEST}/${f}" ]] && cmp -s "${SRC}/${f}" "${DEST}/${f}"; then
    log "unchanged ${f}"
  else
    cp -p "${SRC}/${f}" "${DEST}/${f}.tmp" && mv "${DEST}/${f}.tmp" "${DEST}/${f}"
    log "archived  ${f}"
  fi
  chmod 0444 "${DEST}/${f}"
done

rm -f "${DEST}/SHA256SUMS"
( cd "${DEST}" && sha256sum ./*.gz ./*.csv ./*.jsonl > SHA256SUMS && chmod 0444 SHA256SUMS )
log "archive at ${DEST} (read-only, SHA256SUMS written)"
log "OK"
