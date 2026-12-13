#!/usr/bin/env bash
set -euo pipefail
W=$(realpath "${1:?workspace required}"); E=$(cat "$W/evidence-path")
cd "$W/repo"
export CDR_CH_ENDPOINT=http://127.0.0.1:8123 CDR_CH_PASSWORD_FILE="$E/reader.secret" CDR_DATASET=dev
exec "$E/api-venv/bin/python" -m uvicorn app.main:app --app-dir api --host 127.0.0.1 --port 18085
