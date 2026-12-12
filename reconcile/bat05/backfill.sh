#!/bin/bash

set -euo pipefail

BASE="$(cd "$(dirname "$0")" && pwd)"

python3 "$BASE/reconcile_backfill.py" repair "$@"
