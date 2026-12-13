#!/usr/bin/env bash
set -euo pipefail
[[ ${1:-} == --confirm-lab ]] || { echo 'Use --confirm-lab only on dedicated evaluator VM'; exit 2; }
for c in cdr-grafana cdr-evaluator-clickhouse telecom-kafka; do if sudo docker container inspect "$c" >/dev/null 2>&1; then sudo docker stop "$c"; fi; done
