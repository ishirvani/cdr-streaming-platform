#!/usr/bin/env bash
set -euo pipefail
[[ $(id -u) != 0 && $(uname -m) == x86_64 ]]
. /etc/os-release
[[ $ID == ubuntu && $VERSION_ID == 24.04 ]]
for c in sudo docker git curl unzip python3 java ss sha256sum; do command -v "$c" >/dev/null; done
python3 -c 'import sys,venv; assert sys.version_info[:2]==(3,12)'
java -version 2>&1 | grep 'version "17\.'
sudo docker info >/dev/null
sudo docker compose version
for c in telecom-kafka cdr-clickhouse cdr-evaluator-clickhouse cdr-grafana; do if sudo docker inspect "$c" >/dev/null 2>&1; then echo "Existing container: $c"; exit 2; fi; done
for v in telecom-kafka-data cdr-evaluator-ch-data cdr-grafana-data; do if sudo docker volume inspect "$v" >/dev/null 2>&1; then echo "Existing volume: $v"; exit 2; fi; done
for p in 9092 8123 18085 3000; do if ss -H -ltn "sport = :$p" | grep -q .; then echo "Occupied port: $p"; exit 2; fi; done
free -h; df -h "$HOME"
