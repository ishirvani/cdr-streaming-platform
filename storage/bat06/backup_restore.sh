#!/bin/bash

set -euo pipefail
umask 077

REF=$(realpath "$1")
SCHEMA=$(realpath "$2")
OUT=$(realpath -m "$3")

IMAGE="clickhouse:26.8.54.12-jammy"

sudo -v

awk '/MemAvailable:/ {
    if ($2 < 4194304) exit 1
}' /proc/meminfo

sudo docker image inspect "$IMAGE" >/dev/null

printf '%s  %s\n' \
    "8fb7030c76537ba629403d595f20f46ff7a14a5eff0d5b21112f89730d7fb08e" \
    "$REF" | sha256sum -c -

mkdir -m 700 "$OUT"
mkdir "$OUT/backup" "$OUT/restore"

cp "$SCHEMA" "$OUT/backup/schema.sql"

CID=""

cleanup() {
    if [ -n "$CID" ]; then
        sudo docker rm -f "$CID" >/dev/null || true
    fi
}

trap cleanup EXIT

CID=$(sudo docker run -d --rm \
    --pull never \
    --network none \
    --cpus=1 \
    --memory=2g \
    --ulimit nofile=262144:262144 \
    -e TZ=UTC \
    "$IMAGE")

ch() {
    sudo docker exec -i "$CID" \
        clickhouse-client "$@"
}

READY=0

for i in $(seq 1 60)
do
    if ch --query "SELECT 1" >/dev/null 2>&1
    then
        READY=1
        break
    fi
    sleep 2
done

test "$READY" -eq 1

sed 's/__DB__/lab_src/g' \
    "$OUT/backup/schema.sql" |
    ch --multiquery

python3 - "$REF" > "$OUT/input.jsonl" <<'PY'
import json
import sys

fields = (
    "cell_id", "region_id",
    "start_window", "end_window",
    "attempts", "completed",
    "dropped", "failed", "is_final"
)

with open(sys.argv[1]) as f:
    for line in f:
        row = json.loads(line)
        result = {k: row[k] for k in fields}
        result["snapshot_version"] = 1
        print(json.dumps(result))
PY

ch --query \
    "INSERT INTO lab_src.cell_kpi FORMAT JSONEachRow" \
    < "$OUT/input.jsonl"

COLS="cell_id,region_id,start_window,end_window,attempts,completed,dropped,failed,is_final,snapshot_version,batch_id,updated_at"

ch --query "
SELECT $COLS FROM lab_src.cell_kpi
ORDER BY cell_id,start_window,snapshot_version
FORMAT JSONEachRow
" > "$OUT/backup/cell_kpi.jsonl"

(
cd "$OUT/backup"

sha256sum schema.sql cell_kpi.jsonl > SHA256SUMS
)

tar -czf "$OUT/clickhouse-backup.tar.gz" \
    -C "$OUT/backup" \
    schema.sql cell_kpi.jsonl SHA256SUMS

tar -xzf "$OUT/clickhouse-backup.tar.gz" \
    -C "$OUT/restore"

(
cd "$OUT/restore"
sha256sum -c SHA256SUMS
)

sed 's/__DB__/lab_dst/g' \
    "$OUT/restore/schema.sql" |
    ch --multiquery

ch --query \
    "INSERT INTO lab_dst.cell_kpi FORMAT JSONEachRow" \
    < "$OUT/restore/cell_kpi.jsonl"

ch --query "
SELECT $COLS FROM lab_dst.cell_kpi
ORDER BY cell_id,start_window,snapshot_version
FORMAT JSONEachRow
" > "$OUT/restored-data.jsonl"

cmp "$OUT/backup/cell_kpi.jsonl" \
    "$OUT/restored-data.jsonl"

echo "PASS: Restored table data identical"

for VIEW in v_cell_kpi_latest v_region_kpi v_alerts
do
    case "$VIEW" in
        v_cell_kpi_latest)
            ORDER="cell_id,start_window"
            EXPECTED=400
            ;;
        v_region_kpi)
            ORDER="region_id,start_window"
            EXPECTED=80
            ;;
        v_alerts)
            ORDER="alert_id"
            EXPECTED=3
            ;;
    esac

    for DB in lab_src lab_dst
    do
        ch --query "
        SELECT * FROM $DB.$VIEW
        ORDER BY $ORDER
        FORMAT JSONEachRow
        " > "$OUT/$DB-$VIEW.jsonl"
    done

    cmp "$OUT/lab_src-$VIEW.jsonl" \
        "$OUT/lab_dst-$VIEW.jsonl"

    COUNT=$(ch --query \
        "SELECT count() FROM lab_dst.$VIEW")

    test "$COUNT" -eq "$EXPECTED"

    echo "PASS: $VIEW rows=$COUNT"
done

test "$(ch --query \
    'SELECT sum(attempts) FROM lab_dst.v_cell_kpi_latest')" \
    -eq 10000

sha256sum "$OUT/clickhouse-backup.tar.gz"

echo "PASS: Backup and Restore"
