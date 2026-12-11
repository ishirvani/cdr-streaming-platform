#!/usr/bin/env bash
set -Eeuo pipefail

AUDIT="$HOME/cdr-audit-member02"
RUN=$(cat "$AUDIT/latest-run90.txt")
PY="$AUDIT/.venv/bin/python"

export JAVA_HOME="$AUDIT/java/usr/lib/jvm/java-17-openjdk-amd64"
export PATH="$JAVA_HOME/bin:$PATH"

export SPARK_LOCAL_IP=127.0.0.1
export SPARK_LOCAL_DIR="$AUDIT/spark-tmp"
export PYSPARK_PYTHON="$PY"
export PYSPARK_DRIVER_PYTHON="$PY"
export JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=2"

export PYSPARK_SUBMIT_ARGS="--driver-memory 2g \
--conf spark.ui.enabled=false \
--conf spark.driver.host=127.0.0.1 \
--conf spark.driver.bindAddress=127.0.0.1 \
pyspark-shell"

cd "$AUDIT/source"
export PYTHONPATH="$PWD"

KPI="$RUN/out/dev/kpi/part-finalized.json"
ALERT="$RUN/out/dev/alerts/part-finalized.json"

test -f "$KPI"
test -f "$ALERT"
test -d "$RUN/checkpoints/dev-kafka/kpi"

test "$(git rev-parse HEAD)" = \
  "99c17b30168920d03169a6488e3ce0a991564d28"

echo "===== SAVE BASELINE ====="

BASE=$(mktemp -d "$RUN/restart-baseline-XXXXXX")

cp "$KPI" "$BASE/kpi.json"
cp "$ALERT" "$BASE/alerts.json"

sha256sum "$KPI" "$ALERT"

echo "===== RESTART SAME CHECKPOINT ====="

timeout 600 "$PY" \
  -m streaming.src.stream_job \
  --source kafka \
  --dataset dev \
  --bootstrap 127.0.0.1:19094 \
  --starting-offsets earliest \
  --out "$RUN/out" \
  --checkpoint "$RUN/checkpoints" \
  --fail-on-data-loss true \
  --finalize-complete

echo "===== COMPARE LOGICAL CONTENT ====="

"$PY" - "$BASE" "$KPI" "$ALERT" <<'PY'
import json
import sys
from pathlib import Path

base = Path(sys.argv[1])

def read(path, key):
    rows = [
        json.loads(line)
        for line in Path(path).read_text().splitlines()
        if line.strip()
    ]

    result = {}

    for row in rows:
        k = tuple(row[x] for x in key)

        if k in result:
            raise RuntimeError("Duplicate key: " + str(k))

        row.pop("updated_at", None)
        result[k] = row

    return result

before_kpi = read(
    base / "kpi.json",
    ["cell_id", "start_window"]
)

after_kpi = read(
    sys.argv[2],
    ["cell_id", "start_window"]
)

before_alert = read(
    base / "alerts.json",
    ["alert_id"]
)

after_alert = read(
    sys.argv[3],
    ["alert_id"]
)

assert len(after_kpi) == 400
assert len(after_alert) == 3

assert before_kpi == after_kpi, "KPI changed"
assert before_alert == after_alert, "Alerts changed"

attempts = sum(
    r["attempts"] for r in after_kpi.values()
)

assert attempts == 10000

print("KPI_ROWS:", len(after_kpi))
print("ALERT_ROWS:", len(after_alert))
print("TOTAL_ATTEMPTS:", attempts)
print("KPI_CONTENT_UNCHANGED: True")
print("ALERT_CONTENT_UNCHANGED: True")
print("ALERT_IDS_STABLE: True")
print("NO_DOUBLE_COUNT: True")
print("MEMBER02 RESTART: PASS")

report = {
    "kpi_rows": len(after_kpi),
    "alert_rows": len(after_alert),
    "total_attempts": attempts,
    "kpi_unchanged": True,
    "alerts_unchanged": True,
    "no_double_count": True
}

(base.parent / "restart-verification.json").write_text(
    json.dumps(report, indent=2)
)
PY
