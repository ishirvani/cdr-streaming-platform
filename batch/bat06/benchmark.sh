#!/bin/bash

set -euo pipefail
umask 077

RAW=$(realpath "$1")
DEV_SCRIPT=$(realpath "$2")
STD_SCRIPT=$(realpath "$3")
PASSWD_FILE=$(realpath "$4")
OUT=$(realpath -m "$5")
DEV_REF=$(realpath "$6")
STD_REF=$(realpath "$7")

BASE="$(cd "$(dirname "$0")" && pwd)"

IMAGE="apache/spark:3.5.3-scala2.12-java17-python3-ubuntu"

sudo -v

awk '/MemAvailable:/ {
    if ($2 < 6291456) exit 1
}' /proc/meminfo

sudo docker image inspect "$IMAGE" >/dev/null

mkdir -m 700 "$OUT"

cp "$DEV_SCRIPT" "$OUT/dev.py"
cp "$STD_SCRIPT" "$OUT/standard.py"
cp "$BASE/measure.py" "$OUT/measure.py"

(
cd "$OUT"

sha256sum -c <<'EOF'
dcf5a65a98ae03d02d27d5f6196c404196aa2048ea471c6a116aa99f88154b1a  dev.py
08bd6c88a614f5b962e8ab9a23ade01786653c3a0f6601a8f71ce4062ebb572f  standard.py
EOF
)

(
cd "$RAW/dev"

sha256sum -c <<'EOF'
cf028c4161b470942f8aac9c1c6e467ed7ac49f52790188addf39ba581fb9dff  cdr.jsonl.gz
6d7c1acddf382f606207920ce26bb12d4ca2994d00901fd2038854851608eeeb  cell_inventory.csv
31ba6f62e7d8ce5a189aca8c1b938c566d0ffdeb76a873e895d82a5b04813d4a  quality_fixture.jsonl
EOF
)

(
cd "$RAW/standard"

sha256sum -c <<'EOF'
8b5c0537cf9bc776c6b46eff4710d1a4559ef0a5e4597615fe3e68e4208de3ad  cdr.jsonl.gz
b564efde73e502ad1dc9b09e698666879bfc06228493529471e0f336a2a8d5e6  cell_inventory.csv
af9f16d657d1b3889279aadd7fc28eec7a9275dcc55973571c9ac2adb6c6d2f6  quality_fixture.jsonl
EOF
)

python3 - "$OUT" <<'PY'
import sys
import ast
from pathlib import Path

p = Path(sys.argv[1])
s = (p/"standard.py").read_text()

old = '.config("spark.sql.shuffle.partitions", "4")'
new = '.config("spark.sql.shuffle.partitions", "8")'

assert s.count(old) == 1

s = s.replace(old,new)

ast.parse(s)

(p/"standard_p8.py").write_text(s)
PY

run_case() {

    sudo docker run --rm \
        --pull never \
        --cpus=2 \
        --memory=4g \
        --memory-swap=4g \
        --cgroupns=private \
        --network none \
        --hostname bat06-spark \
        --add-host bat06-spark:127.0.0.1 \
        --user "$(id -u):$(id -g)" \
        --workdir /tmp \
        -e HOME=/tmp \
        -e JAVA_TOOL_OPTIONS="-Duser.home=/tmp" \
        -e SPARK_LOCAL_IP=127.0.0.1 \
        -e SPARK_LOCAL_HOSTNAME=localhost \
        -e HADOOP_USER_NAME=bat03 \
        -v "$PASSWD_FILE:/etc/passwd:ro" \
        -v "$RAW/$2:/input:ro" \
        -v "$OUT:/work:rw" \
        --entrypoint python3 \
        "$IMAGE" \
        /work/measure.py "$@"
}

run_case A dev dev.py 4

run_case B standard standard.py 4

run_case C standard standard_p8.py 8

python3 - "$OUT" "$DEV_REF" "$STD_REF" <<'PY'
import json
import sys
from pathlib import Path

out, dev, std = map(Path,sys.argv[1:])

def canonical(path):
    return sorted(
        json.dumps(json.loads(line), sort_keys=True)
        for line in path.read_text().splitlines()
        if line.strip()
    )

results = []

for case,dataset,ref in (
    ("A","dev",dev),
    ("B","standard",std),
    ("C","standard",std)
):
    for name in (
        "cell_kpi.jsonl",
        "region_kpi.jsonl",
        "alerts.jsonl"
    ):
        assert canonical(out/case/dataset/name) == (
            canonical(ref/name)
        )

        print("PASS:",case,name)

    row = json.loads((out/(case+".json")).read_text())

    row["output_equivalence"] = "PASS"

    results.append(row)

a,b,c = results

report = {
    "runs":results,
    "controlled_change":{
        "wall_time_percent":100*(
            c["wall_seconds"]/b["wall_seconds"]-1
        ),
        "throughput_percent":100*(
            c["records_per_second"]/
            b["records_per_second"]-1
        ),
        "peak_memory_percent":100*(
            c["peak_memory_bytes"]/
            b["peak_memory_bytes"]-1
        )
    }
}

(out/"benchmark_report.json").write_text(
    json.dumps(report,indent=2)
)

print(json.dumps(report,indent=2))
PY

echo "PASS: Benchmark"
