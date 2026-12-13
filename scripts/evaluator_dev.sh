#!/usr/bin/env bash
# Fresh disposable Ubuntu 24.04 lab only. Never run on the shared CDR server.
set -Eeuo pipefail
umask 077
[[ $# == 2 && "$1" == "--fresh-vm" ]] || { echo "Usage: bash scripts/evaluator_dev.sh --fresh-vm /absolute/path/to/extracted/dev"; exit 2; }
DATA=$(realpath "$2")
cd "$(dirname "$0")/.."
ROOT=$PWD
[[ $(id -u) != 0 ]] || { echo "Run as non-root with sudo"; exit 2; }
for c in python3 java sudo curl git ss; do command -v "$c" >/dev/null; done
sudo -v
sudo docker info >/dev/null
sudo docker compose version
for c in telecom-kafka cdr-clickhouse cdr-evaluator-clickhouse; do
  if sudo docker container inspect "$c" >/dev/null 2>&1; then echo "BLOCKED: existing container $c"; exit 2; fi
done
for v in telecom-kafka-data cdr-evaluator-ch-data; do
  if sudo docker volume inspect "$v" >/dev/null 2>&1; then echo "BLOCKED: existing volume $v"; exit 2; fi
done
for p in 9092 8123 18085; do
  if ss -H -ltn "sport = :$p" | grep -q .; then echo "BLOCKED: occupied port $p"; exit 2; fi
done
[[ ! -e ingestion/data/dev && ! -e ingestion/archive/raw/dev/cdr.jsonl.gz ]] || { echo "BLOCKED: existing DEV dataset or archived CDR; use fresh clone"; exit 2; }
export JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")"
java -version 2>&1 | grep 'version "17\.'
python3 -c 'import sys; assert sys.version_info[:2]==(3,12)'
python3 -I ingestion/data/verify_integrity.py "$DATA"
E=$(mktemp -d "$HOME/cdr-evaluator-XXXXXX")
echo "Evidence: $E"
git rev-parse HEAD > "$E/commit.txt"
exec > >(tee "$E/run.log") 2>&1
mkdir -p ingestion/data/dev ingestion/logs
for f in cdr.jsonl.gz cell_inventory.csv telemetry_optional.csv.gz quality_fixture.jsonl MANIFEST.json; do cp "$DATA/$f" ingestion/data/dev/; done
python3 -m venv ingestion/.venv
ingestion/.venv/bin/pip install -r ingestion/requirements.txt
(cd ingestion && bash scripts/run_ingestion.sh dev 0)
python3 -m venv "$E/spark-venv"
P="$E/spark-venv/bin/python"
"$P" -m pip install -r streaming/requirements.txt
"$P" streaming/scripts/download_kafka_jars.py
export PYTHONPATH="$ROOT"
export PYSPARK_PYTHON="$P" PYSPARK_DRIVER_PYTHON="$P" SPARK_LOCAL_IP=127.0.0.1 TZ=UTC
export JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=4"
export PYSPARK_SUBMIT_ARGS="--driver-memory 5g pyspark-shell"
timeout 900 "$P" -m streaming.src.stream_job --dataset dev --source kafka --bootstrap 127.0.0.1:9092 --starting-offsets earliest --fail-on-data-loss true --finalize-complete --out "$E/stream" --checkpoint "$E/checkpoints"
timeout 480 "$P" batch/bat03/batch_kpi.py ingestion/archive/raw/dev "$E/batch"
python3 -m venv "$E/api-venv"
A="$E/api-venv/bin/python"
"$A" -m pip install -r api/requirements.txt
"$A" -m pip check
PYTHONPATH=api "$A" -m pytest -q api/tests
# New lab-only secrets; no shared /etc credentials, no printed passwords.
python3 - "$E" <<'PY'
import secrets,sys
from pathlib import Path
p=Path(sys.argv[1])
(p/"admin.env").write_text("CLICKHOUSE_USER=cdr_admin\nCLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1\nCLICKHOUSE_PASSWORD="+secrets.token_hex(32)+"\n")
(p/"reader.secret").write_text(secrets.token_hex(32))
PY
sudo docker run -d --name cdr-evaluator-clickhouse --env-file "$E/admin.env" -e TZ=UTC -p 127.0.0.1:8123:8123 --memory 2g --cpus 1 -v cdr-evaluator-ch-data:/var/lib/clickhouse clickhouse:26.8.54.12-jammy
for i in $(seq 1 60); do
  if curl -fsS --max-time 2 http://127.0.0.1:8123/ping >/dev/null 2>&1; then break; fi
  sleep 2
done
curl -fsS --max-time 5 http://127.0.0.1:8123/ping
PYTHONPATH="$ROOT/storage/scripts" python3 - "$E" "$ROOT" <<'PY'
import base64,json,sys,time,urllib.request
from pathlib import Path
from snapshot_adapter import load_snapshot
from snapshot_sink import SnapshotSink
e,root=map(Path,sys.argv[1:])
password=dict(x.split("=",1) for x in (e/"admin.env").read_text().splitlines())["CLICKHOUSE_PASSWORD"]
reader=(e/"reader.secret").read_text()
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
def query(sql):
    token=base64.b64encode(("cdr_admin:"+password).encode()).decode()
    req=urllib.request.Request("http://127.0.0.1:8123/",data=sql.encode(),headers={"Authorization":"Basic "+token})
    with opener.open(req,timeout=60) as r: return r.read().decode()
for i in range(30):
    try:
        query("SELECT 1")
        break
    except Exception:
        if i==29: raise
        time.sleep(2)
for db in ("cdr_dev","cdr_fixture"):
    for sql in (root/"storage/sql/schema.sql").read_text().replace("__DB__",db).split(";"):
        if sql.strip(): query(sql)
rows=load_snapshot(e/"stream/dev/kpi/part-finalized.json")
ref=load_snapshot(e/"batch/dev/cell_kpi.jsonl")
assert rows==ref and len(rows)==400 and sum(r["attempts"] for r in rows)==10000
sink=SnapshotSink(e/"versions.sqlite3",query,allowed_datasets=("dev",))
for _ in range(2):
    sink.publish("dev","streaming","evaluator-dev-1",1,rows)
    assert query("SELECT count(),sum(attempts) FROM cdr_dev.v_cell_kpi_latest").strip()=="400\t10000"
assert query("SELECT count() FROM cdr_fixture.cell_kpi").strip()=="0"
query("CREATE USER cdr_api_definer IDENTIFIED WITH sha256_password BY '"+__import__("secrets").token_hex(32)+"'")
query("CREATE USER cdr_api_reader IDENTIFIED WITH sha256_password BY '"+reader+"'")
d=root/"infra/member04/clickhouse"
for line in (d/"cdr_api_definer-grants.txt").read_text().splitlines():
    if line.startswith("GRANT "): query(line)
for name in ("cell_kpi","region_kpi","alerts"):
    query((d/("v_api_"+name+".sql")).read_text().strip().rstrip(";"))
for line in (d/"cdr_api_reader-grants.txt").read_text().splitlines():
    if line.startswith("GRANT "): query(line)
print("DEV sink publication and logical replay PASS")
PY
export CDR_CH_ENDPOINT=http://127.0.0.1:8123 CDR_CH_PASSWORD_FILE="$E/reader.secret"
"$A" -m uvicorn app.main:app --app-dir api --host 127.0.0.1 --port 18085 >"$E/api.log" 2>&1 &
API_PID=$!
trap 'kill "$API_PID" 2>/dev/null || true' EXIT
for i in $(seq 1 30); do
  if curl -fsS --max-time 3 http://127.0.0.1:18085/api/v2/health >"$E/health.json" 2>/dev/null; then break; fi
  sleep 2
done
python3 - "$E" <<'PY'
import json,sys,math,urllib.request
from pathlib import Path
from datetime import datetime,timezone
e=Path(sys.argv[1])
def get(path):
    with urllib.request.urlopen("http://127.0.0.1:18085/api/v2/"+path,timeout=30) as r: return json.load(r)
def canon(v):
    t=datetime.fromisoformat(v.replace("Z","+00:00"))
    return (t if t.tzinfo else t.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
h=get("health")
assert h["status"]=="ok" and h["is_mock"] is False and h["dataset"]=="dev"
for name,url,keys,n in [
    ("cell_kpi","kpis?level=cell",("cell_id","start_window"),400),
    ("region_kpi","kpis?level=region",("region_id","start_window"),80),
    ("alerts","alerts",("alert_id",),3)]:
    result=get(url)
    assert result["is_mock"] is False and result["dataset"]=="dev" and result["count"]==n
    ref=[json.loads(l) for l in (e/"batch/dev"/(name+".jsonl")).read_text().splitlines() if l.strip()]
    def index(rows):
        out={}
        for r in rows:
            k=tuple(canon(r[f]) if f=="start_window" else r[f] for f in keys)
            assert k not in out
            out[k]=r
        return out
    a,b=index(result["items"]),index(ref)
    assert len(a)==len(b)==n and a.keys()==b.keys()
    for k in a:
        for f,v in a[k].items():
            if f not in b[k]: continue
            w=b[k][f]
            if f in ("start_window","end_window","first_triggered_at","last_window_start"): assert canon(v)==canon(w)
            elif f in ("drop_rate","fail_rate") and v is not None and w is not None: assert math.isclose(v,w,abs_tol=1e-6,rel_tol=1e-8)
            else: assert v==w,(k,f)
    (e/(name+"-api.json")).write_text(json.dumps(result,indent=2))
    print(name,n,"PASS")
print("EVALUATOR_DEV_API: PASS")
PY
echo "Evidence: $E (do not share admin.env or reader.secret)"
echo "API test process stops on exit; Kafka and isolated ClickHouse remain running."
echo "Grafana import and Standard are separate steps; see docs/QUICKSTART_LINUX.md."
