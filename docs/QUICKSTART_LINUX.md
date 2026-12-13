# Clean Linux lab — evaluator quickstart

Status: reviewed instructions, not yet tested on a fresh VM. Use a disposable Ubuntu 24.04 x86-64 VM, not the shared project server. Suggested 4 vCPU, 16 GiB RAM, 40 GiB free disk. Internet access for Git, pip, Maven and container images; repository read access and supplied synthetic dataset ZIP required. Docker Engine and Compose v2 must already be installed.

## Automated DEV evaluator (fresh VM only)

After installing the prerequisites in section 1 and extracting the dataset outside the clone, run from a fresh clone:

```bash
bash scripts/evaluator_dev.sh --fresh-vm /absolute/path/to/extracted/dev
```

This new candidate installer provisions Kafka, finite Spark DEV, independent Batch, isolated ClickHouse with generated credentials, snapshot publication/replay and real API comparison. It refuses existing named containers/volumes and occupied ports. It stops its own API test process on exit, leaves lab containers running, and never deletes volumes. Do not share the generated secret files. Grafana import, Standard and Kubernetes are separate steps. Fresh-VM execution has not yet been verified; the script is not a certified installer.

## 1. Clone and prepare

```bash
git clone https://github.com/ishirvani/cdr-streaming-platform.git
cd cdr-streaming-platform
git rev-parse HEAD
sudo apt-get update
sudo apt-get install -y python3-venv openjdk-17-jdk-headless curl unzip
export JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")"
java -version  # must be 17; select Java 17 if another version is active
docker compose version
```

Extract the supplied archive outside Git. Copy its dev/ and standard/ directories into ingestion/data/ (do not overwrite tracked generator or integrity checker). Never merge the datasets. Check both:

```bash
python3 -I ingestion/data/verify_integrity.py ingestion/data/dev
python3 -I ingestion/data/verify_integrity.py ingestion/data/standard
```

## 2. Kafka and DEV ingestion

On the disposable VM only, confirm there is no existing telecom-kafka container or shared data. Run from repository root:

```bash
python3 -m venv ingestion/.venv
ingestion/.venv/bin/pip install -r ingestion/requirements.txt
(cd ingestion && mkdir -p logs && bash scripts/run_ingestion.sh dev 0)
```

Inspect ingestion/logs/verify_dev.json. Expected 10,000 primary CDR records. See [Ingestion](../ingestion/README.md) for topic and recovery semantics. Do not delete volumes or checkpoints.

## 3. Spark finite DEV and independent Batch

```bash
python3 -m venv .venv-stream
source .venv-stream/bin/activate
pip install -r streaming/requirements.txt
python streaming/scripts/download_kafka_jars.py
export PYTHONPATH="$PWD"
export PYSPARK_PYTHON="$PWD/.venv-stream/bin/python"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
export SPARK_LOCAL_IP=127.0.0.1
export TZ=UTC
export JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=4"
export PYSPARK_SUBMIT_ARGS="--driver-memory 5g pyspark-shell"
E="$(mktemp -d "$HOME/cdr-evaluator-XXXXXX")"
echo "$E"
python -m streaming.src.stream_job --dataset dev --source kafka --bootstrap 127.0.0.1:9092 --starting-offsets earliest --fail-on-data-loss true --finalize-complete --out "$E/stream" --checkpoint "$E/checkpoints"
python batch/bat03/batch_kpi.py ingestion/archive/raw/dev "$E/batch"
wc -l "$E/stream/dev/kpi/part-finalized.json" "$E/stream/dev/alerts/part-finalized.json"
cat "$E/batch/dev/summary.json"
```

Expected 400 cell KPI, 80 regional KPI (Batch), 3 alerts, 10,000 attempts. Fixture: 5 raw, 3 rejected, 1 duplicate, 1 valid. Counts alone are not reconciliation. See [BAT-05](../reconcile/README.md) and [recorded independent audit](audit/FINAL_STANDARD_20261213.md). Repeat the identical Spark command with the same output/checkpoint for a drained restart; compare logical results before/after. Do not use finalize-complete for continuous live traffic.

## 4. DEV ClickHouse and API

This stage currently needs administrator setup; it is not a one-command deployment. Follow [Storage](../storage/README.md) and [DEV integration](../storage/DEV_INTEGRATION.md). Provision /etc/cdr-member03/clickhouse.env with a new lab-only CLICKHOUSE_PASSWORD, mode 0600; start storage/compose.yaml on the isolated VM. Apply schema for dev and fixture with storage/scripts/apply_schema.py. The snapshot adapter and sink require explicit DEV opt-in and a persistent registry. The historical test_dev_integration.py is evidence-specific (hardcoded snapshot hash and local container auth); do not treat it as a generic installer. Provision cdr_api_definer and cdr_api_reader with least privileges and new local credentials; use the three view SQL files and reader grants in infra/member04/clickhouse/. Follow [API](../api/README.md) to install, run pytest and start uvicorn. Configure the password file outside Git. Check /api/v2/health, /api/v2/kpis?level=cell, /api/v2/kpis?level=region and /api/v2/alerts. Expected real DEV: 400/80/3, is_mock=false. Import [Grafana dashboard](../dashboard/README.md) and select the dataset event-time interval. A healthy API process alone does not establish populated views.

## 5. Standard (finite Kafka + Spark + Batch)

After DEV passes, repeat ingestion with standard, then use the Spark command with --dataset standard and separate output/checkpoint roots. Use batch/bat03/batch_standard.py with ingestion/archive/raw/standard and a fresh output directory. Expected 1,000,000 valid unique, 20,000 cell KPI, 400 region KPI, 6 alerts. Compare finalized snapshots and repeat drained restart. Standard sink/API are not supported by the current DEV-only publication contract and API routes. Do not bypass these guards.

## 6. Submission and evidence

Record tested commit, commands, exit codes, manifest checks, KPI and alert comparisons, restart checks and timings. Keep raw logs, secrets, generated checkpoints and raw CDR out of Git. Include the synthetic dataset archive separately in the submission package. See [main README](../README.md), [server operations](https://github.com/ishirvani/cdr-server-ops), [Kubernetes](../k8s/README.md) and [CI](../ci/README.md). HDFS and Kubernetes exercises require separate isolated setup. No production acceptance or fresh-VM pass is claimed by this guide.
