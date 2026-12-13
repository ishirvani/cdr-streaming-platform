# Streaming — Member 2 (Spark Structured Streaming)

Branch: `feature/streaming`\
Owned path: `streaming/`

## What this module does

Kafka/file CDR → quality/quarantine (with Kafka lineage) → late-raw side channel → watermark dedup → 1-minute KPI → alerts upsert → unique `part-finalized.json` for Member 3.

| Task | Status |
|---|---|
| STR-01 Schema + Kafka/file source + failOnDataLoss | Done |
| STR-02 Quality + Quarantine + Kafka lineage | Done |
| STR-03 Dedup + Fixture 1/1/3 | Done |
| STR-04 Window 1min + Watermark 3min + late raw path | Done |
| STR-05 KPI + alerts (stable alert_id, upsert) | Done |
| STR-06 Checkpoint + watermark `is_final` + unique snapshots | Done |

## Handoff from Member 1

- Bootstrap (server loopback): `localhost:9092`
- Windows tunnel: `ssh -p 2225 -L 9092:127.0.0.1:9092 admin@SERVER`
- Topics: `telecom.cdr.dev.v1`, `telecom.cdr.standard.v1`, `telecom.fixture.dev.v1`
- Key: `cell_id`
- `kafka.isolation.level=read_committed`
- `failOnDataLoss` default **true** (`CDR_FAIL_ON_DATA_LOSS` / `--fail-on-data-loss`)
  - On failure: stop job → inspect checkpoint under `CDR_CHECKPOINT_ROOT` → repair topic/offsets → replay with `--starting-offsets`

## Handoff to Member 3

- **Read only:** `streaming/out/<dataset>/kpi/part-finalized.json` and `alerts/part-finalized.json`
- Do **not** sum `kpi/_batches/part-batch-*.json` (intermediate updates)
- Logical KPI key: `(cell_id, start_window)`; Alert key: `alert_id`
- Contracts: `streaming/contracts/kpi_snapshot.schema.json`, `alert_snapshot.schema.json`
- Late raw for backfill: `late/_batches/`
- Quarantine keeps `raw_json`, `kafka_offset`, `kafka_partition`, `kafka_topic` when source is Kafka

## Local Windows setup

```bat
set PYTHONPATH=%CD%
set HADOOP_HOME=C:\hadoop
set PATH=%HADOOP_HOME%\bin;%PATH%
set PYSPARK_PYTHON=C:\Users\Pegah\AppData\Local\Programs\Python\Python310\python.exe
set PYSPARK_DRIVER_PYTHON=%PYSPARK_PYTHON%

python -m pip install -r streaming\requirements.txt
python streaming\scripts\download_kafka_jars.py
```

## Main commands

```bat
python -m streaming.src.main --dataset dev
python -m streaming.src.main --dataset standard
python -m streaming.src.stream_job --source file --file-input C:\hadoop\cdr-input --dataset dev --finalize-complete
python -m streaming.src.stream_job --source kafka --dataset dev --fail-on-data-loss true
```

## Tests (no Kafka)

```bat
python streaming\tests\test_quality_fixture.py
python streaming\tests\test_dedup_streaming.py
python streaming\tests\test_watermark_late_data.py
python streaming\tests\test_late_backfill_helpers.py
python streaming\tests\test_kpi_dev_sample.py
python streaming\tests\test_checkpoint_restart.py
python streaming\tests\test_checkpoint_replay.py
python streaming\tests\test_is_final_and_late_helpers.py
python streaming\tests\test_stream_job_file_once.py
python streaming\tests\test_kpi_no_duplicate_finalized.py
python streaming\tests\test_alert_upsert_stable_id.py
python streaming\tests\test_late_wired_in_stream_job.py
python streaming\tests\test_kafka_lineage_in_quarantine.py
```

Failed checks exit with code **1**.

## Final review tests (STR-04 / STR-06)

```bat
python streaming\tests\test_late_multibatch_watermark.py
python streaming\tests\test_late_wired_in_stream_job.py
python streaming\tests\test_atomic_snapshot_crash.py
```

## Tests (Kafka — local Member-1 compose or SSH tunnel)

```bat
REM Isolated lab only; never reset the shared broker
cd ingestion
docker compose up -d
REM create topics + produce DEV sample (PowerShell):
powershell -File ..\streaming\scripts\bootstrap_local_kafka.ps1
powershell -File ..\streaming\scripts\produce_dev_via_docker.ps1 500

cd ..
set CDR_FAIL_ON_DATA_LOSS=true
python streaming\tests\test_kafka_live_local.py
python streaming\tests\test_kafka_read_dev.py
python streaming\tests\test_kafka_stream_once.py
```

Late data uses **persistent Spark-style watermark** (`late/watermark_state.json`), not max-inside-batch.\
Snapshots use **atomic temp + os.replace** for `part-current.json`.

## Docker

Prepare jars + sample input, then:

```bat
cd streaming
python scripts\download_kafka_jars.py
mkdir input 2>nul
REM copy a small JSON sample into streaming\input\ for file smoke
docker compose build
docker compose run --rm spark-streaming-batch
docker compose run --rm spark-streaming-file
```

Kafka profile (host network / tunnel):

```bat
docker compose --profile kafka run --rm spark-streaming-kafka
```

Volumes: `../ingestion/data`, `./out`, `./checkpoints`, `./jars`.

## Notes

- Non-ASCII Windows project paths: jars stage under `C:\hadoop\spark-kafka-jars`
- Checkpoints/outputs default: `C:\hadoop\cdr-checkpoints`, `C:\hadoop\cdr-stream-out`
- Large jars are gitignored; download with `scripts/download_kafka_jars.py`
- `is_final` uses watermark (max end_window − 3 minutes) unless `--finalize-complete`

## Final audit and safe Linux execution

Original implementation: Member 02 (Pegah Zolfaghari); audit remediation: Member 04 with AI assistance. See [independent audit](../docs/audit/member02/RESULTS.md), [restart verification](../docs/audit/member02/restart-verification.json) and [contract verification](../docs/audit/member02/contract-verification.json).

From repository root, in a dedicated lab with Python, Java 17 and verified input archives:

```bash
python3 -m venv .venv-stream
source .venv-stream/bin/activate
python -m pip install -r streaming/requirements.txt
export PYTHONPATH="$PWD"
bash streaming/scripts/run_dev.sh
python streaming/tests/test_late_multibatch_watermark.py
python streaming/tests/test_atomic_snapshot_crash.py
```

Spark 3.5.3, kafka-python 2.0.3 and lz4 4.4.5 are pinned. Download Kafka jars as described above before Kafka execution. Use private output and checkpoint locations; inspect `python -m streaming.src.stream_job --help` for current options. Restart with the same checkpoint; intentional replay requires a separate checkpoint and isolated sink. Do not reset shared Kafka groups or delete checkpoints. The finite-file finalization option must not be used to prematurely close live windows.

| Evidence | Result |
|---|---|
| Independent DEV Kafka audit | 10,000 unique records; 20 cells; zero null/wrong/split keys |
| DEV finalized comparison | 400 KPI, 3 alerts, 10,000 attempts; zero KPI errors; restart PASS |
| Audit corrections | kafka-python 2.0.2 to 2.0.3; alert finality mismatch 1 to 0 |
| Standard file-mode member evidence | 1,000,000 valid unique, zero quarantine, 20,000 KPI, 6 alerts |

Standard evidence: [file-mode log](../docs/member02/evidence_main_standard.txt). It is not a continuous Kafka-to-API test. Continuous streaming, fresh late-data correction and full Standard integration remain separate acceptance gates. For handoff use finalized snapshots, not the sum of intermediate batches. The Windows paths above are historical examples; adapt them to your own installation. After the Kafka setup commands, return to repository root before running Python tests.
