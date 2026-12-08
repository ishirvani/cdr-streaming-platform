# Streaming — Member 2 (Spark Structured Streaming)

Branch: `feature/streaming`  
Owned path: `streaming/`

## What this module does

Kafka/file CDR → quality/quarantine → watermark dedup → 1-minute KPI → alerts → snapshot sink (Member 3 handoff).

| Task | Status |
|---|---|
| STR-01 Schema + Kafka/file source + metadata | Done |
| STR-02 Quality + Quarantine | Done |
| STR-03 Dedup + Fixture 1/1/3 | Done |
| STR-04 Window 1min + Watermark 3min + late helpers | Done |
| STR-05 KPI + alerts (dev/standard) | Done |
| STR-06 Checkpoint restart/replay + is_final + stream_job | Done |

## Handoff from Member 1

- Bootstrap (server loopback): `localhost:9092`
- Windows tunnel: `ssh -p 2225 -L 9092:127.0.0.1:9092 admin@SERVER`
- Topics: `telecom.cdr.dev.v1`, `telecom.cdr.standard.v1`, `telecom.fixture.dev.v1`
- Key: `cell_id`
- `kafka.isolation.level=read_committed`

## Handoff to Member 3

- Snapshots: `streaming/out/<dataset>/{kpi,alerts,quarantine}/`
- Stream job finalized snapshot: `part-finalized.json`
- Contract: `streaming/contracts/kpi_snapshot.schema.json`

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
python -m streaming.src.stream_job --source file --file-input C:\hadoop\cdr-input --dataset dev
python -m streaming.src.stream_job --source kafka --dataset dev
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
```

## Tests (Kafka tunnel required)

```bat
python streaming\tests\test_kafka_read_dev.py
python streaming\tests\test_kafka_stream_once.py
python streaming\tests\test_kafka_fixture_quality.py
python streaming\tests\test_kafka_kpi_dev_sample.py
```

## Docker

```bat
cd streaming
docker compose build
docker compose run --rm spark-streaming-batch
```

Kafka profile (host network / tunnel):

```bat
docker compose --profile kafka run --rm spark-streaming-kafka
```

## Notes

- Non-ASCII Windows project paths: jars stage under `C:\hadoop\spark-kafka-jars`
- Checkpoints/outputs default: `C:\hadoop\cdr-checkpoints`, `C:\hadoop\cdr-stream-out`
- Large jars are gitignored; download with `scripts/download_kafka_jars.py`
