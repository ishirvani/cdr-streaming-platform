# Member 2 — Realtime Streaming (final review fixes)

**Branch:** `feature/streaming`  
**Code path:** `streaming/`  
**Date:** 2026-12-09  
**Status:** Final three review items completed (STR-04 / STR-06 / Kafka live)

## Final review items
1. **STR-04 Late Data** — `PersistentWatermark` across micro-batches (not max-inside-batch); accepted/rejected outputs under `late/_accepted` and `late/_batches`
2. **STR-06 Atomic Snapshot** — `part-current.json` written via temp + `os.replace`; crash-tmp leaves current intact
3. **STR-01/06 Kafka live** — local Member-1 Kafka (`ingestion/docker-compose.yml`), 500 DEV messages, Spark job + checkpoint restart (no double-count)

## Evidence
| Item | Log / artifact |
|---|---|
| STR-04 multibatch watermark | `evidence/STR04_late_multibatch_watermark.txt` |
| STR-04 wired in stream_job | `evidence/STR04_late_wired_multibatch.txt` |
| STR-06 atomic crash safety | `evidence/STR06_atomic_snapshot_crash.txt` |
| STR-01/06 Kafka live | `evidence/STR01_STR06_kafka_live_local.txt` + `.json` |

## Kafka live summary (2026-12-09)
- Broker: `telecom-kafka` @ `127.0.0.1:9092`
- Topic: `telecom.cdr.dev.v1` end offsets `{3:340, 4:160}` (500 msgs)
- Spark batch read: 500
- Job RUN1 KPI: 80 | RUN2 same checkpoint KPI: 80 (no double-count)
- `failOnDataLoss=true`

## Member 3 handoff
Read **only**:
- `streaming/out/<dataset>/kpi/part-finalized.json`
- `streaming/out/<dataset>/alerts/part-finalized.json`
