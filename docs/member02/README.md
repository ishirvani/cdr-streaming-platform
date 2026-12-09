# Member 2 — Realtime Streaming (review fixes)

**Branch:** `feature/streaming`  
**Code path:** `streaming/`  
**Date:** 2026-12-09  
**Status:** Review fixes applied — evidence refreshed (Kafka live pending tunnel)

## Review fixes summary
1. Watermark-based `is_final` + unique `kpi/part-finalized.json`
2. Alert stable `alert_id` + upsert `alerts/part-finalized.json`
3. Late raw side-channel wired in `stream_job` → `late/_batches/`
4. Kafka lineage kept through quarantine
5. `failOnDataLoss` default true (`CDR_FAIL_ON_DATA_LOSS` / `--fail-on-data-loss`)
6. Docker compose mounts data/out/checkpoints/jars; file-once smoke PASS
7. Tests fail with exit code 1 via `streaming/tests/_check.py`

## Member 3 handoff
Read **only**:
- `streaming/out/<dataset>/kpi/part-finalized.json`
- `streaming/out/<dataset>/alerts/part-finalized.json`

Do not aggregate `_batches/part-batch-*.json`.

## Evidence folder
See `Test_Evidence.csv` and `evidence/` for 2026-12-09 logs.
