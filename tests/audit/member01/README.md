# Member01 Producer Audit

## Scope

Producer checkpoint recovery, replay safety,
and JSON/CSV key extraction regression.

## Tests

- test_extract_key.py: 12 regression cases.
- test_idempotency.py: replay completed DEV ingestion.
- GitHub Actions Recovery Verification:
  comparison of committed Kafka data with source.

## Validated environment

- Python 3.12.3
- confluent-kafka 2.6.1
- Dedicated audit runner, UID 1003
- Audit Kafka port 19094
- DEV dataset: 10000 CDR records
- CDR topic: 6 partitions

## Run

Use the isolated audit workspace with the
validated Producer, DEV dataset and Python venv.

Set KAFKA_BOOTSTRAP to 127.0.0.1:19094.
Set TELECOM_DATA_DIR and TELECOM_LOG_DIR
to the isolated workspace paths.

From the audit workspace, execute each test
using .venv/bin/python and its absolute script path.

The idempotency test requires an already completed
DEV ingestion with checkpoint 10000 and no
concurrent Producer or topic maintenance.

## Acceptance criteria

- Regression: 12 successful cases.
- Replay: zero newly sent records.
- Delivery errors: zero.
- CDR offsets unchanged.
- Final checkpoint: 10000.
- Recovery verification: zero missing,
  duplicate or extra records.

## Safety

Never execute the replay test on main Kafka.
Never use --from-scratch for idempotency testing.

## Limitations

The quoted-header regression checks key extraction
with a parsed header, not full CSV ingestion.

These tests do not cover every failure scenario.
Audit fixes and original member contributions
must be documented separately.
