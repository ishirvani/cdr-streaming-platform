# BAT-02 — Idempotent Snapshot Storage

## Status

- Owner: Member 03
- GitHub: pouria-nrad
- Environment: Fixture
- Technical validation: PASS
- Producer contract: pending agreement
- Final project acceptance: pending

## 1. Objective

Provide idempotent storage of complete cell-minute
KPI snapshots without duplicate logical counting.

## 2. Logical Key

(cell_id, start_window)

Each publication supplies complete snapshots for
the included keys, not incremental counters.

## 3. Storage Engine

ReplacingMergeTree(snapshot_version)

Consumers must read the latest logical snapshot
through v_cell_kpi_latest.

Physical duplicate rows may temporarily exist
before background merges.

## 4. Version Policy

snapshot_version = priority * 2^63 + source_revision

Source priorities:

- Streaming: 0
- Backfill: 1

Valid source revisions:

1 through 9223372036854775807.

Backfill always takes precedence over Streaming.

Subsequent corrections to a backfilled window
must use a newer Backfill revision.

## 5. Proposed Publication Contract

Required publication metadata:

- dataset
- source
- publication_id
- source_revision
- complete snapshot rows

The producer must provide stable publication IDs
and authoritative revision ordering.

Revisions must be unique within each dataset
and source.

Replay must preserve the original publication ID,
revision and normalized payload.

The contract requires agreement with Member 02
and the project lead.

## 6. Version Registry

The SQLite registry stores:

- dataset
- source
- publication_id
- source revision
- payload SHA256

Identical publications reuse their original version.

Conflicting publication IDs, revisions or payloads
are rejected.

The full UInt64 version is calculated in Python.

The registry must be retained across restarts.

## 7. Snapshot Sink

The current prototype validates:

- Required fields
- Nonempty cell identifiers
- UInt64 counters
- Counter consistency
- One-minute UTC windows
- Unique logical keys
- Final snapshots

Rows are normalized and sorted before hashing.

The registry is updated before ClickHouse insertion.

If insertion fails or its acknowledgement is lost,
the caller can retry the identical publication.

## 8. Source Files

- scripts/version_manager.py
- scripts/snapshot_sink.py
- tests/test_version_manager.py
- tests/test_snapshot_sink.py
- tests/run_bat02_engine.py
- tests/run_bat02_integration.py

## 9. Unit Tests

Run from the repository root:

    export PYTHONPATH="$PWD/storage/scripts"
    export PYTHONDONTWRITEBYTECODE=1

    python3 storage/tests/test_version_manager.py
    python3 storage/tests/test_snapshot_sink.py

Expected results:

- Version Manager: 8/8
- Snapshot Sink: 12/12

No database credentials are required.

## 10. ClickHouse Integration Tests

Requires the BAT-01 fixture schema and a running
ClickHouse HTTP endpoint on 127.0.0.1:8123.

Use only the synthetic fixture environment.

Run the engine test:

    python3 storage/tests/run_bat02_engine.py

For the integration test, use an external temporary
directory so the SQLite registry is not created
inside the repository:

    WORK=$(mktemp -d)
    cp storage/tests/run_bat02_integration.py "$WORK/"
    PYTHONPATH="$PWD/storage/scripts" \
      PYTHONDONTWRITEBYTECODE=1 \
      python3 "$WORK/run_bat02_integration.py"

The ClickHouse password is requested interactively.

Each execution creates uniquely identified
synthetic fixture records.

## 11. Validation Evidence

| Evidence | Validation | Result |
|---|---|---|
| M03-E10 | ClickHouse engine | 45/45 |
| M03-E11 | Version Manager | 8/8 |
| M03-E12 | Snapshot Sink | 12/12 |
| M03-E13 | Integration | 62/62 |
| M03-E14 | Relocated unit tests | 20/20 |

Initial validation: 127 successful checks and tests.

Including repeated unit tests: 147 successful
check and test executions.

ClickHouse: 26.8.54.12
Python: 3.12.3
SQLite: 3.45.1

## 12. Current Limitations

- Sink is restricted to cdr_fixture.
- Producer revision ordering requires agreement.
- Only final snapshots are accepted.
- Network failures were simulated.
- Registry loss and disaster recovery are untested.
- Automatic retry orchestration is not implemented.
- Publication-level atomicity is not guaranteed.
- Production-scale ingestion is untested.
- Versioned deletion is not implemented.
- Operational credential rotation remains pending.

## 13. Security

Never commit:

- Credentials
- SQLite registry files
- Runtime logs
- Raw CDR data
- Generated fixture files

## 14. Acceptance

Fixture validation is successful.

DEV and Standard integration, producer contract
agreement, Git review and project lead acceptance
remain pending.
