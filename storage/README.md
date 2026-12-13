# Storage — Member 03 (Pouria Najaf-Rad)

BAT-01/02/06: ClickHouse schema, idempotent complete snapshots, logical latest-version views and logical backup/restore.

## Setup and safety

ClickHouse 26.8.54.12; [compose.yaml](compose.yaml) uses fixed container/volume names, loopback ports 8123/9000 and an external environment file. Do not start a competing instance or remove volumes on the shared server. Provision a separate disposable VM for reproduction. Credentials are provisioned outside Git. Only authorized administrators apply schema.

In an isolated fixture instance, from repository root:

```bash
python3 storage/scripts/apply_schema.py --dataset fixture
export PYTHONPATH="$PWD/storage/scripts"
export PYTHONDONTWRITEBYTECODE=1
python3 storage/tests/test_version_manager.py
python3 storage/tests/test_snapshot_sink.py
```

Schema application prompts for the administrator password. See [schema](sql/schema.sql) and [versioning and integration commands](VERSIONING.md) for database tests.

## Contract and handoff

Logical key (cell_id, start_window); UTC minute windows; complete finalized snapshots. ReplacingMergeTree(snapshot_version) can retain physical duplicates until merges; read latest logical views. Region rates use summed counts. Stable publication ID, source revision and payload hash are retained in the SQLite registry. Backfill has priority over streaming. Never discard the registry or invent revisions on replay.

[DEV integration](DEV_INTEGRATION.md) supersedes the older fixture-only status for explicitly opted-in DEV laboratory publication; fixture remains default. See [adapter](scripts/snapshot_adapter.py), [sink](scripts/snapshot_sink.py), [registry](scripts/version_manager.py).

## Recorded results

- Engine 45/45, Version Manager 8/8, Sink 12/12, fixture integration 62/62.
- M03-E33 DEV: 400 cell, 80 region, 3 alerts; 10,000 attempts before and after replay; controlled 10,001 repaired to 10,000; registry reopen PASS; fixture unchanged.
- [BAT-06](../batch/bat06/README.md): logical restore matches DEV reference.

## Limits

Continuous publication, authoritative revision allocation, Standard sink acceptance, new late raw ingestion, dedicated CI and production recovery remain separate gates. Do not equate physical row counts with logical results. No credentials or raw CDR belong in Git.
