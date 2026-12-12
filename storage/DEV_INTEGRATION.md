# Member 03 - DEV Integration Acceptance

## Data Flow

Finalized Streaming Snapshot
-> Contract Adapter
-> Version Manager
-> Snapshot Sink
-> ClickHouse
-> Independent BAT-03 Comparison

## Contract

- Logical key: cell_id + start_window.
- UTC minute windows.
- Final snapshots only.
- Outcome counts must balance.
- Derived rates are validated before insertion.
- DEV requires explicit opt-in.
- Fixture-only remains the default.
- Backfill versions take priority over streaming.

## Actual Integration Results

Evidence: M03-E33.

- Version Manager tests: 8/8 PASS.
- Snapshot Sink tests: 12/12 PASS.
- Cell KPI: 400/400.
- Region KPI: 80/80.
- Alerts: 3/3.
- Initial attempts: 10000.
- Replay attempts: 10000.
- Controlled discrepancy: 10001.
- Repaired attempts: 10000.
- Registry reopen and replay: 10000.
- Fixture database unchanged.
- Exit code: 0.

## Limitations

- Synthetic DEV laboratory.
- Explicit publication revisions.
- No continuous production publishing.
- Standard sink publication not validated.
- Registry reopen is not full service restart.
- Operational deletion and new late raw ingestion
  are not implemented by this integration test.
- CI and production acceptance are separate gates.

## Evidence SHA256

M03-E33-20261212-175427.log:

e04aef47a9e6487e992eedc3b705cbc0126d1916ff24bf4a1377d3c5c79338fd
