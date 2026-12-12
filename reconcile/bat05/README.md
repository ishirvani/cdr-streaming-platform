# BAT-05 - Reconciliation and Backfill

## Owner

Member 03 - pouria-nrad

## Purpose

Compare independent Batch results with Streaming
snapshots and repair affected logical keys.

## Logical Keys

KPI: cell_id + start_window

Alert: alert_id

## Validation

- Unique keys
- Missing and extra keys
- Outcome counts
- Rate numerators and denominators
- Alert content and finality
- UTC timestamp normalization

## Architecture

Streaming Snapshot + Independent Batch Reference
-> Reconciliation
-> Affected Key Detection
-> Snapshot Replacement
-> Alert Recalculation
-> Final Validation

## Execution

The current implementation is a DEV laboratory
using a complete, verified BAT-03 reference.

Audit:

    python3 reconcile_backfill.py audit \
      /path/to/reference \
      /path/to/member02/audit \
      /path/to/work

Repair:

    bash backfill.sh \
      /path/to/reference \
      /path/to/input \
      /path/to/new/output

The repair output directory must not exist.

## Actual Results

Final corrected streaming snapshot:

- KPI: 400/400 matched.
- Alerts: 3/3 matched.
- Total attempts: 10000.
- Discrepancies: 0.

Controlled damage:

- Missing KPI: 1.
- Extra KPI: 1.
- Mismatched KPI: 1.
- Missing alert: 1.

After repair:

- Affected KPI keys: 3.
- KPI discrepancies: 0.
- Alert discrepancies: 0.
- Unaffected records preserved.

Repeated repair:

- Affected keys: 0.
- Byte-identical output files.

Real discrepancy repair:

- Old run90 snapshot contained one incorrect
  alert finality value.
- All 400 KPI rows preserved.
- All 3 alerts matched after repair.
- Original streaming files remained unchanged.

## Evidence

- M03-E24: Input discovery.
- M03-E25: Closed-window reconciliation.
- M03-E26: Full DEV audit and controlled backfill.
- M03-E27: Real alert discrepancy repair.

## Limitations

- Complete synthetic DEV dataset only.
- Reference is precomputed independently by BAT-03.
- Not a general continuous-stream repair engine.
- New late raw data ingestion is not implemented here.
- Extra keys are removed only in private output files.
- No operational ClickHouse modification.
- Integrated release acceptance remains pending.
