# Member02 Independent Audit Tests

## Environment

- Python 3.12.3
- Java 17
- PySpark 3.5.3
- kafka-python 2.0.3
- Audit Kafka: 127.0.0.1:19094

## Tests

- test_kafka_integration.py:
  Verify 10000 Kafka records, IDs and partition keys.

- test_kpi_alert_contract.py:
  Independent reference calculations for KPI and alerts.

- test_restart.sh:
  Restart using the original audit checkpoint.

- test_final_consistency.py:
  Compare KPI and alert finality.

- test_alert_finalization.py:
  Four isolated unit tests for finalization.

- explain_alerts.py:
  Educational analysis of real alert output.

## Portable unit test

From repository root, with dependencies installed:

    PYTHONPATH="$PWD" python tests/audit/member02/test_alert_finalization.py

## Historical server audit

Integration scripts use the dedicated workspace:
`/home/admin/cdr-audit-member02`.

The restart script pins the original tested source
commit and requires the original audit checkpoint.

For snapshot tests, supply the audit run directory
as the positional argument where required.

Do not run against production Kafka.

## Results

See docs/audit/member02/RESULTS.md.

Original implementation: Member02.
Audit fixes: Member04 with AI assistance.
