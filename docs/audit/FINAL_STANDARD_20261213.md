# Final laboratory Standard audit — 2026-12-13

Tested code: `6b03021bc15f4de16e9e9635defd359e1a35d429`.
Execution: Seyed Iman Shirvani (Member 04 / team lead), with ChatGPT-assisted audit commands; original component implementation credited to Members 01–04. Evidence basis: operator-provided terminal screenshots reviewed in chat, not independently retrieved raw logs.

| Gate | Observed result |
|---|---|
| Kafka read_committed raw payload multiset comparison | PASS; 1,000,000 records and unique event IDs; zero missing, extra, duplicate or wrong keys; six partitions; 10.9 s scan |
| Spark finite Kafka Standard | 1,000,000 accepted; 20,000 finalized cell KPI; six alerts; zero open windows |
| Independent BAT-03 | Fixture PASS; Standard PASS; 1,000,000 valid unique; zero rejected/duplicate; 20,000 cell KPI, 400 region KPI, six alerts |
| BAT-05 comparison | 20,000/20,000 KPI, 6/6 alerts and 6/6 recalculated alerts; zero missing, extra or mismatched; 1,000,000 attempts |
| Same-checkpoint restart | PASS; same KPI and alert SHA256 before/after; 20,000 KPI, six alerts, 1,000,000 attempts, zero open windows |
| DEV API | ClickHouse connected, is_mock=false; 400 cell, 80 region, three alerts; health still OK after restart |
| Kubernetes | One Ready node, deployment 2/2, both pods Running, zero restarts at inspection |
| Grafana | Health database ok; version 13.3.2 |
| DEV consumer group noc-ingest-demo | Lag zero across six partitions; no active members at inspection |

Java 17 environment was initially missing JAVA_HOME; corrected using existing JDK, no service restart or installation. Spark 3.5.3, finite availableNow with finalize-complete, three-minute watermark. Restart was after successful drain, not a mid-processing crash. Scan time is not end-to-end throughput.

Server evidence paths (operator retained):
- ~/cdr-final-audit.log
- ~/cdr-final-evidence/20261213-181125/
- ~/cdr-final-evidence/standard-20261213-181355/ (commit.txt, stream-retry.log, batch-retry.log, final-comparison.json, final-comparison.log, restart.log, restart-result.json)
- ~/cdr-final-restart.log

Scope: Standard Kafka-to-finalized Spark and independent Batch reconciliation accepted for finite synthetic data. Standard ClickHouse sink/API, continuous publication, fresh late-data correction and production acceptance are NOT established. Existing DEV API remains unchanged. No raw CDR, credentials or unverified raw log copies are included here.
