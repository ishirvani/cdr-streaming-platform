# Final laboratory Standard audit — 2026-12-13

Tested code: `6b03021bc15f4de16e9e9635defd359e1a35d429`.
Execution: Seyed Iman Shirvani (Member 04 / team lead), with ChatGPT-assisted audit commands; original component implementation credited to Members 01–04. Evidence basis: operator-provided terminal screenshots and subsequently supplied raw evidence archive, independently inspected offline; no direct live-server access.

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

## Offline evidence verification

Received `CDR_Final_Test_Evidence.tar.gz`. All 18 original payload files matched the supplied SHA256 manifest; its self-referential checksum entry was invalid and was removed in the corrected submission archive. Independent offline comparison of the actual Batch and Streaming JSONL snapshots found 20,000 unique matching cell-window keys and six matching alert IDs, with zero missing, extra or differing checked fields (counts, rates, region, end window, finality and alert metadata). Both cell and regional totals were 1,000,000 attempts; 400 regional rows; zero open streaming windows. DEV API JSON contained 400/80/3 items with is_mock=false. Restart log hashes match the delivered final snapshots; the original pre-restart files were not included. Kafka scan and restart execution are supported by supplied logs, not independently rerun. Corrected archive includes OFFLINE_VERIFICATION.json; original payloads preserved.

## Subsequent Standard serving acceptance (same day)

Tested head `e9b6b04ee85e7f56895390a81f0e0b7c79b52c7d`; merged via [PR #15](https://github.com/ishirvani/cdr-streaming-platform/pull/15) at `91ca6c6dd5b93f15806f84d404c9caedb37c8168`. [API CI run 49129858393](https://github.com/ishirvani/cdr-streaming-platform/actions/runs/49129858393) succeeded (dependencies, tests, security audit). Operator screenshots show 42 local API tests and 12 sink tests passed. Isolated ClickHouse publish and replay, and API field comparisons against Batch, passed for 20,000 cell KPI, 400 region KPI and six alerts. Grafana datasource health and 15/15 panel SQL queries passed; 1,000,000 attempts, two affected cells CELL0002 and CELL0004 (three alerts each). DEV API health and dashboard preservation checks passed. The serving audit normalizes naive snapshot timestamps as UTC under the documented contract. A subsequent redundant comparison failed on timezone representation; not counted as a pass. Raw serving evidence not independently inspected in this update. Server evidence directory: ~/cdr-standard-serving-eChiDv/ (grafana-audit.json, standard-alert-details.json, API JSON); logs ~/cdr-standard-serving.log and ~/cdr-standard-grafana-final.log. Do not distribute secret files. This supersedes the earlier finite serving limitation only; continuous publication, fresh-machine execution, visual dashboard inspection and production acceptance remain separate.
