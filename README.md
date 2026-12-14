# CDR Streaming Platform

پروژه پایانی بوت‌کمپ: پردازش داده مصنوعی CDR، محاسبه شاخص‌های شبکه، تشخیص هشدار و نمایش نتایج. کد چهار عضو در شاخه اصلی قرار دارد. پذیرش آزمایشگاهی DEV با پذیرش کامل Standard یا محیط عملیاتی یکسان نیست.

## Architecture

```mermaid
flowchart LR
  A[Raw gzip + Manifest] --> B[Kafka]
  B --> C[Spark Streaming]
  C --> D[Finalized snapshots]
  D --> E[ClickHouse]
  E --> F[FastAPI v2]
  E --> G[Grafana]
  A --> H[Independent Spark Batch]
  H --> I[Reconciliation / Backfill]
  D --> I
  I --> E
```

HDFS and Kubernetes are separate laboratory exercises. The diagram describes the component handoffs, not a claim that continuous Standard publication is accepted.

## Team and execution guides

| Member | Scope | Guides |
|---|---|---|
| مهسا بیغوله | ING-01..06 | [Ingestion](ingestion/README.md) |
| پگاه ذوالفقاری | STR-01..06 | [Streaming](streaming/README.md), [independent audit](docs/audit/member02/RESULTS.md) |
| پوریا نجف‌راد | BAT-01..06 | [Batch](batch/README.md), [Storage](storage/README.md), [Reconciliation](reconcile/README.md) |
| سید ایمان شیروانی | API / Operations | [API](api/README.md), [Dashboard](dashboard/README.md), [Kubernetes](k8s/README.md), [CI](ci/README.md) |

## Reproduction order

Start here: [Clean Linux evaluator quickstart](docs/QUICKSTART_LINUX.md) (one execution accepted by the project owner; no independent rerun in this update).

1. Clone the repository and inspect the main commit. Use a disposable lab or authorized project server; do not reset shared Kafka, ClickHouse or HDFS storage.
2. Obtain the supplied synthetic DEV/Standard dataset archive separately. Verify MANIFEST checksums and prepare raw archive as in the ingestion guide. Never commit raw data or credentials.
3. Follow Ingestion to prepare Kafka topics and publish verified data; use read_committed and preserve checkpoints.
4. Follow Streaming to run quality checks, deduplication, one-minute UTC windows, three-minute watermark, KPI and alert generation. Read finalized snapshots only.
5. Run independent Batch, compare with Streaming, then use the explicit DEV storage integration procedure or isolated Standard serving audit. Keep registry and publication identity stable.
6. Provision restricted API views and reader credentials in the authorized environment; run API tests and verify v2 health, KPI and alerts. Import the Grafana artifact.
7. For isolated HDFS, Kubernetes, backup/restore and benchmark exercises, follow the respective guides.

One execution of the V1.9 installation package in the project environment has been accepted by the project owner. This records that accepted execution; it does not guarantee repeatability on every clean-room VM. Fixed names, ports, credentials and local images require environment-specific preparation.

## Recorded results and acceptance scope

| Check | DEV | Standard |
|---|---|---|
| Dataset records | 10,000 | 1,000,000 |
| Independent Batch cell/region/alerts | 400 / 80 / 3 | 20,000 / 400 / 6 |
| Kafka-to-Streaming finite audit | 10,000 unique; 400 KPI; 3 alerts; restart PASS | 1,000,000 unique; 20,000 KPI; 6 alerts; reconciliation and restart PASS |
| Producer | Recovery evidence recorded | Member-reported publish; independent committed payload scan PASS (1,000,000; zero missing/extra/duplicate/wrong keys) |
| Storage/API | DEV laboratory integration; API v2 | Finite isolated publish/replay and API field comparison PASS: 20,000 / 400 / 6 |
| Grafana | DEV dashboard | Standard datasource and 15/15 panel SQL queries PASS |

Latest evidence: [Final Standard laboratory audit (2026-12-13)](docs/audit/FINAL_STANDARD_20261213.md). Finite Standard Kafka-to-Spark, Batch reconciliation, isolated sink replay, API and Grafana query validation accepted; see PR #15.

Sources: [ingestion evidence](ingestion/README.md), [streaming audit](docs/audit/member02/RESULTS.md), [Standard file-mode log](docs/member02/evidence_main_standard.txt), [Batch](batch/bat03/README.md), [DEV integration](storage/DEV_INTEGRATION.md), [benchmark](batch/bat06/README.md), [API CI](https://github.com/ishirvani/cdr-streaming-platform/actions/runs/49057858462).

Remaining gates: continuous Standard Kafka-to-API, repeatable fresh-machine execution, visual dashboard inspection, fresh late-data correction, stable publication revision allocation, complete Lag/monitoring, image build/CD and production risk acceptance. DEV evidence is not a production SLA.

## Submission and repository rules

Technical reports (Word/PDF), presentation, defense guides, team contributions, demo video and raw evidence are separate submission artifacts. See [server operations repository](https://github.com/ishirvani/cdr-server-ops) for the auxiliary health-service lab. Follow [CONTRIBUTING](CONTRIBUTING.md) for coordination; main is the reviewed integration baseline. Never commit secrets, raw CDR, generated checkpoints or private runtime evidence.
