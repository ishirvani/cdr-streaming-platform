# BAT-03 - Independent Spark SQL Batch

## Owner

Member 03 - pouria-nrad

## Architecture

Raw CDR Archive
-> Quality Validation
-> Event Deduplication
-> Inventory Join
-> Cell-Minute KPI
-> Weighted Regional KPI
-> Alert Detection
-> Independent Python Reference Validation

No streaming output or streaming implementation
is used for KPI computation.

## Runtime

- Apache Spark 3.5.3
- Java 17
- UTC
- local[2]
- Driver memory: 2 GiB
- Docker memory: DEV 3 GiB, Standard 4 GiB
- Docker CPU limit: 2

Docker image:

apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

## Source Files

- batch_kpi.py: Fixture and DEV
- batch_standard.py: Fixture and Standard

Both files preserve the validated source versions.

## Execution

Use the verified raw archive directory for the
selected dataset, containing:

- cdr.jsonl.gz
- cell_inventory.csv
- quality_fixture.jsonl

Verify input checksums against MANIFEST.json.

With Spark 3.5.3 and Java 17 available, run:

    spark-submit --master 'local[2]' \
      --driver-memory 2g \
      batch/bat03/batch_kpi.py \
      /path/to/raw/dev /path/to/new/output

For Standard:

    spark-submit --master 'local[2]' \
      --driver-memory 2g \
      batch/bat03/batch_standard.py \
      /path/to/raw/standard /path/to/new/output

The output path must not already exist.

## Actual Validation

| Metric | Fixture | DEV | Standard |
|---|---:|---:|---:|
| Raw | 5 | 10000 | 1000000 |
| Rejected | 3 | 0 | 0 |
| Duplicates | 1 | 0 | 0 |
| Valid unique | 1 | 10000 | 1000000 |
| Cell KPI | 1 | 400 | 20000 |
| Region KPI | 1 | 80 | 400 |
| Alerts | 0 | 3 | 6 |

All executed reference checks passed.

Standard end-to-end execution: 46 seconds,
including container startup and fixture processing.

This is an observed execution time, not a
controlled comparative benchmark.

## Outputs

- cell_kpi.jsonl
- region_kpi.jsonl
- alerts.jsonl
- summary.json

Outputs are generated outside the Git repository.

## Evidence

- M03-E18: Environment preflight
- M03-E19: Fixture and DEV validation
- M03-E20: Standard validation

## Limitations

- Synthetic project datasets only.
- Single-node Spark execution.
- Python reference validation uses driver memory.
- Peak resource consumption not measured.
- HDFS integration belongs to BAT-04.
- Streaming reconciliation belongs to BAT-05.
- No ClickHouse insertion is performed.
- Final project acceptance remains pending.
