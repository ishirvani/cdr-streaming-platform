# BAT-04 - Isolated HDFS Lab

## Owner

Member 03 - pouria-nrad

## Architecture

DEV Raw Archive -> HDFS -> Spark SQL
-> Cell-Minute KPI -> BAT-03 Comparison

## Runtime

- Apache Hadoop 3.4.1
- Apache Spark 3.5.3
- Java 17
- Single NameNode
- Single DataNode
- Replication factor: 1
- Isolated Docker network namespace
- No published host ports

## Files

- conf/core-site.xml
- conf/hdfs-site.xml
- start_hdfs.sh
- test_hdfs.py

## Execution

Use a fresh disposable Hadoop container.
Never run start_hdfs.sh on existing HDFS storage:
the script formats the NameNode.

Mount conf at /labconf and set HADOOP_CONF_DIR.
Mount the verified DEV archive read-only at /input.
Run the startup script inside the Hadoop container.

HDFS endpoint:

    hdfs://127.0.0.1:19000

Wait for one live DataNode and safe mode OFF.

Upload cdr.jsonl.gz and cell_inventory.csv to:

    /bat04/dev/

Validate file checksums and run:

    hdfs fsck /bat04/dev -files -blocks

Run test_hdfs.py using Spark 3.5.3 in the same
isolated network namespace as Hadoop.

Mount the validated BAT-03 DEV cell_kpi.jsonl
at /reference.jsonl read-only.

## Actual Results

| Metric | Result |
|---|---:|
| Live DataNodes | 1 |
| Replication | 1 |
| Files | 2 |
| Healthy Blocks | 2 |
| Missing Blocks | 0 |
| Corrupt Blocks | 0 |
| Under-replicated Blocks | 0 |
| File SHA256 Matches | 2/2 |
| Raw Records | 10000 |
| Unique Events | 10000 |
| Matching Cell KPI Keys | 400/400 |
| Exit Code | 0 |

HDFS fsck: HEALTHY.

All four Spark SQL validation checks passed.

## Troubleshooting

- Initial Docker registry download failed.
- Older Bash did not support wait -n.
- PID-based process monitoring resolved the issue.
- Missing log4j.properties generated a warning.
- Native Hadoop library warning was non-blocking.

## Evidence

M03-E22 retry:

70014578167ae8699600b61dae92829417dc8297dc812800da4fb286ad216f17

## Limitations

- Synthetic DEV dataset.
- Temporary single-node HDFS lab.
- SIMPLE authentication in an isolated environment.
- No high availability or durability testing.
- Hive integration is not tested.
- No ClickHouse writes.
- Final project acceptance remains pending.
