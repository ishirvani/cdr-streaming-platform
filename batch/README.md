# Batch — Member 03 (Pouria Najaf-Rad)

Independent Spark SQL reference processing, HDFS laboratory and performance evaluation (BAT-03/04/06). No streaming implementation is used for the independent KPI calculation.

## Execution

Verify raw archive checksums against MANIFEST.json. Spark 3.5.3, Java 17, UTC, local[2], 2 GiB driver memory. Run from repository root with a new output directory outside the repository:

```bash
spark-submit --master 'local[2]' --driver-memory 2g batch/bat03/batch_kpi.py /path/to/raw/dev /path/to/new/dev-output
spark-submit --master 'local[2]' --driver-memory 2g batch/bat03/batch_standard.py /path/to/raw/standard /path/to/new/standard-output
```

| Dataset | Valid unique | Cell KPI | Region KPI | Alerts |
|---|---:|---:|---:|---:|
| Fixture | 1 | 1 | 1 | 0 |
| DEV | 10000 | 400 | 80 | 3 |
| Standard | 1000000 | 20000 | 400 | 6 |

Outputs: cell_kpi.jsonl, region_kpi.jsonl, alerts.jsonl, summary.json. Rates use summed numerators and denominators. Reference validation is recorded in [BAT-03](bat03/README.md).

## HDFS

[BAT-04](bat04/README.md) documents Hadoop 3.4.1, one NameNode/DataNode, replication 1, two healthy blocks and 400/400 matching DEV KPI keys. The startup script formats the NameNode: **never run it against existing HDFS storage**. Use only a disposable isolated lab.

## Benchmark and backup

[BAT-06 reproduction](bat06/README.md) and [measurement report](bat06/benchmark_report.json) preserve the commands and results. Standard shuffle 4: 59.187 s; shuffle 8: 49.094 s (20.56% higher throughput, 6.27% higher peak memory). One observation per configuration; not a statistical guarantee. Logical DEV restore matched 400/80/3 and 10,000 attempts.

## Handoff and limits

Use the independent reference for [reconciliation](../reconcile/README.md) and [storage](../storage/README.md). Standard batch is not evidence of Standard Kafka-to-API acceptance. HDFS HA, Hive, continuous publication and production disaster recovery are not established.
