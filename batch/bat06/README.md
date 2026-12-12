# BAT-06 - Backup, Restore and Benchmark

Owner: Member 03 - pouria-nrad

## Actual Results

Logical ClickHouse backup/restore:

- Stored data equality: PASS
- Cell KPI: 400/400
- Region KPI: 80/80
- Alerts: 3/3
- Total attempts: 10000

Spark benchmark:

| Case | Records | Partitions | Seconds | Records/s |
|---|---:|---:|---:|---:|
| A | 10000 | 4 | 16.249 | 615.42 |
| B | 1000000 | 4 | 59.187 | 16895.57 |
| C | 1000000 | 8 | 49.094 | 20369.12 |

Observed B-to-C changes:

- Wall time: -17.05%
- Throughput: +20.56%
- Peak memory: +6.27%
- All three KPI/region/alert outputs matched
  the independent BAT-03 references.

## Reproduction

Backup:

    bash storage/bat06/backup_restore.sh \
      DEV_CELL_KPI SCHEMA_SQL NEW_OUTPUT_DIRECTORY

Benchmark:

    bash batch/bat06/benchmark.sh \
      RAW_ROOT DEV_SCRIPT STANDARD_SCRIPT \
      CONTAINER_PASSWD_FILE NEW_OUTPUT_DIRECTORY \
      DEV_REFERENCE_DIRECTORY STANDARD_REFERENCE_DIRECTORY

Use verified project datasets and BAT-03 source
versions. Requires local Docker images, cgroup v2,
sudo access and sufficient available resources.

## Evidence

M03-E29: Logical backup and restore.
M03-E30: Controlled benchmark.
The original measurement program and report are
preserved with their recorded checksums.

## Limitations

- Synthetic project datasets.
- Logical backup, not full disaster recovery.
- Single-node execution.
- One benchmark observation per configuration.
- Runtime includes fixture and Python validation.
- Peak temporary disk space was not measured.
- Cross-member benchmark coordination not verified.
- No production configuration changes.
- Final integrated release acceptance pending.
