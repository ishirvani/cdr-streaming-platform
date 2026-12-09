"""STR-04/06: is_final marking + late raw snapshot helpers."""

import tempfile
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from streaming.src.late_data import mark_windows_final, write_late_raw_snapshot
from streaming.src.spark_session import build_spark
from streaming.tests._check import check

KPI_SCHEMA = StructType(
    [
        StructField("cell_id", StringType()),
        StructField("region_id", StringType()),
        StructField("start_window", StringType()),
        StructField("end_window", StringType()),
        StructField("attempts", IntegerType()),
        StructField("completed", IntegerType()),
        StructField("dropped", IntegerType()),
        StructField("failed", IntegerType()),
        StructField("drop_rate", DoubleType()),
        StructField("fail_rate", DoubleType()),
        StructField("ref_time", StringType()),
    ]
)


def main() -> None:
    spark = build_spark("str06-is-final-helpers")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "2")

    rows = [
        (
            "CELL0001",
            "R1",
            "2026-01-01 00:00:00",
            "2026-01-01 00:01:00",
            10,
            8,
            2,
            0,
            20.0,
            0.0,
            "2026-01-01 00:05:00",
        ),
        (
            "CELL0001",
            "R1",
            "2026-01-01 00:04:00",
            "2026-01-01 00:05:00",
            5,
            5,
            0,
            0,
            0.0,
            0.0,
            "2026-01-01 00:05:00",
        ),
    ]
    base = spark.createDataFrame(rows, schema=KPI_SCHEMA)
    kpi = (
        base.withColumn("start_window", F.to_timestamp("start_window"))
        .withColumn("end_window", F.to_timestamp("end_window"))
        .withColumn("ref_time", F.to_timestamp("ref_time"))
    )

    all_final = mark_windows_final(kpi.drop("ref_time"))
    print("ALL_FINAL:", [r.is_final for r in all_final.collect()])

    marked = mark_windows_final(
        kpi, watermark_seconds=180, reference_time_col="ref_time"
    ).orderBy("end_window")
    rows = marked.collect()
    pairs = [(str(r.end_window), bool(r.is_final)) for r in rows]
    print("WITH_FRONTIER:", pairs)
    # Earlier window (00:01) is behind frontier => final; later (00:05) still open.
    check("CLOSED_WINDOW_TRUE", bool(rows[0].is_final) is True)
    check("OPEN_WINDOW_FALSE", bool(rows[1].is_final) is False)

    late_schema = StructType(
        [
            StructField("event_id", StringType()),
            StructField("cell_id", StringType()),
            StructField("end_ts", StringType()),
            StructField("tag", StringType()),
        ]
    )
    late = spark.createDataFrame(
        [("E6", "CELL0001", "2026-01-01T00:00:10Z", "late")],
        schema=late_schema,
    )
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "late"
        write_late_raw_snapshot(late, str(out))
        check("LATE_RAW_WRITTEN", len(list(out.glob("*.json"))) == 1)

    spark.stop()


if __name__ == "__main__":
    main()
