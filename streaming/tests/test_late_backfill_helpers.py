"""STR-04: tag late-outside via frontier + write raw backfill snapshot."""

import tempfile
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from streaming.src.late_data import (
    tag_late_outside_frontier,
    write_late_raw_snapshot,
)
from streaming.src.spark_session import build_spark
from streaming.tests._check import check


def main() -> None:
    spark = build_spark("str04-late-backfill")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "2")

    schema = StructType(
        [
            StructField("event_id", StringType()),
            StructField("cell_id", StringType()),
            StructField("end_ts", StringType()),
            StructField("tag", StringType()),
        ]
    )
    # Frontier fixed at 00:02:00 (as if watermark advanced with max~00:05 - 3min).
    df = (
        spark.createDataFrame(
            [
                ("E5", "CELL0001", "2026-01-01 00:02:20", "late_inside"),
                ("E6", "CELL0001", "2026-01-01 00:00:10", "late_outside"),
            ],
            schema=schema,
        )
        .withColumn("event_time", F.to_timestamp("end_ts", "yyyy-MM-dd HH:mm:ss"))
        .withColumn(
            "watermark_frontier",
            F.to_timestamp(F.lit("2026-01-01 00:02:00")),
        )
    )

    tagged = tag_late_outside_frontier(df)
    on_ids = sorted(
        r.event_id for r in tagged.filter(~F.col("is_late_outside")).collect()
    )
    late = tagged.filter(F.col("is_late_outside"))
    late_ids = sorted(r.event_id for r in late.collect())
    print("ON_TIME_OR_INSIDE:", on_ids)
    print("LATE_OUTSIDE:", late_ids)
    check("CONTAINS_E6_ONLY_LATE", late_ids == ["E6"])
    check("KEEPS_E5", on_ids == ["E5"])

    with tempfile.TemporaryDirectory(dir=r"C:\hadoop") as tmp:
        out = Path(tmp) / "late"
        write_late_raw_snapshot(late, str(out))
        check("LATE_RAW_WRITTEN", len(list(out.glob("*.json"))) == 1)

    spark.stop()


if __name__ == "__main__":
    main()
