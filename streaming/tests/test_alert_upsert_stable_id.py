"""STR-05: stable alert_id + finalize_alerts_dir upserts without duplicates."""

import json
import tempfile
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from streaming.src.alerts import ALERT_TYPE, detect_drop_alerts
from streaming.src.spark_session import build_spark
from streaming.src.stream_job import finalize_alerts_dir
from streaming.tests._check import check, expect_eq


def main() -> None:
    spark = build_spark("str05-alert-upsert")
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType(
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
            StructField("is_final", IntegerType()),
        ]
    )
    # Two consecutive high-drop minutes
    rows = [
        ("CELL0002", "R1", "2026-01-01 00:00:00", "2026-01-01 00:01:00", 40, 20, 20, 0, 50.0, 0.0, 1),
        ("CELL0002", "R1", "2026-01-01 00:01:00", "2026-01-01 00:02:00", 40, 20, 20, 0, 50.0, 0.0, 1),
    ]
    kpi = spark.createDataFrame(rows, schema=schema)
    kpi = kpi.withColumn("start_window", F.to_timestamp("start_window")).withColumn(
        "end_window", F.to_timestamp("end_window")
    ).withColumn("is_final", F.col("is_final").cast("boolean"))

    alerts = detect_drop_alerts(kpi)
    collected = alerts.collect()
    print("ALERT_ROWS:", len(collected))
    expect_eq("ALERT_COUNT", len(collected), 1)
    aid = collected[0].alert_id
    print("ALERT_ID:", aid)
    check("ALERT_ID_PRESENT", bool(aid) and len(aid) == 64)
    expect_eq("ALERT_TYPE_OK", collected[0].alert_type, ALERT_TYPE)
    check("HAS_FIRST_TRIGGERED", collected[0].first_triggered_at is not None)
    check("HAS_LAST_WINDOW", collected[0].last_window_start is not None)

    with tempfile.TemporaryDirectory() as tmp:
        alerts_dir = Path(tmp) / "alerts"
        batches = alerts_dir / "_batches"
        batches.mkdir(parents=True)
        row = collected[0].asDict(recursive=True)
        row["batch_id"] = 0
        row["updated_at"] = "t0"
        row2 = dict(row)
        row2["batch_id"] = 1
        row2["updated_at"] = "t1"
        row2["drop_rate"] = 55.0
        (alerts_dir / "part-current.json").write_text(
            json.dumps(row2, default=str) + "\n", encoding="utf-8"
        )
        (batches / "part-batch-00000.json").write_text(
            json.dumps(row, default=str) + "\n", encoding="utf-8"
        )
        (batches / "part-batch-00001.json").write_text(
            json.dumps(row2, default=str) + "\n", encoding="utf-8"
        )
        kpi_dir = Path(tmp) / "kpi"
        kpi_dir.mkdir()

        reference = {
            "cell_id": row2["cell_id"],
            "start_window": row2["start_window"],
            "is_final": True
        }

        (kpi_dir / "part-finalized.json").write_text(
            json.dumps(reference, default=str) + "\n",
            encoding="utf-8"
        )

        n = finalize_alerts_dir(alerts_dir)
        lines = [
            json.loads(l)
            for l in (alerts_dir / "part-finalized.json")
            .read_text(encoding="utf-8")
            .splitlines()
            if l.strip()
        ]
        ids = [r["alert_id"] for r in lines]
        print("FINALIZED_ALERTS:", lines)
        expect_eq("FINALIZED_ALERT_COUNT", n, 1)
        expect_eq("UNIQUE_ALERT_IDS", len(set(ids)), 1)
        expect_eq("LATEST_DROP_RATE", lines[0]["drop_rate"], 55.0)
        check("ALERT_UPSERT_OK", n == 1 and len(set(ids)) == 1)

    spark.stop()


if __name__ == "__main__":
    main()
