"""STR-04: 1-minute event-time windows + 3-minute watermark late-data demo."""

import json
import os
import tempfile
import time
from pathlib import Path

# Windows helper for Spark file-source checkpoint dirs.
if not os.environ.get("HADOOP_HOME"):
    candidate = Path(r"C:\hadoop")
    if (candidate / "bin" / "winutils.exe").exists():
        os.environ["HADOOP_HOME"] = str(candidate)
        os.environ["PATH"] = str(candidate / "bin") + os.pathsep + os.environ.get(
            "PATH", ""
        )

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType


SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("cell_id", StringType()),
        StructField("end_ts", StringType()),
        StructField("outcome", StringType()),
        StructField("tag", StringType()),
    ]
)


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n",
        encoding="utf-8",
    )


def main() -> None:
    spark = (
        SparkSession.builder.appName("str04-watermark-late")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    batch1 = [
        {
            "event_id": "E1",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:00:30",
            "outcome": "COMPLETED",
            "tag": "on_time",
        },
        {
            "event_id": "E2",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:00:50",
            "outcome": "DROPPED",
            "tag": "on_time",
        },
        {
            "event_id": "E3",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:01:10",
            "outcome": "COMPLETED",
            "tag": "on_time",
        },
        # Advances watermark far enough that very old events become late_outside.
        {
            "event_id": "E4",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:05:00",
            "outcome": "COMPLETED",
            "tag": "advance_wm",
        },
    ]
    batch2 = [
        # Within 3 minutes of watermark frontier around 00:05 => accepted as late_inside
        {
            "event_id": "E5",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:02:20",
            "outcome": "DROPPED",
            "tag": "late_inside_3min",
        },
        # Older than watermark (00:05 - 3min = 00:02) => dropped as late_outside
        {
            "event_id": "E6",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:00:10",
            "outcome": "FAILED",
            "tag": "late_outside_3min",
        },
    ]

    print("BATCH1:", batch1)
    print("BATCH2:", batch2)
    print("WATERMARK: 3 minutes | WINDOW: 1 minute on end_ts")

    with tempfile.TemporaryDirectory() as tmp:
        input_dir = Path(tmp) / "input"
        ckpt = Path(tmp) / "ckpt"
        input_dir.mkdir(parents=True, exist_ok=True)

        write_jsonl(input_dir / "part-1.json", batch1)

        stream_df = (
            spark.readStream.schema(SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(str(input_dir))
            .withColumn("event_time", F.to_timestamp("end_ts", "yyyy-MM-dd HH:mm:ss"))
        )

        agg = (
            stream_df.withWatermark("event_time", "3 minutes")
            .groupBy(F.window("event_time", "1 minute"), "cell_id")
            .agg(
                F.count("*").alias("events"),
                F.collect_set("tag").alias("tags"),
                F.collect_set("event_id").alias("event_ids"),
            )
            .select(
                F.col("window.start").alias("start_window"),
                F.col("window.end").alias("end_window"),
                "cell_id",
                "events",
                "tags",
                "event_ids",
            )
        )

        query = (
            agg.writeStream.outputMode("update")
            .format("memory")
            .queryName("wm_kpi")
            .option("checkpointLocation", str(ckpt))
            .start()
        )

        # Process first file
        query.processAllAvailable()
        time.sleep(1)
        print("AFTER_BATCH1:")
        spark.sql("select * from wm_kpi order by start_window").show(truncate=False)

        # Add late events
        write_jsonl(input_dir / "part-2.json", batch2)
        query.processAllAvailable()
        time.sleep(1)
        print("AFTER_BATCH2_LATE_EVENTS:")
        result = spark.sql("select * from wm_kpi order by start_window")
        result.show(truncate=False)

        flat_ids = [row.event_ids for row in result.collect()]
        all_ids = sorted({eid for ids in flat_ids for eid in ids})
        print("EVENT_IDS_IN_RESULT:", all_ids)
        print("CONTAINS_E5_late_inside:", "E5" in all_ids)
        print("CONTAINS_E6_late_outside:", "E6" in all_ids)
        # E6 was injected but dropped by watermark => counted as late-outside drop.
        accepted_late_inside = 1 if "E5" in all_ids else 0
        late_outside_dropped = 1 if "E6" not in all_ids else 0
        print("LATE_INSIDE_ACCEPTED:", accepted_late_inside)
        print("LATE_OUTSIDE_DROPPED:", late_outside_dropped)
        print(
            "NOTE: E6 should typically be false (dropped by watermark); E5 may be true if still inside threshold."
        )

        query.stop()

    spark.stop()


if __name__ == "__main__":
    main()
