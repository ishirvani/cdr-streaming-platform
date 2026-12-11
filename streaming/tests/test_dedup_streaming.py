"""STR-03: streaming dropDuplicates with watermark state retention."""

import json
import tempfile
import time
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from streaming.src.dedup import dedup_streaming
from streaming.src.spark_session import build_spark
from streaming.tests._check import check

SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("cell_id", StringType()),
        StructField("end_ts", StringType()),
        StructField("outcome", StringType()),
    ]
)


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n",
        encoding="utf-8",
    )


def main() -> None:
    spark = build_spark("str03-dedup-streaming")
    spark.sparkContext.setLogLevel("WARN")

    batch1 = [
        {
            "event_id": "D1",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:00:30",
            "outcome": "COMPLETED",
        },
        {
            "event_id": "D1",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:00:40",
            "outcome": "COMPLETED",
        },
        {
            "event_id": "D2",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:05:00",
            "outcome": "COMPLETED",
        },
    ]
    # Duplicate of D1 arriving very late (outside 3-min watermark after 00:05)
    batch2 = [
        {
            "event_id": "D1",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:00:35",
            "outcome": "COMPLETED",
        },
        {
            "event_id": "D3",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:05:10",
            "outcome": "DROPPED",
        },
    ]

    with tempfile.TemporaryDirectory() as tmp:
        input_dir = Path(tmp) / "input"
        out_dir = Path(tmp) / "out"
        ckpt = Path(tmp) / "ckpt"
        input_dir.mkdir(parents=True, exist_ok=True)
        out_dir.mkdir(parents=True, exist_ok=True)

        write_jsonl(input_dir / "part-1.json", batch1)

        stream_df = (
            spark.readStream.schema(SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(str(input_dir))
            .withColumn("event_time", F.to_timestamp("end_ts", "yyyy-MM-dd HH:mm:ss"))
        )
        deduped = dedup_streaming(stream_df).select("event_id", "cell_id", "end_ts", "outcome")

        query = (
            deduped.writeStream.outputMode("append")
            .format("json")
            .option("path", str(out_dir))
            .option("checkpointLocation", str(ckpt))
            .start()
        )
        query.processAllAvailable()
        time.sleep(1)

        write_jsonl(input_dir / "part-2.json", batch2)
        query.processAllAvailable()
        time.sleep(1)
        query.stop()

        ids = []
        for p in out_dir.glob("*.json"):
            for line in p.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    ids.append(json.loads(line)["event_id"])
        ids_sorted = sorted(ids)
        print("EMITTED_IDS:", ids_sorted)
        check("UNIQUE_D1", ids_sorted.count("D1") == 1)
        check("HAS_D2", "D2" in ids_sorted)
        check("HAS_D3", "D3" in ids_sorted)
        check(
            "STR03_STREAM_DEDUP_OK",
            ids_sorted.count("D1") == 1 and "D2" in ids_sorted and "D3" in ids_sorted,
        )

    spark.stop()


if __name__ == "__main__":
    main()
