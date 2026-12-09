"""STR-06: restart streaming with same checkpoint without double counting."""

import json
import os
import tempfile
import time
from pathlib import Path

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
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n",
        encoding="utf-8",
    )


def read_output_ids(out_dir: Path) -> list[str]:
    ids = []
    if not out_dir.exists():
        return []
    for p in out_dir.glob("*.json"):
        for line in p.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            ids.append(json.loads(line)["event_id"])
    return sorted(set(ids))


def run_once(spark: SparkSession, input_dir: Path, out_dir: Path, ckpt: Path) -> None:
    stream_df = (
        spark.readStream.schema(SCHEMA)
        .option("maxFilesPerTrigger", 10)
        .json(str(input_dir))
        .withColumn("event_time", F.to_timestamp("end_ts", "yyyy-MM-dd HH:mm:ss"))
        .select("event_id", "cell_id", "end_ts", "outcome")
    )

    query = (
        stream_df.writeStream.outputMode("append")
        .format("json")
        .option("path", str(out_dir))
        .option("checkpointLocation", str(ckpt))
        .start()
    )
    query.processAllAvailable()
    time.sleep(1)
    query.stop()


def main() -> None:
    spark = (
        SparkSession.builder.appName("str06-checkpoint-restart")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    batch1 = [
        {
            "event_id": "R1",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:00:10",
            "outcome": "COMPLETED",
        },
        {
            "event_id": "R2",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:00:40",
            "outcome": "DROPPED",
        },
    ]
    batch2 = [
        {
            "event_id": "R3",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:01:20",
            "outcome": "COMPLETED",
        }
    ]

    with tempfile.TemporaryDirectory() as tmp:
        input_dir = Path(tmp) / "input"
        out_dir = Path(tmp) / "out"
        ckpt = Path(tmp) / "ckpt"
        input_dir.mkdir(parents=True, exist_ok=True)
        out_dir.mkdir(parents=True, exist_ok=True)

        write_jsonl(input_dir / "part-1.json", batch1)
        run_once(spark, input_dir, out_dir, ckpt)
        ids1 = read_output_ids(out_dir)
        print("AFTER_RUN1_IDS:", ids1)
        print("AFTER_RUN1_COUNT:", len(ids1))

        run_once(spark, input_dir, out_dir, ckpt)
        ids2 = read_output_ids(out_dir)
        print("AFTER_RESTART_NO_NEW_DATA_IDS:", ids2)
        print("AFTER_RESTART_NO_NEW_DATA_COUNT:", len(ids2))
        print("NO_DOUBLE_COUNT:", ids1 == ids2 == ["R1", "R2"])

        write_jsonl(input_dir / "part-2.json", batch2)
        run_once(spark, input_dir, out_dir, ckpt)
        ids3 = read_output_ids(out_dir)
        print("AFTER_NEW_FILE_IDS:", ids3)
        print("AFTER_NEW_FILE_COUNT:", len(ids3))
        print("FINAL_OK:", ids3 == ["R1", "R2", "R3"])
        check("CHECKPOINT_DIR_EXISTS", ckpt.exists())
        check(
            "STR06_OK",
            ids1 == ["R1", "R2"]
            and ids2 == ["R1", "R2"]
            and ids3 == ["R1", "R2", "R3"]
            and ckpt.exists(),
        )

    spark.stop()


if __name__ == "__main__":
    main()
