"""STR-06: Replay with a FRESH checkpoint reprocesses the same input (new sink)."""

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
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n",
        encoding="utf-8",
    )


def read_ids(out_dir: Path) -> list[str]:
    ids = []
    for p in out_dir.glob("*.json"):
        for line in p.read_text(encoding="utf-8").splitlines():
            if line.strip():
                ids.append(json.loads(line)["event_id"])
    return sorted(set(ids))


def run_once(spark, input_dir: Path, out_dir: Path, ckpt: Path) -> None:
    stream_df = (
        spark.readStream.schema(SCHEMA)
        .option("maxFilesPerTrigger", 10)
        .json(str(input_dir))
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
    spark = build_spark("str06-checkpoint-replay")
    spark.sparkContext.setLogLevel("WARN")

    rows = [
        {
            "event_id": "P1",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:00:10",
            "outcome": "COMPLETED",
        },
        {
            "event_id": "P2",
            "cell_id": "CELL0001",
            "end_ts": "2026-01-01 00:00:40",
            "outcome": "DROPPED",
        },
    ]

    with tempfile.TemporaryDirectory(dir=r"C:\hadoop") as tmp:
        input_dir = Path(tmp) / "input"
        out1 = Path(tmp) / "out1"
        out2 = Path(tmp) / "out2"
        ckpt1 = Path(tmp) / "ckpt1"
        ckpt2 = Path(tmp) / "ckpt2"
        input_dir.mkdir(parents=True, exist_ok=True)
        out1.mkdir(parents=True, exist_ok=True)
        out2.mkdir(parents=True, exist_ok=True)

        write_jsonl(input_dir / "part-1.json", rows)

        run_once(spark, input_dir, out1, ckpt1)
        ids1 = read_ids(out1)
        print("RUN1_IDS:", ids1)

        # Replay = NEW checkpoint + same input => data processed again into new sink
        run_once(spark, input_dir, out2, ckpt2)
        ids2 = read_ids(out2)
        print("REPLAY_IDS:", ids2)
        check("REPLAY_OK", ids1 == ids2 == ["P1", "P2"])
        check("FRESH_CHECKPOINT", ckpt2.exists() and ckpt1 != ckpt2)

    spark.stop()


if __name__ == "__main__":
    main()
