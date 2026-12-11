"""STR-04: late data across micro-batches using persistent Spark watermark.

Batch 1 advances max event time to 00:05 (frontier -> 00:02).
Batch 2 injects late_inside (E5) and late_outside (E6).
Records accepted vs rejected outputs.
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from streaming.src.late_data import PersistentWatermark, split_on_persistent_watermark
from streaming.src.spark_session import build_spark
from streaming.tests._check import check, expect_eq

SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("cell_id", StringType()),
        StructField("end_ts", StringType()),
        StructField("outcome", StringType()),
        StructField("tag", StringType()),
    ]
)

BATCH1 = [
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
    {
        "event_id": "E4",
        "cell_id": "CELL0001",
        "end_ts": "2026-01-01 00:05:00",
        "outcome": "COMPLETED",
        "tag": "advance_wm",
    },
]

BATCH2 = [
    {
        "event_id": "E5",
        "cell_id": "CELL0001",
        "end_ts": "2026-01-01 00:02:20",
        "outcome": "DROPPED",
        "tag": "late_inside_3min",
    },
    {
        "event_id": "E6",
        "cell_id": "CELL0001",
        "end_ts": "2026-01-01 00:00:10",
        "outcome": "FAILED",
        "tag": "late_outside_3min",
    },
]


def _write(path: Path, rows: list[dict]) -> None:
    path.write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n",
        encoding="utf-8",
    )


def _ids(df) -> list[str]:
    return sorted(r.event_id for r in df.select("event_id").collect())


def main() -> None:
    spark = build_spark("str04-late-multibatch")
    spark.sparkContext.setLogLevel("WARN")

    with tempfile.TemporaryDirectory(dir=r"C:\hadoop") as tmp:
        tmp_path = Path(tmp)
        state = tmp_path / "watermark_state.json"
        accepted_dir = tmp_path / "accepted"
        rejected_dir = tmp_path / "rejected"
        accepted_dir.mkdir()
        rejected_dir.mkdir()

        wm = PersistentWatermark(state, watermark_seconds=180)

        # --- Micro-batch 1: advance watermark ---
        df1 = spark.createDataFrame(BATCH1, schema=SCHEMA).withColumn(
            "event_time", F.to_timestamp("end_ts", "yyyy-MM-dd HH:mm:ss")
        )
        check("BATCH1_FRONTIER_NONE", wm.frontier_unix() is None)
        on1, late1, stats1 = split_on_persistent_watermark(df1, wm)
        a1, r1 = _ids(on1), _ids(late1)
        _write(accepted_dir / "batch-00001.json", [{"event_id": i} for i in a1])
        _write(rejected_dir / "batch-00001.json", [{"event_id": i} for i in r1])
        print("BATCH1_STATS:", stats1)
        print("BATCH1_ACCEPTED:", a1)
        print("BATCH1_REJECTED:", r1)
        expect_eq("BATCH1_ALL_ACCEPTED", a1, ["E1", "E2", "E3", "E4"])
        expect_eq("BATCH1_NONE_REJECTED", r1, [])
        check("BATCH1_MAX_SET", wm.max_event_unix is not None)
        expect_eq(
            "BATCH1_FRONTIER_IS_MAX_MINUS_180",
            wm.frontier_unix(),
            int(wm.max_event_unix) - 180,
        )

        # --- Micro-batch 2: late inside + late outside ---
        df2 = spark.createDataFrame(BATCH2, schema=SCHEMA).withColumn(
            "event_time", F.to_timestamp("end_ts", "yyyy-MM-dd HH:mm:ss")
        )
        on2, late2, stats2 = split_on_persistent_watermark(df2, wm)
        a2, r2 = _ids(on2), _ids(late2)
        _write(accepted_dir / "batch-00002.json", [{"event_id": i} for i in a2])
        _write(rejected_dir / "batch-00002.json", [{"event_id": i} for i in r2])
        print("BATCH2_STATS:", stats2)
        print("BATCH2_ACCEPTED:", a2)
        print("BATCH2_REJECTED:", r2)
        expect_eq("BATCH2_ACCEPTS_E5", a2, ["E5"])
        expect_eq("BATCH2_REJECTS_E6", r2, ["E6"])
        check("STATE_FILE_EXISTS", state.exists())
        print("WATERMARK_STATE:", state.read_text(encoding="utf-8"))

        evidence = {
            "watermark_seconds": 180,
            "batch1": {"accepted": a1, "rejected": r1, "stats": stats1},
            "batch2": {"accepted": a2, "rejected": r2, "stats": stats2},
        }
        evidence_path = tmp_path / "late_multibatch_evidence.json"
        evidence_path.write_text(
            json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        print("EVIDENCE:", evidence_path)
        print("STR04_MULTIBATCH_WATERMARK_OK: True")

    spark.stop()


if __name__ == "__main__":
    main()
