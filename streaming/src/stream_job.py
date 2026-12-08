"""Unified Spark Structured Streaming job (Member 2 STR-01..06).

Kafka/file -> quality/quarantine -> watermark dedup -> 1-min KPI -> alerts -> snapshots.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.src.alerts import detect_drop_alerts
from streaming.src.dedup import DEFAULT_WATERMARK, dedup_streaming
from streaming.src.kafka_source import (
    DEFAULT_BOOTSTRAP,
    read_cdr_stream_from_kafka,
    topic_for,
)
from streaming.src.kpi import aggregate_cell_minute_kpi_streaming
from streaming.src.quality import add_quality_flags, split_valid_and_quarantine
from streaming.src.schema import CDR_SCHEMA
from streaming.src.spark_session import build_spark

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DATA = ROOT / "ingestion" / "data"
DEFAULT_CHECKPOINT_ROOT = Path(
    os.environ.get("CDR_CHECKPOINT_ROOT", r"C:\hadoop\cdr-checkpoints")
)
DEFAULT_OUT_ROOT = Path(os.environ.get("CDR_STREAM_OUT", r"C:\hadoop\cdr-stream-out"))
WATERMARK_SECONDS = 180

CDR_COLS = [
    "event_id",
    "subscriber_id",
    "cell_id",
    "start_ts",
    "end_ts",
    "outcome",
    "schema_version",
]

KPI_COLS = [
    "cell_id",
    "region_id",
    "start_window",
    "end_window",
    "attempts",
    "completed",
    "dropped",
    "failed",
    "drop_rate",
    "fail_rate",
    "is_final",
]


def _ascii_path(path: Path) -> str:
    path.mkdir(parents=True, exist_ok=True)
    return str(path.resolve())


def _cdr_only(df: DataFrame) -> DataFrame:
    cols = [c for c in CDR_COLS if c in df.columns]
    return df.select(*cols)


def _is_empty(df: DataFrame) -> bool:
    return len(df.take(1)) == 0


def _write_batch_json(df: DataFrame, path: Path, batch_id: int, label: str) -> int:
    if _is_empty(df):
        print(f"{label}_BATCH {batch_id}: empty")
        return 0
    path.mkdir(parents=True, exist_ok=True)
    target = path / f"part-batch-{batch_id:05d}.json"
    rows = [row.asDict(recursive=True) for row in df.collect()]
    with target.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
    print(f"{label}_BATCH {batch_id}: rows={len(rows)} -> {target.name}")
    return len(rows)


def _mark_is_final(kpi_df: DataFrame) -> DataFrame:
    """Open windows (within last watermark horizon of max end) stay is_final=false."""
    max_end = kpi_df.agg(F.max("end_window").alias("m")).collect()[0]["m"]
    if max_end is None:
        return kpi_df.withColumn("is_final", F.lit(True))
    frontier = F.lit(max_end) - F.expr(f"INTERVAL {WATERMARK_SECONDS} seconds")
    return kpi_df.withColumn("is_final", F.col("end_window") <= frontier)


def _load_kpi_history(spark, kpi_dir: Path) -> DataFrame | None:
    files = list(kpi_dir.glob("*.json"))
    if not files:
        return None
    hist = spark.read.json(str(kpi_dir))
    for col_name in ("start_window", "end_window"):
        if col_name in hist.columns:
            hist = hist.withColumn(col_name, F.to_timestamp(col_name))
    missing = [c for c in KPI_COLS if c not in hist.columns]
    for c in missing:
        hist = hist.withColumn(c, F.lit(None))
    return hist.select(*KPI_COLS)


def finalize_kpi_dir(kpi_dir: Path) -> int:
    """End-of-input backfill: one deduped snapshot with is_final=true for Member 3."""
    files = [p for p in kpi_dir.glob("*.json") if p.name != "part-finalized.json"]
    if not files:
        return 0
    by_key: dict[tuple, dict] = {}
    for p in files:
        for line in p.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            row["is_final"] = True
            key = (row.get("cell_id"), str(row.get("start_window")))
            by_key[key] = row
    rows = list(by_key.values())
    target = kpi_dir / "part-finalized.json"
    with target.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
    print("FINALIZED_KPI_ROWS:", len(rows), "->", target.name)
    return len(rows)


def _read_source(
    spark,
    *,
    source: str,
    dataset: str,
    bootstrap: str,
    starting_offsets: str,
    file_input: Path | None,
) -> tuple[DataFrame, str]:
    if source == "kafka":
        topic = topic_for(dataset, "cdr")
        raw = read_cdr_stream_from_kafka(
            spark,
            bootstrap=bootstrap,
            topic=topic,
            starting_offsets=starting_offsets,
        )
        return raw, topic

    if file_input is None:
        raise ValueError("--file-input is required when --source file")
    raw = spark.readStream.schema(CDR_SCHEMA).json(_ascii_path(file_input))
    return raw, str(file_input)


def run_stream(
    dataset: str,
    source: str = "kafka",
    bootstrap: str = DEFAULT_BOOTSTRAP,
    starting_offsets: str = "earliest",
    file_input: Path | None = None,
    out_root: Path = DEFAULT_OUT_ROOT,
    checkpoint_root: Path = DEFAULT_CHECKPOINT_ROOT,
    once: bool = True,
    finalize: bool = True,
) -> None:
    spark = build_spark(f"cdr-stream-{dataset}", with_kafka=(source == "kafka"))
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    inventory_path = DEFAULT_DATA / dataset / "cell_inventory.csv"
    inventory = spark.read.option("header", True).csv(str(inventory_path))
    inventory_b = F.broadcast(
        inventory.select("cell_id", "region_id").dropDuplicates(["cell_id"])
    )

    raw, source_label = _read_source(
        spark,
        source=source,
        dataset=dataset,
        bootstrap=bootstrap,
        starting_offsets=starting_offsets,
        file_input=file_input,
    )
    flagged = add_quality_flags(_cdr_only(raw), inventory)
    valid_df, quarantine_df = split_valid_and_quarantine(flagged)

    out_dir = out_root / dataset
    ckpt_dir = checkpoint_root / f"{dataset}-{source}"
    for name in ("quarantine", "kpi", "alerts", "late"):
        (out_dir / name).mkdir(parents=True, exist_ok=True)

    q_writer = (
        quarantine_df.writeStream.outputMode("append")
        .foreachBatch(
            lambda batch, batch_id: _write_batch_json(
                batch, out_dir / "quarantine", batch_id, "QUARANTINE"
            )
        )
        .option("checkpointLocation", _ascii_path(ckpt_dir / "quarantine"))
        .queryName(f"quarantine-{dataset}-{source}")
    )

    valid_timed = valid_df.withColumn("event_time", F.col("parsed_end_ts"))
    deduped = dedup_streaming(valid_timed, event_time_col="event_time")
    kpi_stream = aggregate_cell_minute_kpi_streaming(deduped, watermark=None)

    def _kpi_batch(batch_df: DataFrame, batch_id: int) -> None:
        if _is_empty(batch_df):
            print(f"KPI_BATCH {batch_id}: empty")
            return

        enriched = batch_df.join(inventory_b, on="cell_id", how="left")
        enriched = _mark_is_final(enriched)
        selected = enriched.select(*KPI_COLS)
        _write_batch_json(selected, out_dir / "kpi", batch_id, "KPI")

        # Alerts need consecutive minutes across batches => use KPI history.
        hist = _load_kpi_history(spark, out_dir / "kpi")
        if hist is not None:
            alert_input = hist.dropDuplicates(["cell_id", "start_window"])
        else:
            alert_input = selected
        alerts = detect_drop_alerts(alert_input)
        _write_batch_json(alerts, out_dir / "alerts", batch_id, "ALERT")

        open_n = selected.filter(~F.col("is_final")).count()
        final_n = selected.filter(F.col("is_final")).count()
        print(f"KPI_FINAL_BREAKDOWN batch={batch_id} final={final_n} open={open_n}")

    kpi_writer = (
        kpi_stream.writeStream.outputMode("update")
        .foreachBatch(_kpi_batch)
        .option("checkpointLocation", _ascii_path(ckpt_dir / "kpi"))
        .queryName(f"kpi-{dataset}-{source}")
    )

    if once:
        q_writer = q_writer.trigger(availableNow=True)
        kpi_writer = kpi_writer.trigger(availableNow=True)

    q = q_writer.start()
    kpi = kpi_writer.start()

    print("SOURCE:", source)
    print("SOURCE_LABEL:", source_label)
    print("OUT:", out_dir)
    print("CHECKPOINT:", ckpt_dir)
    print("WATERMARK:", DEFAULT_WATERMARK)
    print("ONCE:", once)

    if once:
        q.awaitTermination()
        kpi.awaitTermination()
        if finalize:
            finalize_kpi_dir(out_dir / "kpi")
        spark.stop()
    else:
        spark.streams.awaitAnyTermination()


def main() -> None:
    parser = argparse.ArgumentParser(description="CDR Spark streaming job")
    parser.add_argument("--dataset", choices=["dev", "standard"], default="dev")
    parser.add_argument("--source", choices=["kafka", "file"], default="kafka")
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument("--file-input", default=None)
    parser.add_argument("--out", default=str(DEFAULT_OUT_ROOT))
    parser.add_argument("--checkpoint", default=str(DEFAULT_CHECKPOINT_ROOT))
    parser.add_argument("--continuous", action="store_true")
    parser.add_argument(
        "--no-finalize",
        action="store_true",
        help="skip end-of-input is_final=true backfill rewrite",
    )
    args = parser.parse_args()
    run_stream(
        dataset=args.dataset,
        source=args.source,
        bootstrap=args.bootstrap,
        starting_offsets=args.starting_offsets,
        file_input=Path(args.file_input) if args.file_input else None,
        out_root=Path(args.out),
        checkpoint_root=Path(args.checkpoint),
        once=not args.continuous,
        finalize=not args.no_finalize,
    )


if __name__ == "__main__":
    main()
