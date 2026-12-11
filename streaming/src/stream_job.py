"""Unified Spark Structured Streaming job (Member 2 STR-01..06).

Kafka/file -> quality/quarantine -> late raw side-channel -> watermark dedup
-> 1-min KPI -> alerts -> unique snapshots for Member 3.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.src.alerts import detect_drop_alerts
from streaming.src.dedup import DEFAULT_WATERMARK, dedup_streaming
from streaming.src.kafka_source import (
    DEFAULT_BOOTSTRAP,
    DEFAULT_FAIL_ON_DATA_LOSS,
    read_cdr_stream_from_kafka,
    topic_for,
)
from streaming.src.kpi import aggregate_cell_minute_kpi_streaming
from streaming.src.late_data import (
    DEFAULT_WATERMARK_SECONDS,
    PersistentWatermark,
    mark_windows_final,
    split_on_persistent_watermark,
)
from streaming.src.quality import add_quality_flags, split_valid_and_quarantine
from streaming.src.schema import CDR_SCHEMA
from streaming.src.sink import atomic_write_json_lines
from streaming.src.spark_session import build_spark

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DATA = ROOT / "ingestion" / "data"
DEFAULT_CHECKPOINT_ROOT = Path(
    os.environ.get("CDR_CHECKPOINT_ROOT", r"C:\hadoop\cdr-checkpoints")
)
DEFAULT_OUT_ROOT = Path(os.environ.get("CDR_STREAM_OUT", r"C:\hadoop\cdr-stream-out"))

CDR_COLS = [
    "event_id",
    "subscriber_id",
    "cell_id",
    "start_ts",
    "end_ts",
    "outcome",
    "schema_version",
]

LINEAGE_COLS = [
    "raw_json",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
    "kafka_key",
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
    "batch_id",
    "updated_at",
]

ALERT_COLS = [
    "alert_id",
    "cell_id",
    "region_id",
    "start_window",
    "end_window",
    "completed",
    "dropped",
    "failed",
    "attempts",
    "drop_rate",
    "fail_rate",
    "alert_type",
    "first_triggered_at",
    "last_window_start",
    "is_final",
    "batch_id",
    "updated_at",
]


def _ascii_path(path: Path) -> str:
    path.mkdir(parents=True, exist_ok=True)
    return str(path.resolve())


def _prepare_input(df: DataFrame) -> DataFrame:
    """Keep CDR fields plus Kafka lineage when present (STR-02)."""
    cols = [c for c in CDR_COLS + LINEAGE_COLS if c in df.columns]
    return df.select(*cols)


def _is_empty(df: DataFrame) -> bool:
    return len(df.take(1)) == 0


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_json_rows(rows: list[dict], target: Path) -> None:
    """Atomic JSONL write (temp + os.replace) — safe under crash mid-write."""
    atomic_write_json_lines(rows, Path(target))


def _write_batch_json(df: DataFrame, path: Path, batch_id: int, label: str) -> int:
    if _is_empty(df):
        print(f"{label}_BATCH {batch_id}: empty")
        return 0
    path.mkdir(parents=True, exist_ok=True)
    target = path / f"part-batch-{batch_id:05d}.json"
    rows = [row.asDict(recursive=True) for row in df.collect()]
    _write_json_rows(rows, target)
    print(f"{label}_BATCH {batch_id}: rows={len(rows)} -> {target}")
    return len(rows)


def _log_kafka_offsets(df: DataFrame, batch_id: int, label: str) -> None:
    if "kafka_partition" not in df.columns or "kafka_offset" not in df.columns:
        return
    if _is_empty(df):
        return
    stats = (
        df.groupBy("kafka_topic", "kafka_partition")
        .agg(
            F.min("kafka_offset").alias("min_offset"),
            F.max("kafka_offset").alias("max_offset"),
            F.count("*").alias("n"),
        )
        .orderBy("kafka_partition")
        .collect()
    )
    for row in stats:
        print(
            f"{label}_OFFSETS batch={batch_id} "
            f"topic={row['kafka_topic']} part={row['kafka_partition']} "
            f"min={row['min_offset']} max={row['max_offset']} n={row['n']}"
        )


def _read_jsonl_rows(path: Path) -> list[dict]:
    if not path.exists():
        return []
    rows: list[dict] = []
    with path.open(encoding="utf-8") as f:
        for line in f:
            if line.strip():
                rows.append(json.loads(line))
    return rows


def _kpi_key(row: dict) -> tuple:
    return (row.get("cell_id"), str(row.get("start_window")))


def _alert_key(row: dict) -> str:
    return str(row.get("alert_id") or "")


def _upsert_by_key(
    existing: list[dict],
    incoming: list[dict],
    key_fn,
    prefer_batch: bool = True,
) -> list[dict]:
    by_key: dict = {key_fn(r): r for r in existing if key_fn(r) not in (None, "", (None, "None"))}
    for row in incoming:
        key = key_fn(row)
        if key in (None, "", (None, "None")):
            continue
        prev = by_key.get(key)
        if prev is None:
            by_key[key] = row
            continue
        if prefer_batch:
            prev_b = int(prev.get("batch_id") or -1)
            new_b = int(row.get("batch_id") or -1)
            if new_b >= prev_b:
                by_key[key] = row
        else:
            by_key[key] = row
    return list(by_key.values())


def _write_snapshot(rows: list[dict], snapshot_path: Path, label: str) -> int:
    _write_json_rows(rows, snapshot_path)
    print(f"{label}_SNAPSHOT: rows={len(rows)} -> {snapshot_path.name}")
    return len(rows)


def _apply_is_final_watermark(rows: list[dict], watermark_seconds: int) -> list[dict]:
    """Set is_final from max end_window - watermark (deterministic, no blind all-true)."""
    max_end = None
    for row in rows:
        end = row.get("end_window")
        if end is None:
            continue
        end_s = str(end)
        if max_end is None or end_s > str(max_end):
            max_end = end_s
    if max_end is None:
        for row in rows:
            row["is_final"] = True
        return rows

    # Compare as timestamps via string ISO / Spark default str; fall back to all closed
    # when finalize_complete is used separately.
    try:
        from datetime import datetime as dt

        def _parse(v: str) -> dt:
            for fmt in (
                "%Y-%m-%dT%H:%M:%SZ",
                "%Y-%m-%d %H:%M:%S",
                "%Y-%m-%dT%H:%M:%S.%fZ",
                "%Y-%m-%dT%H:%M:%S",
            ):
                try:
                    return dt.strptime(str(v).replace("+00:00", ""), fmt)
                except ValueError:
                    continue
            return dt.fromisoformat(str(v).replace("Z", "+00:00").replace("+00:00", ""))

        max_dt = _parse(max_end)
        frontier = max_dt.timestamp() - watermark_seconds
        for row in rows:
            try:
                end_dt = _parse(row.get("end_window"))
                row["is_final"] = end_dt.timestamp() <= frontier
            except Exception:
                row["is_final"] = False
    except Exception:
        for row in rows:
            row["is_final"] = False
    return rows


def finalize_kpi_dir(
    kpi_dir: Path,
    *,
    watermark_seconds: int = DEFAULT_WATERMARK_SECONDS,
    finalize_complete: bool = False,
) -> int:
    """Build unique Member-3 snapshot from current/batches with watermark is_final."""
    current = kpi_dir / "part-current.json"
    batches_dir = kpi_dir / "_batches"
    rows: list[dict] = []
    if current.exists():
        rows = _read_jsonl_rows(current)
    else:
        for p in sorted(batches_dir.glob("part-batch-*.json")) if batches_dir.exists() else []:
            rows = _upsert_by_key(rows, _read_jsonl_rows(p), _kpi_key)
        for p in sorted(kpi_dir.glob("part-batch-*.json")):
            rows = _upsert_by_key(rows, _read_jsonl_rows(p), _kpi_key)

    if not rows:
        return 0

    if finalize_complete:
        for row in rows:
            row["is_final"] = True
    else:
        rows = _apply_is_final_watermark(rows, watermark_seconds)

    # Drop versioning columns from Member-3 contract view? Keep them for upsert audit.
    target = kpi_dir / "part-finalized.json"
    _write_json_rows(rows, target)
    final_n = sum(1 for r in rows if r.get("is_final"))
    open_n = len(rows) - final_n
    print(
        "FINALIZED_KPI_ROWS:",
        len(rows),
        "final=",
        final_n,
        "open=",
        open_n,
        "->",
        target.name,
    )
    return len(rows)


def finalize_alerts_dir(alerts_dir: Path) -> int:
    """Unique alert snapshot keyed by alert_id (latest batch wins)."""
    current = alerts_dir / "part-current.json"
    batches_dir = alerts_dir / "_batches"
    rows: list[dict] = []
    if current.exists():
        rows = _read_jsonl_rows(current)
    else:
        for p in sorted(batches_dir.glob("part-batch-*.json")) if batches_dir.exists() else []:
            rows = _upsert_by_key(rows, _read_jsonl_rows(p), _alert_key)
        for p in sorted(alerts_dir.glob("part-batch-*.json")):
            rows = _upsert_by_key(rows, _read_jsonl_rows(p), _alert_key)

    # Deduplicate again by alert_id
    rows = _upsert_by_key([], rows, _alert_key)

    # Synchronize alert finality with the matching KPI.
    kpi_path = alerts_dir.parent / "kpi" / "part-finalized.json"

    if rows:
        if not kpi_path.is_file():
            raise RuntimeError("Finalized KPI snapshot missing")

        kpi_index = {
            _kpi_key(row): row
            for row in _read_jsonl_rows(kpi_path)
        }

        for row in rows:
            key = _kpi_key(row)

            if key not in kpi_index:
                raise RuntimeError(
                    f"Matching KPI missing: {key}"
                )

            row["is_final"] = kpi_index[key]["is_final"]
    if not rows:
        return 0
    target = alerts_dir / "part-finalized.json"
    _write_json_rows(rows, target)
    print("FINALIZED_ALERT_ROWS:", len(rows), "->", target.name)
    return len(rows)


def _load_kpi_snapshot_df(spark, kpi_dir: Path) -> DataFrame | None:
    """Load latest unique KPI snapshot only (no multi-file double-count)."""
    current = kpi_dir / "part-current.json"
    finalized = kpi_dir / "part-finalized.json"
    path = current if current.exists() else finalized if finalized.exists() else None
    if path is None or path.stat().st_size == 0:
        return None
    hist = spark.read.json(str(path))
    if _is_empty(hist):
        return None
    for col_name in ("start_window", "end_window"):
        if col_name in hist.columns:
            hist = hist.withColumn(col_name, F.to_timestamp(col_name))
    return hist


def _read_source(
    spark,
    *,
    source: str,
    dataset: str,
    bootstrap: str,
    starting_offsets: str,
    file_input: Path | None,
    fail_on_data_loss: bool,
) -> tuple[DataFrame, str]:
    if source == "kafka":
        topic = topic_for(dataset, "cdr")
        raw = read_cdr_stream_from_kafka(
            spark,
            bootstrap=bootstrap,
            topic=topic,
            starting_offsets=starting_offsets,
            fail_on_data_loss=fail_on_data_loss,
        )
        return raw, topic

    if file_input is None:
        raise ValueError("--file-input is required when --source file")
    # maxFilesPerTrigger=1 => real multi micro-batch watermark advancement (STR-04).
    raw = (
        spark.readStream.schema(CDR_SCHEMA)
        .option("maxFilesPerTrigger", "1")
        .json(_ascii_path(file_input))
    )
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
    finalize_complete: bool = False,
    fail_on_data_loss: bool = DEFAULT_FAIL_ON_DATA_LOSS,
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
        fail_on_data_loss=fail_on_data_loss,
    )
    prepared = _prepare_input(raw)
    flagged = add_quality_flags(prepared, inventory)
    valid_df, quarantine_df = split_valid_and_quarantine(flagged)

    out_dir = out_root / dataset
    ckpt_dir = checkpoint_root / f"{dataset}-{source}"
    for name in ("quarantine", "kpi", "alerts", "late"):
        (out_dir / name).mkdir(parents=True, exist_ok=True)
        (out_dir / name / "_batches").mkdir(parents=True, exist_ok=True)
    (out_dir / "late" / "_accepted").mkdir(parents=True, exist_ok=True)

    def _quarantine_batch(batch: DataFrame, batch_id: int) -> None:
        _log_kafka_offsets(batch, batch_id, "QUARANTINE")
        _write_batch_json(batch, out_dir / "quarantine" / "_batches", batch_id, "QUARANTINE")

    q_writer = (
        quarantine_df.writeStream.outputMode("append")
        .foreachBatch(_quarantine_batch)
        .option("checkpointLocation", _ascii_path(ckpt_dir / "quarantine"))
        .queryName(f"quarantine-{dataset}-{source}")
    )

    valid_timed = valid_df.withColumn("event_time", F.col("parsed_end_ts"))

    # Cross-batch Spark-style watermark state (not max-inside-batch).
    wm_state_path = out_dir / "late" / "watermark_state.json"
    persistent_wm = PersistentWatermark(
        wm_state_path, watermark_seconds=DEFAULT_WATERMARK_SECONDS
    )

    def _late_batch(batch_df: DataFrame, batch_id: int) -> None:
        """Persist late-outside rows using persistent Spark watermark (STR-04)."""
        if _is_empty(batch_df):
            print(f"LATE_BATCH {batch_id}: empty")
            return
        _log_kafka_offsets(batch_df, batch_id, "LATE_SRC")
        on_time, late_outside, stats = split_on_persistent_watermark(
            batch_df, persistent_wm, event_time_col="event_time"
        )
        late_n = _write_batch_json(
            late_outside, out_dir / "late" / "_batches", batch_id, "LATE"
        )
        # Accepted side-channel evidence (on-time / late-inside)
        accepted_n = _write_batch_json(
            on_time, out_dir / "late" / "_accepted", batch_id, "ACCEPTED"
        )
        print(
            f"LATE_SPLIT batch={batch_id} on_time={accepted_n} late_outside={late_n} "
            f"frontier_before={stats['frontier_before']} "
            f"batch_max={stats['batch_max_event_time']} "
            f"frontier_after={stats['frontier_after']}"
        )

    late_writer = (
        valid_timed.writeStream.outputMode("append")
        .foreachBatch(_late_batch)
        .option("checkpointLocation", _ascii_path(ckpt_dir / "late"))
        .queryName(f"late-{dataset}-{source}")
    )

    deduped = dedup_streaming(valid_timed, event_time_col="event_time")
    kpi_stream = aggregate_cell_minute_kpi_streaming(deduped, watermark=None)

    def _kpi_batch(batch_df: DataFrame, batch_id: int) -> None:
        if _is_empty(batch_df):
            print(f"KPI_BATCH {batch_id}: empty")
            return

        enriched = batch_df.join(inventory_b, on="cell_id", how="left")
        # Watermark-based is_final for this micro-batch
        max_end = enriched.agg(F.max("end_window").alias("m")).collect()[0]["m"]
        if max_end is None:
            enriched = enriched.withColumn("is_final", F.lit(True))
        else:
            enriched = enriched.withColumn("ref_time", F.lit(max_end))
            enriched = mark_windows_final(
                enriched,
                watermark_seconds=DEFAULT_WATERMARK_SECONDS,
                reference_time_col="ref_time",
            ).drop("ref_time")

        updated_at = _now_iso()
        selected = (
            enriched.withColumn("batch_id", F.lit(int(batch_id)))
            .withColumn("updated_at", F.lit(updated_at))
            .select(*KPI_COLS)
        )
        incoming = [row.asDict(recursive=True) for row in selected.collect()]
        _write_batch_json(selected, out_dir / "kpi" / "_batches", batch_id, "KPI")

        existing = _read_jsonl_rows(out_dir / "kpi" / "part-current.json")
        merged = _upsert_by_key(existing, incoming, _kpi_key)
        merged = _apply_is_final_watermark(merged, DEFAULT_WATERMARK_SECONDS)
        _write_snapshot(merged, out_dir / "kpi" / "part-current.json", "KPI")

        # Alerts from latest unique KPI snapshot only (no double-count)
        hist = _load_kpi_snapshot_df(spark, out_dir / "kpi")
        alert_input = hist if hist is not None else selected
        alerts = detect_drop_alerts(alert_input)
        alerts = (
            alerts.withColumn("batch_id", F.lit(int(batch_id)))
            .withColumn("updated_at", F.lit(updated_at))
        )
        # Ensure ALERT_COLS present
        for c in ALERT_COLS:
            if c not in alerts.columns:
                alerts = alerts.withColumn(c, F.lit(None))
        alerts = alerts.select(*ALERT_COLS)
        alert_rows = [row.asDict(recursive=True) for row in alerts.collect()]
        _write_batch_json(alerts, out_dir / "alerts" / "_batches", batch_id, "ALERT")

        prev_alerts = _read_jsonl_rows(out_dir / "alerts" / "part-current.json")
        # Preserve first_triggered_at on upsert
        by_id = {_alert_key(r): r for r in prev_alerts}
        for row in alert_rows:
            aid = _alert_key(row)
            prev = by_id.get(aid)
            if prev and prev.get("first_triggered_at") and not row.get("first_triggered_at"):
                row["first_triggered_at"] = prev["first_triggered_at"]
            elif prev and prev.get("first_triggered_at"):
                # keep earliest first_triggered_at
                row["first_triggered_at"] = prev.get("first_triggered_at")
        merged_alerts = _upsert_by_key(prev_alerts, alert_rows, _alert_key)
        _write_snapshot(merged_alerts, out_dir / "alerts" / "part-current.json", "ALERT")

        open_n = sum(1 for r in merged if not r.get("is_final"))
        final_n = len(merged) - open_n
        print(
            f"KPI_FINAL_BREAKDOWN batch={batch_id} final={final_n} open={open_n} "
            f"unique_keys={len(merged)} alerts={len(merged_alerts)}"
        )

    kpi_writer = (
        kpi_stream.writeStream.outputMode("update")
        .foreachBatch(_kpi_batch)
        .option("checkpointLocation", _ascii_path(ckpt_dir / "kpi"))
        .queryName(f"kpi-{dataset}-{source}")
    )

    if once:
        q_writer = q_writer.trigger(availableNow=True)
        late_writer = late_writer.trigger(availableNow=True)
        kpi_writer = kpi_writer.trigger(availableNow=True)

    q = q_writer.start()
    late_q = late_writer.start()
    kpi = kpi_writer.start()

    print("SOURCE:", source)
    print("SOURCE_LABEL:", source_label)
    print("OUT:", out_dir)
    print("CHECKPOINT:", ckpt_dir)
    print("WATERMARK:", DEFAULT_WATERMARK)
    print("FAIL_ON_DATA_LOSS:", fail_on_data_loss)
    print("ONCE:", once)
    print("FINALIZE_COMPLETE:", finalize_complete)

    if once:
        q.awaitTermination()
        late_q.awaitTermination()
        kpi.awaitTermination()
        if finalize:
            finalize_kpi_dir(
                out_dir / "kpi",
                watermark_seconds=DEFAULT_WATERMARK_SECONDS,
                finalize_complete=finalize_complete,
            )
            finalize_alerts_dir(out_dir / "alerts")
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
        help="skip end-of-input snapshot finalize",
    )
    parser.add_argument(
        "--finalize-complete",
        action="store_true",
        help="after drain, mark all KPI windows is_final=true (finite input handoff)",
    )
    parser.add_argument(
        "--fail-on-data-loss",
        default=None,
        choices=["true", "false"],
        help="Kafka failOnDataLoss (default from CDR_FAIL_ON_DATA_LOSS / true)",
    )
    args = parser.parse_args()
    if args.fail_on_data_loss is None:
        fail = DEFAULT_FAIL_ON_DATA_LOSS
    else:
        fail = args.fail_on_data_loss == "true"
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
        finalize_complete=args.finalize_complete,
        fail_on_data_loss=fail,
    )


if __name__ == "__main__":
    main()
