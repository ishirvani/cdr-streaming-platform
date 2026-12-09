"""Late-data tagging and backfill helpers (Member 2 / STR-04 / STR-06).

Spark watermark semantics (cross-batch):
  watermark_frontier = max(event_time seen so far) - delay
  frontier only moves forward; first batch has no frontier yet.
  Rows with event_time < frontier are late_outside.

Frontier state is stored as unix epoch seconds to avoid JVM/PySpark TZ drift.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.src.sink import write_json_lines

DEFAULT_WATERMARK = "3 minutes"
DEFAULT_WATERMARK_SECONDS = 180


def ensure_event_time(df: DataFrame, source_col: str = "parsed_end_ts") -> DataFrame:
    if "event_time" in df.columns:
        return df
    return df.withColumn("event_time", F.col(source_col))


def _iso_from_unix(ts: int | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def spark_max_event_unix(df: DataFrame, event_time_col: str = "event_time") -> int | None:
    row = df.agg(F.max(F.unix_timestamp(F.col(event_time_col))).alias("mx")).collect()[0]
    val = row["mx"]
    return None if val is None else int(val)


class PersistentWatermark:
    """Cross-micro-batch watermark frontier matching Spark Structured Streaming."""

    def __init__(
        self,
        state_path: str | Path,
        watermark_seconds: int = DEFAULT_WATERMARK_SECONDS,
    ) -> None:
        self.state_path = Path(state_path)
        self.watermark_seconds = int(watermark_seconds)
        self.max_event_unix = self._load()

    def _load(self) -> int | None:
        if not self.state_path.exists():
            return None
        try:
            payload = json.loads(self.state_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
        raw = payload.get("max_event_unix")
        if raw is not None:
            return int(raw)
        # Backward compat: ISO string
        iso = payload.get("max_event_time")
        if not iso:
            return None
        try:
            text = str(iso).replace("Z", "+00:00")
            dt = datetime.fromisoformat(text)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.timestamp())
        except ValueError:
            return None

    def save(self) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_suffix(self.state_path.suffix + ".tmp")
        payload = {
            "max_event_unix": self.max_event_unix,
            "max_event_time": _iso_from_unix(self.max_event_unix),
            "watermark_seconds": self.watermark_seconds,
            "frontier_unix": self.frontier_unix(),
            "frontier": _iso_from_unix(self.frontier_unix()),
        }
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self.state_path)

    def frontier_unix(self) -> int | None:
        if self.max_event_unix is None:
            return None
        return int(self.max_event_unix) - self.watermark_seconds

    def frontier_iso(self) -> str | None:
        return _iso_from_unix(self.frontier_unix())

    def observe_max_unix(self, batch_max_unix: int | None) -> int | None:
        if batch_max_unix is None:
            return self.max_event_unix
        batch_max_unix = int(batch_max_unix)
        if self.max_event_unix is None or batch_max_unix > self.max_event_unix:
            self.max_event_unix = batch_max_unix
        return self.max_event_unix


def tag_late_outside_frontier(
    df: DataFrame,
    event_time_col: str = "event_time",
    frontier_col: str = "watermark_frontier",
) -> DataFrame:
    """Mark rows older than an explicit watermark frontier timestamp column."""
    return df.withColumn(
        "is_late_outside",
        F.col(frontier_col).isNotNull() & (F.col(event_time_col) < F.col(frontier_col)),
    )


def tag_late_outside_unix(
    df: DataFrame,
    frontier_unix: int | None,
    event_time_col: str = "event_time",
) -> DataFrame:
    """Mark late rows by comparing unix_timestamp(event_time) to frontier_unix."""
    if frontier_unix is None:
        return (
            df.withColumn("watermark_frontier", F.lit(None).cast("timestamp"))
            .withColumn("is_late_outside", F.lit(False))
        )
    return df.withColumn(
        "watermark_frontier",
        F.to_timestamp(F.from_unixtime(F.lit(int(frontier_unix)))),
    ).withColumn(
        "is_late_outside",
        F.unix_timestamp(F.col(event_time_col)) < F.lit(int(frontier_unix)),
    )


def with_frontier_from_max_event(
    df: DataFrame,
    event_time_col: str = "event_time",
    watermark_seconds: int = DEFAULT_WATERMARK_SECONDS,
) -> DataFrame:
    """Batch-only helper: frontier = max(event_time) - delay inside one DataFrame."""
    max_et = df.agg(F.max(event_time_col).alias("max_et")).collect()[0]["max_et"]
    if max_et is None:
        return df.withColumn("watermark_frontier", F.lit(None).cast("timestamp"))
    frontier = F.lit(max_et).cast("timestamp") - F.expr(
        f"INTERVAL {watermark_seconds} seconds"
    )
    return df.withColumn("watermark_frontier", frontier)


def split_on_persistent_watermark(
    df: DataFrame,
    watermark: PersistentWatermark,
    event_time_col: str = "event_time",
) -> tuple[DataFrame, DataFrame, dict]:
    """Split using Spark-style cross-batch watermark; then advance state.

    Returns (on_time, late_outside, stats).
    """
    frontier_before = watermark.frontier_unix()
    tagged = tag_late_outside_unix(
        df, frontier_before, event_time_col=event_time_col
    )
    on_time = tagged.filter(~F.col("is_late_outside"))
    late_outside = tagged.filter(F.col("is_late_outside"))

    batch_max_unix = spark_max_event_unix(df, event_time_col=event_time_col)
    watermark.observe_max_unix(batch_max_unix)
    watermark.save()

    stats = {
        "frontier_before": _iso_from_unix(frontier_before),
        "frontier_before_unix": frontier_before,
        "batch_max_event_time": _iso_from_unix(batch_max_unix),
        "batch_max_unix": batch_max_unix,
        "max_event_time_after": _iso_from_unix(watermark.max_event_unix),
        "frontier_after": watermark.frontier_iso(),
        "watermark_seconds": watermark.watermark_seconds,
    }
    return on_time, late_outside, stats


def split_on_time_and_late(df: DataFrame, event_time_col: str = "event_time"):
    """Return (on_time_or_late_inside, late_outside) using max-event frontier (batch)."""
    tagged = tag_late_outside_frontier(
        with_frontier_from_max_event(df, event_time_col=event_time_col)
    )
    on_time = tagged.filter(~F.col("is_late_outside"))
    late_outside = tagged.filter(F.col("is_late_outside"))
    return on_time, late_outside


def write_late_raw_snapshot(late_df: DataFrame, output_path: str) -> None:
    """Persist raw late-outside rows for offline backfill."""
    cols = [
        c
        for c in late_df.columns
        if c not in ("is_late_outside", "watermark_frontier")
    ]
    write_json_lines(late_df.select(*cols), output_path)


def mark_windows_final(
    kpi_df: DataFrame,
    watermark_seconds: int = DEFAULT_WATERMARK_SECONDS,
    reference_time_col: str | None = None,
) -> DataFrame:
    """Set is_final from window end vs watermark frontier."""
    if reference_time_col is None:
        return kpi_df.withColumn("is_final", F.lit(True))

    frontier = F.col(reference_time_col) - F.expr(
        f"INTERVAL {watermark_seconds} seconds"
    )
    return kpi_df.withColumn("is_final", F.col("end_window") <= frontier)
