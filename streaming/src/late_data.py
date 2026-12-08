"""Late-data tagging and backfill helpers (Member 2 / STR-04 / STR-06)."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.src.sink import write_json_lines

DEFAULT_WATERMARK = "3 minutes"
DEFAULT_WATERMARK_SECONDS = 180


def ensure_event_time(df: DataFrame, source_col: str = "parsed_end_ts") -> DataFrame:
    if "event_time" in df.columns:
        return df
    return df.withColumn("event_time", F.col(source_col))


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


def with_frontier_from_max_event(
    df: DataFrame,
    event_time_col: str = "event_time",
    watermark_seconds: int = DEFAULT_WATERMARK_SECONDS,
) -> DataFrame:
    """Attach watermark_frontier = max(event_time) - watermark delay (batch helper)."""
    max_et = df.agg(F.max(event_time_col).alias("max_et")).collect()[0]["max_et"]
    if max_et is None:
        return df.withColumn("watermark_frontier", F.lit(None).cast("timestamp"))
    frontier = F.lit(max_et).cast("timestamp") - F.expr(
        f"INTERVAL {watermark_seconds} seconds"
    )
    return df.withColumn("watermark_frontier", frontier)


def split_on_time_and_late(df: DataFrame, event_time_col: str = "event_time"):
    """Return (on_time_or_late_inside, late_outside) using max-event frontier."""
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
    """Set is_final from window end vs watermark frontier.

    Batch / complete datasets (no reference): all windows final.
    Streaming append-mode sinks should set is_final=True explicitly because
    Spark only emits a window after the watermark has passed.
    """
    if reference_time_col is None:
        return kpi_df.withColumn("is_final", F.lit(True))

    frontier = F.col(reference_time_col) - F.expr(
        f"INTERVAL {watermark_seconds} seconds"
    )
    return kpi_df.withColumn("is_final", F.col("end_window") <= frontier)
