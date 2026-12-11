"""Deduplicate CDR events by event_id (Member 2 / STR-03)."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

DEFAULT_WATERMARK = "3 minutes"


def drop_duplicate_event_ids(df: DataFrame) -> DataFrame:
    """Batch / local dedup: keep one row per event_id (earliest end_ts)."""
    w = Window.partitionBy("event_id").orderBy(F.col("parsed_end_ts").asc_nulls_last())
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def dedup_streaming(
    df: DataFrame,
    event_time_col: str = "event_time",
    watermark: str = DEFAULT_WATERMARK,
) -> DataFrame:
    """Streaming dedup: watermark bounds state retention, then dropDuplicates.

    Spark keeps dedup state only within the watermark horizon. Duplicates that
    arrive after the horizon are not suppressed here (batch repair / backfill).
    """
    return (
        df.withWatermark(event_time_col, watermark)
        .dropDuplicates(["event_id"])
    )


def repair_duplicates_batch(df: DataFrame) -> DataFrame:
    """Batch repair for duplicates that arrived outside streaming state horizon."""
    return drop_duplicate_event_ids(df)
