"""KPI formulas for CDR cell-minute windows (Member 2 / STR-05)."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.src.late_data import mark_windows_final


def with_event_time(df: DataFrame) -> DataFrame:
    """Use parsed_end_ts as event time for 1-minute windows."""
    if "event_time" in df.columns:
        return df
    return df.withColumn("event_time", F.col("parsed_end_ts"))


def _with_rates(windowed: DataFrame) -> DataFrame:
    return (
        windowed.withColumn(
            "attempts", F.col("completed") + F.col("dropped") + F.col("failed")
        )
        .withColumn(
            "drop_rate",
            F.when(
                (F.col("dropped") + F.col("completed")) == 0,
                F.lit(None).cast("double"),
            ).otherwise(
                F.lit(100.0)
                * F.col("dropped")
                / (F.col("dropped") + F.col("completed"))
            ),
        )
        .withColumn(
            "fail_rate",
            F.when(F.col("attempts") == 0, F.lit(None).cast("double")).otherwise(
                F.lit(100.0) * F.col("failed") / F.col("attempts")
            ),
        )
    )


def _join_region(kpi: DataFrame, inventory_df: DataFrame) -> DataFrame:
    inv = inventory_df.select("cell_id", "region_id").dropDuplicates(["cell_id"])
    return kpi.join(inv, on="cell_id", how="left")


def aggregate_cell_minute_kpi(df: DataFrame, inventory_df: DataFrame) -> DataFrame:
    """Batch aggregate attempts/outcomes per cell_id + 1-minute window on end_ts."""
    base = with_event_time(df)

    windowed = (
        base.groupBy(
            F.col("cell_id"),
            F.window(F.col("event_time"), "1 minute").alias("w"),
        )
        .agg(
            F.sum(F.when(F.col("outcome") == "COMPLETED", 1).otherwise(0)).alias(
                "completed"
            ),
            F.sum(F.when(F.col("outcome") == "DROPPED", 1).otherwise(0)).alias(
                "dropped"
            ),
            F.sum(F.when(F.col("outcome") == "FAILED", 1).otherwise(0)).alias("failed"),
        )
        .withColumn("start_window", F.col("w.start"))
        .withColumn("end_window", F.col("w.end"))
        .drop("w")
    )

    kpi = _join_region(_with_rates(windowed), inventory_df)
    return mark_windows_final(kpi)


def aggregate_cell_minute_kpi_streaming(
    df: DataFrame,
    watermark: str | None = "3 minutes",
) -> DataFrame:
    """Streaming aggregate with event-time window (no inventory join).

    Watermark should usually already be set by dedup_streaming. Pass watermark
    only when this is the first stateful operator on the stream.
    Inventory join and alerts happen in foreachBatch.
    """
    base = with_event_time(df)
    if watermark:
        base = base.withWatermark("event_time", watermark)

    windowed = (
        base.groupBy(
            F.col("cell_id"),
            F.window(F.col("event_time"), "1 minute").alias("w"),
        )
        .agg(
            F.sum(F.when(F.col("outcome") == "COMPLETED", 1).otherwise(0)).alias(
                "completed"
            ),
            F.sum(F.when(F.col("outcome") == "DROPPED", 1).otherwise(0)).alias(
                "dropped"
            ),
            F.sum(F.when(F.col("outcome") == "FAILED", 1).otherwise(0)).alias("failed"),
        )
        .withColumn("start_window", F.col("w.start"))
        .withColumn("end_window", F.col("w.end"))
        .drop("w")
    )
    return _with_rates(windowed)
