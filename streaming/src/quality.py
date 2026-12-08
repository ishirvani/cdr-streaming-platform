"""CDR quality checks and quarantine helpers (Member 2 / STR-02)."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.src.schema import ALLOWED_OUTCOMES, SUPPORTED_SCHEMA_VERSIONS


def add_quality_flags(df: DataFrame, valid_cells_df: DataFrame) -> DataFrame:
    """Add is_valid and reject_reason columns. Does not drop rows."""
    cells = valid_cells_df.select(
        F.col("cell_id").alias("inv_cell_id")
    ).dropDuplicates(["inv_cell_id"])

    out = df.join(
        cells,
        df["cell_id"] == cells["inv_cell_id"],
        how="left",
    )

    start_ts = F.to_timestamp(F.col("start_ts"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    end_ts = F.to_timestamp(F.col("end_ts"), "yyyy-MM-dd'T'HH:mm:ss'Z'")

    reasons = [
        (
            F.col("event_id").isNull() | (F.length(F.trim(F.col("event_id"))) == 0),
            F.lit("missing_event_id"),
        ),
        (
            F.col("subscriber_id").isNull()
            | (F.length(F.trim(F.col("subscriber_id"))) == 0),
            F.lit("missing_subscriber_id"),
        ),
        (
            F.col("cell_id").isNull() | (F.length(F.trim(F.col("cell_id"))) == 0),
            F.lit("missing_cell_id"),
        ),
        (start_ts.isNull(), F.lit("invalid_start_ts")),
        (end_ts.isNull(), F.lit("invalid_end_ts")),
        (start_ts > end_ts, F.lit("start_after_end")),
        (F.col("inv_cell_id").isNull(), F.lit("unknown_cell")),
        (~F.col("outcome").isin(list(ALLOWED_OUTCOMES)), F.lit("invalid_outcome")),
        (
            ~F.col("schema_version").isin(list(SUPPORTED_SCHEMA_VERSIONS)),
            F.lit("unsupported_schema_version"),
        ),
    ]

    reject_reason = F.lit(None).cast("string")
    for cond, label in reversed(reasons):
        reject_reason = F.when(cond, label).otherwise(reject_reason)

    return (
        out.withColumn("parsed_start_ts", start_ts)
        .withColumn("parsed_end_ts", end_ts)
        .withColumn("reject_reason", reject_reason)
        .withColumn("is_valid", F.col("reject_reason").isNull())
        .drop("inv_cell_id")
    )


def split_valid_and_quarantine(df: DataFrame):
    """Return (valid_df, quarantine_df)."""
    valid_df = df.filter(F.col("is_valid") == True)  # noqa: E712
    quarantine_df = df.filter(F.col("is_valid") == False)  # noqa: E712
    return valid_df, quarantine_df
