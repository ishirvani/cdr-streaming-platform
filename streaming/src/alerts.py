"""Drop-rate alert logic (Member 2 / STR-05)."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def detect_drop_alerts(kpi_df: DataFrame) -> DataFrame:
    """Alert if drop_rate > 20 for 2 consecutive minutes with >=15 COMPLETED each."""
    eligible = kpi_df.filter(
        (F.col("drop_rate") > 20.0) & (F.col("completed") >= 15)
    )

    w = Window.partitionBy("cell_id").orderBy("start_window")
    flagged = (
        eligible.withColumn("prev_start", F.lag("start_window").over(w))
        .withColumn(
            "is_consecutive",
            F.col("prev_start").isNotNull()
            & (
                F.col("start_window").cast("long") - F.col("prev_start").cast("long")
                == 60
            ),
        )
        .filter(F.col("is_consecutive") == True)  # noqa: E712
    )

    return flagged.select(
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
        F.lit("HIGH_DROP_RATE_2_CONSECUTIVE_MIN").alias("alert_type"),
    )
