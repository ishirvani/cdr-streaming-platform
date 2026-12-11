"""Drop-rate alert logic (Member 2 / STR-05)."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

ALERT_TYPE = "HIGH_DROP_RATE_2_CONSECUTIVE_MIN"


def detect_drop_alerts(kpi_df: DataFrame) -> DataFrame:
    """Alert if drop_rate > 20 for 2 consecutive minutes with >=15 COMPLETED each.

    Emits a stable alert_id for upsert/handoff to Member 3.
    """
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

    alert_id = F.sha2(
        F.concat_ws(
            "|",
            F.col("cell_id"),
            F.col("start_window").cast("string"),
            F.lit(ALERT_TYPE),
        ),
        256,
    )

    cols = [
        alert_id.alias("alert_id"),
        F.col("cell_id"),
        F.col("region_id"),
        F.col("start_window"),
        F.col("end_window"),
        F.col("completed"),
        F.col("dropped"),
        F.col("failed"),
        F.col("attempts"),
        F.col("drop_rate"),
        F.col("fail_rate"),
        F.lit(ALERT_TYPE).alias("alert_type"),
        F.col("prev_start").alias("first_triggered_at"),
        F.col("start_window").alias("last_window_start"),
    ]
    if "is_final" in flagged.columns:
        cols.append(F.col("is_final"))
    else:
        cols.append(F.lit(None).cast("boolean").alias("is_final"))

    return flagged.select(*cols)
