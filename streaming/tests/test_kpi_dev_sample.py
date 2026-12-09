"""Local KPI + alert sample on DEV CDR (no Kafka)."""

from pathlib import Path

from pyspark.sql import SparkSession

from streaming.src.alerts import detect_drop_alerts
from streaming.src.dedup import drop_duplicate_event_ids
from streaming.src.kpi import aggregate_cell_minute_kpi
from streaming.src.quality import add_quality_flags, split_valid_and_quarantine
from streaming.src.schema import CDR_SCHEMA
from streaming.tests._check import check, expect_gt

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "ingestion" / "data" / "dev"
CDR = str(DATA / "cdr.jsonl.gz")
INVENTORY = str(DATA / "cell_inventory.csv")


def main():
    spark = (
        SparkSession.builder.appName("kpi-dev-sample")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = spark.read.schema(CDR_SCHEMA).json(CDR)
    inventory = spark.read.option("header", True).csv(INVENTORY)

    flagged = add_quality_flags(raw, inventory)
    valid_df, quarantine_df = split_valid_and_quarantine(flagged)
    unique_valid = drop_duplicate_event_ids(valid_df)

    print("RAW:", raw.count())
    print("VALID_UNIQUE:", unique_valid.count())
    print("QUARANTINE:", quarantine_df.count())

    kpi = aggregate_cell_minute_kpi(unique_valid, inventory)
    kpi_n = kpi.count()
    print("KPI_ROWS:", kpi_n)
    kpi.orderBy("start_window", "cell_id").show(20, truncate=False)

    alerts = detect_drop_alerts(kpi)
    alert_n = alerts.count()
    print("ALERT_ROWS:", alert_n)
    alerts.orderBy("start_window", "cell_id").show(20, truncate=False)
    if alert_n > 0:
        check("ALERT_ID_COL", "alert_id" in alerts.columns)
        sample = alerts.limit(1).collect()[0]
        check("ALERT_ID_NONEMPTY", bool(sample.alert_id))

    expect_gt("KPI_ROWS_GT_0", kpi_n, 0)
    check("KPI_DEV_SAMPLE_OK", kpi_n > 0)

    spark.stop()


if __name__ == "__main__":
    main()
