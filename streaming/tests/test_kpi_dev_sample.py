"""Local KPI + alert sample on DEV CDR (no Kafka)."""

from pathlib import Path

from pyspark.sql import SparkSession

from streaming.src.alerts import detect_drop_alerts
from streaming.src.dedup import drop_duplicate_event_ids
from streaming.src.kpi import aggregate_cell_minute_kpi
from streaming.src.quality import add_quality_flags, split_valid_and_quarantine
from streaming.src.schema import CDR_SCHEMA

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
    print("KPI_ROWS:", kpi.count())
    kpi.orderBy("start_window", "cell_id").show(20, truncate=False)

    alerts = detect_drop_alerts(kpi)
    print("ALERT_ROWS:", alerts.count())
    alerts.orderBy("start_window", "cell_id").show(20, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
