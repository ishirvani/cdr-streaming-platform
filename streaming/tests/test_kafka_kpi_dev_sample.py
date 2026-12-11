"""STR-01..05 integration: Kafka batch -> quality -> dedup -> KPI -> alerts."""

from pathlib import Path

from streaming.src.alerts import detect_drop_alerts
from streaming.src.dedup import drop_duplicate_event_ids
from streaming.src.kafka_source import TOPIC_CDR_DEV, read_cdr_batch_from_kafka
from streaming.src.kpi import aggregate_cell_minute_kpi
from streaming.src.quality import add_quality_flags, split_valid_and_quarantine
from streaming.src.sink import (
    write_alerts_snapshot,
    write_kpi_snapshot,
    write_quarantine_snapshot,
)
from streaming.src.spark_session import build_spark

ROOT = Path(__file__).resolve().parents[2]
INVENTORY = ROOT / "ingestion" / "data" / "dev" / "cell_inventory.csv"
OUT = ROOT / "streaming" / "out" / "kafka_dev"


def main() -> None:
    spark = build_spark("str-kafka-kpi-dev", with_kafka=True)
    spark.sparkContext.setLogLevel("WARN")

    raw = read_cdr_batch_from_kafka(
        spark,
        bootstrap="localhost:9092",
        topic=TOPIC_CDR_DEV,
    )
    # Drop Kafka metadata columns before quality rules that expect CDR schema only.
    cdr_cols = [c for c in raw.columns if not c.startswith("kafka_") and c != "raw_json"]
    cdr = raw.select(*cdr_cols)

    inventory = spark.read.option("header", True).csv(str(INVENTORY))
    flagged = add_quality_flags(cdr, inventory)
    valid_df, quarantine_df = split_valid_and_quarantine(flagged)
    unique_valid = drop_duplicate_event_ids(valid_df)
    kpi = aggregate_cell_minute_kpi(unique_valid, inventory)
    alerts = detect_drop_alerts(kpi)

    OUT.mkdir(parents=True, exist_ok=True)
    write_quarantine_snapshot(quarantine_df, str(OUT / "quarantine"))
    write_kpi_snapshot(kpi, str(OUT / "kpi"))
    write_alerts_snapshot(alerts, str(OUT / "alerts"))

    print("TOPIC:", TOPIC_CDR_DEV)
    print("RAW:", cdr.count())
    print("VALID_UNIQUE:", unique_valid.count())
    print("QUARANTINE:", quarantine_df.count())
    print("KPI_ROWS:", kpi.count())
    print("ALERT_ROWS:", alerts.count())
    print("OUTPUT:", OUT)

    spark.stop()


if __name__ == "__main__":
    main()
