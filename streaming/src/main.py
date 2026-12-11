"""Local batch entrypoint: file -> quality -> dedup -> KPI -> alerts -> sink."""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession

from streaming.src.alerts import detect_drop_alerts
from streaming.src.dedup import drop_duplicate_event_ids
from streaming.src.kafka_source import read_cdr_from_file
from streaming.src.kpi import aggregate_cell_minute_kpi
from streaming.src.quality import add_quality_flags, split_valid_and_quarantine
from streaming.src.sink import (
    write_alerts_snapshot,
    write_kpi_snapshot,
    write_quarantine_snapshot,
)
from streaming.src.spark_session import build_spark as create_spark

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DATA = ROOT / "ingestion" / "data"


def build_spark(app_name: str = "cdr-streaming-local") -> SparkSession:
    return create_spark(app_name, with_kafka=False)


def run(dataset: str, out_dir: Path) -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    data_dir = DEFAULT_DATA / dataset
    cdr_path = str(data_dir / "cdr.jsonl.gz")
    inventory_path = str(data_dir / "cell_inventory.csv")

    raw = read_cdr_from_file(spark, cdr_path)
    inventory = spark.read.option("header", True).csv(inventory_path)

    flagged = add_quality_flags(raw, inventory)
    valid_df, quarantine_df = split_valid_and_quarantine(flagged)
    unique_valid = drop_duplicate_event_ids(valid_df)
    kpi = aggregate_cell_minute_kpi(unique_valid, inventory)
    alerts = detect_drop_alerts(kpi)

    out_dir.mkdir(parents=True, exist_ok=True)
    write_quarantine_snapshot(quarantine_df, str(out_dir / "quarantine"))
    write_kpi_snapshot(kpi, str(out_dir / "kpi"))
    write_alerts_snapshot(alerts, str(out_dir / "alerts"))

    print("DATASET:", dataset)
    print("RAW:", raw.count())
    print("VALID_UNIQUE:", unique_valid.count())
    print("QUARANTINE:", quarantine_df.count())
    print("KPI_ROWS:", kpi.count())
    print("ALERT_ROWS:", alerts.count())
    print("OUTPUT:", out_dir)

    spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Local CDR streaming batch pipeline")
    parser.add_argument("--dataset", choices=["dev", "standard"], default="dev")
    parser.add_argument(
        "--out",
        default=str(ROOT / "streaming" / "out"),
        help="Output directory for snapshots",
    )
    args = parser.parse_args()
    run(args.dataset, Path(args.out) / args.dataset)


if __name__ == "__main__":
    main()
