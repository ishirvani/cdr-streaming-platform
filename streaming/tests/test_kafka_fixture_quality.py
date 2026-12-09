"""Kafka fixture -> Spark quality + dedup (STR-01/02/03 bridge)."""

import json
import tempfile
import time
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition
from pyspark.sql import SparkSession

from streaming.src.dedup import drop_duplicate_event_ids
from streaming.src.kafka_source import TOPIC_FIXTURE_DEV
from streaming.src.quality import add_quality_flags, split_valid_and_quarantine
from streaming.src.schema import CDR_SCHEMA
from streaming.tests._check import check, expect_eq

ROOT = Path(__file__).resolve().parents[2]
INVENTORY = str(ROOT / "ingestion" / "data" / "dev" / "cell_inventory.csv")


def fetch_fixture_lines(limit: int = 5) -> list[str]:
    topic = TOPIC_FIXTURE_DEV
    consumer = KafkaConsumer(
        bootstrap_servers="localhost:9092",
        enable_auto_commit=False,
        isolation_level="read_committed",
        max_poll_records=20,
    )
    parts = sorted(consumer.partitions_for_topic(topic) or [])
    tps = [TopicPartition(topic, p) for p in parts]
    consumer.assign(tps)
    begin = consumer.beginning_offsets(tps)
    for tp in tps:
        consumer.seek(tp, begin[tp])

    lines: list[str] = []
    deadline = time.time() + 20
    while time.time() < deadline and len(lines) < limit:
        polled = consumer.poll(timeout_ms=2000, max_records=20)
        for _, messages in polled.items():
            for msg in messages:
                lines.append(msg.value.decode("utf-8"))
                if len(lines) >= limit:
                    break
            if len(lines) >= limit:
                break
    consumer.close()
    return lines


def main() -> None:
    lines = fetch_fixture_lines(5)
    print("KAFKA_FIXTURE_LINES:", len(lines))
    if len(lines) < 5:
        raise SystemExit("Could not fetch 5 fixture records from Kafka")

    spark = (
        SparkSession.builder.appName("kafka-fixture-quality")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "fixture_from_kafka.jsonl"
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")

        raw = spark.read.schema(CDR_SCHEMA).json(str(path))
        inventory = spark.read.option("header", True).csv(INVENTORY)
        flagged = add_quality_flags(raw, inventory)
        valid_df, quarantine_df = split_valid_and_quarantine(flagged)
        unique_valid = drop_duplicate_event_ids(valid_df)

        before = valid_df.count()
        after = unique_valid.count()
        dup = before - after
        rejected = quarantine_df.count()
        print("INPUT_COUNT:", raw.count())
        print("VALID_BEFORE_DEDUP:", before)
        print("DUPLICATE_REMOVED:", dup)
        print("VALID_UNIQUE:", after)
        print("QUARANTINE_COUNT:", rejected)
        print(
            "SUMMARY: valid_unique={}, duplicate={}, rejected={}".format(
                after, dup, rejected
            )
        )
        print("UNIQUE_VALID_ROWS:")
        unique_valid.select("event_id", "cell_id", "outcome", "schema_version").show(
            truncate=False
        )
        print("QUARANTINE_REASONS:")
        quarantine_df.select("event_id", "reject_reason").show(truncate=False)
        expect_eq("VALID_UNIQUE_OK", after, 1)
        expect_eq("DUPLICATE_OK", dup, 1)
        expect_eq("REJECTED_OK", rejected, 3)
        check("KAFKA_FIXTURE_1_1_3_OK", after == 1 and dup == 1 and rejected == 3)

    spark.stop()


if __name__ == "__main__":
    main()
