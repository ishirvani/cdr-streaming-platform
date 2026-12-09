"""Local STR-02/STR-03 check on quality_fixture.jsonl (no Kafka)."""

from pathlib import Path

from pyspark.sql import SparkSession

from streaming.src.dedup import drop_duplicate_event_ids
from streaming.src.quality import add_quality_flags, split_valid_and_quarantine
from streaming.src.schema import CDR_SCHEMA
from streaming.tests._check import check, expect_eq

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "ingestion" / "data" / "dev"
FIXTURE = str(DATA / "quality_fixture.jsonl")
INVENTORY = str(DATA / "cell_inventory.csv")


def main():
    spark = (
        SparkSession.builder.appName("fixture-quality-dedup")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = spark.read.schema(CDR_SCHEMA).json(FIXTURE)
    inventory = spark.read.option("header", True).csv(INVENTORY)

    print("INPUT_COUNT:", raw.count())

    flagged = add_quality_flags(raw, inventory)
    valid_df, quarantine_df = split_valid_and_quarantine(flagged)

    before_dedup = valid_df.count()
    unique_valid = drop_duplicate_event_ids(valid_df)
    after_dedup = unique_valid.count()
    duplicate_removed = before_dedup - after_dedup
    rejected = quarantine_df.count()

    print("VALID_BEFORE_DEDUP:", before_dedup)
    print("DUPLICATE_REMOVED:", duplicate_removed)
    print("VALID_UNIQUE:", after_dedup)
    print("QUARANTINE_COUNT:", rejected)
    print(
        "SUMMARY: valid_unique={}, duplicate={}, rejected={}".format(
            after_dedup, duplicate_removed, rejected
        )
    )

    print("UNIQUE_VALID_ROWS:")
    unique_valid.select("event_id", "cell_id", "outcome", "schema_version").show(
        truncate=False
    )
    print("QUARANTINE_REASONS:")
    quarantine_df.select("event_id", "reject_reason").show(truncate=False)

    expect_eq("VALID_UNIQUE_OK", after_dedup, 1)
    expect_eq("DUPLICATE_OK", duplicate_removed, 1)
    expect_eq("REJECTED_OK", rejected, 3)
    check("FIXTURE_1_1_3_OK", after_dedup == 1 and duplicate_removed == 1 and rejected == 3)

    spark.stop()


if __name__ == "__main__":
    main()
