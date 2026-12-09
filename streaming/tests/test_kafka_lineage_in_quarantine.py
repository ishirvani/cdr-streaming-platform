"""STR-02: quarantine path retains Kafka lineage columns through quality split."""

from pyspark.sql import Row
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from streaming.src.quality import add_quality_flags, split_valid_and_quarantine
from streaming.src.spark_session import build_spark
from streaming.src.stream_job import LINEAGE_COLS, _prepare_input
from streaming.tests._check import check


def main() -> None:
    spark = build_spark("str02-kafka-lineage")
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType(
        [
            StructField("event_id", StringType()),
            StructField("subscriber_id", StringType()),
            StructField("cell_id", StringType()),
            StructField("start_ts", StringType()),
            StructField("end_ts", StringType()),
            StructField("outcome", StringType()),
            StructField("schema_version", StringType()),
            StructField("raw_json", StringType()),
            StructField("kafka_topic", StringType()),
            StructField("kafka_partition", IntegerType()),
            StructField("kafka_offset", LongType()),
            StructField("kafka_timestamp", StringType()),
            StructField("kafka_key", StringType()),
        ]
    )
    # Invalid outcome => quarantine
    raw = spark.createDataFrame(
        [
            Row(
                event_id="BAD1",
                subscriber_id="S1",
                cell_id="CELL0001",
                start_ts="2026-01-01T00:00:00Z",
                end_ts="2026-01-01T00:00:10Z",
                outcome="NOPE",
                schema_version="1.0",
                raw_json='{"event_id":"BAD1"}',
                kafka_topic="telecom.cdr.dev.v1",
                kafka_partition=0,
                kafka_offset=42,
                kafka_timestamp="2026-01-01T00:00:00Z",
                kafka_key="CELL0001",
            )
        ],
        schema=schema,
    )
    inventory = spark.createDataFrame(
        [Row(cell_id="CELL0001", region_id="R1")],
        schema=StructType(
            [StructField("cell_id", StringType()), StructField("region_id", StringType())]
        ),
    )

    prepared = _prepare_input(raw)
    for c in LINEAGE_COLS:
        check(f"PREPARE_HAS_{c}", c in prepared.columns)

    flagged = add_quality_flags(prepared, inventory)
    _, quarantine = split_valid_and_quarantine(flagged)
    q = quarantine.collect()
    print("QUARANTINE_COUNT:", len(q))
    check("QUARANTINE_NONEMPTY", len(q) == 1)
    row = q[0].asDict()
    print("QUARANTINE_ROW_KEYS:", sorted(row.keys()))
    for c in ("raw_json", "kafka_topic", "kafka_partition", "kafka_offset"):
        check(f"QUARANTINE_HAS_{c}", c in row and row[c] is not None)
    check("OFFSET_VALUE", row["kafka_offset"] == 42)
    check("LINEAGE_IN_QUARANTINE_OK", True)

    spark.stop()


if __name__ == "__main__":
    main()
