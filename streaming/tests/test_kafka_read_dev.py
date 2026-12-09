"""STR-01: read real Kafka CDR topic via Spark batch API."""

from streaming.src.kafka_source import TOPIC_CDR_DEV, read_cdr_batch_from_kafka
from streaming.src.spark_session import build_spark
from streaming.tests._check import check, expect_gt


def main() -> None:
    spark = build_spark("str01-kafka-spark-read", with_kafka=True)
    spark.sparkContext.setLogLevel("WARN")

    parsed = read_cdr_batch_from_kafka(
        spark,
        bootstrap="localhost:9092",
        topic=TOPIC_CDR_DEV,
        fail_on_data_loss=True,
    )

    n = parsed.count()
    print("TOPIC:", TOPIC_CDR_DEV)
    print("KAFKA_ROWS:", n)
    print("SAMPLE:")
    parsed.select(
        "kafka_partition",
        "kafka_offset",
        "kafka_key",
        "raw_json",
        "event_id",
        "cell_id",
        "outcome",
        "end_ts",
    ).show(10, truncate=False)
    expect_gt("KAFKA_ROWS_GT_0", n, 0)
    for c in ("kafka_offset", "kafka_partition", "kafka_topic", "raw_json"):
        check(f"HAS_{c}", c in parsed.columns)
    check("KAFKA_READ_DEV_OK", n > 0)

    spark.stop()


if __name__ == "__main__":
    main()
