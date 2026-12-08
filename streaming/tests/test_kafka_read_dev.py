"""STR-01: read real Kafka CDR topic via Spark batch API."""

from streaming.src.kafka_source import TOPIC_CDR_DEV, read_cdr_batch_from_kafka
from streaming.src.spark_session import build_spark


def main() -> None:
    spark = build_spark("str01-kafka-spark-read", with_kafka=True)
    spark.sparkContext.setLogLevel("WARN")

    parsed = read_cdr_batch_from_kafka(
        spark,
        bootstrap="localhost:9092",
        topic=TOPIC_CDR_DEV,
    )

    print("TOPIC:", TOPIC_CDR_DEV)
    print("KAFKA_ROWS:", parsed.count())
    print("SAMPLE:")
    parsed.select(
        "kafka_partition",
        "kafka_offset",
        "kafka_key",
        "event_id",
        "cell_id",
        "outcome",
        "end_ts",
    ).show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
