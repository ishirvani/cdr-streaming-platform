"""Kafka / file source for Member 2 streaming (STR-01)."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streaming.src.schema import CDR_SCHEMA

# Handoff from Member 1 README
DEFAULT_BOOTSTRAP = "localhost:9092"
TOPIC_CDR_DEV = "telecom.cdr.dev.v1"
TOPIC_CDR_STANDARD = "telecom.cdr.standard.v1"
TOPIC_FIXTURE_DEV = "telecom.fixture.dev.v1"
TOPIC_FIXTURE_STANDARD = "telecom.fixture.standard.v1"


def topic_for(dataset: str, source: str = "cdr") -> str:
    dataset = dataset.lower().strip()
    source = source.lower().strip()
    if source == "cdr":
        return TOPIC_CDR_DEV if dataset == "dev" else TOPIC_CDR_STANDARD
    if source == "fixture":
        return TOPIC_FIXTURE_DEV if dataset == "dev" else TOPIC_FIXTURE_STANDARD
    raise ValueError(f"unsupported source: {source}")


def read_cdr_from_file(spark: SparkSession, path: str) -> DataFrame:
    """Local fallback while Kafka is only on the server loopback."""
    return spark.read.schema(CDR_SCHEMA).json(path)


def _parse_kafka_cdr(raw: DataFrame) -> DataFrame:
    return (
        raw.select(
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_json"),
        )
        .withColumn("cdr", F.from_json(F.col("raw_json"), CDR_SCHEMA))
        .select(
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "kafka_key",
            "raw_json",
            F.col("cdr.*"),
        )
    )


def read_cdr_batch_from_kafka(
    spark: SparkSession,
    bootstrap: str,
    topic: str,
    starting_offsets: str = "earliest",
    ending_offsets: str = "latest",
) -> DataFrame:
    """Batch Kafka read (useful for STR-01 evidence and offline checks)."""
    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("endingOffsets", ending_offsets)
        .option("kafka.isolation.level", "read_committed")
        .load()
    )
    return _parse_kafka_cdr(raw)


def read_cdr_stream_from_kafka(
    spark: SparkSession,
    bootstrap: str,
    topic: str,
    starting_offsets: str = "earliest",
) -> DataFrame:
    """Spark Structured Streaming source. Requires kafka jars on classpath."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("kafka.isolation.level", "read_committed")
        .option("failOnDataLoss", "false")
        .load()
    )
    return _parse_kafka_cdr(raw)
