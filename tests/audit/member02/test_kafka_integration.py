import os
import json
from pathlib import Path

from kafka import KafkaConsumer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from streaming.src.kafka_source import (
    read_cdr_batch_from_kafka,
    TOPIC_CDR_DEV,
)

BOOTSTRAP = "127.0.0.1:19094"

def check(name, condition):
    print(name + ":", "PASS" if condition else "FAIL")
    if not condition:
        raise RuntimeError(name)

audit = Path.home() / "cdr-audit-member02"

consumer = KafkaConsumer(
    bootstrap_servers=BOOTSTRAP,
    group_id=None,
    enable_auto_commit=False,
    request_timeout_ms=15000,
    api_version_auto_timeout_ms=10000,
)

try:
    parts = consumer.partitions_for_topic(TOPIC_CDR_DEV)
    check("KAFKA_PARTITIONS", parts == set(range(6)))
finally:
    consumer.close()

jars = sorted(Path("streaming/jars").glob("*.jar"))
check("CONNECTOR_JARS", len(jars) >= 7)

spark = (
    SparkSession.builder
    .appName("CDR-Member02-Kafka-Audit")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.ui.enabled", "false")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config(
        "spark.jars",
        ",".join(str(p.resolve()) for p in jars)
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    df = read_cdr_batch_from_kafka(
        spark,
        bootstrap=BOOTSTRAP,
        topic=TOPIC_CDR_DEV,
        starting_offsets="earliest",
        ending_offsets="latest",
        fail_on_data_loss=True,
    ).cache()

    stats = df.agg(
        F.count("*").alias("rows"),
        F.countDistinct("event_id").alias("unique_ids"),
        F.countDistinct("cell_id").alias("cells"),
        F.sum(
            F.when(
                F.col("kafka_key").isNull(), 1
            ).otherwise(0)
        ).alias("null_keys"),
        F.sum(
            F.when(
                ~F.col("kafka_key").eqNullSafe(
                    F.col("cell_id")
                ), 1
            ).otherwise(0)
        ).alias("wrong_keys"),
    ).first().asDict()

    split_keys = (
        df.groupBy("cell_id")
        .agg(F.countDistinct("kafka_partition").alias("n"))
        .filter(F.col("n") > 1)
        .count()
    )

    stats["split_keys"] = split_keys

    print(json.dumps(stats, indent=2))

    report = audit / "evidence/kafka-integration.json"
    report.write_text(
        json.dumps(stats, indent=2),
        encoding="utf-8"
    )

    check("CDR_COUNT", stats["rows"] == 10000)
    check("UNIQUE_IDS", stats["unique_ids"] == 10000)
    check("CELL_COUNT", stats["cells"] == 20)
    check("NULL_KEYS", stats["null_keys"] == 0)
    check("KEY_MATCH", stats["wrong_keys"] == 0)
    check("PARTITION_MAPPING", split_keys == 0)

    print("MEMBER01_MEMBER02_INTEGRATION: PASS")

finally:
    spark.stop()
