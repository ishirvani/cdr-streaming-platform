"""STR-01/04/06: Spark Structured Streaming once from Kafka with watermark."""

import json
import tempfile
from pathlib import Path

from pyspark.sql import functions as F

from streaming.src.kafka_source import TOPIC_CDR_DEV, read_cdr_stream_from_kafka
from streaming.src.spark_session import build_spark


def main() -> None:
    spark = build_spark("str01-kafka-stream-once", with_kafka=True)
    spark.sparkContext.setLogLevel("WARN")

    stream_df = read_cdr_stream_from_kafka(
        spark,
        bootstrap="localhost:9092",
        topic=TOPIC_CDR_DEV,
        starting_offsets="earliest",
    ).withColumn(
        "event_time",
        F.to_timestamp(F.col("end_ts"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
    )

    agg = (
        stream_df.withWatermark("event_time", "3 minutes")
        .groupBy(F.window("event_time", "1 minute"), "cell_id")
        .agg(F.count("*").alias("events"))
        .select(
            F.col("window.start").cast("string").alias("start_window"),
            F.col("window.end").cast("string").alias("end_window"),
            "cell_id",
            "events",
        )
    )

    with tempfile.TemporaryDirectory() as tmp:
        ckpt = Path(tmp) / "ckpt"
        out = Path(tmp) / "out"
        out.mkdir(parents=True, exist_ok=True)

        query = (
            agg.writeStream.outputMode("append")
            .format("json")
            .option("path", str(out))
            .option("checkpointLocation", str(ckpt))
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()

        rows = []
        for p in out.glob("*.json"):
            for line in p.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    rows.append(json.loads(line))

        print("TOPIC:", TOPIC_CDR_DEV)
        print("STREAM_ONCE_DONE:", True)
        print("CHECKPOINT_EXISTS:", ckpt.exists())
        print("WINDOW_ROWS:", len(rows))
        print("SAMPLE:")
        for row in rows[:10]:
            print(row)

    spark.stop()


if __name__ == "__main__":
    main()
