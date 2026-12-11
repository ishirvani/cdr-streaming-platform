"""STR-01/STR-03 evidence: read fixture topic from Kafka."""

import json
import time

from kafka import KafkaConsumer, TopicPartition

from streaming.src.kafka_source import TOPIC_FIXTURE_DEV


def main() -> None:
    topic = TOPIC_FIXTURE_DEV
    consumer = KafkaConsumer(
        bootstrap_servers="localhost:9092",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        isolation_level="read_committed",
        max_poll_records=20,
    )

    parts = consumer.partitions_for_topic(topic)
    if not parts:
        raise SystemExit(f"topic not found: {topic}")

    tps = [TopicPartition(topic, p) for p in sorted(parts)]
    consumer.assign(tps)
    begin = consumer.beginning_offsets(tps)
    end = consumer.end_offsets(tps)

    print("TOPIC:", topic)
    print("PARTITIONS:", sorted(parts))
    for tp in tps:
        print(f"P{tp.partition}: begin={begin[tp]} end={end[tp]}")
        consumer.seek(tp, begin[tp])

    rows = []
    deadline = time.time() + 20
    while time.time() < deadline and len(rows) < 5:
        polled = consumer.poll(timeout_ms=2000, max_records=20)
        for _, messages in polled.items():
            for msg in messages:
                body = json.loads(msg.value.decode("utf-8"))
                rows.append(
                    {
                        "partition": msg.partition,
                        "offset": msg.offset,
                        "key": None
                        if msg.key is None
                        else msg.key.decode("utf-8", errors="replace"),
                        "event_id": body.get("event_id"),
                        "cell_id": body.get("cell_id"),
                        "schema_version": body.get("schema_version"),
                        "start_ts": body.get("start_ts"),
                        "end_ts": body.get("end_ts"),
                    }
                )
                if len(rows) >= 5:
                    break
            if len(rows) >= 5:
                break

    print("SAMPLE_COUNT:", len(rows))
    for i, row in enumerate(rows, 1):
        print(f"{i:02d}", row)

    consumer.close()
    if len(rows) < 5:
        raise SystemExit("Expected 5 fixture records")


if __name__ == "__main__":
    main()
