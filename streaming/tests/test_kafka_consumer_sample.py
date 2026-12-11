"""STR-01 evidence: read real Kafka messages (partition/offset/key/value)."""

import json
import time

from kafka import KafkaConsumer, TopicPartition

from streaming.src.kafka_source import TOPIC_CDR_DEV


def main() -> None:
    topic = TOPIC_CDR_DEV
    consumer = KafkaConsumer(
        bootstrap_servers="localhost:9092",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        isolation_level="read_committed",
        max_poll_records=50,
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
        print(
            f"P{tp.partition}: begin={begin[tp]} end={end[tp]} lag={end[tp] - begin[tp]}"
        )
        consumer.seek(tp, begin[tp])

    rows = []
    deadline = time.time() + 30
    while time.time() < deadline and len(rows) < 10:
        polled = consumer.poll(timeout_ms=2000, max_records=50)
        if not polled:
            continue
        for tp, messages in polled.items():
            for msg in messages:
                payload = msg.value.decode("utf-8", errors="replace")
                try:
                    body = json.loads(payload)
                except json.JSONDecodeError:
                    body = {"raw": payload}
                rows.append(
                    {
                        "partition": msg.partition,
                        "offset": msg.offset,
                        "key": None
                        if msg.key is None
                        else msg.key.decode("utf-8", errors="replace"),
                        "event_id": body.get("event_id"),
                        "cell_id": body.get("cell_id"),
                        "outcome": body.get("outcome"),
                        "end_ts": body.get("end_ts"),
                    }
                )
                if len(rows) >= 10:
                    break
            if len(rows) >= 10:
                break

    print("SAMPLE_COUNT:", len(rows))
    for i, row in enumerate(rows, 1):
        print(f"{i:02d}", row)

    print("APPROX_LOG_END_OFFSET_SUM:", sum(end[tp] for tp in tps))
    consumer.close()

    if not rows:
        raise SystemExit("No records fetched. Keep SSH tunnel open and retry.")


if __name__ == "__main__":
    main()
