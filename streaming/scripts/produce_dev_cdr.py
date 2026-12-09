"""Produce DEV CDR sample into telecom.cdr.dev.v1.

Preferred path on this Windows host: produce_dev_via_docker.ps1
(kafka-python 3.x metadata against Kafka 3.9 may time out; Spark Java client works).
"""

from __future__ import annotations

import argparse
import gzip
import json
import subprocess
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DATA = ROOT / "ingestion" / "data" / "dev" / "cdr.jsonl.gz"
TOPIC = "telecom.cdr.dev.v1"
CONTAINER = "telecom-kafka"


def stage_lines(data_path: Path, limit: int) -> Path:
    tmp = Path(tempfile.gettempdir()) / "cdr_dev_produce.jsonl"
    n = 0
    opener = gzip.open if data_path.suffix == ".gz" else open
    with opener(data_path, "rt", encoding="utf-8") as f, tmp.open(
        "w", encoding="utf-8", newline="\n"
    ) as w:
        for line in f:
            line = line.strip()
            if not line:
                continue
            w.write(line + "\n")
            n += 1
            if n >= limit:
                break
    print("STAGED:", n, "->", tmp)
    return tmp


def produce_via_docker(staged: Path, topic: str) -> None:
    subprocess.check_call(
        ["docker", "cp", str(staged), f"{CONTAINER}:/tmp/cdr_dev_produce.jsonl"]
    )
    subprocess.check_call(
        [
            "docker",
            "exec",
            CONTAINER,
            "bash",
            "-lc",
            f"/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic {topic} < /tmp/cdr_dev_produce.jsonl",
        ]
    )


def end_offsets(topic: str) -> dict[str, int]:
    out = subprocess.check_output(
        [
            "docker",
            "exec",
            CONTAINER,
            "/opt/kafka/bin/kafka-get-offsets.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--topic",
            topic,
        ],
        text=True,
    )
    result: dict[str, int] = {}
    for line in out.splitlines():
        parts = line.strip().rsplit(":", 2)
        if len(parts) == 3:
            result[parts[1]] = int(parts[2])
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default=str(DEFAULT_DATA))
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--limit", type=int, default=500)
    args = parser.parse_args()

    before = end_offsets(args.topic)
    print("OFFSETS_BEFORE:", before)
    staged = stage_lines(Path(args.data), args.limit)
    produce_via_docker(staged, args.topic)
    time.sleep(1)
    after = end_offsets(args.topic)
    print("OFFSETS_AFTER:", after)
    print("TOPIC:", args.topic)
    print("PRODUCE_OK:", True)


if __name__ == "__main__":
    main()
