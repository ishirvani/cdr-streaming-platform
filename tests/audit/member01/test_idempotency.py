"""Verify Producer replay on the isolated audit Kafka cluster."""

import os
import sys
import json
import uuid
import socket
import tempfile
import subprocess
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient
from ingestion import producer as p

BOOTSTRAP = "127.0.0.1:19094"
CLUSTER_ID = "MkU3OEVBNTcwNTJENDM2Qk"
TOPIC = "telecom.cdr.dev.v1"


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def main():
    check(os.getuid() == 1003, "Unexpected user")
    check(p.BOOTSTRAP == BOOTSTRAP, "Unsafe bootstrap")

    try:
        with socket.create_connection(
            ("127.0.0.1", 9092), timeout=3
        ):
            raise RuntimeError("Main Kafka reachable")
    except OSError:
        pass

    md = AdminClient({
        "bootstrap.servers": BOOTSTRAP
    }).list_topics(timeout=10)

    check(md.cluster_id == CLUSTER_ID, "Wrong cluster")
    check(bool(md.brokers), "No brokers")
    check(
        all(b.port == 19094 for b in md.brokers.values()),
        "Unsafe broker port"
    )

    parts = md.topics[TOPIC].partitions
    check(len(parts) == 6, "Wrong partition count")

    path = p.DATA_DIR / "dev" / "cdr.jsonl.gz"

    manifest = json.loads(
        (path.parent / "MANIFEST.json").read_text()
    )

    sha = p.sha256_of(path)

    check(
        sha == manifest["sha256"][path.name],
        "Dataset hash mismatch"
    )

    key = f"dev:cdr:{sha[:16]}"

    def offsets():
        c = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": "audit-replay-" + str(uuid.uuid4()),
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
        })

        try:
            return {
                part: c.get_watermark_offsets(
                    TopicPartition(TOPIC, part),
                    timeout=10,
                    cached=False
                )
                for part in parts
            }
        finally:
            c.close()

    before = offsets()

    check(
        p.read_checkpoint(key) == 10000,
        "Initial checkpoint mismatch"
    )

    log_dir = Path(tempfile.mkdtemp(
        prefix="replay-",
        dir=os.environ["TELECOM_LOG_DIR"]
    ))

    env = os.environ.copy()
    env["TELECOM_LOG_DIR"] = str(log_dir)

    subprocess.run([
        sys.executable,
        "-m", "ingestion.producer",
        "--dataset", "dev",
        "--source", "cdr",
        "--txn-size", "5000",
    ], env=env, check=True, timeout=120)

    report = json.loads(
        (log_dir / "producer_runs.jsonl")
        .read_text().splitlines()[-1]
    )

    expected = {
        "resumed_from_line": 10000,
        "skipped_resume": 10000,
        "sent": 0,
        "delivery_errors": 0,
        "last_committed_line": 10000,
    }

    for name, value in expected.items():
        print(name.upper(), report[name])
        check(report[name] == value, name)

    after = offsets()

    check(before == after, "Offsets changed")

    check(
        p.read_checkpoint(key) == 10000,
        "Final checkpoint mismatch"
    )

    print("OFFSETS_UNCHANGED: True")
    print("REPORT_PATH:", log_dir)
    print("IDEMPOTENCY TEST: PASS")


if __name__ == "__main__":
    main()
