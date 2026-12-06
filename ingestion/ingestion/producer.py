#!/usr/bin/env python3
"""Rate-limited, restart-safe Kafka producer for the telecom capstone datasets.

Guarantees
----------
* Each line of the source file is published once, unchanged, as the message value.
  Validation, quarantine and dedup are the job of the streaming layer, so the
  producer forwards bad records too instead of dropping them.
* Key = cell_id. The partitioner is murmur2, the Java/Spark default, so every
  record for a cell lands in the same partition no matter which client wrote it.
* File order is preserved. The data is deliberately out of order and the
  producer never sorts it: event-time handling happens downstream.
* Exactly-once publication across crashes: records are written in Kafka
  transactions, and the position in the file (line number) is written to a
  compacted checkpoint topic inside the same transaction. A restart reads the
  last committed checkpoint and continues from the next line. Consumers that
  use isolation.level=read_committed never see aborted or partial batches.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import logging
import signal
import sys
import time
import uuid
from pathlib import Path
from typing import Iterator

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from ingestion.config import (  # noqa: E402
    BOOTSTRAP, DATA_DIR, DATASETS, LOG_DIR, SOURCES, checkpoint_topic, topic_for,
)

log = logging.getLogger("producer")
_stop = False


def _on_signal(signum, _frame):
    global _stop
    log.warning("signal %s received: finishing current transaction, then stopping", signum)
    _stop = True


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def open_lines(path: Path) -> Iterator[bytes]:
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rb") as f:
        for raw in f:
            line = raw.rstrip(b"\r\n")
            if line:
                yield line


def extract_key(line: bytes, source: str, header_cols: list[str] | None) -> bytes:
    """Return the cell_id key. An unparseable line gets a fixed key so it still reaches quarantine."""
    try:
        if header_cols is None:  # JSON Lines
            cell = json.loads(line).get("cell_id")
        else:  # CSV: cell_id is a header column
            cell = line.decode("utf-8").split(",")[header_cols.index("cell_id")]
    except (ValueError, AttributeError, IndexError, UnicodeDecodeError):
        cell = None
    return str(cell if cell not in (None, "") else "__unkeyed__").encode()


class TokenBucket:
    """Simple rate limiter: rate <= 0 means unlimited."""

    def __init__(self, rate: float):
        self.rate = rate
        self.capacity = max(rate, 1.0)
        self.tokens = self.capacity
        self.last = time.monotonic()

    def take(self) -> None:
        if self.rate <= 0:
            return
        while True:
            now = time.monotonic()
            self.tokens = min(self.capacity, self.tokens + (now - self.last) * self.rate)
            self.last = now
            if self.tokens >= 1:
                self.tokens -= 1
                return
            time.sleep((1 - self.tokens) / self.rate)


def read_checkpoint(ckpt_key: str) -> int:
    """Last committed line number for this (dataset, source, file sha) or 0.

    Reads the whole compacted checkpoint topic with read_committed, so a
    checkpoint from an aborted transaction is never used.
    """
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"ckpt-reader-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",
        "auto.offset.reset": "earliest",
    })
    try:
        md = c.list_topics(checkpoint_topic(), timeout=10)
        parts = md.topics[checkpoint_topic()].partitions
        tps = [TopicPartition(checkpoint_topic(), p, 0) for p in parts]
        ends = {}
        for tp in tps:
            _, hi = c.get_watermark_offsets(tp, timeout=10)
            ends[tp.partition] = hi
        c.assign(tps)
        last = 0
        pending = {p for p, hi in ends.items() if hi > 0}
        deadline = time.time() + 30
        idle = 0
        while pending and time.time() < deadline:
            m = c.poll(1.0)
            if m is None or m.error():
                # With read_committed the last offsets may be transaction markers
                # or aborted records that are never delivered: stop at the end
                # offset, or after a few idle polls.
                idle += 1
                for p in list(pending):
                    pos = c.position([TopicPartition(checkpoint_topic(), p)])[0].offset
                    if pos >= ends[p] - 1 or idle >= 5:
                        pending.discard(p)
                continue
            idle = 0
            if m.key() and m.key().decode() == ckpt_key and m.value():
                last = json.loads(m.value())["line"]
            if m.offset() >= ends[m.partition()] - 1:
                pending.discard(m.partition())
        return last
    finally:
        c.close()


def run(args: argparse.Namespace) -> dict:
    src = SOURCES[args.source]
    path = DATA_DIR / args.dataset / src.filename
    if not path.exists():
        raise SystemExit(f"missing input file: {path}")

    topic = topic_for(args.dataset, args.source)
    file_sha = sha256_of(path)
    manifest = json.loads((DATA_DIR / args.dataset / "MANIFEST.json").read_text())
    expected_sha = manifest["sha256"].get(src.filename)
    if expected_sha and expected_sha != file_sha:
        raise SystemExit(f"checksum mismatch for {path}: refusing to publish")
    ckpt_key = f"{args.dataset}:{args.source}:{file_sha[:16]}"

    start_line = 0 if args.from_scratch else read_checkpoint(ckpt_key)
    log.info("topic=%s file=%s sha256=%s resume_after_line=%d rate=%s",
             topic, path, file_sha, start_line, args.rate or "unlimited")

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        # Stable id per (dataset, source): after a crash the new instance fences
        # the old one and Kafka aborts its open transaction.
        "transactional.id": f"telecom-producer-{args.dataset}-{args.source}",
        "enable.idempotence": True,
        "acks": "all",
        "partitioner": "murmur2_random",  # same mapping as the Java client / Spark
        "compression.type": "lz4",
        "linger.ms": 20,
        "batch.size": 262144,
        "transaction.timeout.ms": 120000,
    })
    producer.init_transactions(30)

    bucket = TokenBucket(args.rate)
    header_cols: list[str] | None = None
    stats = {"read": 0, "sent": 0, "skipped_resume": 0, "delivery_errors": 0, "unkeyed": 0}
    delivery_errors: list[str] = []

    def on_delivery(err, _msg):
        if err is not None:
            stats["delivery_errors"] += 1
            delivery_errors.append(str(err))

    def commit(line_no: int) -> None:
        producer.produce(
            checkpoint_topic(), key=ckpt_key.encode(),
            value=json.dumps({"line": line_no, "topic": topic, "sha256": file_sha,
                              "ts": time.time()}).encode())
        producer.commit_transaction(60)
        if delivery_errors:
            raise KafkaException(f"delivery failed: {delivery_errors[:3]}")

    t0 = time.monotonic()
    line_no = 0
    in_txn = 0
    lines = open_lines(path)
    if src.has_header:
        header_line = next(lines)
        header_cols = header_line.decode().split(",")
    base_headers = [("dataset", args.dataset.encode()), ("source_file", src.filename.encode()),
                    ("source_sha256", file_sha.encode()), ("schema_tag", b"v1")]
    if header_cols:
        base_headers.append(("csv_columns", ",".join(header_cols).encode()))

    producer.begin_transaction()
    txn_open = True
    try:
        for line in lines:
            line_no += 1
            stats["read"] += 1
            if line_no <= start_line:
                stats["skipped_resume"] += 1
                continue
            if args.max_records and stats["sent"] >= args.max_records:
                break
            bucket.take()
            key = extract_key(line, args.source, header_cols)
            if key == b"__unkeyed__":
                stats["unkeyed"] += 1
            while True:
                try:
                    producer.produce(topic, key=key, value=line, on_delivery=on_delivery,
                                     headers=base_headers + [("line_no", str(line_no).encode())])
                    break
                except BufferError:
                    producer.poll(0.5)
            producer.poll(0)
            stats["sent"] += 1
            in_txn += 1
            if in_txn >= args.txn_size:
                commit(line_no)
                txn_open = False
                in_txn = 0
                if stats["sent"] % (args.txn_size * 20) == 0:
                    el = time.monotonic() - t0
                    log.info("progress line=%d sent=%d rate=%.0f msg/s", line_no, stats["sent"],
                             stats["sent"] / el if el else 0)
                if _stop or (args.crash_after and stats["sent"] >= args.crash_after):
                    break
                producer.begin_transaction()
                txn_open = True
            elif args.crash_after and stats["sent"] >= args.crash_after:
                # Test hook: die mid-transaction without committing.
                log.error("TEST: simulated crash after %d records (open transaction left uncommitted)",
                          stats["sent"])
                producer.flush(10)
                import os
                os._exit(3)
        # Close the transaction that is still open, if any: commit leftover
        # records, else abort the empty one so no marker is left dangling.
        if txn_open:
            if in_txn:
                commit(line_no)
            else:
                producer.abort_transaction(30)
            txn_open = False
    except Exception:
        log.exception("aborting open transaction")
        if txn_open:
            try:
                producer.abort_transaction(30)
            except KafkaException:
                pass
        raise

    elapsed = time.monotonic() - t0
    expected = manifest["stats"].get(src.manifest_stat) if src.manifest_stat else None
    report = {
        "dataset": args.dataset, "source": args.source, "topic": topic, "file": str(path),
        "sha256": file_sha, "sha256_matches_manifest": expected_sha == file_sha,
        "expected_rows": expected, "rows_in_file_seen": stats["read"], **stats,
        "resumed_from_line": start_line, "last_committed_line": line_no,
        "elapsed_s": round(elapsed, 3),
        "throughput_msg_s": round(stats["sent"] / elapsed, 1) if elapsed else None,
        "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with (LOG_DIR / "producer_runs.jsonl").open("a") as f:
        f.write(json.dumps(report) + "\n")
    log.info("done: %s", json.dumps(report))
    return report


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--dataset", required=True, choices=DATASETS)
    p.add_argument("--source", default="cdr", choices=sorted(SOURCES))
    p.add_argument("--rate", type=float, default=0, help="messages/second, 0 = unlimited")
    p.add_argument("--txn-size", type=int, default=5000, help="records per Kafka transaction")
    p.add_argument("--max-records", type=int, default=0, help="stop after N records (0 = all)")
    p.add_argument("--from-scratch", action="store_true",
                   help="ignore the checkpoint and republish from line 1 (creates duplicates in the topic)")
    p.add_argument("--crash-after", type=int, default=0, help=argparse.SUPPRESS)  # test hook
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)
    report = run(args)
    sys.exit(1 if report["delivery_errors"] else 0)


if __name__ == "__main__":
    main()
