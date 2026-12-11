#!/usr/bin/env python3
"""Verify what is actually readable from Kafka after ingestion.

Checks, per topic:
  * committed record count (read_committed) vs the MANIFEST row count
  * no event_id appears in more than one partition, and every record for a
    cell_id is in exactly one partition (so a Spark task owns a whole cell)
  * duplicate event_ids, reported but not treated as an error: the producer
    forwards the file as-is and dedup belongs to the streaming layer
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from ingestion.config import BOOTSTRAP, DATA_DIR, DATASETS, SOURCES, topic_for  # noqa: E402


def drain(topic: str, timeout: float = 120.0):
    """Yield every committed message currently in the topic."""
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"verify-{time.time_ns()}",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",   # aborted transactions stay invisible
        "auto.offset.reset": "earliest",
        "fetch.min.bytes": 1,
    })
    try:
        parts = c.list_topics(topic, timeout=15).topics[topic].partitions
        ends, total = {}, 0
        for p in parts:
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=15)
            ends[p] = hi
            total += hi - lo
        c.assign([TopicPartition(topic, p, 0) for p in parts])
        seen, idle, deadline = 0, 0, time.time() + timeout
        while time.time() < deadline:
            msgs = c.consume(1000, timeout=1.0)
            if not msgs:
                idle += 1
                if idle >= 5:
                    break
                continue
            idle = 0
            for m in msgs:
                if m.error():
                    continue
                seen += 1
                yield m
            # offsets include transaction markers, so stop on position, not count
            if all(c.position([TopicPartition(topic, p)])[0].offset >= ends[p]
                   for p in parts if ends[p] > 0):
                break
    finally:
        c.close()


def check(dataset: str, source: str, track_ids: bool = True) -> dict:
    topic = topic_for(dataset, source)
    src = SOURCES[source]
    manifest = json.loads((DATA_DIR / dataset / "MANIFEST.json").read_text())
    expected = manifest["stats"].get(src.manifest_stat) if src.manifest_stat else None

    count = 0
    key_parts: dict[str, set[int]] = defaultdict(set)
    per_partition: Counter[int] = Counter()
    # event_id tracking is per-partition and keyed on a 8-byte hash: a full
    # Counter of 1M id strings would not fit comfortably on this host.
    seen_ids: dict[int, set[int]] = defaultdict(set)
    dup_count = 0

    for m in drain(topic):
        count += 1
        per_partition[m.partition()] += 1
        if m.key():
            key_parts[m.key().decode()].add(m.partition())
        if track_ids and source in ("cdr", "fixture"):
            try:
                eid = json.loads(m.value())["event_id"]
            except (ValueError, KeyError, TypeError):
                continue
            h = int.from_bytes(hashlib.blake2b(eid.encode(), digest_size=8).digest(), "big")
            if h in seen_ids:
                dup_count += 1
            seen_ids[h].add(m.partition())

    split_keys = {k: sorted(v) for k, v in key_parts.items() if len(v) > 1}
    split_ids = sum(1 for v in seen_ids.values() if len(v) > 1)

    res = {
        "topic": topic,
        "committed_records": count,
        "manifest_rows": expected,
        "count_matches_manifest": (expected is None or count == expected),
        "distinct_keys": len(key_parts),
        "records_per_partition": dict(sorted(per_partition.items())),
        "keys_split_across_partitions": split_keys,
        "distinct_event_ids": len(seen_ids) if track_ids else None,
        "duplicate_event_id_records": dup_count if track_ids else None,
        "event_ids_split_across_partitions": split_ids,
    }
    res["ok"] = res["count_matches_manifest"] and not split_keys and not split_ids
    return res


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--dataset", required=True, choices=DATASETS)
    p.add_argument("--sources", nargs="*", default=["inventory", "cdr", "telemetry"],
                   choices=sorted(SOURCES))
    p.add_argument("--no-id-check", action="store_true",
                   help="skip per-event_id tracking (lower memory on the 1M dataset)")
    args = p.parse_args()

    results = [check(args.dataset, s, track_ids=not args.no_id_check) for s in args.sources]
    print(json.dumps(results, indent=2))
    sys.exit(0 if all(r["ok"] for r in results) else 1)


if __name__ == "__main__":
    main()
