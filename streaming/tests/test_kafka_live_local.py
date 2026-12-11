"""STR-01 / STR-06: live local Kafka — DEV consume, offsets, job + checkpoint restart.

Requires local broker on 127.0.0.1:9092 with telecom.cdr.dev.v1 populated.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

from streaming.src.kafka_source import TOPIC_CDR_DEV, read_cdr_batch_from_kafka
from streaming.src.spark_session import build_spark
from streaming.src.stream_job import run_stream
from streaming.tests._check import check, expect_eq, expect_gt

BOOTSTRAP = "127.0.0.1:9092"
CONTAINER = "telecom-kafka"


def _docker_offsets(topic: str) -> dict[str, int]:
    cmd = [
        "docker",
        "exec",
        CONTAINER,
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server",
        "localhost:9092",
        "--topic",
        topic,
    ]
    out = subprocess.check_output(cmd, text=True, stderr=subprocess.STDOUT)
    result: dict[str, int] = {}
    for line in out.splitlines():
        line = line.strip()
        if not line or ":" not in line:
            continue
        # topic:partition:offset
        parts = line.rsplit(":", 2)
        if len(parts) != 3:
            continue
        _topic, part, off = parts
        result[part] = int(off)
    return result


def _broker_up() -> bool:
    try:
        subprocess.check_output(
            [
                "docker",
                "exec",
                CONTAINER,
                "/opt/kafka/bin/kafka-broker-api-versions.sh",
                "--bootstrap-server",
                "localhost:9092",
            ],
            stderr=subprocess.STDOUT,
            text=True,
            timeout=30,
        )
        return True
    except Exception as exc:  # noqa: BLE001
        print("BROKER_UNREACHABLE:", exc)
        return False


def _count_jsonl(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(1 for line in path.read_text(encoding="utf-8").splitlines() if line.strip())


def main() -> None:
    check("KAFKA_CONTAINER_UP", _broker_up())
    ends = _docker_offsets(TOPIC_CDR_DEV)
    print("TOPIC:", TOPIC_CDR_DEV)
    print("END_OFFSETS:", ends)
    total_msgs = sum(ends.values())
    expect_gt("TOPIC_HAS_MESSAGES", total_msgs, 0)

    spark = build_spark("str01-kafka-live-sample", with_kafka=True)
    spark.sparkContext.setLogLevel("WARN")
    batch = read_cdr_batch_from_kafka(
        spark,
        bootstrap=BOOTSTRAP,
        topic=TOPIC_CDR_DEV,
        starting_offsets="earliest",
        ending_offsets="latest",
        fail_on_data_loss=True,
    )
    sample_rows = [r.asDict(recursive=True) for r in batch.limit(5).collect()]
    batch_count = batch.count()
    print("SPARK_BATCH_COUNT:", batch_count)
    print("SAMPLE_MESSAGES:", json.dumps(sample_rows, ensure_ascii=False, default=str, indent=2))
    expect_gt("SPARK_READ_GT_0", batch_count, 0)
    spark.stop()

    with tempfile.TemporaryDirectory(dir=r"C:\hadoop") as tmp:
        tmp_path = Path(tmp)
        out_root = tmp_path / "out"
        ckpt_root = tmp_path / "ckpt"

        print("=== RUN1 stream_job kafka availableNow ===")
        t0 = time.time()
        run_stream(
            dataset="dev",
            source="kafka",
            bootstrap=BOOTSTRAP,
            starting_offsets="earliest",
            out_root=out_root,
            checkpoint_root=ckpt_root,
            once=True,
            finalize=True,
            finalize_complete=True,
            fail_on_data_loss=True,
        )
        elapsed1 = time.time() - t0
        kpi1 = _count_jsonl(out_root / "dev" / "kpi" / "part-finalized.json")
        alert1 = _count_jsonl(out_root / "dev" / "alerts" / "part-finalized.json")
        print("RUN1_ELAPSED_SEC:", round(elapsed1, 2))
        print("RUN1_KPI:", kpi1)
        print("RUN1_ALERTS:", alert1)
        check("RUN1_CHECKPOINT", (ckpt_root / "dev-kafka" / "kpi").exists())
        expect_gt("RUN1_KPI_GT_0", kpi1, 0)

        # Offset evidence from Spark checkpoint (skip binary .crc sidecars)
        offset_files = [
            p
            for p in (ckpt_root / "dev-kafka").rglob("offsets/*")
            if p.is_file() and not p.name.startswith(".") and not p.name.endswith(".crc")
        ]
        print("CHECKPOINT_OFFSET_FILES:", len(offset_files))
        for p in offset_files[:5]:
            try:
                text = p.read_text(encoding="utf-8", errors="replace")[:800]
                print("OFFSET_FILE", p.parent.parent.name, p.name, ":", text)
            except OSError as exc:
                print("OFFSET_FILE_SKIP", p, exc)

        print("=== RUN2 restart same checkpoint (no double-count) ===")
        t1 = time.time()
        run_stream(
            dataset="dev",
            source="kafka",
            bootstrap=BOOTSTRAP,
            starting_offsets="earliest",
            out_root=out_root,
            checkpoint_root=ckpt_root,
            once=True,
            finalize=True,
            finalize_complete=True,
            fail_on_data_loss=True,
        )
        elapsed2 = time.time() - t1
        kpi2 = _count_jsonl(out_root / "dev" / "kpi" / "part-finalized.json")
        print("RUN2_ELAPSED_SEC:", round(elapsed2, 2))
        print("RUN2_KPI:", kpi2)
        expect_eq("NO_DOUBLE_COUNT_KPI", kpi2, kpi1)

        ends_after = _docker_offsets(TOPIC_CDR_DEV)
        # Consumer lag for availableNow drain: Spark committed to end => lag ~ 0 for processed range
        print("END_OFFSETS_AFTER_JOB:", ends_after)
        print("CONSUMER_LAG_NOTE: availableNow drained to latest; restart reused checkpoint")

        evidence = {
            "bootstrap": BOOTSTRAP,
            "topic": TOPIC_CDR_DEV,
            "end_offsets": ends,
            "spark_batch_count": batch_count,
            "samples": sample_rows,
            "run1_kpi": kpi1,
            "run1_alerts": alert1,
            "run2_kpi": kpi2,
            "checkpoint": str(ckpt_root / "dev-kafka"),
            "end_offsets_after": ends_after,
            "no_double_count": kpi1 == kpi2,
        }
        ev_path = out_root / "kafka_live_evidence.json"
        ev_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        docs = Path(__file__).resolve().parents[2] / "docs" / "member02" / "evidence"
        docs.mkdir(parents=True, exist_ok=True)
        dest = docs / "STR01_STR06_kafka_live_local.json"
        shutil.copy2(ev_path, dest)
        print("EVIDENCE_PATH:", ev_path)
        print("DOCS_EVIDENCE:", dest)
        print("STR01_STR06_KAFKA_LIVE_OK: True")


if __name__ == "__main__":
    main()
