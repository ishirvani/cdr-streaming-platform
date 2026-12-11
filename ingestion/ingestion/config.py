"""Central configuration for the ingestion layer.

dev and standard are independent datasets (not subsets): each one gets its own
topics so that their keys never mix. The quality fixture has an isolated topic
so it can never reach the main KPIs.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("TELECOM_DATA_DIR", ROOT / "data"))
ARCHIVE_DIR = Path(os.environ.get("TELECOM_ARCHIVE_DIR", ROOT / "archive" / "raw"))
LOG_DIR = Path(os.environ.get("TELECOM_LOG_DIR", ROOT / "logs"))

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
SCHEMA_TAG = "v1"
PARTITIONS = int(os.environ.get("KAFKA_PARTITIONS", "6"))

DATASETS = ("dev", "standard")


@dataclass(frozen=True)
class Source:
    """A single input file and where it goes in Kafka."""

    name: str            # cdr | telemetry | inventory | fixture
    filename: str        # file name inside data/<dataset>/
    manifest_stat: str | None  # key in MANIFEST.json "stats" holding the expected row count
    has_header: bool     # CSV header line to skip (and to carry as a Kafka header)
    compacted: bool      # reference data: keep latest value per key


SOURCES: dict[str, Source] = {
    "cdr": Source("cdr", "cdr.jsonl.gz", "primary_rows", False, False),
    "telemetry": Source("telemetry", "telemetry_optional.csv.gz", "telemetry_rows", True, False),
    "inventory": Source("inventory", "cell_inventory.csv", "cells", True, True),
    "fixture": Source("fixture", "quality_fixture.jsonl", None, False, False),
}


def topic_for(dataset: str, source: str) -> str:
    """Topic naming: telecom.<source>.<dataset>.<schema>, e.g. telecom.cdr.dev.v1."""
    return f"telecom.{source}.{dataset}.{SCHEMA_TAG}"


def checkpoint_topic() -> str:
    """Compacted topic that stores the producer's progress, written inside each transaction."""
    return f"telecom.producer-checkpoints.{SCHEMA_TAG}"
