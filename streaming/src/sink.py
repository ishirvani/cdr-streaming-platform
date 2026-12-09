"""Snapshot sink helpers for Member 3 handoff (STR-06).

Windows-safe writers: avoid Spark write.json which needs winutils/HADOOP_HOME.
Atomic replace protects part-current.json against crash mid-write.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

from pyspark.sql import DataFrame


def atomic_write_text(path: Path, text: str, encoding: str = "utf-8") -> None:
    """Write via temp file then os.replace (atomic on Windows NTFS and POSIX)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with tmp.open("w", encoding=encoding, newline="\n") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


def atomic_write_json_lines(rows: list[dict], path: Path) -> None:
    """Atomically write JSONL snapshot (temp + replace)."""
    lines = [
        json.dumps(row, ensure_ascii=False, default=str) for row in rows
    ]
    payload = ("\n".join(lines) + ("\n" if lines else ""))
    atomic_write_text(Path(path), payload)


def write_json_lines(df: DataFrame, output_path: str) -> None:
    out = Path(output_path)
    out.mkdir(parents=True, exist_ok=True)
    target = out / "part-0000.json"

    rows = [row.asDict(recursive=True) for row in df.collect()]
    atomic_write_json_lines(rows, target)


def write_kpi_snapshot(kpi_df: DataFrame, output_path: str) -> None:
    """Write full cell-minute KPI snapshot (not incremental counters)."""
    selected = kpi_df.select(
        "cell_id",
        "region_id",
        "start_window",
        "end_window",
        "attempts",
        "completed",
        "dropped",
        "failed",
        "drop_rate",
        "fail_rate",
        "is_final",
    )
    write_json_lines(selected, output_path)


def write_alerts_snapshot(alerts_df: DataFrame, output_path: str) -> None:
    """Write alert snapshot for Member 3 / API."""
    write_json_lines(alerts_df, output_path)


def write_quarantine_snapshot(quarantine_df: DataFrame, output_path: str) -> None:
    """Persist rejected rows with reject_reason for audit."""
    write_json_lines(quarantine_df, output_path)
