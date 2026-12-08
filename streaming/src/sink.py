"""Snapshot sink helpers for Member 3 handoff (STR-06).

Windows-safe writers: avoid Spark write.json which needs winutils/HADOOP_HOME.
"""

import json
from pathlib import Path

from pyspark.sql import DataFrame


def write_json_lines(df: DataFrame, output_path: str) -> None:
    out = Path(output_path)
    out.mkdir(parents=True, exist_ok=True)
    target = out / "part-0000.json"

    rows = [row.asDict(recursive=True) for row in df.collect()]
    with target.open("w", encoding="utf-8") as f:
        for row in rows:
            # Convert non-JSON-native values (e.g. datetime) via default=str
            f.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")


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
