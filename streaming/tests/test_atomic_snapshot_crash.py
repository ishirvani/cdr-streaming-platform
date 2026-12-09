"""STR-06: atomic snapshot write — crash mid-write must not corrupt part-current.

Simulates a truncated temp write and verifies:
  - part-current.json stays intact
  - no double-counting after recovery upsert
  - successful atomic replace updates content exactly once
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

from streaming.src.sink import atomic_write_json_lines
from streaming.src.stream_job import _kpi_key, _upsert_by_key
from streaming.tests._check import check, expect_eq


def _read(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def main() -> None:
    with tempfile.TemporaryDirectory(dir=r"C:\hadoop") as tmp:
        kpi_dir = Path(tmp) / "kpi"
        kpi_dir.mkdir()
        current = kpi_dir / "part-current.json"

        base_rows = [
            {
                "cell_id": "CELL0001",
                "start_window": "2026-01-01 00:00:00",
                "attempts": 10,
                "batch_id": 0,
            },
            {
                "cell_id": "CELL0001",
                "start_window": "2026-01-01 00:01:00",
                "attempts": 5,
                "batch_id": 0,
            },
        ]
        atomic_write_json_lines(base_rows, current)
        before = _read(current)
        expect_eq("INITIAL_ROWS", len(before), 2)
        print("INITIAL_SNAPSHOT:", before)

        # Simulate crash: leave a truncated .tmp next to the target (never replaces).
        crash_tmp = current.with_name(f".{current.name}.{os.getpid()}.tmp")
        crash_tmp.write_text('{"cell_id":"CELL0001","attempts":999,"corru', encoding="utf-8")
        check("CRASH_TMP_EXISTS", crash_tmp.exists())
        check("CURRENT_INTACT_AFTER_CRASH_TMP", _read(current) == before)
        print("AFTER_CRASH_TMP_CURRENT_OK:", True)

        # Recovery write: new batch upserts attempts for same key, atomic replace.
        incoming = [
            {
                "cell_id": "CELL0001",
                "start_window": "2026-01-01 00:00:00",
                "attempts": 12,
                "batch_id": 1,
            },
            {
                "cell_id": "CELL0002",
                "start_window": "2026-01-01 00:00:00",
                "attempts": 3,
                "batch_id": 1,
            },
        ]
        merged = _upsert_by_key(before, incoming, _kpi_key)
        atomic_write_json_lines(merged, current)

        after = _read(current)
        keys = sorted((r["cell_id"], r["start_window"]) for r in after)
        print("AFTER_RECOVERY:", after)
        expect_eq("UNIQUE_KEYS_3", len(after), 3)
        expect_eq(
            "KEYS_NO_DOUBLE",
            keys,
            [
                ("CELL0001", "2026-01-01 00:00:00"),
                ("CELL0001", "2026-01-01 00:01:00"),
                ("CELL0002", "2026-01-01 00:00:00"),
            ],
        )
        latest = next(
            r
            for r in after
            if r["cell_id"] == "CELL0001" and r["start_window"] == "2026-01-01 00:00:00"
        )
        expect_eq("UPSERT_ATTEMPTS_12", latest["attempts"], 12)
        check("NO_CORRUPT_JSON", all("cell_id" in r for r in after))
        # leftover crash tmp may remain or be cleaned; current must be valid either way
        print("STR06_ATOMIC_SNAPSHOT_OK: True")


if __name__ == "__main__":
    main()
