"""STR-06: finalize_kpi_dir keeps one row per (cell_id, start_window)."""

import json
import tempfile
from pathlib import Path

from streaming.src.stream_job import finalize_kpi_dir
from streaming.tests._check import check, expect_eq


def main() -> None:
    with tempfile.TemporaryDirectory(dir=r"C:\hadoop") as tmp:
        kpi_dir = Path(tmp) / "kpi"
        batches = kpi_dir / "_batches"
        batches.mkdir(parents=True)

        rows_b0 = [
            {
                "cell_id": "CELL0001",
                "region_id": "R1",
                "start_window": "2026-01-01 00:00:00",
                "end_window": "2026-01-01 00:01:00",
                "attempts": 10,
                "completed": 8,
                "dropped": 2,
                "failed": 0,
                "drop_rate": 20.0,
                "fail_rate": 0.0,
                "is_final": False,
                "batch_id": 0,
                "updated_at": "t0",
            }
        ]
        rows_b1 = [
            {
                "cell_id": "CELL0001",
                "region_id": "R1",
                "start_window": "2026-01-01 00:00:00",
                "end_window": "2026-01-01 00:01:00",
                "attempts": 12,
                "completed": 9,
                "dropped": 3,
                "failed": 0,
                "drop_rate": 25.0,
                "fail_rate": 0.0,
                "is_final": True,
                "batch_id": 1,
                "updated_at": "t1",
            },
            {
                "cell_id": "CELL0001",
                "region_id": "R1",
                "start_window": "2026-01-01 00:01:00",
                "end_window": "2026-01-01 00:02:00",
                "attempts": 5,
                "completed": 5,
                "dropped": 0,
                "failed": 0,
                "drop_rate": 0.0,
                "fail_rate": 0.0,
                "is_final": False,
                "batch_id": 1,
                "updated_at": "t1",
            },
        ]

        # Simulate part-current built from upsert (latest wins)
        current = {
            ("CELL0001", "2026-01-01 00:00:00"): rows_b1[0],
            ("CELL0001", "2026-01-01 00:01:00"): rows_b1[1],
        }
        (kpi_dir / "part-current.json").write_text(
            "\n".join(json.dumps(v) for v in current.values()) + "\n",
            encoding="utf-8",
        )
        (batches / "part-batch-00000.json").write_text(
            "\n".join(json.dumps(r) for r in rows_b0) + "\n", encoding="utf-8"
        )
        (batches / "part-batch-00001.json").write_text(
            "\n".join(json.dumps(r) for r in rows_b1) + "\n", encoding="utf-8"
        )

        n = finalize_kpi_dir(kpi_dir, finalize_complete=False)
        finalized = kpi_dir / "part-finalized.json"
        lines = [json.loads(l) for l in finalized.read_text(encoding="utf-8").splitlines() if l.strip()]
        keys = [(r["cell_id"], r["start_window"]) for r in lines]
        print("FINALIZED_ROWS:", lines)
        print("KEYS:", keys)
        expect_eq("FINALIZED_COUNT", n, 2)
        expect_eq("UNIQUE_KEYS", len(keys), len(set(keys)))
        latest = next(r for r in lines if r["start_window"] == "2026-01-01 00:00:00")
        expect_eq("LATEST_ATTEMPTS", latest["attempts"], 12)
        check("NO_KPI_DUPLICATE_OK", len(keys) == len(set(keys)) == 2)


if __name__ == "__main__":
    main()
