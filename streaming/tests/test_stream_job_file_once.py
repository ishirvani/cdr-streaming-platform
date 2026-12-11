"""STR-01..06: run unified stream_job once from local JSON files (no Kafka)."""

import gzip
import json
import tempfile
from pathlib import Path

from streaming.src.stream_job import run_stream
from streaming.tests._check import check, expect_gt

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "ingestion" / "data" / "dev"


def _stage_sample(input_dir: Path, limit: int = 400) -> None:
    """Materialize a small JSON sample under an ASCII temp path."""
    src = DATA / "cdr.jsonl.gz"
    input_dir.mkdir(parents=True, exist_ok=True)
    out = input_dir / "part-000.json"
    n = 0
    with gzip.open(src, "rt", encoding="utf-8") as f, out.open(
        "w", encoding="utf-8"
    ) as w:
        for line in f:
            if not line.strip():
                continue
            w.write(line if line.endswith("\n") else line + "\n")
            n += 1
            if n >= limit:
                break
    print("STAGED_ROWS:", n)


def _count_finalized(folder: Path) -> int:
    path = folder / "part-finalized.json"
    if not path.exists():
        return 0
    return sum(1 for line in path.read_text(encoding="utf-8").splitlines() if line.strip())


def _unique_kpi_keys(folder: Path) -> tuple[int, int]:
    path = folder / "part-finalized.json"
    if not path.exists():
        return 0, 0
    keys = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        keys.append((row.get("cell_id"), str(row.get("start_window"))))
    return len(keys), len(set(keys))


def main() -> None:
    with tempfile.TemporaryDirectory(dir=r"C:\hadoop") as tmp:
        tmp_path = Path(tmp)
        input_dir = tmp_path / "input"
        out_root = tmp_path / "out"
        ckpt_root = tmp_path / "ckpt"
        _stage_sample(input_dir, limit=400)

        run_stream(
            dataset="dev",
            source="file",
            file_input=input_dir,
            out_root=out_root,
            checkpoint_root=ckpt_root,
            once=True,
            finalize=True,
        )

        kpi_rows = _count_finalized(out_root / "dev" / "kpi")
        alert_rows = _count_finalized(out_root / "dev" / "alerts")
        n_keys, n_unique = _unique_kpi_keys(out_root / "dev" / "kpi")
        print("KPI_ROWS:", kpi_rows)
        print("ALERT_ROWS:", alert_rows)
        print("KPI_KEYS:", n_keys, "UNIQUE:", n_unique)
        print("CHECKPOINT_EXISTS:", (ckpt_root / "dev-file" / "kpi").exists())
        print("LATE_CHECKPOINT:", (ckpt_root / "dev-file" / "late").exists())
        expect_gt("KPI_ROWS_GT_0", kpi_rows, 0)
        check("CHECKPOINT_EXISTS", (ckpt_root / "dev-file" / "kpi").exists())
        check("LATE_CHECKPOINT_EXISTS", (ckpt_root / "dev-file" / "late").exists())
        check("NO_KPI_DOUBLE_COUNT", n_keys == n_unique)
        check(
            "STREAM_JOB_FILE_OK",
            kpi_rows > 0
            and (ckpt_root / "dev-file" / "kpi").exists()
            and n_keys == n_unique,
        )


if __name__ == "__main__":
    main()
