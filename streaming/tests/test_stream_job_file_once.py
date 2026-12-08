"""STR-01..06: run unified stream_job once from local JSON files (no Kafka)."""

import json
import shutil
import tempfile
from pathlib import Path

from streaming.src.stream_job import run_stream

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "ingestion" / "data" / "dev"


def _stage_sample(input_dir: Path, limit: int = 400) -> None:
    """Materialize a small JSON sample under an ASCII temp path."""
    import gzip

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


def _count_json_rows(folder: Path) -> int:
    total = 0
    if not folder.exists():
        return 0
    for p in folder.glob("*.json"):
        for line in p.read_text(encoding="utf-8").splitlines():
            if line.strip():
                total += 1
    return total


def main() -> None:
    with tempfile.TemporaryDirectory(dir=r"C:\hadoop") as tmp:
        tmp_path = Path(tmp)
        input_dir = tmp_path / "input"
        out_root = tmp_path / "out"
        ckpt_root = tmp_path / "ckpt"
        _stage_sample(input_dir, limit=400)

        # Fresh inventory copy not required; stream_job reads from repo data/dev.
        run_stream(
            dataset="dev",
            source="file",
            file_input=input_dir,
            out_root=out_root,
            checkpoint_root=ckpt_root,
            once=True,
        )

        kpi_rows = _count_json_rows(out_root / "dev" / "kpi")
        alert_rows = _count_json_rows(out_root / "dev" / "alerts")
        print("KPI_ROWS:", kpi_rows)
        print("ALERT_ROWS:", alert_rows)
        print("CHECKPOINT_EXISTS:", (ckpt_root / "dev-file" / "kpi").exists())
        print("STREAM_JOB_FILE_OK:", kpi_rows > 0 and (ckpt_root / "dev-file" / "kpi").exists())


if __name__ == "__main__":
    main()
