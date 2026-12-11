"""STR-04: stream_job late side-channel with multi micro-batch persistent watermark."""

import json
import tempfile
from pathlib import Path

from streaming.src.stream_job import run_stream
from streaming.tests._check import check, expect_gt


def _stage_multibatch(input_dir: Path) -> None:
    """Two files => two micro-batches (maxFilesPerTrigger=1)."""
    input_dir.mkdir(parents=True, exist_ok=True)
    batch1 = [
        {
            "event_id": "E1",
            "subscriber_id": "S1",
            "cell_id": "CELL0001",
            "start_ts": "2026-01-01T00:00:00Z",
            "end_ts": "2026-01-01T00:00:30Z",
            "outcome": "COMPLETED",
            "schema_version": "1.0",
        },
        {
            "event_id": "E2",
            "subscriber_id": "S1",
            "cell_id": "CELL0001",
            "start_ts": "2026-01-01T00:00:40Z",
            "end_ts": "2026-01-01T00:00:50Z",
            "outcome": "DROPPED",
            "schema_version": "1.0",
        },
        {
            "event_id": "E3",
            "subscriber_id": "S1",
            "cell_id": "CELL0001",
            "start_ts": "2026-01-01T00:01:00Z",
            "end_ts": "2026-01-01T00:01:10Z",
            "outcome": "COMPLETED",
            "schema_version": "1.0",
        },
        {
            "event_id": "E4",
            "subscriber_id": "S1",
            "cell_id": "CELL0001",
            "start_ts": "2026-01-01T00:04:50Z",
            "end_ts": "2026-01-01T00:05:00Z",
            "outcome": "COMPLETED",
            "schema_version": "1.0",
        },
    ]
    batch2 = [
        {
            "event_id": "E5",
            "subscriber_id": "S1",
            "cell_id": "CELL0001",
            "start_ts": "2026-01-01T00:02:00Z",
            "end_ts": "2026-01-01T00:02:20Z",
            "outcome": "DROPPED",
            "schema_version": "1.0",
        },
        {
            "event_id": "E6",
            "subscriber_id": "S1",
            "cell_id": "CELL0001",
            "start_ts": "2026-01-01T00:00:00Z",
            "end_ts": "2026-01-01T00:00:10Z",
            "outcome": "FAILED",
            "schema_version": "1.0",
        },
    ]
    (input_dir / "part-1.json").write_text(
        "\n".join(json.dumps(r) for r in batch1) + "\n", encoding="utf-8"
    )
    (input_dir / "part-2.json").write_text(
        "\n".join(json.dumps(r) for r in batch2) + "\n", encoding="utf-8"
    )
    print("STAGED_MULTIBATCH: part-1=4 part-2=2")


def _event_ids(folder: Path) -> list[str]:
    ids: list[str] = []
    if not folder.exists():
        return ids
    for p in sorted(folder.glob("*.json")):
        for line in p.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            if "event_id" in row:
                ids.append(row["event_id"])
    return sorted(ids)


def main() -> None:
    with tempfile.TemporaryDirectory(dir=r"C:\hadoop") as tmp:
        tmp_path = Path(tmp)
        input_dir = tmp_path / "input"
        out_root = tmp_path / "out"
        ckpt_root = tmp_path / "ckpt"
        _stage_multibatch(input_dir)

        run_stream(
            dataset="dev",
            source="file",
            file_input=input_dir,
            out_root=out_root,
            checkpoint_root=ckpt_root,
            once=True,
            finalize=True,
            finalize_complete=True,
        )

        late_dir = out_root / "dev" / "late" / "_batches"
        accepted_dir = out_root / "dev" / "late" / "_accepted"
        wm_state = out_root / "dev" / "late" / "watermark_state.json"

        rejected = _event_ids(late_dir)
        accepted = _event_ids(accepted_dir)
        print("ACCEPTED_IDS:", accepted)
        print("REJECTED_IDS:", rejected)
        print("WATERMARK_STATE:", wm_state.read_text(encoding="utf-8") if wm_state.exists() else None)

        check("LATE_PATH_EXISTS", late_dir.exists())
        check("ACCEPTED_PATH_EXISTS", accepted_dir.exists())
        check("WATERMARK_STATE_EXISTS", wm_state.exists())
        check("LATE_CHECKPOINT", (ckpt_root / "dev-file" / "late").exists())
        check("E6_REJECTED", "E6" in rejected)
        check("E5_NOT_REJECTED", "E5" not in rejected)
        check("E5_ACCEPTED", "E5" in accepted)
        expect_gt("REJECTED_GT_0", len(rejected), 0)
        print("STR04_LATE_WIRED_MULTIBATCH_OK: True")


if __name__ == "__main__":
    main()
