import json
import tempfile
import unittest

from pathlib import Path
from streaming.src.stream_job import finalize_alerts_dir


class TestAlertFinalization(unittest.TestCase):

    def prepare(self, root, final, include_kpi=True,
                matching=True):

        alerts = root / "alerts"
        kpis = root / "kpi"

        alerts.mkdir()
        kpis.mkdir()

        alert = {
            "alert_id": "TEST-001",
            "cell_id": "CELL0004",
            "start_window": "2026-01-01 00:17:00",
            "is_final": not final,
            "batch_id": 0
        }

        kpi = {
            "cell_id": (
                "CELL0004" if matching else "OTHER"
            ),
            "start_window": alert["start_window"],
            "is_final": final
        }

        (alerts / "part-current.json").write_text(
            json.dumps(alert) + "\n"
        )

        if include_kpi:
            (kpis / "part-finalized.json").write_text(
                json.dumps(kpi) + "\n"
            )

        return alerts

    def test_closed_window(self):

        with tempfile.TemporaryDirectory() as tmp:
            alerts = self.prepare(Path(tmp), True)

            self.assertEqual(
                finalize_alerts_dir(alerts), 1
            )

            row = json.loads(
                (alerts / "part-finalized.json").read_text()
            )

            self.assertIs(row["is_final"], True)

    def test_open_window(self):

        with tempfile.TemporaryDirectory() as tmp:
            alerts = self.prepare(Path(tmp), False)

            finalize_alerts_dir(alerts)

            row = json.loads(
                (alerts / "part-finalized.json").read_text()
            )

            self.assertIs(row["is_final"], False)

    def test_missing_kpi_file(self):

        with tempfile.TemporaryDirectory() as tmp:
            alerts = self.prepare(
                Path(tmp), True, include_kpi=False
            )

            with self.assertRaises(RuntimeError):
                finalize_alerts_dir(alerts)

    def test_missing_kpi_key(self):

        with tempfile.TemporaryDirectory() as tmp:
            alerts = self.prepare(
                Path(tmp), True, matching=False
            )

            with self.assertRaises(RuntimeError):
                finalize_alerts_dir(alerts)


if __name__ == "__main__":
    unittest.main(verbosity=2)
