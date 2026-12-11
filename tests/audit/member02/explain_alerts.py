import json
import sys
from pathlib import Path
from collections import Counter
from datetime import datetime, timedelta

root = Path(sys.argv[1]) / "out/dev"

def read(path):
    return [
        json.loads(line)
        for line in path.read_text().splitlines()
        if line.strip()
    ]

kpis = read(root / "kpi/part-finalized.json")
alerts = read(root / "alerts/part-finalized.json")

alert_keys = {
    (r["cell_id"], r["start_window"])
    for r in alerts
}

for cell in ("CELL0002", "CELL0004"):

    rows = sorted(
        [r for r in kpis if r["cell_id"] == cell],
        key=lambda r: r["start_window"]
    )

    print("\n===== " + cell + " =====")

    print(
        "MINUTE   ATT  COMP  DROP  FAIL"
        "  DROP%   ELIGIBLE  ALERT"
    )

    for r in rows:

        rate = r["drop_rate"]

        eligible = (
            rate is not None
            and rate > 20
            and r["completed"] >= 15
        )

        alert = (
            r["cell_id"], r["start_window"]
        ) in alert_keys

        minute = datetime.fromisoformat(
            r["start_window"]
        ).strftime("%H:%M")

        rate_text = (
            f"{rate:.2f}"
            if rate is not None else "NULL"
        )

        print(
            f"{minute:7} "
            f"{r['attempts']:4} "
            f"{r['completed']:5} "
            f"{r['dropped']:5} "
            f"{r['failed']:5} "
            f"{rate_text:>7} "
            f"{str(eligible):>9} "
            f"{str(alert):>6}"
        )

print("\n===== EXACT ALERT DETAILS =====")

for a in sorted(
    alerts,
    key=lambda r: (r["cell_id"], r["start_window"])
):
    print(json.dumps(a, indent=2))

print("\n===== ALERTS PER CELL =====")

print(json.dumps(
    Counter(a["cell_id"] for a in alerts),
    indent=2
))

print("TOTAL_ALERTS:", len(alerts))
