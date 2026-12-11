import json
import sys
from pathlib import Path

root = Path(sys.argv[1]) / "out/dev"

def read(path):
    return [
        json.loads(line)
        for line in path.read_text().splitlines()
        if line.strip()
    ]

kpis = read(root / "kpi/part-finalized.json")
alerts = read(root / "alerts/part-finalized.json")

index = {
    (r["cell_id"], r["start_window"]): r
    for r in kpis
}

errors = []

for alert in alerts:
    key = (
        alert["cell_id"],
        alert["start_window"]
    )

    kpi = index[key]

    print(
        key,
        "KPI_FINAL:", kpi["is_final"],
        "ALERT_FINAL:", alert["is_final"]
    )

    if kpi["is_final"] != alert["is_final"]:
        errors.append(key)

print("TOTAL_ALERTS:", len(alerts))
print("FINAL_STATUS_MISMATCH:", len(errors))

if errors:
    print("FINAL_CONSISTENCY: FAIL")
    sys.exit(1)

print("FINAL_CONSISTENCY: PASS")
