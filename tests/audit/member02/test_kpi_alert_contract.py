import csv
import gzip
import json
import hashlib
import math
import sys

from pathlib import Path
from collections import Counter, defaultdict
from datetime import datetime, timedelta

audit = Path.home() / "cdr-audit-member02"
run = Path(sys.argv[1])

def check(name, condition):
    print(name + ":", "PASS" if condition else "FAIL")
    if not condition:
        raise RuntimeError(name)

def read_jsonl(path):
    return [
        json.loads(line)
        for line in path.read_text().splitlines()
        if line.strip()
    ]

def timestamp(value):
    dt = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )
    return dt.replace(tzinfo=None)

raw = audit / "reference/cdr.jsonl.gz"

manifest = json.loads(
    (audit / "reference/MANIFEST.json").read_text()
)

check(
    "SOURCE_SHA256",
    hashlib.sha256(raw.read_bytes()).hexdigest()
    == manifest["sha256"]["cdr.jsonl.gz"]
)

inventory_path = (
    audit / "source/ingestion/data/dev/cell_inventory.csv"
)

check(
    "INVENTORY_SHA256",
    hashlib.sha256(inventory_path.read_bytes()).hexdigest()
    == manifest["sha256"]["cell_inventory.csv"]
)

with inventory_path.open() as f:
    inventory = {
        row["cell_id"]: row["region_id"]
        for row in csv.DictReader(f)
    }

expected = defaultdict(Counter)
seen = set()

with gzip.open(raw, "rt") as f:
    for line in f:
        row = json.loads(line)
        check_id = row["event_id"]

        if check_id in seen:
            continue

        seen.add(check_id)

        minute = timestamp(
            row["end_ts"]
        ).replace(second=0, microsecond=0)

        key = (row["cell_id"], minute)
        expected[key][row["outcome"]] += 1

kpis = read_jsonl(
    run / "out/dev/kpi/part-finalized.json"
)

alerts = read_jsonl(
    run / "out/dev/alerts/part-finalized.json"
)

check("REFERENCE_UNIQUE_IDS", len(seen) == 10000)
check("KPI_COUNT", len(kpis) == 400)
check("ALERT_COUNT", len(alerts) == 3)

actual = {}
errors = []

for row in kpis:
    key = (
        row["cell_id"],
        timestamp(row["start_window"])
    )

    if key in actual:
        errors.append(("duplicate", str(key)))

    actual[key] = row

    ref = expected.get(key, Counter())

    c = ref["COMPLETED"]
    d = ref["DROPPED"]
    f = ref["FAILED"]
    a = c + d + f

    wanted = {
        "completed": c,
        "dropped": d,
        "failed": f,
        "attempts": a,
        "region_id": inventory[key[0]],
        "is_final": True
    }

    for field, value in wanted.items():
        if row.get(field) != value:
            errors.append((str(key), field))

    if timestamp(row["end_window"]) != \
            key[1] + timedelta(minutes=1):
        errors.append((str(key), "window_length"))

    rates = {
        "drop_rate": 100*d/(c+d) if c+d else None,
        "fail_rate": 100*f/a if a else None
    }

    for field, value in rates.items():
        got = row.get(field)

        if value is None:
            ok = got is None
        else:
            ok = isinstance(got, (int, float)) and \
                math.isclose(
                    got, value,
                    rel_tol=1e-8,
                    abs_tol=1e-8
                )

        if not ok:
            errors.append((str(key), field))

check("KPI_KEY_MATCH", set(actual) == set(expected))
check("KPI_UNIQUE_KEYS", len(actual) == len(kpis))

print("KPI_ERRORS:", errors[:10])

check("KPI_VALUE_MATCH", not errors)

total = sum(r["attempts"] for r in kpis)

check("TOTAL_ATTEMPTS", total == 10000)

eligible = set()

for key, counts in expected.items():
    c = counts["COMPLETED"]
    d = counts["DROPPED"]

    if c >= 15 and c+d and 100*d/(c+d) > 20:
        eligible.add(key)

expected_alerts = {
    (cell, minute)
    for cell, minute in eligible
    if (cell, minute-timedelta(minutes=1))
    in eligible
}

actual_alerts = {
    (r["cell_id"], timestamp(r["start_window"]))
    for r in alerts
}

check(
    "ALERT_EXACT_MATCH",
    actual_alerts == expected_alerts
)

check(
    "ALERT_UNIQUE_IDS",
    len({r["alert_id"] for r in alerts})
    == len(alerts)
)

for row in alerts:
    key = (
        row["cell_id"],
        timestamp(row["start_window"])
    )

    ref = actual[key]

    for field in (
        "attempts", "completed",
        "dropped", "failed"
    ):
        if row[field] != ref[field]:
            raise RuntimeError("Alert mismatch: " + field)

    assert math.isclose(
        row["drop_rate"],
        ref["drop_rate"],
        rel_tol=1e-8
    )

check("ALERT_KPI_VALUES", True)

report = {
    "source_records": len(seen),
    "kpi_rows": len(kpis),
    "alert_rows": len(alerts),
    "total_attempts": total,
    "kpi_errors": len(errors),
    "exact_alert_match": True,
    "alert_cells": sorted(
        {r["cell_id"] for r in alerts}
    )
}

print(json.dumps(report, indent=2))

(run / "contract-verification.json").write_text(
    json.dumps(report, indent=2)
)

print("MEMBER02 KPI ALERT CONTRACT: PASS")
