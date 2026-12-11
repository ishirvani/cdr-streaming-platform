import base64
import getpass
import hashlib
import json
import math
import uuid
import urllib.request
import urllib.error

from datetime import datetime, timedelta

password = getpass.getpass("ClickHouse password: ")

auth = base64.b64encode(
    f"cdr_admin:{password}".encode()
).decode()

opener = urllib.request.build_opener(
    urllib.request.ProxyHandler({})
)

DB = "cdr_fixture"

run_id = "AUDIT_" + uuid.uuid4().hex[:12]

cell_a = run_id + "_A"
cell_b = run_id + "_B"
cell_zero = run_id + "_ZERO"
region = run_id + "_REGION"

print("BAT-01 TEST RUN:", run_id)
print("DATABASE:", DB)

def query(sql):
    request = urllib.request.Request(
        "http://127.0.0.1:8123/",
        data=sql.encode(),
        headers={"Authorization": "Basic " + auth}
    )

    try:
        with opener.open(request, timeout=30) as response:
            return response.read().decode()
    except urllib.error.HTTPError as e:
        raise RuntimeError(e.read().decode()) from None

def select(sql):
    return [
        json.loads(line)
        for line in query(
            sql + " FORMAT JSONEachRow"
        ).splitlines()
        if line.strip()
    ]

def check(name, condition):
    if not condition:
        raise AssertionError("FAIL: " + name)
    print("PASS:", name)

def close(a, b):
    return math.isclose(
        float(a), b, rel_tol=1e-9
    )

def make_row(cell, minute, completed,
             dropped, failed, final=True):

    start = datetime(2026, 12, 11, 10, 0) + \
        timedelta(minutes=minute)

    return {
        "cell_id": cell,
        "region_id": region,
        "start_window": str(start),
        "end_window": str(start + timedelta(minutes=1)),
        "attempts": completed + dropped + failed,
        "completed": completed,
        "dropped": dropped,
        "failed": failed,
        "snapshot_version": 1,
        "is_final": final
    }

def insert(row):
    query(
        f"INSERT INTO {DB}.cell_kpi FORMAT JSONEachRow\n"
        + json.dumps(row)
    )

rows = [
    make_row(cell_a, 0, 20, 10, 2),
    make_row(cell_b, 0, 90, 10, 8),
    make_row(cell_a, 1, 20, 10, 2),

    make_row(cell_a, 3, 20, 10, 2),
    make_row(cell_a, 4, 20, 5, 0),
    make_row(cell_a, 5, 14, 14, 0),

    make_row(cell_a, 6, 20, 10, 0, False),
    make_row(cell_a, 7, 20, 10, 0),

    make_row(cell_zero, 8, 0, 0, 0)
]

for row in rows:
    insert(row)

print("INSERTED FIXTURE ROWS:", len(rows))

cells = select(
    f"SELECT * FROM {DB}.v_cell_kpi_latest "
    f"WHERE region_id = '{region}'"
)

check("Cell row count", len(cells) == 9)

a = next(
    r for r in cells
    if r["cell_id"] == cell_a
    and r["start_window"] == "2026-12-11 10:00:00"
)

check("Materialized numerator",
      int(a["drop_numerator"]) == 10)

check("Materialized denominator",
      int(a["drop_denominator"]) == 30)

check("Cell drop rate",
      close(a["drop_rate"], 100 * 10 / 30))

check("Cell fail rate",
      close(a["fail_rate"], 100 * 2 / 32))

regional = select(
    f"SELECT * FROM {DB}.v_region_kpi "
    f"WHERE region_id = '{region}'"
)

r = next(
    x for x in regional
    if x["start_window"] == "2026-12-11 10:00:00"
)

check("Regional cell count",
      int(r["cell_count"]) == 2)

check("Regional attempts",
      int(r["attempts"]) == 140)

check("Regional completed",
      int(r["completed"]) == 110)

check("Regional dropped",
      int(r["dropped"]) == 20)

check("Regional failed",
      int(r["failed"]) == 10)

check("Regional weighted drop rate",
      close(r["drop_rate"], 100 * 20 / 130))

check("Regional weighted fail rate",
      close(r["fail_rate"], 100 * 10 / 140))

check("Provisional window excluded",
      not any(
          x["start_window"] == "2026-12-11 10:06:00"
          for x in regional
      ))

zero = next(
    x for x in cells
    if x["cell_id"] == cell_zero
)

check("Zero denominator returns NULL",
      zero["drop_rate"] is None
      and zero["fail_rate"] is None)

alerts = select(
    f"SELECT * FROM {DB}.v_alerts "
    f"WHERE region_id = '{region}'"
)

check("Exactly one alert", len(alerts) == 1)

check("Alert minute",
      alerts[0]["start_window"] == "2026-12-11 10:01:00")

check("Alert previous minute",
      alerts[0]["first_triggered_at"] ==
      "2026-12-11 10:00:00")

expected_id = hashlib.sha256(
    (
        cell_a + "|2026-12-11 10:01:00|"
        "HIGH_DROP_RATE_2_CONSECUTIVE_MIN"
    ).encode()
).hexdigest()

check("Stable alert ID",
      alerts[0]["alert_id"] == expected_id)

bad_rows = [
    ("valid_counts", {"attempts": 999}),
    ("valid_cell", {"cell_id": ""}),
    ("valid_window", {
        "end_window": "2026-12-11 10:22:00"
    }),
    ("minute_boundary", {
        "start_window": "2026-12-11 10:20:15",
        "end_window": "2026-12-11 10:21:15"
    }),
    ("valid_version", {"snapshot_version": 0})
]

for constraint, changes in bad_rows:
    bad = make_row(run_id + "_INVALID", 20, 20, 10, 2)
    bad.update(changes)

    try:
        insert(bad)
    except RuntimeError as e:
        check(
            "Constraint " + constraint,
            constraint in str(e)
        )
    else:
        raise AssertionError(
            "Invalid record accepted: " + constraint
        )

print("\nREGIONAL RESULT:", json.dumps(r))
print("\nALERT RESULT:", json.dumps(alerts[0]))

print("\nBAT-01 FIXTURE TEST: PASS")
