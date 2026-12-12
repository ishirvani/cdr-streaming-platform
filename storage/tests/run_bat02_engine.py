import base64
import getpass
import json
import math
import uuid
import urllib.request
import urllib.error

DB = "cdr_fixture"
BACKFILL_BASE = 2 ** 63

run_id = "BAT02_" + uuid.uuid4().hex[:12]
cell_a = run_id + "_A"
cell_b = run_id + "_B"
region = run_id + "_REGION"

password = getpass.getpass("ClickHouse password: ")

if not password:
    raise SystemExit("Empty password")

auth = base64.b64encode(
    f"cdr_admin:{password}".encode()
).decode()

opener = urllib.request.build_opener(
    urllib.request.ProxyHandler({})
)

passed = 0

def query(sql):
    request = urllib.request.Request(
        "http://127.0.0.1:8123/",
        data=sql.encode(),
        headers={"Authorization": "Basic " + auth}
    )
    try:
        with opener.open(request, timeout=30) as r:
            return r.read().decode()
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
    global passed
    if not condition:
        raise AssertionError("FAIL: " + name)
    passed += 1
    print("PASS:", name)

def make_row(cell, minute, version, c, d, f):
    return {
        "cell_id": cell,
        "region_id": region,
        "start_window":
            f"2026-12-11 10:{minute:02d}:00",
        "end_window":
            f"2026-12-11 10:{minute+1:02d}:00",
        "completed": c,
        "dropped": d,
        "failed": f,
        "attempts": c + d + f,
        "is_final": True,
        "snapshot_version": version
    }

def insert(row):
    query(
        f"INSERT INTO {DB}.cell_kpi "
        "FORMAT JSONEachRow\n"
        + json.dumps(row)
    )

def verify(label, expected):
    rows = select(
        f"SELECT * FROM {DB}.v_cell_kpi_latest "
        f"WHERE cell_id = '{cell_a}' "
        "AND start_window = '2026-12-11 10:00:00'"
    )

    check(label + " - one logical row",
          len(rows) == 1)

    row = rows[0]

    fields = [
        "attempts",
        "completed",
        "dropped",
        "failed",
        "snapshot_version"
    ]

    check(
        label + " - correct full snapshot",
        all(
            int(row[key]) == expected[key]
            for key in fields
        )
    )

    print("RESULT:", json.dumps({
        "stage": label,
        "attempts": row["attempts"],
        "version": row["snapshot_version"]
    }))

    other = select(
        f"SELECT attempts FROM {DB}.v_cell_kpi_latest "
        f"WHERE cell_id = '{cell_b}'"
    )

    check(
        label + " - independent cell unchanged",
        len(other) == 1
        and int(other[0]["attempts"]) == 108
    )

    regional = select(
        f"SELECT * FROM {DB}.v_region_kpi "
        f"WHERE region_id = '{region}' "
        "AND start_window = '2026-12-11 10:00:00'"
    )

    total = expected["attempts"] + 108
    drop_num = expected["dropped"] + 10
    drop_den = (
        expected["completed"]
        + expected["dropped"] + 100
    )
    fail_num = expected["failed"] + 8

    check(
        label + " - regional totals correct",
        len(regional) == 1
        and int(regional[0]["attempts"]) == total
        and int(regional[0]["cell_count"]) == 2
        and int(regional[0]["drop_numerator"]) == drop_num
        and int(regional[0]["drop_denominator"]) == drop_den
        and int(regional[0]["fail_numerator"]) == fail_num
        and int(regional[0]["fail_denominator"]) == total
    )

    check(
        label + " - regional rates correct",
        math.isclose(
            float(regional[0]["drop_rate"]),
            100 * drop_num / drop_den,
            rel_tol=1e-9
        )
        and math.isclose(
            float(regional[0]["fail_rate"]),
            100 * fail_num / total,
            rel_tol=1e-9
        )
    )

def verify_alert(label, expected_count):
    alerts = select(
        f"SELECT start_window FROM {DB}.v_alerts "
        f"WHERE cell_id = '{cell_a}'"
    )

    check(
        label,
        len(alerts) == expected_count
        and all(
            r["start_window"] ==
            "2026-12-11 10:01:00"
            for r in alerts
        )
    )

print("===== BAT-02 ENGINE TEST =====")
print("RUN ID:", run_id)
print("DATABASE:", DB)
print(query("SELECT version(), currentUser(), timezone()"))

v1 = make_row(cell_a, 0, 1, 20, 10, 2)
v2 = make_row(cell_a, 0, 2, 25, 12, 3)

bf1 = make_row(
    cell_a, 0, BACKFILL_BASE + 1,
    40, 5, 5
)

bf2 = make_row(
    cell_a, 0, BACKFILL_BASE + 2,
    16, 8, 1
)

insert(make_row(cell_b, 0, 1, 90, 10, 8))
insert(make_row(cell_a, 1, 1, 20, 10, 2))

insert(v1)
verify("T01 INITIAL", v1)
verify_alert("T01 Initial alert exists", 1)

insert(v1)
verify("T02 IDENTICAL REPLAY", v1)

insert(v2)
verify("T03 NEW VERSION", v2)

insert(v1)
verify("T04 OLD VERSION REPLAY", v2)

insert(bf1)
verify("T05 BACKFILL PRIORITY", bf1)
verify_alert("T05 Obsolete alert removed", 0)

insert(v2)
verify("T06 STREAMING AFTER BACKFILL", bf1)
verify_alert("T06 Alert remains absent", 0)

insert(bf2)
verify("T07 NEW BACKFILL", bf2)
verify_alert("T07 Alert recalculated", 1)

insert(bf2)
verify("T08 BACKFILL REPLAY", bf2)

physical = query(
    f"SELECT count() FROM {DB}.cell_kpi "
    f"WHERE cell_id = '{cell_a}' "
    "AND start_window = '2026-12-11 10:00:00'"
).strip()

logical = query(
    f"SELECT count() FROM {DB}.v_cell_kpi_latest "
    f"WHERE cell_id = '{cell_a}' "
    "AND start_window = '2026-12-11 10:00:00'"
).strip()

print("PHYSICAL ROWS:", physical)
print("LOGICAL ROWS:", logical)

check("Final logical uniqueness", logical == "1")

print("TOTAL PASSED CHECKS:", passed)
print("BAT-02 ENGINE TEST: PASS")
