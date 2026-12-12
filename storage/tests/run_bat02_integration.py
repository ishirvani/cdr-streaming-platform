import base64
import getpass
import json
import math
import tempfile
import uuid
import urllib.request
import urllib.error
from pathlib import Path

from snapshot_sink import SnapshotSink
from version_manager import VersionConflict, BASE

DB = "cdr_fixture"

run_id = "BAT02_INT_" + uuid.uuid4().hex[:12]
cell_a = run_id + "_A"
cell_b = run_id + "_B"
region = run_id + "_REGION"

state_dir = Path(tempfile.mkdtemp(
    prefix="integration-",
    dir=Path(__file__).resolve().parent
))

registry = state_dir / "versions.sqlite3"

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
    req = urllib.request.Request(
        "http://127.0.0.1:8123/?wait_end_of_query=1",
        data=sql.encode("utf-8"),
        headers={"Authorization": "Basic " + auth}
    )

    try:
        with opener.open(req, timeout=30) as response:
            return response.read().decode()
    except urllib.error.HTTPError as error:
        raise RuntimeError(
            error.read().decode()
        ) from None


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


def make_row(cell, minute, c, d, f):
    return {
        "cell_id": cell,
        "region_id": region,
        "start_window":
            f"2026-12-11 10:{minute:02d}:00",
        "end_window":
            f"2026-12-11 10:{minute+1:02d}:00",
        "attempts": c + d + f,
        "completed": c,
        "dropped": d,
        "failed": f,
        "is_final": True
    }


def send(sink, source, pub, revision, rows):
    return sink.publish(
        "fixture", source, pub, revision, rows
    )


def verify(label, expected, version, alerts):
    rows = select(
        f"SELECT * FROM {DB}.v_cell_kpi_latest "
        f"WHERE cell_id = '{cell_a}' "
        "AND start_window = '2026-12-11 10:00:00'"
    )

    check(
        label + " - logical uniqueness",
        len(rows) == 1
    )

    row = rows[0]

    fields = (
        "attempts", "completed",
        "dropped", "failed"
    )

    check(
        label + " - full snapshot",
        all(
            int(row[key]) == expected[key]
            for key in fields
        )
        and int(row["snapshot_version"]) == version
    )

    other = select(
        f"SELECT attempts FROM {DB}.v_cell_kpi_latest "
        f"WHERE cell_id = '{cell_b}'"
    )

    check(
        label + " - independent cell",
        len(other) == 1
        and int(other[0]["attempts"]) == 108
    )

    regional = select(
        f"SELECT * FROM {DB}.v_region_kpi "
        f"WHERE region_id = '{region}' "
        "AND start_window = '2026-12-11 10:00:00'"
    )

    attempts = expected["attempts"] + 108
    drop_num = expected["dropped"] + 10
    drop_den = (
        expected["completed"]
        + expected["dropped"] + 100
    )
    fail_num = expected["failed"] + 8

    check(
        label + " - regional totals",
        len(regional) == 1
        and int(regional[0]["cell_count"]) == 2
        and int(regional[0]["attempts"]) == attempts
        and int(regional[0]["drop_numerator"]) == drop_num
        and int(regional[0]["drop_denominator"]) == drop_den
        and int(regional[0]["fail_numerator"]) == fail_num
        and int(regional[0]["fail_denominator"]) == attempts
    )

    check(
        label + " - regional rates",
        math.isclose(
            float(regional[0]["drop_rate"]),
            100 * drop_num / drop_den,
            rel_tol=1e-9
        )
        and math.isclose(
            float(regional[0]["fail_rate"]),
            100 * fail_num / attempts,
            rel_tol=1e-9
        )
    )

    actual_alerts = select(
        f"SELECT start_window FROM {DB}.v_alerts "
        f"WHERE cell_id = '{cell_a}'"
    )

    check(
        label + " - alert recalculation",
        len(actual_alerts) == alerts
        and all(
            r["start_window"] ==
            "2026-12-11 10:01:00"
            for r in actual_alerts
        )
    )

    print("RESULT:", json.dumps({
        "stage": label,
        "attempts": row["attempts"],
        "version": row["snapshot_version"],
        "alerts": len(actual_alerts)
    }))


def fail_before(sql):
    raise ConnectionError(
        "Simulated failure before INSERT"
    )


def fail_after(sql):
    query(sql)

    raise TimeoutError(
        "Simulated lost response after real INSERT"
    )


print("===== BAT-02 INTEGRATION TEST =====")
print("RUN ID:", run_id)
print("DATABASE:", DB)
print("REGISTRY:", registry)
print(query("SELECT version(), currentUser(), timezone()"))

sink = SnapshotSink(registry, query)

v1 = make_row(cell_a, 0, 20, 10, 2)
v2 = make_row(cell_a, 0, 25, 12, 3)

bf1 = make_row(cell_a, 0, 40, 5, 5)
bf2 = make_row(cell_a, 0, 16, 8, 1)

initial = [
    v1,
    make_row(cell_a, 1, 20, 10, 2),
    make_row(cell_b, 0, 90, 10, 8)
]

# T01: Initial publication.
send(sink, "streaming", "s1", 1, initial)
verify("T01 INITIAL", v1, 1, 1)

# T02: Replay with reversed row order.
send(
    sink, "streaming", "s1", 1,
    list(reversed(initial))
)
verify("T02 REPLAY", v1, 1, 1)

# T03: New streaming revision.
send(sink, "streaming", "s2", 2, [v2])
verify("T03 UPDATE", v2, 2, 1)

# T04: Old streaming publication.
send(sink, "streaming", "s1", 1, initial)
verify("T04 OLD REPLAY", v2, 2, 1)

# T05: Failure before real INSERT.
broken = SnapshotSink(registry, fail_before)

try:
    send(broken, "backfill", "b1", 1, [bf1])
except ConnectionError:
    print("EXPECTED: failure before INSERT")
else:
    raise AssertionError("Expected ConnectionError")

verify("T05 BEFORE INSERT FAILURE", v2, 2, 1)

# T06: Reopen registry and retry.
sink = SnapshotSink(registry, query)

check(
    "T06 stable backfill version",
    send(sink, "backfill", "b1", 1, [bf1])
    == BASE + 1
)

verify("T06 RECOVERY", bf1, BASE + 1, 0)

# T07: Real INSERT, then simulated lost response.
broken = SnapshotSink(registry, fail_after)

try:
    send(broken, "backfill", "b2", 2, [bf2])
except TimeoutError:
    print("EXPECTED: lost response after INSERT")
else:
    raise AssertionError("Expected TimeoutError")

verify("T07 AFTER INSERT FAILURE", bf2, BASE + 2, 1)

# T08: Reopen registry and retry the same version.
sink = SnapshotSink(registry, query)

check(
    "T08 stable retry version",
    send(sink, "backfill", "b2", 2, [bf2])
    == BASE + 2
)

verify("T08 RETRY", bf2, BASE + 2, 1)

# T09: Streaming cannot override Backfill.
send(sink, "streaming", "s2", 2, [v2])
verify("T09 STREAMING REPLAY", bf2, BASE + 2, 1)

# T10: Same publication, different payload.
conflict = make_row(cell_a, 0, 17, 8, 1)

try:
    send(sink, "backfill", "b2", 2, [conflict])
except VersionConflict:
    print("EXPECTED: conflicting publication rejected")
else:
    raise AssertionError("Expected VersionConflict")

verify("T10 CONFLICT REJECTED", bf2, BASE + 2, 1)

print("TOTAL PASSED CHECKS:", passed)
print("BAT-02 INTEGRATION TEST: PASS")
