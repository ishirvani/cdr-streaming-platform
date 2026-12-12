import sys
import json
import math
import hashlib
import subprocess

from pathlib import Path

from snapshot_adapter import load_snapshot, adapt_rows
from snapshot_sink import SnapshotSink
from version_manager import BASE

cid, stream, ref, work = sys.argv[1:]

stream = Path(stream)
ref = Path(ref)
work = Path(work)

registry = work/"versions.sqlite3"


def query(sql):

    return subprocess.check_output(
        [
            "sudo", "docker", "exec", "-i", cid,
            "clickhouse-client", "--multiquery"
        ],
        input=sql.encode()
    ).decode()


def select(sql):

    return [
        json.loads(line)
        for line in query(
            sql+" FORMAT JSONEachRow"
        ).splitlines()
        if line.strip()
    ]


def key(r):
    return r["cell_id"], r["start_window"]


def read(path):

    return [
        json.loads(line)
        for line in path.read_text().splitlines()
        if line.strip()
    ]


def check(label, condition):

    if not condition:
        raise AssertionError(label)

    print("PASS:", label)


def compare(actual, expected, keys, fields):

    def index(rows):

        result = {}

        for row in rows:

            k = tuple(row[f] for f in keys)

            assert k not in result

            result[k] = row

        return result

    a = index(actual)
    b = index(expected)

    assert a.keys() == b.keys()

    for k in a:

        for field in fields:

            x = a[k][field]
            y = b[k][field]

            if field in ("drop_rate", "fail_rate"):

                if x is None or y is None:
                    assert x is None and y is None

                else:
                    assert math.isclose(
                        float(x), float(y),
                        rel_tol=1e-8,
                        abs_tol=1e-6
                    )

            elif type(y) is int:
                assert int(x) == y

            else:
                assert x == y, (k,field)


source = stream/"kpi/part-finalized.json"

expected_hash = (
    "907c54a202a491a5642b0961eaa01aacf1fde097207f3c9e2cb8a577f4d44973"
)

check(
    "Audited streaming snapshot SHA256",
    hashlib.sha256(source.read_bytes()).hexdigest()
    == expected_hash
)

rows = load_snapshot(source)

reference = load_snapshot(ref/"cell_kpi.jsonl")

check("400 normalized streaming rows",len(rows)==400)

check("Independent Batch equality",rows==reference)

check(
    "10000 attempts",
    sum(r["attempts"] for r in rows)==10000
)

# Default guard must remain active.

try:

    SnapshotSink(registry, query).publish(
        "dev","streaming","guard-test",1,rows
    )

except ValueError:

    print("PASS: Default fixture-only guard")

else:

    raise AssertionError("DEV enabled by default")


# Reject incorrect derived rates.

bad = read(source)

bad[0]["drop_rate"] = 999

try:
    adapt_rows(bad)

except ValueError:
    print("PASS: Invalid rate rejected")

else:
    raise AssertionError("Invalid rate accepted")


sink = SnapshotSink(
    registry, query,
    allowed_datasets=("dev",)
)

v1 = sink.publish(
    "dev","streaming","dev-snapshot-1",1,rows
)

check("First publication version",v1==1)


def verify(label):

    cell = select(
        "SELECT * FROM cdr_dev.v_cell_kpi_latest"
    )

    region = select(
        "SELECT * FROM cdr_dev.v_region_kpi"
    )

    alerts = select(
        "SELECT * FROM cdr_dev.v_alerts"
    )

    fields = (
        "attempts","completed","dropped","failed",
        "drop_rate","fail_rate"
    )

    compare(
        cell,read(ref/"cell_kpi.jsonl"),
        ("cell_id","start_window"),
        ("region_id","end_window","is_final",*fields)
    )

    compare(
        region,read(ref/"region_kpi.jsonl"),
        ("region_id","start_window"),
        ("end_window",*fields)
    )

    compare(
        alerts,read(ref/"alerts.jsonl"),
        ("alert_id",),
        (
            "cell_id","region_id",
            "start_window","end_window",
            "alert_type","first_triggered_at",
            "last_window_start","is_final",*fields
        )
    )

    check(label+" cell KPI",len(cell)==400)

    check(label+" region KPI",len(region)==80)

    check(label+" alerts",len(alerts)==3)

    check(
        label+" attempts",
        sum(int(r["attempts"]) for r in cell)==10000
    )


verify("INITIAL")

# Replay exactly the same publication.

sink.publish(
    "dev","streaming","dev-snapshot-1",1,
    list(reversed(rows))
)

verify("REPLAY")

# Introduce an incorrect snapshot for one key.

original = dict(rows[0])

damaged = dict(original)

damaged["completed"] += 1
damaged["attempts"] += 1

sink.publish(
    "dev","streaming","dev-snapshot-2",2,
    [damaged]
)

check(
    "Controlled mismatch detected",
    query(
        "SELECT sum(attempts) "
        "FROM cdr_dev.v_cell_kpi_latest"
    ).strip()=="10001"
)

# Repair with the independent Batch reference.

repair = next(
    r for r in reference
    if key(r)==key(original)
)

version = sink.publish(
    "dev","backfill","dev-backfill-1",1,[repair]
)

check("Backfill priority",version==BASE+1)

verify("BACKFILL")

# Reopen registry and replay both old and new data.

sink = SnapshotSink(
    registry,query,
    allowed_datasets=("dev",)
)

sink.publish(
    "dev","backfill","dev-backfill-1",1,[repair]
)

sink.publish(
    "dev","streaming","dev-snapshot-2",2,[damaged]
)

verify("RESTART AND REPLAY")

check(
    "Fixture database unchanged",
    query(
        "SELECT count() FROM cdr_fixture.cell_kpi"
    ).strip()=="0"
)

print("===== DEV INTEGRATION PASS =====")
