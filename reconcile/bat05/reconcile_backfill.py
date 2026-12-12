import sys
import json
import math
import hashlib

from pathlib import Path
from datetime import datetime, timedelta, timezone

ALERT = "HIGH_DROP_RATE_2_CONSECUTIVE_MIN"

COUNTS = (
    "attempts", "completed",
    "dropped", "failed"
)

RATES = ("drop_rate", "fail_rate")

FIELDS = (
    "cell_id", "region_id",
    "start_window", "end_window",
    *COUNTS,
    "drop_numerator", "drop_denominator",
    "fail_numerator", "fail_denominator",
    *RATES,
    "is_final"
)


def utc(value):
    dt = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)

    return dt.astimezone(timezone.utc)


def timestamp(value):
    dt = utc(value)

    assert dt.microsecond == 0

    return dt.strftime("%Y-%m-%d %H:%M:%S")


def key(row):
    return row["cell_id"], row["start_window"]


def metrics(row):
    c = row["completed"]
    d = row["dropped"]
    f = row["failed"]
    n = c+d+f

    return {
        "attempts": n,
        "drop_numerator": d,
        "drop_denominator": c+d,
        "fail_numerator": f,
        "fail_denominator": n,
        "drop_rate": 100*d/(c+d) if c+d else None,
        "fail_rate": 100*f/n if n else None
    }


def equal(a, b, field):
    if field in RATES:
        if a is None or b is None:
            return a is None and b is None

        return math.isclose(
            a,b,
            rel_tol=1e-8,
            abs_tol=1e-6
        )

    return a == b


def load(path, kind):
    result = {}

    data = path.read_bytes()

    assert path.read_bytes() == data

    for number, line in enumerate(
        data.decode().splitlines(),1
    ):
        if not line.strip():
            continue

        try:
            row = json.loads(line)

            for field in (
                "start_window", "end_window"
            ):
                row[field] = timestamp(row[field])

            start = utc(row["start_window"])
            end = utc(row["end_window"])

            assert start.second == 0
            assert end-start == timedelta(minutes=1)

            assert row["cell_id"]
            assert "region_id" in row
            assert type(row["is_final"]) is bool

            for field in COUNTS:
                assert type(row[field]) is int
                assert row[field] >= 0

            for field, value in metrics(row).items():

                if field in row:
                    assert equal(
                        row[field],value,field
                    ), field

                elif field in RATES:
                    assert value is None, field

                row[field] = value

            if kind == "kpi":
                ident = key(row)

            else:
                for field in (
                    "first_triggered_at",
                    "last_window_start"
                ):
                    row[field] = timestamp(row[field])

                ident = row["alert_id"]

                assert row["alert_type"] == ALERT

                expected_id = hashlib.sha256(
                    (
                        row["cell_id"] + "|" +
                        row["start_window"] + "|" +
                        ALERT
                    ).encode()
                ).hexdigest()

                assert ident == expected_id, "alert_id"

            assert ident not in result, "duplicate_key"

            result[ident] = row

        except Exception as exc:
            raise ValueError(
                f"{kind} line {number}: "
                f"{type(exc).__name__} {exc}"
            ) from None

    print(
        "SHA256:", path.name,
        hashlib.sha256(data).hexdigest()
    )

    return result


def compare(expected, actual, kind):
    fields = list(FIELDS)

    if kind == "alert":
        fields += [
            "alert_type",
            "first_triggered_at",
            "last_window_start"
        ]

    missing = sorted(
        expected.keys()-actual.keys()
    )

    extra = sorted(
        actual.keys()-expected.keys()
    )

    changed = {}

    for k in sorted(
        expected.keys() & actual.keys()
    ):
        differences = [
            f for f in fields
            if not equal(
                expected[k].get(f),
                actual[k].get(f),f
            )
        ]

        if differences:
            changed[str(k)] = differences

    return {
        "expected": len(expected),
        "actual": len(actual),
        "missing": len(missing),
        "extra": len(extra),
        "mismatched": len(changed),
        "matching": (
            len(expected.keys() & actual.keys())
            -len(changed)
        ),
        "missing_keys": missing,
        "extra_keys": extra,
        "differences": changed
    }


def zero(report):
    return all(
        report[x] == 0
        for x in ("missing","extra","mismatched")
    )


def summary(report):
    return {
        k:v for k,v in report.items()
        if isinstance(v,int)
    }


def alerts(kpis):
    eligible = {
        k:r for k,r in kpis.items()
        if (
            r["is_final"] is True
            and r["completed"] >= 15
            and r["drop_denominator"] > 0
            and 5*r["dropped"] > r["drop_denominator"]
        )
    }

    output = {}

    for k,row in eligible.items():
        cell,start = k

        prev = (
            utc(start)-timedelta(minutes=1)
        ).strftime("%Y-%m-%d %H:%M:%S")

        if (cell,prev) not in eligible:
            continue

        ident = hashlib.sha256(
            f"{cell}|{start}|{ALERT}".encode()
        ).hexdigest()

        alert = {
            f:row.get(f) for f in FIELDS
        }

        alert.update({
            "alert_id": ident,
            "alert_type": ALERT,
            "first_triggered_at": prev,
            "last_window_start": start
        })

        output[ident] = alert

    return output


def save(path,rows):
    with path.open("x") as f:
        for k in sorted(rows):
            f.write(
                json.dumps(
                    rows[k],
                    sort_keys=True,
                    allow_nan=False
                )+"\n"
            )


def report_file(path,value):
    with path.open("x") as f:
        json.dump(value,f,indent=2)


mode = sys.argv[1]
ref = Path(sys.argv[2])

expected = load(ref/"cell_kpi.jsonl","kpi")
expected_alerts = load(ref/"alerts.jsonl","alert")

assert len(expected) == 400
assert len(expected_alerts) == 3

assert sum(
    r["attempts"] for r in expected.values()
) == 10000

assert zero(compare(
    expected_alerts,alerts(expected),"alert"
))

print("PASS: Alert recalculation from BAT03 KPI")


if mode == "audit":

    audit = Path(sys.argv[3])
    out = Path(sys.argv[4])

    reports = {}

    for name in (
        "final-fix-SMwkx8",
        "run90-tHj2Ku"
    ):
        print("===== AUDIT:",name,"=====")

        root = audit/name/"out/dev"

        try:
            kpis = load(
                root/"kpi/part-finalized.json","kpi"
            )

            observed_alerts = load(
                root/"alerts/part-finalized.json",
                "alert"
            )

            kr = compare(expected,kpis,"kpi")

            ar = compare(
                expected_alerts,observed_alerts,"alert"
            )

            finality_errors = []

            for aid,row in observed_alerts.items():
                target = kpis.get(key(row))

                if (
                    target is None
                    or target["is_final"] != row["is_final"]
                ):
                    finality_errors.append(aid)

            reports[name] = {
                "kpi":kr,
                "alert":ar,
                "alert_finality_errors":finality_errors
            }

            print("FULL KPI:",summary(kr))
            print("FULL ALERT:",summary(ar))
            print("ALERT DIFFERENCES:",ar["differences"])
            print(
                "ALERT FINALITY ERRORS:",
                len(finality_errors)
            )

        except Exception as exc:
            reports[name] = {
                "error":str(exc)
            }

            print("BLOCKED:",str(exc))

    report_file(out/"full_audit.json",reports)

    final = reports["final-fix-SMwkx8"]

    assert "error" not in final
    assert zero(final["kpi"])
    assert zero(final["alert"])
    assert not final["alert_finality_errors"]

    print("PASS: Full DEV snapshot content matches BAT03")

    # Deliberately damaged private copy.
    fixture = {
        k:dict(r) for k,r in expected.items()
    }

    alert = next(iter(expected_alerts.values()))

    missing_key = (
        alert["cell_id"],
        alert["first_triggered_at"]
    )

    changed_key = key(alert)

    del fixture[missing_key]

    row = fixture[changed_key]
    row["completed"] += 1
    row.update(metrics(row))

    extra = dict(
        next(iter(fixture.values()))
    )

    extra["cell_id"] = "BAT05_TEST_EXTRA"

    fixture[key(extra)] = extra

    fixture_dir = out/"damaged"
    fixture_dir.mkdir()

    save(fixture_dir/"cell_kpi.jsonl",fixture)

    save(
        fixture_dir/"alerts.jsonl",
        alerts(fixture)
    )

    before = compare(expected,fixture,"kpi")

    assert before["missing"] == 1
    assert before["extra"] == 1
    assert before["mismatched"] == 1

    print("CONTROLLED DAMAGE:",summary(before))
    print("PASS: Missing/extra/changed fixture created")


elif mode == "repair":

    src = Path(sys.argv[3])
    out = Path(sys.argv[4])

    current = load(src/"cell_kpi.jsonl","kpi")
    current_alerts = load(src/"alerts.jsonl","alert")

    before = compare(expected,current,"kpi")

    before_alerts = compare(
        expected_alerts,current_alerts,"alert"
    )

    repaired = dict(current)

    affected = set()

    for k in current.keys()-expected.keys():
        del repaired[k]
        affected.add(k)

    for k,row in expected.items():
        if (
            k not in current
            or any(
                not equal(
                    row.get(f),
                    current[k].get(f),f
                )
                for f in FIELDS
            )
        ):
            repaired[k] = dict(row)
            affected.add(k)

    for k in current.keys() & repaired.keys():
        if k not in affected:
            assert current[k] == repaired[k]

    repaired_alerts = alerts(repaired)

    after = compare(expected,repaired,"kpi")

    after_alerts = compare(
        expected_alerts,repaired_alerts,"alert"
    )

    assert zero(after)
    assert zero(after_alerts)

    assert sum(
        r["attempts"] for r in repaired.values()
    ) == 10000

    out.mkdir()

    save(out/"cell_kpi.jsonl",repaired)
    save(out/"alerts.jsonl",repaired_alerts)

    report_file(out/"repair_report.json",{
        "before":before,
        "before_alerts":before_alerts,
        "affected_keys":sorted(affected),
        "after":after,
        "after_alerts":after_alerts
    })

    print("BEFORE KPI:",summary(before))
    print("BEFORE ALERT:",summary(before_alerts))
    print("AFFECTED KEYS:",len(affected))
    print("AFTER KPI:",summary(after))
    print("AFTER ALERT:",summary(after_alerts))
    print("PASS: Record conservation")
    print("PASS: Unaffected rows preserved")
    print("PASS: Targeted backfill")


else:
    raise ValueError("Invalid mode")
