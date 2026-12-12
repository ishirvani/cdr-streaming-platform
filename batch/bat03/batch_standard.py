import csv
import gzip
import json
import hashlib
import math
import sys
from pathlib import Path
from collections import Counter, defaultdict
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(sys.argv[1])
OUT = Path(sys.argv[2])
OUT.mkdir(parents=True, exist_ok=False)

ALERT = "HIGH_DROP_RATE_2_CONSECUTIVE_MIN"
FMT = "%Y-%m-%d %H:%M:%S"
RAW_FMT = "%Y-%m-%dT%H:%M:%SZ"

spark = (
    SparkSession.builder
    .appName("CDR-Member03-BAT03")
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.ansi.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("SPARK_VERSION:", spark.version)
assert spark.version == "3.5.3"

with (ROOT / "cell_inventory.csv").open() as f:
    inventory = list(csv.DictReader(f))

inv = {}

for row in inventory:
    cell = row["cell_id"]
    assert cell and row["region_id"]
    assert cell not in inv, "Duplicate inventory cell"
    inv[cell] = row["region_id"]

spark.createDataFrame(
    list(inv.items()),
    ["cell_id", "region_id"]
).createOrReplaceTempView("inventory")

SCHEMA = """
event_id STRING,
subscriber_id STRING,
cell_id STRING,
start_ts STRING,
end_ts STRING,
outcome STRING,
schema_version INT,
_bad STRING
"""

FIELDS = [
    "attempts", "completed", "dropped", "failed",
    "drop_numerator", "drop_denominator",
    "fail_numerator", "fail_denominator"
]


def save_jsonl(path, rows):
    with path.open("x", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(
                row,
                ensure_ascii=False,
                allow_nan=False
            ) + "\n")


def reference(path):
    opener = gzip.open if path.suffix == ".gz" else open

    raw = 0
    rejected = 0
    valid = []

    with opener(path, "rt", encoding="utf-8") as f:
        for line in f:
            raw += 1

            try:
                r = json.loads(line)

                for key in (
                    "event_id", "subscriber_id", "cell_id"
                ):
                    assert isinstance(r[key], str)
                    assert r[key].strip()

                assert r["cell_id"] in inv
                assert r["outcome"] in (
                    "COMPLETED", "DROPPED", "FAILED"
                )
                assert type(r["schema_version"]) is int
                assert r["schema_version"] == 1

                start = datetime.strptime(
                    r["start_ts"], RAW_FMT
                )
                end = datetime.strptime(
                    r["end_ts"], RAW_FMT
                )
                assert start.strftime(RAW_FMT) == r["start_ts"]
                assert end.strftime(RAW_FMT) == r["end_ts"]
                assert start <= end

                valid.append((
                    end, start, r["cell_id"],
                    r["subscriber_id"], r["outcome"],
                    r["event_id"]
                ))

            except (
                ValueError, KeyError, TypeError,
                AssertionError
            ):
                rejected += 1

    seen = set()
    counts = defaultdict(Counter)

    for end, start, cell, subscriber, outcome, event in sorted(valid):
        if event in seen:
            continue

        seen.add(event)

        minute = end.replace(
            second=0, microsecond=0
        ).strftime(FMT)

        counts[(cell, minute)][outcome] += 1

    return raw, rejected, len(valid)-len(seen), counts


def run(label, path):
    print("===== DATASET:", label, "=====")

    data = spark.read.text(str(path)).select(
        F.from_json(
            "value", SCHEMA,
            {"columnNameOfCorruptRecord": "_bad"}
        ).alias("r")
    ).select("r.*")

    for name in ("start", "end"):
        data = data.withColumn(
            name + "_time",
            F.try_to_timestamp(
                F.col(name + "_ts"),
                F.lit(RAW_FMT.replace(
                    "%Y-%m-%dT%H:%M:%SZ",
                    "yyyy-MM-dd'T'HH:mm:ss'Z'"
                ))
            )
        )

    data.createOrReplaceTempView("raw_cdr")

    checked = spark.sql("""
        SELECT r.*, i.region_id,
        CASE
            WHEN _bad IS NOT NULL THEN 'malformed_json'
            WHEN event_id IS NULL OR trim(event_id)=''
                THEN 'missing_event_id'
            WHEN subscriber_id IS NULL OR trim(subscriber_id)=''
                THEN 'missing_subscriber_id'
            WHEN r.cell_id IS NULL OR trim(r.cell_id)=''
                THEN 'missing_cell_id'
            WHEN start_time IS NULL THEN 'invalid_start_ts'
            WHEN end_time IS NULL THEN 'invalid_end_ts'
            WHEN start_time > end_time THEN 'start_after_end'
            WHEN i.cell_id IS NULL THEN 'unknown_cell'
            WHEN outcome IS NULL OR outcome NOT IN
                ('COMPLETED','DROPPED','FAILED')
                THEN 'invalid_outcome'
            WHEN schema_version IS NULL OR schema_version <> 1
                THEN 'unsupported_schema_version'
            ELSE NULL
        END AS reject_reason
        FROM raw_cdr r
        LEFT JOIN inventory i
        ON r.cell_id = i.cell_id
    """).cache()

    checked.createOrReplaceTempView("checked")

    quality = spark.sql("""
        SELECT reject_reason, count(*) AS n
        FROM checked
        GROUP BY reject_reason
    """).collect()

    total = sum(r.n for r in quality)
    rejected = sum(
        r.n for r in quality
        if r.reject_reason is not None
    )

    unique = spark.sql("""
        SELECT *
        FROM (
            SELECT *,
                row_number() OVER (
                    PARTITION BY event_id
                    ORDER BY end_time, start_time,
                    cell_id, subscriber_id, outcome
                ) AS rn
            FROM checked
            WHERE reject_reason IS NULL
        )
        WHERE rn = 1
    """)

    unique.createOrReplaceTempView("unique_cdr")

    spark.sql("""
        SELECT cell_id, region_id,
            date_trunc('minute', end_time) AS start_window,
            count(*) AS attempts,
            sum(CASE WHEN outcome='COMPLETED'
                THEN 1 ELSE 0 END) AS completed,
            sum(CASE WHEN outcome='DROPPED'
                THEN 1 ELSE 0 END) AS dropped,
            sum(CASE WHEN outcome='FAILED'
                THEN 1 ELSE 0 END) AS failed
        FROM unique_cdr
        GROUP BY cell_id, region_id,
            date_trunc('minute', end_time)
    """).createOrReplaceTempView("counts")

    cell = spark.sql("""
        SELECT *,
            start_window + INTERVAL 1 MINUTE AS end_window,
            dropped AS drop_numerator,
            completed + dropped AS drop_denominator,
            failed AS fail_numerator,
            attempts AS fail_denominator,
            100.0 * dropped /
                nullif(completed+dropped,0) AS drop_rate,
            100.0 * failed /
                nullif(attempts,0) AS fail_rate,
            true AS is_final
        FROM counts
    """).cache()

    cell.createOrReplaceTempView("cell_kpi")

    region = spark.sql("""
        SELECT region_id,start_window,end_window,
            count(*) AS cell_count,
            sum(attempts) AS attempts,
            sum(completed) AS completed,
            sum(dropped) AS dropped,
            sum(failed) AS failed,
            sum(drop_numerator) AS drop_numerator,
            sum(drop_denominator) AS drop_denominator,
            sum(fail_numerator) AS fail_numerator,
            sum(fail_denominator) AS fail_denominator,
            100.0 * sum(drop_numerator) /
                nullif(sum(drop_denominator),0) AS drop_rate,
            100.0 * sum(fail_numerator) /
                nullif(sum(fail_denominator),0) AS fail_rate,
            true AS is_final
        FROM cell_kpi
        GROUP BY region_id,start_window,end_window
    """)

    alerts = spark.sql(f"""
        SELECT *,
            sha2(concat_ws('|',cell_id,
                cast(start_window AS STRING),
                '{ALERT}'),256) AS alert_id,
            '{ALERT}' AS alert_type,
            prev_start AS first_triggered_at,
            start_window AS last_window_start
        FROM (
            SELECT *,
                lag(start_window) OVER (
                    PARTITION BY cell_id
                    ORDER BY start_window
                ) AS prev_start
            FROM cell_kpi
            WHERE drop_rate > 20 AND completed >= 15
        )
        WHERE unix_timestamp(start_window)
              - unix_timestamp(prev_start) = 60
    """).drop("prev_start")

    def records(df):
        return [
            json.loads(x)
            for x in df.select(*[
                F.date_format(c, "yyyy-MM-dd HH:mm:ss").alias(c)
                if t == "timestamp" else F.col(c)
                for c,t in df.dtypes
            ]).toJSON().collect()
        ]

    cells = records(cell)
    regions = records(region)
    alerts_out = records(alerts)

    valid_unique = sum(r["attempts"] for r in cells)
    duplicates = total-rejected-valid_unique

    ref_total, ref_bad, ref_dup, ref = reference(path)

    assert (total,rejected,duplicates) == (
        ref_total,ref_bad,ref_dup
    )

    print("PASS: Quality and dedup reference")

    assert len(cells) == len(ref)

    regional_ref = defaultdict(Counter)
    eligible = set()

    for row in cells:
        key = (row["cell_id"], row["start_window"])
        r = ref[key]

        c = r["COMPLETED"]
        d = r["DROPPED"]
        f = r["FAILED"]
        n = c+d+f

        expected = [n,c,d,f,d,c+d,f,n]

        assert [row[k] for k in FIELDS] == expected
        assert row["region_id"] == inv[key[0]]

        if c+d:
            assert math.isclose(
                row["drop_rate"],100*d/(c+d),
                rel_tol=1e-8,abs_tol=1e-8
            )
        else:
            assert row.get("drop_rate") is None

        assert math.isclose(
            row["fail_rate"],100*f/n,
            rel_tol=1e-8,abs_tol=1e-8
        )

        rk = (row["region_id"],row["start_window"])

        regional_ref[rk].update(
            dict(zip(FIELDS,expected))
        )
        regional_ref[rk]["cell_count"] += 1

        if c >= 15 and c+d and 100*d/(c+d) > 20:
            eligible.add(key)

    print("PASS: Cell KPI reference")

    assert len(regions) == len(regional_ref)

    for row in regions:
        r = regional_ref[
            (row["region_id"],row["start_window"])
        ]

        for k in FIELDS + ["cell_count"]:
            assert row[k] == r[k]

        den = r["drop_denominator"]

        if den:
            assert math.isclose(
                row["drop_rate"],
                100*r["drop_numerator"]/den,
                rel_tol=1e-8,abs_tol=1e-8
            )
        else:
            assert row.get("drop_rate") is None

        assert math.isclose(
            row["fail_rate"],
            100*r["failed"]/r["attempts"],
            rel_tol=1e-8,abs_tol=1e-8
        )

    print("PASS: Weighted regional KPI reference")

    expected_alerts = set()

    for cell_id, minute in eligible:
        previous = (
            datetime.strptime(minute,FMT)
            - timedelta(minutes=1)
        ).strftime(FMT)

        if (cell_id,previous) in eligible:
            payload = f"{cell_id}|{minute}|{ALERT}"

            expected_alerts.add(
                hashlib.sha256(payload.encode()).hexdigest()
            )

    assert len(alerts_out) == len(expected_alerts)
    assert {
        r["alert_id"] for r in alerts_out
    } == expected_alerts

    print("PASS: Alert reference")

    if label == "fixture":
        assert (
            total,rejected,duplicates,valid_unique
        ) == (5,3,1,1)

        print("PASS: Official fixture 5/3/1/1")

    target = OUT / label
    target.mkdir()

    save_jsonl(target/"cell_kpi.jsonl",cells)
    save_jsonl(target/"region_kpi.jsonl",regions)
    save_jsonl(target/"alerts.jsonl",alerts_out)

    stats = {
        "raw": total,
        "rejected": rejected,
        "duplicates": duplicates,
        "valid_unique": valid_unique,
        "cell_kpi": len(cells),
        "region_kpi": len(regions),
        "alerts": len(alerts_out)
    }

    (target/"summary.json").write_text(
        json.dumps(stats,indent=2)
    )

    print("SUMMARY:",json.dumps(stats))
    print(label.upper(),"PASS")

    cell.unpersist()
    checked.unpersist()


try:
    run("fixture",ROOT/"quality_fixture.jsonl")
    run("standard",ROOT/"cdr.jsonl.gz")

    print("===== BAT-03 FIXTURE AND STANDARD: PASS =====")

finally:
    spark.stop()
