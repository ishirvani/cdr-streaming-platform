import json
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CDR-Member03-BAT04")
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    root = "hdfs://127.0.0.1:19000/bat04/dev"

    schema = """
        event_id STRING,
        subscriber_id STRING,
        cell_id STRING,
        start_ts STRING,
        end_ts STRING,
        outcome STRING,
        schema_version INT
    """

    spark.read.schema(schema).option(
        "mode", "FAILFAST"
    ).json(
        root + "/cdr.jsonl.gz"
    ).createOrReplaceTempView("raw_cdr")

    spark.read.option(
        "header", True
    ).csv(
        root + "/cell_inventory.csv"
    ).createOrReplaceTempView("inventory")

    stats = spark.sql("""
        SELECT count(*) AS total,
            count(DISTINCT event_id) AS unique_events
        FROM raw_cdr
    """).first()

    assert stats.total == 10000
    assert stats.unique_events == 10000

    print("PASS: HDFS raw records =", stats.total)
    print("PASS: HDFS unique events =", stats.unique_events)

    rows = spark.sql("""
        SELECT r.cell_id, i.region_id,
            date_format(
                date_trunc('minute', cast(r.end_ts AS TIMESTAMP)),
                'yyyy-MM-dd HH:mm:ss'
            ) AS start_window,
            count(*) AS attempts,
            sum(CASE WHEN outcome='COMPLETED'
                THEN 1 ELSE 0 END) AS completed,
            sum(CASE WHEN outcome='DROPPED'
                THEN 1 ELSE 0 END) AS dropped,
            sum(CASE WHEN outcome='FAILED'
                THEN 1 ELSE 0 END) AS failed
        FROM raw_cdr r
        JOIN inventory i ON r.cell_id=i.cell_id
        GROUP BY r.cell_id,i.region_id,
            date_trunc('minute',cast(r.end_ts AS TIMESTAMP))
    """).collect()

    fields = (
        "region_id", "attempts",
        "completed", "dropped", "failed"
    )

    actual = {
        (r["cell_id"],r["start_window"]):
            tuple(r[k] for k in fields)
        for r in rows
    }

    expected = {}

    with open("/reference.jsonl") as f:
        for line in f:
            r = json.loads(line)

            key = (r["cell_id"],r["start_window"])

            assert key not in expected

            expected[key] = tuple(r[k] for k in fields)

    assert len(rows) == len(actual) == 400
    assert actual == expected

    print("PASS: 400 HDFS cell-minute KPI keys")
    print("PASS: Exact BAT-03 reference comparison")
    print("===== BAT-04 HDFS VALIDATION: PASS =====")

finally:
    spark.stop()
