import argparse
import base64
import getpass
import urllib.request
from pathlib import Path

parser = argparse.ArgumentParser()

parser.add_argument(
    "--dataset",
    required=True,
    choices=["fixture", "dev", "standard"]
)

args = parser.parse_args()

database = "cdr_" + args.dataset

password = getpass.getpass(
    "ClickHouse password: "
)

if not password:
    raise SystemExit("Empty password")

auth = base64.b64encode(
    f"cdr_admin:{password}".encode()
).decode()

opener = urllib.request.build_opener(
    urllib.request.ProxyHandler({})
)

def query(sql):
    request = urllib.request.Request(
        "http://127.0.0.1:8123/",
        data=sql.encode(),
        headers={
            "Authorization": "Basic " + auth
        }
    )

    try:
        with opener.open(
            request, timeout=30
        ) as response:
            return response.read().decode()
    except urllib.error.HTTPError as error:
        raise RuntimeError(
            error.read().decode()
        ) from None

schema_path = (
    Path(__file__).resolve().parents[1]
    / "sql" / "schema.sql"
)

schema = schema_path.read_text().replace(
    "__DB__", database
)

print("Target database:", database)

print(query(
    "SELECT version(), currentUser(), timezone()"
))

for statement in schema.split(";"):
    statement = statement.strip()

    if statement:
        query(statement)
        print("PASS:", statement.splitlines()[0])

print("\n===== TABLES AND VIEWS =====")

result = query(
    f"SELECT name, engine FROM system.tables "
    f"WHERE database = '{database}' "
    "ORDER BY name"
)

print(result)

expected = {
    "cell_kpi": "ReplacingMergeTree",
    "v_cell_kpi_latest": "View",
    "v_region_kpi": "View",
    "v_alerts": "View"
}

actual = dict(
    line.split("\t")
    for line in result.strip().splitlines()
)

for name, engine in expected.items():
    if actual.get(name) != engine:
        raise RuntimeError(
            f"Unexpected object or engine: {name}"
        )

    print(name, "rows:", query(
        f"SELECT count() FROM {database}.{name}"
    ).strip())

print("\nSCHEMA VALIDATION: PASS")
