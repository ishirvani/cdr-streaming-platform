import json
import math

from datetime import datetime, timezone

from snapshot_sink import FIELDS, normalize


def canonical_time(value):

    dt = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)

    dt = dt.astimezone(timezone.utc)

    if dt.microsecond:
        raise ValueError("Fractional minute timestamp")

    return dt.strftime("%Y-%m-%d %H:%M:%S")


def adapt_rows(rows):

    output = []

    for row in rows:

        item = {field: row[field] for field in FIELDS}

        for field in ("start_window", "end_window"):
            item[field] = canonical_time(item[field])

        c = item["completed"]
        d = item["dropped"]
        f = item["failed"]
        n = item["attempts"]

        rates = {
            "drop_rate": 100*d/(c+d) if c+d else None,
            "fail_rate": 100*f/n if n else None
        }

        for field, expected in rates.items():

            actual = row[field]

            if expected is None:
                if actual is not None:
                    raise ValueError(field)

            elif (
                type(actual) not in (int, float)
                or not math.isclose(
                    actual, expected,
                    rel_tol=1e-8,
                    abs_tol=1e-6
                )
            ):
                raise ValueError(field)

        output.append(item)

    return normalize(output)


def load_snapshot(path):

    with open(path, encoding="utf-8") as f:

        rows = [
            json.loads(line)
            for line in f
            if line.strip()
        ]

    return adapt_rows(rows)
