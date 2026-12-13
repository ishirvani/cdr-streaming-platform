import os
from datetime import datetime, timezone
from typing import Literal

from fastapi import APIRouter, HTTPException, Query

from . import clickhouse_client as ch
from .schemas_v2 import (
    KPIResponseV2, AlertResponseV2,
)

router = APIRouter(
    prefix="/api/v2",
    tags=["ClickHouse v2"],
)

VIEWS = {
    "cell": "v_api_cell_kpi",
    "region": "v_api_region_kpi",
    "alerts": "v_api_alerts",
}

MAX_ROWS = 10000


def dataset():
    value = os.environ.get('CDR_DATASET', 'dev')
    if value not in ('dev', 'standard'):
        raise HTTPException(503, 'Invalid dataset configuration')
    return value


def read(sql, params=None):
    try:
        return ch.query(sql, params)
    except ch.ClickHouseUnavailable:
        raise HTTPException(
            status_code=503,
            detail="ClickHouse unavailable",
        ) from None


def filters(region, cell, from_utc, to_utc):
    for value in (from_utc, to_utc):
        if value is not None and value.utcoffset() is None:
            raise HTTPException(
                422, "Timezone required"
            )

    if (
        from_utc is not None
        and to_utc is not None
        and from_utc >= to_utc
    ):
        raise HTTPException(
            422, "Invalid time range"
        )

    clauses = []
    params = {}

    for name, value in (
        ("region", region), ("cell", cell)
    ):
        if value is not None:
            value = value.strip()
            if not value:
                raise HTTPException(
                    422, "Empty filter"
                )

            clauses.append(
                f"lowerUTF8({name}_id) = "
                f"lowerUTF8({{{name}:String}})"
            )
            params[name] = value

    for name, value, op in (
        ("start", from_utc, ">="),
        ("end", to_utc, "<"),
    ):
        if value is not None:
            clauses.append(
                f"src.start_window {op} "
                f"toDateTime64({{{name}:String}}, 6, 'UTC')"
            )
            params[name] = value.astimezone(
                timezone.utc
            ).strftime("%Y-%m-%d %H:%M:%S.%f")

    where = (
        " WHERE " + " AND ".join(clauses)
        if clauses else ""
    )

    return where, params


def utc_column(name):
    return (
        f"formatDateTime({name}, "
        "'%Y-%m-%dT%H:%i:%sZ', 'UTC') "
        f"AS {name}"
    )


def fetch(kind, columns, where, params, order):
    rows = read(
        "SELECT " + ", ".join(columns)
        + f" FROM cdr_{dataset()}." + VIEWS[kind] + " AS src"
        + where
        + " ORDER BY " + order
        + f" LIMIT {MAX_ROWS + 1}",
        params,
    )

    if len(rows) > MAX_ROWS:
        raise HTTPException(
            422, "Result too large; narrow time range"
        )

    return rows


@router.get("/health")
def health_v2():
    for view in VIEWS.values():
        read(
            f"SELECT count() AS n FROM "
            f"(SELECT 1 FROM cdr_{dataset()}.{view} LIMIT 1)"
        )

    return {
        "status": "ok",
        "service": "cdr-api",
        "data_source": "clickhouse",
        "dataset": dataset(),
        "is_mock": False,
        "clickhouse_connected": True,
    }


@router.get("/kpis", response_model=KPIResponseV2)
def kpis_v2(
    level: Literal["cell", "region"] = "region",
    region: str | None = Query(
        None, min_length=1, max_length=128
    ),
    cell: str | None = Query(
        None, min_length=1, max_length=128
    ),
    from_utc: datetime | None = None,
    to_utc: datetime | None = None,
):
    if cell is not None and level != "cell":
        raise HTTPException(
            422, "cell filter requires level=cell"
        )

    where, params = filters(
        region, cell, from_utc, to_utc
    )

    columns = [
        "region_id",
        "cell_id" if level == "cell" else "cell_count",
        utc_column("start_window"),
        utc_column("end_window"),
        "attempts", "completed",
        "dropped", "failed",
        "drop_numerator", "drop_denominator",
        "fail_numerator", "fail_denominator",
        "drop_rate", "fail_rate",
    ]

    order = (
        "start_window, region_id, cell_id"
        if level == "cell"
        else "start_window, region_id"
    )

    rows = fetch(
        level, columns, where, params, order
    )

    return {
        "dataset": dataset(),
        "count": len(rows),
        "items": rows,
    }


@router.get("/alerts", response_model=AlertResponseV2)
def alerts_v2(
    region: str | None = Query(
        None, min_length=1, max_length=128
    ),
    cell: str | None = Query(
        None, min_length=1, max_length=128
    ),
    from_utc: datetime | None = None,
    to_utc: datetime | None = None,
):
    where, params = filters(
        region, cell, from_utc, to_utc
    )

    columns = [
        "alert_id", "region_id", "cell_id",
        "alert_type",
        utc_column("start_window"),
        utc_column("end_window"),
        utc_column("first_triggered_at"),
        utc_column("last_window_start"),
        "attempts", "completed",
        "dropped", "failed",
        "drop_rate", "fail_rate",
    ]

    rows = fetch(
        "alerts", columns, where, params,
        "start_window, alert_id",
    )

    return {
        "dataset": dataset(),
        "count": len(rows),
        "items": rows,
    }
