"""CDR FastAPI service — OPS-01 mock-first implementation."""
from datetime import datetime, timezone
from typing import Literal

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, ConfigDict

from .mock_data import MOCK_ALERTS, MOCK_KPI_ROWS

app = FastAPI(
    title="CDR API",
    description=(
        "OPS-01 mock-first API. All KPI and alert records are synthetic fixtures; "
        "metric definitions are provisional pending the shared team contract."
    ),
    version="0.1.0",
)


class HealthResponse(BaseModel):
    status: Literal["ok"]
    service: str
    data_source: Literal["mock"]
    clickhouse_connected: Literal[False]


class KPIItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    region: str
    cell: str | None
    call_count: int
    dropped_call_count: int
    drop_rate: float | None
    setup_attempts: int
    setup_failures: int
    setup_failure_rate: float | None


class KPIResponse(BaseModel):
    data_source: Literal["mock"]
    is_mock: Literal[True]
    data_status: Literal["provisional"]
    window_start_utc: datetime | None
    window_end_utc: datetime | None
    items: list[KPIItem]


class AlertItem(BaseModel):
    alert_id: str
    window_start_utc: datetime
    region: str
    cell: str
    severity: Literal["info", "warning", "critical"]
    status: Literal["provisional"]
    code: str
    message: str


class AlertResponse(BaseModel):
    data_source: Literal["mock"]
    is_mock: Literal[True]
    items: list[AlertItem]


def _validate_time_range(from_utc: datetime | None, to_utc: datetime | None) -> None:
    for name, value in (("from_utc", from_utc), ("to_utc", to_utc)):
        if value is not None and value.utcoffset() is None:
            raise HTTPException(status_code=422, detail=f"{name} must include a timezone (UTC recommended)")
    if from_utc is not None and to_utc is not None and from_utc >= to_utc:
        raise HTTPException(status_code=422, detail="from_utc must be earlier than to_utc")


def _in_window(value: datetime, from_utc: datetime | None, to_utc: datetime | None) -> bool:
    return (from_utc is None or value >= from_utc) and (to_utc is None or value < to_utc)


def _rate(numerator: int, denominator: int) -> float | None:
    # Missing denominator is unknown, never silently rendered as zero.
    return numerator / denominator if denominator else None


@app.get("/health", response_model=HealthResponse, tags=["health"])
def health() -> HealthResponse:
    return HealthResponse(
        status="ok", service="cdr-api", data_source="mock", clickhouse_connected=False
    )


@app.get("/api/v1/kpis", response_model=KPIResponse, tags=["kpis"])
def get_kpis(
    region: str | None = Query(default=None, min_length=1),
    cell: str | None = Query(default=None, min_length=1),
    from_utc: datetime | None = Query(default=None, description="Inclusive ISO-8601 timestamp with timezone"),
    to_utc: datetime | None = Query(default=None, description="Exclusive ISO-8601 timestamp with timezone"),
) -> KPIResponse:
    _validate_time_range(from_utc, to_utc)
    rows = [
        row for row in MOCK_KPI_ROWS
        if (region is None or row["region"].casefold() == region.casefold())
        and (cell is None or row["cell"].casefold() == cell.casefold())
        and _in_window(row["window_start"], from_utc, to_utc)
    ]

    # Aggregate raw numerators and denominators first; do not average percentages.
    grouped: dict[tuple[str, str | None], dict[str, int]] = {}
    for row in rows:
        key = (row["region"], row["cell"] if cell else None)
        totals = grouped.setdefault(key, {
            "call_count": 0, "dropped_call_count": 0,
            "setup_attempts": 0, "setup_failures": 0,
        })
        for field in totals:
            totals[field] += row[field]

    items = []
    for (item_region, item_cell), totals in sorted(grouped.items()):
        items.append(KPIItem(
            region=item_region, cell=item_cell,
            call_count=totals["call_count"],
            dropped_call_count=totals["dropped_call_count"],
            drop_rate=_rate(totals["dropped_call_count"], totals["call_count"]),
            setup_attempts=totals["setup_attempts"],
            setup_failures=totals["setup_failures"],
            setup_failure_rate=_rate(totals["setup_failures"], totals["setup_attempts"]),
        ))

    return KPIResponse(
        data_source="mock", is_mock=True, data_status="provisional",
        window_start_utc=from_utc.astimezone(timezone.utc) if from_utc is not None else None,
        window_end_utc=to_utc.astimezone(timezone.utc) if to_utc is not None else None,
        items=items,
    )


@app.get("/api/v1/alerts", response_model=AlertResponse, tags=["alerts"])
def get_alerts(
    region: str | None = Query(default=None, min_length=1),
    cell: str | None = Query(default=None, min_length=1),
    from_utc: datetime | None = Query(default=None, description="Inclusive ISO-8601 timestamp with timezone"),
    to_utc: datetime | None = Query(default=None, description="Exclusive ISO-8601 timestamp with timezone"),
) -> AlertResponse:
    _validate_time_range(from_utc, to_utc)
    rows = [
        row for row in MOCK_ALERTS
        if (region is None or row["region"].casefold() == region.casefold())
        and (cell is None or row["cell"].casefold() == cell.casefold())
        and _in_window(row["window_start"], from_utc, to_utc)
    ]
    items = [AlertItem(
        alert_id=row["alert_id"], window_start_utc=row["window_start"],
        region=row["region"], cell=row["cell"], severity=row["severity"],
        status=row["status"], code=row["code"], message=row["message"],
    ) for row in rows]
    return AlertResponse(data_source="mock", is_mock=True, items=items)


# OPS-24: additive ClickHouse API.
from .routes_v2 import router as v2_router

app.include_router(v2_router)
