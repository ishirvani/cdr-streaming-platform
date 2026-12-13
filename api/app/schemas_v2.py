from datetime import datetime
from typing import Literal
from pydantic import BaseModel


class KPIv2(BaseModel):
    region_id: str | None
    cell_id: str | None = None
    cell_count: int | None = None
    start_window: datetime
    end_window: datetime
    attempts: int
    completed: int
    dropped: int
    failed: int
    drop_numerator: int
    drop_denominator: int
    fail_numerator: int
    fail_denominator: int
    drop_rate: float | None
    fail_rate: float | None


class Alertv2(BaseModel):
    alert_id: str
    region_id: str | None
    cell_id: str
    alert_type: str
    start_window: datetime
    end_window: datetime
    first_triggered_at: datetime
    last_window_start: datetime
    attempts: int
    completed: int
    dropped: int
    failed: int
    drop_rate: float | None
    fail_rate: float | None


class ResponseMetadata(BaseModel):
    data_source: Literal["clickhouse"] = "clickhouse"
    dataset: Literal["dev", "standard"] = "dev"
    is_mock: Literal[False] = False
    data_status: Literal["final"] = "final"
    rate_unit: Literal["percent"] = "percent"
    count: int


class KPIResponseV2(ResponseMetadata):
    items: list[KPIv2]


class AlertResponseV2(ResponseMetadata):
    items: list[Alertv2]
