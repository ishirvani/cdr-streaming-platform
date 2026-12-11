from datetime import datetime, timezone
from importlib import import_module

import pytest
from fastapi.testclient import TestClient

api = import_module("app.main")
client = TestClient(api.app)


def test_utc_normalization():
    r = client.get("/api/v1/kpis", params={
        "from_utc": "2026-12-10T13:30:00+03:30",
        "to_utc": "2026-12-10T14:30:00+03:30",
    })
    assert r.status_code == 200
    body = r.json()
    assert body["window_start_utc"] == "2026-12-10T10:00:00Z"
    assert body["window_end_utc"] == "2026-12-10T11:00:00Z"
    assert sum(x["call_count"] for x in body["items"]) == 300


def test_zero_denominator(monkeypatch):
    monkeypatch.setattr(api, "MOCK_KPI_ROWS", [{
        "window_start": datetime(2026, 12, 10, 10, tzinfo=timezone.utc),
        "region": "test", "cell": "T-001",
        "call_count": 0, "dropped_call_count": 0,
        "setup_attempts": 0, "setup_failures": 0,
    }])
    r = client.get("/api/v1/kpis", params={"region": "test"})
    assert r.status_code == 200
    item = r.json()["items"][0]
    assert item["drop_rate"] is None
    assert item["setup_failure_rate"] is None


def test_unequal_weighted_rates(monkeypatch):
    ts = datetime(2026, 12, 10, 10, tzinfo=timezone.utc)
    monkeypatch.setattr(api, "MOCK_KPI_ROWS", [
        {
            "window_start": ts,
            "region": "test", "cell": "T-001",
            "call_count": 100, "dropped_call_count": 10,
            "setup_attempts": 100, "setup_failures": 10,
        },
        {
            "window_start": ts,
            "region": "test", "cell": "T-002",
            "call_count": 900, "dropped_call_count": 180,
            "setup_attempts": 900, "setup_failures": 180,
        },
    ])
    r = client.get("/api/v1/kpis", params={"region": "test"})
    assert r.status_code == 200
    item = r.json()["items"][0]
    assert item["call_count"] == 1000
    assert item["drop_rate"] == pytest.approx(0.19)
    assert item["setup_failure_rate"] == pytest.approx(0.19)


def test_combined_filters():
    r = client.get("/api/v1/kpis", params={
        "region": "north",
        "cell": "N-001",
        "from_utc": "2026-12-10T10:00:00Z",
        "to_utc": "2026-12-10T11:00:00Z",
    })
    assert r.status_code == 200
    items = r.json()["items"]
    assert len(items) == 1
    assert items[0]["call_count"] == 120


def test_mismatched_region_and_cell():
    r = client.get("/api/v1/kpis", params={
        "region": "south", "cell": "N-001",
    })
    assert r.status_code == 200
    assert r.json()["items"] == []


def test_equal_time_bounds():
    r = client.get("/api/v1/kpis", params={
        "from_utc": "2026-12-10T10:00:00Z",
        "to_utc": "2026-12-10T10:00:00Z",
    })
    assert r.status_code == 422


def test_invalid_datetime():
    r = client.get("/api/v1/kpis", params={
        "from_utc": "invalid-date",
    })
    assert r.status_code == 422


def test_unknown_alert_region():
    r = client.get("/api/v1/alerts", params={
        "region": "UNKNOWN",
    })
    assert r.status_code == 200
    assert r.json()["items"] == []
