import pytest

from fastapi.testclient import TestClient
from app.main import app
from app import clickhouse_client as ch

client = TestClient(app)


@pytest.mark.parametrize("endpoint,params", [
    ("kpis", {"level": "cell"}),
    ("kpis", {"level": "region"}),
    ("alerts", {}),
])
def test_time_filter_uses_source_column(
    monkeypatch, endpoint, params
):
    captured = {}

    def fake(sql, params=None):
        captured["sql"] = sql
        captured["params"] = params
        return []

    monkeypatch.setattr(ch, "query", fake)

    r = client.get(
        f"/api/v2/{endpoint}",
        params={
            **params,
            "from_utc": "2026-01-01T00:00:00Z",
            "to_utc": "2026-01-01T00:01:00Z",
        }
    )

    assert r.status_code == 200
    assert " AS src" in captured["sql"]
    assert "src.start_window >=" in captured["sql"]
    assert "src.start_window <" in captured["sql"]


def test_fractional_time_preserved(monkeypatch):
    captured = {}

    def fake(sql, params=None):
        captured.update(params)
        return []

    monkeypatch.setattr(ch, "query", fake)

    r = client.get("/api/v2/kpis", params={
        "level": "cell",
        "from_utc": "2026-01-01T00:00:00.500Z",
    })

    assert r.status_code == 200
    assert captured["start"].endswith(".500000")


def test_v2_failure_does_not_affect_v1(monkeypatch):
    def fail(*args, **kwargs):
        raise ch.ClickHouseUnavailable()

    monkeypatch.setattr(ch, "query", fail)

    assert client.get("/api/v2/health").status_code == 503
    assert client.get("/api/v2/kpis").status_code == 503
    assert client.get("/api/v2/alerts").status_code == 503

    assert client.get("/health").status_code == 200
    assert client.get("/api/v1/kpis").json()["is_mock"]
    assert client.get("/api/v1/alerts").json()["is_mock"]
