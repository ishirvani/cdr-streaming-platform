import pytest

from fastapi.testclient import TestClient
from app.main import app
from app import clickhouse_client as ch

client = TestClient(app)


def test_v2_health(monkeypatch):
    calls = []

    def fake(sql, params=None):
        calls.append(sql)
        return [{"n": 1}]

    monkeypatch.setattr(ch, "query", fake)

    r = client.get("/api/v2/health")
    assert r.status_code == 200
    assert r.json()["clickhouse_connected"] is True
    assert r.json()["is_mock"] is False
    assert len(calls) == 3


@pytest.mark.parametrize("endpoint", [
    "health", "kpis", "alerts",
])
def test_v2_database_unavailable(monkeypatch, endpoint):
    def fail(*args, **kwargs):
        raise ch.ClickHouseUnavailable()

    monkeypatch.setattr(ch, "query", fail)

    r = client.get(f"/api/v2/{endpoint}")
    assert r.status_code == 503
    assert r.json()["detail"] == "ClickHouse unavailable"


def test_v2_empty_result(monkeypatch):
    monkeypatch.setattr(
        ch, "query", lambda *a, **k: []
    )

    r = client.get("/api/v2/kpis")
    assert r.status_code == 200
    assert r.json()["items"] == []
    assert r.json()["count"] == 0
    assert r.json()["is_mock"] is False


def test_v2_parameter_binding(monkeypatch):
    captured = {}

    def fake(sql, params=None):
        captured["sql"] = sql
        captured["params"] = params
        return []

    monkeypatch.setattr(ch, "query", fake)

    value = "x' OR 1=1 --"

    r = client.get("/api/v2/kpis", params={
        "level": "cell",
        "region": value,
    })

    assert r.status_code == 200
    assert value not in captured["sql"]
    assert captured["params"]["region"] == value
    assert "v_api_cell_kpi" in captured["sql"]


@pytest.mark.parametrize("params", [
    {"from_utc": "2026-12-10T10:00:00"},
    {"from_utc": "invalid"},
    {"from_utc": "2026-12-10T12:00:00Z",
     "to_utc": "2026-12-10T11:00:00Z"},
    {"level": "invalid"},
    {"cell": "C01", "level": "region"},
    {"region": "   "},
])
def test_v2_validation(params):
    r = client.get("/api/v2/kpis", params=params)
    assert r.status_code == 422


def test_v2_utc_conversion(monkeypatch):
    captured = {}

    def fake(sql, params=None):
        captured.update(params)
        return []

    monkeypatch.setattr(ch, "query", fake)

    r = client.get("/api/v2/kpis", params={
        "from_utc": "2026-12-10T13:30:00+03:30"
    })

    assert r.status_code == 200
    assert captured["start"] == (
        "2026-12-10 10:00:00.000000"
    )


def test_v2_result_limit(monkeypatch):
    monkeypatch.setattr(
        ch, "query", lambda *a, **k: [{}] * 10001
    )

    assert client.get("/api/v2/kpis").status_code == 422


def test_v1_remains_mock(monkeypatch):
    def fail(*args, **kwargs):
        raise AssertionError("Unexpected database access")

    monkeypatch.setattr(ch, "query", fail)

    assert client.get("/health").json()["data_source"] == "mock"
    assert client.get("/api/v1/kpis").json()["is_mock"] is True
    assert client.get("/api/v1/alerts").json()["is_mock"] is True


def test_client_rejects_write():
    with pytest.raises(ValueError):
        ch.query("INSERT INTO forbidden VALUES (1)")


def test_client_missing_credentials(monkeypatch):
    monkeypatch.delenv(
        "CDR_CH_PASSWORD_FILE", raising=False
    )

    with pytest.raises(ch.ClickHouseUnavailable):
        ch.query("SELECT 1")
