from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def test_health_explicitly_reports_mock_mode():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {
        "status": "ok", "service": "cdr-api",
        "data_source": "mock", "clickhouse_connected": False,
    }


def test_kpis_return_mock_data_and_weighted_rates():
    response = client.get("/api/v1/kpis", params={"region": "north"})
    assert response.status_code == 200
    body = response.json()
    assert body["is_mock"] is True
    assert body["data_status"] == "provisional"
    north = body["items"][0]
    assert north["call_count"] == 340
    assert north["dropped_call_count"] == 17
    assert north["drop_rate"] == 0.05
    assert north["setup_attempts"] == 354
    assert north["setup_failures"] == 14


def test_kpis_filter_by_cell_case_insensitively():
    response = client.get("/api/v1/kpis", params={"cell": "n-001"})
    assert response.status_code == 200
    assert len(response.json()["items"]) == 1
    assert response.json()["items"][0]["cell"] == "N-001"
    assert response.json()["items"][0]["call_count"] == 260


def test_kpis_filter_by_utc_window_half_open():
    response = client.get("/api/v1/kpis", params={
        "from_utc": "2026-12-10T11:00:00Z",
        "to_utc": "2026-12-10T12:00:00Z",
    })
    assert response.status_code == 200
    assert sum(item["call_count"] for item in response.json()["items"]) == 230


def test_kpis_reject_reversed_time_range():
    response = client.get("/api/v1/kpis", params={
        "from_utc": "2026-12-10T12:00:00Z",
        "to_utc": "2026-12-10T10:00:00Z",
    })
    assert response.status_code == 422


def test_kpis_reject_timezone_naive_timestamps():
    response = client.get("/api/v1/kpis", params={
        "from_utc": "2026-12-10T10:00:00",
    })
    assert response.status_code == 422


def test_unknown_cell_returns_empty_items_not_fake_zeros():
    response = client.get("/api/v1/kpis", params={"cell": "UNKNOWN"})
    assert response.status_code == 200
    assert response.json()["items"] == []


def test_alerts_filter_by_region_and_cell():
    response = client.get("/api/v1/alerts", params={"region": "south", "cell": "S-001"})
    assert response.status_code == 200
    body = response.json()
    assert body["is_mock"] is True
    assert len(body["items"]) == 1
    assert body["items"][0]["alert_id"] == "MOCK-ALERT-002"


def test_alerts_filter_by_utc_window():
    response = client.get("/api/v1/alerts", params={
        "from_utc": "2026-12-10T11:00:00Z",
        "to_utc": "2026-12-10T12:00:00Z",
    })
    assert response.status_code == 200
    assert [item["alert_id"] for item in response.json()["items"]] == ["MOCK-ALERT-002"]


def test_invalid_empty_filter_is_rejected():
    response = client.get("/api/v1/kpis", params={"region": ""})
    assert response.status_code == 422
