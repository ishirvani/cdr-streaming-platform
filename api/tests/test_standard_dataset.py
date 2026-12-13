from fastapi.testclient import TestClient
from app.main import app
from app import clickhouse_client as ch

def test_standard_opt_in(monkeypatch):
    monkeypatch.setenv("CDR_DATASET", "standard")
    calls=[]
    def fake(sql, params=None):
        calls.append(sql)
        return []
    monkeypatch.setattr(ch,"query",fake)
    client=TestClient(app)
    for endpoint in ("health","kpis","alerts"):
        r=client.get("/api/v2/"+endpoint)
        assert r.status_code==200
        assert r.json()["dataset"]=="standard"
    assert all("cdr_standard." in sql for sql in calls)

def test_invalid_dataset(monkeypatch):
    monkeypatch.setenv("CDR_DATASET","invalid")
    assert TestClient(app).get("/api/v2/health").status_code==503
