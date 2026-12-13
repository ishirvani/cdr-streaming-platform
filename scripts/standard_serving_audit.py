"""Finite Standard serving audit. Use ONLY a new isolated ClickHouse instance."""
import base64
import json
import math
import os
import sys
import time
from pathlib import Path
from datetime import datetime, timezone
from urllib.request import Request, build_opener, ProxyHandler
from urllib.error import HTTPError
from urllib.parse import urlencode

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "storage/scripts"))
from snapshot_adapter import load_snapshot
from snapshot_sink import SnapshotSink

e, src = map(Path, sys.argv[1:3])
opener = build_opener(ProxyHandler({}))
def query(sql, reader=False):
    user = "cdr_api_reader" if reader else "cdr_admin"
    password = (e / ("reader.secret" if reader else "admin.secret")).read_text().strip()
    token = base64.b64encode((user + ":" + password).encode()).decode()
    url = "http://127.0.0.1:18123/" + ("?readonly=1" if reader else "?output_format_json_quote_64bit_integers=0")
    req = Request(url, data=sql.encode(), headers={"Authorization": "Basic " + token})
    with opener.open(req, timeout=90) as r:
        return r.read().decode()

def read(path):
    return [json.loads(l) for l in path.read_text().splitlines() if l.strip()]

def canon(v):
    t = datetime.fromisoformat(v.replace("Z", "+00:00"))
    return (t if t.tzinfo else t.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)

def compare(actual, ref, keys, fields):
    def index(rows):
        out = {}
        for r in rows:
            k = tuple(canon(r[f]) if f == "start_window" else r[f] for f in keys)
            assert k not in out, ("duplicate", k)
            out[k] = r
        return out
    a,b = index(actual),index(ref)
    assert a.keys() == b.keys(), ("key mismatch", len(a), len(b))
    for k in a:
        for f in fields:
            v,w = a[k][f],b[k][f]
            if f in ("start_window","end_window","first_triggered_at","last_window_start"):
                assert canon(v)==canon(w), (k,f)
            elif f in ("drop_rate","fail_rate") and v is not None and w is not None:
                assert math.isclose(v,w,rel_tol=1e-8,abs_tol=1e-6), (k,f,v,w)
            else:
                assert v==w, (k,f,v,w)

batch=src/"batch-retry/standard"
counts=["attempts","completed","dropped","failed"]
common=["region_id","start_window","end_window",*counts,"drop_rate","fail_rate"]
specs=[
    ("cell_kpi",("cell_id","start_window"),["cell_id",*common],20000),
    ("region_kpi",("region_id","start_window"),["cell_count",*common],400),
    ("alerts",("alert_id",),["alert_id","cell_id","alert_type","first_triggered_at","last_window_start",*common],6),
]
if sys.argv[3]=="publish":
    for i in range(60):
        try:
            query("SELECT 1")
            break
        except Exception:
            if i==59: raise
            time.sleep(2)
    assert query("SELECT count() FROM system.databases WHERE name IN ('cdr_dev','cdr_standard')").strip()=="0"
    for sql in (root/"storage/sql/schema.sql").read_text().replace("__DB__","cdr_standard").split(";"):
        if sql.strip(): query(sql)
    rows=load_snapshot(src/"stream-retry/standard/kpi/part-finalized.json")
    assert rows==load_snapshot(batch/"cell_kpi.jsonl")
    assert len(rows)==20000 and sum(r["attempts"] for r in rows)==1000000
    sink=SnapshotSink(e/"registry.sqlite3",query,allowed_datasets=("standard",))
    for phase in ("publish","replay"):
        sink.publish("standard","streaming","standard-final-audit",1,rows)
        for name,keys,fields,n in specs:
            view={"cell_kpi":"v_cell_kpi_latest","region_kpi":"v_region_kpi","alerts":"v_alerts"}[name]
            actual=[json.loads(l) for l in query("SELECT * FROM cdr_standard."+view+" FORMAT JSONEachRow").splitlines()]
            assert len(actual)==n
            compare(actual,read(batch/(name+".jsonl")),keys,fields)
            print(phase,name,n,"PASS")
    import secrets
    reader=(e/"reader.secret").read_text().strip()
    query("CREATE USER cdr_api_definer IDENTIFIED WITH sha256_password BY '"+secrets.token_hex(32)+"'")
    query("CREATE USER cdr_api_reader IDENTIFIED WITH sha256_password BY '"+reader+"'")
    d=root/"infra/member04/clickhouse"
    for line in (d/"cdr_api_definer-grants.txt").read_text().splitlines():
        if line.startswith("GRANT "): query(line.replace("cdr_dev.","cdr_standard."))
    for name,_,_,_ in specs:
        query((d/("v_api_"+name+".sql")).read_text().replace("cdr_dev.","cdr_standard.").strip().rstrip(";"))
    for line in (d/"cdr_api_reader-grants.txt").read_text().splitlines():
        if line.startswith("GRANT "): query(line.replace("cdr_dev.","cdr_standard."))
    assert query("SELECT count() FROM cdr_standard.v_api_cell_kpi",True).strip()=="20000"
    try:
        query("SELECT count() FROM cdr_standard.cell_kpi",True)
    except HTTPError as exc:
        assert "ACCESS_DENIED" in exc.read().decode() or exc.code==403
    else:
        raise AssertionError("Reader can access base table")
    print("STANDARD_STORAGE_REPLAY: PASS")
elif sys.argv[3]=="api":
    def get(path,params=None):
        with opener.open("http://127.0.0.1:18086/api/v2/"+path+"?"+urlencode(params or {}),timeout=60) as r:
            return json.load(r)
    h=get("health")
    assert h["status"]=="ok" and h["dataset"]=="standard" and h["is_mock"] is False
    for name,keys,fields,n in specs:
        path="alerts" if name=="alerts" else "kpis"
        params={} if name=="alerts" else {"level":"cell" if name=="cell_kpi" else "region"}
        ranges=[("2026-01-01T00:00:00Z","2026-01-01T00:50:00Z"),("2026-01-01T00:50:00Z","2026-01-01T01:40:00Z")] if name=="cell_kpi" else [(None,None)]
        actual=[]
        for start,end in ranges:
            q=dict(params)
            if start: q.update(from_utc=start,to_utc=end)
            r=get(path,q)
            assert r["dataset"]=="standard" and r["is_mock"] is False and r["count"]==len(r["items"])
            actual.extend(r["items"])
        assert len(actual)==n
        compare(actual,read(batch/(name+".jsonl")),keys,fields)
        (e/(name+"-api.json")).write_text(json.dumps(actual))
        print("API",name,n,"PASS")
    print("STANDARD_API: PASS")
else:
    raise ValueError("Invalid mode")
