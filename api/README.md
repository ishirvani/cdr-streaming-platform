# CDR API — Member 04 (Seyed Iman Shirvani)

FastAPI read service. v1 retains synthetic mock fixtures; v2 reads finalized DEV or Standard data from ClickHouse without mock fallback.

## Local execution and tests

Python 3.12; from repository root in an isolated environment:

```bash
python3 -m venv .venv-api
source .venv-api/bin/activate
python -m pip install -r api/requirements.txt
python -m pip check
PYTHONPATH=api python -m pytest -v api/tests
uvicorn app.main:app --app-dir api --host 127.0.0.1 --port 8081
```

Choose an unused loopback port. Open http://127.0.0.1:8081/docs. v2 requires an authorized ClickHouse instance for the selected dataset with the three API views and a provisioned reader password file. Set CDR_CH_ENDPOINT (default http://127.0.0.1:8123) and CDR_CH_PASSWORD_FILE to the actual protected file path before starting. Set CDR_DATASET=standard for an isolated Standard instance; default is dev. Never commit credentials or expose the service publicly without authorization.

## Endpoints and semantics

- GET /health: process health; GET /api/v2/health: checks all three selected dataset views.
- GET /api/v1/kpis and /api/v1/alerts: mock fixtures.
- GET /api/v2/kpis?level=cell or level=region; GET /api/v2/alerts: real selected dataset.
- Filters region, cell, from_utc, to_utc; cell filter on KPI requires level=cell. Timezone required, half-open UTC ranges, invalid range 422.
- Weighted rates from summed counts; zero denominator null; empty results return empty items.
- More than 10,000 rows returns 422; narrow the time range. DB failure returns 503; no mock fallback.

Reader cdr_api_reader is restricted to the selected dataset's v_api_cell_kpi, v_api_region_kpi and v_api_alerts. SELECT-only client, readonly=1, no redirects or environment proxy. See [routes](app/routes_v2.py) and [client](app/clickhouse_client.py).

## Evidence and limits

Recorded local regression: 42 tests passed (Standard serving audit); [API CI workflow](../.github/workflows/cdr-member04-api-ci.yml) and [run 49057858462](https://github.com/ishirvani/cdr-streaming-platform/actions/runs/49057858462). CI tests are not proof of Standard end-to-end operation. See [dashboard](../dashboard/README.md), [Kubernetes](../k8s/README.md), [CI](../ci/README.md). Finite Standard API comparison passed (20,000/400/6) in the isolated lab; see [audit](../docs/audit/FINAL_STANDARD_20261213.md). Production authentication, continuous publication and risk acceptance remain separate gates.
