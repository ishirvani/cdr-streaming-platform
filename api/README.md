# CDR API — OPS-01 (mock-first)

FastAPI implementation for health, KPI and alert read endpoints. This stage is intentionally **MOCK ONLY**; it does not connect to ClickHouse or claim production KPI semantics.

## Endpoints

- `GET /health` — service health and explicit mock/ClickHouse status.
- `GET /api/v1/kpis` — KPI aggregates with optional `region`, `cell`, `from_utc` and `to_utc` filters.
- `GET /api/v1/alerts` — alert fixtures with the same filters.

Time filters are ISO-8601 timestamps with timezone. The lower bound is inclusive and the upper bound exclusive. Percentages are calculated from summed numerators and denominators, not averages of row percentages. Missing denominators remain `null`; empty result sets return an empty `items` array.

## Run locally

From repository root:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r api/requirements.txt
uvicorn app.main:app --app-dir api --reload --host 127.0.0.1 --port 8081
```

Open `http://127.0.0.1:8081/docs` for OpenAPI docs.

## Tests

```bash
PYTHONPATH=api pytest -q api/tests
```

## Explicit limitations

- All records are deterministic synthetic fixtures under `api/app/mock_data.py`.
- Every KPI response declares `is_mock=true` and `data_status=provisional`.
- Metric definitions are provisional pending approval of the shared contract in `contracts/` and the member-3 ClickHouse schema/query reference.
- No authentication, production deployment, ClickHouse client, or real CDR data is included in this stage.

## OPS-24 ClickHouse API v2

The v1 endpoints remain synthetic mock endpoints.
The additive v2 endpoints read ClickHouse DEV data.

Endpoints:

- GET /api/v2/health
- GET /api/v2/kpis?level=cell
- GET /api/v2/kpis?level=region
- GET /api/v2/alerts

Database access:

- Dedicated cdr_api_reader account.
- Read-only access to the three API views.
- No direct physical table access.
- Password loaded from CDR_CH_PASSWORD_FILE.
- Never commit credentials or password hashes.

Contract:

- UTC timestamps and half-open time ranges.
- Finalized DEV records.
- Percentage rates, not fractional rates.
- Null rates when denominator is zero.
- Empty items for unmatched filters.
- HTTP 503 when ClickHouse is unavailable.
- No automatic fallback to mock data.
- Maximum 10000 rows per response.

The time filter qualifies src.start_window to avoid
ClickHouse SELECT alias substitution.

Local deployment must use an isolated loopback port.
Production deployment and continuous publication
require separate operational acceptance.
