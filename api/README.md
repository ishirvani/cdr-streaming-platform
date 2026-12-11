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
