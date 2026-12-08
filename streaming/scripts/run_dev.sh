#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${ROOT}"
export PYTHONPATH="${ROOT}"
python streaming/tests/test_quality_fixture.py
python streaming/tests/test_kpi_dev_sample.py
