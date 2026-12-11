"""Deterministic mock records for OPS-01.

These records are synthetic teaching fixtures, not production CDR data.
The metric definitions are provisional until the shared KPI contract is approved.
"""
from datetime import datetime, timezone

MOCK_KPI_ROWS = [
    {
        "window_start": datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc),
        "region": "north", "cell": "N-001",
        "call_count": 120, "dropped_call_count": 6,
        "setup_attempts": 125, "setup_failures": 5,
    },
    {
        "window_start": datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc),
        "region": "north", "cell": "N-002",
        "call_count": 80, "dropped_call_count": 4,
        "setup_attempts": 84, "setup_failures": 4,
    },
    {
        "window_start": datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc),
        "region": "south", "cell": "S-001",
        "call_count": 100, "dropped_call_count": 10,
        "setup_attempts": 110, "setup_failures": 10,
    },
    {
        "window_start": datetime(2026, 12, 10, 11, 0, tzinfo=timezone.utc),
        "region": "north", "cell": "N-001",
        "call_count": 140, "dropped_call_count": 7,
        "setup_attempts": 145, "setup_failures": 5,
    },
    {
        "window_start": datetime(2026, 12, 10, 11, 0, tzinfo=timezone.utc),
        "region": "south", "cell": "S-001",
        "call_count": 90, "dropped_call_count": 9,
        "setup_attempts": 98, "setup_failures": 8,
    },
]

MOCK_ALERTS = [
    {
        "alert_id": "MOCK-ALERT-001",
        "window_start": datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc),
        "region": "north", "cell": "N-002",
        "severity": "warning", "status": "provisional",
        "code": "DROP_RATE_HIGH",
        "message": "Synthetic fixture: drop rate exceeded the teaching threshold.",
    },
    {
        "alert_id": "MOCK-ALERT-002",
        "window_start": datetime(2026, 12, 10, 11, 0, tzinfo=timezone.utc),
        "region": "south", "cell": "S-001",
        "severity": "critical", "status": "provisional",
        "code": "SETUP_FAILURE_HIGH",
        "message": "Synthetic fixture: setup failure rate exceeded the teaching threshold.",
    },
]
