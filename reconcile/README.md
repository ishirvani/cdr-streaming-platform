# Reconciliation — Member 03 (Pouria Najaf-Rad)

BAT-05 compares finalized Streaming snapshots against independent BAT-03 Batch reference and repairs affected logical keys in private output copies.

## Run in isolated DEV workspace

From repository root, with verified reference and audit directories:

```bash
python3 reconcile/bat05/reconcile_backfill.py audit /path/to/reference /path/to/member02/audit /path/to/work
bash reconcile/bat05/backfill.sh /path/to/reference /path/to/input /path/to/new/output
```

The repair output must not exist. Preserve originals. Compare cell/window keys, counts, rate numerators/denominators, alert IDs, UTC timestamps and finality.

## Evidence

M03-E25 closed-window comparison; M03-E26 full DEV 400/400 KPI, 3/3 alerts, 10,000 attempts, zero discrepancies. Controlled missing/extra/mismatched KPI and missing alert repaired; repeat affected zero keys and produced byte-identical output. M03-E27 repaired one real alert-finality discrepancy without changing original files.

See [full BAT-05 guide](bat05/README.md), [Batch reference](../batch/README.md), [DEV storage integration](../storage/DEV_INTEGRATION.md). This is a private-copy repair lab, not a continuous late-data repair engine or operational ClickHouse deletion mechanism. Standard and fresh late raw acceptance remain open.
