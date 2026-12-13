# Dashboard — Member 04

Grafana dashboards for finalized DEV and Standard cell and region KPI and alerts. Standard import artifact: [dashboard-standard.json](member04/dashboard-standard.json). Use a separate datasource and dashboard UID; preserve DEV. The versioned [dashboard JSON](member04/dashboard.json) is the import artifact.

## Import and validate

Use an authorized Grafana lab instance. Configure a compatible ClickHouse data source using the restricted reader; never use administrator credentials. Import the JSON via Grafana Dashboards > New > Import, select/map the intended data source and inspect the configured queries and time range. Do not overwrite the shared dashboard without approval.

The recorded dashboard has 15 panels and cell/region filters. Select the synthetic dataset's event-time interval (not the current wall-clock time). Compare counts and rates with the API and independent Batch reference. DEV reference: 400 cell windows, 80 region windows, 3 alerts, 10,000 attempts. Standard reference: 20,000 cell windows, 400 region windows, 6 alerts, 1,000,000 attempts, event time 2026-01-01 00:00–01:40 UTC. Standard datasource health and 15/15 panel SQL queries passed in the isolated lab; visual inspection is separate. Region rates must be weighted; do not sum percentages or physical duplicate snapshots.

## Handoff and limits

[API](../api/README.md), [Storage](../storage/README.md), [Batch](../batch/README.md). Dashboard import alone does not establish a healthy data source. Grafana is a laboratory visualization; Standard continuous publishing, production monitoring, external alert delivery and access policy require separate acceptance.
