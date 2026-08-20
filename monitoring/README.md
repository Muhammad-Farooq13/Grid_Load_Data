# Monitoring

## What's implemented

Every pipeline stage emits structured, single-line JSON logs via
`src/utils/logging_utils.py` (region, row counts, duplicate/imputed/anomaly
counts, task durations, pass/fail status of each data-quality check). This
is the tested, running observability layer — pipe stdout from
`make run-pipeline` or the Docker container to any log aggregator
(CloudWatch Logs, Loki, ELK) without a custom parser; the JSON structure
already is the schema.

The data-quality gate (`src/validation/quality_checks.py`) doubles as a
monitoring signal: `QualityReport.to_dict()` is a structured,
alertable artifact per pipeline run, not just a pass/fail boolean.

## Deployment-ready: metrics + dashboards

For a production deployment, the natural extension (not built here, since
it requires a running Prometheus/Grafana stack this environment doesn't
have) is:

1. A small `prometheus_client` exporter wrapping the same log events —
   counters for `rows_ingested`, `anomalies_flagged`,
   `quality_check_failures`; a histogram for `task_duration_seconds`.
2. `docker-compose.yml` extended with `prometheus` and `grafana` services
   scraping that exporter.
3. `monitoring/dashboard.json` (stub below) importable directly into
   Grafana once that exporter exists — panels for daily anomaly rate per
   region, task duration trend, and data-quality pass rate.

See `docs/architecture.md`'s implemented-vs-deployment-ready table for the
same distinction applied to the rest of the stack.
