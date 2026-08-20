# Troubleshooting

**`FileNotFoundError: Expected raw extract not found`**
Run `make download-data` (or `bash scripts/download_data.sh`) first — raw
CSVs are fetched, not committed to the repo (see `.gitignore`).

**`Data quality gate failed: [...]` and the pipeline halts for a region**
This is expected, intentional behavior, not a bug — the pipeline is
fail-closed. Check `data/bronze/_ingestion_audit_log.json` and the
structured JSON logs for which check failed and why (null fraction,
duplicate fraction, out-of-range values, or a timestamp gap larger than
`MAX_GAP_HOURS_FOR_INTERPOLATION`). Fix the source data or, if the
threshold is genuinely too strict for your use case, adjust the relevant
`MAX_*` / `ANOMALY_*` variable in `.env`.

**`psycopg is required for the Postgres warehouse target`**
Install the optional Postgres extra: `pip install 'psycopg[binary]'`
(already in `requirements.txt`). This only matters if
`WAREHOUSE_ENGINE=postgres`; the default `duckdb` engine has no external
dependency.

**`POSTGRES_PASSWORD is not set`**
By design — no database password is hard-coded anywhere in this
repository. Copy `.env.example` to `.env` and set a real password, or
export `POSTGRES_PASSWORD` in your shell/CI secrets before running against
Postgres.

**`Cannot execute statement of type "CREATE" ... read-only mode`**
If you open the DuckDB file yourself for inspection, don't pass
`read_only=True` if you also need the marts' `CREATE OR REPLACE VIEW`
statements to run in that session — `src/api/main.py` intentionally opens
a writable connection for this reason.

**Docker build fails on `libpq-dev` / pyarrow compilation**
Make sure you're building on the provided `python:3.12-slim` base (see
`Dockerfile`) — it installs the required system packages
(`build-essential`, `libpq-dev`) before `pip install`.

**Tests pass locally but I changed the anomaly window/threshold and now
`test_anomaly_detection.py` fails**
The false-positive-rate test asserts `< 5%` anomalies on a synthetic
clean seasonal series with a fixed random seed — if you lower
`ANOMALY_ROBUST_Z_THRESHOLD` or shrink `ANOMALY_ROLLING_WINDOW_DAYS`, the
baseline MAD estimate gets noisier and the nominal false-positive rate
rises accordingly. This is expected statistical behavior; re-tune the
test's threshold deliberately if you've intentionally changed the
detector's sensitivity, don't just widen it to make CI pass.
