# Notebooks

No exploratory notebooks are included in this repository — all analysis
this project needed (schema/quality checks, seasonal structure informing
the anomaly detector's design) was done directly against the pipeline code
and is documented in `docs/architecture.md` rather than left in a
throwaway notebook. Use `src/api/main.py`'s endpoints or query
`data/warehouse/grid_load.duckdb` directly for ad-hoc exploration after
running `make run-pipeline`.
