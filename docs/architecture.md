# Architecture

![Architecture diagram](../architecture/architecture.png)

## Layers

| Layer | Format | Grain | Purpose |
|---|---|---|---|
| **Raw** | CSV (source extracts) | 1 file per region | Immutable landing zone for upstream extracts |
| **Bronze** | Parquet, partitioned by `region`, `year` | 1 row per (region, hour), duplicates possible | Schema-validated, source-tagged, append-only |
| **Silver** | Parquet, partitioned by `region` | exactly 1 row per (region, hour) — full hourly calendar | Deduplicated, gap-reconciled, quality-flagged |
| **Gold** | DuckDB / PostgreSQL star schema | `fact_hourly_load` at (region, hour) | Query-ready dimensional model + anomaly flags |
| **Marts** | SQL views | daily summary, anomaly report | Consumer-facing, decoupled from fact table shape |

## Why this shape

**Bronze/silver/gold** rather than a single "clean the CSV" script: real
telemetry pipelines need an auditable raw copy (bronze) independent of
whatever cleaning logic silver applies today, because cleaning logic
changes and you need to be able to reprocess history without re-fetching
sources. Partitioning bronze/silver by `region` (and bronze additionally by
`year`) keeps files small enough to prune efficiently and mirrors how a
real ingestion job landing continuous hourly telemetry would organize
files to avoid one enormous, ever-growing table.

**Idempotent ingestion via content hashing**: each source file's SHA-256 is
recorded in an audit log; re-running ingestion against an unchanged file
is a no-op. This is the same guarantee a production incremental-load job
needs to be safely re-runnable after a failure without double-counting
data — a requirement made explicit in the DAG's retry policy.

**Explicit data-quality gate between bronze and silver**: completeness,
uniqueness, physical-plausibility, and timestamp-continuity checks run
before transformation. A failing gate halts that region's pipeline run
(see `src/pipeline/orchestrator.py::run_region_pipeline`) rather than
silently passing bad data downstream — deliberately fail-closed, not
fail-open.

**Gap handling is provenance-tracked, not silent**: small gaps (≤3 hours,
configurable) are linearly interpolated and flagged `imputed_interpolated`;
larger gaps are left null and flagged `missing`. Every consumer — the
warehouse, the anomaly detector, the API — can filter or weight on
`data_quality_flag` rather than being unknowingly fed fabricated values.

**Seasonal-baseline anomaly detection, not a global z-score**: hourly grid
load is strongly periodic (see Research below); comparing a 6pm weekday
peak to the series' global mean would flag every evening as anomalous.
Anomaly scores are instead computed within (hour-of-day, day-of-week)
buckets, against a *trailing* robust baseline (median/MAD over prior
occurrences of that bucket, excluding the point being scored) so a
genuine spike can't dilute its own baseline.

**DuckDB as the tested engine, Postgres as the deployment target**: DuckDB
is embedded, so the full pipeline and test suite run reproducibly with no
external services — important for CI and for anyone cloning this repo
without provisioning a database first. `src/warehouse/load_postgres.py`
and `docker-compose.yml`'s `postgres` profile implement the identical
schema (`sql/marts/schema.sql`) for a client-server deployment; see
**Implemented vs. deployment-ready** below.

## Orchestration

`src/pipeline/orchestrator.py` is a small, dependency-free task runner
(task functions + linear-backoff retries + a structured run report) that
*is* what runs in this repo's tests and `make run-pipeline`.
`dags/grid_load_pipeline_dag.py` is a real Airflow DAG that calls the exact
same underlying functions (`ingest_region`, `run_quality_checks`,
`transform_region`, `detect_anomalies`, `load_region_into_warehouse`), so
there is no behavioral drift between what's tested and what would run in
an Airflow deployment — only the scheduling/retry mechanics differ.

## Research background

Two properties of this dataset, confirmed against real analyses of the
same PJM data, directly shaped the design:

1. **Strong hour-of-day / day-of-week seasonality with no long-run trend**
   over the observed window — the tensor-factor-model study on this exact
   PJM dataset (Ferrari & Trotta, "Predicting Energy Demand with Tensor
   Factor Models," 2025, arXiv:2502.06213) notes the series is strongly
   seasonal, with peaks that are regular and aligned across providers but
   variable in magnitude between them. This motivated seasonal-bucket
   anomaly detection over a naive global threshold.
2. **Real-world PJM extracts contain gaps and duplicate timestamps** around
   parsing/DST edge cases — documented in practitioner analyses of this
   dataset (e.g. cleanTS, Bok et al., 2022, arXiv:2110.11815, which
   describes cleaning the same PJM hourly series before use). This
   motivated the explicit dedup + gap-classification step in the silver
   layer rather than assuming the raw extract is already rectangular.

## Implemented vs. deployment-ready vs. requires external credentials

| Component | Status |
|---|---|
| Ingestion, quality gate, transform, anomaly detection, DuckDB warehouse, SQL marts, FastAPI | **Implemented and tested** — run via `make run-pipeline`, covered by `tests/`, executed end-to-end against the real PJM dataset during development |
| Lightweight orchestrator (`src/pipeline/orchestrator.py`) | **Implemented and tested** |
| Docker image, `docker-compose.yml` (`duckdb` profile) | **Implemented**; not built/run inside the sandbox this project was authored in (no Docker daemon there), but the Dockerfile and compose file use only the same tested Python code paths |
| PostgreSQL loader, `docker-compose.yml` (`postgres` profile) | **Deployment-ready** — identical schema/logic to the tested DuckDB path, not exercised here for lack of a reachable Postgres server in the build sandbox |
| Airflow DAG (`dags/`) | **Deployment-ready** — calls the tested task functions directly; Airflow itself was not installed/run here |
| Terraform (`infrastructure/terraform/`) | **Deployment-ready stub** — provisions RDS Postgres, ECR, ECS cluster; requires a real AWS account and has not been applied |
| GitHub Actions CI (`.github/workflows/ci.yml`) | **Implemented** — lint (`ruff`), test (`pytest` + coverage), Docker build, and an advisory dependency audit; syntax-validated, not run on GitHub Actions infrastructure itself |

## Cloud deployment strategy

Primary target: **AWS** (RDS Postgres + ECR + ECS Fargate for the API and a
scheduled batch task — see `infrastructure/terraform/main.tf`). The
architecture is cloud-neutral in practice: swap RDS for Azure Database for
PostgreSQL or Cloud SQL, and ECS Fargate for Azure Container Apps or
Cloud Run, without touching `src/`. Object storage for the bronze/silver
Parquet layers (S3 / Blob Storage / GCS) is a drop-in replacement for the
local filesystem paths in `src/config/settings.py` — `pandas`/`pyarrow`
read/write `s3://` and `az://` URIs directly, so this would be a
configuration change, not a code change.

## Scalability notes

At ~250K rows across 2 regions, this pipeline runs end-to-end in under
two minutes on a single container. At 10–100x the volume (more regions,
sub-hourly granularity, or a longer history):
- Bronze/silver Parquet partitioning already supports predicate pushdown
  and parallel reads; adding more regions is embarrassingly parallel at
  the orchestrator level (each region's DAG run is independent).
- The DuckDB warehouse would need to move to the Postgres (or a true
  MPP/lakehouse: Redshift, BigQuery, Snowflake) path already implemented
  for concurrent multi-writer access; DuckDB's single-writer model is the
  right tool for this project's scale, not for that one.
- The anomaly detector's per-bucket rolling computation is O(n) in rows
  and trivially parallelizable across regions; at much higher frequency
  data (sub-hourly) it would move from pandas to Spark/Polars for
  distributed execution — the seasonal-bucket logic itself is unchanged.
