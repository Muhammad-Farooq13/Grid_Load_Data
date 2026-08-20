# Grid Load Data Platform

A data engineering pipeline that ingests, validates, cleans, and warehouses
multi-region hourly electricity demand data from the PJM Interconnection,
detects statistically anomalous load hours using a seasonal robust
baseline, and serves the results through SQL marts and a read-only API.

![Architecture diagram](architecture/architecture.png)

## Business problem

Regional grid operators and downstream analytics teams need a trustworthy,
queryable view of historical hourly demand — as a data-quality-checked
foundation for load forecasting, and as an operational signal for hours
where demand deviated sharply from what that hour/weekday normally looks
like (a proxy for sensor faults, extreme weather events, or genuine grid
stress worth investigating). Raw PJM extracts are not analysis-ready as-is:
they contain duplicate hours (daylight-saving transitions), gaps, and
occasional physically implausible readings — this project builds the
pipeline that turns them into something a forecasting model or ops
dashboard can actually rely on, and is explicit about which values were
measured versus imputed.

## What's actually in this repo

- **Real data, not synthetic**: PJM Interconnection hourly load extracts
  for two regions (PJME — PJM East aggregate — and AEP — American Electric
  Power), spanning 2002–2018 and 2004–2018 respectively. `make download-data`
  fetches them.
- **A working, tested pipeline**, run end-to-end against the full dataset
  during development: **266,688 fact rows** loaded across both regions,
  **25 automated tests passing** (unit + integration), full run completing
  in under 15 seconds.
- **A real bug-fix trail**, kept visible in `docs/architecture.md` and the
  git history this repo is meant to be pushed to, rather than a
  first-try-perfect pipeline: a date-dimension dedup bug, a statistical
  flaw where the anomaly detector's baseline leaked the point being scored
  into its own statistics, and several test-arithmetic corrections were
  all found and fixed by actually running the code against real data.

## Tech stack — and why

| Tool | Role | Why this, not an alternative |
|---|---|---|
| **Python + pandas/pyarrow** | Ingestion, transformation, anomaly detection | Dataset fits comfortably in memory (~266K rows); Spark would add operational overhead with no benefit at this scale — see Scalability in `docs/architecture.md` for where that changes |
| **DuckDB** | Tested warehouse engine | Embedded, zero external services, columnar and fast enough for interactive SQL at this volume — lets the full pipeline + test suite run reproducibly in CI with no database container |
| **PostgreSQL** | Deployment-ready warehouse target | Client-server access for concurrent consumers (API + BI tools) in a real deployment; same schema as DuckDB via `sql/marts/schema.sql` |
| **FastAPI** | Read-only marts API | Thin, typed, async-capable; no ORM overhead needed for 3 read endpoints over a warehouse that's already query-optimized |
| **Docker / docker-compose** | Packaging & local multi-service orchestration | Reproducible runtime across dev/CI/deployment; `duckdb` and `postgres` compose profiles map directly to the two supported warehouse targets |
| **Airflow (DAG provided)** | Production scheduling | Industry-standard orchestrator; the DAG calls the same functions the lightweight tested orchestrator calls, so there's no logic drift between "tested" and "scheduled" |
| **GitHub Actions** | CI | Lint (ruff) → test (pytest + coverage) → Docker build → advisory dependency audit |
| **Terraform (stub)** | Cloud IaC | RDS Postgres + ECR + ECS Fargate on AWS; documented as deployment-ready, not applied (no AWS account in the build environment) |

## Engineering depth demonstrated

ETL/ELT · idempotent incremental loading (SHA-256 content hashing) ·
data validation gates (completeness, uniqueness, validity, continuity) ·
explicit measured-vs-imputed provenance tracking · dimensional modeling
(star schema: fact + conformed dimensions) · statistically-grounded
anomaly detection (seasonal robust z-score via MAD) · retry/backoff task
orchestration · structured JSON logging · containerization · CI/CD ·
infrastructure as code · a documented, tested REST API over the warehouse.

## Quickstart

```bash
git clone <this-repo>
cd grid-load-data-platform
make install
make download-data      # fetches the real PJM CSVs — see scripts/download_data.sh
make run-pipeline        # ingest -> validate -> transform -> detect anomalies -> warehouse
make run-api              # serves http://localhost:8000 (try /regions, /daily-load/PJME, /anomalies/AEP)
make test                  # 25 tests, unit + integration
```

Or with Docker (DuckDB path, no external services required):
```bash
make docker-up-duckdb
```

For the PostgreSQL deployment path:
```bash
cp .env.example .env   # set a real POSTGRES_PASSWORD
make docker-up-postgres
```

## Project structure

```
├── src/
│   ├── ingestion/        # raw -> bronze, schema validation, idempotent loading
│   ├── validation/        # data quality gate
│   ├── transformation/     # bronze -> silver: dedup, gap handling
│   ├── analytics/            # seasonal robust-z anomaly detection
│   ├── warehouse/             # DuckDB (tested) + Postgres (deployment) loaders
│   ├── pipeline/               # lightweight tested orchestrator
│   ├── api/                     # FastAPI marts API
│   ├── config/                   # environment-driven settings
│   └── utils/                     # structured logging
├── dags/                    # production Airflow DAG (deployment-ready)
├── sql/staging/, sql/marts/  # portable SQL: staging view + 2 marts
├── tests/                      # 25 pytest tests, unit + integration
├── infrastructure/terraform/    # AWS IaC stub (deployment-ready)
├── docs/                          # architecture, data dictionary, troubleshooting
├── architecture/                   # diagram + generator script
├── .github/workflows/ci.yml         # lint -> test -> docker build -> audit
├── Dockerfile, docker-compose.yml
└── Makefile
```

## Documentation

- [`docs/architecture.md`](docs/architecture.md) — full design rationale, research background, implemented-vs-deployment-ready breakdown, scalability notes
- [`docs/data_dictionary.md`](docs/data_dictionary.md) — every column, every layer
- [`docs/troubleshooting.md`](docs/troubleshooting.md)

## Research references

- Ferrari, F. & Trotta, D. (2025). *Predicting Energy Demand with Tensor Factor Models.* arXiv:2502.06213 — analysis of seasonal structure in this same PJM hourly dataset, motivating this project's seasonal-bucket anomaly baseline over a naive global threshold.
- Bok, K. et al. (2022). *cleanTS: Automated Data Cleaning for Time Series.* arXiv:2110.11815 — documents real-world data quality issues (gaps, duplicate timestamps) in PJM-style hourly series, motivating the explicit dedup/gap-classification step in this project's silver layer.
- Iglewicz, B. & Hoaglin, D. (1993). *How to Detect and Handle Outliers.* ASQC Basic References in Quality Control, Vol. 16 — source of the Median Absolute Deviation robust z-score method (1.4826 scale factor, 3.5 threshold) used in `src/analytics/anomaly_detection.py`.

## Status: implemented vs. deployment-ready

Every component in this repo either runs and is tested here (ingestion
through the DuckDB-backed API — see `docs/architecture.md` for the
component-by-component breakdown), or is clearly labeled
**deployment-ready** where it requires infrastructure (a real Postgres
server, an AWS account, a running Airflow instance) that this build
environment doesn't have. Nothing here fabricates output from
infrastructure that was never actually run.

## Author

**Muhammad Farooq**
Data Engineer | Data Engineering | Cloud Data | Big Data | Analytics Engineering | AI/ML Data Pipelines

- Portfolio: https://muhammadfarooq.online
- GitHub: https://github.com/Muhammad-Farooq13
- LinkedIn: https://www.linkedin.com/in/muhammadfarooqshafi/
- X: https://x.com/mfarooq1300555

## License

MIT — see [LICENSE](LICENSE).
