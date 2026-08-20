# Data Dictionary

## Source: raw extracts (`data/raw/{REGION}_hourly.csv`)

| Column | Type | Description |
|---|---|---|
| `Datetime` | string (parsed to timestamp) | Hour-ending timestamp of the reading, naive (no timezone in source) |
| `{REGION}_MW` | float | Hourly load in megawatts for that region (e.g. `PJME_MW`, `AEP_MW`) |

Source: PJM Interconnection LLC hourly load data, as published and widely
mirrored (e.g. Kaggle: `robikscube/hourly-energy-consumption`). This
project ingests the **PJME** (PJM East aggregate) and **AEP** (American
Electric Power) regions.

## Bronze: `data/bronze/region={REGION}/year={YYYY}/part-0000.parquet`

| Column | Type | Description |
|---|---|---|
| `Datetime` | timestamp | Parsed source timestamp |
| `load_mw` | float | Renamed from `{REGION}_MW` |
| `region` | string | Region key |
| `ingested_at` | timestamp (UTC) | When this row was ingested |
| `source_file_hash` | string | SHA-256 of the source CSV at ingestion time (idempotency key) |

Grain: 1+ rows per (region, hour) — duplicates from source are preserved
here, resolved at the silver layer.

## Silver: `data/silver/region={REGION}/part-0000.parquet`

| Column | Type | Description |
|---|---|---|
| `Datetime` | timestamp | Hour, reindexed onto a complete hourly calendar |
| `load_mw` | float, nullable | Measured or interpolated value; null if unrecoverable gap |
| `region` | string | Region key |
| `data_quality_flag` | string | One of `measured`, `imputed_interpolated`, `missing` |
| `source_file_hash` | string | Carried from bronze (forward/back-filled across the reindex) |

Grain: exactly 1 row per (region, hour).

## Gold: warehouse star schema

### `dim_region`
| Column | Type | Description |
|---|---|---|
| `region_key` | string, PK | e.g. `PJME`, `AEP` |
| `region_name` | string | Human-readable name |
| `interconnection` | string | Parent grid operator |

### `dim_date`
| Column | Type | Description |
|---|---|---|
| `date_key` | date, PK | Calendar date |
| `year`, `month`, `day`, `quarter` | int | Calendar attributes |
| `day_of_week` | int | 0=Monday .. 6=Sunday |
| `day_name` | string | e.g. "Monday" |
| `is_weekend` | boolean | Saturday/Sunday flag |

### `fact_hourly_load`
Grain: 1 row per (region, hour).

| Column | Type | Description |
|---|---|---|
| `region_key` | string, FK → dim_region | |
| `date_key` | date, FK → dim_date | |
| `hour_of_day` | int | 0–23 |
| `datetime_utc` | timestamp, PK (with region_key) | |
| `load_mw` | float, nullable | |
| `data_quality_flag` | string | `measured` / `imputed_interpolated` / `missing` |
| `robust_z_score` | float | Seasonal-baseline robust z-score (see architecture.md) |
| `is_anomaly` | boolean | `|robust_z_score| > ANOMALY_ROBUST_Z_THRESHOLD` (default 3.5) |
| `source_file_hash` | string | Lineage back to the exact source extract |

## Marts

### `stg_hourly_load` (view)
Joins `fact_hourly_load` to its dimensions; adds `is_measured` /
`is_imputed` booleans derived from `data_quality_flag`. Query this, not
the raw fact table, from BI tools or notebooks.

### `mart_daily_region_load` (view)
One row per (region, date): `hours_reported`, `hours_measured`,
`hours_imputed`, `avg_load_mw`, `min_load_mw`, `max_load_mw`,
`total_mwh`, `anomaly_hours`.

### `mart_anomaly_report` (view)
One row per anomalous hour, ordered by `anomaly_severity` (=
`abs(robust_z_score)`) descending — feeds an operations/alerting
dashboard.
