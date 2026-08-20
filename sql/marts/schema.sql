-- Star schema for the Grid Load Data Platform.
-- Portable ANSI SQL, valid on both PostgreSQL and DuckDB.
-- Grain of fact_hourly_load: one row per (region, hour).

CREATE TABLE IF NOT EXISTS dim_region (
    region_key      VARCHAR PRIMARY KEY,
    region_name     VARCHAR NOT NULL,
    interconnection VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key        DATE PRIMARY KEY,
    year            INTEGER NOT NULL,
    month           INTEGER NOT NULL,
    day             INTEGER NOT NULL,
    day_of_week     INTEGER NOT NULL,
    day_name        VARCHAR NOT NULL,
    is_weekend      BOOLEAN NOT NULL,
    quarter         INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_hourly_load (
    region_key          VARCHAR NOT NULL REFERENCES dim_region(region_key),
    date_key             DATE NOT NULL REFERENCES dim_date(date_key),
    hour_of_day          INTEGER NOT NULL,
    datetime_utc          TIMESTAMP NOT NULL,
    load_mw               DOUBLE PRECISION,
    data_quality_flag     VARCHAR NOT NULL,
    robust_z_score        DOUBLE PRECISION,
    is_anomaly            BOOLEAN,
    source_file_hash      VARCHAR,
    PRIMARY KEY (region_key, datetime_utc)
);

CREATE INDEX IF NOT EXISTS idx_fact_hourly_load_date ON fact_hourly_load (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_hourly_load_anomaly ON fact_hourly_load (is_anomaly) WHERE is_anomaly = TRUE;
