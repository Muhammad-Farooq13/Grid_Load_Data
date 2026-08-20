"""
Warehouse load stage (silver -> gold star schema).

Builds a small dimensional model in DuckDB:

    dim_date            one row per calendar date, with weekday/holiday-ish flags
    dim_region          one row per PJM reporting region
    fact_hourly_load     one row per (region, hour) — grain of the source data,
                          with a foreign key to dim_date and the data-quality /
                          anomaly flags carried through from upstream stages

DuckDB is used as the primary, tested warehouse engine in this repository
because it is embedded (zero external services needed to run the full
pipeline and test suite reproducibly in CI), columnar, and fast enough at
this data volume (~250K rows) to make interactive SQL development
practical. `src/warehouse/load_postgres.py` implements the same schema
against PostgreSQL for teams that want a client-server warehouse in
production; both are driven by the same SQL definitions in `sql/`.
"""
from __future__ import annotations

import logging
from pathlib import Path

import duckdb
import pandas as pd

from src.config.settings import settings
from src.utils.logging_utils import get_logger, log_with_fields

logger = get_logger(__name__, settings.log_level)

DDL_STATEMENTS = """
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
    load_mw               DOUBLE,
    data_quality_flag     VARCHAR NOT NULL,
    robust_z_score        DOUBLE,
    is_anomaly            BOOLEAN,
    source_file_hash      VARCHAR,
    PRIMARY KEY (region_key, datetime_utc)
);
"""

REGION_METADATA = {
    "PJME": {"region_name": "PJM East Aggregate", "interconnection": "PJM Interconnection LLC"},
    "AEP": {"region_name": "American Electric Power", "interconnection": "PJM Interconnection LLC"},
}


def get_connection(duckdb_path: Path | None = None) -> duckdb.DuckDBPyConnection:
    duckdb_path = duckdb_path or settings.duckdb_path
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(duckdb_path))


def create_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(DDL_STATEMENTS)


def load_dim_region(con: duckdb.DuckDBPyConnection, regions: tuple[str, ...]) -> None:
    rows = [
        (region, REGION_METADATA[region]["region_name"], REGION_METADATA[region]["interconnection"])
        for region in regions
    ]
    con.executemany(
        "INSERT INTO dim_region VALUES (?, ?, ?) ON CONFLICT (region_key) DO NOTHING",
        rows,
    )


def load_dim_date(con: duckdb.DuckDBPyConnection, dates: pd.DatetimeIndex) -> None:
    unique_dates = pd.to_datetime(pd.Series(dates).dt.date.unique())
    df = pd.DataFrame({"date_key": unique_dates})
    df["year"] = df["date_key"].dt.year
    df["month"] = df["date_key"].dt.month
    df["day"] = df["date_key"].dt.day
    df["day_of_week"] = df["date_key"].dt.dayofweek
    df["day_name"] = df["date_key"].dt.day_name()
    df["is_weekend"] = df["day_of_week"].isin([5, 6])
    df["quarter"] = df["date_key"].dt.quarter
    con.register("dim_date_stage", df)
    con.execute(
        """
        INSERT INTO dim_date
        SELECT * FROM dim_date_stage
        WHERE date_key NOT IN (SELECT date_key FROM dim_date)
        """
    )
    con.unregister("dim_date_stage")


def load_fact_hourly_load(con: duckdb.DuckDBPyConnection, df: pd.DataFrame, region: str) -> int:
    stage = df.copy()
    stage["region_key"] = region
    stage["date_key"] = stage["Datetime"].dt.date
    stage["hour_of_day"] = stage["Datetime"].dt.hour
    stage = stage.rename(columns={"Datetime": "datetime_utc"})
    stage = stage[[
        "region_key", "date_key", "hour_of_day", "datetime_utc", "load_mw",
        "data_quality_flag", "robust_z_score", "is_anomaly", "source_file_hash",
    ]]
    con.register("fact_stage", stage)
    con.execute(
        """
        DELETE FROM fact_hourly_load
        WHERE region_key = ? AND datetime_utc IN (SELECT datetime_utc FROM fact_stage)
        """,
        [region],
    )
    con.execute("INSERT INTO fact_hourly_load SELECT * FROM fact_stage")
    con.unregister("fact_stage")
    return len(stage)


def load_region_into_warehouse(region: str, df: pd.DataFrame, con: duckdb.DuckDBPyConnection | None = None) -> int:
    own_connection = con is None
    con = con or get_connection()
    create_schema(con)
    load_dim_region(con, (region,))
    load_dim_date(con, pd.DatetimeIndex(df["Datetime"]))
    rows = load_fact_hourly_load(con, df, region)
    log_with_fields(logger, logging.INFO, "Loaded region fact table", region=region, rows=rows)
    if own_connection:
        con.close()
    return rows
