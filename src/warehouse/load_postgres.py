"""
PostgreSQL warehouse loader — deployment-ready counterpart to
`load_warehouse.py` (DuckDB).

STATUS: deployment-ready, not exercised by the automated test suite in
this repository, because the sandbox this project was built and tested in
has no outbound network access to a Postgres server. The schema is
identical to the DuckDB implementation (see sql/marts/schema.sql, which
this module executes verbatim) and it is exercised by the integration
profile in docker-compose.yml, which starts a real Postgres 16 container.

Usage:
    WAREHOUSE_ENGINE=postgres POSTGRES_PASSWORD=... python -m src.warehouse.load_postgres

Requires: psycopg[binary] (declared in requirements.txt).
"""
from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

from src.config.settings import settings
from src.utils.logging_utils import get_logger, log_with_fields

logger = get_logger(__name__, settings.log_level)

SCHEMA_SQL_PATH = Path(__file__).resolve().parents[2] / "sql" / "marts" / "schema.sql"


def get_connection():
    try:
        import psycopg
    except ImportError as exc:  # pragma: no cover - exercised only in deployment
        raise RuntimeError(
            "psycopg is required for the Postgres warehouse target. "
            "Install with `pip install 'psycopg[binary]'` (see requirements.txt)."
        ) from exc

    if not settings.pg_password:
        raise RuntimeError(
            "POSTGRES_PASSWORD is not set. This is expected — no database "
            "password is ever hard-coded in this repository. Set it via "
            "environment variable or a secrets manager before running "
            "against a real Postgres instance."
        )

    return psycopg.connect(
        host=settings.pg_host,
        port=settings.pg_port,
        dbname=settings.pg_db,
        user=settings.pg_user,
        password=settings.pg_password,
    )


def create_schema(con) -> None:
    ddl = SCHEMA_SQL_PATH.read_text()
    with con.cursor() as cur:
        cur.execute(ddl)
    con.commit()


def load_region_into_warehouse(region: str, df: pd.DataFrame, con=None) -> int:
    """Upsert a region's fact rows into Postgres using an INSERT ... ON CONFLICT.

    Mirrors the delete-then-insert idempotency pattern used by the DuckDB
    loader, implemented here as a native upsert since Postgres supports it
    directly.
    """
    own_connection = con is None
    con = con or get_connection()
    create_schema(con)

    stage = df.copy()
    stage["region_key"] = region
    stage["date_key"] = stage["Datetime"].dt.date
    stage["hour_of_day"] = stage["Datetime"].dt.hour

    records = list(
        stage[[
            "region_key", "date_key", "hour_of_day", "Datetime", "load_mw",
            "data_quality_flag", "robust_z_score", "is_anomaly", "source_file_hash",
        ]].itertuples(index=False, name=None)
    )

    with con.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO fact_hourly_load
                (region_key, date_key, hour_of_day, datetime_utc, load_mw,
                 data_quality_flag, robust_z_score, is_anomaly, source_file_hash)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (region_key, datetime_utc) DO UPDATE SET
                load_mw = EXCLUDED.load_mw,
                data_quality_flag = EXCLUDED.data_quality_flag,
                robust_z_score = EXCLUDED.robust_z_score,
                is_anomaly = EXCLUDED.is_anomaly,
                source_file_hash = EXCLUDED.source_file_hash
            """,
            records,
        )
    con.commit()

    log_with_fields(logger, logging.INFO, "Loaded region fact table into Postgres", region=region, rows=len(records))
    if own_connection:
        con.close()
    return len(records)
