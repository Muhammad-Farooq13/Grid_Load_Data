"""
Thin read-only API over the warehouse marts.

Exists so the pipeline's output is consumable by something other than a
notebook — a dashboard, another service, or a quick curl during a demo.
Deliberately minimal: three endpoints, no write paths, no ORM overhead for
a dataset this size.

Run locally:
    uvicorn src.api.main:app --reload

Requires the pipeline to have been run at least once (see Makefile:
`make run-pipeline`) so data/warehouse/grid_load.duckdb exists.
"""
from __future__ import annotations

from pathlib import Path

import duckdb
from fastapi import FastAPI, HTTPException, Query

from src.config.settings import settings

app = FastAPI(
    title="Grid Load Data Platform API",
    description="Read-only access to hourly load, daily summaries, and anomaly reports.",
    version="1.0.0",
)

_MART_SQL_DIR = Path(__file__).resolve().parents[2] / "sql"


def _connection() -> duckdb.DuckDBPyConnection:
    if not settings.duckdb_path.exists():
        raise HTTPException(
            status_code=503,
            detail=f"Warehouse not found at {settings.duckdb_path}. Run the pipeline first: make run-pipeline",
        )
    con = duckdb.connect(str(settings.duckdb_path))
    con.execute((_MART_SQL_DIR / "staging" / "stg_hourly_load.sql").read_text())
    con.execute((_MART_SQL_DIR / "marts" / "mart_daily_region_load.sql").read_text())
    con.execute((_MART_SQL_DIR / "marts" / "mart_anomaly_report.sql").read_text())
    return con


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "warehouse_exists": settings.duckdb_path.exists()}


@app.get("/regions")
def list_regions() -> list[dict]:
    con = _connection()
    rows = con.execute("SELECT region_key, region_name, interconnection FROM dim_region").fetchall()
    con.close()
    return [{"region_key": r[0], "region_name": r[1], "interconnection": r[2]} for r in rows]


@app.get("/daily-load/{region_key}")
def daily_load(region_key: str, limit: int = Query(30, le=366)) -> list[dict]:
    con = _connection()
    rows = con.execute(
        """
        SELECT date_key, avg_load_mw, min_load_mw, max_load_mw, hours_imputed, anomaly_hours
        FROM mart_daily_region_load
        WHERE region_key = ?
        ORDER BY date_key DESC
        LIMIT ?
        """,
        [region_key.upper(), limit],
    ).fetchall()
    con.close()
    if not rows:
        raise HTTPException(status_code=404, detail=f"No data for region '{region_key}'")
    return [
        {
            "date": str(r[0]), "avg_load_mw": r[1], "min_load_mw": r[2],
            "max_load_mw": r[3], "hours_imputed": r[4], "anomaly_hours": r[5],
        }
        for r in rows
    ]


@app.get("/anomalies/{region_key}")
def anomalies(region_key: str, limit: int = Query(50, le=500)) -> list[dict]:
    con = _connection()
    rows = con.execute(
        """
        SELECT datetime_utc, load_mw, robust_z_score, anomaly_severity
        FROM mart_anomaly_report
        WHERE region_key = ?
        ORDER BY anomaly_severity DESC
        LIMIT ?
        """,
        [region_key.upper(), limit],
    ).fetchall()
    con.close()
    return [
        {"datetime_utc": str(r[0]), "load_mw": r[1], "robust_z_score": r[2], "severity": r[3]}
        for r in rows
    ]
