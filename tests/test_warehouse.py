from __future__ import annotations

import pandas as pd

from src.warehouse.load_warehouse import get_connection, load_region_into_warehouse


def _fact_ready_df():
    hours = pd.date_range("2023-01-01", periods=72, freq="h")
    return pd.DataFrame({
        "Datetime": hours,
        "load_mw": [15000.0] * len(hours),
        "data_quality_flag": ["measured"] * len(hours),
        "robust_z_score": [0.1] * len(hours),
        "is_anomaly": [False] * len(hours),
        "source_file_hash": ["abc123"] * len(hours),
    })


def test_load_region_into_warehouse_creates_star_schema(tmp_path):
    db_path = tmp_path / "test.duckdb"
    con = get_connection(db_path)
    rows = load_region_into_warehouse("PJME", _fact_ready_df(), con=con)

    assert rows == 72
    tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
    assert {"dim_region", "dim_date", "fact_hourly_load"}.issubset(tables)

    region_count = con.execute("SELECT COUNT(*) FROM dim_region").fetchone()[0]
    assert region_count == 1

    date_count = con.execute("SELECT COUNT(*) FROM dim_date").fetchone()[0]
    assert date_count == 3  # 72 hours starting 2023-01-01 00:00 spans exactly 3 calendar dates
    con.close()


def test_load_region_into_warehouse_is_idempotent_on_reload(tmp_path):
    db_path = tmp_path / "test.duckdb"
    con = get_connection(db_path)
    load_region_into_warehouse("PJME", _fact_ready_df(), con=con)
    load_region_into_warehouse("PJME", _fact_ready_df(), con=con)  # reload same data

    fact_count = con.execute("SELECT COUNT(*) FROM fact_hourly_load").fetchone()[0]
    assert fact_count == 72  # no duplication on reload
    con.close()
