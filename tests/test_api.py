from __future__ import annotations

import duckdb
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from src.api import main as api_main
from src.warehouse.load_warehouse import load_region_into_warehouse


@pytest.fixture()
def api_client(tmp_path, monkeypatch):
    db_path = tmp_path / "api_test.duckdb"
    monkeypatch.setattr(api_main.settings, "duckdb_path", db_path)

    con = duckdb.connect(str(db_path))
    hours = pd.date_range("2023-01-01", periods=48, freq="h")
    df = pd.DataFrame({
        "Datetime": hours, "load_mw": [15000.0] * 48,
        "data_quality_flag": ["measured"] * 48, "robust_z_score": [0.1] * 48,
        "is_anomaly": [False] * 47 + [True], "source_file_hash": ["x"] * 48,
    })
    load_region_into_warehouse("PJME", df, con=con)
    con.close()

    return TestClient(api_main.app)


def test_health_check(api_client):
    resp = api_client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["warehouse_exists"] is True


def test_list_regions(api_client):
    resp = api_client.get("/regions")
    assert resp.status_code == 200
    assert any(r["region_key"] == "PJME" for r in resp.json())


def test_daily_load_returns_data_for_known_region(api_client):
    resp = api_client.get("/daily-load/PJME?limit=5")
    assert resp.status_code == 200
    assert len(resp.json()) > 0


def test_daily_load_404_for_unknown_region(api_client):
    resp = api_client.get("/daily-load/UNKNOWN")
    assert resp.status_code == 404


def test_anomalies_endpoint_returns_flagged_hour(api_client):
    resp = api_client.get("/anomalies/PJME")
    assert resp.status_code == 200
    assert len(resp.json()) == 1
