from __future__ import annotations

from src.pipeline import orchestrator


def test_full_pipeline_succeeds_end_to_end(clean_region_csv, monkeypatch):
    layers = clean_region_csv
    warehouse_path = layers["root"] / "warehouse.duckdb"

    # Point every stage at the isolated test directories instead of the
    # real project data/ paths, and register the synthetic region so the
    # orchestrator's default task closures (which read settings) pick it
    # up without needing a full settings rewrite.
    monkeypatch.setattr(orchestrator.settings, "raw_dir", layers["raw"])
    monkeypatch.setattr(orchestrator.settings, "bronze_dir", layers["bronze"])
    monkeypatch.setattr(orchestrator.settings, "silver_dir", layers["silver"])
    monkeypatch.setattr(orchestrator.settings, "duckdb_path", warehouse_path)

    from src.warehouse import load_warehouse as lw
    lw.REGION_METADATA["TST"] = {"region_name": "Test Region", "interconnection": "Test Interconnect"}

    report = orchestrator.run_region_pipeline("TST")

    assert report.success, [
        (t.task_name, t.status, t.error) for t in report.task_runs
    ]
    assert [t.task_name for t in report.task_runs] == [
        "ingest", "quality_check", "transform", "detect_anomalies", "load_warehouse",
    ]

    import duckdb
    con = duckdb.connect(str(warehouse_path))
    row_count = con.execute("SELECT COUNT(*) FROM fact_hourly_load WHERE region_key = 'TST'").fetchone()[0]
    assert row_count > 0
    con.close()


def test_pipeline_halts_on_quality_gate_failure(tmp_layers, monkeypatch):
    """A region whose raw extract fails the quality gate should stop before
    ever reaching the warehouse load task, and must not raise — the
    orchestrator records the failure in the run report instead."""
    import pandas as pd

    hours = pd.date_range("2023-01-01", periods=100, freq="h")
    df = pd.DataFrame({"Datetime": hours, "BAD_MW": [15000.0] * 100})
    df.loc[:60, "BAD_MW"] = None  # 60% null -> fails completeness gate
    df.to_csv(tmp_layers["raw"] / "BAD_hourly.csv", index=False)

    monkeypatch.setattr(orchestrator.settings, "raw_dir", tmp_layers["raw"])
    monkeypatch.setattr(orchestrator.settings, "bronze_dir", tmp_layers["bronze"])
    monkeypatch.setattr(orchestrator.settings, "silver_dir", tmp_layers["silver"])

    report = orchestrator.run_region_pipeline("BAD")

    assert not report.success
    completed_tasks = [t.task_name for t in report.task_runs]
    assert "quality_check" in completed_tasks
    assert "load_warehouse" not in completed_tasks
    failed = [t for t in report.task_runs if t.status == "failed"]
    assert failed[0].task_name == "quality_check"
