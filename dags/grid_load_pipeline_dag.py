"""
Production Airflow DAG for the Grid Load Data Platform.

STATUS: deployment-ready, not executed by this repository's test suite —
Airflow is not installed in the environment this project was built and
tested in. Every task body below is a thin wrapper that calls the exact
same functions exercised by `src/pipeline/orchestrator.py` and covered by
`tests/`, so there is no behavioral drift between "what CI tested" and
"what this DAG runs" — only the scheduling/retry mechanics differ (Airflow's
own retry/back-off replaces the orchestrator's `_run_with_retries`).

Deploy by placing this file (and the `src/` package it imports) on an
Airflow instance's DAGS_FOLDER / synced volume, per
docs/architecture.md#orchestration.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from src.analytics.anomaly_detection import detect_anomalies
from src.config.settings import settings
from src.ingestion.ingest import ingest_region
from src.transformation.transform import _read_bronze_region, transform_region
from src.validation.quality_checks import run_quality_checks
from src.warehouse.load_warehouse import load_region_into_warehouse

default_args = {
    "owner": "muhammad-farooq",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "email_on_failure": False,  # wire up to an Airflow email/Slack connection in production
}


def _ingest_task(region: str, **_):
    return ingest_region(region)


def _quality_check_task(region: str, **_):
    df = _read_bronze_region(region)
    report = run_quality_checks(df, region)
    if not report.passed:
        failed = [c.check_name for c in report.checks if not c.passed]
        raise RuntimeError(f"Data quality gate failed for {region}: {failed}")
    return report.to_dict()


def _transform_task(region: str, **_):
    return transform_region(region)


def _detect_anomalies_task(region: str, ti, **_):
    df = transform_region(region)  # re-read; Airflow XCom is not used for full DataFrames by design
    measured = df[df["data_quality_flag"] != "missing"]
    result = detect_anomalies(measured, region)
    result.to_parquet(settings.silver_dir / f"region={region}" / "with_anomalies.parquet", index=False)


def _load_warehouse_task(region: str, **_):
    import pandas as pd
    path = settings.silver_dir / f"region={region}" / "with_anomalies.parquet"
    df = pd.read_parquet(path)
    load_region_into_warehouse(region, df)


with DAG(
    dag_id="grid_load_pipeline",
    description="Ingest, validate, transform, detect anomalies in, and warehouse PJM regional hourly grid load.",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["data-engineering", "energy", "grid-load"],
) as dag:
    for region in settings.regions:
        ingest = PythonOperator(
            task_id=f"ingest_{region}",
            python_callable=_ingest_task,
            op_kwargs={"region": region},
        )
        quality_check = PythonOperator(
            task_id=f"quality_check_{region}",
            python_callable=_quality_check_task,
            op_kwargs={"region": region},
        )
        transform = PythonOperator(
            task_id=f"transform_{region}",
            python_callable=_transform_task,
            op_kwargs={"region": region},
        )
        detect_anomalies_op = PythonOperator(
            task_id=f"detect_anomalies_{region}",
            python_callable=_detect_anomalies_task,
            op_kwargs={"region": region},
        )
        load_warehouse = PythonOperator(
            task_id=f"load_warehouse_{region}",
            python_callable=_load_warehouse_task,
            op_kwargs={"region": region},
        )

        ingest >> quality_check >> transform >> detect_anomalies_op >> load_warehouse
