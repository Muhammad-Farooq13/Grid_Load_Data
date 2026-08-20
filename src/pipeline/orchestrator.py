"""
Lightweight DAG-style orchestrator for local runs, CI, and containers that
don't have Airflow available.

This intentionally mirrors an Airflow task-dependency graph (task
functions, upstream/downstream ordering, per-task retries with backoff,
and a run report you could hand to a monitoring system) so the same
mental model — and the same underlying task functions — carries directly
over to the production DAG in dags/grid_load_pipeline_dag.py. Airflow
itself is not a dependency of this repository's tested path; this module
*is* what actually runs in CI and in `make run-pipeline`.

Pipeline stages, per region:
    ingest -> quality_check -> transform -> detect_anomalies -> load_warehouse

A stage failure stops that region's pipeline (fail-fast) but does not
prevent other regions from completing, since each region's DAG run is
independent — the same partial-failure isolation Airflow gives you with
per-task-instance state.
"""
from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field

from src.analytics.anomaly_detection import detect_anomalies
from src.config.settings import settings
from src.ingestion.ingest import ingest_region
from src.transformation.transform import transform_region
from src.utils.logging_utils import get_logger, log_with_fields
from src.validation.quality_checks import run_quality_checks
from src.warehouse.load_warehouse import load_region_into_warehouse

logger = get_logger(__name__, settings.log_level)


class TaskFailure(Exception):
    def __init__(self, task_name: str, region: str, original: Exception):
        self.task_name = task_name
        self.region = region
        self.original = original
        super().__init__(f"Task '{task_name}' failed for region '{region}': {original}")


@dataclass
class TaskRun:
    task_name: str
    status: str  # "success" | "failed"
    duration_seconds: float
    attempts: int
    error: str | None = None


@dataclass
class RegionRunReport:
    region: str
    task_runs: list[TaskRun] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return all(t.status == "success" for t in self.task_runs)


def _run_with_retries(task_name: str, region: str, fn: Callable, max_retries: int = 2, backoff_seconds: float = 1.0) -> TaskRun:
    attempt = 0
    start = time.monotonic()
    last_error: Exception | None = None
    while attempt <= max_retries:
        attempt += 1
        try:
            fn()
            return TaskRun(task_name, "success", time.monotonic() - start, attempt)
        except Exception as exc:  # noqa: BLE001 - deliberately broad: this is a generic task runner
            last_error = exc
            log_with_fields(
                logger, logging.WARNING, "Task attempt failed",
                task=task_name, region=region, attempt=attempt, max_retries=max_retries, error=str(exc),
            )
            if attempt <= max_retries:
                time.sleep(backoff_seconds * attempt)  # linear backoff
    return TaskRun(task_name, "failed", time.monotonic() - start, attempt, error=str(last_error))


def run_region_pipeline(region: str) -> RegionRunReport:
    report = RegionRunReport(region=region)
    state: dict = {}

    def _ingest():
        state["ingestion_result"] = ingest_region(region)

    def _quality_check():
        from src.transformation.transform import _read_bronze_region  # local import to avoid cycle at module load
        state["quality_report"] = run_quality_checks(_read_bronze_region(region), region)
        if not state["quality_report"].passed:
            raise RuntimeError(
                f"Data quality gate failed: {[c.check_name for c in state['quality_report'].checks if not c.passed]}"
            )

    def _transform():
        state["silver_df"] = transform_region(region)

    def _detect_anomalies():
        measured = state["silver_df"][state["silver_df"]["data_quality_flag"] != "missing"]
        state["anomaly_df"] = detect_anomalies(measured, region)

    def _load_warehouse():
        load_region_into_warehouse(region, state["anomaly_df"])

    tasks: list[tuple[str, Callable]] = [
        ("ingest", _ingest),
        ("quality_check", _quality_check),
        ("transform", _transform),
        ("detect_anomalies", _detect_anomalies),
        ("load_warehouse", _load_warehouse),
    ]

    for task_name, fn in tasks:
        task_run = _run_with_retries(task_name, region, fn)
        report.task_runs.append(task_run)
        if task_run.status == "failed":
            log_with_fields(
                logger, logging.ERROR, "Pipeline halted for region after task failure",
                region=region, failed_task=task_name, error=task_run.error,
            )
            break

    return report


def run_pipeline(regions: tuple[str, ...] | None = None) -> list[RegionRunReport]:
    regions = regions or settings.regions
    reports = [run_region_pipeline(region) for region in regions]
    log_with_fields(
        logger, logging.INFO, "Pipeline run complete",
        regions=list(regions), all_succeeded=all(r.success for r in reports),
    )
    return reports


if __name__ == "__main__":
    run_reports = run_pipeline()
    for r in run_reports:
        print(r.region, "SUCCESS" if r.success else "FAILED", [t.task_name for t in r.task_runs])
