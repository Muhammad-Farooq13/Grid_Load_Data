"""
Ingestion stage (raw -> bronze).

Responsibilities
-----------------
1. Read raw per-region CSV extracts (as would be dropped by an upstream
   extract job hitting the PJM data feed).
2. Enforce the expected schema on read (fail fast on unexpected columns).
3. Tag every record with its source region and an ingestion timestamp.
4. Write to the bronze layer as partitioned Parquet (partitioned by region
   and year, which is how a real lakehouse ingestion job would land hourly
   grid telemetry to keep files small and prunable).
5. Record an idempotency fingerprint (file hash) per source file in a load
   audit log so re-running ingestion against unchanged files is a no-op
   (this is the incremental-loading / idempotency guarantee referenced in
   the architecture docs).

This module has no dependency on Airflow/Prefect so it can be unit tested
and re-used by either the lightweight orchestrator in
``src/pipeline/orchestrator.py`` or the Airflow DAG in ``dags/``.
"""
from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from src.config.settings import settings
from src.utils.logging_utils import get_logger, log_with_fields

logger = get_logger(__name__, settings.log_level)

EXPECTED_COLUMNS = {"Datetime", "{region}_MW"}
AUDIT_LOG_FILENAME = "_ingestion_audit_log.json"


class SchemaValidationError(Exception):
    """Raised when a raw source file does not match the contracted schema."""


@dataclass
class IngestionResult:
    region: str
    source_file: str
    file_hash: str
    rows_ingested: int
    skipped_unchanged: bool
    bronze_path: str | None


def _file_hash(path: Path) -> str:
    """SHA-256 of file contents — used as the idempotency key for a source file."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _load_audit_log(bronze_dir: Path) -> dict:
    audit_path = bronze_dir / AUDIT_LOG_FILENAME
    if audit_path.exists():
        return json.loads(audit_path.read_text())
    return {}


def _save_audit_log(bronze_dir: Path, audit_log: dict) -> None:
    bronze_dir.mkdir(parents=True, exist_ok=True)
    (bronze_dir / AUDIT_LOG_FILENAME).write_text(json.dumps(audit_log, indent=2, sort_keys=True))


def validate_schema(df: pd.DataFrame, region: str) -> None:
    value_col = f"{region}_MW"
    missing = {"Datetime", value_col} - set(df.columns)
    if missing:
        raise SchemaValidationError(
            f"Source file for region '{region}' is missing required columns: {sorted(missing)}"
        )


def ingest_region(region: str, raw_dir: Path | None = None, bronze_dir: Path | None = None) -> IngestionResult:
    """Ingest a single region's raw CSV extract into the bronze Parquet layer.

    Idempotent: if the source file's content hash matches what was recorded
    on a previous run, ingestion is skipped and the previous result is
    reported, mirroring how a production incremental-load job avoids
    reprocessing unchanged extracts.
    """
    raw_dir = raw_dir or settings.raw_dir
    bronze_dir = bronze_dir or settings.bronze_dir
    source_file = raw_dir / f"{region}_hourly.csv"

    if not source_file.exists():
        raise FileNotFoundError(f"Expected raw extract not found: {source_file}")

    file_hash = _file_hash(source_file)
    audit_log = _load_audit_log(bronze_dir)
    previous = audit_log.get(region)

    if previous and previous.get("file_hash") == file_hash:
        log_with_fields(
            logger, logging.INFO, "Skipping ingestion — source unchanged since last run",
            region=region, file_hash=file_hash,
        )
        return IngestionResult(
            region=region,
            source_file=str(source_file),
            file_hash=file_hash,
            rows_ingested=previous.get("rows_ingested", 0),
            skipped_unchanged=True,
            bronze_path=previous.get("bronze_path"),
        )

    df = pd.read_csv(source_file)
    validate_schema(df, region)

    df["Datetime"] = pd.to_datetime(df["Datetime"], errors="raise")
    df = df.rename(columns={f"{region}_MW": "load_mw"})
    df["region"] = region
    df["year"] = df["Datetime"].dt.year
    df["ingested_at"] = pd.Timestamp.now(tz="UTC")
    df["source_file_hash"] = file_hash

    region_bronze_dir = bronze_dir / f"region={region}"
    region_bronze_dir.mkdir(parents=True, exist_ok=True)

    for year, year_df in df.groupby("year"):
        out_path = region_bronze_dir / f"year={year}" / "part-0000.parquet"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        year_df.drop(columns=["year"]).to_parquet(out_path, index=False)

    audit_log[region] = {
        "file_hash": file_hash,
        "rows_ingested": len(df),
        "bronze_path": str(region_bronze_dir),
        "min_datetime": str(df["Datetime"].min()),
        "max_datetime": str(df["Datetime"].max()),
    }
    _save_audit_log(bronze_dir, audit_log)

    log_with_fields(
        logger, logging.INFO, "Ingested region into bronze layer",
        region=region, rows=len(df), file_hash=file_hash, bronze_path=str(region_bronze_dir),
    )

    return IngestionResult(
        region=region,
        source_file=str(source_file),
        file_hash=file_hash,
        rows_ingested=len(df),
        skipped_unchanged=False,
        bronze_path=str(region_bronze_dir),
    )


def ingest_all(regions: tuple[str, ...] | None = None) -> list[IngestionResult]:
    regions = regions or settings.regions
    return [ingest_region(region) for region in regions]


if __name__ == "__main__":
    results = ingest_all()
    for r in results:
        print(r)
