"""
Centralized configuration for the Grid Load Data Platform.

All values are overridable via environment variables so the same codebase
runs unchanged across local, CI, and cloud environments. Nothing here is a
secret; real credentials (e.g. cloud warehouse passwords) are only ever
read from the environment and are never hard-coded or committed.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _env_path(var: str, default: Path) -> Path:
    value = os.getenv(var)
    return Path(value) if value else default


@dataclass
class Settings:
    """Mutable by design: tests inject isolated tmp_path directories via
    monkeypatch.setattr(settings, ...) rather than threading explicit path
    arguments through every function call. Production code should still
    treat this as configuration set once at process start, not mutated
    mid-run."""
    # --- Filesystem layers (bronze/silver = local or object-storage paths) ---
    raw_dir: Path = field(default_factory=lambda: _env_path("RAW_DIR", PROJECT_ROOT / "data" / "raw"))
    bronze_dir: Path = field(default_factory=lambda: _env_path("BRONZE_DIR", PROJECT_ROOT / "data" / "bronze"))
    silver_dir: Path = field(default_factory=lambda: _env_path("SILVER_DIR", PROJECT_ROOT / "data" / "silver"))
    warehouse_dir: Path = field(default_factory=lambda: _env_path("WAREHOUSE_DIR", PROJECT_ROOT / "data" / "warehouse"))

    # --- Warehouse engine ---
    # duckdb (default, embedded — used for local dev, CI, and this repo's
    # tested pipeline) or postgres (deployment-ready path, see
    # src/warehouse/load_postgres.py and docker-compose.yml)
    warehouse_engine: str = field(default_factory=lambda: os.getenv("WAREHOUSE_ENGINE", "duckdb"))
    duckdb_path: Path = field(default_factory=lambda: _env_path("DUCKDB_PATH", PROJECT_ROOT / "data" / "warehouse" / "grid_load.duckdb"))

    # --- Postgres connection (only used when WAREHOUSE_ENGINE=postgres) ---
    pg_host: str = field(default_factory=lambda: os.getenv("POSTGRES_HOST", "localhost"))
    pg_port: int = field(default_factory=lambda: int(os.getenv("POSTGRES_PORT", "5432")))
    pg_db: str = field(default_factory=lambda: os.getenv("POSTGRES_DB", "grid_load"))
    pg_user: str = field(default_factory=lambda: os.getenv("POSTGRES_USER", "grid_load_app"))
    pg_password: str = field(default_factory=lambda: os.getenv("POSTGRES_PASSWORD", ""))

    # --- Data quality thresholds ---
    max_null_fraction: float = field(default_factory=lambda: float(os.getenv("MAX_NULL_FRACTION", "0.02")))
    max_duplicate_fraction: float = field(default_factory=lambda: float(os.getenv("MAX_DUPLICATE_FRACTION", "0.01")))
    max_gap_hours_for_interpolation: int = field(default_factory=lambda: int(os.getenv("MAX_GAP_HOURS_FOR_INTERPOLATION", "3")))

    # --- Anomaly detection ---
    anomaly_rolling_window_days: int = field(default_factory=lambda: int(os.getenv("ANOMALY_ROLLING_WINDOW_DAYS", "28")))
    anomaly_robust_z_threshold: float = field(default_factory=lambda: float(os.getenv("ANOMALY_ROBUST_Z_THRESHOLD", "3.5")))

    # --- Regions ingested (PJM Interconnection member/reporting regions) ---
    regions: tuple = ("PJME", "AEP")

    log_level: str = field(default_factory=lambda: os.getenv("LOG_LEVEL", "INFO"))


settings = Settings()
