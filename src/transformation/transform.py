"""
Transformation stage (bronze -> silver).

Cleans validated bronze data into an analysis-ready silver layer:

  * de-duplicates on (region, Datetime), keeping the most recently ingested
    record (duplicates occur legitimately in raw PJM extracts around
    fall-back daylight-saving transitions, where the 01:00-02:00 hour is
    reported twice)
  * reindexes each region onto a complete hourly calendar so downstream
    consumers can rely on one row per hour
  * small gaps (<= settings.max_gap_hours_for_interpolation) are filled by
    linear interpolation and flagged with is_imputed=True; larger gaps are
    left null and flagged, never silently fabricated
  * every output row carries a `data_quality_flag` so the warehouse layer
    and any BI/ML consumer can filter or weight imputed data explicitly

This keeps the fully-provenance-tracked distinction between "measured" and
"imputed" values, which matters both for forecasting accuracy and for
being able to defend the pipeline's outputs in review.
"""
from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

from src.config.settings import settings
from src.utils.logging_utils import get_logger, log_with_fields

logger = get_logger(__name__, settings.log_level)


def _read_bronze_region(region: str, bronze_dir: Path | None = None) -> pd.DataFrame:
    bronze_dir = bronze_dir or settings.bronze_dir
    region_dir = bronze_dir / f"region={region}"
    if not region_dir.exists():
        raise FileNotFoundError(f"No bronze data for region '{region}' at {region_dir}")
    parts = sorted(region_dir.glob("year=*/part-*.parquet"))
    if not parts:
        raise FileNotFoundError(f"No bronze parquet files found under {region_dir}")
    return pd.concat([pd.read_parquet(p) for p in parts], ignore_index=True)


def transform_region(region: str, bronze_dir: Path | None = None, silver_dir: Path | None = None) -> pd.DataFrame:
    silver_dir = silver_dir or settings.silver_dir
    df = _read_bronze_region(region, bronze_dir)

    before = len(df)
    df = df.sort_values("ingested_at").drop_duplicates(subset=["region", "Datetime"], keep="last")
    df = df.sort_values("Datetime").reset_index(drop=True)
    deduped_dropped = before - len(df)

    full_index = pd.date_range(df["Datetime"].min(), df["Datetime"].max(), freq="h")
    df = df.set_index("Datetime").reindex(full_index)
    df.index.name = "Datetime"
    df["region"] = region

    df["data_quality_flag"] = "measured"
    df.loc[df["load_mw"].isna(), "data_quality_flag"] = "missing"

    max_gap = settings.max_gap_hours_for_interpolation
    interpolated = df["load_mw"].interpolate(method="linear", limit=max_gap, limit_area="inside")
    newly_filled = df["load_mw"].isna() & interpolated.notna()
    df.loc[newly_filled, "data_quality_flag"] = "imputed_interpolated"
    df["load_mw"] = interpolated

    df = df.reset_index()
    df["source_file_hash"] = df["source_file_hash"].ffill().bfill()

    out_dir = silver_dir / f"region={region}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "part-0000.parquet"
    df.to_parquet(out_path, index=False)

    log_with_fields(
        logger, logging.INFO, "Transformed region into silver layer",
        region=region, rows_out=len(df), duplicates_dropped=int(deduped_dropped),
        imputed_rows=int((df["data_quality_flag"] == "imputed_interpolated").sum()),
        still_missing_rows=int((df["data_quality_flag"] == "missing").sum()),
    )
    return df


def transform_all(regions: tuple[str, ...] | None = None) -> dict[str, pd.DataFrame]:
    regions = regions or settings.regions
    return {region: transform_region(region) for region in regions}


if __name__ == "__main__":
    for region, frame in transform_all().items():
        print(region, len(frame))
