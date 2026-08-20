from __future__ import annotations

from src.ingestion.ingest import ingest_region
from src.transformation.transform import transform_region


def test_transform_deduplicates_and_fills_small_gap(sample_region_csv):
    layers = sample_region_csv
    ingest_region("TST", raw_dir=layers["raw"], bronze_dir=layers["bronze"])
    df = transform_region("TST", bronze_dir=layers["bronze"], silver_dir=layers["silver"])

    # Full hourly calendar reconstructed: no duplicate timestamps
    assert df["Datetime"].is_unique

    # The 2-hour gap should have been linearly interpolated and flagged
    imputed = df[df["data_quality_flag"] == "imputed_interpolated"]
    assert len(imputed) == 2

    # No row should be silently dropped or fabricated beyond the reindexed calendar
    expected_hours = (df["Datetime"].max() - df["Datetime"].min()).total_seconds() / 3600 + 1
    assert len(df) == expected_hours


def test_transform_output_written_to_silver(sample_region_csv):
    layers = sample_region_csv
    ingest_region("TST", raw_dir=layers["raw"], bronze_dir=layers["bronze"])
    transform_region("TST", bronze_dir=layers["bronze"], silver_dir=layers["silver"])

    out_path = layers["silver"] / "region=TST" / "part-0000.parquet"
    assert out_path.exists()
