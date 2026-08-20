from __future__ import annotations

import pandas as pd
import pytest

from src.ingestion.ingest import SchemaValidationError, ingest_region, validate_schema


def test_ingest_region_writes_bronze_partitions(sample_region_csv):
    layers = sample_region_csv
    result = ingest_region("TST", raw_dir=layers["raw"], bronze_dir=layers["bronze"])

    assert result.skipped_unchanged is False
    # 48 hours + 1 duplicate row - 2 dropped-for-gap rows, pre-dedup (dedup happens at transform stage)
    assert result.rows_ingested == 47
    bronze_files = list((layers["bronze"] / "region=TST").glob("year=*/part-*.parquet"))
    assert len(bronze_files) >= 1

    df = pd.concat([pd.read_parquet(f) for f in bronze_files])
    assert "load_mw" in df.columns
    assert (df["region"] == "TST").all()
    assert "source_file_hash" in df.columns


def test_ingest_region_is_idempotent(sample_region_csv):
    layers = sample_region_csv
    first = ingest_region("TST", raw_dir=layers["raw"], bronze_dir=layers["bronze"])
    second = ingest_region("TST", raw_dir=layers["raw"], bronze_dir=layers["bronze"])

    assert first.skipped_unchanged is False
    assert second.skipped_unchanged is True
    assert second.file_hash == first.file_hash


def test_ingest_region_missing_file_raises(tmp_layers):
    with pytest.raises(FileNotFoundError):
        ingest_region("NOPE", raw_dir=tmp_layers["raw"], bronze_dir=tmp_layers["bronze"])


def test_validate_schema_rejects_missing_columns():
    bad_df = pd.DataFrame({"Datetime": ["2023-01-01"], "wrong_column": [1]})
    with pytest.raises(SchemaValidationError):
        validate_schema(bad_df, "TST")


def test_validate_schema_accepts_correct_columns():
    good_df = pd.DataFrame({"Datetime": ["2023-01-01"], "TST_MW": [1000]})
    validate_schema(good_df, "TST")  # should not raise
