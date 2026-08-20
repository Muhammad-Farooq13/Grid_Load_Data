from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest


@pytest.fixture()
def tmp_layers(tmp_path: Path):
    """Isolated raw/bronze/silver/warehouse directories for a single test."""
    raw = tmp_path / "raw"
    bronze = tmp_path / "bronze"
    silver = tmp_path / "silver"
    raw.mkdir()
    bronze.mkdir()
    silver.mkdir()
    return {"raw": raw, "bronze": bronze, "silver": silver, "root": tmp_path}


@pytest.fixture()
def sample_region_csv(tmp_layers):
    """A small, deterministic synthetic hourly extract for a fake region 'TST'.

    Includes: one duplicated hour (DST-style), one small (2h) gap, and one
    out-of-range value, so every quality/transform code path is exercised
    without depending on the full real dataset.
    """
    hours = pd.date_range("2023-01-01 00:00:00", periods=48, freq="h")
    values = [15000 + (i % 24) * 50 for i in range(48)]
    df = pd.DataFrame({"Datetime": hours, "TST_MW": values})

    # duplicate row (simulating a DST fall-back re-reported hour)
    dup_row = df.iloc[[5]].copy()
    df = pd.concat([df, dup_row], ignore_index=True)

    # drop two consecutive hours to create a small, interpolatable gap
    df = df[~df["Datetime"].isin(pd.date_range("2023-01-01 10:00:00", periods=2, freq="h"))]

    # inject one physically implausible value
    df.loc[df["Datetime"] == pd.Timestamp("2023-01-01 20:00:00"), "TST_MW"] = 999_999

    path = tmp_layers["raw"] / "TST_hourly.csv"
    df.to_csv(path, index=False)
    return tmp_layers


@pytest.fixture()
def clean_region_csv(tmp_layers):
    """A well-formed synthetic hourly extract with no quality issues, for
    tests that exercise the full pipeline through the warehouse load and
    are not specifically testing quality-gate or dedup/gap-fill behavior."""
    hours = pd.date_range("2023-01-01 00:00:00", periods=200, freq="h")
    values = [15000 + (i % 24) * 50 for i in range(200)]
    df = pd.DataFrame({"Datetime": hours, "TST_MW": values})
    path = tmp_layers["raw"] / "TST_hourly.csv"
    df.to_csv(path, index=False)
    return tmp_layers
