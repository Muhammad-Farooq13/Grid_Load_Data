from __future__ import annotations

import pandas as pd
import pytest

from src.validation.quality_checks import (
    check_completeness,
    check_timestamp_continuity,
    check_uniqueness,
    check_validity_range,
    run_quality_checks,
)


def _base_df(n=100):
    hours = pd.date_range("2023-01-01", periods=n, freq="h")
    return pd.DataFrame({"Datetime": hours, "region": "TST", "load_mw": [15000.0] * n})


def test_check_completeness_passes_with_no_nulls():
    df = _base_df()
    result = check_completeness(df)
    assert result.passed
    assert result.details["null_fraction"] == 0.0


def test_check_completeness_fails_over_threshold():
    df = _base_df()
    df.loc[: len(df) // 2, "load_mw"] = None  # 50% null, well above default 2% threshold
    result = check_completeness(df)
    assert not result.passed


def test_check_uniqueness_flags_duplicates():
    df = pd.concat([_base_df(20), _base_df(20)], ignore_index=True)  # every row duplicated
    result = check_uniqueness(df)
    assert not result.passed
    assert result.details["duplicate_fraction"] == pytest.approx(0.5)


def test_check_validity_range_flags_implausible_values():
    df = _base_df()
    df.loc[0, "load_mw"] = 999_999  # far outside plausible MW range
    result = check_validity_range(df)
    assert not result.passed


def test_check_timestamp_continuity_flags_large_gap():
    df = _base_df(10)
    df.loc[5, "Datetime"] = df.loc[5, "Datetime"] + pd.Timedelta(hours=48)  # inject a large gap
    result = check_timestamp_continuity(df)
    assert not result.passed
    assert result.details["large_gap_count"] >= 1


def test_run_quality_checks_aggregates_all_checks():
    df = _base_df()
    report = run_quality_checks(df, "TST")
    assert report.passed
    assert len(report.checks) == 4
    assert report.to_dict()["region"] == "TST"
