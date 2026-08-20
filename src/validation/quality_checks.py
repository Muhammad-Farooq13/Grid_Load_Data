"""
Data quality gate (bronze -> validated).

Implements the checks a real grid-telemetry pipeline needs before the data
is trusted enough to feed a warehouse or an anomaly model:

  * completeness      — null fraction per column under threshold
  * uniqueness         — duplicate (region, datetime) fraction under threshold
  * validity           — load values must be positive and within a
                          physically plausible bound
  * timeliness/continuity — hourly timestamp gaps are detected and reported
                          (small gaps, e.g. from DST transitions, are
                          candidates for interpolation; large gaps are
                          flagged for manual investigation rather than
                          silently filled)

The design intentionally mirrors the expectation-suite pattern used by
tools like Great Expectations (a named, versionable set of assertions that
produce a structured result you can gate a pipeline on) without requiring
the dependency, so the checks are transparent and easy to extend.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field

import pandas as pd

from src.config.settings import settings
from src.utils.logging_utils import get_logger, log_with_fields

logger = get_logger(__name__, settings.log_level)

# A regional grid rarely draws below ~1,000 MW or above ~60,000 MW for the
# regions in this dataset; values outside this band are almost certainly
# sensor/telemetry errors rather than real demand.
PLAUSIBLE_LOAD_MW_RANGE = (1_000, 60_000)


@dataclass
class QualityCheckResult:
    check_name: str
    passed: bool
    details: dict = field(default_factory=dict)


@dataclass
class QualityReport:
    region: str
    total_rows: int
    checks: list[QualityCheckResult]

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks)

    def to_dict(self) -> dict:
        return {
            "region": self.region,
            "total_rows": self.total_rows,
            "passed": self.passed,
            "checks": [
                {"check_name": c.check_name, "passed": c.passed, "details": c.details}
                for c in self.checks
            ],
        }


def check_completeness(df: pd.DataFrame) -> QualityCheckResult:
    null_fraction = df["load_mw"].isna().mean()
    passed = null_fraction <= settings.max_null_fraction
    return QualityCheckResult(
        "completeness_load_mw_not_null",
        passed,
        {"null_fraction": round(float(null_fraction), 6), "threshold": settings.max_null_fraction},
    )


def check_uniqueness(df: pd.DataFrame) -> QualityCheckResult:
    dup_fraction = df.duplicated(subset=["region", "Datetime"]).mean()
    passed = dup_fraction <= settings.max_duplicate_fraction
    return QualityCheckResult(
        "uniqueness_region_datetime",
        passed,
        {"duplicate_fraction": round(float(dup_fraction), 6), "threshold": settings.max_duplicate_fraction},
    )


def check_validity_range(df: pd.DataFrame) -> QualityCheckResult:
    low, high = PLAUSIBLE_LOAD_MW_RANGE
    out_of_range = df["load_mw"].dropna().apply(lambda v: not (low <= v <= high))
    fraction = out_of_range.mean() if len(out_of_range) else 0.0
    passed = fraction <= 0.001  # essentially zero tolerance for physically implausible readings
    return QualityCheckResult(
        "validity_load_mw_in_plausible_range",
        bool(passed),
        {"out_of_range_fraction": round(float(fraction), 6), "range_mw": PLAUSIBLE_LOAD_MW_RANGE},
    )


def check_timestamp_continuity(df: pd.DataFrame) -> QualityCheckResult:
    ordered = df.sort_values("Datetime")["Datetime"]
    deltas = ordered.diff().dropna()
    expected = pd.Timedelta(hours=1)
    gaps = deltas[deltas > expected]
    large_gaps = gaps[gaps > pd.Timedelta(hours=settings.max_gap_hours_for_interpolation)]
    passed = len(large_gaps) == 0
    return QualityCheckResult(
        "timestamp_continuity_hourly",
        passed,
        {
            "total_gap_count": len(gaps),
            "large_gap_count": len(large_gaps),
            "large_gap_threshold_hours": settings.max_gap_hours_for_interpolation,
            "largest_gap_hours": float(gaps.max().total_seconds() / 3600) if len(gaps) else 0.0,
        },
    )


def run_quality_checks(df: pd.DataFrame, region: str) -> QualityReport:
    checks = [
        check_completeness(df),
        check_uniqueness(df),
        check_validity_range(df),
        check_timestamp_continuity(df),
    ]
    report = QualityReport(region=region, total_rows=len(df), checks=checks)
    log_with_fields(
        logger, logging.INFO if report.passed else logging.WARNING,
        "Data quality checks completed",
        region=region, passed=report.passed,
        failed_checks=[c.check_name for c in checks if not c.passed],
    )
    return report
