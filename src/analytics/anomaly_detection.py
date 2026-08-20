"""
Anomaly detection for hourly grid load.

Method
------
Raw z-scores over the full series are a poor fit for electricity demand
because load is strongly seasonal (see the PJM literature cited in
docs/architecture.md — demand is highly regular within an hour-of-day /
day-of-week pattern, e.g. Kell et al.'s tensor-factor-model analysis of
this same PJM dataset). Naively flagging "far from the global mean" would
just flag every evening peak.

Instead this module:
  1. builds a seasonal baseline per (region, hour_of_day, day_of_week)
     using a trailing rolling window (default 28 days) — the same
     hour/day-of-week bucket a load-forecasting model would condition on
  2. computes each observation's deviation from that bucket's rolling
     median
  3. converts the deviation to a robust z-score using the Median Absolute
     Deviation (MAD), scaled by 1.4826 to be a consistent estimator of the
     standard deviation under normality (Iglewicz & Hoaglin, "How to
     Detect and Handle Outliers", ASQC Basic References in Quality
     Control, 1993) — robust to the outliers themselves, unlike a
     mean/std-based z-score
  4. flags |robust z-score| > threshold (default 3.5, the conventional
     cutoff recommended in the same reference) as anomalous

This is a detection/monitoring signal for data quality and operations
dashboards, not a forecasting model — it is intentionally simple,
explainable, and cheap to compute at hourly grain over years of data.
"""
from __future__ import annotations

import logging

import numpy as np
import pandas as pd

from src.config.settings import settings
from src.utils.logging_utils import get_logger, log_with_fields

logger = get_logger(__name__, settings.log_level)

MAD_SCALE_FACTOR = 1.4826  # consistency constant for a normal distribution


def _trailing_robust_z(series: pd.Series, window: int, min_periods: int) -> pd.Series:
    """Robust z-score of each point against a *trailing, self-excluding*
    baseline: the median/MAD are computed over the `window` prior
    observations in this seasonal bucket, then the current point is scored
    against that baseline. Excluding the current point from its own
    baseline is what lets a genuine spike actually score as an outlier —
    including it (as an in-window rolling stat would) drags the median/MAD
    toward the spike and can mask it, especially with small windows.
    """
    baseline_median = series.shift(1).rolling(window=window, min_periods=min_periods).median()
    def _mad(window_values: np.ndarray) -> float:
        clean = window_values[~np.isnan(window_values)]
        if len(clean) < min_periods:
            return np.nan
        return float(np.median(np.abs(clean - np.median(clean))))

    baseline_mad = (
        series.shift(1).rolling(window=window, min_periods=min_periods)
        .apply(_mad, raw=True)
    )
    z = (series - baseline_median) / (MAD_SCALE_FACTOR * baseline_mad)
    return z.where(baseline_mad > 0, 0.0)


def detect_anomalies(df: pd.DataFrame, region: str) -> pd.DataFrame:
    """Return the input frame with `robust_z_score` and `is_anomaly` columns added.

    Expects columns: Datetime, load_mw (measured or interpolated values only —
    callers should exclude rows flagged 'missing' by the transformation stage).
    """
    work = df.copy()
    work["hour_of_day"] = work["Datetime"].dt.hour
    work["day_of_week"] = work["Datetime"].dt.dayofweek

    window = settings.anomaly_rolling_window_days
    work = work.sort_values("Datetime")

    # Trailing median/MAD within the same (hour_of_day, day_of_week) seasonal
    # bucket, computed over up to `window` prior matching observations
    # (i.e. up to `window` weeks of history for that specific hour+weekday),
    # excluding the point being scored — see _trailing_robust_z.
    min_periods = 4  # need at least a handful of historical points before scoring
    work["robust_z_score"] = (
        work.groupby(["hour_of_day", "day_of_week"])["load_mw"]
        .transform(lambda s: _trailing_robust_z(s, window=window, min_periods=min_periods))
        .fillna(0.0)
    )
    work["is_anomaly"] = work["robust_z_score"].abs() > settings.anomaly_robust_z_threshold
    work["region"] = region

    log_with_fields(
        logger, logging.INFO, "Anomaly detection complete",
        region=region, rows=len(work), anomalies_flagged=int(work["is_anomaly"].sum()),
        anomaly_rate=round(float(work["is_anomaly"].mean()), 5),
    )
    return work.drop(columns=["hour_of_day", "day_of_week"])
