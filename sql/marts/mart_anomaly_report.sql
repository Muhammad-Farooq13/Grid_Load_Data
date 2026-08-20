-- Operational mart surfacing every hour flagged anomalous by the robust
-- z-score model in src/analytics/anomaly_detection.py, ranked by severity.
-- Intended to back an alerting/monitoring dashboard.

CREATE OR REPLACE VIEW mart_anomaly_report AS
SELECT
    region_key,
    region_name,
    datetime_utc,
    date_key,
    day_name,
    hour_of_day,
    load_mw,
    robust_z_score,
    ABS(robust_z_score) AS anomaly_severity
FROM stg_hourly_load
WHERE is_anomaly = TRUE
ORDER BY anomaly_severity DESC;
