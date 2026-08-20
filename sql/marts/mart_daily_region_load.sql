-- Daily grain mart for dashboards and downstream forecasting features.
-- One row per (region, date).

CREATE OR REPLACE VIEW mart_daily_region_load AS
SELECT
    region_key,
    region_name,
    date_key,
    day_name,
    is_weekend,
    quarter,
    COUNT(*)                                            AS hours_reported,
    SUM(CASE WHEN is_measured THEN 1 ELSE 0 END)        AS hours_measured,
    SUM(CASE WHEN is_imputed THEN 1 ELSE 0 END)         AS hours_imputed,
    ROUND(AVG(load_mw), 2)                              AS avg_load_mw,
    ROUND(MIN(load_mw), 2)                              AS min_load_mw,
    ROUND(MAX(load_mw), 2)                              AS max_load_mw,
    ROUND(SUM(load_mw), 2)                               AS total_mwh,
    SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END)          AS anomaly_hours
FROM stg_hourly_load
GROUP BY region_key, region_name, date_key, day_name, is_weekend, quarter;
