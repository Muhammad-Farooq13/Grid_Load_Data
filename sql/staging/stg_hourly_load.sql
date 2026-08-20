-- Staging view: one clean row per (region, hour), joined to its calendar
-- attributes. This is the interface downstream marts and BI tools should
-- query rather than the raw fact table, so grain/column changes to the
-- fact table don't ripple into every consumer.

CREATE OR REPLACE VIEW stg_hourly_load AS
SELECT
    f.region_key,
    r.region_name,
    f.datetime_utc,
    f.date_key,
    d.day_name,
    d.is_weekend,
    d.quarter,
    f.hour_of_day,
    f.load_mw,
    f.data_quality_flag,
    (f.data_quality_flag = 'measured')              AS is_measured,
    (f.data_quality_flag = 'imputed_interpolated')   AS is_imputed,
    f.robust_z_score,
    f.is_anomaly
FROM fact_hourly_load f
JOIN dim_region r ON r.region_key = f.region_key
JOIN dim_date   d ON d.date_key   = f.date_key;
