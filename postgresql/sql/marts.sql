-- =============================================================================
-- Mart layer: small, pre-aggregated materialized views that back the Superset
-- dashboard. They keep dashboard queries in the milliseconds regardless of
-- fact size, and are refreshed by the last task of the Airflow DAG.
--
-- Measures are stored as additive SUMs (never pre-computed averages) so that
-- the BI tool can re-aggregate correctly across any filter combination,
-- e.g. fare_per_mile = SUM(fare_for_per_mile) / SUM(distance_for_per_mile).
-- Idempotent (CREATE ... IF NOT EXISTS).
-- =============================================================================

-- Daily KPIs: trips, revenue, fare-per-mile inputs. Backs KPI tiles + trend.
CREATE MATERIALIZED VIEW IF NOT EXISTS mart.mv_daily_trip_summary AS
SELECT
    d.full_date                                   AS pickup_date,
    d.year_month,
    d.day_name,
    d.is_weekend,
    COUNT(*)                                      AS trip_count,
    SUM(f.total_amount)                           AS total_revenue,
    SUM(f.fare_amount)                            AS total_fare,
    SUM(f.tip_amount)                             AS total_tips,
    SUM(f.trip_distance_miles)                    AS total_distance_miles,
    SUM(f.trip_duration_minutes)                  AS total_duration_minutes,
    -- inputs for fare per mile: only trips with a meaningful distance
    SUM(f.fare_amount)         FILTER (WHERE f.trip_distance_miles >= 0.1) AS fare_for_per_mile,
    SUM(f.trip_distance_miles) FILTER (WHERE f.trip_distance_miles >= 0.1) AS distance_for_per_mile
FROM dw.fact_taxi_trips f
JOIN dw.dim_date d ON d.date_key = f.pickup_date_key
GROUP BY d.full_date, d.year_month, d.day_name, d.is_weekend
WITH DATA;

-- Demand by hour of day and weekday. Backs the "peak hours" charts.
CREATE MATERIALIZED VIEW IF NOT EXISTS mart.mv_hourly_demand AS
SELECT
    d.year_month,
    d.day_of_week,
    d.day_name,
    d.is_weekend,
    t.time_key                                    AS pickup_hour,
    t.hour_label,
    t.day_part,
    t.is_rush_hour,
    COUNT(*)                                      AS trip_count,
    SUM(f.total_amount)                           AS total_revenue,
    SUM(f.trip_duration_minutes)                  AS total_duration_minutes
FROM dw.fact_taxi_trips f
JOIN dw.dim_date d ON d.date_key = f.pickup_date_key
JOIN dw.dim_time t ON t.time_key = f.pickup_time_key
GROUP BY d.year_month, d.day_of_week, d.day_name, d.is_weekend,
         t.time_key, t.hour_label, t.day_part, t.is_rush_hour
WITH DATA;

-- Revenue by payment type. Backs the payment-mix charts.
CREATE MATERIALIZED VIEW IF NOT EXISTS mart.mv_revenue_by_payment_type AS
SELECT
    d.year_month,
    p.payment_type_name,
    p.is_revenue,
    COUNT(*)                                      AS trip_count,
    SUM(f.total_amount)                           AS total_revenue,
    SUM(f.fare_amount)                            AS total_fare,
    SUM(f.tip_amount)                             AS total_tips
FROM dw.fact_taxi_trips f
JOIN dw.dim_date         d ON d.date_key         = f.pickup_date_key
JOIN dw.dim_payment_type p ON p.payment_type_key = f.payment_type_key
GROUP BY d.year_month, p.payment_type_name, p.is_revenue
WITH DATA;

-- Fare per mile by pickup borough. Backs the geographic breakdown.
CREATE MATERIALIZED VIEW IF NOT EXISTS mart.mv_fare_per_mile_by_borough AS
SELECT
    d.year_month,
    l.borough                                     AS pickup_borough,
    COUNT(*)                                      AS trip_count,
    SUM(f.fare_amount)         FILTER (WHERE f.trip_distance_miles >= 0.1) AS fare_for_per_mile,
    SUM(f.trip_distance_miles) FILTER (WHERE f.trip_distance_miles >= 0.1) AS distance_for_per_mile
FROM dw.fact_taxi_trips f
JOIN dw.dim_date     d ON d.date_key     = f.pickup_date_key
JOIN dw.dim_location l ON l.location_key = f.pickup_location_key
GROUP BY d.year_month, l.borough
WITH DATA;

GRANT SELECT ON ALL TABLES IN SCHEMA mart TO bi_reader;
