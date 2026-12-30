-- =============================================================================
-- Task 5 - business questions answered directly against the star schema.
-- Run with: notebook "02. Run Postgresql" (section "Task 5 queries"), or from postgresql/:
--   docker compose exec -T postgres psql -U etl_user -d taxi_dw < sql/analytics_queries.sql
-- (The dashboard reads the same logic from the mart.* materialized views.)
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Q1. Average fare amount per mile
-- Two definitions are reported because they answer different questions:
--   * weighted   = total fare / total miles  -> "what does a mile cost overall"
--                  (robust: long trips weigh more, tiny distances can't explode it)
--   * per-trip   = AVG(fare / miles)         -> "what does a typical trip charge per mile"
-- Trips under 0.1 mi are excluded: GPS noise there produces absurd ratios.
-- -----------------------------------------------------------------------------
SELECT
    d.year_month,
    COUNT(*)                                                        AS trips_considered,
    ROUND(SUM(f.fare_amount) / NULLIF(SUM(f.trip_distance_miles), 0), 2) AS weighted_fare_per_mile,
    ROUND(AVG(f.fare_amount / f.trip_distance_miles), 2)            AS avg_trip_fare_per_mile,
    ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP
          (ORDER BY f.fare_amount / f.trip_distance_miles)::NUMERIC, 2) AS median_trip_fare_per_mile
FROM dw.fact_taxi_trips f
JOIN dw.dim_date d ON d.date_key = f.pickup_date_key
WHERE f.trip_distance_miles >= 0.1
GROUP BY ROLLUP (d.year_month)
ORDER BY d.year_month NULLS LAST;

-- Same metric broken down by pickup borough.
SELECT
    l.borough                                                       AS pickup_borough,
    COUNT(*)                                                        AS trips,
    ROUND(SUM(f.fare_amount) / NULLIF(SUM(f.trip_distance_miles), 0), 2) AS weighted_fare_per_mile
FROM dw.fact_taxi_trips f
JOIN dw.dim_location l ON l.location_key = f.pickup_location_key
WHERE f.trip_distance_miles >= 0.1
GROUP BY l.borough
ORDER BY trips DESC;

-- -----------------------------------------------------------------------------
-- Q2. Peak hours for taxi rides
-- Trips per pickup hour, ranked, with share of total and a weekday/weekend
-- split (commute peaks only show up on weekdays).
-- -----------------------------------------------------------------------------
WITH hourly AS (
    SELECT
        t.time_key                                      AS pickup_hour,
        t.hour_label,
        COUNT(*)                                        AS trips,
        COUNT(*) FILTER (WHERE NOT d.is_weekend)        AS weekday_trips,
        COUNT(*) FILTER (WHERE d.is_weekend)            AS weekend_trips
    FROM dw.fact_taxi_trips f
    JOIN dw.dim_time t ON t.time_key = f.pickup_time_key
    JOIN dw.dim_date d ON d.date_key = f.pickup_date_key
    GROUP BY t.time_key, t.hour_label
)
SELECT
    RANK() OVER (ORDER BY trips DESC)                   AS demand_rank,
    pickup_hour,
    hour_label,
    trips,
    ROUND(100.0 * trips / SUM(trips) OVER (), 2)        AS pct_of_all_trips,
    weekday_trips,
    weekend_trips
FROM hourly
ORDER BY demand_rank;

-- Busiest hour for each day of the week.
SELECT DISTINCT ON (d.day_of_week)
    d.day_name,
    t.hour_label                                        AS peak_hour,
    COUNT(*)                                            AS trips
FROM dw.fact_taxi_trips f
JOIN dw.dim_date d ON d.date_key = f.pickup_date_key
JOIN dw.dim_time t ON t.time_key = f.pickup_time_key
GROUP BY d.day_of_week, d.day_name, t.hour_label
ORDER BY d.day_of_week, COUNT(*) DESC;

-- -----------------------------------------------------------------------------
-- Q3. Total revenue by payment type
-- Revenue = total_amount (fare + surcharges + taxes + tips + tolls).
-- -----------------------------------------------------------------------------
SELECT
    p.payment_type_name,
    COUNT(*)                                                    AS trips,
    SUM(f.total_amount)                                         AS total_revenue,
    ROUND(100.0 * SUM(f.total_amount) / SUM(SUM(f.total_amount)) OVER (), 2) AS pct_of_revenue,
    ROUND(AVG(f.total_amount), 2)                               AS avg_ticket,
    ROUND(100.0 * SUM(f.tip_amount) / NULLIF(SUM(f.fare_amount), 0), 2)      AS tip_pct_of_fare
FROM dw.fact_taxi_trips f
JOIN dw.dim_payment_type p ON p.payment_type_key = f.payment_type_key
GROUP BY p.payment_type_name
ORDER BY total_revenue DESC;
