-- Rebuild the BI marts after a successful fact load (run by the Airflow DAG).
REFRESH MATERIALIZED VIEW mart.mv_daily_trip_summary;
REFRESH MATERIALIZED VIEW mart.mv_hourly_demand;
REFRESH MATERIALIZED VIEW mart.mv_revenue_by_payment_type;
REFRESH MATERIALIZED VIEW mart.mv_fare_per_mile_by_borough;
ANALYZE dw.fact_taxi_trips;
