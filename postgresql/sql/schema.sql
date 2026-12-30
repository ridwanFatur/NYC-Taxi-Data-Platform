-- =============================================================================
-- NYC Yellow Taxi - Star Schema (PostgreSQL 16)
--
--   dw.fact_taxi_trips            grain: one row per completed taxi trip
--     ├── dw.dim_date             (role-playing: pickup date / dropoff date)
--     ├── dw.dim_time             (role-playing: pickup hour / dropoff hour)
--     ├── dw.dim_location         (role-playing: pickup zone / dropoff zone)
--     ├── dw.dim_vendor
--     ├── dw.dim_payment_type
--     └── dw.dim_rate_code
--
-- The script is idempotent: it is applied by the postgres-setup service (postgresql/) and again by the first
-- task of the Airflow DAG, so every statement must be safe to re-run.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS dw;         -- conformed dimensions + facts
CREATE SCHEMA IF NOT EXISTS mart;       -- pre-aggregated views for BI
CREATE SCHEMA IF NOT EXISTS etl_audit;  -- pipeline run log (monitoring)

-- -----------------------------------------------------------------------------
-- dim_date: one row per calendar day. Pre-populated, never loaded by the ETL.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key      INTEGER  PRIMARY KEY,             -- smart key: YYYYMMDD
    full_date     DATE     NOT NULL UNIQUE,
    year          SMALLINT NOT NULL,
    quarter       SMALLINT NOT NULL,
    month         SMALLINT NOT NULL,
    month_name    TEXT     NOT NULL,
    year_month    TEXT     NOT NULL,                -- 'YYYY-MM', handy for BI grouping
    day_of_month  SMALLINT NOT NULL,
    day_of_week   SMALLINT NOT NULL,                -- ISO: 1 = Monday ... 7 = Sunday
    day_name      TEXT     NOT NULL,
    week_of_year  SMALLINT NOT NULL,
    is_weekend    BOOLEAN  NOT NULL
);

INSERT INTO dw.dim_date
SELECT
    to_char(d, 'YYYYMMDD')::INTEGER,
    d::DATE,
    EXTRACT(YEAR    FROM d),
    EXTRACT(QUARTER FROM d),
    EXTRACT(MONTH   FROM d),
    trim(to_char(d, 'Month')),
    to_char(d, 'YYYY-MM'),
    EXTRACT(DAY     FROM d),
    EXTRACT(ISODOW  FROM d),
    trim(to_char(d, 'Day')),
    EXTRACT(WEEK    FROM d),
    EXTRACT(ISODOW  FROM d) IN (6, 7)
FROM generate_series('2015-01-01'::DATE, '2030-12-31'::DATE, INTERVAL '1 day') AS g(d)
ON CONFLICT (date_key) DO NOTHING;

-- -----------------------------------------------------------------------------
-- dim_time: hour-of-day grain (24 rows). Minute grain adds nothing for the
-- business questions asked (peak hours) and would bloat the dimension 60x.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_time (
    time_key      SMALLINT PRIMARY KEY,             -- hour of day 0..23
    hour_label    TEXT     NOT NULL,                -- '08:00 - 08:59'
    am_pm         TEXT     NOT NULL,
    day_part      TEXT     NOT NULL,                -- Night / Morning / Afternoon / Evening
    is_rush_hour  BOOLEAN  NOT NULL                 -- 07-09 and 16-19 (weekday commute peaks)
);

INSERT INTO dw.dim_time
SELECT
    h,
    lpad(h::TEXT, 2, '0') || ':00 - ' || lpad(h::TEXT, 2, '0') || ':59',
    CASE WHEN h < 12 THEN 'AM' ELSE 'PM' END,
    CASE
        WHEN h BETWEEN 0  AND 5  THEN 'Night'
        WHEN h BETWEEN 6  AND 11 THEN 'Morning'
        WHEN h BETWEEN 12 AND 16 THEN 'Afternoon'
        ELSE 'Evening'
    END,
    h BETWEEN 7 AND 9 OR h BETWEEN 16 AND 19
FROM generate_series(0, 23) AS g(h)
ON CONFLICT (time_key) DO NOTHING;

-- -----------------------------------------------------------------------------
-- dim_location: TLC taxi zones. Loaded (upserted) by the ETL from the official
-- taxi_zone_lookup.csv. The TLC LocationID is stable and is used as the key.
-- IDs 264 / 265 are TLC's own "Unknown" / "Outside of NYC" members.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_location (
    location_key  SMALLINT PRIMARY KEY,             -- TLC LocationID
    borough       TEXT     NOT NULL,
    zone          TEXT     NOT NULL,
    service_zone  TEXT     NOT NULL
);

-- Make sure the "unknown" member exists even before the zone file is loaded,
-- so the fact load can always fall back to it.
INSERT INTO dw.dim_location VALUES (264, 'Unknown', 'Unknown', 'N/A')
ON CONFLICT (location_key) DO NOTHING;

-- -----------------------------------------------------------------------------
-- Small code dimensions, seeded from the TLC Yellow Taxi data dictionary.
-- Each one has an explicit "Unknown" member used for unmapped source codes.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_vendor (
    vendor_key    SMALLINT PRIMARY KEY,
    vendor_name   TEXT     NOT NULL
);

INSERT INTO dw.dim_vendor VALUES
    (0, 'Unknown'),
    (1, 'Creative Mobile Technologies, LLC'),
    (2, 'Curb Mobility, LLC'),
    (6, 'Myle Technologies Inc'),
    (7, 'Helix')
ON CONFLICT (vendor_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.dim_payment_type (
    payment_type_key   SMALLINT PRIMARY KEY,
    payment_type_name  TEXT     NOT NULL,
    is_revenue         BOOLEAN  NOT NULL            -- false for no-charge / disputed / voided
);

INSERT INTO dw.dim_payment_type VALUES
    (0, 'Flex Fare',    TRUE),
    (1, 'Credit Card',  TRUE),
    (2, 'Cash',         TRUE),
    (3, 'No Charge',    FALSE),
    (4, 'Dispute',      FALSE),
    (5, 'Unknown',      FALSE),
    (6, 'Voided Trip',  FALSE)
ON CONFLICT (payment_type_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.dim_rate_code (
    rate_code_key   SMALLINT PRIMARY KEY,
    rate_code_name  TEXT     NOT NULL
);

INSERT INTO dw.dim_rate_code VALUES
    (1,  'Standard Rate'),
    (2,  'JFK'),
    (3,  'Newark'),
    (4,  'Nassau or Westchester'),
    (5,  'Negotiated Fare'),
    (6,  'Group Ride'),
    (99, 'Unknown')
ON CONFLICT (rate_code_key) DO NOTHING;

-- -----------------------------------------------------------------------------
-- fact_taxi_trips: transaction fact, one row per trip.
-- Measures are additive money/distance values plus a derived duration.
-- source_file + load_run_id give lineage and make month reloads idempotent
-- (the loader deletes a month's rows and re-inserts them in one transaction).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.fact_taxi_trips (
    trip_key               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    pickup_date_key        INTEGER  NOT NULL REFERENCES dw.dim_date (date_key),
    pickup_time_key        SMALLINT NOT NULL REFERENCES dw.dim_time (time_key),
    dropoff_date_key       INTEGER  NOT NULL REFERENCES dw.dim_date (date_key),
    dropoff_time_key       SMALLINT NOT NULL REFERENCES dw.dim_time (time_key),
    pickup_location_key    SMALLINT NOT NULL REFERENCES dw.dim_location (location_key),
    dropoff_location_key   SMALLINT NOT NULL REFERENCES dw.dim_location (location_key),
    vendor_key             SMALLINT NOT NULL REFERENCES dw.dim_vendor (vendor_key),
    payment_type_key       SMALLINT NOT NULL REFERENCES dw.dim_payment_type (payment_type_key),
    rate_code_key          SMALLINT NOT NULL REFERENCES dw.dim_rate_code (rate_code_key),

    -- degenerate attributes kept on the fact for drill-through
    pickup_datetime        TIMESTAMP NOT NULL,
    dropoff_datetime       TIMESTAMP NOT NULL,
    store_and_fwd_flag     BOOLEAN,

    -- measures
    passenger_count        SMALLINT,
    trip_distance_miles    NUMERIC(8, 2)  NOT NULL,
    trip_duration_minutes  NUMERIC(8, 2)  NOT NULL,
    fare_amount            NUMERIC(10, 2) NOT NULL,
    extra                  NUMERIC(10, 2),
    mta_tax                NUMERIC(10, 2),
    tip_amount             NUMERIC(10, 2),
    tolls_amount           NUMERIC(10, 2),
    improvement_surcharge  NUMERIC(10, 2),
    congestion_surcharge   NUMERIC(10, 2),
    airport_fee            NUMERIC(10, 2),
    total_amount           NUMERIC(10, 2) NOT NULL,

    -- lineage
    source_file            TEXT        NOT NULL,
    load_run_id            TEXT        NOT NULL,
    loaded_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_fact_trips_pickup_date     ON dw.fact_taxi_trips (pickup_date_key);
CREATE INDEX IF NOT EXISTS ix_fact_trips_pickup_location ON dw.fact_taxi_trips (pickup_location_key);
CREATE INDEX IF NOT EXISTS ix_fact_trips_payment_type    ON dw.fact_taxi_trips (payment_type_key);
CREATE INDEX IF NOT EXISTS ix_fact_trips_source_file     ON dw.fact_taxi_trips (source_file);
-- Rows arrive in pickup order per month, so a tiny BRIN index serves time-range scans.
CREATE INDEX IF NOT EXISTS ix_fact_trips_pickup_ts_brin  ON dw.fact_taxi_trips USING BRIN (pickup_datetime);

-- -----------------------------------------------------------------------------
-- etl_audit.pipeline_runs: one row per (pipeline run, step). Written by the
-- Python ETL so run history, row counts and failures are queryable from SQL
-- and visible on the dashboard.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS etl_audit.pipeline_runs (
    run_id            TEXT        NOT NULL,
    step_name         TEXT        NOT NULL,
    source_file       TEXT,
    status            TEXT        NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    started_at        TIMESTAMPTZ NOT NULL,
    finished_at       TIMESTAMPTZ,
    duration_seconds  NUMERIC(10, 2),
    rows_in           BIGINT,
    rows_out          BIGINT,
    rows_rejected     BIGINT,
    details           JSONB,
    error_message     TEXT,
    PRIMARY KEY (run_id, step_name)
);

CREATE INDEX IF NOT EXISTS ix_pipeline_runs_started_at ON etl_audit.pipeline_runs (started_at DESC);

-- -----------------------------------------------------------------------------
-- Read-only access for the BI tool (role created by postgresql/init/01-roles-and-databases.sql).
-- -----------------------------------------------------------------------------
GRANT USAGE  ON SCHEMA dw, mart, etl_audit TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA dw, mart, etl_audit TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA dw, mart, etl_audit GRANT SELECT ON TABLES TO bi_reader;
