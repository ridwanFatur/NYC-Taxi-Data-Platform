"""Load: dimension upserts and the transactional, idempotent fact load.

Fact load for one month, in a single transaction:
  1. take an advisory lock for the month (no two loaders on the same file)
  2. COPY the cleaned Parquet into a session-private temp staging table
  3. DELETE the month's existing fact rows (re-runs replace, never duplicate)
  4. INSERT ... SELECT into the fact, resolving dimension keys with LEFT JOINs
     and falling back to each dimension's "Unknown" member
  5. verify the inserted row count, then COMMIT (any failure rolls back all)
"""

from __future__ import annotations

import csv
import io
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from psycopg2.extras import execute_values

from taxi_etl.logging_utils import get_logger
from taxi_etl.period import Period
from taxi_etl.transform import OUTPUT_SCHEMA, UNKNOWN_LOCATION, UNKNOWN_PAYMENT_TYPE, UNKNOWN_RATE_CODE, UNKNOWN_VENDOR

log = get_logger(__name__)

_STAGING_COLUMNS = ", ".join(OUTPUT_SCHEMA.names)

_CREATE_STAGING_SQL = """
CREATE TEMP TABLE stg_trips (
    pickup_datetime        TIMESTAMP,
    dropoff_datetime       TIMESTAMP,
    vendor_id              SMALLINT,
    rate_code_id           SMALLINT,
    payment_type           SMALLINT,
    pu_location_id         SMALLINT,
    do_location_id         SMALLINT,
    store_and_fwd_flag     BOOLEAN,
    passenger_count        SMALLINT,
    trip_distance_miles    NUMERIC(8, 2),
    trip_duration_minutes  NUMERIC(8, 2),
    fare_amount            NUMERIC(10, 2),
    extra                  NUMERIC(10, 2),
    mta_tax                NUMERIC(10, 2),
    tip_amount             NUMERIC(10, 2),
    tolls_amount           NUMERIC(10, 2),
    improvement_surcharge  NUMERIC(10, 2),
    congestion_surcharge   NUMERIC(10, 2),
    airport_fee            NUMERIC(10, 2),
    total_amount           NUMERIC(10, 2)
) ON COMMIT DROP
"""

_INSERT_FACT_SQL = f"""
INSERT INTO dw.fact_taxi_trips (
    pickup_date_key, pickup_time_key, dropoff_date_key, dropoff_time_key,
    pickup_location_key, dropoff_location_key, vendor_key, payment_type_key, rate_code_key,
    pickup_datetime, dropoff_datetime, store_and_fwd_flag, passenger_count,
    trip_distance_miles, trip_duration_minutes,
    fare_amount, extra, mta_tax, tip_amount, tolls_amount, improvement_surcharge,
    congestion_surcharge, airport_fee, total_amount,
    source_file, load_run_id
)
SELECT
    to_char(s.pickup_datetime,  'YYYYMMDD')::INTEGER,
    EXTRACT(HOUR FROM s.pickup_datetime)::SMALLINT,
    to_char(s.dropoff_datetime, 'YYYYMMDD')::INTEGER,
    EXTRACT(HOUR FROM s.dropoff_datetime)::SMALLINT,
    COALESCE(pu.location_key,     {UNKNOWN_LOCATION}),
    COALESCE(dl.location_key,     {UNKNOWN_LOCATION}),
    COALESCE(v.vendor_key,        {UNKNOWN_VENDOR}),
    COALESCE(p.payment_type_key,  {UNKNOWN_PAYMENT_TYPE}),
    COALESCE(r.rate_code_key,     {UNKNOWN_RATE_CODE}),
    s.pickup_datetime, s.dropoff_datetime, s.store_and_fwd_flag, s.passenger_count,
    s.trip_distance_miles, s.trip_duration_minutes,
    s.fare_amount, s.extra, s.mta_tax, s.tip_amount, s.tolls_amount, s.improvement_surcharge,
    s.congestion_surcharge, s.airport_fee, s.total_amount,
    %(source_file)s, %(run_id)s
FROM stg_trips s
LEFT JOIN dw.dim_location     pu ON pu.location_key     = s.pu_location_id
LEFT JOIN dw.dim_location     dl ON dl.location_key     = s.do_location_id
LEFT JOIN dw.dim_vendor       v  ON v.vendor_key        = s.vendor_id
LEFT JOIN dw.dim_payment_type p  ON p.payment_type_key  = s.payment_type
LEFT JOIN dw.dim_rate_code    r  ON r.rate_code_key     = s.rate_code_id
"""

_UPSERT_LOCATION_SQL = """
INSERT INTO dw.dim_location (location_key, borough, zone, service_zone) VALUES %s
ON CONFLICT (location_key) DO UPDATE SET
    borough      = EXCLUDED.borough,
    zone         = EXCLUDED.zone,
    service_zone = EXCLUDED.service_zone
"""


class LoadVerificationError(Exception):
    """Rows inserted into the fact table differ from rows staged."""


@dataclass(frozen=True)
class LoadResult:
    source_file: str
    rows_staged: int
    rows_deleted: int
    rows_inserted: int


def load_zone_lookup(conn, csv_path: Path) -> int:
    """Upsert the TLC zone lookup CSV into dw.dim_location. Returns rows upserted."""
    with open(csv_path, newline="", encoding="utf-8") as fh:
        rows = [
            (
                int(rec["LocationID"]),
                (rec["Borough"] or "Unknown").strip(),
                (rec["Zone"] or "Unknown").strip(),
                (rec["service_zone"] or "N/A").strip(),
            )
            for rec in csv.DictReader(fh)
        ]
    with conn, conn.cursor() as cur:
        execute_values(cur, _UPSERT_LOCATION_SQL, rows)
    log.info("zone dimension upserted", extra={"event": "dim_location_upsert", "rows": len(rows)})
    return len(rows)


def _copy_parquet_to_staging(cur, path: Path, batch_size: int) -> int:
    staged = 0
    write_options = pacsv.WriteOptions(include_header=False)
    for batch in pq.ParquetFile(path).iter_batches(batch_size=batch_size):
        buffer = io.BytesIO()
        pacsv.write_csv(pa.Table.from_batches([batch]), buffer, write_options)
        buffer.seek(0)
        cur.copy_expert(f"COPY stg_trips ({_STAGING_COLUMNS}) FROM STDIN WITH (FORMAT csv)", buffer)
        staged += batch.num_rows
    return staged


def load_fact_month(conn, processed_path: Path, period: Period, run_id: str, batch_size: int) -> LoadResult:
    """Replace the month's rows in dw.fact_taxi_trips with the cleaned file, atomically."""
    source_file = period.source_file
    with conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (source_file,))
        cur.execute(_CREATE_STAGING_SQL)
        staged = _copy_parquet_to_staging(cur, processed_path, batch_size)
        log.info("staging loaded", extra={"event": "load_staged", "source_file": source_file, "rows": staged})

        cur.execute("DELETE FROM dw.fact_taxi_trips WHERE source_file = %s", (source_file,))
        deleted = cur.rowcount
        cur.execute(_INSERT_FACT_SQL, {"source_file": source_file, "run_id": run_id})
        inserted = cur.rowcount

        if inserted != staged:  # raising inside ``with conn`` rolls the whole month back
            raise LoadVerificationError(f"staged {staged:,} rows but inserted {inserted:,} for {source_file}")

    log.info("fact month loaded", extra={"event": "load_fact", "source_file": source_file,
                                         "rows_deleted": deleted, "rows_inserted": inserted})
    return LoadResult(source_file, staged, deleted, inserted)
