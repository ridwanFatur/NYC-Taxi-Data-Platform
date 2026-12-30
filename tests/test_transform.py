from datetime import datetime

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from taxi_etl.config import Settings
from taxi_etl.period import Period
from taxi_etl.transform import OUTPUT_SCHEMA, DataQualityError, clean_trips, transform_file

PERIOD = Period(2023, 1)


def trip(**overrides) -> dict:
    """A valid raw TLC record (source column names/capitalisation)."""
    record = {
        "VendorID": 2,
        "tpep_pickup_datetime": datetime(2023, 1, 15, 8, 30),
        "tpep_dropoff_datetime": datetime(2023, 1, 15, 8, 50),
        "passenger_count": 1.0,
        "trip_distance": 3.2,
        "RatecodeID": 1.0,
        "store_and_fwd_flag": "N",
        "PULocationID": 161,
        "DOLocationID": 236,
        "payment_type": 1,
        "fare_amount": 17.0,
        "extra": 0.0,
        "mta_tax": 0.5,
        "tip_amount": 4.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 25.0,
        "congestion_surcharge": 2.5,
        "airport_fee": 0.0,
    }
    record.update(overrides)
    return record


def frame(*records: dict) -> pd.DataFrame:
    return pd.DataFrame(list(records))


@pytest.fixture
def settings(tmp_path) -> Settings:
    return Settings(data_dir=tmp_path)


def test_valid_trip_is_kept_and_conformed(settings):
    out, rejected = clean_trips(frame(trip()), PERIOD, settings)

    assert not rejected
    assert list(out.columns) == OUTPUT_SCHEMA.names
    row = out.iloc[0]
    assert row["trip_duration_minutes"] == 20.0
    assert bool(row["store_and_fwd_flag"]) is False
    assert row["pu_location_id"] == 161


@pytest.mark.parametrize(
    "overrides, reason",
    [
        ({"tpep_pickup_datetime": None}, "missing_timestamp"),
        ({"tpep_pickup_datetime": datetime(2022, 12, 31, 23, 50),
          "tpep_dropoff_datetime": datetime(2023, 1, 1, 0, 10)}, "pickup_outside_period"),
        ({"tpep_pickup_datetime": datetime(2009, 1, 1)}, "pickup_outside_period"),
        ({"tpep_dropoff_datetime": datetime(2023, 1, 15, 8, 30)}, "non_positive_or_excessive_duration"),
        ({"tpep_dropoff_datetime": datetime(2023, 1, 15, 20, 0)}, "non_positive_or_excessive_duration"),
        ({"trip_distance": -1.0}, "invalid_distance"),
        ({"trip_distance": 5000.0}, "invalid_distance"),
        ({"fare_amount": -17.0, "total_amount": -25.0}, "negative_or_missing_amount"),
    ],
)
def test_rejection_rules(settings, overrides, reason):
    out, rejected = clean_trips(frame(trip(), trip(**overrides)), PERIOD, settings)

    assert len(out) == 1
    assert rejected == {reason: 1}


def test_exact_duplicates_are_removed(settings):
    out, rejected = clean_trips(frame(trip(), trip(), trip(trip_distance=1.0)), PERIOD, settings)

    assert len(out) == 2
    assert rejected == {"duplicate": 1}


def test_missing_codes_fall_back_to_unknown_members(settings):
    raw = frame(trip(RatecodeID=None, passenger_count=None, store_and_fwd_flag=None, payment_type=None))
    out, _ = clean_trips(raw, PERIOD, settings)

    row = out.iloc[0]
    assert row["rate_code_id"] == 99
    assert row["payment_type"] == 5
    assert pd.isna(row["passenger_count"])
    assert pd.isna(row["store_and_fwd_flag"])


def test_zero_passengers_is_treated_as_unknown(settings):
    out, _ = clean_trips(frame(trip(passenger_count=0.0)), PERIOD, settings)
    assert pd.isna(out.iloc[0]["passenger_count"])


def test_lowercase_airport_fee_variant_is_accepted(settings):
    record = trip()
    record["Airport_fee"] = record.pop("airport_fee")
    out, rejected = clean_trips(frame(record), PERIOD, settings)
    assert len(out) == 1 and not rejected


def test_transform_file_streams_batches_and_reports_counts(settings):
    raw_path = settings.data_dir / "raw.parquet"
    records = [trip(trip_distance=float(i)) for i in range(1, 11)] + [trip(trip_distance=-1.0)]
    pq.write_table(pa.Table.from_pandas(frame(*records)), raw_path)

    result = transform_file(Settings(data_dir=settings.data_dir, batch_size=3), raw_path, PERIOD)

    assert (result.rows_in, result.rows_out, result.rows_rejected) == (11, 10, 1)
    assert pq.read_table(result.path).schema.equals(OUTPUT_SCHEMA)
    assert pq.read_metadata(result.path).num_rows == 10


def test_transform_file_fails_quality_gate(settings):
    raw_path = settings.data_dir / "raw.parquet"
    records = [trip(), trip(trip_distance=-1.0), trip(trip_distance=-2.0)]
    pq.write_table(pa.Table.from_pandas(frame(*records)), raw_path)

    with pytest.raises(DataQualityError):
        transform_file(Settings(data_dir=settings.data_dir, max_reject_ratio=0.5), raw_path, PERIOD)
