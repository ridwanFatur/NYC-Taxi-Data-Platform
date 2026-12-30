"""Transform: clean raw TLC records and conform them to the warehouse layout.

The cleaning rules live in ``clean_trips`` (a pure DataFrame -> DataFrame
function, unit-tested in ``tests/``). ``transform_file`` streams a whole month
through it in record batches so memory stays flat regardless of file size.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from taxi_etl.config import Settings
from taxi_etl.logging_utils import get_logger
from taxi_etl.period import Period

log = get_logger(__name__)

# Default codes used when the source value is missing (see the dim seeds in schema.sql).
UNKNOWN_VENDOR = 0
UNKNOWN_RATE_CODE = 99
UNKNOWN_PAYMENT_TYPE = 5
UNKNOWN_LOCATION = 264

MONEY_COLUMNS = [
    "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "congestion_surcharge", "airport_fee", "total_amount",
]

# Layout of the cleaned Parquet file; also the column order the loader COPYs.
OUTPUT_SCHEMA = pa.schema([
    ("pickup_datetime", pa.timestamp("us")),
    ("dropoff_datetime", pa.timestamp("us")),
    ("vendor_id", pa.int16()),
    ("rate_code_id", pa.int16()),
    ("payment_type", pa.int16()),
    ("pu_location_id", pa.int16()),
    ("do_location_id", pa.int16()),
    ("store_and_fwd_flag", pa.bool_()),
    ("passenger_count", pa.int16()),
    ("trip_distance_miles", pa.float64()),
    ("trip_duration_minutes", pa.float64()),
    *[(name, pa.float64()) for name in MONEY_COLUMNS],
])

# A trip is a duplicate if all of these match another row.
_DEDUP_KEY = ["vendorid", "tpep_pickup_datetime", "tpep_dropoff_datetime",
              "pulocationid", "dolocationid", "trip_distance", "total_amount"]


class DataQualityError(Exception):
    """The share of rejected rows exceeds the configured threshold."""


@dataclass
class TransformResult:
    path: Path
    rows_in: int = 0
    rows_out: int = 0
    rejected: Counter = field(default_factory=Counter)

    @property
    def rows_rejected(self) -> int:
        return sum(self.rejected.values())

    @property
    def reject_ratio(self) -> float:
        return self.rows_rejected / self.rows_in if self.rows_in else 0.0


def _rejection_rules(period: Period, settings: Settings) -> list[tuple[str, Callable[[pd.DataFrame], pd.Series]]]:
    """Ordered (reason, predicate) pairs; a row is rejected by the first rule it matches."""
    max_minutes = settings.max_trip_hours * 60

    def duration_minutes(df: pd.DataFrame) -> pd.Series:
        return (df["tpep_dropoff_datetime"] - df["tpep_pickup_datetime"]).dt.total_seconds() / 60

    return [
        ("missing_timestamp",
         lambda df: df["tpep_pickup_datetime"].isna() | df["tpep_dropoff_datetime"].isna()),
        # TLC files contain stray records from other months/years (meter clock errors).
        ("pickup_outside_period",
         lambda df: (df["tpep_pickup_datetime"] < period.start) | (df["tpep_pickup_datetime"] >= period.end)),
        ("non_positive_or_excessive_duration",
         lambda df: (duration_minutes(df) <= 0) | (duration_minutes(df) > max_minutes)),
        ("invalid_distance",
         lambda df: df["trip_distance"].isna() | (df["trip_distance"] < 0)
                    | (df["trip_distance"] > settings.max_trip_miles)),
        # Negative amounts are refunds/voids in the TLC feed, not trips.
        ("negative_or_missing_amount",
         lambda df: df["fare_amount"].isna() | df["total_amount"].isna()
                    | (df["fare_amount"] < 0) | (df["total_amount"] < 0)),
        ("duplicate",
         lambda df: df.duplicated(subset=_DEDUP_KEY, keep="first")),
    ]


def clean_trips(raw: pd.DataFrame, period: Period, settings: Settings) -> tuple[pd.DataFrame, Counter]:
    """Apply rejection rules, fill unknown codes and conform types.

    Returns the cleaned frame (columns = ``OUTPUT_SCHEMA``) and a Counter of
    rejected rows per rule.
    """
    df = raw.rename(columns=str.lower)
    if "airport_fee" not in df.columns:  # absent in some historic months
        df["airport_fee"] = None
    rejected: Counter = Counter()

    for reason, predicate in _rejection_rules(period, settings):
        mask = predicate(df).fillna(False).astype(bool)
        if mask.any():
            rejected[reason] += int(mask.sum())
            df = df.loc[~mask]

    duration = (df["tpep_dropoff_datetime"] - df["tpep_pickup_datetime"]).dt.total_seconds() / 60
    passengers = pd.to_numeric(df["passenger_count"], errors="coerce").round()

    out = pd.DataFrame({
        "pickup_datetime": df["tpep_pickup_datetime"],
        "dropoff_datetime": df["tpep_dropoff_datetime"],
        "vendor_id": df["vendorid"].fillna(UNKNOWN_VENDOR).astype("int16"),
        "rate_code_id": df["ratecodeid"].fillna(UNKNOWN_RATE_CODE).astype("int16"),
        "payment_type": df["payment_type"].fillna(UNKNOWN_PAYMENT_TYPE).astype("int16"),
        "pu_location_id": df["pulocationid"].fillna(UNKNOWN_LOCATION).astype("int16"),
        "do_location_id": df["dolocationid"].fillna(UNKNOWN_LOCATION).astype("int16"),
        "store_and_fwd_flag": df["store_and_fwd_flag"].map({"Y": True, "N": False}).astype("boolean"),
        # 0 passengers is a driver-entered placeholder, not a fact: store as unknown.
        "passenger_count": passengers.where(passengers > 0).astype("Int16"),
        "trip_distance_miles": df["trip_distance"].round(2),
        "trip_duration_minutes": duration.round(2),
    })
    for column in MONEY_COLUMNS:
        out[column] = pd.to_numeric(df[column], errors="coerce").round(2)

    return out.reset_index(drop=True), rejected


def transform_file(settings: Settings, raw_path: Path, period: Period) -> TransformResult:
    """Stream ``raw_path`` through ``clean_trips`` into a cleaned Parquet file."""
    settings.processed_dir.mkdir(parents=True, exist_ok=True)
    target = settings.processed_dir / f"{period.source_file.removesuffix('.parquet')}.clean.parquet"
    tmp = target.with_suffix(".parquet.part")
    result = TransformResult(path=target)

    source = pq.ParquetFile(raw_path)
    with pq.ParquetWriter(tmp, OUTPUT_SCHEMA, compression="zstd") as writer:
        for batch_no, batch in enumerate(source.iter_batches(batch_size=settings.batch_size)):
            cleaned, rejected = clean_trips(batch.to_pandas(), period, settings)
            writer.write_table(pa.Table.from_pandas(cleaned, schema=OUTPUT_SCHEMA, preserve_index=False))
            result.rows_in += batch.num_rows
            result.rows_out += len(cleaned)
            result.rejected.update(rejected)
            log.debug("batch transformed", extra={"event": "transform_batch", "batch": batch_no,
                                                  "rows_in": batch.num_rows, "rows_out": len(cleaned)})
    tmp.replace(target)

    log.info("rejection summary", extra={"event": "transform_rejections", "source_file": period.source_file,
                                         "reject_ratio": round(result.reject_ratio, 4),
                                         "rejected_by_rule": dict(result.rejected)})
    if result.reject_ratio > settings.max_reject_ratio:
        raise DataQualityError(
            f"{result.rows_rejected:,} of {result.rows_in:,} rows rejected "
            f"({result.reject_ratio:.1%} > threshold {settings.max_reject_ratio:.1%}): {dict(result.rejected)}"
        )
    return result
