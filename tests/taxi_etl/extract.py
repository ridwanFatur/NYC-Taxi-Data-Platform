"""Extract: download monthly trip files and the zone lookup, and validate them."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq
import requests

from taxi_etl.config import Settings
from taxi_etl.logging_utils import get_logger
from taxi_etl.period import Period

log = get_logger(__name__)

# Columns the transform step depends on (lower-cased; TLC capitalisation varies by month).
REQUIRED_COLUMNS = frozenset({
    "vendorid", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count",
    "trip_distance", "ratecodeid", "store_and_fwd_flag", "pulocationid", "dolocationid",
    "payment_type", "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge", "airport_fee",
})

_HTTP_TIMEOUT = (10, 120)  # (connect, read) seconds


class SourceValidationError(Exception):
    """The downloaded file is unreadable or does not have the expected shape."""


@dataclass(frozen=True)
class RawFile:
    path: Path
    num_rows: int
    size_bytes: int


def source_url(settings: Settings, period: Period) -> str:
    return f"{settings.trip_data_base_url}/{period.source_file}"


def is_source_available(settings: Settings, period: Period) -> bool:
    """True if the month is already on disk or published by the TLC (HTTP HEAD)."""
    if (settings.raw_dir / period.source_file).exists():
        return True
    response = requests.head(source_url(settings, period), timeout=_HTTP_TIMEOUT, allow_redirects=True)
    log.info("source availability probed",
             extra={"event": "source_probe", "url": response.url, "status_code": response.status_code})
    return response.status_code == 200


def download(url: str, target: Path) -> Path:
    """Stream ``url`` to ``target`` atomically (write to .part, then rename)."""
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + ".part")
    with requests.get(url, stream=True, timeout=_HTTP_TIMEOUT) as response:
        response.raise_for_status()
        with open(tmp, "wb") as fh:
            for chunk in response.iter_content(chunk_size=1 << 20):
                fh.write(chunk)
    tmp.replace(target)
    log.info("file downloaded", extra={"event": "download", "url": url, "path": str(target),
                                       "size_bytes": target.stat().st_size})
    return target


def validate_trip_file(path: Path) -> int:
    """Check the Parquet footer and schema; return the row count."""
    try:
        meta = pq.ParquetFile(path)
    except Exception as exc:  # corrupt / truncated download
        raise SourceValidationError(f"{path.name} is not a readable Parquet file: {exc}") from exc
    columns = {name.lower() for name in meta.schema_arrow.names}
    missing = REQUIRED_COLUMNS - columns
    if missing:
        raise SourceValidationError(f"{path.name} is missing columns: {sorted(missing)}")
    return meta.metadata.num_rows


def extract_trip_file(settings: Settings, period: Period) -> RawFile:
    """Make sure the month's Parquet file is present locally and valid.

    Idempotent: an existing valid file (e.g. pre-fetched by notebook "01. Download Data") is reused;
    a corrupt one is deleted and downloaded again.
    """
    target = settings.raw_dir / period.source_file
    if target.exists():
        try:
            num_rows = validate_trip_file(target)
            log.info("using cached source file", extra={"event": "extract_cache_hit", "path": str(target)})
            return RawFile(target, num_rows, target.stat().st_size)
        except SourceValidationError:
            log.warning("cached file invalid, re-downloading", extra={"event": "extract_cache_invalid",
                                                                       "path": str(target)})
            target.unlink()

    download(source_url(settings, period), target)
    num_rows = validate_trip_file(target)
    return RawFile(target, num_rows, target.stat().st_size)


def extract_zone_lookup(settings: Settings) -> Path:
    target = settings.zone_lookup_path
    if not target.exists():
        download(settings.zone_lookup_url, target)
    return target
