"""Runtime settings, read from environment variables with local-friendly defaults."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    data_dir: Path = field(default_factory=lambda: Path(_env("TAXI_DATA_DIR", "data")))
    trip_data_base_url: str = field(
        default_factory=lambda: _env("TAXI_TRIP_DATA_BASE_URL", "https://d37ci6vzurychx.cloudfront.net/trip-data")
    )
    zone_lookup_url: str = field(
        default_factory=lambda: _env(
            "TAXI_ZONE_LOOKUP_URL", "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
        )
    )
    # Rows per Arrow record batch: bounds memory use regardless of file size.
    batch_size: int = field(default_factory=lambda: int(_env("TAXI_BATCH_SIZE", "250000")))
    # Quality gate: fail the run if more than this share of rows is rejected.
    max_reject_ratio: float = field(default_factory=lambda: float(_env("TAXI_MAX_REJECT_RATIO", "0.10")))
    # Trips longer than this are treated as meter errors.
    max_trip_hours: float = field(default_factory=lambda: float(_env("TAXI_MAX_TRIP_HOURS", "6")))
    max_trip_miles: float = field(default_factory=lambda: float(_env("TAXI_MAX_TRIP_MILES", "200")))
    # Used only by the CLI; inside Airflow the connection comes from the Airflow connection store.
    dw_dsn: str = field(
        default_factory=lambda: _env(
            "TAXI_DW_DSN", "postgresql://etl_user:etl_password@localhost:5433/taxi_dw"
        )
    )

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def processed_dir(self) -> Path:
        return self.data_dir / "processed"

    @property
    def zone_lookup_path(self) -> Path:
        return self.raw_dir / "taxi_zone_lookup.csv"


def get_settings() -> Settings:
    return Settings()
