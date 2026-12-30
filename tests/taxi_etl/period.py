"""The unit of work of the pipeline: one calendar month of trip data."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime

_MONTH_RE = re.compile(r"^(\d{4})-(\d{2})$")


@dataclass(frozen=True)
class Period:
    year: int
    month: int

    @classmethod
    def parse(cls, value: str) -> "Period":
        """Parse ``'YYYY-MM'``."""
        match = _MONTH_RE.match(value.strip())
        if not match:
            raise ValueError(f"Expected a month as YYYY-MM, got {value!r}")
        year, month = int(match.group(1)), int(match.group(2))
        if not 1 <= month <= 12:
            raise ValueError(f"Invalid month in {value!r}")
        return cls(year, month)

    @property
    def label(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"

    @property
    def start(self) -> datetime:
        return datetime(self.year, self.month, 1)

    @property
    def end(self) -> datetime:
        """Exclusive upper bound (first instant of the next month)."""
        return datetime(self.year + self.month // 12, self.month % 12 + 1, 1)

    @property
    def source_file(self) -> str:
        return f"yellow_tripdata_{self.label}.parquet"
