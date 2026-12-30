"""Post-load data quality checks on the warehouse.

Each check is a SQL query returning a single number plus a rule for what
counts as a pass. Hard failures raise; soft ones are only logged as warnings.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from taxi_etl.logging_utils import get_logger
from taxi_etl.period import Period

log = get_logger(__name__)


class DataQualityCheckError(Exception):
    pass


@dataclass(frozen=True)
class Check:
    name: str
    sql: str
    passes: Callable[[float, int], bool]  # (observed value, expected fact rows) -> ok?
    hard: bool = True


CHECKS = [
    Check(
        "row_count_matches_load",
        "SELECT COUNT(*) FROM dw.fact_taxi_trips WHERE source_file = %(source_file)s",
        lambda value, expected: value == expected,
    ),
    Check(
        "pickups_within_period",
        """SELECT COUNT(*) FROM dw.fact_taxi_trips
           WHERE source_file = %(source_file)s
             AND (pickup_datetime < %(start)s OR pickup_datetime >= %(end)s)""",
        lambda value, _: value == 0,
    ),
    Check(
        "no_negative_amounts",
        "SELECT COUNT(*) FROM dw.fact_taxi_trips WHERE source_file = %(source_file)s AND total_amount < 0",
        lambda value, _: value == 0,
    ),
    Check(
        # Soft: a rising share of unknown zones hints at a new zone map, not a broken load.
        "unknown_pickup_zone_share_below_5pct",
        """SELECT COALESCE(AVG((pickup_location_key IN (264, 265))::INT), 0)
           FROM dw.fact_taxi_trips WHERE source_file = %(source_file)s""",
        lambda value, _: value < 0.05,
        hard=False,
    ),
]


def run_quality_checks(conn, period: Period, expected_rows: int) -> dict[str, dict]:
    params = {"source_file": period.source_file, "start": period.start, "end": period.end}
    results: dict[str, dict] = {}
    with conn, conn.cursor() as cur:
        for check in CHECKS:
            cur.execute(check.sql, params)
            value = float(cur.fetchone()[0])
            ok = check.passes(value, expected_rows)
            results[check.name] = {"value": value, "passed": ok, "hard": check.hard}
            level = log.info if ok else (log.error if check.hard else log.warning)
            level("quality check evaluated", extra={"event": "dq_check", "check": check.name,
                                                    "value": value, "passed": ok, "hard": check.hard})

    failed = [name for name, r in results.items() if r["hard"] and not r["passed"]]
    if failed:
        raise DataQualityCheckError(f"hard data quality checks failed for {period.source_file}: {failed}")
    return results
