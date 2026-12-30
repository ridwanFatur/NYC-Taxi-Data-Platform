"""Run the pipeline for one or more months without Airflow (local debugging).

    python -m taxi_etl.cli --month 2023-01 --month 2023-02

Uses ``TAXI_DW_DSN`` for the warehouse connection. Schema creation and mart
refresh are SQL files; apply them with psql (see README) or via the DAG.
"""

from __future__ import annotations

import argparse
import sys
import uuid
from functools import partial

import psycopg2

from taxi_etl import pipeline
from taxi_etl.config import get_settings
from taxi_etl.logging_utils import get_logger
from taxi_etl.period import Period

log = get_logger("taxi_etl.cli")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--month", action="append", required=True, type=Period.parse,
                        help="month to process as YYYY-MM (repeatable)")
    args = parser.parse_args(argv)

    settings = get_settings()
    connect = partial(psycopg2.connect, settings.dw_dsn)
    run_id = f"cli__{uuid.uuid4().hex[:12]}"
    log.info("pipeline started", extra={"event": "pipeline_start", "run_id": run_id,
                                        "months": [p.label for p in args.month]})
    try:
        pipeline.run_load_zones(settings, connect, run_id)
        for period in args.month:
            raw = pipeline.run_extract(settings, connect, run_id, period)
            clean = pipeline.run_transform(settings, connect, run_id, period, raw["path"])
            loaded = pipeline.run_load(settings, connect, run_id, period, clean["path"])
            pipeline.run_quality_checks(connect, run_id, period, loaded["rows_inserted"])
    except Exception:
        log.error("pipeline failed", extra={"event": "pipeline_failed", "run_id": run_id})
        return 1
    log.info("pipeline finished", extra={"event": "pipeline_end", "run_id": run_id})
    return 0


if __name__ == "__main__":
    sys.exit(main())
