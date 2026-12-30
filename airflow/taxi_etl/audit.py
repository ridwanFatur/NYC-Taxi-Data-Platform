"""Step-level run auditing: structured start/end logs + a row in etl_audit.pipeline_runs.

Usage::

    with audited_step(connect, run_id, "transform", source_file) as step:
        ...
        step.rows_in, step.rows_out = 100, 95

On success or failure the step's timing, row counts and error are logged as
JSON and upserted into the audit table. A failing audit write is logged but
never masks the real outcome of the step.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from taxi_etl.logging_utils import get_logger

log = get_logger(__name__)

ConnectionFactory = Callable[[], Any]  # returns a DB-API (psycopg2) connection

_UPSERT_SQL = """
INSERT INTO etl_audit.pipeline_runs
    (run_id, step_name, source_file, status, started_at, finished_at, duration_seconds,
     rows_in, rows_out, rows_rejected, details, error_message)
VALUES (%(run_id)s, %(step_name)s, %(source_file)s, %(status)s, %(started_at)s, %(finished_at)s,
        %(duration_seconds)s, %(rows_in)s, %(rows_out)s, %(rows_rejected)s, %(details)s, %(error_message)s)
ON CONFLICT (run_id, step_name) DO UPDATE SET
    source_file      = EXCLUDED.source_file,
    status           = EXCLUDED.status,
    started_at       = EXCLUDED.started_at,
    finished_at      = EXCLUDED.finished_at,
    duration_seconds = EXCLUDED.duration_seconds,
    rows_in          = EXCLUDED.rows_in,
    rows_out         = EXCLUDED.rows_out,
    rows_rejected    = EXCLUDED.rows_rejected,
    details          = EXCLUDED.details,
    error_message    = EXCLUDED.error_message
"""


@dataclass
class StepMetrics:
    rows_in: int | None = None
    rows_out: int | None = None
    rows_rejected: int | None = None
    details: dict[str, Any] = field(default_factory=dict)


def _write_audit_row(connect: ConnectionFactory | None, row: dict[str, Any]) -> None:
    if connect is None:
        return
    try:
        conn = connect()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(_UPSERT_SQL, {**row, "details": json.dumps(row["details"], default=str)})
        finally:
            conn.close()
    except Exception:  # noqa: BLE001 - monitoring must never break the pipeline
        log.warning("could not write audit row", extra={"event": "audit_write_failed", **row}, exc_info=True)


@contextmanager
def audited_step(
    connect: ConnectionFactory | None,
    run_id: str,
    step_name: str,
    source_file: str | None = None,
) -> Iterator[StepMetrics]:
    metrics = StepMetrics()
    started_at = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    context = {"run_id": run_id, "step": step_name, "source_file": source_file}

    log.info("step started", extra={"event": "step_start", **context})
    base_row = {
        "run_id": run_id, "step_name": step_name, "source_file": source_file, "started_at": started_at,
        "finished_at": None, "duration_seconds": None, "rows_in": None, "rows_out": None,
        "rows_rejected": None, "details": {}, "error_message": None,
    }
    _write_audit_row(connect, {**base_row, "status": "running"})

    def _finish(status: str, error: BaseException | None) -> dict[str, Any]:
        return {
            **base_row,
            "status": status,
            "finished_at": datetime.now(timezone.utc),
            "duration_seconds": round(time.perf_counter() - t0, 2),
            "rows_in": metrics.rows_in,
            "rows_out": metrics.rows_out,
            "rows_rejected": metrics.rows_rejected,
            "details": metrics.details,
            "error_message": f"{type(error).__name__}: {error}" if error else None,
        }

    try:
        yield metrics
    except BaseException as exc:
        row = _finish("failed", exc)
        log.error(
            "step failed",
            extra={"event": "step_failed", **context, "duration_seconds": row["duration_seconds"],
                   "error": row["error_message"]},
            exc_info=True,
        )
        _write_audit_row(connect, row)
        raise
    else:
        row = _finish("success", None)
        log.info(
            "step finished",
            extra={"event": "step_end", **context, "duration_seconds": row["duration_seconds"],
                   "rows_in": metrics.rows_in, "rows_out": metrics.rows_out,
                   "rows_rejected": metrics.rows_rejected, **metrics.details},
        )
        _write_audit_row(connect, row)
