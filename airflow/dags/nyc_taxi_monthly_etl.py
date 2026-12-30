"""
### NYC Yellow Taxi - monthly batch ETL

One DAG run = one month of TLC Yellow Taxi trips (the run's data interval).

```
create_schema ─┬─> resolve_period ─> wait_for_source_file ─> extract ─> transform ─┐
               └─> load_dim_location ───────────────────────────────────────────────┴─> load_fact
                                     ─> data_quality_checks ─> refresh_marts ─> log_run_summary
```

* **Backfill**: `catchup=True` over `TAXI_START_MONTH`..`TAXI_END_MONTH` (default 2023-01..2023-02).
* **Manual run**: trigger with param `month=YYYY-MM` to (re)load any month.
* **Idempotent**: every task can be re-run; the fact load replaces the month atomically.
* **Monitoring**: JSON logs per step, `etl_audit.pipeline_runs`, retry + failure callbacks.
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum
import psycopg2
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

from taxi_etl import extract, pipeline
from taxi_etl.alerting import on_dag_failure, on_dag_success, on_task_failure, on_task_retry
from taxi_etl.config import get_settings
from taxi_etl.logging_utils import get_logger
from taxi_etl.period import Period

DW_CONN_ID = "taxi_dw"
START_MONTH = Period.parse(os.environ.get("TAXI_START_MONTH", "2023-01"))
END_MONTH = Period.parse(os.environ.get("TAXI_END_MONTH", "2023-02"))

log = get_logger("taxi_etl.dag")


def _connect():
    """Connection factory handed to the ETL; credentials live in the Airflow connection store.

    Built explicitly with psycopg2 (which the ETL's COPY/execute_values code targets)
    because recent Postgres hooks may return a psycopg 3 connection instead.
    """
    conn = PostgresHook.get_connection(DW_CONN_ID)
    return psycopg2.connect(host=conn.host, port=conn.port or 5432, user=conn.login,
                            password=conn.password, dbname=conn.schema)


def _run_id() -> str:
    return get_current_context()["run_id"]


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": on_task_failure,
    "on_retry_callback": on_task_retry,
}


@dag(
    dag_id="nyc_taxi_monthly_etl",
    description="Download, clean and load NYC Yellow Taxi trips into the Postgres star schema",
    doc_md=__doc__,
    # Data-interval timetable: the run for January has interval [Jan 1, Feb 1) and fires on Feb 1.
    # Intervals start at midnight on the 1st, so end_date (= 1st of END_MONTH) includes END_MONTH.
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=pendulum.datetime(START_MONTH.year, START_MONTH.month, 1, tz="UTC"),
    end_date=pendulum.datetime(END_MONTH.year, END_MONTH.month, 1, tz="UTC"),
    catchup=True,
    max_active_runs=1,  # months load sequentially; keeps the warehouse load predictable
    default_args=DEFAULT_ARGS,
    params={
        "month": Param(None, type=["null", "string"], pattern=r"^\d{4}-\d{2}$",
                       description="Optional YYYY-MM override; defaults to the run's data interval"),
    },
    template_searchpath=["/opt/airflow/sql"],
    on_success_callback=on_dag_success,
    on_failure_callback=on_dag_failure,
    tags=["nyc-taxi", "batch", "star-schema"],
)
def nyc_taxi_monthly_etl():
    settings = get_settings()

    create_schema = SQLExecuteQueryOperator(
        task_id="create_schema",
        conn_id=DW_CONN_ID,
        sql=["schema.sql", "marts.sql"],
        do_xcom_push=False,
    )

    @task
    def resolve_period() -> str:
        context = get_current_context()
        override = context["params"].get("month")
        if override:
            return Period.parse(override).label
        interval_start = context.get("data_interval_start")
        if interval_start is None:
            raise ValueError("Run has no data interval; trigger it with the 'month' param (YYYY-MM)")
        return f"{interval_start.year:04d}-{interval_start.month:02d}"

    # TLC publishes with a ~2 month lag; reschedule mode frees the worker slot between pokes.
    @task.sensor(poke_interval=timedelta(minutes=30), timeout=timedelta(days=3), mode="reschedule")
    def wait_for_source_file(month: str) -> bool:
        return extract.is_source_available(settings, Period.parse(month))

    @task
    def extract_trips(month: str) -> dict:
        return pipeline.run_extract(settings, _connect, _run_id(), Period.parse(month))

    @task
    def load_dim_location() -> dict:
        return pipeline.run_load_zones(settings, _connect, _run_id())

    @task
    def transform_trips(month: str, raw: dict) -> dict:
        return pipeline.run_transform(settings, _connect, _run_id(), Period.parse(month), raw["path"])

    @task
    def load_fact(month: str, clean: dict) -> dict:
        return pipeline.run_load(settings, _connect, _run_id(), Period.parse(month), clean["path"])

    @task(retries=0)  # a failed check is a data problem: retrying cannot fix it
    def data_quality_checks(month: str, loaded: dict) -> dict:
        return pipeline.run_quality_checks(_connect, _run_id(), Period.parse(month), loaded["rows_inserted"])

    refresh_marts = SQLExecuteQueryOperator(
        task_id="refresh_marts",
        conn_id=DW_CONN_ID,
        sql="refresh_marts.sql",
        do_xcom_push=False,
    )

    @task
    def log_run_summary(month: str) -> None:
        """Emit one structured 'pipeline_end' record with start/end times and per-step row counts."""
        context = get_current_context()
        hook = PostgresHook(postgres_conn_id=DW_CONN_ID)
        steps = hook.get_records(
            """SELECT step_name, status, duration_seconds, rows_in, rows_out, rows_rejected
               FROM etl_audit.pipeline_runs WHERE run_id = %s ORDER BY started_at""",
            parameters=(context["run_id"],),
        )
        started = context["dag_run"].start_date
        log.info("pipeline finished", extra={
            "event": "pipeline_end",
            "run_id": context["run_id"],
            "month": month,
            "pipeline_started_at": started,
            "pipeline_finished_at": pendulum.now("UTC"),
            "pipeline_duration_seconds": round((pendulum.now("UTC") - started).total_seconds(), 1) if started else None,
            "steps": [dict(zip(("step", "status", "seconds", "rows_in", "rows_out", "rows_rejected"), row))
                      for row in steps],
        })

    month = resolve_period()
    zones = load_dim_location()
    raw = extract_trips(month)
    clean = transform_trips(month, raw)
    loaded = load_fact(month, clean)
    checks = data_quality_checks(month, loaded)

    create_schema >> [month, zones]
    wait_for_source_file(month) >> raw
    zones >> loaded
    checks >> refresh_marts >> log_run_summary(month)


nyc_taxi_monthly_etl()
