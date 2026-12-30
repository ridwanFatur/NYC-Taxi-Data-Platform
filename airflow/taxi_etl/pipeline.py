"""Pipeline steps: each one is audited and returns a small JSON-serialisable dict.

Both the Airflow DAG and the CLI call these, so orchestration code stays
free of business logic and the logic stays free of orchestration code.
"""

from __future__ import annotations

from pathlib import Path

from taxi_etl import extract, load, quality, transform
from taxi_etl.audit import ConnectionFactory, audited_step
from taxi_etl.config import Settings
from taxi_etl.period import Period


def run_extract(settings: Settings, connect: ConnectionFactory, run_id: str, period: Period) -> dict:
    with audited_step(connect, run_id, "extract", period.source_file) as step:
        raw = extract.extract_trip_file(settings, period)
        step.rows_out = raw.num_rows
        step.details = {"path": str(raw.path), "size_bytes": raw.size_bytes}
    return {"path": str(raw.path), "num_rows": raw.num_rows}


def run_load_zones(settings: Settings, connect: ConnectionFactory, run_id: str) -> dict:
    with audited_step(connect, run_id, "load_dim_location", "taxi_zone_lookup.csv") as step:
        csv_path = extract.extract_zone_lookup(settings)
        conn = connect()
        try:
            step.rows_out = load.load_zone_lookup(conn, csv_path)
        finally:
            conn.close()
    return {"rows_upserted": step.rows_out}


def run_transform(settings: Settings, connect: ConnectionFactory, run_id: str, period: Period,
                  raw_path: str) -> dict:
    with audited_step(connect, run_id, "transform", period.source_file) as step:
        result = transform.transform_file(settings, Path(raw_path), period)
        step.rows_in, step.rows_out, step.rows_rejected = result.rows_in, result.rows_out, result.rows_rejected
        step.details = {"rejected_by_rule": dict(result.rejected), "reject_ratio": round(result.reject_ratio, 4)}
    return {"path": str(result.path), "rows_in": result.rows_in, "rows_out": result.rows_out,
            "rows_rejected": result.rows_rejected}


def run_load(settings: Settings, connect: ConnectionFactory, run_id: str, period: Period,
             processed_path: str) -> dict:
    with audited_step(connect, run_id, "load_fact", period.source_file) as step:
        conn = connect()
        try:
            result = load.load_fact_month(conn, Path(processed_path), period, run_id, settings.batch_size)
        finally:
            conn.close()
        step.rows_in, step.rows_out = result.rows_staged, result.rows_inserted
        step.details = {"rows_replaced": result.rows_deleted}
    return {"rows_inserted": result.rows_inserted, "rows_replaced": result.rows_deleted}


def run_quality_checks(connect: ConnectionFactory, run_id: str, period: Period, expected_rows: int) -> dict:
    with audited_step(connect, run_id, "data_quality", period.source_file) as step:
        conn = connect()
        try:
            results = quality.run_quality_checks(conn, period, expected_rows)
        finally:
            conn.close()
        step.details = results
    return results
