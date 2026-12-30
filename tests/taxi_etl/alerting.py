"""Airflow callbacks: structured alert logs, plus an optional webhook (Slack/Teams/etc.).

Set ``ALERT_WEBHOOK_URL`` to post alerts to a chat channel; without it alerts
are still emitted as ERROR-level JSON log lines that any log shipper can match on
(``"event": "airflow_task_failed"``).
"""

from __future__ import annotations

import os
from typing import Any

import requests

from taxi_etl.logging_utils import get_logger

log = get_logger("taxi_etl.alerts")


def _post_webhook(text: str) -> None:
    url = os.environ.get("ALERT_WEBHOOK_URL")
    if not url:
        return
    try:
        requests.post(url, json={"text": text}, timeout=10).raise_for_status()
    except requests.RequestException:
        log.warning("alert webhook delivery failed", extra={"event": "alert_webhook_failed"}, exc_info=True)


def _task_context(context: dict[str, Any]) -> dict[str, Any]:
    ti = context.get("task_instance") or context.get("ti")
    return {
        "dag_id": getattr(ti, "dag_id", None),
        "task_id": getattr(ti, "task_id", None),
        "run_id": context.get("run_id"),
        "try_number": getattr(ti, "try_number", None),
        "max_tries": getattr(ti, "max_tries", None),
    }


def on_task_failure(context: dict[str, Any]) -> None:
    info = _task_context(context)
    error = repr(context.get("exception"))
    log.error("airflow task failed", extra={"event": "airflow_task_failed", **info, "error": error})
    _post_webhook(f":red_circle: {info['dag_id']}.{info['task_id']} failed (run {info['run_id']}): {error}")


def on_task_retry(context: dict[str, Any]) -> None:
    info = _task_context(context)
    log.warning("airflow task retrying", extra={"event": "airflow_task_retry", **info,
                                                "error": repr(context.get("exception"))})


def on_dag_success(context: dict[str, Any]) -> None:
    dag_run = context.get("dag_run")
    log.info("dag run succeeded", extra={"event": "airflow_dag_success",
                                         "dag_id": getattr(dag_run, "dag_id", None),
                                         "run_id": getattr(dag_run, "run_id", None)})


def on_dag_failure(context: dict[str, Any]) -> None:
    dag_run = context.get("dag_run")
    info = {"dag_id": getattr(dag_run, "dag_id", None), "run_id": getattr(dag_run, "run_id", None),
            "reason": context.get("reason")}
    log.error("dag run failed", extra={"event": "airflow_dag_failed", **info})
    _post_webhook(f":rotating_light: DAG {info['dag_id']} run {info['run_id']} failed ({info['reason']})")
