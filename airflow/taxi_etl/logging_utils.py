"""Structured (JSON-lines) logging for the ETL.

Every record is a single JSON object, so logs can be grepped with ``jq`` or
shipped to Loki/ELK without parsing. Business context is attached through the
standard ``extra=`` mechanism::

    log.info("load finished", extra={"event": "load_end", "rows_loaded": 1234})
"""

from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler

# Attributes present on every LogRecord; anything else came from ``extra=``.
_RESERVED = set(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | {"message", "asctime"}


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        payload.update({k: v for k, v in vars(record).items() if k not in _RESERVED})
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def get_logger(name: str = "taxi_etl") -> logging.Logger:
    """Return a logger that writes JSON lines to stdout (and optionally a rotating file).

    stdout rather than stderr: Airflow tags captured stderr as error-level, while
    the real level is already part of each JSON record.

    Set ``TAXI_ETL_LOG_FILE`` to also persist logs, e.g. ``logs/etl/pipeline.jsonl``.
    """
    logger = logging.getLogger(name)
    if logger.handlers:  # already configured (Airflow re-imports modules per task)
        return logger

    formatter = JsonFormatter()
    stream = logging.StreamHandler(sys.stdout)
    stream.setFormatter(formatter)
    logger.addHandler(stream)

    log_file = os.environ.get("TAXI_ETL_LOG_FILE")
    if log_file:
        os.makedirs(os.path.dirname(log_file) or ".", exist_ok=True)
        file_handler = RotatingFileHandler(log_file, maxBytes=10_000_000, backupCount=5)
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    logger.setLevel(os.environ.get("TAXI_ETL_LOG_LEVEL", "INFO"))
    logger.propagate = False  # avoid duplicate lines through the root logger
    return logger
