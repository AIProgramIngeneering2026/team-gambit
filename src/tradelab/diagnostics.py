"""Структурированные события TradeLab для HTTP API и worker."""

import json
import logging
from datetime import UTC, datetime

_logger = logging.getLogger("tradelab.events")


def log_event(
    event: str,
    operation: str,
    *,
    level: int = logging.INFO,
    at: datetime | None = None,
    correlation_id: str | None = None,
    job_id: str | None = None,
    proposal_id: str | None = None,
    outcome: str | None = None,
    error_code: str | None = None,
    status: int | None = None,
) -> None:
    document = {
        "time": (at or datetime.now(UTC)).isoformat(),
        "level": logging.getLevelName(level),
        "event": event,
        "operation": operation,
        "correlation_id": correlation_id,
        "job_id": job_id,
        "proposal_id": proposal_id,
        "outcome": outcome,
        "error_code": error_code,
        "status": status,
    }
    _logger.log(level, json.dumps({key: value for key, value in document.items() if value is not None}))


def configure_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
