from datetime import date
import re
from uuid import UUID

from tradelab.domain.backtest_types import BacktestPeriod

from .errors import APIError


def invalid(field, reason):
    raise APIError("invalid_params", "Неверные параметры запроса", {"field": field, "reason": reason})


def create_arguments(body):
    allowed = ("ticker", "strategy", "period", "params", "initial_capital", "commission_rate", "snapshot_id")
    for field in body:
        if field not in allowed:
            invalid(field, "unknown_field")
    for field in ("ticker", "strategy", "period"):
        if field not in body:
            invalid(field, "required")
    for field in ("ticker", "strategy", "initial_capital", "commission_rate", "snapshot_id"):
        if field in body and not isinstance(body[field], str):
            invalid(field, "wrong_type")
    if "params" in body and not isinstance(body["params"], dict):
        invalid("params", "wrong_type")
    if "params" in body and len(body["params"]) > 20:
        invalid("params", "too_many")
    period = body["period"]
    if not isinstance(period, dict):
        invalid("period", "wrong_type")
    for field in period:
        if field not in ("start", "end"):
            invalid(f"period.{field}", "unknown_field")
    parsed = {}
    for field in ("start", "end"):
        if field not in period:
            invalid(f"period.{field}", "required")
        value = period[field]
        if not isinstance(value, str):
            invalid(f"period.{field}", "wrong_type")
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value) is None:
            invalid(f"period.{field}", "invalid_format")
        try:
            parsed[field] = date.fromisoformat(value)
        except ValueError:
            invalid(f"period.{field}", "invalid_format")
    if "snapshot_id" in body:
        try:
            UUID(body["snapshot_id"])
        except ValueError:
            invalid("snapshot_id", "invalid_format")
    arguments = {key: value for key, value in body.items() if key not in ("period", "snapshot_id")}
    arguments["period"] = BacktestPeriod(**parsed)
    return arguments
