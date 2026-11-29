"""Версионируемое JSON-представление неизменяемого снимка Job."""

import json
from collections.abc import Mapping
from dataclasses import fields, is_dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import Enum

from tradelab.domain.backtest_types import (
    BacktestMetrics,
    BacktestPeriod,
    BacktestResult,
    EquityPoint,
    StrategySpec,
    Trade,
)
from tradelab.domain.job import BacktestJobConfig, Job, JobFailure, JobState, StateTransition
from tradelab.domain.strategy_tool import NormalizedParams, Position, Signal, SignalReason, ToolResult

_MODELS = {
    model.__name__: model
    for model in (
        Job,
        BacktestJobConfig,
        JobFailure,
        StateTransition,
        BacktestMetrics,
        BacktestPeriod,
        BacktestResult,
        EquityPoint,
        StrategySpec,
        Trade,
        SignalReason,
        ToolResult,
    )
}
_VALUES = {model.__name__: model for model in (JobState, Position, Signal, Decimal)}
_VALUES.update(datetime=datetime.fromisoformat, date=date.fromisoformat)


def _encode(value):
    if isinstance(value, Enum):
        return {"type": type(value).__name__, "value": value.value}
    if isinstance(value, (datetime, date)):
        return {"type": type(value).__name__, "value": value.isoformat()}
    if isinstance(value, Decimal):
        return {"type": "Decimal", "value": str(value)}
    if isinstance(value, NormalizedParams):
        return {"type": "NormalizedParams", "value": _encode(dict(value))}
    if is_dataclass(value):
        return {
            "type": type(value).__name__,
            "fields": {field.name: _encode(getattr(value, field.name)) for field in fields(value)},
        }
    if isinstance(value, Mapping):
        return {"type": "mapping", "value": {key: _encode(item) for key, item in value.items()}}
    if isinstance(value, (list, tuple)):
        return [_encode(item) for item in value]
    return value


def _decode(value):
    if isinstance(value, list):
        return tuple(_decode(item) for item in value)
    if not isinstance(value, dict):
        return value
    kind = value["type"]
    if kind == "mapping":
        return {key: _decode(item) for key, item in value["value"].items()}
    if kind == "NormalizedParams":
        return NormalizedParams(_decode(value["value"]))
    if kind in _VALUES:
        return _VALUES[kind](value["value"])
    return _MODELS[kind](**{key: _decode(item) for key, item in value["fields"].items()})


def dump_job(job: Job) -> str:
    return json.dumps({"version": 1, "job": _encode(job)}, ensure_ascii=False, allow_nan=False)


def load_job(payload: str) -> Job:
    document = json.loads(payload)
    if document["version"] != 1:
        raise ValueError("Неподдерживаемая версия записи Job")
    job = _decode(document["job"])
    if not isinstance(job, Job):
        raise ValueError("Запись должна содержать Job")
    return job
