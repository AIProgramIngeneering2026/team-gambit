from dataclasses import asdict
from decimal import Context, Decimal, ROUND_HALF_EVEN, localcontext


def _decimal(value):
    if value is None or isinstance(value, int):
        return value
    with localcontext(Context(prec=64, rounding=ROUND_HALF_EVEN)):
        rounded = value.quantize(Decimal("0.0000000001"))
        return "0" if rounded == 0 else format(rounded.normalize(), "f")


def job_document(job):
    config = job.config
    failure = None
    if job.error:
        failure = {
            "code": job.error.code,
            "message": job.error.message,
            "retryable": job.error.code in ("market_data_unavailable", "job_timeout", "worker_lost", "internal_error"),
        }
    return {
        "id": job.id,
        "state": job.state.value,
        "ticker": config.ticker,
        "strategy": {"name": config.strategy.name, "version": config.strategy.version},
        "params": dict(config.strategy.normalized_params),
        "period": {"start": config.period.start.isoformat(), "end": config.period.end.isoformat()},
        "initial_capital": str(config.initial_capital),
        "commission_rate": str(config.commission_rate),
        "snapshot_id": job.snapshot_id,
        "rerun_of": None,
        "comparison_id": None,
        "error": failure,
        "created_at": job.created_at.isoformat(),
        "started_at": job.started_at.isoformat() if job.started_at else None,
        "finished_at": job.finished_at.isoformat() if job.finished_at else None,
        "status_history": [
            {
                "from_state": item.from_state.value if item.from_state else None,
                "to_state": item.to_state.value,
                "at": item.at.isoformat(),
                "actor": item.actor,
                "reason": item.reason,
            }
            for item in job.history
        ],
    }


def result_document(job):
    result = job.result
    return {
        "job_id": job.id,
        "snapshot_id": result.snapshot_id,
        "data_as_of": (result.data_as_of or result.equity_curve[-1].date).isoformat(),
        "strategy": {"name": result.strategy.name, "version": result.strategy.version},
        "engine_version": result.engine_version,
        "params": dict(result.strategy.normalized_params),
        "period": {"start": result.period.start.isoformat(), "end": result.period.end.isoformat()},
        "metrics": {key: _decimal(value) for key, value in asdict(result.metrics).items()},
        "final_position": result.final_position.value,
        "equity_curve": [
            {"date": item.date.isoformat(), "equity": _decimal(item.equity)} for item in result.equity_curve
        ],
        "trades": [
            {
                "side": item.side.value,
                "signal_date": item.signal_date.isoformat(),
                "execution_date": item.execution_date.isoformat(),
                "price": _decimal(item.price),
                "quantity": item.quantity,
                "commission": _decimal(item.commission),
                "reason": {"code": item.reason.code, "message": item.reason.message},
                "pnl": _decimal(item.pnl),
            }
            for item in result.trades
        ],
    }
