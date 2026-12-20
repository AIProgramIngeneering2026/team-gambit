import argparse
import json
import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from tradelab.diagnostics import configure_logging
from tradelab.domain.backtest import BacktestEngine, InstrumentMetadata
from tradelab.domain.dispatcher import Dispatcher
from tradelab.domain.job_lifecycle import JobLifecycle
from tradelab.domain.job_runner import JobRunner
from tradelab.domain.registry import Registry
from tradelab.domain.strategies import register_builtin_strategies
from tradelab.market_data.moex import MoexCandleProvider
from tradelab.market_data.retry import DEFAULT_BUDGET_SECONDS
from tradelab.market_data.service import MarketDataService
from tradelab.storage.sqlite_job_repository import SQLiteJobRepository


def _read_instruments(raw: str) -> dict[str, InstrumentMetadata]:
    values = json.loads(raw)
    if not isinstance(values, dict):
        raise ValueError("TRADELAB_INSTRUMENTS должен содержать объект тикер → метаданные")
    instruments = {}
    for ticker, value in values.items():
        if not isinstance(value, dict):
            raise ValueError(f"Некорректные метаданные инструмента {ticker}")
        currency, lot_size = value.get("currency"), value.get("lot_size")
        if not isinstance(currency, str) or not currency.strip() or type(lot_size) is not int or lot_size < 1:
            raise ValueError(f"Для {ticker} укажите currency и положительный целый lot_size")
        instruments[ticker.upper()] = InstrumentMetadata(ticker.upper(), currency, lot_size)
    return instruments


def main(argv: list[str] | None = None) -> None:
    configure_logging()
    parser = argparse.ArgumentParser(description="Выполнить один бэктест через MOEX ISS")
    parser.add_argument("--database", required=True)
    parser.add_argument("--job-id", required=True)
    args = parser.parse_args(argv)

    registry = Registry()
    register_builtin_strategies(registry)
    provider = MoexCandleProvider(
        os.environ.get("TRADELAB_MOEX_BASE_URL", "https://iss.moex.com"),
        float(os.environ.get("TRADELAB_MOEX_REQUEST_TIMEOUT", "5")),
        max_attempts=int(os.environ.get("TRADELAB_MOEX_MAX_ATTEMPTS", "3")),
    )
    instruments = _read_instruments(os.environ.get("TRADELAB_INSTRUMENTS", "{}"))
    runner = JobRunner(
        lifecycle=JobLifecycle(SQLiteJobRepository(args.database)),
        registry=registry,
        engine=BacktestEngine(Dispatcher(registry)),
        market_data=MarketDataService(
            provider,
            instruments,
            total_timeout=float(os.environ.get("TRADELAB_MOEX_TOTAL_TIMEOUT", str(DEFAULT_BUDGET_SECONDS))),
        ),
    )
    now = datetime.now(UTC)
    deadline = now + timedelta(minutes=5)
    job = runner.run(
        args.job_id, None, str(uuid4()), now, lease_expires_at=deadline, deadline_at=deadline
    )
    print(f"{job.id} {job.state.value}")


if __name__ == "__main__":
    main()
