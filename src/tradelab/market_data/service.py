from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
import math
from typing import Protocol
from uuid import uuid4

from tradelab.domain.backtest import InstrumentMetadata, MarketSnapshot
from tradelab.domain.backtest_types import BacktestPeriod
from tradelab.domain.market_data import MarketDataError
from tradelab.domain.strategy_tool import Candle

from .retry import DEFAULT_BUDGET_SECONDS, RequestBudget

_HISTORY_START = date(1990, 1, 1)
_JOB_DEADLINE_RESERVE_SECONDS = 1.0


class MarketDataProvider(Protocol):
    def load_candles(
        self, ticker: str, start: date, end: date, *, budget: RequestBudget
    ) -> tuple[Candle, ...]: ...


class MarketDataService:
    def __init__(
        self, provider: MarketDataProvider, instruments: Mapping[str, InstrumentMetadata],
        *, total_timeout: float = DEFAULT_BUDGET_SECONDS,
    ) -> None:
        if not math.isfinite(total_timeout) or total_timeout <= 0:
            raise ValueError("Общий таймаут ISS должен быть конечным положительным числом")
        self._provider = provider
        self._instruments = dict(instruments)
        self._total_timeout = total_timeout

    def load_snapshot(
        self, ticker: str, period: BacktestPeriod, *, warmup: int, as_of: datetime,
        deadline_at: datetime | None = None,
    ) -> MarketSnapshot:
        instrument = self._instruments.get(ticker)
        if instrument is None:
            raise MarketDataError("market_data_unavailable", "Нет настроенных метаданных инструмента")

        timeout = self._total_timeout
        if deadline_at is not None:
            job_remaining = (deadline_at - datetime.now(UTC)).total_seconds()
            if job_remaining <= _JOB_DEADLINE_RESERVE_SECONDS:
                raise MarketDataError(
                    "market_data_unavailable", "В сроке Job не остаётся времени на загрузку и сохранение ошибки"
                )
            timeout = min(timeout, job_remaining - _JOB_DEADLINE_RESERVE_SECONDS)
        budget = RequestBudget.start(timeout)
        bars = self._closed_bars(ticker, period.start, period.end, as_of, budget)
        history: list[Candle] = []
        boundary = period.start
        step = max(30, 2 * warmup)
        while len(history) < warmup and boundary > _HISTORY_START:
            start = boundary - timedelta(days=min(step, (boundary - _HISTORY_START).days))
            earlier = self._closed_bars(ticker, start, boundary - timedelta(days=1), as_of, budget)
            history = earlier + history
            boundary = start
            step *= 2
        if warmup:
            bars = history[-warmup:] + bars
        return MarketSnapshot(str(uuid4()), instrument, tuple(bars))

    def _closed_bars(
        self, ticker: str, start: date, end: date, as_of: datetime, budget: RequestBudget
    ) -> list[Candle]:
        candles = self._provider.load_candles(ticker, start, end, budget=budget)
        for bar in candles:
            if not (0 < bar.low <= min(bar.open, bar.close) <= max(bar.open, bar.close) <= bar.high):
                raise MarketDataError(
                    "invalid_market_data", f"Некорректные цены OHLC за {bar.trading_date.isoformat()}"
                )
        return [bar for bar in candles if bar.close_time <= as_of]
