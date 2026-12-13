from datetime import datetime
from typing import Literal, Protocol

from .backtest import MarketSnapshot
from .backtest_types import BacktestPeriod


class MarketDataError(Exception):
    def __init__(
        self, code: Literal["market_data_unavailable", "invalid_market_data"], message: str
    ) -> None:
        super().__init__(message)
        self.code = code


class MarketDataSource(Protocol):
    def load_snapshot(
        self, ticker: str, period: BacktestPeriod, *, warmup: int, as_of: datetime,
        deadline_at: datetime | None = None,
    ) -> MarketSnapshot: ...
