import math
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from time import monotonic, sleep

from tradelab.domain.market_data import MarketDataError


DEFAULT_BUDGET_SECONDS = 30.0
RETRY_PAUSE_SECONDS = 0.1
_ASCTIME_HTTP_DATE = re.compile(r"[A-Za-z]{3} [A-Za-z]{3} (?: [1-9]|[0-9]{2}) [0-9]{2}:[0-9]{2}:[0-9]{2} [0-9]{4}")


class IssTemporaryError(MarketDataError):
    def __init__(
        self, message: str, *, status: int | None = None, retry_after: str | None = None
    ) -> None:
        super().__init__("market_data_unavailable", message)
        self.status = status
        self.retry_after = retry_after


@dataclass(frozen=True)
class RequestBudget:
    deadline: float

    @classmethod
    def start(cls, seconds: float) -> "RequestBudget":
        if not math.isfinite(seconds) or seconds <= 0:
            raise ValueError("Бюджет загрузки ISS должен быть конечным положительным числом")
        return cls(monotonic() + seconds)

    def remaining(self) -> float:
        left = self.deadline - monotonic()
        if left <= 0:
            raise MarketDataError("market_data_unavailable", "Истёк бюджет загрузки данных ISS")
        return left


def _retry_after_seconds(header: str | None) -> float:
    if not header:
        return 0
    value = header.strip()
    if value.isascii() and value.isdecimal():
        return float(value)
    try:
        at = parsedate_to_datetime(value)
        if at is None:
            return 0
        if at.tzinfo is None:
            if not _ASCTIME_HTTP_DATE.fullmatch(value):
                return 0
            # HTTP использует UTC для формата asctime без явной зоны.
            at = at.replace(tzinfo=UTC)
        return max(0, (at - datetime.now(UTC)).total_seconds())
    except (ValueError, TypeError, OverflowError):
        return 0


def request_with_retries(
    send: Callable[[float], bytes],
    *,
    budget: RequestBudget,
    timeout: float,
    max_attempts: int,
) -> bytes:
    for attempt in range(1, max_attempts + 1):
        try:
            payload = send(min(timeout, budget.remaining()))
        except IssTemporaryError as error:
            if attempt == max_attempts:
                raise
            pause = max(RETRY_PAUSE_SECONDS, _retry_after_seconds(error.retry_after))
            if pause >= budget.remaining():
                raise MarketDataError(
                    "market_data_unavailable", "Повтор запроса ISS не помещается в бюджет загрузки"
                ) from error
            sleep(pause)
        else:
            budget.remaining()
            return payload
    raise ValueError("Число попыток ISS должно быть положительным")
