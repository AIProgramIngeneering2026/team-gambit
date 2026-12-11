import json
import math
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from tradelab.domain.market_data import MarketDataError
from tradelab.domain.strategy_tool import Candle


_MOSCOW = timezone(timedelta(hours=3))
_FIELDS = ("begin", "end", "open", "high", "low", "close", "volume")
_MAX_PAGE_BYTES = 1_048_576


def _decimal(value: object) -> Decimal:
    if type(value) not in (int, Decimal):
        raise ValueError("Ожидалось число")
    number = Decimal(value)
    if not number.is_finite():
        raise ValueError("Ожидалось конечное число")
    return number


def _time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    return parsed.replace(tzinfo=_MOSCOW) if parsed.tzinfo is None else parsed.astimezone(_MOSCOW)


def _read_page(payload: bytes) -> list[Candle]:
    try:
        table = json.loads(payload, parse_float=Decimal)["candles"]
        columns, rows = table["columns"], table["data"]
        if (
            not isinstance(columns, list)
            or any(not isinstance(column, str) for column in columns)
            or len(set(columns)) != len(columns)
            or not isinstance(rows, list)
        ):
            raise ValueError("Некорректная структура таблицы")
        begin, end, *numbers = (columns.index(field) for field in _FIELDS)
        bars = []
        for row in rows:
            if not isinstance(row, list) or len(row) != len(columns):
                raise ValueError("Строка не соответствует колонкам")
            opened, closed = _time(row[begin]), _time(row[end])
            if opened >= closed:
                raise ValueError("Некорректный интервал свечи")
            bars.append(Candle(opened.date(), opened, closed, *(_decimal(row[index]) for index in numbers)))
        return bars
    except (ValueError, KeyError, TypeError, OverflowError) as error:
        raise MarketDataError("invalid_market_data", "Некорректный формат свечей ISS") from error


class MoexCandleProvider:
    def __init__(self, base_url: str = "https://iss.moex.com", timeout: float = 5.0) -> None:
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("Таймаут ISS должен быть конечным положительным числом")
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def load_candles(self, ticker: str, start: date, end: date) -> tuple[Candle, ...]:
        path = f"/iss/engines/stock/markets/shares/securities/{quote(ticker, safe='')}/candles.json"
        by_date: dict[date, Candle] = {}
        while True:
            query = urlencode({
                "interval": 24, "from": start.isoformat(), "till": f"{end.isoformat()} 23:59:59",
                "start": len(by_date),
            })
            page = _read_page(self._get(f"{self.base_url}{path}?{query}"))
            if not page:
                return tuple(by_date[day] for day in sorted(by_date))
            for candle in page:
                day = candle.trading_date
                if day in by_date or not start <= day <= end:
                    raise MarketDataError("invalid_market_data", "ISS вернул дубль или свечу вне диапазона")
                by_date[day] = candle

    def _get(self, url: str) -> bytes:
        request = Request(url, headers={"Accept": "application/json"})
        try:
            with urlopen(request, timeout=self.timeout) as response:
                if response.status != 200:
                    raise MarketDataError("invalid_market_data", f"Неожиданный статус ISS: {response.status}")
                payload = response.read(_MAX_PAGE_BYTES + 1)
        except HTTPError as error:
            error.close()
            code = "market_data_unavailable" if error.code == 429 or error.code >= 500 else "invalid_market_data"
            raise MarketDataError(code, f"ISS вернул HTTP {error.code}") from error
        except (URLError, OSError, HTTPException) as error:
            raise MarketDataError("market_data_unavailable", "Нет ответа от ISS") from error
        if len(payload) > _MAX_PAGE_BYTES:
            raise MarketDataError("invalid_market_data", "Ответ ISS превышает допустимый размер")
        return payload
