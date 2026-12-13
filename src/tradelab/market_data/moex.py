import json
import math
import socket
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from http.client import HTTPConnection, HTTPException, HTTPSConnection, IncompleteRead
from ssl import SSLError
from threading import Event, Thread, Timer
from time import monotonic
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit, urlunsplit
from urllib.request import Request

from tradelab.domain.market_data import MarketDataError
from tradelab.domain.strategy_tool import Candle

from .retry import IssTemporaryError, RequestBudget, request_with_retries


_MOSCOW = timezone(timedelta(hours=3))
_FIELDS = ("begin", "end", "open", "high", "low", "close", "volume")
_MAX_PAGE_BYTES = 1_048_576
_TEMPORARY_STATUSES = frozenset({408, 429, 500, 502, 503, 504})


def _abort_connection(connection: HTTPConnection, response_sockets: list) -> None:
    sock = connection.sock or (response_sockets[0] if response_sockets else None)
    if sock is not None:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
    connection.close()


def _resolve_host(host: str, port: int, timeout: float):
    finished = Event()
    resolved = []
    errors = []

    def resolve() -> None:
        try:
            resolved.append(socket.getaddrinfo(host, port, type=socket.SOCK_STREAM))
        except Exception as error:
            errors.append(error)
        finally:
            finished.set()

    resolver = Thread(target=resolve, daemon=True)
    resolver.start()
    if not finished.wait(timeout):
        raise TimeoutError("Истёк таймаут разрешения имени ISS")
    resolver.join()
    if errors:
        raise errors[0]
    if not resolved or not resolved[0]:
        raise OSError("DNS не вернул адреса ISS")
    return resolved[0]


class _ResolvedConnectionMixin:
    def __init__(self, host: str, port: int, *, addresses, deadline: float) -> None:
        self._addresses = addresses
        self._deadline = deadline
        super().__init__(host, port=port, timeout=self._remaining())

    def _remaining(self) -> float:
        remaining = self._deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("Истёк таймаут соединения с ISS")
        return remaining

    def connect(self) -> None:
        last_error = None
        for family, socktype, proto, _, address in self._addresses:
            sock = socket.socket(family, socktype, proto)
            self.sock = sock
            try:
                sock.settimeout(self._remaining())
                sock.connect(address)
                return
            except OSError as error:
                last_error = error
                self.sock = None
                sock.close()
        if last_error is not None:
            raise last_error
        raise OSError("DNS не вернул адреса ISS")


class _ResolvedHTTPConnection(_ResolvedConnectionMixin, HTTPConnection):
    pass


class _ResolvedHTTPSConnection(_ResolvedConnectionMixin, HTTPSConnection):
    def connect(self) -> None:
        super().connect()
        self.sock.settimeout(self._remaining())
        self.sock = self._context.wrap_socket(self.sock, server_hostname=self.host)


class _ConnectionResponse:
    def __init__(self, response, connection: HTTPConnection, timer: Timer) -> None:
        self._response = response
        self._connection = connection
        self._timer = timer

    def __getattr__(self, name):
        return getattr(self._response, name)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def close(self) -> None:
        self._timer.cancel()
        try:
            self._response.close()
        finally:
            self._connection.close()
            self._timer.join()


def _open_url(request: Request, *, timeout: float) -> _ConnectionResponse:
    parsed = urlsplit(request.full_url)
    if parsed.scheme not in {"http", "https"} or parsed.hostname is None:
        raise ValueError("Адрес ISS должен использовать HTTP или HTTPS")
    deadline = monotonic() + timeout
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError("Истёк таймаут соединения с ISS")
    addresses = _resolve_host(parsed.hostname, port, remaining)
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError("Истёк таймаут соединения с ISS")
    connection_type = _ResolvedHTTPSConnection if parsed.scheme == "https" else _ResolvedHTTPConnection
    connection = connection_type(parsed.hostname, port=port, addresses=addresses, deadline=deadline)
    response_sockets = []
    timer = Timer(remaining, _abort_connection, args=(connection, response_sockets))
    timer.daemon = True
    timer.start()
    try:
        path = urlunsplit(("", "", parsed.path or "/", parsed.query, ""))
        connection.request(request.get_method(), path, headers=dict(request.header_items()))
        response = connection.getresponse()
        raw = getattr(response.fp, "raw", None)
        response_socket = getattr(raw, "_sock", None)
        if response_socket is not None:
            response_sockets.append(response_socket)
    except BaseException:
        timer.cancel()
        connection.close()
        timer.join()
        raise
    return _ConnectionResponse(response, connection, timer)


def _check_status(status: int, retry_after: str | None) -> None:
    if status in _TEMPORARY_STATUSES:
        raise IssTemporaryError(f"ISS вернул HTTP {status}", status=status, retry_after=retry_after)
    if status != 200:
        raise MarketDataError("invalid_market_data", f"Неожиданный статус ISS: {status}")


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
    def __init__(
        self, base_url: str = "https://iss.moex.com", timeout: float = 5.0, *, max_attempts: int = 3
    ) -> None:
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("Таймаут ISS должен быть конечным положительным числом")
        if type(max_attempts) is not int or not 1 <= max_attempts <= 5:
            raise ValueError("Число попыток ISS должно быть целым от 1 до 5")
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.max_attempts = max_attempts

    def load_candles(
        self, ticker: str, start: date, end: date, *, budget: RequestBudget
    ) -> tuple[Candle, ...]:
        path = f"/iss/engines/stock/markets/shares/securities/{quote(ticker, safe='')}/candles.json"
        by_date: dict[date, Candle] = {}
        while True:
            query = urlencode({
                "interval": 24, "from": start.isoformat(), "till": f"{end.isoformat()} 23:59:59",
                "start": len(by_date),
            })
            url = f"{self.base_url}{path}?{query}"
            payload = request_with_retries(
                lambda timeout: self._get(url, timeout, budget),
                budget=budget,
                timeout=self.timeout,
                max_attempts=self.max_attempts,
            )
            page = _read_page(payload)
            budget.remaining()
            if not page:
                return tuple(by_date[day] for day in sorted(by_date))
            for candle in page:
                day = candle.trading_date
                if day in by_date or not start <= day <= end:
                    raise MarketDataError("invalid_market_data", "ISS вернул дубль или свечу вне диапазона")
                by_date[day] = candle

    def _get(self, url: str, timeout: float, budget: RequestBudget) -> bytes:
        attempt_budget = RequestBudget.start(timeout)

        def remaining() -> float:
            try:
                return attempt_budget.remaining()
            except MarketDataError as error:
                raise IssTemporaryError("Истёк таймаут попытки запроса ISS") from error

        request = Request(url, headers={"Accept": "application/json"})
        try:
            with _open_url(request, timeout=timeout) as response:
                _check_status(response.status, response.headers.get("Retry-After"))
                content_types = response.headers.get_all("Content-Type") or []
                if len(content_types) != 1 or content_types[0].split(";", 1)[0].strip().lower() != "application/json":
                    raise MarketDataError(
                        "invalid_market_data", "ISS не вернул единственный Content-Type application/json"
                    )
                payload = bytearray()
                while True:
                    read_timeout = remaining()
                    raw = getattr(response.fp, "raw", None)
                    sock = getattr(raw, "_sock", None)
                    if sock is not None:
                        sock.settimeout(read_timeout)
                    chunk = response.read1(min(16_384, _MAX_PAGE_BYTES + 1 - len(payload)))
                    remaining()
                    if not chunk:
                        break
                    payload.extend(chunk)
                    if len(payload) > _MAX_PAGE_BYTES:
                        raise MarketDataError("invalid_market_data", "Ответ ISS превышает допустимый размер")
                if response.length:
                    raise IssTemporaryError("Нет полного ответа от ISS")
        except HTTPError as error:
            error.close()
            _check_status(error.code, error.headers.get("Retry-After") if error.headers is not None else None)
            raise MarketDataError("invalid_market_data", "Некорректный HTTP-ответ ISS") from error
        except URLError as error:
            if isinstance(error.reason, SSLError):
                raise MarketDataError("market_data_unavailable", "Сбой TLS при обращении к ISS") from error
            raise IssTemporaryError("Нет ответа от ISS") from error
        except SSLError as error:
            raise MarketDataError("market_data_unavailable", "Сбой TLS при обращении к ISS") from error
        except (OSError, IncompleteRead) as error:
            raise IssTemporaryError("Нет полного ответа от ISS") from error
        except HTTPException as error:
            raise MarketDataError("invalid_market_data", "Некорректный HTTP-ответ ISS") from error
        budget.remaining()
        return bytes(payload)
