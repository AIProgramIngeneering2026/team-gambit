import io
import json
import socket
import sqlite3
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from http.client import HTTPResponse
from threading import Event
from types import SimpleNamespace
from time import monotonic
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from uuid import UUID

import pytest

from iss_fake import FakeResponse, HttpFake
from test_http_api import api_request, free_port, job_body, migrate_empty_database, run_worker, running_server

from tradelab.domain.backtest import InstrumentMetadata
from tradelab.domain.backtest_types import BacktestPeriod
from tradelab.domain.instrument_catalog import InMemoryInstrumentCatalog
from tradelab.domain.job import JobState
from tradelab.domain.job_service import JobService
from tradelab.domain.market_data import MarketDataError
from tradelab.domain.registry import Registry
from tradelab.domain.strategies import register_builtin_strategies
from tradelab.market_data import moex, retry, service as service_module
from tradelab.market_data.service import MarketDataService
from tradelab.storage.migrate import migrate
from tradelab.storage.sqlite_job_repository import SQLiteJobRepository
from tradelab.worker import main


_COLUMNS = ["volume", "low", "open", "close", "high", "begin", "end"]


class IssReply(HTTPResponse):
    def __init__(self, rows, status, content_types, *, truncated=False):
        body = json.dumps({"candles": {"columns": _COLUMNS, "data": rows}}).encode()
        declared_length = len(body) + int(truncated)
        headers = [f"HTTP/1.1 {status} ISS", f"Content-Length: {declared_length}"]
        headers.extend(f"Content-Type: {content_type}" for content_type in content_types)
        raw_response = "\r\n".join(headers).encode("ascii") + b"\r\n\r\n" + body
        super().__init__(SimpleNamespace(makefile=lambda _: io.BytesIO(raw_response)))
        self.begin()


@pytest.fixture
def moex_job(tmp_path, monkeypatch, contract_cases):
    database = tmp_path / "jobs.sqlite3"
    migrate(database)
    repository = SQLiteJobRepository(database)
    registry = Registry()
    register_builtin_strategies(registry)
    instrument = contract_cases["instrument"]
    ticker = instrument["ticker"]
    service = JobService(repository=repository, registry=registry, instruments=InMemoryInstrumentCatalog([ticker]))
    job = service.create_backtest(
        ticker=ticker,
        strategy="buy_and_hold",
        period=BacktestPeriod(**{key: date.fromisoformat(day) for key, day in contract_cases["period"].items()}),
        initial_capital=contract_cases["initial_capital"],
        commission_rate=contract_cases["commission_rate"],
    )
    rows = [
        [
            int(bar["volume"]), int(bar["low"]), int(bar["open"]), int(bar["close"]), int(bar["high"]),
            f'{bar["trading_date"]} 10:00:00', f'{bar["trading_date"]} 21:00:00',
        ]
        for bar in contract_cases["bars"]
    ]
    monkeypatch.setenv("TRADELAB_MOEX_BASE_URL", "http://iss.test:8765/fixture/")
    monkeypatch.setenv("TRADELAB_MOEX_REQUEST_TIMEOUT", "0.5")
    monkeypatch.setenv("TRADELAB_MOEX_MAX_ATTEMPTS", "1")
    monkeypatch.setenv("TRADELAB_MOEX_TOTAL_TIMEOUT", "30")
    monkeypatch.setenv("TRADELAB_INSTRUMENTS", json.dumps({
        ticker: {"currency": instrument["currency"], "lot_size": instrument["lot_size"]},
    }))
    calls = []

    def run(
        *, unavailable=False, saved_snapshot_id=None, status=200,
        content_types=("application/json; charset=utf-8",), status_sequence=(), retry_after=None,
        advance_time=None, elapsed=0.0, timeouts=None, truncated=False, real_http=False,
    ):
        if saved_snapshot_id is not None:
            repository.compare_and_set(
                job.id, JobState.QUEUED, lambda current: replace(current, snapshot_id=saved_snapshot_id)
            )

        def fake_open(request, *, timeout):
            stored = repository.get(job.id)
            assert stored.state is JobState.RUNNING
            assert stored.snapshot_id is None and stored.result is None
            url = urlsplit(request.full_url)
            assert url.netloc == "iss.test:8765"
            assert url.path == f"/fixture/iss/engines/stock/markets/shares/securities/{ticker}/candles.json"
            query = parse_qs(url.query)
            assert query["interval"] == ["24"]
            assert query["from"] == [contract_cases["period"]["start"]]
            assert query["till"] == [contract_cases["period"]["end"] + " 23:59:59"]
            assert request.get_header("Accept") == "application/json"
            if timeouts is None:
                assert timeout == 0.5
            else:
                timeouts.append(timeout)
            offset = int(query["start"][0])
            calls.append(offset)
            if advance_time is not None:
                advance_time(elapsed)
            if unavailable:
                raise URLError("temporary outage")
            index = len(calls) - 1
            code = status_sequence[index] if index < len(status_sequence) else status
            reply = IssReply(rows[offset:offset + 3], code, content_types, truncated=truncated)
            if retry_after is not None:
                reply.headers["Retry-After"] = retry_after
            if code >= 400:
                raise HTTPError(request.full_url, code, "ISS", reply.headers, reply)
            return reply

        if not real_http:
            monkeypatch.setattr(moex, "_open_url", fake_open)
        main(["--database", str(database), "--job-id", job.id])
        with sqlite3.connect(database) as connection:
            assert connection.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 1
        return repository.get(job.id)

    return run, rows, calls


def test_p6_1_worker_loads_iss_pages_and_persists_backtest(moex_job, contract_cases):
    run, rows, calls = moex_job
    job = run()

    assert calls == list(range(0, len(rows), 3)) + [len(rows)]
    assert [entry.to_state for entry in job.history] == [
        JobState.CREATED, JobState.QUEUED, JobState.RUNNING, JobState.COMPLETED,
    ]
    assert job.error is None
    assert job.snapshot_id == str(UUID(job.snapshot_id))
    assert job.result.snapshot_id == job.snapshot_id
    expected = next(case for case in contract_cases["backtests"] if case["strategy"] == "buy_and_hold")
    assert job.result.metrics.final_equity == Decimal(expected["expected_final_equity"])
    assert [(trade.price, trade.quantity) for trade in job.result.trades] == [
        (Decimal(trade["price"]), trade["quantity"]) for trade in expected["expected_executions"]
    ]


def test_p6_1_worker_persists_supplier_failure_without_a_result(moex_job):
    run, _, calls = moex_job
    job = run(unavailable=True)

    assert calls == [0]
    assert job.state is JobState.FAILED
    assert job.error.code == "market_data_unavailable"
    assert job.snapshot_id is None and job.result is None


def test_p6_4_slow_body_obeys_total_budget(moex_job, monkeypatch):
    run, rows, _ = moex_job
    body = json.dumps({"candles": {"columns": _COLUMNS, "data": rows[:3]}}).encode()
    empty = json.dumps({"candles": {"columns": _COLUMNS, "data": []}}).encode()
    responses = [
        FakeResponse(body, chunk_size=24, chunk_delay=0.05),
        FakeResponse(empty),
    ]
    monkeypatch.setenv("TRADELAB_MOEX_REQUEST_TIMEOUT", "1")
    monkeypatch.setenv("TRADELAB_MOEX_TOTAL_TIMEOUT", "0.12")

    with HttpFake(responses) as fake:
        monkeypatch.setenv("TRADELAB_MOEX_BASE_URL", fake.url)
        started = monotonic()
        job = run(real_http=True)
        elapsed = monotonic() - started

    assert elapsed < 0.6
    assert len(fake.requests) == 1
    assert job.state is JobState.FAILED
    assert job.error.code == "market_data_unavailable"
    assert job.snapshot_id is None and job.result is None


def test_p6_4_slow_headers_obey_total_budget(moex_job, monkeypatch):
    run, rows, _ = moex_job
    body = json.dumps({"candles": {"columns": _COLUMNS, "data": rows[:1]}}).encode()
    monkeypatch.setenv("TRADELAB_MOEX_REQUEST_TIMEOUT", "1")
    monkeypatch.setenv("TRADELAB_MOEX_TOTAL_TIMEOUT", "0.16")

    with HttpFake([FakeResponse(body, header_delay=0.12)]) as fake:
        monkeypatch.setenv("TRADELAB_MOEX_BASE_URL", fake.url)
        started = monotonic()
        job = run(real_http=True)
        elapsed = monotonic() - started

    assert elapsed < 0.3
    assert len(fake.requests) == 1
    assert job.state is JobState.FAILED
    assert job.error.code == "market_data_unavailable"
    assert job.snapshot_id is None and job.result is None


def test_p6_4_slow_dns_obeys_total_budget(moex_job, monkeypatch):
    run, _, _ = moex_job
    resolver_started = Event()
    release_resolver = Event()
    resolver_finished = Event()
    real_getaddrinfo = socket.getaddrinfo

    def slow_getaddrinfo(host, port, *args, **kwargs):
        resolver_started.set()
        try:
            release_resolver.wait(0.34)
            return real_getaddrinfo(host, port, *args, **kwargs)
        finally:
            resolver_finished.set()

    monkeypatch.setattr(socket, "getaddrinfo", slow_getaddrinfo)
    monkeypatch.setenv("TRADELAB_MOEX_REQUEST_TIMEOUT", "1")
    monkeypatch.setenv("TRADELAB_MOEX_TOTAL_TIMEOUT", "0.16")

    with HttpFake([FakeResponse(b"{}", status=503)]) as fake:
        monkeypatch.setenv("TRADELAB_MOEX_BASE_URL", fake.url)
        started = monotonic()
        try:
            job = run(real_http=True)
        finally:
            elapsed = monotonic() - started
            release_resolver.set()
        assert resolver_started.is_set()
        assert resolver_finished.wait(1)

    assert elapsed < 0.3
    assert fake.requests == []
    assert job.state is JobState.FAILED
    assert job.error.code == "market_data_unavailable"
    assert job.snapshot_id is None and job.result is None


def test_p6_4_chunked_close_trailers_obey_total_budget(moex_job, monkeypatch):
    run, _, _ = moex_job
    body = json.dumps({"candles": {"columns": _COLUMNS, "data": []}}).encode()
    response = FakeResponse(
        body,
        chunked=True,
        trailers=(("X-First", "1"), ("X-Second", "2")),
        trailer_delay=0.1,
    )
    monkeypatch.setenv("TRADELAB_MOEX_REQUEST_TIMEOUT", "1")
    monkeypatch.setenv("TRADELAB_MOEX_TOTAL_TIMEOUT", "0.16")

    with HttpFake([response]) as fake:
        monkeypatch.setenv("TRADELAB_MOEX_BASE_URL", fake.url)
        started = monotonic()
        job = run(real_http=True)
        elapsed = monotonic() - started

    assert elapsed < 0.25
    assert len(fake.requests) == 1
    assert job.state is JobState.FAILED
    assert job.error.code == "market_data_unavailable"
    assert job.snapshot_id is None and job.result is None


def test_p6_5_attempt_timeout_is_retried_within_total_budget(moex_job, monkeypatch):
    run, rows, _ = moex_job
    body = json.dumps({"candles": {"columns": _COLUMNS, "data": rows}}).encode()
    empty = json.dumps({"candles": {"columns": _COLUMNS, "data": []}}).encode()
    responses = [
        FakeResponse(body, chunk_size=24, chunk_delay=0.05),
        FakeResponse(body),
        FakeResponse(empty),
    ]
    monkeypatch.setenv("TRADELAB_MOEX_REQUEST_TIMEOUT", "0.08")
    monkeypatch.setenv("TRADELAB_MOEX_TOTAL_TIMEOUT", "2")
    monkeypatch.setenv("TRADELAB_MOEX_MAX_ATTEMPTS", "2")

    with HttpFake(responses) as fake:
        monkeypatch.setenv("TRADELAB_MOEX_BASE_URL", fake.url)
        job = run(real_http=True)

    assert len(fake.requests) == 3
    assert job.state is JobState.COMPLETED
    assert job.error is None
    assert job.snapshot_id == job.result.snapshot_id


def test_p6_6_real_http_fake_success(moex_job, monkeypatch, contract_cases):
    run, rows, _ = moex_job
    body = json.dumps({"candles": {"columns": _COLUMNS, "data": rows}}).encode()
    empty = json.dumps({"candles": {"columns": _COLUMNS, "data": []}}).encode()

    with HttpFake([FakeResponse(body), FakeResponse(empty)]) as fake:
        monkeypatch.setenv("TRADELAB_MOEX_BASE_URL", fake.url)
        job = run(real_http=True)

    assert job.state is JobState.COMPLETED
    assert job.error is None
    assert job.snapshot_id == job.result.snapshot_id
    expected = next(case for case in contract_cases["backtests"] if case["strategy"] == "buy_and_hold")
    assert job.result.metrics.final_equity == Decimal(expected["expected_final_equity"])
    urls = [urlsplit(request) for request in fake.requests]
    ticker = contract_cases["instrument"]["ticker"]
    assert [url.path for url in urls] == [
        f"/iss/engines/stock/markets/shares/securities/{ticker}/candles.json"
    ] * 2
    assert [parse_qs(url.query)["start"] for url in urls] == [["0"], [str(len(rows))]]


def test_p8_analysis_preserves_moex_calls_job_and_result(tmp_path, monkeypatch, contract_cases):
    ticker = contract_cases["instrument"]["ticker"]
    instrument = contract_cases["instrument"]
    database = migrate_empty_database(tmp_path, ticker)
    rows = [
        [
            int(bar["volume"]), int(bar["low"]), int(bar["open"]), int(bar["close"]), int(bar["high"]),
            f'{bar["trading_date"]} 10:00:00', f'{bar["trading_date"]} 21:00:00',
        ]
        for bar in contract_cases["bars"]
    ]
    body = json.dumps({"candles": {"columns": _COLUMNS, "data": rows}}).encode()
    empty = json.dumps({"candles": {"columns": _COLUMNS, "data": []}}).encode()
    port = free_port()

    with HttpFake([FakeResponse(body), FakeResponse(empty)]) as fake:
        monkeypatch.setenv("TRADELAB_MOEX_BASE_URL", fake.url)
        with running_server(database, port, ticker):
            created = api_request(port, "/jobs", method="POST", body=job_body(contract_cases), key="p8-moex-count")
            assert created["status"] == 202
            job_id = created["body"]["id"]
            job_path = created["headers"]["Location"]
            run_worker(database, job_id, instrument, fake.url)

            before_job = api_request(port, job_path)
            before_result = api_request(port, f"{job_path}/result")
            assert before_job["body"]["state"] == "completed"
            assert before_result["status"] == 200
            requests_before_analysis = len(fake.requests)

            analysis = api_request(port, f"{job_path}/analysis", method="POST")
            assert analysis["status"] == 200
            proposal_id = analysis["body"]["proposal"]["id"]
            decision = api_request(
                port,
                f"{job_path}/analysis/{proposal_id}/decision",
                method="PUT",
                body={"choice": "accept", "comment": "Сверю результат"},
            )
            assert decision["status"] == 200

            after_job = api_request(port, job_path)
            after_result = api_request(port, f"{job_path}/result")

    assert len(fake.requests) == requests_before_analysis == 2
    assert after_job["body"] == before_job["body"]
    assert after_result["body"] == before_result["body"]


@pytest.mark.parametrize(("status", "headers", "expected_code"), [
    (200, (), "invalid_market_data"),
    (200, (("Content-Type", "text/plain"),), "invalid_market_data"),
    (200, (("Content-Type", "application/json"), ("Content-Type", "text/plain")), "invalid_market_data"),
    (404, (("Content-Type", "application/json"),), "invalid_market_data"),
    (503, (("Content-Type", "application/json"),), "market_data_unavailable"),
], ids=["missing-content-type", "wrong-content-type", "duplicate-content-type", "404", "503"])
def test_p6_6_real_http_fake_contract_failures_reach_job(
    moex_job, monkeypatch, status, headers, expected_code
):
    run, rows, _ = moex_job
    body = json.dumps({"candles": {"columns": _COLUMNS, "data": rows}}).encode()

    with HttpFake([FakeResponse(body, status=status, headers=headers)]) as fake:
        monkeypatch.setenv("TRADELAB_MOEX_BASE_URL", fake.url)
        job = run(real_http=True)

    assert len(fake.requests) == 1
    assert job.state is JobState.FAILED
    assert job.error.code == expected_code
    assert job.snapshot_id is None and job.result is None


def test_p6_6_real_http_fake_inverted_ohlc_fails_job(moex_job, monkeypatch):
    run, rows, _ = moex_job
    rows[0][_COLUMNS.index("high")] = 9
    assert rows[0][_COLUMNS.index("low")] == 10
    body = json.dumps({"candles": {"columns": _COLUMNS, "data": rows}}).encode()
    empty = json.dumps({"candles": {"columns": _COLUMNS, "data": []}}).encode()

    with HttpFake([FakeResponse(body), FakeResponse(empty)]) as fake:
        monkeypatch.setenv("TRADELAB_MOEX_BASE_URL", fake.url)
        job = run(real_http=True)

    assert len(fake.requests) == 2
    assert job.state is JobState.FAILED
    assert job.error.code == "invalid_market_data"
    assert job.snapshot_id is None and job.result is None


def test_p6_1_worker_does_not_reload_missing_saved_snapshot(moex_job, contract_cases):
    run, _, calls = moex_job
    expected_id = contract_cases["snapshot_id"]

    job = run(saved_snapshot_id=expected_id)

    assert not calls
    assert job.state is JobState.FAILED
    assert job.error.code == "snapshot_not_found"
    assert job.snapshot_id == expected_id and job.result is None


@pytest.mark.parametrize("content_types", [
    (), ("text/plain",), ("application/json", "text/plain"),
], ids=["missing", "wrong-media-type", "duplicate"])
def test_p6_2_readable_candles_with_bad_headers_fail_job(moex_job, content_types):
    run, _, calls = moex_job

    job = run(content_types=content_types)

    assert calls == [0]
    assert job.state is JobState.FAILED
    assert job.error.code == "invalid_market_data"
    assert job.snapshot_id is None and job.result is None


def test_p6_2_readable_candles_with_truncated_body_fail_job(moex_job):
    run, _, calls = moex_job

    job = run(truncated=True)

    assert calls == [0]
    assert job.state is JobState.FAILED
    assert job.error.code == "market_data_unavailable"
    assert job.snapshot_id is None and job.result is None


@pytest.mark.parametrize(("status", "code"), [
    (204, "invalid_market_data"),
    (302, "invalid_market_data"),
    (404, "invalid_market_data"),
    (503, "market_data_unavailable"),
])
def test_p6_2_iss_status_is_classified_before_parsing_candles(moex_job, status, code):
    run, _, calls = moex_job

    job = run(status=status)

    assert calls == [0]
    assert job.state is JobState.FAILED
    assert job.error.code == code
    assert job.snapshot_id is None and job.result is None


@pytest.fixture
def retry_clock(monkeypatch, moex_job):
    elapsed = 0.0
    waits = []

    def advance(seconds):
        nonlocal elapsed
        elapsed += seconds

    def sleep(seconds):
        waits.append(seconds)
        advance(seconds)

    monkeypatch.setattr(retry, "monotonic", lambda: elapsed)
    monkeypatch.setattr(retry, "sleep", sleep)
    monkeypatch.setenv("TRADELAB_MOEX_MAX_ATTEMPTS", "3")
    return advance, waits


@pytest.mark.parametrize(("retry_after", "expected_wait"), [(None, 0.1), ("1", 1.0)])
def test_p6_5_503_retries_same_page_and_saves_one_job(
    moex_job, retry_clock, contract_cases, retry_after, expected_wait,
):
    run, rows, calls = moex_job
    _, waits = retry_clock

    job = run(status_sequence=(503,), retry_after=retry_after)

    assert calls == [0] + list(range(0, len(rows), 3)) + [len(rows)]
    assert waits == [expected_wait]
    assert job.state is JobState.COMPLETED
    expected = next(case for case in contract_cases["backtests"] if case["strategy"] == "buy_and_hold")
    assert job.result.metrics.final_equity == Decimal(expected["expected_final_equity"])
    assert job.snapshot_id == job.result.snapshot_id


@pytest.mark.parametrize(("status", "content_types"), [
    (404, ("application/json",)), (200, ("text/plain",)),
])
def test_p6_5_permanent_error_is_not_retried(moex_job, retry_clock, status, content_types):
    run, _, calls = moex_job
    _, waits = retry_clock

    job = run(status=status, content_types=content_types)

    assert calls == [0] and not waits
    assert job.state is JobState.FAILED
    assert job.error.code == "invalid_market_data"
    assert job.snapshot_id is None and job.result is None


def test_p6_5_retry_limit_stops_after_three_attempts(moex_job, retry_clock):
    run, _, calls = moex_job
    _, waits = retry_clock

    job = run(status=503)

    assert calls == [0, 0, 0] and waits == [0.1, 0.1]
    assert job.state is JobState.FAILED
    assert job.error.code == "market_data_unavailable"
    assert job.snapshot_id is None and job.result is None


@pytest.mark.parametrize("retry_after", ["Fri, 11 Dec 2026 12:00:02 GMT", "Fri Dec 11 12:00:02 2026"])
def test_p6_5_http_date_beyond_budget_prevents_retry(moex_job, retry_clock, monkeypatch, retry_after):
    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 11, 12, 0, tzinfo=UTC).astimezone(tz)

    run, _, calls = moex_job
    _, waits = retry_clock
    monkeypatch.setattr(retry, "datetime", FixedDateTime)
    monkeypatch.setenv("TRADELAB_MOEX_TOTAL_TIMEOUT", "1")

    job = run(status_sequence=(503,), retry_after=retry_after)

    assert calls == [0] and not waits
    assert job.state is JobState.FAILED
    assert job.error.code == "market_data_unavailable"
    assert job.snapshot_id is None and job.result is None


@pytest.mark.parametrize(("retry_after", "calls_expected", "waits_expected"), [
    ("2", [0], []),
    ("0", [0, 3, 3], [0.1]),
])
def test_p6_5_one_budget_covers_pages_and_retry_after(
    moex_job, retry_clock, monkeypatch, retry_after, calls_expected, waits_expected,
):
    run, _, calls = moex_job
    advance, waits = retry_clock
    monkeypatch.setenv("TRADELAB_MOEX_TOTAL_TIMEOUT", "1")
    timeouts = []

    sequence = (429,) if retry_after == "2" else (200, 503)
    job = run(
        status_sequence=sequence, retry_after=retry_after, advance_time=advance, elapsed=0.4,
        timeouts=timeouts,
    )

    assert calls == calls_expected and waits == waits_expected
    assert timeouts == pytest.approx([0.5] if retry_after == "2" else [0.5, 0.5, 0.1])
    assert job.state is JobState.FAILED
    assert job.error.code == "market_data_unavailable"
    assert job.snapshot_id is None and job.result is None


def test_p6_1_snapshot_takes_nearest_closed_warmup_bars(contract_bars, contract_snapshot):
    first, second, current, last = contract_bars[:4]
    start = current.trading_date
    as_of = last.open_time
    old_history = tuple(
        replace(
            bar,
            trading_date=bar.trading_date - timedelta(days=31),
            open_time=bar.open_time - timedelta(days=31),
            close_time=bar.close_time - timedelta(days=31),
        )
        for bar in (first, second)
    )
    available = (*old_history, second, current, last)

    class Provider:
        def load_candles(self, ticker, from_date, till_date, *, budget):
            assert ticker == contract_snapshot.instrument.ticker
            return tuple(bar for bar in available if from_date <= bar.trading_date <= till_date)

    instrument: InstrumentMetadata = contract_snapshot.instrument
    service = MarketDataService(Provider(), {instrument.ticker: instrument})
    snapshot = service.load_snapshot(
        instrument.ticker, BacktestPeriod(start, last.trading_date), warmup=2, as_of=as_of
    )

    assert snapshot.bars == (old_history[-1], second, current)


def test_p6_4_job_deadline_caps_total_budget(contract_snapshot, monkeypatch):
    remaining_at_call = []
    current_time = datetime(2026, 12, 13, 12, tzinfo=UTC)

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return current_time if tz is None else current_time.astimezone(tz)

    class Provider:
        def load_candles(self, ticker, from_date, till_date, *, budget):
            remaining_at_call.append(budget.remaining())
            return ()

    monkeypatch.setattr(service_module, "datetime", FixedDateTime)
    monkeypatch.setattr(retry, "monotonic", lambda: 100.0)
    instrument: InstrumentMetadata = contract_snapshot.instrument
    service = MarketDataService(Provider(), {instrument.ticker: instrument}, total_timeout=30)
    deadline_at = current_time + timedelta(seconds=2)

    snapshot = service.load_snapshot(
        instrument.ticker,
        BacktestPeriod(contract_snapshot.bars[0].trading_date, contract_snapshot.bars[-1].trading_date),
        warmup=0,
        as_of=contract_snapshot.bars[-1].close_time,
        deadline_at=deadline_at,
    )

    assert snapshot.bars == ()
    assert remaining_at_call == [pytest.approx(1.0)]
    assert remaining_at_call[0] < (deadline_at - current_time).total_seconds()


@pytest.mark.parametrize("value", [0, -1, float("nan"), float("inf")])
def test_p6_4_invalid_total_timeout_is_rejected(contract_snapshot, value):
    instrument: InstrumentMetadata = contract_snapshot.instrument

    with pytest.raises(ValueError, match="Общий таймаут ISS"):
        MarketDataService(object(), {instrument.ticker: instrument}, total_timeout=value)


def test_p6_3_valid_iss_response_with_inverted_ohlc_fails_job(moex_job):
    run, rows, calls = moex_job
    rows[0][_COLUMNS.index("high")] = 9
    assert rows[0][_COLUMNS.index("low")] == 10

    job = run()

    assert calls == [0, 3, 6, 7]
    assert job.state is JobState.FAILED
    assert job.error.code == "invalid_market_data"
    assert job.snapshot_id is None and job.result is None


@pytest.mark.parametrize("valid_ohlc", [True, False], ids=["valid", "inverted"])
def test_p6_3_checks_ohlc_before_excluding_open_bars(contract_bars, contract_snapshot, valid_ohlc):
    first, second, current = contract_bars[:3]
    if not valid_ohlc:
        current = replace(current, high=current.low - Decimal("1"))

    class Provider:
        def load_candles(self, ticker, start, end, *, budget):
            return first, second, current

    instrument = contract_snapshot.instrument
    service = MarketDataService(Provider(), {instrument.ticker: instrument})
    period = BacktestPeriod(first.trading_date, current.trading_date)

    if valid_ohlc:
        snapshot = service.load_snapshot(instrument.ticker, period, warmup=0, as_of=current.open_time)
        assert snapshot.bars == (first, second)
    else:
        with pytest.raises(MarketDataError) as error:
            service.load_snapshot(instrument.ticker, period, warmup=0, as_of=current.open_time)
        assert error.value.code == "invalid_market_data"
