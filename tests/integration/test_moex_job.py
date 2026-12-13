import io
import json
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
from http.client import HTTPResponse
from types import SimpleNamespace
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from uuid import UUID

import pytest

from tradelab.domain.backtest import InstrumentMetadata
from tradelab.domain.backtest_types import BacktestPeriod
from tradelab.domain.instrument_catalog import InMemoryInstrumentCatalog
from tradelab.domain.job import JobState
from tradelab.domain.job_service import JobService
from tradelab.domain.market_data import MarketDataError
from tradelab.domain.registry import Registry
from tradelab.domain.strategies import register_builtin_strategies
from tradelab.market_data import moex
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
    monkeypatch.setenv("TRADELAB_INSTRUMENTS", json.dumps({
        ticker: {"currency": instrument["currency"], "lot_size": instrument["lot_size"]},
    }))
    calls = []

    def run(*, unavailable=False, saved_snapshot_id=None, status=200,
            content_types=("application/json; charset=utf-8",), truncated=False):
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
            assert request.get_header("Accept") == "application/json" and timeout == 0.5
            offset = int(query["start"][0])
            calls.append(offset)
            if unavailable:
                raise URLError("temporary outage")
            reply = IssReply(rows[offset:offset + 3], status, content_types, truncated=truncated)
            if status >= 400:
                raise HTTPError(request.full_url, status, "ISS", reply.headers, reply)
            return reply

        monkeypatch.setattr(moex, "_open_url", fake_open)
        main(["--database", str(database), "--job-id", job.id])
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
        def load_candles(self, ticker, from_date, till_date):
            assert ticker == contract_snapshot.instrument.ticker
            return tuple(bar for bar in available if from_date <= bar.trading_date <= till_date)

    instrument: InstrumentMetadata = contract_snapshot.instrument
    service = MarketDataService(Provider(), {instrument.ticker: instrument})
    snapshot = service.load_snapshot(
        instrument.ticker, BacktestPeriod(start, last.trading_date), warmup=2, as_of=as_of
    )

    assert snapshot.bars == (old_history[-1], second, current)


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
        def load_candles(self, ticker, start, end):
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
