from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from tradelab.domain.backtest import BacktestEngine
from tradelab.domain.dispatcher import Dispatcher
from tradelab.domain.job_lifecycle import JobLifecycle
from tradelab.domain.job_runner import JobRunner
from tradelab.domain.registry import Registry
from tradelab.domain.strategies import register_builtin_strategies
from tradelab.storage.sqlite_job_repository import SQLiteJobRepository

ROOT = Path(__file__).parents[2]
MISSING_JOB = "/jobs/22222222-2222-4222-8222-222222222222"


def api_request(port, path, *, method="GET", body=None, key=None, api_key="test-one"):
    data = None
    if body is not None:
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
    headers = {}
    if api_key is not None:
        headers["X-API-Key"] = api_key
    if key is not None:
        headers["Idempotency-Key"] = key
    if data is not None:
        headers["Content-Type"] = "application/json"
    request = Request(f"http://127.0.0.1:{port}{path}", data=data, headers=headers, method=method)
    try:
        response = urlopen(request, timeout=5)
    except HTTPError as error:
        response = error
    with response:
        return {
            "status": response.status,
            "headers": dict(response.headers.items()),
            "body": json.loads(response.read()),
        }


def assert_error(response, status, code):
    assert response["status"] == status
    assert set(response["body"]) == {"error"}
    error = response["body"]["error"]
    assert error["code"] == code
    assert isinstance(error["message"], str) and error["message"]
    assert "details" in error
    assert error["correlation_id"] == response["headers"]["X-Correlation-ID"]
    serialized = json.dumps(response["body"]).lower()
    assert "traceback" not in serialized
    assert "sqlite" not in serialized


def server_environment(ticker):
    environment = os.environ.copy()
    environment.update(
        PYTHONPATH=str(ROOT / "src"),
        PYTHONIOENCODING="utf-8",
        TRADELAB_API_KEYS=json.dumps({"test-one": "client-one", "test-two": "client-two"}),
        TRADELAB_TICKERS=ticker,
    )
    return environment


@contextmanager
def running_server(database, port, ticker):
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "tradelab.http",
            "--database",
            str(database),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
        ],
        cwd=ROOT,
        env=server_environment(ticker),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 10
        while True:
            if process.poll() is not None:
                _, errors = process.communicate()
                raise AssertionError(f"HTTP-сервер завершился при запуске: {errors}")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                    break
            except OSError:
                if time.monotonic() >= deadline:
                    raise AssertionError("HTTP-сервер не начал принимать соединения") from None
                time.sleep(0.05)
        yield
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate(timeout=5)


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def test_p4_http_flow_and_idempotency_survive_server_restart(tmp_path, contract_cases, contract_snapshot):
    database = tmp_path / "jobs.sqlite3"
    ticker = contract_cases["instrument"]["ticker"]
    subprocess.run(
        [sys.executable, "-m", "tradelab.storage.migrate", str(database)],
        cwd=ROOT,
        env=server_environment(ticker),
        check=True,
    )
    port = free_port()
    body = {
        "ticker": ticker,
        "strategy": "buy_and_hold",
        "period": contract_cases["period"],
    }
    key = "p4-restart-key"

    with running_server(database, port, ticker):
        assert_error(api_request(port, "/jobs", method="POST", body=b"[]", key="bad-json"), 400, "malformed_request")
        unknown = api_request(port, "/jobs", method="POST", body={**body, "strategy": "missing"}, key="unknown")
        assert_error(unknown, 422, "unknown_operation")
        assert_error(api_request(port, MISSING_JOB), 404, "job_not_found")

        created = api_request(port, "/jobs", method="POST", body=body, key=key)
        assert created["status"] == 202
        job_id = created["body"]["id"]
        location = created["headers"]["Location"]
        assert location == f"/jobs/{job_id}"
        state = api_request(port, location)
        assert state["status"] == 200
        assert state["body"]["state"] == "queued"
        assert_error(api_request(port, location, api_key="test-two"), 404, "job_not_found")
        assert_error(api_request(port, f"{location}/result"), 409, "result_not_ready")

        registry = Registry()
        register_builtin_strategies(registry)
        repository = SQLiteJobRepository(database)
        runner = JobRunner(
            lifecycle=JobLifecycle(repository),
            registry=registry,
            engine=BacktestEngine(Dispatcher(registry)),
        )
        now = datetime.now(UTC)
        completed = runner.run(
            job_id,
            contract_snapshot,
            "worker",
            now,
            lease_expires_at=now + timedelta(seconds=30),
            deadline_at=now + timedelta(minutes=5),
        )
        assert completed.result is not None

    with running_server(database, port, ticker):
        restored = api_request(port, location)
        assert restored["status"] == 200
        assert restored["body"]["id"] == job_id
        assert restored["body"]["state"] == "completed"
        result = api_request(port, f"{location}/result")
        assert result["status"] == 200
        assert result["body"]["job_id"] == job_id
        assert result["body"]["snapshot_id"] == contract_snapshot.snapshot_id

        replayed = api_request(port, "/jobs", method="POST", body=body, key=key)
        assert replayed["status"] == 200
        assert replayed["headers"]["Idempotent-Replayed"] == "true"
        assert replayed["body"]["id"] == job_id
        assert replayed["body"]["state"] == "completed"
        conflict = api_request(
            port,
            "/jobs",
            method="POST",
            body={**body, "initial_capital": "2000.00"},
            key=key,
        )
        assert_error(conflict, 409, "idempotency_key_reused")

    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT count(*) FROM jobs").fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM job_access").fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM job_keys").fetchone()[0] == 1
