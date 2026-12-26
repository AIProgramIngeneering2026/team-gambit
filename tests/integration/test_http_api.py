from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest
from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import ValidationError
import yaml

from tradelab.domain.backtest import BacktestEngine
from tradelab.domain.dispatcher import Dispatcher
from tradelab.domain.instrument_catalog import InMemoryInstrumentCatalog
from tradelab.domain.job import JobFailure
from tradelab.domain.job_lifecycle import JobLifecycle
from tradelab.domain.job_runner import JobRunner
from tradelab.domain.registry import Registry
from tradelab.domain.strategies import register_builtin_strategies
from tradelab.http.jobs import JobGateway
from tradelab.storage.migrate import migrate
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


def assert_document(response, schema):
    contract = yaml.safe_load((ROOT / "docs/api/openapi.yaml").read_text(encoding="utf-8"))
    validator = Draft202012Validator(
        {"$ref": f"#/components/schemas/{schema}", "components": contract["components"]},
        format_checker=FormatChecker(),
    )
    validator.validate(response["body"])


@pytest.mark.parametrize(
    ("example", "field"),
    [
        ("JobQueued", "created_at"),
        ("JobRunning", "started_at"),
        ("JobFailedWorkerLost", "finished_at"),
    ],
)
def test_job_schema_rejects_malformed_timestamps(example, field):
    contract = yaml.safe_load((ROOT / "docs/api/openapi.yaml").read_text(encoding="utf-8"))
    job = contract["components"]["examples"][example]["value"]
    assert_document({"body": job}, "Job")

    with pytest.raises(ValidationError) as error:
        assert_document({"body": {**job, field: "not-a-timestamp"}}, "Job")
    assert error.value.validator == "format"
    assert list(error.value.path) == [field]


def assert_error(response, status, code):
    assert response["status"] == status
    assert_document(response, "Error")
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
def running_server(database, port, ticker, *, logs=None):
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
            _, errors = process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            _, errors = process.communicate(timeout=5)
        if logs is not None:
            logs.append(errors)


def run_worker(database, job_id, instrument, base_url):
    environment = server_environment(instrument["ticker"])
    environment.update(
        TRADELAB_DATABASE_URL=str(database),
        TRADELAB_INSTRUMENTS=json.dumps({instrument["ticker"]: {
            "currency": instrument["currency"], "lot_size": instrument["lot_size"],
        }}),
        TRADELAB_MOEX_BASE_URL=base_url,
        TRADELAB_MOEX_MAX_ATTEMPTS="2",
    )
    return subprocess.run(
        [sys.executable, "-m", "tradelab.worker", "--job-id", job_id],
        env=environment, capture_output=True, encoding="utf-8", check=True, timeout=15,
    )


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def migrate_empty_database(tmp_path, ticker):
    database = tmp_path / "jobs.sqlite3"
    subprocess.run(
        [sys.executable, "-m", "tradelab.storage.migrate", str(database)],
        cwd=ROOT,
        env=server_environment(ticker),
        check=True,
    )
    return database


def job_body(contract_cases):
    return {
        "ticker": contract_cases["instrument"]["ticker"],
        "strategy": "buy_and_hold",
        "period": contract_cases["period"],
    }


@pytest.mark.parametrize(
    ("method", "path", "body", "key", "api_key", "status", "code"),
    [
        ("POST", "/jobs", b"[]", "bad-json", "test-one", 400, "malformed_request"),
        ("POST", "/jobs", {}, "unauthorized", None, 401, "unauthorized"),
        ("GET", MISSING_JOB, None, None, "test-one", 404, "job_not_found"),
        ("POST", "/jobs", {"strategy": "missing"}, "unknown", "test-one", 422, "unknown_operation"),
    ],
    ids=["malformed-request", "unauthorized", "missing-job", "unknown-operation"],
)
def test_http_error_with_empty_sqlite_matches_status_and_openapi(
    tmp_path, contract_cases, method, path, body, key, api_key, status, code
):
    ticker = contract_cases["instrument"]["ticker"]
    database = migrate_empty_database(tmp_path, ticker)
    if isinstance(body, dict):
        body = {**job_body(contract_cases), **body}
    port = free_port()

    with running_server(database, port, ticker):
        response = api_request(port, path, method=method, body=body, key=key, api_key=api_key)

    assert_error(response, status, code)
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT count(*) FROM jobs").fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM job_keys").fetchone()[0] == 0


def test_analysis_survives_migration_and_restart(tmp_path, monkeypatch, contract_cases):
    database = tmp_path / "jobs.sqlite3"
    previous_package = tmp_path / "previous_storage"
    shutil.copytree(
        ROOT / "src/tradelab/storage/migrations",
        previous_package / "migrations",
        ignore=lambda _, names: [name for name in names if name >= "007_"],
    )
    with monkeypatch.context() as previous_version:
        previous_version.setattr("tradelab.storage.migrate.files", lambda package: previous_package)
        migrate(database)

    ticker = contract_cases["instrument"]["ticker"]
    port = free_port()
    with running_server(database, port, ticker):
        created = api_request(port, "/jobs", method="POST", body=job_body(contract_cases), key="previous-version")
        assert created["status"] == 202
        job_id = created["body"]["id"]
        job_path = created["headers"]["Location"]
        gateway = JobGateway(database, Registry(), InMemoryInstrumentCatalog({ticker}))
        JobLifecycle(gateway).fail_to_start(
            job_id, JobFailure("strategy_unavailable", "Fixture: стратегия недоступна"), datetime.now(UTC)
        )
        before = api_request(port, job_path)
        assert before["status"] == 200 and before["body"]["state"] == "failed"

    migrate(database)
    migrate(database)
    analysis_path = job_path + "/analysis"
    with running_server(database, port, ticker):
        empty = api_request(port, analysis_path)
        assert empty["status"] == 200
        assert_document(empty, "JobAnalysis")
        assert empty["body"] == {"job_id": job_id, "proposal": None, "decision": None}

        body = {"choice": "accept", "comment": "  Проверю журнал.  "}
        unknown_path = analysis_path + "/11111111-1111-4111-8111-111111111111/decision"
        missing = api_request(port, unknown_path, method="PUT", body=body)
        assert missing["status"] == 404
        assert missing["body"]["error"]["code"] == "analysis_proposal_not_found"
        assert_document(missing, "Error")

        pending = api_request(port, analysis_path, method="POST")
        assert pending["status"] == 200
        assert_document(pending, "JobAnalysis")
        proposal = pending["body"]["proposal"]
        assert proposal["status"] == "pending" and pending["body"]["decision"] is None
        assert proposal["action"] == "inspect_job_failure"
        decision_path = analysis_path + f"/{proposal['id']}/decision"

        for choice, comment in [("accept", "  "), ("accept", "x\x00y"), ("accept", "\ud800"), ("later", "Объяснение")]:
            invalid = api_request(port, decision_path, method="PUT", body={"choice": choice, "comment": comment})
            assert invalid["status"] == 422
            assert_document(invalid, "Error")
        foreign = api_request(port, decision_path, method="PUT", body=body, api_key="test-two")
        assert foreign["status"] == 404 and foreign["body"]["error"]["code"] == "job_not_found"
        assert api_request(port, analysis_path)["body"] == pending["body"]
        saved = api_request(port, decision_path, method="PUT", body=body)
        assert saved["status"] == 200
        assert_document(saved, "JobAnalysis")
        assert saved["body"]["proposal"]["status"] == "accepted"
        assert saved["body"]["decision"]["choice"] == "accept"
        assert saved["body"]["decision"]["comment"] == body["comment"]

    with running_server(database, port, ticker):
        assert api_request(port, job_path)["body"] == before["body"]
        assert api_request(port, analysis_path)["body"] == saved["body"]
        assert api_request(port, analysis_path, method="POST")["body"] == saved["body"]
        assert api_request(port, decision_path, method="PUT", body=body)["body"] == saved["body"]
        conflict = api_request(port, decision_path, method="PUT", body={**body, "comment": "Другой комментарий"})
        assert conflict["status"] == 409
        assert conflict["body"]["error"]["code"] == "analysis_decision_conflict"
        assert_document(conflict, "Error")
        assert api_request(port, analysis_path)["body"] == saved["body"]


def test_http_flow_and_idempotency_after_restart_follow_openapi(tmp_path, contract_cases, contract_snapshot):
    ticker = contract_cases["instrument"]["ticker"]
    database = migrate_empty_database(tmp_path, ticker)
    port = free_port()
    body = job_body(contract_cases)
    key = "p5-restart-key"

    with running_server(database, port, ticker):
        created = api_request(port, "/jobs", method="POST", body=body, key=key)
        assert created["status"] == 202
        assert_document(created, "Job")
        job_id = created["body"]["id"]
        location = created["headers"]["Location"]
        assert location == f"/jobs/{job_id}"
        state = api_request(port, location)
        assert state["status"] == 200
        assert_document(state, "Job")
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
        assert_document(restored, "Job")
        assert restored["body"]["id"] == job_id
        assert restored["body"]["state"] == "completed"
        result = api_request(port, f"{location}/result")
        assert result["status"] == 200
        assert_document(result, "BacktestResult")
        assert result["body"]["job_id"] == job_id
        assert result["body"]["snapshot_id"] == contract_snapshot.snapshot_id

        replayed = api_request(port, "/jobs", method="POST", body=body, key=key)
        assert replayed["status"] == 200
        assert_document(replayed, "Job")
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
