from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
import json
import logging
from pathlib import Path
import sqlite3
from threading import Barrier
from threading import Thread
from urllib.request import Request, urlopen
from wsgiref.simple_server import make_server

import psycopg
import pytest
from jsonschema import Draft202012Validator, FormatChecker
import yaml
from unittest.mock import Mock, call

from tradelab.domain.backtest import BacktestEngine, InstrumentMetadata, MarketSnapshot
from tradelab.domain.dispatcher import Dispatcher
from tradelab.domain.instrument_catalog import InMemoryInstrumentCatalog
from tradelab.domain.job_lifecycle import JobLifecycle
from tradelab.domain.job import JobFailure
from tradelab.domain.job_analysis import AnalysisTool, MockAnalysisTool
from tradelab.domain.job_runner import JobRunner
from tradelab.domain.market_data import MarketDataError
from tradelab.domain.registry import Registry
from tradelab.domain.strategies import register_builtin_strategies
from tradelab.http.app import create_app
from tradelab.http.__main__ import KEY_CLEANUP_INTERVAL_SECONDS, purge_expired_keys_hourly
from tradelab.http.errors import APIError
from tradelab.http.jobs import JobGateway
from tradelab.storage.migrate import migrate

KEYS = {"test-one": "client-one", "test-two": "client-two"}
HEADERS = {"HTTP_X_API_KEY": "test-one", "HTTP_IDEMPOTENCY_KEY": "test-key"}


@pytest.fixture
def setup(tmp_path, contract_cases, contract_bars):
    database = tmp_path / "jobs.sqlite3"
    migrate(database)
    registry = Registry()
    register_builtin_strategies(registry)
    instrument = contract_cases["instrument"]
    snapshot = MarketSnapshot(
        snapshot_id="11111111-1111-4111-8111-111111111111",
        instrument=InstrumentMetadata(instrument["ticker"], instrument["currency"], instrument["lot_size"]),
        bars=contract_bars,
    )
    catalog = InMemoryInstrumentCatalog({instrument["ticker"]})
    gateway = JobGateway(database, registry, catalog, {snapshot.snapshot_id: snapshot})
    body = {"ticker": instrument["ticker"], "strategy": "buy_and_hold", "period": contract_cases["period"]}
    return gateway, snapshot, body


def send_create(send_request, gateway, body, key="test-key", api_key="test-one"):
    return send_request(
        create_app(gateway, KEYS),
        method="POST",
        body=json.dumps(body).encode(),
        headers={"HTTP_X_API_KEY": api_key, "HTTP_IDEMPOTENCY_KEY": key},
    )


def assert_schema(response, schema):
    contract = yaml.safe_load((Path(__file__).parents[2] / "docs/api/openapi.yaml").read_text(encoding="utf-8"))
    validator = Draft202012Validator(
        {"$ref": f"#/components/schemas/{schema}", "components": contract["components"]}, format_checker=FormatChecker()
    )
    validator.validate(json.loads(response["body"]))


def test_p7_3_health_follows_schema_availability_without_restart(tmp_path, send_request):
    database = tmp_path / "jobs.sqlite3"
    app = create_app(JobGateway(database, Registry(), InMemoryInstrumentCatalog(set())), KEYS)
    unavailable = send_request(app, "/health")
    assert unavailable["status"] == 503
    assert_schema(unavailable, "Health")
    assert json.loads(unavailable["body"]) == {"status": "unavailable", "checks": {"database": "unavailable"}}

    migrate(database)
    ready = send_request(app, "/health")
    assert ready["status"] == 200
    assert_schema(ready, "Health")
    assert json.loads(ready["body"]) == {"status": "ok", "checks": {"database": "ok"}}
    assert ready["headers"]["X-Correlation-ID"] != unavailable["headers"]["X-Correlation-ID"]


def test_p7_3_liveness_skips_postgres_and_readiness_hides_connection_error(send_request, monkeypatch, caplog):
    connect = Mock(side_effect=psycopg.OperationalError("private connection details"))
    monkeypatch.setattr("tradelab.storage.postgres_job_repository.connect", connect)
    gateway = JobGateway("postgresql://db/tradelab", Registry(), InMemoryInstrumentCatalog(set()))
    app = create_app(gateway, KEYS)
    live = send_request(app, "/health/live")
    connect.assert_not_called()
    assert live["status"] == 200
    assert_schema(live, "Liveness")
    assert json.loads(live["body"]) == {"status": "ok"}
    ready = send_request(app, "/health")
    assert connect.call_count == 1
    assert ready["status"] == 503
    assert json.loads(ready["body"]) == {"status": "unavailable", "checks": {"database": "unavailable"}}
    assert "private connection details" not in caplog.text
    assert send_request(app, "/jobs")["status"] == 401


@pytest.mark.parametrize("path", ["/health", "/health/live"])
def test_p7_3_probes_only_accept_get(setup, send_request, path):
    gateway, _, _ = setup
    response = send_request(create_app(gateway, KEYS), path, method="POST")
    assert response["status"] == 405
    assert response["headers"]["Allow"] == "GET"
    assert json.loads(response["body"])["error"]["code"] == "method_not_allowed"


def test_http_create_worker_result_and_restart_follow_openapi(setup, send_request):
    gateway, snapshot, body = setup
    created = send_create(send_request, gateway, body)
    assert created["status"] == 202
    assert_schema(created, "Job")
    job = json.loads(created["body"])
    assert created["headers"]["Location"] == f"/jobs/{job['id']}"
    app = create_app(gateway, KEYS)
    state = send_request(app, created["headers"]["Location"], headers=HEADERS)
    assert state["status"] == 200
    assert_schema(state, "Job")
    result_path = f"/jobs/{job['id']}/result"
    pending = send_request(app, result_path, headers=HEADERS)
    assert pending["status"] == 409
    assert json.loads(pending["body"])["error"]["code"] == "result_not_ready"
    now = datetime.now(UTC)
    engine = BacktestEngine(Dispatcher(gateway.registry))
    runner = JobRunner(lifecycle=JobLifecycle(gateway), registry=gateway.registry, engine=engine, clock=lambda: now)
    runner.run(
        job["id"],
        snapshot,
        "worker",
        now,
        lease_expires_at=now + timedelta(seconds=30),
        deadline_at=now + timedelta(minutes=5),
    )
    reopened = JobGateway(gateway.database, gateway.registry, gateway.instruments)
    result = send_request(create_app(reopened, KEYS), result_path, headers=HEADERS)
    assert result["status"] == 200
    assert_schema(result, "BacktestResult")
    document = json.loads(result["body"])
    assert document["job_id"] == job["id"]
    assert document["data_as_of"] == snapshot.bars[-1].trading_date.isoformat()
    replayed = send_create(send_request, reopened, body)
    assert replayed["status"] == 200
    assert json.loads(replayed["body"])["state"] == "completed"
    assert replayed["headers"]["Idempotent-Replayed"] == "true"


@pytest.fixture
def analysis_gateway(setup):
    gateway, snapshot, body = setup
    tool = Mock(spec=AnalysisTool, wraps=MockAnalysisTool())
    gateway = JobGateway(gateway.database, gateway.registry, gateway.instruments, gateway.snapshots, analysis_tool=tool)
    return gateway, snapshot, body, tool


def test_analysis_checks_owner_and_state_without_calling_tool(analysis_gateway, send_request):
    gateway, _, body, tool = analysis_gateway
    job, _ = gateway.create("client-one", "analysis", body)
    missing_id = "22222222-2222-4222-8222-222222222222"
    for job_id in (job.id, missing_id):
        with pytest.raises(APIError) as error:
            gateway.analyze_job("client-two", job_id)
        assert (error.value.status, error.value.code) == (404, "job_not_found")
    with pytest.raises(APIError) as error:
        gateway.analyze_job("client-one", job.id)
    assert (error.value.status, error.value.code) == (409, "job_not_analyzable")
    assert send_request(create_app(gateway, KEYS), f"/jobs/{job.id}", headers=HEADERS)["status"] == 200
    tool.analyze.assert_not_called()


def test_completed_job_analysis_suggests_reviewing_result(analysis_gateway):
    gateway, snapshot, body, tool = analysis_gateway
    job, _ = gateway.create("client-one", "analysis", body)
    now = datetime.now(UTC)
    engine = BacktestEngine(Dispatcher(gateway.registry))
    runner = JobRunner(lifecycle=JobLifecycle(gateway), registry=gateway.registry, engine=engine, clock=lambda: now)
    runner.run(
        job.id, snapshot, "worker", now,
        lease_expires_at=now + timedelta(seconds=30), deadline_at=now + timedelta(minutes=5),
    )
    original = gateway.get(job.id)

    proposal = gateway.analyze_job("client-one", job.id)

    assert proposal["action"] == "review_backtest_result"
    assert proposal["evidence"] == [{"field": "state", "value": "completed"}]
    tool.analyze.assert_called_once_with({"state": "completed"})
    assert gateway.get(job.id) == original


def test_analysis_can_retry_after_timeout_and_invalid_answer(analysis_gateway):
    gateway, _, body, tool = analysis_gateway
    job, _ = gateway.create("client-one", "analysis", body)
    now = datetime.now(UTC)
    lifecycle = JobLifecycle(gateway)
    lifecycle.start(
        job.id, "worker", now, lease_expires_at=now + timedelta(seconds=30), deadline_at=now + timedelta(minutes=5)
    )
    original = lifecycle.fail(job.id, "worker", JobFailure("market_data_unavailable", "private provider message"), now)
    context = {"state": "failed", "error_code": "market_data_unavailable"}
    valid = MockAnalysisTool().analyze(context)
    tool.analyze.side_effect = [TimeoutError("private timeout details"), {**valid, "decision": "accept"}, valid]

    with pytest.raises(APIError) as timeout:
        gateway.analyze_job("client-one", job.id)
    assert (timeout.value.status, timeout.value.code) == (504, "analysis_tool_timeout")
    assert "private" not in timeout.value.message
    assert gateway.get(job.id) == original

    with pytest.raises(APIError) as invalid:
        gateway.analyze_job("client-one", job.id)
    assert (invalid.value.status, invalid.value.code) == (502, "invalid_analysis_proposal")
    assert invalid.value.details == {"reason": "invalid_shape"}
    assert gateway.get(job.id) == original

    assert gateway.analyze_job("client-one", job.id) == valid
    assert valid["action"] == "check_market_data_source"
    assert tool.analyze.call_args_list == [call(context)] * 3
    assert gateway.get(job.id) == original


@pytest.mark.parametrize(
    ("scenario", "status", "code"),
    [
        ("timeout", 504, "analysis_tool_timeout"),
        ("forbidden_action", 502, "invalid_analysis_proposal"),
        ("invented_fact", 502, "invalid_analysis_proposal"),
        ("invalid_confidence", 502, "invalid_analysis_proposal"),
        ("automatic_decision", 502, "invalid_analysis_proposal"),
    ],
)
def test_http_analysis_rejects_bad_tool_response_and_recovers(analysis_gateway, send_request, scenario, status, code):
    gateway, _, body, tool = analysis_gateway
    job, _ = gateway.create("client-one", f"analysis-{scenario}", body)
    now = datetime.now(UTC)
    JobLifecycle(gateway).fail_to_start(job.id, JobFailure("strategy_unavailable", "private"), now)
    original = gateway.get(job.id)
    valid = MockAnalysisTool().analyze({"state": "failed"})
    changes = {
        "forbidden_action": {"action": "run_again"},
        "invented_fact": {"evidence": [{"field": "state", "value": "failed"}, {"field": "error_code", "value": "invented"}]},
        "invalid_confidence": {"confidence": 1.1},
        "automatic_decision": {"decision": "accept"},
    }
    tool.analyze.side_effect = (
        [TimeoutError("private timeout details"), valid]
        if scenario == "timeout"
        else [{**valid, **changes[scenario]}, valid]
    )
    app = create_app(gateway, KEYS)
    path = f"/jobs/{job.id}/analysis"

    failed = send_request(app, path, method="POST", headers={"HTTP_X_API_KEY": "test-one"})
    assert failed["status"] == status
    assert json.loads(failed["body"])["error"]["code"] == code
    empty = send_request(app, path, headers={"HTTP_X_API_KEY": "test-one"})
    assert empty["status"] == 200
    assert json.loads(empty["body"])["proposal"] is None

    recovered = send_request(app, path, method="POST", headers={"HTTP_X_API_KEY": "test-one"})
    assert recovered["status"] == 200
    proposal = json.loads(recovered["body"])["proposal"]
    decision = send_request(
        app,
        f"{path}/{proposal['id']}/decision",
        method="PUT",
        body=json.dumps({"choice": "reject", "comment": "Проверю вручную"}).encode(),
        headers={"HTTP_X_API_KEY": "test-one"},
    )
    assert decision["status"] == 200
    assert tool.analyze.call_count == 2
    assert gateway.get(job.id) == original


def test_analysis_accept_and_reject_keep_completed_and_failed_jobs_unchanged(analysis_gateway, send_request):
    gateway, snapshot, body, tool = analysis_gateway
    completed, _ = gateway.create("client-one", "analysis-completed", body)
    failed, _ = gateway.create("client-one", "analysis-failed", body)
    now = datetime.now(UTC)
    runner = JobRunner(
        lifecycle=JobLifecycle(gateway),
        registry=gateway.registry,
        engine=BacktestEngine(Dispatcher(gateway.registry)),
        clock=lambda: now,
    )
    runner.run(
        completed.id,
        snapshot,
        "worker",
        now,
        lease_expires_at=now + timedelta(seconds=30),
        deadline_at=now + timedelta(minutes=5),
    )
    JobLifecycle(gateway).fail_to_start(
        failed.id, JobFailure("strategy_unavailable", "private failure details"), now
    )
    before = {job.id: gateway.get(job.id) for job in (completed, failed)}
    app = create_app(gateway, KEYS)

    decisions = ((completed.id, "accept"), (failed.id, "reject"))
    for job_id, choice in decisions:
        path = f"/jobs/{job_id}/analysis"
        response = send_request(app, path, method="POST", headers={"HTTP_X_API_KEY": "test-one"})
        assert response["status"] == 200
        document = json.loads(response["body"])
        proposal = document["proposal"]
        saved = send_request(
            app,
            f"{path}/{proposal['id']}/decision",
            method="PUT",
            body=json.dumps({"choice": choice, "comment": f"operator-{choice}"}).encode(),
            headers={"HTTP_X_API_KEY": "test-one"},
        )
        assert saved["status"] == 200
        saved_document = json.loads(saved["body"])
        assert saved_document["decision"]["choice"] == choice
        assert saved_document["proposal"]["status"] == ("accepted" if choice == "accept" else "rejected")
        assert gateway.get(job_id) == before[job_id]

    assert tool.analyze.call_count == 2


def test_running_and_unknown_jobs_are_rejected_before_tool_call(analysis_gateway, send_request):
    gateway, _, body, tool = analysis_gateway
    running, _ = gateway.create("client-one", "analysis-running", body)
    now = datetime.now(UTC)
    JobLifecycle(gateway).start(
        running.id,
        "worker",
        now,
        lease_expires_at=now + timedelta(seconds=30),
        deadline_at=now + timedelta(minutes=5),
    )
    app = create_app(gateway, KEYS)
    running_response = send_request(
        app, f"/jobs/{running.id}/analysis", method="POST", headers={"HTTP_X_API_KEY": "test-one"}
    )
    unknown_response = send_request(
        app,
        "/jobs/22222222-2222-4222-8222-222222222222/analysis",
        method="POST",
        headers={"HTTP_X_API_KEY": "test-one"},
    )
    assert running_response["status"] == 409
    assert json.loads(running_response["body"])["error"]["code"] == "job_not_analyzable"
    assert unknown_response["status"] == 404
    assert json.loads(unknown_response["body"])["error"]["code"] == "job_not_found"
    tool.analyze.assert_not_called()


def test_parallel_analysis_calls_tool_once_and_returns_one_proposal(analysis_gateway, send_request):
    gateway, _, body, tool = analysis_gateway
    job, _ = gateway.create("client-one", "analysis-parallel", body)
    now = datetime.now(UTC)
    JobLifecycle(gateway).fail_to_start(job.id, JobFailure("strategy_unavailable", "private"), now)
    original = gateway.get(job.id)
    app = create_app(gateway, KEYS)
    barrier = Barrier(2)

    def request():
        barrier.wait(timeout=5)
        return send_request(app, f"/jobs/{job.id}/analysis", method="POST", headers={"HTTP_X_API_KEY": "test-one"})

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(lambda _: request(), range(2)))

    assert [response["status"] for response in responses] == [200, 200]
    assert json.loads(responses[0]["body"]) == json.loads(responses[1]["body"])
    assert tool.analyze.call_count == 1
    assert gateway.get(job.id) == original


def test_decision_retry_after_lost_response_is_idempotent_and_conflict_is_safe(analysis_gateway, send_request):
    gateway, _, body, _ = analysis_gateway
    job, _ = gateway.create("client-one", "analysis-decision", body)
    now = datetime.now(UTC)
    JobLifecycle(gateway).fail_to_start(job.id, JobFailure("strategy_unavailable", "private"), now)
    app = create_app(gateway, KEYS)
    path = f"/jobs/{job.id}/analysis"
    proposal = json.loads(send_request(app, path, method="POST", headers={"HTTP_X_API_KEY": "test-one"})["body"])[
        "proposal"
    ]
    decision_path = f"{path}/{proposal['id']}/decision"
    request_body = {"choice": "accept", "comment": "Сверю журнал"}
    first = send_request(
        app,
        decision_path,
        method="PUT",
        body=json.dumps(request_body).encode(),
        headers={"HTTP_X_API_KEY": "test-one"},
    )
    retry = send_request(
        app,
        decision_path,
        method="PUT",
        body=json.dumps(request_body).encode(),
        headers={"HTTP_X_API_KEY": "test-one"},
    )
    conflict = send_request(
        app,
        decision_path,
        method="PUT",
        body=json.dumps({"choice": "reject", "comment": "Другой оператор"}).encode(),
        headers={"HTTP_X_API_KEY": "test-one"},
    )
    assert first["status"] == retry["status"] == 200
    assert json.loads(first["body"]) == json.loads(retry["body"])
    assert json.loads(first["body"])["decision"]["decided_at"] == json.loads(retry["body"])["decision"]["decided_at"]
    assert conflict["status"] == 409
    assert json.loads(conflict["body"])["error"]["code"] == "analysis_decision_conflict"


def test_parallel_opposite_decisions_keep_one_winner(analysis_gateway, send_request):
    gateway, _, body, _ = analysis_gateway
    job, _ = gateway.create("client-one", "analysis-decision-race", body)
    now = datetime.now(UTC)
    JobLifecycle(gateway).fail_to_start(job.id, JobFailure("strategy_unavailable", "private"), now)
    app = create_app(gateway, KEYS)
    path = f"/jobs/{job.id}/analysis"
    proposal = json.loads(send_request(app, path, method="POST", headers={"HTTP_X_API_KEY": "test-one"})["body"])[
        "proposal"
    ]
    decision_path = f"{path}/{proposal['id']}/decision"
    barrier = Barrier(2)

    def decide(choice):
        barrier.wait(timeout=5)
        return send_request(
            app,
            decision_path,
            method="PUT",
            body=json.dumps({"choice": choice, "comment": choice}).encode(),
            headers={"HTTP_X_API_KEY": "test-one"},
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(decide, ("accept", "reject")))

    assert sorted(response["status"] for response in responses) == [200, 409]
    winner = next(response for response in responses if response["status"] == 200)
    saved = send_request(app, path, headers={"HTTP_X_API_KEY": "test-one"})
    assert saved["status"] == 200
    assert json.loads(saved["body"]) == json.loads(winner["body"])


def test_analysis_events_link_job_and_proposal_without_request_data(analysis_gateway, send_request, caplog):
    caplog.set_level(logging.INFO, logger="tradelab.events")
    gateway, _, body, _ = analysis_gateway
    job, _ = gateway.create("client-one", "analysis-events", body)
    now = datetime.now(UTC)
    JobLifecycle(gateway).fail_to_start(job.id, JobFailure("strategy_unavailable", "hidden provider text"), now)
    app = create_app(gateway, KEYS)
    analysis_id = "11111111-1111-4111-8111-111111111111"
    decision_id = "22222222-2222-4222-8222-222222222222"
    path = f"/jobs/{job.id}/analysis"
    created = send_request(
        app,
        path,
        method="POST",
        headers={"HTTP_X_API_KEY": "test-one", "HTTP_X_CORRELATION_ID": analysis_id},
    )
    proposal = json.loads(created["body"])["proposal"]
    saved = send_request(
        app,
        f"{path}/{proposal['id']}/decision",
        method="PUT",
        body=json.dumps({"choice": "accept", "comment": "secret operator note"}).encode(),
        headers={"HTTP_X_API_KEY": "test-one", "HTTP_X_CORRELATION_ID": decision_id},
    )
    conflict = send_request(
        app,
        f"{path}/{proposal['id']}/decision",
        method="PUT",
        body=json.dumps({"choice": "reject", "comment": "secret conflicting note"}).encode(),
        headers={"HTTP_X_API_KEY": "test-one"},
    )
    unknown_proposal = "invalid-identifier"
    unknown = send_request(
        app,
        f"{path}/{unknown_proposal}/decision",
        method="PUT",
        body=json.dumps({"choice": "reject", "comment": "unknown"}).encode(),
        headers={"HTTP_X_API_KEY": "test-one"},
    )
    assert (created["status"], saved["status"], conflict["status"], unknown["status"]) == (200, 200, 409, 404)
    events = [
        json.loads(record.getMessage())
        for record in caplog.records
        if record.name == "tradelab.events"
        and record.getMessage().find('"job_id":') >= 0
        and json.loads(record.getMessage()).get("job_id") == job.id
    ]
    analysis_events = [event for event in events if event["operation"] == "job.analysis.request"]
    decision_events = [event for event in events if event["operation"] == "job.analysis.decide"]
    assert analysis_events[-1]["correlation_id"] == analysis_id
    assert decision_events[0]["correlation_id"] == decision_id
    assert analysis_events[-1]["proposal_id"] == proposal["id"]
    assert decision_events[0]["proposal_id"] == proposal["id"]
    refusal = next(event for event in decision_events if event.get("error_code") == "analysis_decision_conflict")
    assert refusal["outcome"] == "failed"
    assert refusal["error_code"] == "analysis_decision_conflict"
    assert refusal["proposal_id"] == proposal["id"]
    unknown_event = next(event for event in decision_events if event.get("error_code") == "analysis_proposal_not_found")
    assert "proposal_id" not in unknown_event
    assert "secret operator note" not in caplog.text
    assert "hidden provider text" not in caplog.text
    assert unknown_proposal not in caplog.text


def test_other_client_and_missing_job_have_identical_error(setup, send_request):
    gateway, _, body = setup
    created = send_create(send_request, gateway, body)
    foreign = send_request(
        create_app(gateway, KEYS), created["headers"]["Location"], headers={"HTTP_X_API_KEY": "test-two"}
    )
    missing = send_request(
        create_app(gateway, KEYS), "/jobs/22222222-2222-4222-8222-222222222222", headers={"HTTP_X_API_KEY": "test-two"}
    )
    for response in (foreign, missing):
        assert response["status"] == 404
        assert_schema(response, "Error")
    foreign_error = json.loads(foreign["body"])["error"]
    missing_error = json.loads(missing["body"])["error"]
    foreign_error.pop("correlation_id")
    missing_error.pop("correlation_id")
    assert foreign_error == missing_error


@pytest.mark.parametrize(
    ("change", "status", "code"),
    [
        ({"ticker": None}, 422, "invalid_params"),
        ({"ticker": "\ud800"}, 422, "invalid_params"),
        ({"\ud800": 1}, 422, "invalid_params"),
        ({"strategy": "missing"}, 422, "unknown_operation"),
        ({"period": {"start": "2024-01-01", "end": "2023-01-01"}}, 422, "invalid_params"),
        ({"params": {"extra": 1}}, 422, "invalid_params"),
        ({"initial_capital": "0"}, 422, "invalid_params"),
        ({"extra": 1}, 422, "invalid_params"),
    ],
)
def test_http_validation_errors_leave_no_job_or_key(setup, send_request, change, status, code):
    gateway, _, body = setup
    response = send_create(send_request, gateway, {**body, **change})
    assert response["status"] == status
    assert json.loads(response["body"])["error"]["code"] == code
    assert_schema(response, "Error")
    with sqlite3.connect(gateway.database) as connection:
        assert connection.execute("SELECT count(*) FROM jobs").fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM job_keys").fetchone()[0] == 0
    assert send_create(send_request, gateway, body)["status"] == 202


@pytest.mark.parametrize(
    ("raw", "headers", "status", "code"),
    [
        (b"{}", {}, 401, "unauthorized"),
        (b"{}", {"HTTP_X_API_KEY": "test-one"}, 400, "missing_idempotency_key"),
        (b"{}", {**HEADERS, "HTTP_IDEMPOTENCY_KEY": "!"}, 400, "invalid_idempotency_key"),
        (b"[]", HEADERS, 400, "malformed_request"),
        (b"{broken", HEADERS, 400, "malformed_request"),
        (b'{"ticker":NaN}', HEADERS, 400, "malformed_request"),
        (b'{"ticker":1e9999}', HEADERS, 400, "malformed_request"),
        (b'{"ticker":"one","ticker":"two"}', HEADERS, 400, "malformed_request"),
        (b"x" * 65537, HEADERS, 413, "payload_too_large"),
    ],
)
def test_http_request_errors_follow_openapi(setup, send_request, raw, headers, status, code):
    gateway, _, _ = setup
    response = send_request(create_app(gateway, KEYS), method="POST", body=raw, headers=headers)
    assert response["status"] == status
    assert json.loads(response["body"])["error"]["code"] == code
    assert_schema(response, "Error")


def test_concurrent_requests_and_conflicting_key(setup, send_request):
    gateway, _, body = setup
    barrier = Barrier(2)

    def create(_):
        barrier.wait(timeout=5)
        connection = JobGateway(gateway.database, gateway.registry, gateway.instruments)
        return send_create(send_request, connection, body)

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(create, range(2)))
    assert sorted(item["status"] for item in results) == [200, 202]
    assert len({json.loads(item["body"])["id"] for item in results}) == 1
    conflict = send_create(send_request, gateway, {**body, "initial_capital": "2000.00"})
    assert conflict["status"] == 409
    assert_schema(conflict, "Error")


def test_replay_uses_canonical_json_and_client_scoped_key(setup, send_request):
    gateway, _, body = setup
    first = send_create(send_request, gateway, body)
    reordered = {"period": body["period"], "strategy": body["strategy"], "ticker": body["ticker"]}

    replayed = send_create(send_request, gateway, reordered)
    other_client = send_create(send_request, gateway, body, api_key="test-two")

    assert first["status"] == 202
    assert replayed["status"] == 200
    assert json.loads(replayed["body"])["id"] == json.loads(first["body"])["id"]
    assert other_client["status"] == 202
    assert json.loads(other_client["body"])["id"] != json.loads(first["body"])["id"]
    with sqlite3.connect(gateway.database) as connection:
        assert connection.execute("SELECT count(*) FROM jobs").fetchone()[0] == 2
        assert connection.execute("SELECT count(*) FROM job_keys").fetchone()[0] == 2


def test_expired_key_creates_new_job_and_preserves_old_ownership(setup, send_request):
    gateway, _, body = setup
    first = send_create(send_request, gateway, body)
    first_id = json.loads(first["body"])["id"]
    created_at = datetime.fromisoformat(json.loads(first["body"])["created_at"])
    with sqlite3.connect(gateway.database) as connection:
        expires_at = connection.execute("SELECT expires_at FROM job_keys").fetchone()[0]
        assert expires_at == int(created_at.timestamp()) + 86400
        connection.execute("UPDATE job_keys SET expires_at=0")

    second = send_create(send_request, gateway, body)

    assert second["status"] == 202
    assert second["headers"]["Location"] != first["headers"]["Location"]
    second_id = json.loads(second["body"])["id"]
    assert "idempotency_key" not in json.loads(first["body"])
    assert "idempotency_key" not in json.loads(second["body"])
    assert send_request(create_app(gateway, KEYS), first["headers"]["Location"], headers=HEADERS)["status"] == 200
    with sqlite3.connect(gateway.database) as connection:
        assert connection.execute(
            "SELECT job_id, idempotency_key FROM job_creation_keys ORDER BY rowid"
        ).fetchall() == [(first_id, "test-key"), (second_id, "test-key")]
        assert connection.execute("SELECT count(*) FROM job_keys").fetchone()[0] == 1


def test_purge_expired_keys_preserves_live_keys_jobs_and_diagnostic_keys(setup, send_request):
    gateway, _, body = setup
    for key in ("expired-one", "expired-two", "live"):
        assert send_create(send_request, gateway, body, key=key)["status"] == 202
    with sqlite3.connect(gateway.database) as connection:
        connection.execute("UPDATE job_keys SET expires_at=0 WHERE idempotency_key LIKE 'expired-%'")

    assert gateway.purge_expired_keys() == 2

    with sqlite3.connect(gateway.database) as connection:
        assert connection.execute("SELECT idempotency_key FROM job_keys").fetchall() == [("live",)]
        assert connection.execute("SELECT count(*) FROM jobs").fetchone()[0] == 3
        assert connection.execute("SELECT count(*) FROM job_creation_keys").fetchone()[0] == 3


def test_replay_at_active_limit_succeeds_before_catalog_validation(setup, send_request):
    gateway, _, body = setup
    for index in range(20):
        assert send_create(send_request, gateway, body, key=str(index))["status"] == 202
    limited = send_create(send_request, gateway, body, key="new")
    assert limited["status"] == 429
    gateway.registry._tools.clear()
    replay = send_create(send_request, gateway, body, key="0")
    assert replay["status"] == 200


def test_concurrent_replay_creates_only_twentieth_active_job(setup, send_request):
    gateway, _, body = setup
    for index in range(19):
        assert send_create(send_request, gateway, body, key=str(index))["status"] == 202
    barrier = Barrier(2)

    def create(_):
        barrier.wait(timeout=5)
        connection = JobGateway(gateway.database, gateway.registry, gateway.instruments)
        return send_create(send_request, connection, body)

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(create, range(2)))

    assert sorted(item["status"] for item in results) == [200, 202]
    assert len({json.loads(item["body"])["id"] for item in results}) == 1
    with sqlite3.connect(gateway.database) as connection:
        assert connection.execute("SELECT count(*) FROM jobs").fetchone()[0] == 20
        assert connection.execute("SELECT count(*) FROM job_keys").fetchone()[0] == 20


@pytest.mark.parametrize(
    ("path", "method", "allowed"),
    [
        ("/jobs", "GET", "POST"),
        ("/jobs/11111111-1111-4111-8111-111111111111", "POST", "GET"),
        ("/jobs/11111111-1111-4111-8111-111111111111/result", "POST", "GET"),
    ],
)
def test_http_method_error_advertises_allowed_method(setup, send_request, path, method, allowed):
    gateway, _, _ = setup
    response = send_request(create_app(gateway, KEYS), path, method, headers=HEADERS)
    assert response["status"] == 405
    assert response["headers"]["Allow"] == allowed
    assert_schema(response, "Error")


@pytest.mark.parametrize("state", ["failed", "canceled"])
def test_unsuccessful_job_has_no_result(setup, send_request, state):
    gateway, _, body = setup
    created = send_create(send_request, gateway, body)
    job_id = json.loads(created["body"])["id"]
    lifecycle = JobLifecycle(gateway)
    now = datetime.now(UTC)
    if state == "failed":
        lifecycle.fail_to_start(job_id, JobFailure("strategy_unavailable", "Версия недоступна"), now)
    else:
        lifecycle.cancel(job_id, now)
    app = create_app(gateway, KEYS)
    response = send_request(app, f"/jobs/{job_id}/result", headers=HEADERS)
    assert response["status"] == 409
    assert_schema(response, "Error")
    assert json.loads(response["body"])["error"]["code"] == "result_not_available"
    status = send_request(app, f"/jobs/{job_id}", headers=HEADERS)
    assert_schema(status, "Job")


def test_http_server_accepts_create_and_read_over_socket(setup):
    gateway, _, body = setup
    with make_server("127.0.0.1", 0, create_app(gateway, KEYS)) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            origin = f"http://127.0.0.1:{server.server_port}"
            headers = {"X-API-Key": "test-one", "Idempotency-Key": "network-key", "Content-Type": "application/json"}
            with urlopen(
                Request(origin + "/jobs", data=json.dumps(body).encode(), headers=headers), timeout=5
            ) as response:
                assert response.status == 202
                document = json.load(response)
                location = response.headers["Location"]
            with urlopen(Request(origin + location, headers={"X-API-Key": "test-one"}), timeout=5) as response:
                assert response.status == 200
                assert json.load(response)["id"] == document["id"]
        finally:
            server.shutdown()
            worker.join(timeout=5)
        assert not worker.is_alive()


def test_sql_failure_while_linking_owner_rolls_back_job_and_key(setup, send_request):
    gateway, _, body = setup
    with sqlite3.connect(gateway.database) as connection:
        connection.execute(
            "CREATE TRIGGER owner_failure BEFORE INSERT ON job_access "
            "BEGIN SELECT RAISE(ABORT, 'private SQL failure'); END"
        )
    response = send_create(send_request, gateway, body)
    assert response["status"] == 500
    assert_schema(response, "Error")
    assert b"private" not in response["body"]
    with sqlite3.connect(gateway.database) as connection:
        assert connection.execute("SELECT count(*) FROM jobs").fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM job_keys").fetchone()[0] == 0
        connection.execute("DROP TRIGGER owner_failure")
    assert send_create(send_request, gateway, body)["status"] == 202


def test_sql_failure_while_saving_key_rolls_back_job_and_owner(setup, send_request):
    gateway, _, body = setup
    with sqlite3.connect(gateway.database) as connection:
        connection.execute(
            "CREATE TRIGGER key_failure BEFORE INSERT ON job_keys "
            "BEGIN SELECT RAISE(ABORT, 'private key failure'); END"
        )

    response = send_create(send_request, gateway, body)

    assert response["status"] == 500
    assert_schema(response, "Error")
    assert b"private" not in response["body"]
    with sqlite3.connect(gateway.database) as connection:
        assert connection.execute("SELECT count(*) FROM jobs").fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM job_access").fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM job_creation_keys").fetchone()[0] == 0
        assert connection.execute("SELECT count(*) FROM job_keys").fetchone()[0] == 0
        connection.execute("DROP TRIGGER key_failure")
    assert send_create(send_request, gateway, body)["status"] == 202


@pytest.mark.parametrize("schema_version", [3, 4])
def test_upgrade_preserves_legacy_keys_before_cleanup(setup, send_request, schema_version):
    gateway, _, body = setup
    first = send_create(send_request, gateway, body, key="expired-legacy")
    second = send_create(send_request, gateway, body, key="live-legacy")
    first_id = json.loads(first["body"])["id"]
    second_id = json.loads(second["body"])["id"]
    connection = sqlite3.connect(gateway.database)
    try:
        with connection:
            connection.execute("UPDATE job_keys SET expires_at=0 WHERE job_id=?", (first_id,))
            connection.execute("DELETE FROM job_creation_keys")
            connection.execute("DELETE FROM schema_migrations WHERE version='005_backfill_creation_keys.sql'")
            if schema_version == 3:
                connection.execute("DROP TABLE job_creation_keys")
                connection.execute("DELETE FROM schema_migrations WHERE version='004_job_creation_keys.sql'")
    finally:
        connection.close()

    migrate(gateway.database)
    migrate(gateway.database)
    assert gateway.purge_expired_keys() == 1

    connection = sqlite3.connect(gateway.database)
    try:
        assert set(connection.execute("SELECT job_id, idempotency_key FROM job_creation_keys")) == {
            (first_id, "expired-legacy"), (second_id, "live-legacy"),
        }
        assert connection.execute("SELECT count(*) FROM jobs").fetchone()[0] == 2
        assert connection.execute("SELECT idempotency_key FROM job_keys").fetchall() == [("live-legacy",)]
    finally:
        connection.close()
    assert gateway.get_owned("client-one", first_id).id == first_id
    replay = send_create(send_request, gateway, body, key="live-legacy")
    assert replay["status"] == 200
    assert json.loads(replay["body"])["id"] == second_id


def test_cleanup_retries_after_transient_sqlite_error(caplog):
    gateway = Mock()
    gateway.purge_expired_keys.side_effect = [sqlite3.OperationalError("database is locked"), 0]
    stop = Mock()
    stop.wait.side_effect = [False, True]

    purge_expired_keys_hourly(gateway, stop)

    assert gateway.purge_expired_keys.call_count == 2
    assert stop.wait.call_args_list == [call(KEY_CLEANUP_INTERVAL_SECONDS)] * 2
    assert "Ошибка очистки ключей" in caplog.text
    assert "database is locked" not in caplog.text


@pytest.mark.parametrize("outcome", ["completed", "failed"])
def test_job_events_link_create_replay_worker_and_state_without_secrets(setup, send_request, caplog, outcome):
    caplog.set_level(logging.INFO, logger="tradelab.events")
    gateway, snapshot, body = setup
    secret = "artificial-secret-for-p7"
    app = create_app(gateway, {secret: "test-client"})
    headers = {"HTTP_X_API_KEY": secret, "HTTP_IDEMPOTENCY_KEY": secret}
    created = send_request(app, method="POST", body=json.dumps(body).encode(), headers=headers)
    replayed = send_request(app, method="POST", body=json.dumps(body).encode(), headers=headers)
    assert (created["status"], replayed["status"]) == (202, 200)
    job_id = json.loads(created["body"])["id"]

    class MarketData:
        def load_snapshot(self, *args, **kwargs):
            raise MarketDataError("market_data_unavailable", secret)

    reopened = JobGateway(gateway.database, gateway.registry, gateway.instruments)
    now = datetime.now(UTC)
    runner = JobRunner(
        lifecycle=JobLifecycle(reopened),
        registry=reopened.registry,
        engine=BacktestEngine(Dispatcher(reopened.registry)),
        clock=lambda: now,
        market_data=MarketData(),
    )
    job = runner.run(
        job_id,
        snapshot if outcome == "completed" else None,
        "worker",
        now,
        lease_expires_at=now + timedelta(seconds=30),
        deadline_at=now + timedelta(minutes=5),
    )
    state = send_request(app, created["headers"]["Location"], headers=headers)
    assert state["status"] == 200 and json.loads(state["body"])["state"] == outcome
    assert job.state.value == outcome

    create_id, replay_id, state_id = (response["headers"]["X-Correlation-ID"] for response in (created, replayed, state))
    assert len({create_id, replay_id, state_id}) == 3
    assert job.creation_correlation_id == create_id
    events = [json.loads(record.getMessage()) for record in caplog.records if record.name == "tradelab.events"]
    assert [event["event"] for event in events] == [
        "http.request", "http.request", "job.started", "job.finished", "http.request",
    ]
    assert [event["operation"] for event in events] == [
        "job.create", "job.create", "backtest", "backtest", "job.read",
    ]
    assert {event["job_id"] for event in events} == {job_id}
    assert [event["correlation_id"] for event in events] == [create_id, replay_id, create_id, create_id, state_id]
    assert all(datetime.fromisoformat(event["time"]).tzinfo is not None for event in events)
    finished = events[3]
    assert finished["outcome"] == outcome
    assert finished["level"] == ("WARNING" if outcome == "failed" else "INFO")
    assert finished.get("error_code") == ("market_data_unavailable" if outcome == "failed" else None)
    assert secret not in caplog.text
