from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
import json
import os
import sqlite3
import subprocess
import sys
from threading import Barrier
import time
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit
from uuid import uuid4

import psycopg
from psycopg import sql
import pytest

from iss_fake import FakeResponse, HttpFake
from test_http_api import api_request, free_port, job_body, run_worker, running_server, server_environment

from tradelab.domain.instrument_catalog import InMemoryInstrumentCatalog
from tradelab.domain.job import InvalidTransition, Job, JobFailure
from tradelab.domain.job_lifecycle import JobLifecycle
from tradelab.domain.registry import Registry
from tradelab.domain.strategies import register_builtin_strategies
from tradelab.http.jobs import JobGateway
from tradelab.storage.import_sqlite import import_sqlite
from tradelab.storage.migrate import migrate
from tradelab.storage.postgres_job_repository import PostgreSQLJobRepository
from tradelab.storage.sqlite_job_repository import SQLiteJobRepository


@pytest.fixture
def postgres_url():
    url = os.environ.get("TRADELAB_TEST_POSTGRES_DSN")
    if not url:
        pytest.skip("TRADELAB_TEST_POSTGRES_DSN is required for the PostgreSQL integration tests")

    schema = f"p7_test_{uuid4().hex}"
    identifier = sql.Identifier(schema)
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(identifier))
    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query))
    query["options"] = f"{query.get('options', '')} -c search_path={schema}".strip()
    test_url = urlunsplit(parts._replace(query=urlencode(query, quote_via=quote)))
    try:
        migrate(test_url)
        yield test_url
    finally:
        with psycopg.connect(url, autocommit=True) as connection:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(identifier))


def test_p7_3_readiness_requires_writable_postgres(postgres_url):
    parts = urlsplit(postgres_url)
    options = dict(parse_qsl(parts.query))
    options["options"] += " -c default_transaction_read_only=on"
    read_only = urlunsplit(parts._replace(query=urlencode(options, quote_via=quote)))
    for url, expected in [(postgres_url, 200), (read_only, 503)]:
        port = free_port()
        with running_server(url, port, "EXMPL"):
            assert api_request(port, "/health", api_key=None)["status"] == expected
            assert api_request(port, "/health/live", api_key=None)["status"] == 200


def test_p7_3_liveness_responds_while_readiness_waits_for_postgres(postgres_url):
    port = free_port()
    with running_server(postgres_url, port, "EXMPL"), ThreadPoolExecutor(max_workers=1) as pool:
        with psycopg.connect(postgres_url) as blocker:
            blocker.execute("LOCK TABLE jobs IN ACCESS EXCLUSIVE MODE")
            readiness = pool.submit(api_request, port, "/health", api_key=None)

            # Запускаем liveness, только когда PostgreSQL уже заблокировала запрос readiness.
            waiting = (
                "SELECT 1 FROM pg_locks WHERE relation = 'jobs'::regclass "
                "AND mode = 'AccessShareLock' AND NOT granted "
                "AND pg_backend_pid() = ANY(pg_blocking_pids(pid))"
            )
            deadline = time.monotonic() + 3
            while blocker.execute(waiting).fetchone() is None:
                if readiness.done() or time.monotonic() >= deadline:
                    pytest.fail("PostgreSQL не зафиксировала ожидание /health на таблице jobs")
                time.sleep(0.01)

            assert api_request(port, "/health/live", api_key=None)["status"] == 200
            assert blocker.execute(waiting).fetchone(), "/health/live ответил только после завершения запроса к БД"
            assert readiness.result(timeout=5)["status"] == 503

        assert api_request(port, "/health", api_key=None)["status"] == 200


def test_p8_4_concurrent_proposal_and_decision_persist_one_winner(postgres_url, contract_cases):
    ticker = contract_cases["instrument"]["ticker"]
    port = free_port()
    with running_server(postgres_url, port, ticker), ThreadPoolExecutor(max_workers=2) as pool:
        created = api_request(port, "/jobs", method="POST", body=job_body(contract_cases), key="analysis-race")
        assert created["status"] == 202
        job_id = created["body"]["id"]
        path = created["headers"]["Location"] + "/analysis"
        gateway = JobGateway(postgres_url, Registry(), InMemoryInstrumentCatalog({ticker}))
        JobLifecycle(gateway).fail_to_start(
            job_id, JobFailure("strategy_unavailable", "Fixture: стратегия недоступна"), datetime.now(UTC)
        )
        analysis_start = Barrier(2, timeout=5)

        def analyze():
            analysis_start.wait()
            return api_request(port, path, method="POST")

        analyses = [pool.submit(analyze) for _ in range(2)]
        first, second = [future.result(timeout=10) for future in analyses]
        assert first["status"] == second["status"] == 200
        assert first["body"] == second["body"]
        proposal_id = first["body"]["proposal"]["id"]
        decision_path = path + f"/{proposal_id}/decision"
        decision_start = Barrier(2, timeout=5)

        def decide(choice):
            decision_start.wait()
            return api_request(port, decision_path, method="PUT", body={"choice": choice, "comment": choice})

        decisions = [pool.submit(decide, choice) for choice in ("accept", "reject")]
        results = [future.result(timeout=10) for future in decisions]
        assert sorted(result["status"] for result in results) == [200, 409]
        winner = next(result for result in results if result["status"] == 200)
        assert api_request(port, path)["body"] == winner["body"]
        decision = winner["body"]["decision"]
        retry = api_request(
            port, decision_path, method="PUT", body={"choice": decision["choice"], "comment": decision["comment"]}
        )
        assert retry["status"] == 200 and retry["body"] == winner["body"]


def test_sqlite_job_transfers_and_runs_in_postgres(tmp_path, postgres_url, contract_cases):
    sqlite_path = tmp_path / "jobs.sqlite3"
    migrate(sqlite_path)
    instrument = contract_cases["instrument"]
    body = job_body(contract_cases)
    sqlite_port = free_port()
    with running_server(sqlite_path, sqlite_port, instrument["ticker"]):
        created = api_request(sqlite_port, "/jobs", method="POST", body=body, key="migration-check")
    assert created["status"] == 202
    job_id = created["body"]["id"]
    path = created["headers"]["Location"]

    environment = server_environment(instrument["ticker"])
    environment["TRADELAB_DATABASE_URL"] = postgres_url
    for _ in range(2):
        transferred = subprocess.run(
            [sys.executable, "-m", "tradelab.storage.import_sqlite", str(sqlite_path)],
            env=environment, encoding="utf-8", capture_output=True, check=True, timeout=15,
        )
        assert "PostgreSQL: 1" in transferred.stdout

    postgres_port = free_port()
    with running_server(postgres_url, postgres_port, instrument["ticker"]):
        assert api_request(postgres_port, path)["body"] == created["body"]
        assert api_request(postgres_port, path, api_key="test-two")["status"] == 404
        replayed = api_request(postgres_port, "/jobs", method="POST", body=body, key="migration-check")
        assert replayed["status"] == 200 and replayed["body"]["id"] == job_id

        rows = [
            [int(bar[key]) for key in ("open", "high", "low", "close", "volume")]
            + [f'{bar["trading_date"]} 10:00:00', f'{bar["trading_date"]} 21:00:00']
            for bar in contract_cases["bars"]
        ]
        columns = ["open", "high", "low", "close", "volume", "begin", "end"]
        responses = [
            FakeResponse(json.dumps({"candles": {"columns": columns, "data": data}}).encode())
            for data in (rows, [])
        ]
        with HttpFake(responses) as fake:
            run_worker(postgres_url, job_id, instrument, fake.url)
        assert len(fake.requests) == 2
        status = api_request(postgres_port, path)
        result = api_request(postgres_port, path + "/result")
        assert status["body"]["state"] == "completed"
        assert result["status"] == 200 and result["body"]["job_id"] == job_id
        assert result["body"]["snapshot_id"] == status["body"]["snapshot_id"]

    job = PostgreSQLJobRepository(postgres_url).get(job_id)
    assert job.creation_correlation_id == created["headers"]["X-Correlation-ID"]


def test_postgres_serializes_idempotency_and_job_claim(postgres_url, contract_cases):
    registry = Registry()
    register_builtin_strategies(registry)
    catalog = InMemoryInstrumentCatalog({contract_cases["instrument"]["ticker"]})
    gateway = JobGateway(postgres_url, registry, catalog)
    migrate(postgres_url)

    def create(_):
        return gateway.create("client", "retry", job_body(contract_cases))

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(create, range(2)))
        assert sorted(replayed for _, replayed in results) == [False, True]
        assert len({job.id for job, _ in results}) == 1
        job = results[0][0]
        now = datetime.now(UTC)
        lifecycle = JobLifecycle(PostgreSQLJobRepository(postgres_url))

        def claim(worker):
            try:
                lifecycle.start(
                    job.id, worker, now, lease_expires_at=now + timedelta(seconds=30),
                    deadline_at=now + timedelta(minutes=5),
                )
            except InvalidTransition:
                return False
            return True

        assert sorted(pool.map(claim, ("first", "second"))) == [False, True]


def test_conflicting_import_rolls_back_other_jobs(tmp_path, postgres_url):
    source = tmp_path / "jobs.sqlite3"
    migrate(source)
    now = datetime.now(UTC)
    existing = Job(str(uuid4()), now).enqueue(now)
    other = Job(str(uuid4()), now).enqueue(now)
    sqlite = SQLiteJobRepository(source)
    postgres = PostgreSQLJobRepository(postgres_url)
    sqlite.add(existing)
    sqlite.add(other)
    postgres.add(existing)
    with sqlite.connection() as connection:
        connection.execute("INSERT INTO job_access VALUES (?, ?)", (existing.id, "source-client"))
    with postgres.connection() as connection:
        connection.execute("INSERT INTO job_access VALUES (%s, %s)", (existing.id, "destination-client"))

    with pytest.raises(ValueError, match="job_access"):
        import_sqlite(source, postgres_url)
    with pytest.raises(KeyError):
        postgres.get(other.id)
    assert postgres.get(existing.id) == existing
    with postgres.connection() as connection:
        assert connection.execute("SELECT client_id FROM job_access").fetchone() == ("destination-client",)


@pytest.mark.parametrize("schema_version", [3, 4])
def test_import_makes_creation_key_available_from_older_sqlite(tmp_path, postgres_url, schema_version):
    source = tmp_path / "legacy.sqlite3"
    migrate(source)
    now = datetime.now(UTC)
    queued = Job(str(uuid4()), now).enqueue(now)
    sqlite = SQLiteJobRepository(source)
    sqlite.add(queued)
    with sqlite.connection() as connection:
        connection.execute("INSERT INTO job_keys VALUES (?, ?, ?, ?, ?)", (queued.id, "client", "legacy", "tag", 1))
        if schema_version == 3:
            connection.execute("DROP TABLE job_creation_keys")

    assert import_sqlite(source, postgres_url) == 1
    with PostgreSQLJobRepository(postgres_url).connection() as connection:
        assert connection.execute("SELECT job_id, idempotency_key FROM job_creation_keys").fetchone() == (
            queued.id, "legacy",
        )


def test_import_rejects_missing_sqlite_and_non_postgres_destination(tmp_path, postgres_url):
    missing = tmp_path / "missing.sqlite3"
    with pytest.raises(ValueError, match="URL PostgreSQL"):
        import_sqlite(missing, str(tmp_path / "destination"))
    with pytest.raises(sqlite3.OperationalError):
        import_sqlite(missing, postgres_url)
    assert not missing.exists()
