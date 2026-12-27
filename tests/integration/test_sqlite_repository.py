from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
import sqlite3
import subprocess
import sys
from threading import Barrier

import pytest

from tradelab.domain.job import InvalidTransition, Job, JobFailure, JobState
from tradelab.domain.job_lifecycle import JobLifecycle
from tradelab.storage.job_codec import dump_job
from tradelab.storage.migrate import migrate
from tradelab.storage.sqlite_job_repository import SQLiteJobRepository

NOW = datetime(2026, 11, 29, tzinfo=UTC)


@pytest.fixture(autouse=True)
def subprocess_environment(monkeypatch):
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).parents[2] / "src"))
    monkeypatch.setenv("PYTHONIOENCODING", "utf-8")


@pytest.fixture
def database(tmp_path):
    path = tmp_path / "jobs.sqlite3"
    migrate(path)
    return path


def test_migrations_on_empty_database_are_repeatable(tmp_path):
    path = tmp_path / "jobs.sqlite3"

    for _ in range(2):
        subprocess.run([sys.executable, "-m", "tradelab.storage.migrate", str(path)], check=True)

    with sqlite3.connect(path) as connection:
        assert connection.execute("SELECT version FROM schema_migrations ORDER BY version").fetchall() == [
            ("001_jobs.sql",),
            ("002_job_access.sql",),
            ("003_job_keys.sql",),
            ("004_job_creation_keys.sql",),
            ("005_backfill_creation_keys.sql",),
            ("007_job_analysis.sql",),
            ("008_job_analysis_decisions.sql",),
        ]
        assert connection.execute("SELECT count(*) FROM jobs").fetchone() == (0,)


@pytest.mark.parametrize("strategy", ["buy_and_hold", "sma_crossover"])
def test_completed_job_survives_a_new_process(database, core_factory, strategy):
    repository = SQLiteJobRepository(database)
    lifecycle = JobLifecycle(repository)
    core = core_factory()
    params = {"fast": 2, "slow": 3} if strategy == "sma_crossover" else {}
    queued = core.create_job(strategy=strategy, params=params)
    repository.add(queued)
    runner = core.new_runner(lifecycle=lifecycle)

    completed = core.run_job(queued.id, runner=runner)
    reloaded = SQLiteJobRepository(database).get(queued.id)
    child = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; from tradelab.storage.sqlite_job_repository import SQLiteJobRepository; "
            "from tradelab.storage.job_codec import dump_job; "
            "print(dump_job(SQLiteJobRepository(sys.argv[1]).get(sys.argv[2])))",
            str(database),
            queued.id,
        ],
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )

    assert reloaded == completed
    assert reloaded.state is JobState.COMPLETED
    assert reloaded.result is not None
    assert isinstance(reloaded.result.metrics.final_equity, Decimal)
    assert [entry.to_state for entry in reloaded.history] == list(
        (
            JobState.CREATED,
            JobState.QUEUED,
            JobState.RUNNING,
            JobState.COMPLETED,
        )
    )
    assert child.stdout.strip() == dump_job(completed)


def test_repository_preserves_missing_and_duplicate_id_behavior(database):
    repository = SQLiteJobRepository(database)
    job = Job("job", NOW)
    repository.add(job)

    with pytest.raises(ValueError, match="уже существует"):
        repository.add(Job("job", NOW, snapshot_id="other"))
    with pytest.raises(KeyError):
        repository.get("missing")
    assert repository.get(job.id) == job


def test_sql_failure_rolls_back_state_and_history(database):
    repository = SQLiteJobRepository(database)
    queued = Job("job", NOW).enqueue(NOW)
    repository.add(queued)
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TRIGGER fail_update BEFORE UPDATE ON jobs BEGIN SELECT RAISE(ABORT, 'disk'); END")

    with pytest.raises(sqlite3.IntegrityError, match="disk"):
        JobLifecycle(repository).cancel(queued.id, NOW)

    assert SQLiteJobRepository(database).get(queued.id) == queued


def test_callback_failure_rolls_back_and_releases_lock(database):
    repository = SQLiteJobRepository(database)
    job = Job("job", NOW)
    repository.add(job)

    def broken(current):
        current.enqueue(NOW)
        raise RuntimeError("change failed")

    with pytest.raises(RuntimeError, match="change failed"):
        repository.compare_and_set(job.id, JobState.CREATED, broken)

    assert repository.get(job.id) == job
    assert JobLifecycle(SQLiteJobRepository(database)).enqueue(job.id, NOW).state is JobState.QUEUED


def test_sql_failure_on_completion_preserves_running_job_and_allows_retry(database, core_factory):
    core = core_factory()
    queued = core.create_job(strategy="buy_and_hold", params={})
    repository = SQLiteJobRepository(database)
    repository.add(queued)
    lifecycle = JobLifecycle(repository)
    runner = core.new_runner(lifecycle=lifecycle)
    with sqlite3.connect(database) as connection:
        connection.execute(
            "CREATE TRIGGER fail_completion BEFORE UPDATE ON jobs "
            "WHEN json_extract(NEW.payload, '$.job.fields.state.value') = 'completed' "
            "BEGIN SELECT RAISE(ABORT, 'completion failed'); END"
        )

    with pytest.raises(sqlite3.IntegrityError, match="completion failed"):
        core.run_job(queued.id, runner=runner)

    running = SQLiteJobRepository(database).get(queued.id)
    assert running.state is JobState.RUNNING
    assert running.result is None
    assert running.finished_at is None
    assert [entry.to_state for entry in running.history] == [
        JobState.CREATED,
        JobState.QUEUED,
        JobState.RUNNING,
    ]
    assert running.history[:2] == queued.history
    with sqlite3.connect(database) as connection:
        connection.execute("DROP TRIGGER fail_completion")
    result = core.run_job(queued.id).result
    completed = lifecycle.complete(queued.id, "worker-1", result, core.clock())
    assert SQLiteJobRepository(database).get(queued.id) == completed
    assert completed.result == result
    assert len(completed.history) == len(running.history) + 1


def test_concurrent_connections_claim_one_job(database):
    repository = SQLiteJobRepository(database)
    repository.add(Job("job", NOW).enqueue(NOW))
    barrier = Barrier(2)

    def claim(worker):
        lifecycle = JobLifecycle(SQLiteJobRepository(database))
        barrier.wait(timeout=5)
        try:
            return lifecycle.start(
                "job", worker, NOW, lease_expires_at=NOW + timedelta(seconds=30), deadline_at=NOW + timedelta(minutes=5)
            )
        except InvalidTransition:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(claim, ("one", "two")))

    assert sum(outcome is not None for outcome in outcomes) == 1
    saved = repository.get("job")
    assert saved.state is JobState.RUNNING
    assert len(saved.history) == 3
    assert saved in outcomes


def test_compare_and_set_rechecks_state_and_worker(database):
    repository = SQLiteJobRepository(database)
    queued = Job("job", NOW).enqueue(NOW)
    repository.add(queued)

    def unexpected(current):
        pytest.fail("change must not be called")

    assert repository.compare_and_set("job", JobState.RUNNING, unexpected) is None
    assert repository.compare_and_set("job", JobState.QUEUED, unexpected, worker_id="other") is None
    assert repository.compare_and_set("job", JobState.QUEUED, lambda current: None) is None
    assert repository.get("job") == queued


def test_failed_job_is_readable_after_restart(database):
    repository = SQLiteJobRepository(database)
    repository.add(Job("job", NOW).enqueue(NOW))
    failed = JobLifecycle(repository).fail_to_start("job", JobFailure("strategy_unavailable", "Недоступна"), NOW)

    assert SQLiteJobRepository(database).get("job") == failed
