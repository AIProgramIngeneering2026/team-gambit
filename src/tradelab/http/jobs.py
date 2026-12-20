from dataclasses import replace
from datetime import UTC, datetime
from hashlib import sha256
import json

from tradelab.domain.job import JobState
from tradelab.domain.job_repository import InMemoryJobRepository
from tradelab.domain.job_service import JobService
from tradelab.storage.job_codec import dump_job, load_job
from tradelab.storage.sqlite_job_repository import SQLiteJobRepository

from .errors import APIError
from .validation import create_arguments, invalid


class JobGateway(SQLiteJobRepository):
    """HTTP-сценарий создания с владельцем и ключом в транзакции SQLite."""

    def __init__(self, database, registry, instruments, snapshots=None):
        super().__init__(database)
        self.registry = registry
        self.instruments = instruments
        self.snapshots = snapshots if snapshots is not None else {}

    def create(self, client_id, key, body, *, correlation_id=None):
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
        fingerprint = sha256(("POST /jobs\n" + canonical).encode("utf-8", errors="surrogatepass")).hexdigest()
        with self._connection() as connection:
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("BEGIN IMMEDIATE")
            now = connection.execute("SELECT unixepoch()").fetchone()[0]
            existing = connection.execute(
                "SELECT job_id, fingerprint FROM job_keys "
                "WHERE client_id = ? AND idempotency_key = ? AND expires_at > ?",
                (client_id, key, now),
            ).fetchone()
            if existing:
                if existing[1] != fingerprint:
                    raise APIError(
                        "idempotency_key_reused",
                        "Ключ уже использован для другого запроса",
                        {
                            "field": "Idempotency-Key",
                            "reason": "different_request",
                            "job_id": existing[0],
                        },
                    )
                return self._get(connection, existing[0]), True
            arguments = create_arguments(body)
            pending = InMemoryJobRepository()
            service = JobService(
                repository=pending,
                registry=self.registry,
                instruments=self.instruments,
                clock=lambda: datetime.fromtimestamp(now, UTC),
            )
            job = replace(service.create_backtest(**arguments), creation_correlation_id=correlation_id)
            if "snapshot_id" in body:
                snapshot = self.snapshots.get(body["snapshot_id"])
                if snapshot is None:
                    invalid("snapshot_id", "not_found")
                if snapshot.instrument.ticker != job.config.ticker:
                    invalid("snapshot_id", "ticker_mismatch")
                if (
                    not snapshot.bars
                    or snapshot.bars[0].trading_date > job.config.period.start
                    or (snapshot.bars[-1].trading_date < job.config.period.end)
                ):
                    invalid("snapshot_id", "period_not_covered")
                job = replace(job, snapshot_id=snapshot.snapshot_id)
            rows = connection.execute(
                "SELECT j.payload FROM jobs j JOIN job_access a ON a.job_id=j.id WHERE a.client_id=?",
                (client_id,),
            )
            active = sum(load_job(row[0]).state in (JobState.QUEUED, JobState.RUNNING) for row in rows)
            if active >= 20:
                raise APIError("too_many_active_jobs", "Достигнут лимит активных заданий", {"limit": 20})
            connection.execute(
                "DELETE FROM job_keys WHERE client_id=? AND idempotency_key=? AND expires_at<=?", (client_id, key, now)
            )
            connection.execute("INSERT INTO jobs (id,payload) VALUES (?,?)", (job.id, dump_job(job)))
            connection.execute("INSERT INTO job_access VALUES (?,?)", (job.id, client_id))
            connection.execute("INSERT INTO job_creation_keys VALUES (?,?)", (job.id, key))
            connection.execute(
                "INSERT INTO job_keys VALUES (?,?,?,?,?)", (job.id, client_id, key, fingerprint, now + 86400)
            )
            return job, False

    def purge_expired_keys(self):
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            now = connection.execute("SELECT unixepoch()").fetchone()[0]
            return connection.execute("DELETE FROM job_keys WHERE expires_at<=?", (now,)).rowcount

    def get_owned(self, client_id, job_id):
        with self._connection() as connection:
            owner = connection.execute("SELECT client_id FROM job_access WHERE job_id=?", (job_id,)).fetchone()
            if owner is None or owner[0] != client_id:
                raise APIError("job_not_found", "Задание не найдено")
            return self._get(connection, job_id)
