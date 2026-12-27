from dataclasses import replace
from datetime import UTC, datetime
from hashlib import sha256
import json

from tradelab.domain.job import Job, JobState
from tradelab.domain.job_analysis import (
    AnalysisProposal,
    AnalysisTool,
    InvalidAnalysisProposal,
    JobNotAnalyzable,
    MockAnalysisTool,
    generate_analysis_proposal,
)
from tradelab.domain.job_repository import InMemoryJobRepository
from tradelab.domain.job_service import JobService
from tradelab.storage.database import job_repository
from tradelab.storage.job_analysis_repository import JobAnalysis, JobAnalysisRepository
from tradelab.storage.job_codec import dump_job, load_job

from .errors import APIError
from .validation import create_arguments, invalid


class JobGateway:
    """HTTP-сценарий создания с владельцем и ключом в одной транзакции."""

    def __init__(self, database, registry, instruments, snapshots=None, *, analysis_tool: AnalysisTool | None = None):
        self._storage = job_repository(database)
        self._analysis = JobAnalysisRepository(self._storage)
        self.database = self._storage.database
        self.registry = registry
        self.instruments = instruments
        self.snapshots = snapshots if snapshots is not None else {}
        self._analysis_tool = analysis_tool if analysis_tool is not None else MockAnalysisTool()

    def is_ready(self) -> bool:
        return self._storage.is_ready()

    def add(self, job):
        return self._storage.add(job)

    def get(self, job_id):
        return self._storage.get(job_id)

    def compare_and_set(self, job_id, expected_state, change, *, worker_id=None):
        return self._storage.compare_and_set(job_id, expected_state, change, worker_id=worker_id)

    def create(self, client_id, key, body, *, correlation_id=None):
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
        fingerprint = sha256(("POST /jobs\n" + canonical).encode("utf-8", errors="surrogatepass")).hexdigest()
        with self._storage.connection() as connection:
            self._storage.lock_client(connection, client_id)
            now = self._storage.now_epoch(connection)
            existing = self._storage.execute(
                connection,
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
                return self._storage.get_on_connection(connection, existing[0]), True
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
            rows = self._storage.execute(
                connection,
                "SELECT j.payload FROM jobs j JOIN job_access a ON a.job_id=j.id WHERE a.client_id=?",
                (client_id,),
            )
            active = sum(load_job(row[0]).state in (JobState.QUEUED, JobState.RUNNING) for row in rows)
            if active >= 20:
                raise APIError("too_many_active_jobs", "Достигнут лимит активных заданий", {"limit": 20})
            self._storage.execute(
                connection,
                "DELETE FROM job_keys WHERE client_id=? AND idempotency_key=? AND expires_at<=?", (client_id, key, now)
            )
            self._storage.execute(connection, "INSERT INTO jobs (id,payload) VALUES (?,?)", (job.id, dump_job(job)))
            self._storage.execute(connection, "INSERT INTO job_access VALUES (?,?)", (job.id, client_id))
            self._storage.execute(connection, "INSERT INTO job_creation_keys VALUES (?,?)", (job.id, key))
            self._storage.execute(
                connection,
                "INSERT INTO job_keys VALUES (?,?,?,?,?)", (job.id, client_id, key, fingerprint, now + 86400)
            )
            return job, False

    def purge_expired_keys(self):
        with self._storage.connection() as connection:
            self._storage.begin_write(connection)
            now = self._storage.now_epoch(connection)
            return self._storage.execute(connection, "DELETE FROM job_keys WHERE expires_at<=?", (now,)).rowcount

    def get_owned(self, client_id, job_id):
        with self._storage.connection() as connection:
            owner = self._storage.execute(connection, "SELECT client_id FROM job_access WHERE job_id=?", (job_id,)).fetchone()
            if owner is None or owner[0] != client_id:
                raise APIError("job_not_found", "Задание не найдено")
            return self._storage.get_on_connection(connection, job_id)

    def analyze_job(self, client_id: str, job_id: str) -> AnalysisProposal:
        return self._generate_analysis(self.get_owned(client_id, job_id))

    def _generate_analysis(self, job: Job) -> AnalysisProposal:
        try:
            return generate_analysis_proposal(job, self._analysis_tool)
        except JobNotAnalyzable:
            raise APIError(
                "job_not_analyzable",
                "Анализ доступен для завершённых бэктестов",
                {"current_state": job.state.value},
            ) from None
        except TimeoutError:
            raise APIError("analysis_tool_timeout", "Истёк срок ожидания ответа советника") from None
        except InvalidAnalysisProposal as error:
            raise APIError(
                "invalid_analysis_proposal",
                "Советник вернул недопустимое предложение",
                {"reason": str(error)},
            ) from None

    def read_analysis(self, client_id: str, job_id: str) -> JobAnalysis:
        job = self.get_owned(client_id, job_id)
        return self._analysis.read(job.id)

    def request_analysis(self, client_id: str, job_id: str) -> JobAnalysis:
        job = self.get_owned(client_id, job_id)
        existing = self._analysis.read(job.id)
        if existing["proposal"] is not None:
            return existing
        proposal = self._generate_analysis(job)
        return self._analysis.save_proposal(job.id, proposal)

    def decide_analysis(self, client_id: str, job_id: str, proposal_id: str, choice: str, comment: str) -> JobAnalysis:
        job = self.get_owned(client_id, job_id)
        analysis = self._analysis.save_decision(job.id, proposal_id, choice, comment)
        proposal, decision = analysis["proposal"], analysis["decision"]
        if proposal is None or proposal["id"] != proposal_id or decision is None:
            raise APIError("analysis_proposal_not_found", "Предложение для задания не найдено")
        if (decision["choice"], decision["comment"]) != (choice, comment):
            raise APIError("analysis_decision_conflict", "Решение по предложению уже записано")
        return analysis
