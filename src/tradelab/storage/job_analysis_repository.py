import json
from datetime import UTC, datetime
from typing import TypedDict
from uuid import uuid4

from tradelab.domain.job_analysis import AnalysisProposal

from .sql_job_repository import SQLJobRepository


class StoredProposal(AnalysisProposal):
    id: str
    status: str


class AnalysisDecision(TypedDict):
    choice: str
    comment: str
    decided_at: str


class JobAnalysis(TypedDict):
    job_id: str
    proposal: StoredProposal | None
    decision: AnalysisDecision | None


class JobAnalysisRepository:
    def __init__(self, jobs: SQLJobRepository) -> None:
        self.jobs = jobs

    def _read(self, connection, job_id: str) -> JobAnalysis:
        row = self.jobs.execute(
            connection,
            """SELECT p.id, p.payload, d.choice, d.comment, d.decided_at
               FROM job_analysis_proposals p
               LEFT JOIN job_analysis_decisions d ON d.proposal_id = p.id
               WHERE p.job_id = ?""",
            (job_id,),
        ).fetchone()
        if row is None:
            return {"job_id": job_id, "proposal": None, "decision": None}

        proposal_id, payload, choice, comment, decided_at = row
        proposal: StoredProposal = {**json.loads(payload), "id": proposal_id, "status": "pending"}
        decision: AnalysisDecision | None = None
        if choice is not None:
            proposal["status"] = "accepted" if choice == "accept" else "rejected"
            decision = {"choice": choice, "comment": comment, "decided_at": decided_at}
        return {"job_id": job_id, "proposal": proposal, "decision": decision}

    def read(self, job_id: str) -> JobAnalysis:
        with self.jobs.connection() as connection:
            return self._read(connection, job_id)

    def save_proposal(self, job_id: str, proposal: AnalysisProposal) -> JobAnalysis:
        with self.jobs.connection() as connection:
            self.jobs.begin_write(connection)
            self.jobs.execute(
                connection,
                """INSERT INTO job_analysis_proposals (id, job_id, payload)
                   VALUES (?, ?, ?) ON CONFLICT (job_id) DO NOTHING""",
                (str(uuid4()), job_id, json.dumps(proposal, allow_nan=False)),
            )
            return self._read(connection, job_id)

    def save_decision(self, job_id: str, proposal_id: str, choice: str, comment: str) -> JobAnalysis:
        with self.jobs.connection() as connection:
            self.jobs.begin_write(connection)
            self.jobs.execute(
                connection,
                """INSERT INTO job_analysis_decisions (proposal_id, choice, comment, decided_at)
                   SELECT id, ?, ?, ? FROM job_analysis_proposals
                   WHERE job_id = ? AND id = ?
                   ON CONFLICT (proposal_id) DO NOTHING""",
                (choice, comment, datetime.now(UTC).isoformat(), job_id, proposal_id),
            )
            return self._read(connection, job_id)
