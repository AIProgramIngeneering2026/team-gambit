import sqlite3
from contextlib import contextmanager
from pathlib import Path

from tradelab.domain.job import Job, JobState
from tradelab.domain.job_repository import JobChange

from .job_codec import dump_job, load_job


class SQLiteJobRepository:
    """JobRepository с соединением на операцию и атомарной записью снимка Job.

    Схему заранее создаёт tradelab.storage.migrate. Все изменения выполняются
    под BEGIN IMMEDIATE, включая чтение актуального состояния перед change.
    """

    def __init__(self, database: str | Path) -> None:
        self.database = Path(database)
        if str(database) == ":memory:":
            raise ValueError("Для SQLiteJobRepository нужен путь к файлу базы")

    @contextmanager
    def _connection(self):
        connection = sqlite3.connect(self.database, timeout=30)
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def add(self, job: Job) -> None:
        payload = dump_job(job)
        with self._connection() as connection:
            try:
                connection.execute("INSERT INTO jobs (id, payload) VALUES (?, ?)", (job.id, payload))
            except sqlite3.IntegrityError as error:
                raise ValueError(f"Задание уже существует: {job.id}") from error

    @staticmethod
    def _get(connection: sqlite3.Connection, job_id: str) -> Job:
        row = connection.execute("SELECT payload FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if row is None:
            raise KeyError(job_id)
        return load_job(row[0])

    def get(self, job_id: str) -> Job:
        with self._connection() as connection:
            return self._get(connection, job_id)

    def compare_and_set(
        self,
        job_id: str,
        expected_state: JobState,
        change: JobChange,
        *,
        worker_id: str | None = None,
    ) -> Job | None:
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            job = self._get(connection, job_id)
            if job.state is not expected_state or (worker_id is not None and job.worker_id != worker_id):
                return None
            updated = change(job)
            if updated is not None:
                if updated.id != job_id:
                    raise ValueError("Изменение идентификатора Job запрещено")
                connection.execute("UPDATE jobs SET payload = ? WHERE id = ?", (dump_job(updated), job_id))
            return updated
