import sqlite3

from psycopg import Error as PostgreSQLError

from tradelab.domain.job import Job, JobState
from tradelab.domain.job_repository import JobChange

from .job_codec import dump_job, load_job


class SQLJobRepository:
    """Общие операции над снимками Job для двух SQL-хранилищ."""

    lock_clause = ""
    epoch_query = "SELECT unixepoch()"

    @staticmethod
    def execute(connection, query, parameters=()):
        return connection.execute(query, parameters)

    def now_epoch(self, connection) -> int:
        return self.execute(connection, self.epoch_query).fetchone()[0]

    def is_ready(self) -> bool:
        try:
            with self.connection() as connection:
                if not self.can_write(connection):
                    return False
                # Проверяем схему приёма Job без чтения записей и пробных вставок.
                connection.execute("SELECT 1 FROM jobs, job_access, job_keys, job_creation_keys LIMIT 0")
            return True
        except (sqlite3.Error, PostgreSQLError):
            return False

    def add(self, job: Job) -> None:
        with self.connection() as connection:
            inserted = self.execute(
                connection,
                "INSERT INTO jobs (id, payload) VALUES (?, ?) ON CONFLICT (id) DO NOTHING",
                (job.id, dump_job(job)),
            )
            if inserted.rowcount != 1:
                raise ValueError(f"Задание уже существует: {job.id}")

    def get_on_connection(self, connection, job_id: str, *, lock: bool = False) -> Job:
        query = "SELECT payload FROM jobs WHERE id = ?"
        if lock:
            query += self.lock_clause
        row = self.execute(connection, query, (job_id,)).fetchone()
        if row is None:
            raise KeyError(job_id)
        return load_job(row[0])

    def get(self, job_id: str) -> Job:
        with self.connection() as connection:
            return self.get_on_connection(connection, job_id)

    def compare_and_set(
        self,
        job_id: str,
        expected_state: JobState,
        change: JobChange,
        *,
        worker_id: str | None = None,
    ) -> Job | None:
        with self.connection() as connection:
            self.begin_write(connection)
            job = self.get_on_connection(connection, job_id, lock=True)
            if job.state is not expected_state or (worker_id is not None and job.worker_id != worker_id):
                return None
            updated = change(job)
            if updated is not None:
                if updated.id != job_id:
                    raise ValueError("Изменение идентификатора Job запрещено")
                self.execute(connection, "UPDATE jobs SET payload = ? WHERE id = ?", (dump_job(updated), job_id))
            return updated
