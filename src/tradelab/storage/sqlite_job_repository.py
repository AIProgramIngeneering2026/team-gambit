import sqlite3
from contextlib import contextmanager
from pathlib import Path

from .sql_job_repository import SQLJobRepository


class SQLiteJobRepository(SQLJobRepository):
    """Файловая база для совместимости и переноса старых заданий."""

    def __init__(self, database: str | Path) -> None:
        if str(database) == ":memory:":
            raise ValueError("Для SQLiteJobRepository нужен путь к файлу базы")
        self.database = Path(database)

    @contextmanager
    def connection(self):
        connection = sqlite3.connect(self.database, timeout=30)
        try:
            connection.execute("PRAGMA foreign_keys = ON")
            with connection:
                yield connection
        finally:
            connection.close()

    @staticmethod
    def can_write(connection):
        connection.execute("PRAGMA busy_timeout = 1000")
        return connection.execute("PRAGMA query_only").fetchone()[0] == 0

    @staticmethod
    def begin_write(connection):
        connection.execute("BEGIN IMMEDIATE")

    def lock_client(self, connection, client_id):
        self.begin_write(connection)

    def lock_migrations(self, connection):
        self.begin_write(connection)
