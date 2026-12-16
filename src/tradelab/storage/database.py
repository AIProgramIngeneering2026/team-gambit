import os
from pathlib import Path

from .postgres_job_repository import PostgreSQLJobRepository
from .sqlite_job_repository import SQLiteJobRepository


def job_repository(database: str | Path) -> SQLiteJobRepository | PostgreSQLJobRepository:
    if isinstance(database, str) and database.startswith(("postgresql://", "postgres://")):
        return PostgreSQLJobRepository(database)
    return SQLiteJobRepository(database)


def add_database_argument(parser):
    url = os.environ.get("TRADELAB_DATABASE_URL")
    parser.add_argument("--database", default=url, required=not url, help="Путь к SQLite или URL PostgreSQL")
