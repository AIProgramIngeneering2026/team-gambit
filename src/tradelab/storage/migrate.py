"""Применение миграций SQLite или PostgreSQL."""

import argparse
import os
from importlib.resources import files
from pathlib import Path

from .database import job_repository
from .postgres_job_repository import PostgreSQLJobRepository


def migrate(database: str | Path) -> None:
    repository = job_repository(database)
    storage = files("tradelab.storage")
    migrations = list(storage.joinpath("migrations").iterdir())
    if isinstance(repository, PostgreSQLJobRepository):
        migrations += list(storage.joinpath("postgres_migrations").iterdir())

    with repository.connection() as connection:
        repository.lock_migrations(connection)
        connection.execute("CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY NOT NULL)")
        applied = {row[0] for row in connection.execute("SELECT version FROM schema_migrations")}
        for migration in sorted(migrations, key=lambda item: item.name):
            if migration.name.endswith(".sql") and migration.name not in applied:
                connection.execute(migration.read_text(encoding="utf-8"))
                repository.execute(connection, "INSERT INTO schema_migrations VALUES (?)", (migration.name,))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Применить миграции базы данных")
    parser.add_argument("database", nargs="?", default=os.environ.get("TRADELAB_DATABASE_URL"))
    args = parser.parse_args()
    if not args.database:
        parser.error("укажите базу данных или TRADELAB_DATABASE_URL")
    migrate(args.database)
