"""Применение миграций: python -m tradelab.storage.migrate path/to/jobs.sqlite3."""

import argparse
import sqlite3
from importlib.resources import files
from pathlib import Path


def migrate(database: str | Path) -> None:
    connection = sqlite3.connect(database, timeout=30)
    try:
        connection.execute("BEGIN IMMEDIATE")
        connection.execute("CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY NOT NULL)")
        applied = {row[0] for row in connection.execute("SELECT version FROM schema_migrations")}
        migrations = files("tradelab.storage").joinpath("migrations")
        for migration in sorted(migrations.iterdir(), key=lambda item: item.name):
            if migration.name.endswith(".sql") and migration.name not in applied:
                # execute сохраняет общую транзакцию, в отличие от executescript.
                connection.execute(migration.read_text(encoding="utf-8"))
                connection.execute("INSERT INTO schema_migrations VALUES (?)", (migration.name,))
        connection.commit()
    finally:
        connection.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Применить миграции SQLite")
    parser.add_argument("database", type=Path)
    migrate(parser.parse_args().database)
