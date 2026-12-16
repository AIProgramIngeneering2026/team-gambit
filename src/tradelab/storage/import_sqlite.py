"""Перенос сохранённых заданий SQLite в PostgreSQL."""

import argparse
import os
import sqlite3
from contextlib import closing
from pathlib import Path

from .job_codec import load_job
from .postgres_job_repository import PostgreSQLJobRepository

_TABLES = (
    ("jobs", ("id", "payload"), ("id",)),
    ("job_access", ("job_id", "client_id"), ("job_id",)),
    ("job_creation_keys", ("job_id", "idempotency_key"), ("job_id",)),
    ("job_keys", ("job_id", "client_id", "idempotency_key", "fingerprint", "expires_at"), ("client_id", "idempotency_key")),
)


def import_sqlite(source: Path, destination: str) -> int:
    if not destination.startswith(("postgresql://", "postgres://")):
        raise ValueError("Для переноса нужен URL PostgreSQL")
    repository = PostgreSQLJobRepository(destination)
    with closing(sqlite3.connect(f"{source.resolve().as_uri()}?mode=ro", uri=True)) as sqlite:
        sqlite.execute("BEGIN")
        tables = {row[0] for row in sqlite.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if "jobs" not in tables:
            raise ValueError("В исходной базе нет таблицы jobs")

        jobs = 0
        with repository.connection() as target:
            # Снимок SQLite и одна транзакция PostgreSQL сохраняют согласованность всех таблиц.
            target.execute("LOCK TABLE jobs, job_access, job_creation_keys, job_keys IN SHARE ROW EXCLUSIVE MODE")
            for table, columns, key_columns in _TABLES:
                names = ", ".join(columns)
                source_query = f"SELECT {names} FROM {table}"
                if table == "job_creation_keys" and "job_keys" in tables:
                    # До миграции 005 часть ключей создания хранится только в job_keys.
                    legacy = "SELECT k.job_id, k.idempotency_key FROM job_keys AS k"
                    if table in tables:
                        source_query += (
                            f" UNION ALL {legacy} WHERE NOT EXISTS ("
                            "SELECT 1 FROM job_creation_keys AS c WHERE c.job_id = k.job_id)"
                        )
                    else:
                        source_query = legacy
                elif table not in tables:
                    continue

                rows = sqlite.execute(source_query)
                placeholders = ", ".join("%s" for _ in columns)
                keys = ", ".join(key_columns)
                match = " AND ".join(f"{key} = %s" for key in key_columns)
                insert = f"INSERT INTO {table} ({names}) VALUES ({placeholders}) ON CONFLICT ({keys}) DO NOTHING"
                select = f"SELECT {names} FROM {table} WHERE {match}"
                for row in rows:
                    if table == "jobs":
                        if load_job(row[1]).id != row[0]:
                            raise ValueError("Идентификаторы снимка и записи Job не совпадают")
                        jobs += 1
                    if target.execute(insert, row).rowcount == 0:
                        key = tuple(row[columns.index(name)] for name in key_columns)
                        if target.execute(select, key).fetchone() != row:
                            raise ValueError(f"В PostgreSQL уже есть отличающаяся запись в {table}")
        return jobs


def main():
    parser = argparse.ArgumentParser(description="Перенести сохранённые задания SQLite в PostgreSQL")
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", nargs="?", default=os.environ.get("TRADELAB_DATABASE_URL"))
    args = parser.parse_args()
    if not args.destination:
        parser.error("укажите URL PostgreSQL или TRADELAB_DATABASE_URL")
    print(f"Заданий проверено в PostgreSQL: {import_sqlite(args.source, args.destination)}")


if __name__ == "__main__":
    main()
