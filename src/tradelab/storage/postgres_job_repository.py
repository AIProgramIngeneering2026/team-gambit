from psycopg import connect

from .sql_job_repository import SQLJobRepository


class PostgreSQLJobRepository(SQLJobRepository):
    """Серверное хранилище с блокировкой строки на время перехода Job."""

    lock_clause = " FOR UPDATE"
    epoch_query = "SELECT floor(extract(epoch from clock_timestamp()))::bigint"

    def __init__(self, database: str) -> None:
        self.database = database

    def connection(self):
        return connect(self.database, connect_timeout=3)

    @staticmethod
    def can_write(connection):
        connection.execute("SET LOCAL statement_timeout = '1s'")
        return connection.execute("SHOW transaction_read_only").fetchone()[0] == "off"

    @staticmethod
    def execute(connection, query, parameters=()):
        return connection.execute(query.replace("?", "%s"), parameters)

    @staticmethod
    def begin_write(connection):
        # Транзакция начинается при чтении строки с FOR UPDATE.
        pass

    @staticmethod
    def lock_client(connection, client_id):
        # Лимит активных Job и ключ идемпотентности проверяются вместе для каждого клиента.
        connection.execute("SELECT pg_advisory_xact_lock(726402, hashtext(%s))", (client_id,))

    @staticmethod
    def lock_migrations(connection):
        connection.execute("SELECT pg_advisory_xact_lock(726401)")
