import argparse
import json
import logging
import os
import sqlite3
from socketserver import ThreadingMixIn
from threading import Event, Thread
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server

from tradelab.diagnostics import configure_logging
from tradelab.domain.instrument_catalog import InMemoryInstrumentCatalog
from tradelab.domain.registry import Registry
from tradelab.domain.strategies import register_builtin_strategies
from tradelab.storage.database import add_database_argument
from psycopg import Error as PostgreSQLError

from .app import create_app
from .jobs import JobGateway

KEY_CLEANUP_INTERVAL_SECONDS = 3600
logger = logging.getLogger(__name__)


def purge_expired_keys_hourly(gateway, stop):
    while True:
        try:
            gateway.purge_expired_keys()
        except (sqlite3.Error, PostgreSQLError):
            logger.warning("Ошибка очистки ключей. Следующая попытка через час.")
        if stop.wait(KEY_CLEANUP_INTERVAL_SECONDS):
            return


class ThreadingWSGIServer(ThreadingMixIn, WSGIServer):
    """Запросы к БД не занимают поток, принимающий проверки живости."""

    daemon_threads = True


class RequestHandler(WSGIRequestHandler):
    def log_message(self, format, *args):
        # Middleware пишет события без необработанной строки HTTP-запроса.
        pass


def main():
    configure_logging()
    parser = argparse.ArgumentParser(description="HTTP API TradeLab")
    add_database_argument(parser)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    arguments = parser.parse_args()
    keys = json.loads(os.environ["TRADELAB_API_KEYS"])
    if not isinstance(keys, dict) or any(
        not isinstance(key, str) or not isinstance(value, str) for key, value in keys.items()
    ):
        raise ValueError("TRADELAB_API_KEYS должен содержать JSON-объект ключ → клиент")
    registry = Registry()
    register_builtin_strategies(registry)
    tickers = os.environ.get("TRADELAB_TICKERS", "EXMPL").split(",")
    gateway = JobGateway(arguments.database, registry, InMemoryInstrumentCatalog(set(tickers)))
    stop = Event()
    cleaner = Thread(target=purge_expired_keys_hourly, args=(gateway, stop), daemon=True)
    cleaner.start()
    try:
        with make_server(
            arguments.host, arguments.port, create_app(gateway, keys),
            server_class=ThreadingWSGIServer, handler_class=RequestHandler,
        ) as server:
            server.serve_forever()
    finally:
        stop.set()
        cleaner.join(timeout=1)


if __name__ == "__main__":
    main()
