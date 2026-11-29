import argparse
import json
import os
from wsgiref.simple_server import make_server

from tradelab.domain.instrument_catalog import InMemoryInstrumentCatalog
from tradelab.domain.registry import Registry
from tradelab.domain.strategies import register_builtin_strategies

from .app import create_app
from .jobs import JobGateway


def main():
    parser = argparse.ArgumentParser(description="HTTP API TradeLab")
    parser.add_argument("--database", required=True)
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
    with make_server(arguments.host, arguments.port, create_app(gateway, keys)) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
