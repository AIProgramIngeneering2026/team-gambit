FROM astral/uv:0.11.15-python3.12-trixie-slim AS base
WORKDIR /app
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONPATH=/app/src \
    PYTHONDONTWRITEBYTECODE=1
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-install-project --no-dev --no-cache

FROM base AS tests
RUN uv sync --locked --no-install-project --no-cache
COPY src/ src/
COPY tests/ tests/
COPY scripts/harness/ scripts/harness/
COPY docs/ docs/
USER 10001:10001
CMD ["python", "-m", "pytest", "-q", "-p", "no:cacheprovider"]

FROM base AS api
COPY src/ src/
USER 10001:10001
EXPOSE 8000
CMD ["sh", "-ec", "python -m tradelab.storage.migrate && exec python -m tradelab.http --host 0.0.0.0"]
