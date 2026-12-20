#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

if [ ! -e .env ]; then
    umask 077
    set -C
    db_password=$(openssl rand -hex 24)
    api_key=$(openssl rand -hex 24)
    {
        printf 'TRADELAB_DB_PASSWORD=%s\n' "$db_password"
        printf 'TRADELAB_LOCAL_API_KEY=%s\n' "$api_key"
        grep -vE '^(#|TRADELAB_DB_PASSWORD=|TRADELAB_LOCAL_API_KEY=)' .env.example
    } > .env
fi

exec docker compose up --build --wait
