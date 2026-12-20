#!/bin/sh
# Проверка 7.3 на локальном стенде. На время проверки PostgreSQL будет остановлена.
set -eu
cd "$(dirname "$0")/.."
base_url="http://$(docker compose port api 8000)"

api_instance() {
    docker inspect -f '{{.Id}} {{.State.StartedAt}} {{.RestartCount}}' "$(docker compose ps -q api)"
}

check_response() {
    response=$(curl -sS --max-time 7 -w ' HTTP %{http_code}' "$base_url$1")
    printf 'GET %s %s\n' "$1" "$response"
    [ "${response##* }" = "$2" ]
}

before=$(api_instance)
printf 'API до проверки %s\n' "$before"
check_response /health 200
check_response /health/live 200

trap 'docker compose start db' EXIT
docker compose stop db
check_response /health 503
check_response /health/live 200
docker compose start db
trap - EXIT

for attempt in $(seq 1 20); do
    if curl -fs --max-time 7 "$base_url/health" >/dev/null; then
        break
    fi
    sleep 1
done
check_response /health 200
check_response /health/live 200
after=$(api_instance)
printf 'API после проверки %s\n' "$after"
[ "$before" = "$after" ]
