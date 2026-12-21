#!/usr/bin/env bash
# Usage: bash start.sh [compose-service]
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
if (( $# > 1 )); then echo 'Usage: bash start.sh [compose-service]' >&2; exit 2; fi
if [[ ! -f .env.docker && -f .env ]]; then
    echo 'If Compose requires .env.docker, copy .env and configure it first.' >&2
fi
docker info >/dev/null
docker compose config --quiet
services=$(docker compose config --services)
service=${1:-}
if [[ -z "$service" ]]; then
    case "$services" in
        *$'\n'*) ;;
        *) service=$services ;;
    esac
fi
if [[ ! "$service" =~ ^[[:alnum:]_][[:alnum:]_.-]*$ ]] || ! grep -Fxq -- "$service" <<< "$services"; then
    printf 'Pass one Compose service name, e.g. bash start.sh flightlake-server. Available services:\n%s\n' "$services" >&2
    exit 2
fi

echo "[1/3] Building $service (builder and runtime)"
docker compose build "$service"
diagnose() {
    docker compose ps -a "$service" || true
    docker compose logs --tail 60 "$service" || true
}
echo "[2/3] Starting $service"
docker compose up -d --no-build "$service" || { diagnose; exit 1; }
echo '[3/3] Checking Flight SQL and catalog discovery'
for attempt in 1 2 3; do
    if docker compose exec -T "$service" python check_flight.py; then
        echo "Ready. Follow logs with: docker compose logs -f $service"
        exit 0
    fi
    if (( attempt < 3 )); then sleep 3; fi
done
echo 'Flight check failed after three attempts.' >&2
diagnose
exit 1
