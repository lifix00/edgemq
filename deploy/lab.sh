#!/bin/sh
set -eu
cd "$(dirname "$0")"
umask 077
if [ ! -f .env ]; then
    if [ "${1:-up}" != up ] && [ "${1:-up}" != config ]; then
        echo "First run deploy/lab.sh up" >&2
        exit 1
    fi
    tmp=$(mktemp .env.XXXXXX)
    trap 'rm -f "$tmp"' EXIT
    for key in MYSQL_PASSWORD MYSQL_ROOT_PASSWORD INFLUX_PASSWORD INFLUX_TOKEN GRAFANA_PASSWORD; do
        secret=$(openssl rand -hex 32)
        printf '%s=%s\n' "$key" "$secret" >> "$tmp"
    done
    mv "$tmp" .env
fi
mkdir -p ../build/ems-dashboard
sed 's/${DS_INFLUXDB}/edgemq-influx/g' ../ems/grafana.json > ../build/ems-dashboard/ems.json
chmod 755 ../build/ems-dashboard
chmod 644 ../build/ems-dashboard/ems.json
compose() { docker compose --env-file .env -f compose.yaml "$@"; }
case "${1:-up}" in
    config) compose --profile check config --quiet ;;
    up)
        compose --profile check config --quiet
        docker info >/dev/null || { echo "Docker engine unavailable. Check Docker Desktop and socket permissions." >&2; exit 1; }
        compose build broker
        compose up -d --no-build
        compose run --rm --no-deps verify
        echo 'Verified. Grafana http://127.0.0.1:33080/d/edgemq-station01 (admin, GRAFANA_PASSWORD in deploy/.env)'
        ;;
    verify) compose run --rm --no-deps verify ;;
    logs) compose logs --tail=60 ;;
    down) compose down ;;
    *) echo 'usage: deploy/lab.sh [up|verify|logs|config|down]' >&2; exit 2 ;;
esac
