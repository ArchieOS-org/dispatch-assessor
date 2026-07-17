#!/usr/bin/env sh
set -eu

root="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
set -a
[ ! -f "$root/.env" ] || . "$root/.env"
set +a

host="${NORESTIC_BIND_ADDR:-100.64.0.1}"
port="${NORESTIC_PORT:-8088}"
token="$(cat "$root/secrets/norestic_admin_token")"

curl -fsS \
  -X POST \
  -H "x-norestic-token: $token" \
  "http://$host:$port/api/backup"
printf '\n'
