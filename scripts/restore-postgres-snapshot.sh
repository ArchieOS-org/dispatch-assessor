#!/usr/bin/env sh
set -eu

usage() {
  cat <<'EOF'
Usage:
  scripts/restore-postgres-snapshot.sh <snapshot-id> [--yes]

Downloads a Norestic snapshot zip, extracts db/closingthreads.sql.gz, and pipes
it into the local compose Postgres container.

This is destructive to the target database contents covered by the dump.
EOF
}

if [ "${1:-}" = "" ]; then
  usage
  exit 2
fi

snapshot_id="$1"
assume_yes="${2:-}"
root="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
set -a
[ ! -f "$root/.env" ] || . "$root/.env"
set +a

if [ "$assume_yes" != "--yes" ]; then
  printf 'This will restore snapshot %s into database %s. Type RESTORE to continue: ' "$snapshot_id" "${POSTGRES_DB:-closingthreads}"
  read answer
  if [ "$answer" != "RESTORE" ]; then
    echo "aborted"
    exit 1
  fi
fi

host="${NORESTIC_BIND_ADDR:-100.64.0.1}"
port="${NORESTIC_PORT:-8088}"
token="$(cat "$root/secrets/norestic_admin_token")"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

curl -fsS \
  -H "x-norestic-token: $token" \
  "http://$host:$port/api/snapshots/$snapshot_id.zip" \
  -o "$tmp/snapshot.zip"

unzip -q "$tmp/snapshot.zip" -d "$tmp/restore"
dump="$(find "$tmp/restore" -path '*/data/db/closingthreads.sql.gz' -type f | head -n 1)"
if [ -z "$dump" ]; then
  echo "could not find data/db/closingthreads.sql.gz in snapshot"
  exit 1
fi

gunzip -c "$dump" | docker compose -f "$root/compose.yml" exec -T postgres \
  psql -v ON_ERROR_STOP=1 \
  -U "${POSTGRES_USER:-closingthreads}" \
  -d "${POSTGRES_DB:-closingthreads}"

echo "restore complete from snapshot $snapshot_id"
