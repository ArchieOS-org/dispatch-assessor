#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

SOURCE="${SOURCE:-local}"
LIMIT="${LIMIT:-25}"
KIND="${KIND:-all}"
DB_URL="${COMM_DB_URL:-}"
OUTPUT="$(printf "%s" "${OUTPUT:-plain}" | tr '[:upper:]' '[:lower:]')"
FOURPI_DB_URL="${FOURPI_DB_URL:-}"
DUNCAN_FILTER="${DUNCAN_FILTER:-}"

usage() {
cat <<'USAGE'
Fetch latest email/SMS communications from local email listener DB or fourpi question DB.

Environment:
  SOURCE          local|fourpi (default: local)
  LIMIT           number of rows to fetch (default: 25)
  KIND            all|email|sms (default: all)
  COMM_DB_URL     postgres connection string for local source (optional)
  FOURPI_DB_URL   postgres connection string for fourpi source (optional)
  DUNCAN_FILTER   optional substring to match on from_handle/to_handle (case-insensitive)
  OUTPUT          plain|json (default: plain)
USAGE
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  usage
  exit 0
fi

if ! [[ "$LIMIT" =~ ^[0-9]+$ ]] || [ "$LIMIT" -eq 0 ]; then
  echo "[fetch] LIMIT must be a positive integer." >&2
  exit 1
fi

if [[ "$OUTPUT" != "plain" && "$OUTPUT" != "json" ]]; then
  echo "[fetch] OUTPUT must be 'plain' or 'json'." >&2
  exit 1
fi

if [[ "$SOURCE" != "local" && "$SOURCE" != "fourpi" ]]; then
  echo "[fetch] SOURCE must be 'local' or 'fourpi'." >&2
  exit 1
fi

sql_quote() {
  # shellcheck disable=SC2001
  printf "'%s'" "$(printf "%s" "$1" | sed "s/'/''/g")"
}

resolve_local_db_url() {
  if [[ -n "$DB_URL" ]]; then
    echo "$DB_URL"
    return 0
  fi

  local env_file="$ROOT_DIR/email-listener/.env.local"
  if [[ -f "$env_file" ]]; then
    # shell style assignment only, best-effort import for compose defaults.
    set -a
    # shellcheck disable=SC1091
    . "$env_file"
    set +a
  fi

  local user="${POSTGRES_USER:-ct}"
  local password="${POSTGRES_PASSWORD:-ct}"
  local db="${POSTGRES_DB:-ct}"
  echo "postgresql+psycopg2://${user}:${password}@127.0.0.1:5432/${db}"
}

resolve_fourpi_db_url() {
  if [[ -n "$FOURPI_DB_URL" ]]; then
    echo "$FOURPI_DB_URL"
    return 0
  fi

  if [[ -n "${FOURPI_DB_HOST:-}" && -n "${FOURPI_DB_USER:-}" && -n "${FOURPI_DB_NAME:-}" ]]; then
    local host="${FOURPI_DB_HOST}"
    local port="${FOURPI_DB_PORT:-5432}"
    local user="${FOURPI_DB_USER}"
    local password="${FOURPI_DB_PASSWORD:-}"
    local db="${FOURPI_DB_NAME}"
    if [[ -n "$password" ]]; then
      echo "postgresql://${user}:${password}@${host}:${port}/${db}"
    else
      echo "postgresql://${user}@${host}:${port}/${db}"
    fi
    return 0
  fi

  if [[ "$SOURCE" == "fourpi" ]]; then
    echo "[fetch] FOURPI_DB_URL is required for source=fourpi" >&2
  fi
  return 1
}

build_filter() {
  local condition="1=1"
  if [[ "$KIND" != "all" ]]; then
    condition+=" AND kind = $(sql_quote "$KIND")"
  fi

  if [[ -n "$DUNCAN_FILTER" ]]; then
    local quoted
    quoted="$(sql_quote "$DUNCAN_FILTER")"
    condition+=" AND (from_handle ILIKE '%' || $quoted || '%' OR to_handle ILIKE '%' || $quoted || '%')"
  fi
  echo "$condition"
}

build_query() {
  local db_kind="$1"
  local condition
  condition="$(build_filter)"
  if [[ "$db_kind" == "fourpi" ]]; then
    if [[ "$OUTPUT" == "json" ]]; then
      cat <<SQL
SELECT
  json_build_object(
    'event_id', id::text,
    'kind', COALESCE(kind, ''),
    'occurred_at', occurred_at,
    'from_handle', COALESCE(from_handle, ''),
    'to_handle', COALESCE(to_handle, ''),
    'subject', COALESCE(subject, ''),
    'body_snippet', LEFT(COALESCE(body, ''), 800)
  )::text
FROM events
WHERE $condition
ORDER BY occurred_at DESC
LIMIT $LIMIT;
SQL
    else
      # fourpi exports generally include sms/email in the same events table.
      cat <<SQL
SELECT
  id::text AS event_id,
  COALESCE(kind, '') AS kind,
  occurred_at,
  COALESCE(from_handle, '') AS from_handle,
  COALESCE(to_handle, '') AS to_handle,
  COALESCE(subject, '') AS subject,
  LEFT(COALESCE(body, ''), 800) AS body_snippet
FROM events
WHERE $condition
ORDER BY occurred_at DESC
LIMIT $LIMIT;
SQL
    fi
  else
    # local email-listener table also stores communication events in `events`.
    if [[ "$OUTPUT" == "json" ]]; then
      cat <<SQL
SELECT
  json_build_object(
    'event_id', COALESCE(id::text, ''),
    'kind', COALESCE(kind, ''),
    'occurred_at', occurred_at,
    'from_handle', COALESCE(from_handle, ''),
    'to_handle', COALESCE(to_handle, ''),
    'subject', COALESCE(subject, ''),
    'body_snippet', LEFT(COALESCE(body, ''), 800)
  )::text
FROM events
WHERE $condition
ORDER BY occurred_at DESC
LIMIT $LIMIT;
SQL
    else
      # local email-listener table also stores communication events in `events`.
      cat <<SQL
SELECT
  COALESCE(id::text, '') AS event_id,
  COALESCE(kind, '') AS kind,
  occurred_at,
  COALESCE(from_handle, '') AS from_handle,
  COALESCE(to_handle, '') AS to_handle,
  COALESCE(subject, '') AS subject,
  LEFT(COALESCE(body, ''), 800) AS body_snippet
FROM events
WHERE $condition
ORDER BY occurred_at DESC
LIMIT $LIMIT;
SQL
    fi
  fi
}

run_psql() {
  local conn="$1"
  local query="$2"
  local db_binary="psql"
  if command -v "$db_binary" >/dev/null 2>&1; then
    if [[ "$OUTPUT" == "json" ]]; then
      "$db_binary" "$conn" -v ON_ERROR_STOP=1 -t -A -F '|' -c "$query"
    else
      "$db_binary" "$conn" -v ON_ERROR_STOP=1 -F '|' -A -c "$query"
    fi
  else
    echo "[fetch] psql is not installed." >&2
    return 1
  fi
}

fetch_local_events() {
  local conn
  conn="$(resolve_local_db_url)"
  echo "[fetch] source=local conn=${conn%%:*}"
  # Handle SQLAlchemy-style URL from compose env if present.
  conn="${conn#postgresql+psycopg2://}"
  run_psql "$conn" "$(build_query local)"
}

fetch_fourpi_events() {
  local conn
  if ! conn="$(resolve_fourpi_db_url)"; then
    exit 1
  fi
  echo "[fetch] source=fourpi conn=${conn%%/*}"
  run_psql "$conn" "$(build_query fourpi)"
}

if [[ "$SOURCE" == "local" ]]; then
  fetch_local_events
else
  fetch_fourpi_events
fi
