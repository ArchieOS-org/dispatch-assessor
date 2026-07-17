#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WATCH_DIR="${1:-$ROOT_DIR}"
SERVICE_DIR="$ROOT_DIR/services/orchestrator"
BINARY_PATH="$ROOT_DIR/.tmp/closingthreads-orchestrator"
PID_FILE="$ROOT_DIR/.tmp/closingthreads-orchestrator.pid"
LOG_FILE="$ROOT_DIR/.tmp/closingthreads-orchestrator.log"

RUN_TESTS="${RUN_TESTS:-1}"
TEST_COMMAND="${TEST_COMMAND:-go test ./...}"
POLL_INTERVAL_SECONDS="${POLL_INTERVAL_SECONDS:-2}"
RESTART_DELAY_SECONDS="${RESTART_DELAY_SECONDS:-1}"
ADDRESS="${ADDRESS:-0.0.0.0:9100}"
STRICT_ADDRESS="${RUNLOCAL_STRICT_ADDRESS:-0}"
MIN_AUTO_PORT=9000
MAX_AUTO_PORT=65535

mkdir -p "$ROOT_DIR/.tmp"

if ! command -v go >/dev/null 2>&1; then
  echo "[run-local] go is required but not installed"
  exit 1
fi

load_env_file() {
  if [ -f "$SERVICE_DIR/.env.example" ]; then
    set -a
    . "$SERVICE_DIR/.env.example"
    set +a
  fi
  if [ -f "$SERVICE_DIR/.env.local" ]; then
    set -a
    . "$SERVICE_DIR/.env.local"
    set +a
  fi
}

extract_port() {
  local input_port="$1"
  local port

  if [[ "$input_port" == *:* ]]; then
    port="${input_port##*:}"
  else
    port="$input_port"
  fi

  if [[ -z "$port" || ! "$port" =~ ^[0-9]+$ ]]; then
    echo "[run-local] invalid address '$input_port'; expected host:port or :port" >&2
    return 1
  fi

  # Keep host behavior consistent with user intent to listen on all interfaces.
  echo "$port"
}

normalize_address() {
  local input_address="$1"
  local host
  local port
  if [[ "$input_address" == *:* ]]; then
    host="${input_address%:*}"
    port="${input_address##*:}"
  else
    host=""
    port="$input_address"
  fi

  if [[ -z "$host" ]]; then
    host="0.0.0.0"
  fi
  if [[ -z "$port" || ! "$port" =~ ^[0-9]+$ ]]; then
    echo "[run-local] invalid address '$input_address'; expected host:port or :port" >&2
    return 1
  fi

  if ((port < 1 || port > 65535)); then
    echo "[run-local] invalid port '$port'; must be 1-65535" >&2
    return 1
  fi

  echo "$host:$port"
}

is_port_free() {
  local host="$1"
  local port="$2"
  if ! command -v python3 >/dev/null 2>&1; then
    echo "[run-local] python3 is required for port checks" >&2
    return 1
  fi
  python3 - "$host" "$port" <<'PY'
import socket
import sys

host, port = sys.argv[1], int(sys.argv[2])
sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
try:
    sock.bind((host, port))
except OSError:
    sys.exit(1)
else:
    sock.close()
    sys.exit(0)
finally:
    try:
        sock.close()
    except Exception:
        pass
PY
}

resolve_available_address() {
  local requested="$1"
  local normalized
  local port

  if ! normalized="$(normalize_address "$requested")"; then
    return 1
  fi

  port="$(extract_port "$normalized")" || return 1

  if is_port_free "0.0.0.0" "$port"; then
    echo "0.0.0.0:$port"
    return 0
  fi

  if [ "$STRICT_ADDRESS" = "1" ]; then
    echo "[run-local] requested address ${normalized} is occupied and RUNLOCAL_STRICT_ADDRESS=1" >&2
    if command -v lsof >/dev/null 2>&1; then
      lsof -nP -iTCP:"$port" -sTCP:LISTEN >&2 || true
    fi
    return 1
  fi

  if ((port < MIN_AUTO_PORT)); then
    port="$MIN_AUTO_PORT"
  fi

  echo "[run-local] ${requested} is occupied; probing ports starting at ${port}" >&2

  for port in $(seq "$port" "$MAX_AUTO_PORT"); do
    if is_port_free "0.0.0.0" "$port"; then
      echo "0.0.0.0:$port"
      return 0
    fi
  done

  echo "[run-local] no free port found in range ${port}-${MAX_AUTO_PORT} for host=0.0.0.0" >&2
  return 1
}

announce_endpoints() {
  local bind="$1"
  local host_part="${bind%:*}"
  local port_part="${bind##*:}"

  echo "[run-local] service bound on ${bind}"
  if [ "$host_part" = "0.0.0.0" ]; then
    echo "[run-local] listening on all interfaces"
  else
    echo "[run-local] open on bound host: http://${host_part}:${port_part}/ui"
  fi
  if command -v tailscale >/dev/null 2>&1; then
    local ips
    ips="$(tailscale ip -4 2>/dev/null || true)"
    if [ -n "$ips" ]; then
      while IFS= read -r ip; do
        [ -n "$ip" ] && echo "[run-local] open on tailnet: http://${ip}:${port_part}/ui"
      done <<EOF
$ips
EOF
    fi
  fi

  if command -v ifconfig >/dev/null 2>&1; then
    local lan_ips
    lan_ips="$(ifconfig 2>/dev/null | awk '/inet / && $2 != "127.0.0.1" && $2 != "0.0.0.0" {print $2}' | sort -u || true)"
    if [ -n "$lan_ips" ]; then
      for ip in $lan_ips; do
        echo "[run-local] open on interface: http://${ip}:${port_part}/ui"
      done
    fi
  fi
}

ADDRESS="$(resolve_available_address "$ADDRESS")"
if [ -z "$ADDRESS" ]; then
  exit 1
fi

build_service() {
  echo "[run-local] building orchestrator..."
  (cd "$SERVICE_DIR" && go build -o "$BINARY_PATH" .)
}

stop_service() {
  if [ -f "$PID_FILE" ]; then
    local pid
    pid="$(cat "$PID_FILE")"
    if kill -0 "$pid" >/dev/null 2>&1; then
      echo "[run-local] stopping existing service (pid=$pid)"
      kill "$pid" >/dev/null 2>&1 || true
      wait "$pid" 2>/dev/null || true
    fi
    rm -f "$PID_FILE"
  fi
}

run_service() {
  stop_service
  echo "[run-local] launching service on $ADDRESS"
  load_env_file
  (CT_ADDRESS="${ADDRESS}" "$BINARY_PATH") >>"$LOG_FILE" 2>&1 &
  local pid=$!
  echo "$pid" >"$PID_FILE"
  sleep 1
  announce_endpoints "$ADDRESS"
}

run_tests() {
  if [ "$RUN_TESTS" != "1" ]; then
    return
  fi
  echo "[run-local] running tests..."
  (cd "$SERVICE_DIR" && eval "$TEST_COMMAND")
}

full_cycle() {
  build_service
  run_service
  run_tests
  echo "[run-local] cycle complete"
}

hash_directory() {
  local root_dir="$1"
  if command -v md5sum >/dev/null 2>&1; then
    find "$root_dir" -type f \
      -not -path "*/.git/*" \
      -not -path "*/.tmp/*" \
      -not -path "*/experiments/extractions/token-usage.jsonl" \
      -not -name ".DS_Store" -print0 \
    | sort -z \
    | xargs -0 md5sum \
    | md5sum \
    | cut -d' ' -f1
    return
  fi
  if command -v md5 >/dev/null 2>&1; then
    find "$root_dir" -type f \
      -not -path "*/.git/*" \
      -not -path "*/.tmp/*" \
      -not -path "*/experiments/extractions/token-usage.jsonl" \
      -not -name ".DS_Store" -print0 \
    | sort -z \
    | xargs -0 -I{} md5 -q {} \
    | sort \
    | shasum \
    | cut -d' ' -f1
    return
  fi
  if command -v shasum >/dev/null 2>&1; then
    find "$root_dir" -type f \
      -not -path "*/.git/*" \
      -not -path "*/.tmp/*" \
      -not -path "*/experiments/extractions/token-usage.jsonl" \
      -not -name ".DS_Store" -print0 \
    | sort -z \
    | xargs -0 shasum \
    | shasum \
    | cut -d' ' -f1
  else
    find "$root_dir" -type f \
      -not -path "*/.git/*" \
      -not -path "*/.tmp/*" \
      -not -path "*/experiments/extractions/token-usage.jsonl" \
      -not -name ".DS_Store" -print0 \
    | sort -z \
    | xargs -0 sha1sum \
    | sha1sum \
    | cut -d' ' -f1
  fi
}

watch_with_inotify() {
  while read -r _; do
    full_cycle
  done < <(inotifywait -r -e modify,create,delete,move --exclude '(/\\.git/|/\\.tmp/|/\\.DS_Store$)' --format '%w%f' "$WATCH_DIR")
}

watch_with_fswatch() {
  while read -r _; do
    full_cycle
  done < <(fswatch -0 --exclude '(/\\.git|/\\.tmp|/\\.DS_Store)' "$WATCH_DIR" | tr '\0' '\n')
}

watch_with_polling() {
  local last_hash
  last_hash="$(hash_directory "$WATCH_DIR")"
  while true; do
    sleep "$POLL_INTERVAL_SECONDS"
    local current_hash
    current_hash="$(hash_directory "$WATCH_DIR")"
    if [ "$current_hash" != "$last_hash" ]; then
      full_cycle
      last_hash="$current_hash"
    fi
  done
}

cleanup() {
  echo "[run-local] exiting"
  stop_service
}
trap cleanup EXIT INT TERM

echo "[run-local] starting local orchestration loop"
echo "[run-local] watching: $WATCH_DIR"
full_cycle
sleep "$RESTART_DELAY_SECONDS"

if command -v inotifywait >/dev/null 2>&1; then
  echo "[run-local] using inotifywait"
  watch_with_inotify
elif command -v fswatch >/dev/null 2>&1; then
  echo "[run-local] using fswatch"
  watch_with_fswatch
else
  echo "[run-local] falling back to polling interval=$POLL_INTERVAL_SECONDS s"
  watch_with_polling
fi
