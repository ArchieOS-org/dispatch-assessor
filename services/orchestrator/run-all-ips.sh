#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
PORT="23030"

if ! command -v lsof >/dev/null 2>&1; then
  echo "[orchestrator] lsof is required to verify fixed port ${PORT}" >&2
  exit 1
fi

if lsof -nP -iTCP:"${PORT}" -sTCP:LISTEN >/tmp/closingthreads-port-${PORT}.lsof 2>/dev/null; then
  echo "[orchestrator] port ${PORT} is already in use:" >&2
  cat "/tmp/closingthreads-port-${PORT}.lsof" >&2
  exit 1
fi

export ADDRESS="0.0.0.0:${PORT}"
export RUNLOCAL_STRICT_ADDRESS=1
export WATCH_DIR="${WATCH_DIR:-$ROOT_DIR}"

"$ROOT_DIR/run-local.sh"
