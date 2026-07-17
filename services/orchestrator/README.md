# Agent Orchestrator Service

This service is intentionally small and explicit. It discovers Python agents from
`./agents/{category}/{agent}.py`, executes one agent per request, and emits JSON
event logs to stdout for tracing.

## Environment

- `CT_ADDRESS` (default `0.0.0.0:9100`, auto-advances if port is occupied)
- `CT_AGENTS_ROOT` (default `./agents`)
- `CT_REQUEST_TIMEOUT_MS` (default `30000`)
- `CT_WEBUI_DIR` (default `./services/orchestrator/webui`)
- `CT_FLOW_RECOGNITION_TIMEOUT_MS` (default `1200000`)
- `CT_WORKFLOW_CONFIG` (default `./config/closingthreads-workflows.yaml`)
- `CLOSINGTHREADS_SIGN_BASE_URL` (default `https://sign.closingthreads.com`)
- `CLOSINGTHREADS_SIGN_TOKEN` (optional; enables live template catalog reads)

## API

- `GET /health`
  - Returns `{ "status": "ok" }`.
- `GET /agents`
  - Returns discovered agents by category.
- `GET /api/questions`
  - Returns the email feature questions used by the labeller. Defaults to
    `email-listener/questions/phase-drift-v2.portable.yaml`, with the noah
    `phase-drift-v1` file and `agents/labeller/email_feature_questions.json`
    as fallbacks.
- `POST /agents/run`
  - Body:
    - `category`: `labeller` or `tools`
    - `agent`: agent name without `.py` extension (for example `labeler`)
    - `input`: JSON object passed to agent stdin
    - `trace_id` (optional): correlation id used by all emitted events
    - `timeout_ms` (optional): override `CT_REQUEST_TIMEOUT_MS`
    - `env` (optional): map of additional env vars for script execution
  - Response:
    - `trace_id`, `category`, `agent`, `exit_code`, `stdout`, `stderr`,
      `duration_ms`, `output`
- `POST /api/experiments/intent-window`
  - Runs the email/SMS intent-window experiment and returns the saved JSON
    artifact.
  - Body:
    - `source`: `local` or `fourpi`
    - `origin_event_id` (optional)
    - `cohort_handle` (optional)
    - `window_size` (optional, default `10`)
    - `timeline_lookback_hours` (optional, default `168`)
    - `timeline_lookahead_hours` (optional, default `168`)
  - When no origin or cohort is supplied, the runner picks a non-Duncan contact
    with both email and SMS in the recent one-week source window.
- `POST /api/extractions/run`
  - Runs single-message, conversation-window, or batch extraction and writes one
    JSON artifact under `experiments/extractions/`.
  - Body:
    - `source`: `closingthreads`, `supabase`, `local`, or `fourpi`
    - `mode`: `single`, `window`, or `batch`
    - `event_id` / `origin_event_id` (optional)
    - `cohort_handle` (optional)
    - `realtor_user_id` / `supabase_user_id` (required for `source=supabase`)
    - `window_size` (optional, default `10`)
    - `limit` (optional, default `25`)
- `GET /api/extractions`
  - Lists saved extraction runs.
- `GET /api/extractions/{run_id}`
  - Returns one saved extraction run.
- `GET /api/extractions/catalog`
  - Returns user-facing explanations for detail types and calculated signals.
- `POST /api/flow-recognition/run`
  - Runs flow recognition over a saved extraction artifact or launches extraction
    first when no artifact is supplied.
  - Body:
    - `source`: `closingthreads`, `supabase`, `local`, or `fourpi`
    - `extraction_run_id` (optional; recommended for fast artifact-based runs)
    - `event_id` / `origin_event_id` (optional)
    - `cohort_handle` (optional)
    - `realtor_user_id` / `supabase_user_id` (required for live `source=supabase`)
    - `window_size` (optional, default `10`)
- `GET /api/flow-recognition`
  - Lists saved flow-recognition runs.
- `GET /api/flow-recognition/{run_id}`
  - Returns one saved flow-recognition run.
- `GET /api/workflows`
  - Returns the active workflow YAML source and raw config text. Workflows are
    recommend-only in v2.
- `PUT /api/workflows`
  - Validates and saves the complete compact YAML registry, retaining a
    timestamped backup. Modes other than `recommend_only` are rejected.
- `GET /api/signal-crawl`
  - Applies the YAML signal policy to a saved flow artifact. Context starts at
    N+1 and expands to N+3 only when offsets 2 or 3 add a compatible signal.
- `POST /api/signals/plan`
  - Applies the same adaptive policy to an ordered array of already-labelled
    email, SMS, and placeholder messages. Exact matrix answers are restricted
    to `yes`, `no`, or `unclear`.
  - Returns a recommend-only flow envelope, separate partner-conversation
    candidates, and IDs for outer messages that still need matrix assessment.
- `GET or POST /api/signals/estimate`
  - Estimates question calls, tokens, Batch API files, and model cost. Successful
    OpenAI matrix runs contribute metadata-only token observations by channel;
    editable assumptions are used only where no matching model sample exists.
    Defaults to 250,000 emails plus 250,000 SMS messages across 226 questions.
- `GET /.well-known/skills.md`
  - Serves the five public signal-pipeline operations generated from structured
    Go comments. Regenerate it with `go generate ./...`.
- `GET /api/compliance-documents`
  - Returns normalized ClosingThreads Sign templates when
    `CLOSINGTHREADS_SIGN_TOKEN` is configured; otherwise returns an unavailable
    status without failing flow recognition.

## Observability and traceability contract

- Every run emits:
  - `agent_run_requested`
  - either `agent_run_failed` or `agent_run_completed`
- Events are JSON lines printed to stdout:
  - `timestamp`, `level`, `trace_id`, `event`, `category`, `agent`, `details`

## Run

From this directory:

```sh
go run .
```

From the repository root, run locally with rebuild/restart on file changes:

```sh
./run-local.sh
```

If you need this service to stay pinned to all machine interfaces for Tailnet access,
use the service-scoped launcher. It uses the fixed RNG-selected port `23030`
and refuses to start if `lsof` shows another listener on that port:

```sh
./services/orchestrator/run-all-ips.sh
```

Example:

```sh
curl -sS http://127.0.0.1:9100/health
curl -sS http://127.0.0.1:9100/agents
curl -sS -X POST http://127.0.0.1:9100/agents/run \
  -H 'Content-Type: application/json' \
  -d '{"category":"labeller","agent":"example","input":{"text":"hello"}}'
```

Live UI:

- `GET /ui` serves the dashboard.
- The Inbox shows buyer, seller, landlord, and tenant recommendations with the
  applied N+1 or N+3 context and separate partner-conversation candidates.
- Questions exposes all deterministic trinary checks, one-message testing, and
  corpus cost estimates grounded in observed OpenAI usage when available.
- Workflow rules edits the compact recommend-only YAML and links to the
  generated skill reference.
- `GET /events/stream` opens SSE stream of live events.
- `GET /api/events?limit=200` returns last buffered events.
- `POST /events/ingest` accepts external flow events from the email listener.

Intent-window CLI:

```sh
SOURCE=fourpi FOURPI_DB_URL="postgresql://warp:pass@127.0.0.1:15432/warp" \
  ORCHESTRATOR_URL=http://127.0.0.1:23030 \
  WINDOW_SIZE=2 \
  experiments/intent-windows/run.py
```

Artifacts are written under `experiments/intent-windows/`.

### Local watcher

You can also run from repo root:

```sh
./run-local.sh
```

The script will:
- build the orchestrator binary,
- launch or relaunch it on each file change,
- run tests after each rebuild by default (`RUN_TESTS=1`).

Environment:

- `RUN_TESTS` (`0` or `1`, default `1`)
- `TEST_COMMAND` (default `go test ./...` from `services/orchestrator`)
- `ADDRESS` (default `0.0.0.0:9100`; bump to next free if occupied)
- `POLL_INTERVAL_SECONDS` (default `2`)
