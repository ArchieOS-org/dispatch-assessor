# Agents

Agents are Python modules grouped by responsibility:

- `agents/labeller/*` for classification and labeling tasks
- `agents/tools/*` for utility/actions that enrich or transform data

The orchestrator always invokes agents through stdin/stdout JSON and does not
import Python modules directly. This keeps execution uniform and allows:

- versioned, auditable agent scripts
- centralized timeouts and error handling
- traceability via `trace_id` propagation in logs and process env

Naming convention:

- Script file name without extension is the `agent` field used by `/agents/run`.
- Each script should accept a JSON payload from stdin and emit JSON on stdout.
