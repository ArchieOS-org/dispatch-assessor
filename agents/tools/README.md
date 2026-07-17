# Tooling Agents

Expected Python script contract:

- Input: JSON object from stdin.
- Output: JSON object on stdout.
- Use `stderr` for logs; keep it machine-readable enough for grep when needed.
- Environment includes:
  - `TRACE_ID`
  - `AGENT_CATEGORY`
  - `AGENT_NAME`

A useful tool agent pattern:

- receive input, normalize/transform it
- perform external command/API interaction
- return a concise JSON result with `ok`, `result`, and optional `errors`.

Example:

```python
import json, os, sys

payload = json.load(sys.stdin)
result = {
    "ok": True,
    "tool": os.environ.get("AGENT_NAME"),
    "input_keys": sorted(payload.keys()),
    "trace_id": os.environ.get("TRACE_ID"),
}
print(json.dumps(result))
```

No external dispatch agents are active right now. Flow recognition and workflow
recommendations stay recommend-only until an explicit action-dispatch layer is
added with approvals and audit logging.
