# Labeller Agents

Expected Python script contract:

- Input: JSON object from stdin.
- Output: JSON object on stdout.
- Use `stderr` for logs; keep it human-readable.
- Environment includes:
  - `TRACE_ID`
  - `AGENT_CATEGORY`
  - `AGENT_NAME`

Example template:

```python
import json, os, sys

payload = json.load(sys.stdin)
text = payload.get("text", "")

result = {
    "label": "example",
    "text": text,
    "trace_id": os.environ.get("TRACE_ID"),
}

print(json.dumps(result))
```

Keep scripts side-effect light and deterministic so they can be run repeatedly.

### OpenAI Matrix Labeller

`openai_matrix.py` expects JSON input and sends classification prompts to the
configured OpenAI chat-completions endpoint.

Env:
- `OPENAI_API_KEY` (required for api.openai.com)
- `OPENAI_BASE_URL` (optional, default `https://api.openai.com/v1` when `OPENAI_API_KEY` is set)
- `OPENAI_MODEL` (optional, default `gpt-4.1-mini` for api.openai.com)
- `OPENAI_TIMEOUT_SECONDS` (optional, default `30`)
- `OPENAI_MAX_TOKENS` (optional, default `1` for per-question boolean classification)
- `OPENAI_ENUM_RETRIES` (optional, default `2`): retry invalid boolean outputs before marking that question failed
- `OPENAI_CONCURRENCY` (optional, default `4`, clamped to `1..16`): number of one-question classification calls to run in parallel

Input:
- `event_id`, `kind` (`email`/`sms`), `text`/`body`/`content`, `metadata.questions`.

Output:
- Standard classification runs ask one question per model call and return
  `output.answers[]`, each with `answer` as `no` or `yes` and
  `boolean_answer` as `false` or `true`.
- `output.labels` maps each question id to the deterministic configured label
  for that boolean result.
- Raw attempts are retained per answer for audit. Invalid model output is retried
  and then left as a failed question with `ok: false`; raw text is never accepted
  as a label.
- `kind=communication_window` keeps the broader structured JSON workflow used by
  the intent-window experiment.
