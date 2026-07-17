#!/usr/bin/env python3
"""Run progressive communication-window intent experiments.

Inputs are environment variables so the script can be used directly or through
the orchestrator endpoint:

  SOURCE=local|fourpi|closingthreads
  ORIGIN_EVENT_ID=<events.id>
  COHORT_HANDLE=<email or phone handle>
  WINDOW_SIZE=10
  TIMELINE_LOOKBACK_HOURS=168
  TIMELINE_LOOKAHEAD_HOURS=168
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import subprocess
import sys
import uuid
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote


ROOT = Path(__file__).resolve().parents[2]
ARTIFACT_DIR = ROOT / "experiments" / "intent-windows"
DEFAULT_ORCHESTRATOR_URL = "http://127.0.0.1:23030"


class ExperimentError(RuntimeError):
    pass


def getenv(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def positive_int(name: str, default: int) -> int:
    raw = getenv(name)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ExperimentError(f"{name} must be an integer") from exc
    if value < 0:
        raise ExperimentError(f"{name} must be non-negative")
    return value


def load_env_file(path: Path) -> dict[str, str]:
    if not path.exists():
        return {}
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        text = line.strip()
        if not text or text.startswith("#") or "=" not in text:
            continue
        key, value = text.split("=", 1)
        key = key.strip()
        if not key:
            continue
        try:
            parsed = shlex.split(value, comments=False, posix=True)
            values[key] = parsed[0] if parsed else ""
        except ValueError:
            values[key] = value.strip().strip('"').strip("'")
    return values


def normalize_psql_url(value: str) -> str:
    value = value.strip()
    if value.startswith("postgresql+psycopg2://"):
        return "postgresql://" + value.removeprefix("postgresql+psycopg2://")
    return value


def local_db_url() -> str:
    explicit = getenv("COMM_DB_URL") or getenv("DATABASE_URL")
    if explicit:
        return normalize_psql_url(explicit)

    env_values = load_env_file(ROOT / "email-listener" / ".env.local")
    if env_values.get("COMM_DB_URL"):
        return normalize_psql_url(env_values["COMM_DB_URL"])
    if env_values.get("DATABASE_URL"):
        return normalize_psql_url(env_values["DATABASE_URL"])

    user = env_values.get("POSTGRES_USER") or getenv("POSTGRES_USER", "ct")
    password = env_values.get("POSTGRES_PASSWORD") or getenv("POSTGRES_PASSWORD", "ct")
    db = env_values.get("POSTGRES_DB") or getenv("POSTGRES_DB", "ct")
    return f"postgresql://{user}:{password}@127.0.0.1:5432/{db}"


def fourpi_db_url() -> str:
    explicit = getenv("FOURPI_DB_URL")
    if explicit:
        return normalize_psql_url(explicit)

    host = getenv("FOURPI_DB_HOST")
    user = getenv("FOURPI_DB_USER")
    name = getenv("FOURPI_DB_NAME")
    if host and user and name:
        port = getenv("FOURPI_DB_PORT", "5432")
        password = getenv("FOURPI_DB_PASSWORD")
        if password:
            return f"postgresql://{user}:{password}@{host}:{port}/{name}"
        return f"postgresql://{user}@{host}:{port}/{name}"

    raise ExperimentError("FOURPI_DB_URL is required for SOURCE=fourpi")


def read_secret(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def closingthreads_db_url() -> str:
    explicit = getenv("CLOSINGTHREADS_DATABASE_URL") or getenv("CLOSINGTHREADS_DB_URL")
    if explicit:
        return normalize_psql_url(explicit)

    env_values = load_env_file(ROOT / ".env")
    host = getenv("CLOSINGTHREADS_DB_HOST") or env_values.get("POSTGRES_BIND_ADDR") or "100.64.0.1"
    port = getenv("CLOSINGTHREADS_DB_PORT") or env_values.get("POSTGRES_PORT") or "5432"
    user = getenv("CLOSINGTHREADS_DB_USER") or env_values.get("POSTGRES_USER") or "closingthreads"
    name = getenv("CLOSINGTHREADS_DB_NAME") or env_values.get("POSTGRES_DB") or "closingthreads"
    password = (
        getenv("CLOSINGTHREADS_DB_PASSWORD")
        or read_secret(ROOT / "secrets" / "postgres_password")
    )
    if not password:
        raise ExperimentError("CLOSINGTHREADS_DB_PASSWORD or secrets/postgres_password is required for SOURCE=closingthreads")
    return f"postgresql://{quote(user)}:{quote(password)}@{host}:{port}/{quote(name)}"


def db_url_for_source(source: str) -> str:
    if source == "local":
        return local_db_url()
    if source == "fourpi":
        return fourpi_db_url()
    if source == "closingthreads":
        return closingthreads_db_url()
    raise ExperimentError("SOURCE must be local, fourpi, or closingthreads")


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def run_psql(conn: str, query: str) -> list[dict[str, Any]]:
    psql = shutil_which("psql")
    if not psql:
        raise ExperimentError("psql is required to read the events table")
    cmd = [psql, conn, "-v", "ON_ERROR_STOP=1", "-t", "-A", "-c", query]
    proc = subprocess.run(cmd, text=True, capture_output=True, check=False)
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip()
        raise ExperimentError(f"psql query failed: {detail}")
    rows: list[dict[str, Any]] = []
    for line in proc.stdout.splitlines():
        text = line.strip()
        if not text:
            continue
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ExperimentError(f"psql returned non-JSON row: {text[:120]}") from exc
        if isinstance(parsed, dict):
            rows.append(parsed)
    return rows


def shutil_which(name: str) -> str | None:
    for part in os.environ.get("PATH", "").split(os.pathsep):
        candidate = Path(part) / name
        if candidate.exists() and os.access(candidate, os.X_OK):
            return str(candidate)
    for part in ("/opt/homebrew/bin", "/usr/local/bin", "/usr/bin", "/bin"):
        candidate = Path(part) / name
        if candidate.exists() and os.access(candidate, os.X_OK):
            return str(candidate)
    return None


def event_json_select() -> str:
    return """
json_build_object(
  'event_id', id::text,
  'kind', COALESCE(kind, ''),
  'occurred_at', occurred_at,
  'from_handle', COALESCE(from_handle, ''),
  'to_handle', COALESCE(to_handle, ''),
  'subject', COALESCE(subject, ''),
  'body', COALESCE(body, ''),
  'conversation_key', COALESCE(
    raw->>'conversation_key', raw->>'thread_key', raw->>'thread_id',
    raw->>'contact_id', raw->>'client_id', ''
  ),
  'partner_role', COALESCE(raw->>'partner_role', raw->>'participant_role', '')
)::text
""".strip()


def communication_filter() -> str:
    return "LOWER(COALESCE(kind, '')) IN ('email', 'sms', 'placeholder')"


def cohort_handles(cohort_handle: str) -> list[str]:
    parts = re.split(r"[,;|]", cohort_handle or "")
    return [part.strip() for part in parts if part.strip()]


def handle_match_sql(handle: str) -> str:
    clauses: list[str] = []
    for item in cohort_handles(handle):
        lowered = item.lower()
        quoted = sql_literal(lowered)
        pattern = sql_literal(f"%{lowered}%")
        digits = re.sub(r"\D+", "", lowered)
        digit_clause = ""
        if len(digits) >= 7:
            digit_literal = sql_literal(digits)
            digit_clause = (
                f" OR REGEXP_REPLACE(COALESCE(from_handle, ''), '\\D', '', 'g') = {digit_literal}"
                f" OR REGEXP_REPLACE(COALESCE(to_handle, ''), '\\D', '', 'g') = {digit_literal}"
            )
        clauses.append(
            f"(LOWER(COALESCE(from_handle, '')) = {quoted} "
            f"OR LOWER(COALESCE(to_handle, '')) = {quoted} "
            f"OR LOWER(COALESCE(from_handle, '')) LIKE {pattern} "
            f"OR LOWER(COALESCE(to_handle, '')) LIKE {pattern}"
            f"{digit_clause})"
        )
    if not clauses:
        return "FALSE"
    return "(" + " OR ".join(clauses) + ")"


def clients_table_exists(conn: str) -> bool:
    query = "SELECT json_build_object('exists', to_regclass('public.clients') IS NOT NULL)::text;"
    rows = run_psql(conn, query)
    return bool(rows and rows[0].get("exists"))


def fetch_origin_by_id(conn: str, origin_event_id: str) -> dict[str, Any]:
    query = f"""
SELECT {event_json_select()}
FROM events
WHERE id::text = {sql_literal(origin_event_id)}
  AND {communication_filter()}
LIMIT 1;
"""
    rows = run_psql(conn, query)
    if not rows:
        raise ExperimentError(f"origin event not found or not a supported communication: {origin_event_id}")
    return rows[0]


def fetch_origin_by_cohort(conn: str, cohort_handle: str) -> dict[str, Any]:
    query = f"""
SELECT {event_json_select()}
FROM events
WHERE {communication_filter()}
  AND {handle_match_sql(cohort_handle)}
ORDER BY occurred_at DESC, id::text DESC
LIMIT 1;
"""
    rows = run_psql(conn, query)
    if not rows:
        raise ExperimentError(f"no email, SMS, or placeholder events found for cohort handle: {cohort_handle}")
    return rows[0]


def fetch_latest_origin(conn: str) -> dict[str, Any]:
    query = f"""
SELECT {event_json_select()}
FROM events
WHERE {communication_filter()}
  AND (COALESCE(from_handle, '') <> '' OR COALESCE(to_handle, '') <> '')
ORDER BY occurred_at DESC, id::text DESC
LIMIT 1;
"""
    rows = run_psql(conn, query)
    if not rows:
        raise ExperimentError("no email, SMS, or placeholder events found")
    return rows[0]


def fetch_mixed_channel_cohort(conn: str, discovery_hours: int) -> str:
    try:
        contact = fetch_mixed_client_cohort(conn, discovery_hours)
        if contact:
            return contact
    except ExperimentError:
        pass

    query = f"""
WITH latest AS (
  SELECT MAX(occurred_at) AS latest_at
  FROM events
  WHERE {communication_filter()}
),
expanded AS (
  SELECT
    LOWER(TRIM(handle)) AS handle,
    LOWER(COALESCE(kind, '')) AS kind,
    occurred_at
  FROM events
  CROSS JOIN LATERAL (VALUES (from_handle), (to_handle)) AS handles(handle)
  WHERE {communication_filter()}
    AND COALESCE(handle, '') <> ''
    AND occurred_at >= (SELECT latest_at FROM latest) - interval '{discovery_hours} hours'
    AND occurred_at <= (SELECT latest_at FROM latest)
)
SELECT json_build_object(
  'handle', handle,
  'email_count', COUNT(*) FILTER (WHERE kind = 'email'),
  'sms_count', COUNT(*) FILTER (WHERE kind = 'sms'),
  'last_seen_at', MAX(occurred_at)
)::text
FROM expanded
GROUP BY handle
HAVING COUNT(*) FILTER (WHERE kind = 'email') > 0
   AND COUNT(*) FILTER (WHERE kind = 'sms') > 0
ORDER BY MAX(occurred_at) DESC
LIMIT 50;
"""
    rows = run_psql(conn, query)
    for row in rows:
        handle = str(row.get("handle") or "").strip()
        if handle and not is_duncan_handle(handle):
            return handle
    raise ExperimentError(
        f"no non-Duncan cohort with both email and SMS in the last {discovery_hours} hours"
    )


def fetch_mixed_client_cohort(conn: str, discovery_hours: int) -> str:
    if not clients_table_exists(conn):
        return ""

    query = f"""
WITH latest AS (
  SELECT MAX(occurred_at) AS latest_at
  FROM events
  WHERE {communication_filter()}
),
contact_handles AS (
  SELECT id::text AS contact_id, COALESCE(name, '') AS contact_name, LOWER(TRIM(email)) AS handle
  FROM clients
  WHERE COALESCE(email, '') <> ''
  UNION ALL
  SELECT id::text AS contact_id, COALESCE(name, '') AS contact_name, LOWER(TRIM(phone)) AS handle
  FROM clients
  WHERE COALESCE(phone, '') <> ''
),
normalized_handles AS (
  SELECT
    contact_id,
    contact_name,
    handle,
    REGEXP_REPLACE(handle, '\\D', '', 'g') AS handle_digits
  FROM contact_handles
),
matched AS (
  SELECT
    h.contact_id,
    h.contact_name,
    h.handle,
    LOWER(COALESCE(e.kind, '')) AS kind,
    e.occurred_at
  FROM normalized_handles h
  JOIN events e ON (
    LOWER(COALESCE(e.from_handle, '')) = h.handle
    OR LOWER(COALESCE(e.to_handle, '')) = h.handle
    OR LOWER(COALESCE(e.from_handle, '')) LIKE '%' || h.handle || '%'
    OR LOWER(COALESCE(e.to_handle, '')) LIKE '%' || h.handle || '%'
    OR (LENGTH(h.handle_digits) >= 7 AND REGEXP_REPLACE(COALESCE(e.from_handle, ''), '\\D', '', 'g') = h.handle_digits)
    OR (LENGTH(h.handle_digits) >= 7 AND REGEXP_REPLACE(COALESCE(e.to_handle, ''), '\\D', '', 'g') = h.handle_digits)
  )
  WHERE {communication_filter()}
    AND e.occurred_at >= (SELECT latest_at FROM latest) - interval '{discovery_hours} hours'
    AND e.occurred_at <= (SELECT latest_at FROM latest)
)
SELECT json_build_object(
  'contact_id', contact_id,
  'contact_name', contact_name,
  'handles', ARRAY_AGG(DISTINCT handle ORDER BY handle),
  'email_count', COUNT(*) FILTER (WHERE kind = 'email'),
  'sms_count', COUNT(*) FILTER (WHERE kind = 'sms'),
  'last_seen_at', MAX(occurred_at)
)::text
FROM matched
GROUP BY contact_id, contact_name
HAVING COUNT(*) FILTER (WHERE kind = 'email') > 0
   AND COUNT(*) FILTER (WHERE kind = 'sms') > 0
ORDER BY MAX(occurred_at) DESC
LIMIT 25;
"""
    rows = run_psql(conn, query)
    for row in rows:
        raw_handles = row.get("handles")
        handles = [str(item).strip() for item in raw_handles if str(item).strip()] if isinstance(raw_handles, list) else []
        usable = [handle for handle in handles if not is_duncan_handle(handle)]
        if usable:
            return ",".join(usable)
    return ""


def parse_time(value: Any) -> datetime:
    text = str(value or "").strip()
    if not text:
        raise ExperimentError("event is missing occurred_at")
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        # PostgreSQL json_build_object can emit "YYYY-MM-DDTHH:MM:SS" or
        # "YYYY-MM-DD HH:MM:SS" depending on type settings.
        parsed = datetime.fromisoformat(text.replace(" ", "T"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def duncan_needles() -> list[str]:
    raw = getenv("DUNCAN_HANDLES") or getenv("DUNCAN_FILTER") or "duncan"
    return [item.strip().lower() for item in raw.split(",") if item.strip()]


def is_duncan_handle(handle: str) -> bool:
    text = (handle or "").lower()
    return bool(text) and any(needle in text for needle in duncan_needles())


def participants(event: dict[str, Any]) -> list[str]:
    out: list[str] = []
    for key in ("from_handle", "to_handle"):
        value = str(event.get(key) or "").strip()
        if value and value not in out:
            out.append(value)
    return out


def infer_cohort_handle(origin: dict[str, Any]) -> str:
    handles = participants(origin)
    for handle in handles:
        if not is_duncan_handle(handle):
            return handle
    if handles:
        return handles[0]
    raise ExperimentError("could not infer a cohort handle from the origin event")


def fetch_timeline(
    conn: str,
    origin: dict[str, Any],
    cohort_handle: str,
    lookback_hours: int,
    lookahead_hours: int,
) -> list[dict[str, Any]]:
    origin_at = parse_time(origin.get("occurred_at"))
    start = (origin_at - timedelta(hours=lookback_hours)).isoformat()
    end = (origin_at + timedelta(hours=lookahead_hours)).isoformat()
    query = f"""
SELECT {event_json_select()}
FROM events
WHERE {communication_filter()}
  AND {handle_match_sql(cohort_handle)}
  AND occurred_at >= {sql_literal(start)}
  AND occurred_at <= {sql_literal(end)}
ORDER BY occurred_at ASC, id::text ASC;
"""
    rows = run_psql(conn, query)
    if not any(str(row.get("event_id")) == str(origin.get("event_id")) for row in rows):
        rows.append(origin)
    return sorted(rows, key=lambda row: (parse_time(row.get("occurred_at")), str(row.get("event_id"))))


def transcript_for(messages: list[dict[str, Any]], origin_id: str) -> str:
    blocks: list[str] = []
    for message in messages:
        marker = "ORIGIN" if str(message.get("event_id")) == origin_id else "CONTEXT"
        subject = str(message.get("subject") or "").strip()
        body = str(message.get("body") or "").strip()
        lines = [
            f"[{marker}] {message.get('occurred_at')} {message.get('kind')} id={message.get('event_id')}",
            f"From: {message.get('from_handle') or ''}",
            f"To: {message.get('to_handle') or ''}",
        ]
        if subject:
            lines.append(f"Subject: {subject}")
        lines.extend(["Body:", body or "(empty)"])
        blocks.append("\n".join(lines))
    return "\n\n---\n\n".join(blocks)


def compact_event(message: dict[str, Any]) -> dict[str, Any]:
    return {
        "event_id": str(message.get("event_id") or ""),
        "kind": str(message.get("kind") or ""),
        "occurred_at": str(message.get("occurred_at") or ""),
        "from_handle": str(message.get("from_handle") or ""),
        "to_handle": str(message.get("to_handle") or ""),
        "subject": str(message.get("subject") or ""),
    }


def call_openai_labeller(
    orchestrator_url: str,
    origin: dict[str, Any],
    cohort_handle: str,
    messages: list[dict[str, Any]],
    window_index: int,
    timeout_ms: int,
) -> dict[str, Any]:
    origin_id = str(origin.get("event_id") or "")
    payload = {
        "kind": "communication_window",
        "event_id": origin_id,
        "text": transcript_for(messages, origin_id),
        "metadata": {
            "origin_event": compact_event(origin),
            "cohort_handle": cohort_handle,
            "window_index": window_index,
            "message_ids": [str(message.get("event_id") or "") for message in messages],
            "kinds": [str(message.get("kind") or "") for message in messages],
            "timestamps": [str(message.get("occurred_at") or "") for message in messages],
            "participants": [participants(message) for message in messages],
        },
    }
    request_body = {
        "category": "labeller",
        "agent": "openai_matrix",
        "input": payload,
        "timeout_ms": timeout_ms,
        "env": {},
    }
    req = urllib.request.Request(
        f"{orchestrator_url.rstrip('/')}/agents/run",
        data=json.dumps(request_body).encode("utf-8"),
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=max(5, timeout_ms / 1000 + 10)) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise ExperimentError(f"OpenAI labeller orchestrator call failed: {exc.code} {detail}") from exc
    except Exception as exc:  # noqa: BLE001
        raise ExperimentError(f"OpenAI labeller orchestrator call failed: {exc}") from exc

    labeller = data.get("output") if isinstance(data, dict) else None
    inferred = labeller.get("output") if isinstance(labeller, dict) else None
    return {
        "window_index": window_index,
        "message_count": len(messages),
        "message_ids": [str(message.get("event_id") or "") for message in messages],
        "labeller": labeller,
        "result": inferred,
        "agent_response": data,
    }


def build_windows(timeline: list[dict[str, Any]], origin: dict[str, Any], window_size: int) -> list[list[dict[str, Any]]]:
    origin_id = str(origin.get("event_id") or "")
    origin_index = next(
        (index for index, message in enumerate(timeline) if str(message.get("event_id")) == origin_id),
        -1,
    )
    if origin_index < 0:
        raise ExperimentError("origin disappeared from timeline")

    after = timeline[origin_index + 1 :]
    before = list(reversed(timeline[:origin_index]))
    additions = after + before

    windows: list[list[dict[str, Any]]] = []
    for index in range(window_size + 1):
        selected = [origin] + additions[:index]
        selected = sorted(selected, key=lambda row: (parse_time(row.get("occurred_at")), str(row.get("event_id"))))
        windows.append(selected)
    return windows


def run_experiment() -> dict[str, Any]:
    source = getenv("SOURCE", "local").lower()
    origin_event_id = getenv("ORIGIN_EVENT_ID")
    cohort_handle = getenv("COHORT_HANDLE")
    window_size = positive_int("WINDOW_SIZE", 10)
    lookback_hours = positive_int("TIMELINE_LOOKBACK_HOURS", 168)
    lookahead_hours = positive_int("TIMELINE_LOOKAHEAD_HOURS", 168)
    discovery_hours = positive_int("MIXED_CHANNEL_DISCOVERY_HOURS", 168)
    if getenv("OPENAI_WINDOW_TIMEOUT_MS"):
        timeout_ms = positive_int("OPENAI_WINDOW_TIMEOUT_MS", 120000)
    else:
        timeout_ms = max(positive_int("CT_REQUEST_TIMEOUT_MS", 120000), 120000)
    orchestrator_url = getenv("ORCHESTRATOR_URL", DEFAULT_ORCHESTRATOR_URL)

    conn = db_url_for_source(source)
    if origin_event_id:
        origin = fetch_origin_by_id(conn, origin_event_id)
        if not cohort_handle:
            cohort_handle = infer_cohort_handle(origin)
    elif cohort_handle:
        origin = fetch_origin_by_cohort(conn, cohort_handle)
        origin_event_id = str(origin.get("event_id") or "")
    else:
        cohort_handle = fetch_mixed_channel_cohort(conn, discovery_hours)
        origin = fetch_origin_by_cohort(conn, cohort_handle)
        origin_event_id = str(origin.get("event_id") or "")

    timeline = fetch_timeline(conn, origin, cohort_handle, lookback_hours, lookahead_hours)
    windows = build_windows(timeline, origin, window_size)
    run_id = f"intent-window-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"

    results = [
        call_openai_labeller(orchestrator_url, origin, cohort_handle, messages, index, timeout_ms)
        for index, messages in enumerate(windows)
    ]

    artifact = {
        "run_id": run_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "origin_event_id": origin_event_id,
        "cohort_handle": cohort_handle,
        "window_size": window_size,
        "timeline_lookback_hours": lookback_hours,
        "timeline_lookahead_hours": lookahead_hours,
        "mixed_channel_discovery_hours": discovery_hours,
        "timeline_event_count": len(timeline),
        "timeline_event_ids": [str(message.get("event_id") or "") for message in timeline],
        "artifact_path": "",
        "results": results,
    }
    ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)
    artifact_path = ARTIFACT_DIR / f"{run_id}.json"
    artifact["artifact_path"] = str(artifact_path)
    artifact_path.write_text(json.dumps(artifact, indent=2), encoding="utf-8")
    return artifact


def result_field(result: dict[str, Any], key: str) -> str:
    payload = result.get("result")
    if isinstance(payload, dict):
        value = payload.get(key)
        return "" if value is None else str(value)
    return ""


def print_summary(artifact: dict[str, Any]) -> None:
    print(f"run_id: {artifact['run_id']}")
    print(f"artifact: {artifact['artifact_path']}")
    print(f"source: {artifact['source']}")
    print(f"origin: {artifact['origin_event_id']}")
    print(f"cohort: {artifact['cohort_handle']}")
    print("")
    print("window | messages | urgency | purpose | changed")
    print("-------|----------|---------|---------|--------")
    for result in artifact.get("results", []):
        print(
            f"+{result.get('window_index')} | "
            f"{result.get('message_count')} | "
            f"{result_field(result, 'urgency')[:28]} | "
            f"{result_field(result, 'purpose')[:42]} | "
            f"{result_field(result, 'what_changed_with_added_context')[:54]}"
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the intent-window experiment")
    parser.add_argument("--json", action="store_true", help="print only the JSON artifact")
    args = parser.parse_args()
    try:
        artifact = run_experiment()
    except ExperimentError as exc:
        payload = {"status": "error", "error": str(exc)}
        print(json.dumps(payload) if args.json else f"error: {exc}", file=sys.stderr if not args.json else sys.stdout)
        return 1

    if args.json:
        print(json.dumps(artifact))
    else:
        print_summary(artifact)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
