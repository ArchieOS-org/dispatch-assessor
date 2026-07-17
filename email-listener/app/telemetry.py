"""Structured event emission and auto-tagging hook for local observability.

The listener has no direct event bus today, so we push compact JSON events to the
orchestrator UI endpoint when enabled. This keeps live views single-source and
lightweight.
"""

from __future__ import annotations

import json
import logging
import os
import re
import threading
from pathlib import Path
from datetime import datetime, timezone
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

log = logging.getLogger(__name__)

FLOW_ENABLED = os.environ.get("CT_FLOW_EVENTS", "1").strip().lower() not in {"0", "false", "no", "off"}
FLOW_ENDPOINT = os.environ.get("CT_FLOW_EVENTS_ENDPOINT", "http://127.0.0.1:9100/events/ingest").strip()
FLOW_TIMEOUT_SECONDS = float(os.environ.get("CT_FLOW_EVENTS_TIMEOUT_SECONDS", "3") or "3")
AUTO_CLASSIFY = os.environ.get("CT_AUTO_CLASSIFY", "0").strip().lower() not in {"0", "false", "no", "off", ""}
AGENT_RUN_ENDPOINT = os.environ.get("CT_ORCHESTRATOR_AGENT_ENDPOINT", "http://127.0.0.1:9100/agents/run").strip()
CLASSIFIER_AGENT = os.environ.get("CT_CLASSIFIER_AGENT", "openai_matrix").strip() or "openai_matrix"
CLASSIFIER_QUESTIONS = [
    "What is the likely relationship role of the sender in a mortgage/closing workflow?",
    "Is there an explicit action request in this message?",
    "Is this a priority message for transaction timing?",
]


def _default_questions_file() -> str:
    root = Path(__file__).resolve().parents[2]
    candidates = [
        root / "email-listener" / "questions" / "phase-drift-v2.portable.yaml",
        root.parent / "noah-replanning" / "services" / "timeline" / "evals" / "question_sets" / "phase-drift-v1.portable.yaml",
        root / "email-listener" / "questions" / "phase-drift-v1.portable.yaml",
        root / "agents" / "labeller" / "email_feature_questions.json",
    ]
    for candidate in candidates:
        if candidate.exists():
            return str(candidate)
    return str(candidates[-1])


def _load_questions_from_file(path: str) -> list[str]:
    if not path:
        return []
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        log.warning("failed to read CLASSIFIER_QUESTIONS_FILE=%s: %s", path, exc)
        return []

    if not text.strip():
        return []

    text = text.strip()
    if path.lower().endswith((".yaml", ".yml")):
        return _load_questions_from_yaml(text)

    if text.startswith("["):
        try:
            payload = json.loads(text)
        except json.JSONDecodeError as exc:
            log.warning("invalid JSON in CLASSIFIER_QUESTIONS_FILE=%s: %s", path, exc)
            return []
        if isinstance(payload, list):
            questions = []
            for item in payload:
                if isinstance(item, dict):
                    question = str(item.get("question") or "").strip()
                else:
                    question = str(item).strip()
                if question:
                    questions.append(question)
            return questions
        return []
    if text.startswith("{"):
        try:
            payload = json.loads(text)
        except json.JSONDecodeError as exc:
            log.warning("invalid JSON in CLASSIFIER_QUESTIONS_FILE=%s: %s", path, exc)
            return []
        if isinstance(payload, dict):
            return _questions_from_items(payload.get("questions", []))
        return []

    items = []
    for line in text.splitlines():
        line = line.strip()
        if line:
            items.append(line)
    return items


def _questions_from_items(items: Any) -> list[str]:
    questions = []
    if not isinstance(items, list):
        return questions
    for item in items:
        if isinstance(item, dict):
            question = str(item.get("question") or item.get("prompt") or item.get("text") or "").strip()
        else:
            question = str(item).strip()
        if question:
            questions.append(question)
    return questions


def _load_questions_from_yaml(text: str) -> list[str]:
    questions: list[str] = []
    in_questions = False
    active_field = ""
    active_indent = 0
    current = ""

    def flush() -> None:
        nonlocal current
        if current.strip():
            questions.append(current.strip())
        current = ""

    for raw in text.splitlines():
        if raw.strip() == "questions:":
            in_questions = True
            continue
        if not in_questions:
            continue
        if raw and not raw.startswith((" ", "-")):
            break
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        if active_field and indent > active_indent and ":" not in stripped:
            current = f"{current} {_yaml_scalar(stripped)}".strip()
            continue
        active_field = ""

        if stripped.startswith("- "):
            flush()
            stripped = stripped[2:].strip()
            if not stripped:
                continue
        key, sep, value = stripped.partition(":")
        if not sep:
            continue
        key = key.strip()
        if key in {"question", "prompt", "text"}:
            current = _yaml_scalar(value)
            active_field = key
            active_indent = indent
    flush()
    return questions


def _yaml_scalar(value: str) -> str:
    value = value.strip()
    if value in {"|", ">"}:
        return ""
    match = re.match(r"""^['"](.*)['"]$""", value)
    if match:
        return match.group(1).strip()
    return value

# Allow users to override defaults with a comma-separated list.
defaultQuestionEnv = os.environ.get("CT_CLASSIFIER_QUESTIONS")
if defaultQuestionEnv:
    CLASSIFIER_QUESTIONS = [q.strip() for q in defaultQuestionEnv.split(",") if q.strip()]
else:
    file_questions = _load_questions_from_file(
        os.environ.get("CT_CLASSIFIER_QUESTIONS_FILE", "").strip() or _default_questions_file()
    )
    if file_questions:
        CLASSIFIER_QUESTIONS = file_questions



def _post(url: str, payload: dict[str, Any]) -> tuple[bool, str]:
    data = json.dumps(payload).encode("utf-8")
    request = Request(
        url,
        data=data,
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urlopen(request, timeout=FLOW_TIMEOUT_SECONDS) as resp:
            body = resp.read(2048).decode("utf-8", errors="replace")
            return resp.status < 400, body[:200]
    except HTTPError as exc:
        error = exc.read(512).decode("utf-8", errors="replace")
        return False, error[:200]
    except URLError as exc:
        return False, str(exc)
    except Exception as exc:  # noqa: BLE001
        return False, str(exc)



def emit(event_name: str, *, level: str = "info", source: str = "email-listener", details: dict[str, Any] | None = None, **_kwargs: Any) -> None:
    """Emit a single event payload to orchestrator /events/ingest."""
    if not FLOW_ENABLED:
        return
    if not FLOW_ENDPOINT:
        return

    payload = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "event": event_name,
        "level": level,
        "details": details or {},
    }
    for key, value in _kwargs.items():
        payload[key] = value

    def _send() -> None:
        ok, result = _post(FLOW_ENDPOINT, payload)
        if not ok:
            log.debug("flow emit failed event=%s err=%s", event_name, result)

    threading.Thread(target=_send, daemon=True).start()


def _build_payload(event: dict[str, Any]) -> dict[str, Any]:
    text = (event.get("body") or event.get("subject") or "").strip()
    if len(text) > 1800:
        text = text[:1800]
    return {
        "event_id": event.get("external_id") or event.get("message_id"),
        "kind": event.get("kind") or "email",
        "text": text,
        "metadata": {
            "questions": CLASSIFIER_QUESTIONS,
            "source": event.get("source") or "supabase",
            "from_handle": event.get("from_handle"),
            "to_handle": event.get("to_handle"),
            "subject": event.get("subject"),
            "occurrence": event.get("occurred_at"),
            "status": "incoming",
        },
    }


def request_classify(event: dict[str, Any]) -> None:
    """Dispatch one classification request to orchestrator labeller asynchronously."""
    if not AUTO_CLASSIFY:
        return
    if not AGENT_RUN_ENDPOINT or not CLASSIFIER_AGENT:
        return

    body = {
        "category": "labeller",
        "agent": CLASSIFIER_AGENT,
        "input": _build_payload(event),
        "trace_id": event.get("trace_id"),
        "env": {},
    }

    def _send() -> None:
        event_id = event.get("external_id") or event.get("message_id")
        emit(
            "labeler_request",
            level="info",
            source="email-listener",
            category="labeller",
            details={
                "event": "agent_call_started",
                "outcome": "ok",
                "agent": CLASSIFIER_AGENT,
                "event_id": event_id,
            },
        )
        request = Request(
            AGENT_RUN_ENDPOINT,
            data=json.dumps(body).encode("utf-8"),
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        try:
            with urlopen(request, timeout=FLOW_TIMEOUT_SECONDS) as resp:
                raw = resp.read(4096)
            status = resp.status
            body_preview = raw.decode("utf-8", errors="replace")[:2000]
            emit(
                "labeler_response",
                level="success",
                source="email-listener",
                category="labeller",
                details={
                    "event": "agent_call_completed",
                    "outcome": "ok",
                    "agent": CLASSIFIER_AGENT,
                    "event_id": event_id,
                    "http_status": status,
                    "response": body_preview,
                },
            )
        except HTTPError as exc:  # noqa: BLE001
            try:
                error_body = exc.read().decode("utf-8", errors="replace")[:2000]
            except Exception:
                error_body = str(exc)
            emit(
                "labeler_request",
                level="error",
                source="email-listener",
                category="labeller",
                details={
                    "event": "agent_call_failed",
                    "agent": CLASSIFIER_AGENT,
                    "error": str(exc),
                    "http_status": exc.code,
                    "response": error_body,
                    "event_id": event_id,
                },
            )
        except Exception as exc:  # noqa: BLE001
            emit(
                "labeler_request",
                level="error",
                source="email-listener",
                category="labeller",
                details={
                    "event": "agent_call_failed",
                    "agent": CLASSIFIER_AGENT,
                    "error": str(exc),
                    "event_id": event_id,
                },
            )

    threading.Thread(target=_send, daemon=True).start()
